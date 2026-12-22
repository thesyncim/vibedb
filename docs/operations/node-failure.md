# Node failure and replacement

[Documentation](../README.md) / [Operations](README.md) / Node failure

Use this page when a node of a replicated cluster stops, loses its disk
or loses its network. Find the row of the [quorum table](#quorum-impact)
that matches what is still reachable, then follow the matching procedure.

**Leave the failed disk intact.** A disconnected replica may still be
running. Establish which members can reach each other before changing
membership. Count voting replicas separately for the catalog, request
ledger and each affected data group. Exclude learners.

To see what the cluster itself believes, ask a reachable gateway:

```sh
vibedb cluster nodes --profile "${operator_profile:?}"
```

It prints one line per node with `lifecycle=joining`, `active`, `draining`
or `decommissioned`. The line reports the directory, not liveness: a node
that just died is still `active`. Check each node's own
[`/healthz` and `/readyz`](observability.md#prometheus-metrics-healthz-readyz) for liveness.

If the incident interrupted a write, [reconcile its outcome](troubleshooting.md#resolve-an-uncertain-write)
under the original identity. A timeout does not establish that it failed.

## Quorum impact

| Reachable voters | Group behavior | Action |
| ---: | --- | --- |
| 3 | Normal | None |
| 2 | Commits with no remaining fault tolerance | Restart or replace the lost node promptly |
| 1 | No commits or linearizable reads | Restore a 2nd voter; never force membership |
| 0 | Unavailable | Recover processes/storage or restore from backup |

In a 3-node cluster, losing 1 node drops every group to 2 voters; losing a 2nd
node halts writes and linearizable reads.

## Recovery procedures

### The development supervisor exited

A single child failure stops all processes, and the supervisor reports
`<child> exited`. Check disk, port and signal errors, then rerun the
[original command](local-cluster.md) with the same root. Add
`--diagnostics-on-exit` to print the last 64 KiB of each child's log
under `last child output`.

### The original storage is intact

Restart `serve-node` with its existing manifest and binary. The node
writes one line per group to standard error, each starting
`vibedb-shard RF3 ready distribution=`. Wait for them, then confirm a
linearizable read. A start that fails prints `error RF3 node manifest:`
or `error serve RF3 node:` and the cause. Never edit the manifest or
substitute another node's directory.

### The disk is lost or untrusted

1. Keep the failed node stopped. If any affected group lacks two reachable
   voters, stop here and follow the quorum-loss procedure below.
2. Run `vibedb cluster init-node` for a fresh NodeID. Start the new node
   and [join it](scaling.md#add-a-node-join).
3. [Decommission](scaling.md#decommission-a-node) the failed ID and
   incarnation. Wait for `safe_to_stop=true` before treating it as retired.
   No test yet drives this step against a node that cannot be reached
   (see [Limitations](#limitations)), so rehearse it before you rely on it.

### A replica's rows differ from its group's

A schema change compares each replica's global indexes with the ones the
change was prepared from. A replica that applied the same log but holds
other entries stops with `this replica's rows differ from its group's`,
and stops again at every restart, because it reads the same change. The
other replicas change their schema and keep serving. The check covers
global indexes only, so passing it does not prove that a replica is intact.

Keep the node stopped and its disk intact for the report, then replace it
as for [an untrusted disk](#the-disk-is-lost-or-untrusted).

### The catalog group has no quorum

Gateways then refuse new SQL logins, statements of sessions that have a role
and statements that name a view, with SQLSTATE `57P03`. That includes operator
accounts: a gateway cannot tell whether a role was revoked
([why](../design/security.md#roles-on-several-gateways)). Sessions without a
role that are already open keep running their other statements.

Neither diagnosis nor recovery needs SQL:

1. Run `vibedb cluster doctor --endpoints <url,...>` against the nodes'
   metrics listeners, or read `/readyz` and `/metrics` directly. They are
   served by each process and do not read the catalog.
2. Find the nodes that hold catalog replicas and are down. Restart them as
   described [above](#the-original-storage-is-intact). `serve-node` reads its
   manifest and disk, not the catalog.
3. With two voters back, logins work again. Nothing else needs a reset.

`vibedb cluster nodes` and `status` read the catalog and fail until then.

### A majority is permanently lost

[Restore a certified backup](backup-restore.md) into fresh identities.
A single surviving replica cannot recreate a quorum. Keep traffic away
from the old cluster before switching clients to the recovered one.

## Limitations

- No automatic dead-node replacement; failed nodes remain in the directory
  until explicitly decommissioned (decommissioning an unreachable node is not
  yet end-to-end qualified).
- Torn-slot WAL quarantines require node replacement rather than local repair.

## Verify restart behavior locally

On macOS or Linux, run the [three-process test](../../internal/raftservice/process_rf3_test.go)
on a filesystem that supports strict allocation. On any other filesystem
the test skips, and so does the partition test below. Read the output for
`--- SKIP` before you count a run as a pass.

```sh
GOEXPERIMENT=simd go test ./internal/raftservice -run '^TestRF3NaturalFailoverAndQuorumRecovery$' -count=1 -v
```

The test kills a leader after an acknowledged write, waits for a natural
election, then pauses another voter. The minority must leave the next
write pending. Once quorum returns, the client retries the original
command bytes. The old leader catches up from its own files. Finally,
all three processes are killed and restarted with their original stores.
A conditional write in the same client session verifies the previous
value, and every voter must apply the new write. This covers process
failure with intact storage on one host. It does not simulate power loss
or disk replacement.

## Verify peer isolation and WAL recovery

```sh
GOEXPERIMENT=simd go test ./internal/raftservice -run '^TestRF3PeerPartition$' -count=1 -v
GOEXPERIMENT=simd go test ./internal/raftstore -run '^TestWALProcessCrash$' -count=1 -v
```

The partition test cuts incoming and outgoing Raft connections on the
leader while clients can still reach it. The majority must elect a leader
and apply a conditional write. The isolated voter must refuse a read
barrier and catch up after the connections reopen. The test then isolates
the replacement leader in the same way, so each run covers two failovers.
All three voters run on one host over loopback in the local test.

The [CI guest partition job](../../.github/workflows/clock-fault-matrix.yml)
runs the same scenario as `BenchmarkRF3PeerPartition` across three Linux VMs,
nightly, on pull requests that change the code it covers and on manual dispatch. Each has its own kernel,
ext4 disk and network interface. Bridge rules drop traffic between the
leader and both peers while the coordinator can still reach every guest.
The job checks both packet counters and records the three boot IDs.
The VMs share one physical runner.

The matrix runs once with ReadIndex and once with a one-second authority
grant on Linux's suspend-aware clock. In the authority case, look for
`validated authority read` before isolation and after each of two failovers.
The test requires the leader's successful authority counter to increase
and the returned index to cover the last acknowledged write. It also
checks that the isolated former leader refuses the read. The test grant differs from both deployed
[grant durations](../design/reads-and-time.md). Compare election times
only across runs using the same policy.

Six `guest-graph` jobs measure [repeated routes, filter changes and fresh searches](../benchmarks/README.md#compare-the-airport-trip)
on healthy guests with the same two read policies. Use the partition
jobs to check isolation and recovery. The graph jobs time steady reads
with one group leader on each guest at the start.

The WAL test kills a writer during a partial append, before sync, after
sync and after acknowledgement. A complete unsynced record may survive
a process kill. A partial record must be discarded and synced records
must survive. The repeated restart case kills the
writer three times, including once after a new incarnation becomes durable
and before it writes a replacement. Recovery must preserve the acknowledged
prefix and reject every previous writer. The OS
page cache survives the kill, so this test cannot establish power-loss
durability.

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go) · [internal/membershipgrant/grant.go](../../internal/membershipgrant/grant.go) · [internal/gatewayruntime/scaling_controller.go](../../internal/gatewayruntime/scaling_controller.go)
- CI gates: [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml), [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml)
