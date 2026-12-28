# Node failure and replacement

[Documentation](../README.md) / [Operations](README.md) / Node failure

Follow this runbook when a node in a replicated cluster stops, loses its disk, or becomes unreachable on the network. Match the number of reachable voting replicas to the [quorum table](#quorum-impact), then execute the corresponding recovery procedure.

**Leave the failed disk intact.** A disconnected replica may still be running, so verify which members can communicate before making any membership change. Count voting replicas separately for the catalog group, the request ledger, and each affected data group, excluding learners.

To inspect the cluster's recorded directory state, query any reachable gateway:

```sh
vibedb cluster nodes --profile "${operator_profile:?}"
```

Each output line reports a node's directory state (`lifecycle=joining`, `active`, `draining`, or `decommissioned`) rather than live reachability, so a node that just crashed still appears as `active`. Query each node's own [`/healthz` and `/readyz`](observability.md#prometheus-metrics-healthz-readyz) endpoints to check liveness. If the incident interrupted a write, [reconcile its outcome](troubleshooting.md#resolve-an-uncertain-write) under the original identity, because a timeout does not prove the write failed.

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

Restart `serve-node` with its existing manifest and binary. As each hosted group comes up, the node logs a line to standard error starting with `vibedb-shard RF3 ready distribution=`; wait for every group to report ready and then verify a linearizable read. Startup failures print `error RF3 node manifest:` or `error serve RF3 node:` followed by the cause. Never hand-edit the manifest or substitute another node's directory.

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

During a schema change, each replica compares its global indexes against the snapshot the change was prepared from. A replica that applied the same Raft log yet holds divergent index entries halts with `this replica's rows differ from its group's` and repeats that failure on every restart because it re-reads the same change, while the other replicas advance their schema and continue serving. Because this check inspects global indexes only, passing it does not guarantee that non-indexed data on the replica is intact.

Keep the divergent node stopped with its disk preserved for investigation, then replace it using the procedure for [an untrusted disk](#the-disk-is-lost-or-untrusted).

### The catalog group has no quorum

Without catalog quorum, gateways reject new SQL logins, statements on sessions carrying a role, and statements referencing a view with SQLSTATE `57P03`, including operator logins, because a gateway cannot verify whether a role was revoked ([why](../design/security.md#roles-on-several-gateways)). Already-open sessions without a role can continue executing other statements.

Neither diagnosis nor recovery requires SQL access:

1. Run `vibedb cluster doctor --endpoints <url,...>` against the nodes' metrics listeners, or query `/readyz` and `/metrics` directly; each process serves those endpoints locally without consulting the catalog.
2. Identify the stopped nodes that host catalog replicas and restart them as described [above](#the-original-storage-is-intact), since `serve-node` boots from its manifest and local disk rather than the catalog.
3. Once two catalog voters are reachable again, logins resume automatically without any reset.

Until quorum returns, `vibedb cluster nodes` and `status` also fail because both read the catalog.

### A majority is permanently lost

[Restore a certified backup](backup-restore.md) into fresh cluster identities. A single surviving replica cannot recreate a quorum, and you must isolate traffic from the old cluster before directing clients to the recovered one.

## Limitations

- No automatic dead-node replacement; failed nodes remain in the directory
  until explicitly decommissioned (decommissioning an unreachable node is not
  yet end-to-end qualified).
- Torn-slot WAL quarantines require node replacement rather than local repair.

## Verify restart behavior locally

On macOS or Linux, run the [three-process test](../../internal/raftservice/process_rf3_test.go) on a filesystem supporting strict allocation (on other filesystems both this test and the partition test below skip, so check the output for `--- SKIP` before treating a run as a pass):

```sh
GOEXPERIMENT=simd go test ./internal/raftservice -run '^TestRF3NaturalFailoverAndQuorumRecovery$' -count=1 -v
```

The test terminates a leader after an acknowledged write, waits for a natural election, and then pauses a second voter to confirm that the minority leaves the next write pending. Once quorum returns, the client retries the original command bytes and the former leader catches up from its local files. Finally, all three processes are killed and restarted against their original stores; a conditional write in the same client session verifies the prior value and confirms that every voter applies the new write. Because all three processes share one host with intact storage, this test exercises process failure rather than power loss or disk replacement.

## Verify peer isolation and WAL recovery

```sh
GOEXPERIMENT=simd go test ./internal/raftservice -run '^TestRF3PeerPartition$' -count=1 -v
GOEXPERIMENT=simd go test ./internal/raftstore -run '^TestWALProcessCrash$' -count=1 -v
```

`TestRF3PeerPartition` severs incoming and outgoing Raft connections on the leader while leaving client access open, verifying that the majority elects a new leader, applies a conditional write, and forces the isolated former leader to reject read barriers before catching up once connectivity returns. It then isolates the replacement leader in the same manner so each run covers two failovers (all over loopback on one host).

The [CI guest partition job](../../.github/workflows/clock-fault-matrix.yml) executes the same scenario as `BenchmarkRF3PeerPartition` across three Linux VMs (nightly, on pull requests touching covered code, and on manual dispatch). Each guest runs its own kernel, ext4 filesystem, and network interface on a shared physical runner, while bridge rules drop traffic between the leader and both peers without interrupting coordinator access; the job asserts both packet counters and records all three boot IDs.

The matrix runs once with `ReadIndex` and once with a one-second authority grant backed by Linux's suspend-aware clock. Under read authority, look for `validated authority read` before isolation and after each of the two failovers: the test requires the leader's authority-read counter to advance, the returned index to cover the last acknowledged write, and the isolated former leader to refuse the read. Because this one-second test grant differs from both deployed [grant durations](../design/reads-and-time.md), compare election times only across runs sharing the same policy.

Six `guest-graph` jobs measure [repeated routes, filter changes and fresh searches](../benchmarks/README.md#compare-the-airport-trip) on healthy guests under those same two read policies; use the partition jobs to verify isolation and recovery, and the graph jobs to measure steady-state reads with one group leader starting on each guest.

`TestWALProcessCrash` kills a writer during a partial append, before sync, after sync, and after acknowledgement. Complete unsynced records may survive a process kill, whereas partial records must be discarded and synced records must persist. In the repeated-restart case, the writer is killed three times (including once after a new incarnation becomes durable and before it writes a replacement), confirming that recovery retains the acknowledged prefix and rejects every superseded writer. Because the OS page cache survives `SIGKILL`, this test does not establish power-loss durability.

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go) · [internal/membershipgrant/grant.go](../../internal/membershipgrant/grant.go) · [internal/gatewayruntime/scaling_controller.go](../../internal/gatewayruntime/scaling_controller.go)
- CI gates: [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml), [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml)
