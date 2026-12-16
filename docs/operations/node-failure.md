# Node failure and replacement

[Documentation](../README.md) / [Operations](README.md) / Node failure

For each affected group, count reachable voters. Exclude learners. Check
the catalog and request ledger as well as the data groups. Losing quorum in
one can block an operation even when the other groups are healthy.

Keep the failed node’s storage intact. Decide whether you can restart the
original replica or need a new identity before touching membership.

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

- **Local launcher (`vibedb cluster dev`):** Exits all nodes if any child
  stops. Fix the cause (disk, port, signal) and rerun the exact same launcher
  command and root (add `--diagnostics-on-exit` for child log tails).
- **Intact storage (restart in place):** Restart the same `serve-node` process
  with the same build and manifest. Wait for `vibedb-shard RF3 ready` and
  confirm a linearizable read. Never copy another node's directory or edit
  manifests.
- **Lost or untrusted storage (replace node):**
  1. Keep the failed node stopped and confirm every group still has 2 voters.
  2. Prepare and start a fresh node with a new NodeID (`vibedb cluster init-node`),
     then run `vibedb cluster join` ([scaling](scaling.md#add-a-node-join)).
  3. Decommission the failed node ID and incarnation with
     `vibedb cluster decommission` until `safe_to_stop=true`.
- **Permanent quorum loss (2+ voters lost):** Restore from backup into fresh
  identities ([backup and restore](backup-restore.md)). Rebuilding quorum from
  a single replica's local disk is unsupported.

Uncertain in-flight writes may have committed—reconcile under the original
request ID ([troubleshooting](troubleshooting.md#resolve-an-uncertain-write)).

## Limitations

- No automatic dead-node replacement; failed nodes remain in the directory
  until explicitly decommissioned (decommissioning an unreachable node is not
  yet end-to-end qualified).
- Torn-slot WAL quarantines require node replacement rather than local repair.

## Verify restart behavior locally

On macOS or Linux, run the [three-process test](../../internal/raftservice/process_rf3_test.go)
on a filesystem that supports strict allocation.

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
barrier and catch up after the connections reopen. All three voters run
on one host over loopback in the local test.

The [CI guest partition job](../../.github/workflows/clock-fault-matrix.yml)
also runs this benchmark across three Linux VMs. Each has its own kernel,
ext4 disk and network interface. Bridge rules drop traffic between the
leader and both peers while the coordinator can still reach every guest.
The job checks both packet counters and records the three boot IDs.
The VMs share one physical runner.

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
