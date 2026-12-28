# Standalone writer handoff

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

Handoff transfers write ownership from one standalone host to another through a
quorum-backed control ledger. **Release permanently disables writes on the
original disk**, so take and verify a backup and set up a
[publisher and mirrors](live-snapshots.md#follow-a-durable-database) before
initiating a transfer.

**Invariant.** A given transfer name and journal position has at most one
owner. The source is fenced only while the ledger records a candidate as
`ready` at that exact position, and a candidate claims ownership through a
single conditional update on that ledger row. Every losing candidate receives
`ErrSuperseded` and may never accept writes.

## Transfer a live database between hosts

Provision a separate quorum-backed SQL ledger that supports atomic conditional
updates, and initialize it once with `snapshot.InitLedger(ctx, control)`. Each
worker opens its own control session using the same unique transfer name, with
the ledger, candidate directories, and publisher kept under trusted
administrative control.

1. Catch each mirror up to the target position. On each candidate, call
   `h := snapshot.Handoff{Name: "orders-move-1", Ledger: control}` followed by
   `h.Promote(ctx, root, mirror.Position(), dst)`, which restores a private
   copy, records readiness in the ledger, and blocks until release. Give each
   host its own disk and a fresh destination directory; never copy a staged
   owner marker between hosts.
2. Stop the publisher loop and call `h.Release(ctx, pub)` on the publisher with
   the same transfer name. A stale cut or missing readiness is rejected with
   `ErrNotReady` (`no standby staged at this position`); if writes have
   advanced, catch up and stage the new position before retrying.
3. Release permanently fences the original catalog and closes its session. Once
   the ledger records the release, exactly one candidate claims ownership and
   renames its staged directory to `dst` (containing `data.vdb` and the table
   files), while all other candidates return `ErrSuperseded` (`another standby
   owns the handoff`). Redirect clients only after promotion returns success.

### Recover a stalled handoff

Because a timeout cannot prove that the original writer has stopped, inspect
the control ledger and preserve the disks holding the durable decision:

| Last known state | Safe action |
| --- | --- |
| Candidate cancelled while waiting | Retain its staged copy and readiness record until the transfer resolves. |
| Source fenced on disk, release missing from the ledger | On the original disk, call `h.Resume(ctx, originalCatalogPath, pos)`. |
| Winner claimed ownership, then stopped | Repeat `Promote` on the winning disk with the same destination. |
| Candidate lost the race | Treat `ErrSuperseded` as final; only the winner may accept writes. |

### Verify handoff under a network partition

The [snapshot promotion workflow](../../.github/workflows/snapshot-promotion.yml)
boots a publisher, two mirrors, and a control ledger as four Linux guests on a
single GitHub Actions runner, each with its own kernel and ext4 disk on a
private uplink-free bridge. Snapshot transfers use HTTPS with a per-run bearer
token, ledger connections use mutual TLS, and only test logs are uploaded.

During the test, packets are dropped bidirectionally for one mirror so it
remains at its last complete position while the healthy mirror receives a
two-table transaction. The publisher then stages an oversized frame containing
26,624 wide rows; before it sends the body, another table receives 5,120 wide
rows and rotates its journal, forcing the publisher to discard the partial
frame, retry exactly once, and preserve the original seed.

The publisher also runs 32 prepared columnar updates before the partition heals
and 32 more after both mirrors agree and one stops; every update must advance
the WAL on the original seed. After a fenced handoff and publisher exit, the
promoted database must expose both sets of wide rows, preserve writes on both
sides of the rotation, and accept new writes to both table layouts.

The workflow runs on every push to `main`, on pull requests touching
`snapshot/`, `internal/dbimage/`, `internal/storeio/`, `internal/columnbatch/`,
`store/durable/`, `sql/driver/`, or the workflow scripts, and on manual
dispatch. Run artifacts record four distinct kernel boot IDs, packet-drop
counters, and journal positions. This validates a planned handoff across
independent virtual hosts; it does not simulate independent physical machine
failures or qualify RF3 election latency.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| Release before any candidate is ready fails, two concurrent candidates produce one owner and one `ErrSuperseded`, and the winner can repeat `Promote`. | `TestJournalHandoff` in [handoff_test.go](../../snapshot/handoff_test.go) |
| A source fenced on disk without a ledger release is recovered with `Resume` at the fenced position only. | `TestJournalInterruptedRelease` |
| Lost ledger replies never grant ownership twice. | `TestHandoffLostReplies` in [handoff_poll_test.go](../../snapshot/handoff_poll_test.go) |
| After an interrupted release, a stale position cannot claim. | `TestHandoffSuffixSurvivesInterruptedRelease` |
| The role each guest runs in the partition workflow. | `TestSnapshotNetworkNode` in [network_test.go](../../snapshot/network_test.go) |

See the [handoff implementation](../../snapshot/handoff.go).
