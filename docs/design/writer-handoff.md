# Move the writer to another host

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

Use this procedure to switch from one standalone writer to another.
**Release permanently disables writes on the original disk.** Take and
verify a backup first. Set up a [publisher and mirrors](live-snapshots.md#follow-a-durable-database)
before arranging the switch.

**Invariant.** One transfer name and journal position has at most one
owner. The source is fenced only while the ledger shows a candidate
`ready` at that exact position, and a candidate becomes the owner only
through one conditional update of that ledger row. Every other candidate
gets `ErrSuperseded` and may never accept writes.

## Transfer a live database between hosts

Use a separate quorum-backed SQL ledger with atomic conditional updates.
Call `snapshot.InitLedger(ctx, control)` once. Each worker needs its own
control session and the same unique transfer name. Keep the ledger,
candidate directories and publisher under trusted administrative control.

1. Bring each mirror to the intended position. On each candidate call
   `h := snapshot.Handoff{Name: "orders-move-1", Ledger: control}` and
   `h.Promote(ctx, root, mirror.Position(), dst)`. This restores a private
   copy, records readiness and waits for release. Give each host its own
   disk and a new destination. Never copy a staged owner marker.
2. Stop the publisher loop. Call
   `h.Release(ctx, pub)` on the publisher with the same transfer name.
   The final check rejects a stale cut or missing readiness with
   `ErrNotReady` (`no standby staged at this position`). If writes
   advanced, catch up and stage the new position before retrying.
3. Release permanently fences the original catalog and closes its session.
   After the ledger records release, one candidate automatically claims
   ownership and renames its staged directory to `dst`, which then holds
   `data.vdb` and the table files. Others return `ErrSuperseded`
   (`another standby owns the handoff`).
   Redirect clients only after promotion succeeds.

### Recover a stalled handoff

A timeout cannot prove that the original writer stopped. Check the
ledger and preserve the disks that hold the decision.

| Last known state | Safe action |
| --- | --- |
| Candidate cancelled while waiting | Keep its staged copy and readiness record until the transfer resolves. |
| Source fenced on disk, release missing from the ledger | On the original disk call `h.Resume(ctx, originalCatalogPath, pos)`. |
| Winner claimed ownership, then stopped | Repeat `Promote` on the winning disk with the same destination. |
| Candidate lost the race | Treat `ErrSuperseded` as final. Only the winner may accept writes. |

### Verify handoff under a network partition

The [snapshot promotion workflow](../../.github/workflows/snapshot-promotion.yml)
boots a publisher, two mirrors and a control ledger as four Linux guests on
one GitHub Actions runner. Each guest has its own kernel and ext4 disk.
The guests share a private bridge without an uplink. Snapshot transfers
use HTTPS and a fresh bearer token. Ledger connections use mutual TLS.
The workflow generates credentials per run and uploads only test logs.

The test drops packets in both directions for one mirror. It checks that
the isolated mirror stays at its last complete position while the other
receives a two-table transaction. The publisher then stages an oversized
frame with 26,624 wide rows. Before it can send the body, another table
receives 5,120 wide rows and rotates its journal. The publisher must discard
the partial frame, retry exactly once and keep the original seed.

The publisher runs 32 prepared columnar updates before the link heals
and 32 more after both mirrors agree and one stops. Each update must
advance the WAL on the original seed. After a fenced handoff and publisher
exit, the promoted database must return both sets of wide rows, preserve
writes on either side of the rotation and accept new writes to both layouts.

The workflow runs on every push to `main`, on pull requests that touch
`snapshot/`, `internal/dbimage/`, `internal/storeio/`, `internal/columnbatch/`,
`store/durable/`, `sql/driver/` or the workflow scripts, and on manual dispatch.
The evidence includes four distinct kernel boot IDs, packet-drop counters and journal positions.
This checks a planned handoff on independent virtual hosts. It does not
simulate independent physical machine failures or qualify RF3 election
latency.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| Release before any candidate is ready fails, two concurrent candidates produce one owner and one `ErrSuperseded`, and the winner can repeat `Promote`. | `TestJournalHandoff` in [handoff_test.go](../../snapshot/handoff_test.go) |
| A source fenced on disk without a ledger release is recovered with `Resume` at the fenced position only. | `TestJournalInterruptedRelease` |
| Lost ledger replies never grant ownership twice. | `TestHandoffLostReplies` in [handoff_poll_test.go](../../snapshot/handoff_poll_test.go) |
| After an interrupted release, a stale position cannot claim. | `TestHandoffSuffixSurvivesInterruptedRelease` |
| The role each guest runs in the partition workflow. | `TestSnapshotNetworkNode` in [network_test.go](../../snapshot/network_test.go) |

See the [handoff implementation](../../snapshot/handoff.go).
