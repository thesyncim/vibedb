# Move the writer to another host

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

Use this procedure to switch from one standalone writer to another.
**Release permanently disables writes on the original disk.** Take and
verify a backup first. Set up a [publisher and mirrors](live-snapshots.md#follow-a-durable-database)
before arranging the switch.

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
   The final check rejects a stale cut or missing readiness. If writes
   advanced, catch up and stage the new position before retrying.
3. Release permanently fences the original catalog and closes its session.
   After the ledger records release, one candidate automatically claims
   ownership and publishes `dst/data.vdb`. Others return `ErrSuperseded`.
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
receives a transaction. After healing the link, the test waits for both
mirrors to agree, stops one mirror and commits another transaction. It then
requests a fenced handoff, stops the publisher after release and verifies
replay and a new write on the promoted database.

Run the workflow manually to repeat the test. The evidence includes four
distinct kernel boot IDs, packet-drop counters and journal positions.
This checks a planned handoff on independent virtual hosts. It does not
simulate independent physical machine failures or qualify RF3 election
latency.

See [handoff implementation](../../snapshot/handoff.go) and [tests](../../snapshot/handoff_test.go).
