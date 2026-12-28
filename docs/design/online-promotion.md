# Online promotion to three replicas

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

Online promotion bootstraps a three-replica Raft cluster from a live
standalone database while the source continues accepting writes. **Cutover
permanently disables writes on the source**, so verify a backup first.

**Invariant.** At most one side accepts writes at any moment. A candidate may
serve only after claiming the handoff ticket at the exact final journal
position it verified, and the source is fenced before that ticket is released.

Install both [cluster binaries](../operations/local-cluster.md) and configure
the [journal publisher](live-snapshots.md#publish-the-journal) together with a
[separate control ledger](writer-handoff.md).

## Bootstrap RF3 from a live publisher

The candidate builds a new three-process cluster while the standalone database
keeps serving; the final cutover still pauses writes briefly and requires
clients to reconnect. By default all three voters run on the candidate host,
though [multi-host voter placement](promotion-voters.md) is supported.

### Before you start

- Include `USING columnar` in each columnar table declaration. While a local
  journal cursor is open, ordinary inserts, updates, and deletes on columnar
  tables share the same durable redo stream as row tables. Replicas preserve
  their columnar layout, and the final cut captures writes committed after the
  last readiness check.
- Opening a live cursor materializes storage and a journal for every empty
  table (both row and columnar) so that the first insert can stream on the
  original seed, even inside a multi-table transaction. Budget startup time and
  disk space for tables that may remain empty; their files remain on the source
  if promotion is cancelled.
- Direct multi-row `INSERT ... VALUES` statements can span journal batches. The
  source [stages the statement](../transactions.md#large-transactions) and
  emits its committed chunks together, requiring disk space for the staging
  file. Ordinary columnar batches can cross a leaf split on the same seed, so
  keep the publisher polling during bulk writes.
- The newest local cursor per columnar table can cross multiple leaf splits
  between polls. The source retains only the journal suffix not yet
  acknowledged by the publisher (a caught-up cursor retains only the split
  boundaries), and the publisher verifies sequences, checksums, and split
  generations before transmitting batches.
- Ordinary row and columnar checkpoints can recycle the source journal without
  losing pending batches: when a checkpoint covers the exact journal tip, the
  newest local cursor retains those records until acknowledged so a poll can
  replay them even before the next write. After recycling, the publisher
  appends at the mirror's previous end while the source resumes at offset zero
  without overwriting earlier destination data. If every write was already
  copied, a cut for another table accepts the confirmed checkpoint without
  retransmitting those writes (a missing or mismatched boundary still forces a
  new seed). A checkpoint adds no row or generation to the mirror and does not
  expand the mirror journal's capacity; afterward, `Next` resumes emitting
  individual commits at separate positions, rewriting generation and checksum
  in private memory when a split incremented the source generation without
  changing a row.
- Budget **1 MiB of retention memory per tracked table**. When records and
  boundaries together exceed that budget, the source spills records to a
  private file in the process temporary directory (unnamed on Linux when
  supported, otherwise created exclusively and unlinked before writing). The
  file wraps into space freed by acknowledged records, borrowing a 64 KiB block
  from the snapshot/WAL transfer pool for each copy. The process maintains one
  fixed block and retains up to eight spares after concurrent transfers
  (576 KiB idle cap); additional concurrent borrowers allocate temporary
  blocks. An idle spill retains no transfer block. Once at most 64 KiB remains,
  the source borrows a retention buffer from the split writer's pool and closes
  the file only after reading the entire suffix (short reads return the buffer
  and leave the spill intact for retry, including when a concurrent split
  captures the same data during sync). After the publisher catches up, any
  boundary array larger than 64 KiB shrinks to two slots (deferred while a
  replay is pinned), and closing the cursor releases any remaining spill. Each
  table retains at most 30,720 split or checkpoint boundaries even when record
  payloads are small. Recovery validates the starting position with a borrowed
  64 KiB block and decodes boundaries directly into the tracker (old and new
  arrays may coexist briefly during growth). Allow up to 512 MiB of temporary
  disk per spilling table in addition to frame buffers and SQL writer memory.
- A missing or damaged scratch file forces a fresh image, though local commits
  do not depend on scratch durability. Plan for a new seed as well if a
  boundary list or mirror journal fills or another physical rewrite interrupts
  replay. For [oversized cuts](live-snapshots.md#oversized-cuts) within or
  across tables, the publisher writes one frame directly to the WAL, borrowing
  ordinary journal prefixes and pinning split spills in the same cut while
  writers continue appending; on rotation it retries once per affected journal
  using retained split history. Exhausting spill space can force a new seed on
  the next cut, and staging failures can leave replay holding writer locks.
- Multi-table commits can cross a columnar leaf split on the same seed. The
  publisher verifies the prepare against its decision in the same cut and
  adjusts both generation numbers in the private frame while leaving source
  files unchanged; missing or mismatched decisions require a fresh seed, and
  adding a table after seeding still alters the catalog layout.
- Verify the [schema restrictions](local-promotion.md#check-before-you-move)
  and [routine transfer rules](offline-promotion.md#how-procedures-and-triggers-move).
  Keep the catalog and journal history stable, because an untracked journal
  recycle or schema change can invalidate the seed. Before fencing, restart a
  broken transfer with a fresh name, workspace, and snapshot.
- Run compatible builds across the publisher, candidates, and control ledger;
  initialize an independent linearizable ledger with `snapshot.InitLedger`.
- Give each candidate a private disk and the same fresh handoff name, and
  never clone a prepared workspace or reuse its identity.

### Metadata during restart

When a candidate revisits existing bootstrap manifests after a restart on
Linux or macOS, it compares files up to 4 MiB in 8 KiB chunks: unchanged files
remain untouched, while modified files are replaced via synced private temp
file, rename, and directory sync. This check covers bootstrap metadata only and
does not replace journal checksums or voter receipts. Run
`go test ./internal/dbimage -bench MetadataComparison -benchmem` to measure the
comparison alone on a 256 KiB manifest.

### Start the publisher

Serve `pub.Handler(token)` over HTTPS on the source using a dedicated local
session, and drive cutover with `Cutover` instead of `pub.Follow`:

```go
handoff := snapshot.Handoff{Name: "orders-move-1", Ledger: control}
return handoff.Cutover(ctx, pub, 100*time.Millisecond)
```

Application sessions stay open during seeding. The publisher captures
concurrent writes, waits for a verified candidate, takes the final journal cut
under the source writer locks, and syncs the final changes before permanently
fencing the source. Keep the HTTPS server online until the candidate confirms
that exact position; existing sessions can no longer write and must reconnect.

### Start each candidate

Choose a short workspace path so Unix domain sockets fit within path limits,
and supply the following environment variables:

| Variable | Value |
| --- | --- |
| `VIBEDB_SNAPSHOT_TOKEN` | Bearer token accepted by the HTTPS publisher |
| `VIBEDB_LEDGER_CERT` | Path to the worker's client certificate |
| `VIBEDB_LEDGER_KEY` | Path to its private key |

The ledger endpoint must serve native SQL over TLS 1.3, validate client
certificates, and authorize the worker; the worker trusts system roots. All
addresses behind the ledger endpoint must serve a single linearizable
database.

If a remote candidate loses its ledger connection during a long seed or after
the ledger accepts its claim, it reconnects up to four times (10-second
network deadline per poll) and rechecks the same ticket under its original
candidate ID. An ambiguous reply never permits serving; if reconnects fail,
restart the same command against the same workspace.

Pass `--serve` from the initial invocation to prepare SQL before cutover. A
candidate with a pending cut created without `--serve` refuses it later with
`finish static pending promotion without --serve`, while one started with it
must retain it (`resume live Raft promotion with --serve`).

```sh
vibedb cluster promote --root /data/move \
  --from https://backup.example --handoff orders-move-1 \
  --ledger control.example:8444 --pg-listen 127.0.0.1:7432 \
  --table-schema orders.sql
```

Upon claiming ownership, the candidate prints
`active <workspace>/rf3-<16 hex digits>` (the cluster root inside the
workspace) and, when `--serve` is set, continues running. Runtime failures
print `online promotion <error>` and exit with status 1; invalid flag
combinations print `cluster promote:` with the reason and usage and exit with
status 2.

A standby supervisor can run on the same host with `--standby` and matching
credentials while promotion is active. It polls the kernel lock every 25 ms,
verifies the lock file identity before taking over, and resumes the saved cut
only after acquiring the lock; timeouts or network partitions cannot transfer
ownership.

Once the job is durably active, restarts validate the original arguments,
schema files, and retained workspace (keep the original URL and ledger address
in the command, though both endpoints and their credentials may now be
offline). A prepared job still requires a ledger decision, including after a
crash immediately following a claim.

Remote candidates must use their own empty workspaces and start before release;
after a claim, retain the winner's disk for supervisor recovery.
[Independently managed voters](promotion-voters.md#keep-serving-after-candidate-loss)
keep serving after both activate even if the candidate disappears, and with
[ledger recovery](promotion-voters.md#recover-a-missing-activation-decision)
they can finish activation after a committed claim. With receiver `--standby`,
they can wait for release after losing the supervisor whenever their exact
checkpoint holds a ready ticket—even if their owner row still points to an
earlier cut on the same seed—claiming only upon a verified fence or release.
If both standby processes stop,
[restart from the original voter disks](promotion-voters.md#restart-both-standbys-without-the-supervisor).

### `--serve` execution sequence

1. Three nodes start system and user groups while the standalone source keeps
   serving writes, and the gateway registers tables in a private catalog and
   checks leadership.
2. Each PostgreSQL endpoint recovers writers and transaction state and runs
   startup plus `SELECT 1` over a private in-process connection. On Unix,
   preflight binds both native and PostgreSQL ports without listening; other
   platforms bind after activation.
3. `Cursor.CatchUp(ctx)` reads a single fixed HTTPS response, validating each
   frame in a reused buffer and syncing once before advancing its position. If
   the stream breaks, retrying from `Position()` reuses the verified prefix.
4. The supervisor submits each cut through the private gateway and waits for
   Raft. Two workers may apply independent groups from the final multi-table
   window concurrently, sharing one 64 KiB window; both must acknowledge
   before the supervisor advances.

### Verify the switch

If a candidate has already registered the final position, its ticket transitions
from `ready` to `released`. If the publisher fenced the source while the final
changes were still in flight, it records `fenced`, and only a candidate that
verified the exact final cut may claim it. Keep the publisher reachable until a
candidate acknowledges that position, and upgrade candidates before the
publisher so they recognize the `fenced` state.

The supervisor deletes its private transfer mirror and restored seed only after
the active job is durable (retrying failed cleanups on restart), while
retaining the position, job, and voter files together for restarts. The
publisher and separate backups are untouched. The CLI allows HTTPS seeds to
stream longer than 30 seconds, though a 30-second read stall still interrupts
the transfer.

Once ownership is confirmed and the active job is durable, nodes recheck the
manifest and open their prepared listeners. Keep the supervisor running: the
`active` line confirms ownership, but clients must verify SQL readiness
separately and reconnect. Without `--serve`, start
`vibedb cluster dev --root <printed-root> --pg-listen 127.0.0.1:7432` and wait
for quorum before redirecting clients. See
[cutover measurements](promotion-costs.md) for the interval between the last
source write and the first acknowledged cluster write.

### Resume an interrupted online promotion

Each candidate creates its private voters once and replays committed puts and
deletes (including multi-table decisions) from the journal, recording a
durable pending position so a replacement worker can repeat an interrupted
cut. Replay groups writes by table and keeps the last change per key within a
window of up to 512 rows and 64 KiB of key and value data (larger journal
batches bypass that window); the private gateway slices each flush into
proposals of at most 256 mutations and 64 KiB of keys and values.

Candidates started with `--serve` must be resumed with `--serve`. Once the job
records Raft ownership of the tables, the supervisor refuses direct file
edits. Before sending a cut, it persists the pending position together with
the previous committed position in one record, and after the final cut it
persists completion together with activation. A supervisor dying between a
Raft acknowledgment and that next record causes its replacement to replay the
pending cut against the private groups; direct node startup likewise rejects
any job with a pending cut.

Both modes store a decoder checkpoint in the same checksummed job record as
the applied position. On restart, a replacement reader checks the local WAL
trailer against that position and verifies subsequent frames from there,
falling back to a full scan from the snapshot base on a missing or stale
checkpoint and stopping on a missing or damaged trailer. The private HTTPS
mirror uses the same checkpoint after replaying any pending cut, validating the
suffix, discarding only an incomplete final frame, and refusing to publish
skipped history over HTTP; a changed snapshot base always forces full
verification of the new base's WAL. Because a checkpoint attests only to what
the job applied and cannot detect later corruption inside an earlier frame,
ordinary cursors and backup restores still verify the full requested chain.

The private gateway returns the checkpoint after its final Raft flush as a
65-byte acknowledgment: version `3`, the 16-byte transaction marker ID, the
epoch and recycle count as little-endian `uint64` values, and a 32-byte
SHA-256 digest covering those 33 bytes followed by the canonical position
string. The job stores those bytes as a JSON array. A legacy one-byte
acknowledgment (`2`) disables the shortcut, and a truncated version `3` reply
leaves the prior durable position intact. Remote voters retain their existing
position protocol and may fall back to the verified scan.

Without `--serve`, two workers and the supervisor checkpoint the three replicas
concurrently, advancing the saved position once row counts and digests agree
and changed roots verify; recovery checks the full inventory when replaying an
interrupted cut. The supervisor holds one table's three SQL handles at a time,
checking identity and row count when opening a group. Allow time for startup
checks and quorum election when starting the cluster after fencing.

### Recover the fenced publisher

If the publisher exits after fencing, call
`handoff.OpenFencedCursor(originalCatalogPath, repositoryRoot)` on its disk
and serve the returned cursor's handler at the original address. The cursor
validates the journal end against the source fence and cannot accept writes.
Call `handoff.Resume(ctx, originalCatalogPath, cursor.Position())` once a
candidate is ready, continuing to serve and retrying after catch-up if it
returns `snapshot.ErrNotReady`, and close the cursor after release.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A dropped ledger reply after registration or claim is reconciled on a fresh native connection. | `TestPromotionReconnectLedger` in [promotion_ledger_test.go](../../cmd/vibedb/promotion_ledger_test.go) |
| A candidate seeds, catches up and claims without `--serve`. | `TestPromotionOnline` in [promotion_online_test.go](../../cmd/vibedb/promotion_online_test.go) |
| A supervisor killed at each stage is replaced and the replacement resumes. | `TestPromotionOnlineExit` |
| With `--serve`, writes continue on the source until the fence and the first cluster write is acknowledged. | `TestPromotionContinuous` in [promotion_continuous_test.go](../../cmd/vibedb/promotion_continuous_test.go) |
| A candidate restarted part way resumes. | `TestPromotionContinuousResume` |
| A pending cut is replayed after its completion record was lost. | `TestPromotionRaftCheckpointReplay` in [promotion_checkpoint_test.go](../../cmd/vibedb/promotion_checkpoint_test.go) |
| The replay window keeps its bounds and the last write per key. | `TestTailWindow` in [promotion_batch_test.go](../../internal/promotionbatch/promotion_batch_test.go) |
| An occupied SQL port prevents readiness before cutover. | `TestPromotionOccupiedSQLPortPreventsReadiness` in [promotion_port_unix_test.go](../../internal/gatewayruntime/promotion_port_unix_test.go) |

See [online promotion](../../cmd/vibedb/promotion_online.go) for the supervisor.
