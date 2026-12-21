# Move a running database to three replicas

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

**Cutover permanently disables writes on the source.** Verify a backup
first.

**Invariant.** At most one side accepts writes at any moment. A candidate
may serve only after it claims the handoff ticket at the exact final
journal position it verified, and the source is fenced before that ticket
is released.

Install both [cluster binaries](../operations/local-cluster.md).
Use the [journal publisher](live-snapshots.md#publish-the-journal) and a
[separate control ledger](writer-handoff.md).

## Bootstrap RF3 from a live publisher

Prepare a new three-process cluster while the standalone database accepts
writes. The final switch still interrupts writes and requires clients to
reconnect. By default all three voters run on the candidate host. You can
[place voters on separate hosts](promotion-voters.md).

### Before you start

- Include `USING columnar` in each columnar table declaration.
  While a local journal cursor is open, ordinary inserts, updates and
  deletes on columnar tables use the same durable redo
  stream as row tables. The replicas keep their columnar layout. The
  final cut includes writes made after the last readiness check.
- Opening a live cursor creates storage and a journal for each empty
  table, including row and columnar tables. This lets the first insert
  stream from the original seed, even in a multi-table transaction.
  Budget startup time and disk space for tables that may stay empty.
  Their files remain on the source if you cancel promotion.
- A direct multi-row `INSERT ... VALUES` can span journal batches.
  The source [stages the statement](../transactions.md#large-transactions)
  and sends the committed chunks together. Allow disk space for the
  staging file. Ordinary columnar batches can cross a leaf split on
  the same seed. Keep the publisher polling during bulk writes.
- The newest local cursor per columnar table can cross several leaf
  splits between polls. The source retains only the journal suffix the
  publisher has yet to acknowledge. A caught-up cursor needs only the
  split boundaries. The publisher verifies sequences, checksums and
  split generations before it sends the batches.
- An ordinary row or columnar checkpoint can recycle the source journal
  without losing pending batches. When the checkpoint covers the exact
  journal tip, the newest local cursor keeps those records until the publisher
  acknowledges them. A poll can replay them even before the next write.
  After recycling, the publisher appends at the mirror’s previous end.
  The source can start writing at offset zero without overwriting
  earlier changes at the destination.
  If the publisher already copied every write, a cut for another table
  accepts the confirmed checkpoint without sending those writes again.
  A missing or mismatched boundary still requires a new seed.
  A checkpoint adds no row or generation to the mirror and does not
  extend the mirror journal's capacity. After the boundary, `Next`
  can save independent updates at separate positions again. It rewrites
  the generation and checksum in private memory when a split advanced
  the source generation without changing a row.
- Budget **1 MiB of retention memory per tracked table**. When records
  and boundaries no longer fit together, the source moves records to a
  private file in the process temporary directory. Linux uses an unnamed
  file when the filesystem supports it. Otherwise the source creates
  the file exclusively and unlinks it before writing data.
  The file wraps into space freed by acknowledged records. Each copy
  borrows a 64 KiB block from the same pool as snapshot and WAL transfers.
  The process has one fixed block and retains up to eight spares after
  concurrent transfers. That bounds idle transfer storage at 576 KiB.
  Additional simultaneous borrowers get temporary blocks.
  An idle spill keeps no transfer block. When at most 64 KiB remains,
  the source borrows a retention buffer from the split writer's pool.
  It closes the file only after reading the entire suffix. A short read
  returns the buffer and leaves the spill available for retry.
  This also works when a new split captured the same data during sync.
  Once the publisher catches up, a boundary array larger than 64 KiB
  shrinks to two slots. A pinned replay defers this until release.
  The next burst can use the recovered memory before spilling again.
  Closing the cursor releases any remaining spill.
  Each table can retain up to 30,720 split or checkpoint boundaries.
  This limit applies even when the record payload is small. Recovery
  checks the starting position with a borrowed 64 KiB block. Restore
  decodes boundaries directly into the tracker. If more frames follow,
  the old and new arrays can coexist briefly during growth.
  Allow up to 512 MiB of temporary disk per spilling table. Frame
  buffers and the SQL writer use additional memory.
- A missing or damaged scratch file forces a fresh image. Local commits
  do not depend on scratch durability. Also allow time for a new seed
  when a boundary list or mirror journal fills, or another physical
  rewrite interrupts replay. For [oversized cuts](live-snapshots.md#oversized-cuts)
  within or across tables, the publisher writes one frame directly to the WAL.
  It can borrow ordinary journal prefixes and pin split spills in the
  same cut. Writers can append during replay. After a rotation the publisher
  retries once per affected journal using retained split history.
  Exhausting spill space can force a new seed on the next cut. If staging
  fails, replay can still hold writer locks.
- Multi-table commits can cross a columnar leaf split on the same seed.
  The publisher checks the prepare against its decision in the same cut,
  then adjusts both generation numbers in the private frame. The source
  files stay unchanged. Missing or mismatched decisions require a fresh
  seed. Adding a table after seeding still changes the catalog layout.
- Check the [schema restrictions](local-promotion.md#check-before-you-move). Read [how routines move](offline-promotion.md#how-procedures-and-triggers-move).
  Keep the catalog and journal history stable. An untracked journal recycle or changed schema
  can invalidate the seed. Before fencing, restart a broken transfer with
  a fresh name, workspace and snapshot.
- Use compatible builds on the publisher, candidates and control ledger.
  Initialize an independent linearizable ledger with `snapshot.InitLedger`.
- Give every candidate a private disk and the same fresh handoff name.
  Never clone a prepared workspace or reuse its identity.

### Metadata during restart

A candidate may revisit the same bootstrap manifests after a restart.
On Linux and macOS it compares existing files up to 4 MiB in 8 KiB
chunks. An identical file stays in place. For a changed file the
candidate syncs a private replacement, renames it and syncs the
directory. This check covers bootstrap metadata only. It does not
replace the journal checksums or voter receipts.

Run `go test ./internal/dbimage -bench MetadataComparison -benchmem`
to measure the comparison alone on a 256 KiB manifest.

### Start the publisher

On the source, serve `pub.Handler(token)` over HTTPS as in the cursor
example. Use a dedicated local session. Run this call instead of
`pub.Follow` when you intend to transfer ownership.

```go
handoff := snapshot.Handoff{Name: "orders-move-1", Ledger: control}
return handoff.Cutover(ctx, pub, 100*time.Millisecond)
```

Leave application sessions open. The publisher captures writes made during
seeding, waits for a verified candidate, then takes the final journal cut
under the source writer locks. It syncs the last changes before permanently
fencing the source. Keep HTTPS available until the candidate confirms that
exact position. Existing sessions can no longer write and must reconnect.

### Start each candidate

Use a short workspace path so the Unix socket fits. Set these environment
variables before running the command.

| Variable | Value |
| --- | --- |
| `VIBEDB_SNAPSHOT_TOKEN` | Bearer token accepted by the HTTPS publisher |
| `VIBEDB_LEDGER_CERT` | Path to the worker's client certificate |
| `VIBEDB_LEDGER_KEY` | Path to its private key |

The ledger endpoint must serve native SQL over TLS 1.3, verify the client
certificate and authorize the worker. The worker trusts system roots.

A remote candidate can lose the ledger connection during a long seed
or after the ledger has accepted its claim. The worker reconnects up to
four times and checks the same ticket with its original candidate ID.
A poll has a ten-second network deadline. An ambiguous reply alone
never permits serving. If reconnects fail, restart the same command with
the same workspace. All addresses behind the ledger endpoint must serve
one linearizable database.

Add `--serve` to prepare SQL before cutover. Add it from the first
invocation: a candidate that has a cut pending without it refuses it
later with `finish static pending promotion without --serve`, and one
that started with it must keep it (`resume live Raft promotion with
--serve`).

```sh
vibedb cluster promote --root /data/move \
  --from https://backup.example --handoff orders-move-1 \
  --ledger control.example:8444 --pg-listen 127.0.0.1:7432 \
  --table-schema orders.sql
```

Once the candidate owns the database it prints
`active <workspace>/rf3-<16 hex digits>`, the root of the new cluster,
which is a directory inside the workspace. With `--serve` the process
keeps running after that line. A failure prints `online promotion
<error>` and exits with status 1. A wrong combination of flags prints
`cluster promote:` and what is wrong, then the usage, and exits with
status 2.

Run the same command with `--standby` on the same host. Supply the same
credentials while promotion is in progress. The standby checks the kernel
lock every 25 ms and verifies the lock file identity before taking over.
It resumes the saved cut only after acquiring the lock. A timeout or
network partition cannot transfer ownership.

After the job is durably active, a restart checks the original arguments,
schema files and retained workspace. Keep the original URL and ledger
address in the command. The publisher and ledger can be offline and
their credentials can be retired. A prepared job still requires a ledger
decision, including when a prior coordinator died immediately after a claim.

A candidate on a different host must use its own empty workspace. Start
it before release. After a claim, keep the winner's disk for supervisor recovery.
[Independently managed voters](promotion-voters.md#keep-serving-after-candidate-loss)
can continue serving after both activate, even if the candidate disappears.
With [ledger recovery](promotion-voters.md#recover-a-missing-activation-decision),
they can also finish activation after a committed claim. With receiver
`--standby` they can wait for release after losing the supervisor when
their exact checkpoint has a ready ticket, even if their owner row still
points to an earlier cut on the same seed. Only a verified fence or
release lets them claim that position.
If both standby processes stop, [restart from the original voter disks](promotion-voters.md#restart-both-standbys-without-the-supervisor).

### What happens with `--serve`

1. Three nodes start system and user groups while the original database
   still serves writes. The gateway registers tables in a private catalog
   and checks leadership.
2. Each PostgreSQL endpoint recovers writers and transaction state. It tests
   startup and `SELECT 1` over a private in-process connection. On Unix
   preflight binds both native and PostgreSQL ports without listening.
   Other platforms bind after activation.
3. `Cursor.CatchUp(ctx)` consumes one fixed HTTPS response. The mirror
   checks each frame and reuses its buffer, then syncs once before advancing
   its position. If the stream breaks, retry from `Position()` to reuse
   the verified prefix.
4. The supervisor sends each cut through the private gateway and waits
   for Raft. Two workers can apply independent groups from the final
   multi-table window. Both must acknowledge before the supervisor moves
   on. They share one 64 KiB window.

### Verify the switch

If a candidate already registered the final position, the ticket moves
from `ready` to `released`. If the publisher has fenced the source while
the last changes are still in flight, it records `fenced`. Only a candidate
that verified the exact final cut can claim it. Keep the publisher online
until a candidate acknowledges that position. Upgrade candidates before
the publisher so they understand the `fenced` state.

The supervisor removes its private transfer mirror and restored seed
only after the active job is durable. Restart uses the retained position,
job and voter files. Keep them together. A failed cleanup is retried
on restart. The publisher and separate backups are untouched.

The CLI allows an HTTPS seed to stream for more than 30 seconds. A
30-second read stall still interrupts the transfer.

Once ownership is confirmed and the active job is durable, the nodes
recheck the manifest and open their prepared listeners. Keep the supervisor
running. The `active` message confirms ownership. Confirm SQL readiness
separately before redirecting clients. Existing connections must reconnect.

Without `--serve`, use the root printed with `active` to start
`vibedb cluster dev --root <printed-root> --pg-listen 127.0.0.1:7432`.
Wait for quorum before redirecting clients.

See [cutover measurements](promotion-costs.md) for the time between the
last source write and the first acknowledged cluster write.

### Resume an interrupted online promotion

Each candidate builds its private voters once. It replays committed puts
and deletes from the journal, including multi-table decisions. A durable
pending position lets a replacement worker repeat an interrupted cut.
Replay groups writes by table and keeps the last change per key
within a window of up to 512 rows and 64 KiB of key and value data.
Larger journal batches bypass that window. The private gateway cuts
every flush into proposals of at most 256 mutations and 64 KiB of keys
and values.

With `--serve`, resume a stopped candidate with `--serve` again. Once the job
records that Raft owns the tables, the supervisor refuses direct edits to
the files. Before sending a cut, the supervisor saves its pending position
and the previous committed position in one durable record. After the last
cut, it records completion together with activation. If the supervisor dies
after a Raft acknowledgment but before that next record, the replacement
replays the pending cut on the private groups. Direct node startup also
rejects a job with a pending cut.

Both modes save a decoder checkpoint in the same checksummed job record
as the applied position. A replacement reader checks the local WAL trailer
against that position and verifies every new frame from there. A missing
or stale checkpoint triggers a scan from the snapshot base. A missing or
damaged trailer stops replay. The private HTTPS mirror uses the same
checkpoint when it reopens after replaying any pending cut. It verifies
the suffix, discards only an incomplete final frame and refuses to publish
the skipped history over HTTP. A change of snapshot base always requires
full verification of the new base's WAL.

A checkpoint proves what the job applied. It cannot detect later damage
inside an old frame. Ordinary cursors and backup restores still check the
entire requested chain.

The private gateway returns the checkpoint after its final Raft flush.
Its 65-byte acknowledgement contains version 3, the 16-byte transaction
marker ID, the epoch and recycle count as little-endian uint64 values,
and a 32-byte SHA-256 digest of those 33 bytes followed by the canonical
position string. The job stores these bytes as a JSON array. A legacy
one-byte acknowledgement (2) clears the shortcut. A truncated version 3
reply leaves the previous durable position intact. Remote voters keep
their existing position protocol and can fall back to the verified scan.

Without `--serve`, two workers and the supervisor checkpoint the three
replicas concurrently. They advance the saved position after row counts
and digests agree and the changed roots verify. Recovery checks the full
inventory when replaying an interrupted cut. The supervisor holds one
table's three SQL handles at a time. Opening a group checks its
identity and row count.
Allow time for startup checks and quorum election when starting the
cluster after fencing.

### Recover the fenced publisher

If the publisher exits after fencing, call
`handoff.OpenFencedCursor(originalCatalogPath, repositoryRoot)` on its disk.
Serve the returned cursor's handler at the original address. The cursor
validates the journal end against the source fence and cannot accept writes.
Call `handoff.Resume(ctx, originalCatalogPath, cursor.Position())` when a
candidate is ready. Keep serving if it returns `snapshot.ErrNotReady` and
retry after catch-up. Close the cursor after release.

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
