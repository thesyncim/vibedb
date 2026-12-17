# Back up a live session, mirror snapshots or promote a local database

[Documentation](../README.md) / [Design](README.md) / Local images

Use a session to capture a running database. Close the local database
only for offline capture or promotion with `--db`. Mirrors and restores read published
snapshots. Use the same VibeDB revision for
all commands. The examples assume the two [cluster binaries](../operations/local-cluster.md)
are on your PATH. Keep the staging and backup directories private.

## Choose a destination

| Goal | Operation | What happens to the source |
| --- | --- | --- |
| Capture a live database | Call `snapshot.Source{DB: db}.Save` | Other sessions stay open |
| Save an offline backup | Run `snapshot --db` | Reopens locally after the command |
| Mirror a backup across hosts | Run `snapshot --from` | Reads published versions over HTTPS |
| Restore a backup or create independent clones | Run `snapshot --restore` for each new directory | The backup stays immutable |
| Prepare RF3 while serving writes | Run `cluster promote --from` | Fences writes at the final journal cut |
| Promote a closed database | Run `cluster promote --db` | Permanently fenced at cutover |

## Capture a live session

Import `github.com/thesyncim/vibedb/snapshot`. Use the same call for
in-memory, local, native remote and distributed SQL sessions. The session
belongs to the caller. Close open cursors and finish transactions first.

```go
source := snapshot.Source{DB: db, Name: "orders"}
id, err := source.Save(ctx, "/backups/orders")
if err != nil {
    return err
}
return snapshot.Restore("/backups/orders", id, "./clone")
```

Open `./clone/data.vdb` with `vibedb.Open`. Restore always creates a new
local database. It never writes into an existing database or deploys a
cluster. Keep a separate copy of the repository on another host.

For continuous capture, give the loop its own session. For a live local
database, use `driver.Open` from `github.com/thesyncim/vibedb/sql/driver`
once and call `NewSession(ctx)` on the same handle for each worker.
Opening the file a second time would contend for the writer lease.

```go
source := snapshot.Source{
    DB: backupSession, Name: "orders",
    OnError: func(err error) { log.Printf("snapshot attempt failed %v", err) },
}
return source.Run(ctx, "/backups/orders", 5*time.Second, func(id string) {
    log.Printf("published %s", id)
})
```

The calling goroutine runs each attempt and callback. Cancel the context
to stop. A single-consumer session cannot run application queries during
`Run`. Use `Save` between writes on an isolated memory session.

| Source | Capture and recovery |
| --- | --- |
| Local session | Stages a consistent copy of the catalog, jobs, table files, recovery journals and transaction decisions. The catalog and table locks cover staging. Hashing, replay and verification run on the private copy after release. Without filesystem cloning, staging can pause writers for a full copy. The repeating loop skips unchanged generations. |
| In-memory session | Writes primary-key tables into private durable files in bounded batches. Synthetic keys, views, sequences and columnar tables are unsupported. |
| Native remote or distributed session | Copies visible declared tables in one repeatable-read transaction using ordered pages. Supports one declared primary key, simple scalar columns, exact indexes and foreign keys. Requires a transactional gateway. A backend offering only per-statement reads cannot provide this cut. |

Use the physical [cluster backup workflow](../operations/backup-restore.md)
for full cluster recovery. The portable export covers SQL table data and
the constraints above. It omits users, grants, job history, views, sequences
and cluster placement. It rejects unsupported table metadata such as
generated columns, defaults and checks. Local live capture refuses roles,
sequences and unfinished jobs. Verify the restored schema and data before
depending on a backup.

Live capture stores a version 2 manifest. A local version includes the
recovery journals needed for that cut. A mirror follows **completed cuts**.
Updates between polls can be combined and a failure can lose changes since
the last completed cut. Use a cursor for finer restore points. Live in-memory and portable
captures rebuild physical files and can transfer whole tables again.

## Follow a durable database

Use an idle local session and a dedicated repository. The first call
takes a consistent snapshot. Serve the handler on a trusted HTTPS server
with a bearer token. Start the server before entering the blocking loop.

```go
src := snapshot.Source{DB: backupSession, Name: "orders"}
pub, err := src.OpenCursor(ctx, "/backup/orders")
if err != nil {
    return err
}
defer pub.Close()
mux.Handle("/", pub.Handler(token))
return pub.Follow(ctx, time.Millisecond, nil)
```

On each mirror, use an independent local directory. Restart the same code
to verify the saved journal and resume from its last complete frame.

```go
src := snapshot.Source{URL: "https://backup.example", Token: token}
mirror, err := src.OpenCursor(ctx, "/mirror/orders")
if err != nil {
    return err
}
defer mirror.Close()
return mirror.Follow(ctx, time.Second, func(pos snapshot.Position) {
    // pos is durable here. Keep this value to restore that exact cut.
})
```

Decode saved positions with `snapshot.ParsePosition`. Use one consumer per cursor. For manual progress call `Next(ctx)` on
each side until it returns false. `Position()` returns the last synced
position, including the initial snapshot. Pass `pos.String()` to
`snapshot.Restore` for that exact point, the base ID for the snapshot
alone, or an empty string for the latest complete local copy. After a
torn write reopen the mirror cursor to repair its tail before restoring.
A checksum failure stops recovery. Retain the manifest, blobs and
`<base>.wal` together for every position you need.

`Follow` drains available records before waiting. The interval controls
idle publisher polling and mirror retry delay. A mirror streams over one
HTTPS response and reports transient failures through `Source.OnError`.
Use a finite HTTP client timeout to detect a silent network partition.
Keep callbacks short. No background worker runs after the call returns.

Each ordinary synchronous single-table journal append produces one
hash-linked frame. Only synced frames are served. Replication is
asynchronous, so a successful application write can still be ahead of
the mirror. No consumer pins the database WAL. For a multi-table transaction, one frame carries the participating
journal appends and the decision log together. Several commits between
observations can share a frame. Adaptive journal growth includes the
updated headers. Recycling, schema changes, job changes and groups above
the recovery journal size bound can still require a new snapshot.
Reopening a publisher also takes a new cut. The cursor holds per-table
positions and reusable record buffers. Disk usage grows with retained
history. The snapshot CLI and ordinary `Source.Run` mirror base versions
only. Use cursors end to end to include the tail.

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

A network timeout cannot fence a standalone writer. If the publisher
dies between the disk fence and ledger release, use
`h.Resume(ctx, originalCatalogPath, pos)` on the source disk. If the
winner dies after its claim, retry `Promote` with that same disk and
destination. A cancelled wait can leave a private staged copy and a
readiness record. Keep it until the transfer is resolved. This hands off
one writable database.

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

## Bootstrap RF3 from a live publisher

Use this path to prepare a new three-process cluster on a separate host
while the standalone database serves writes. Each candidate uses its own
disk. The same schema restrictions as offline promotion apply. The
publisher, candidates and control ledger must use compatible builds.
Use a fresh handoff name and an independent linearizable ledger. Provision
it with `snapshot.InitLedger` as described above.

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

On each candidate, provide `VIBEDB_SNAPSHOT_TOKEN` and paths to the
client certificate and private key in `VIBEDB_LEDGER_CERT` and
`VIBEDB_LEDGER_KEY`. The control endpoint must serve native SQL over
TLS 1.3, verify client certificates and authorize the handoff worker.
The worker uses system trust roots. Use a short, dedicated workspace path
so the cluster's Unix socket fits.

```sh
vibedb cluster promote --root /data/move \
  --from https://backup.example --handoff orders-move-1 \
  --ledger control.example:8444 --pg-listen 127.0.0.1:7432 \
  --table-schema orders.sql
```

Repeat the same command with `--standby` on that host. It waits for the
workspace lock. If the coordinator exits, the standby resumes the retained
cut and verifies the members before activation. A candidate on a second
host can run the command with its own empty workspace. Start it before
release so it has a local copy. Only one candidate can claim ownership.
After a claim, use the winner's disk for recovery. Never clone a prepared
workspace or reuse its identity.

For automatic startup, add `--serve` to the primary and standby commands.
While the publisher accepts writes, the three nodes start both system
and user groups. The embedded gateway registers the tables in the private
catalog and checks their leaders. Each PostgreSQL endpoint recovers its
writers and transaction journal, constructs the server and runs a private
startup exchange and `SELECT 1` over an in-process connection. This checks
session startup before the source is fenced. The supervisor sends each
journal cut to the private gateway and waits for Raft to commit it.
For a final window that spans multiple tables, two workers can propose
independent groups concurrently. They share the same 64 KiB window.
The supervisor advances only after both workers acknowledge their writes.

The supervisor uses `Cursor.CatchUp(ctx)` to read one fixed HTTPS response.
The mirror validates each WAL frame, reuses its buffer and syncs once
before publishing the new position. If the connection breaks, the mirror
retains the verified prefix. Retry from `Position()`. Use `Next` for one
commit at a time and `Follow` for a continuous feed.

For eight pending commits, five iterations of `BenchmarkJournalCatchUp`
on an Apple M4 Max took 41.3 ms and 171 allocations per batch using
`Next`, versus 6.35 ms and 99 allocations using `CatchUp`. These numbers
cover downloading and syncing the mirror. They exclude Raft apply.

If a final suffix arrives during fencing, the publisher can record the
durable source fence in the ledger while the candidates copy that suffix.
The new `fenced` ticket permits a candidate to claim only the exact verified
cut. It does not let the publisher stop serving until a candidate acknowledges
the cut. Upgrade candidates before the publisher so they recognize this
state. If a candidate registers first, the publisher uses the existing
`ready` to `released` transition.

After the ledger confirms ownership and the job is durably active, the
nodes recheck the manifest and open public listeners on the prepared servers.
On Unix, private preflight binds the native and PostgreSQL ports but
does not listen on them until activation. This detects address conflicts
early without accepting client traffic. Other platforms bind after
activation. Keep the supervisor running. The `active` message confirms ownership. Check SQL readiness before
redirecting clients. Existing connections must reconnect. To measure
the interruption, use `BenchmarkPromotionContinuous` with `psql` installed
and `VIBEDB_PHYSICAL_TEST_SHARD_BINARY` pointing to the matching shard
binary. Its `first-write-us` includes the client connection and an
acknowledged insert. The `active-us` measurement ends at ownership transfer.

The table reports median milliseconds from the last acknowledged source
write in three paired runs of `BenchmarkPromotionContinuous` against
`e70eb23e9` on an Apple M4 Max (macOS, three processes, `GOMAXPROCS=6`).
The order was reversed in the second pair. Each sample starts a new cluster.
These local measurements do not establish a latency bound.

| Workload | Ownership active before | Active after | First RF3 write before | First RF3 write after |
| --- | ---: | ---: | ---: | ---: |
| One table | 62.1 | 62.0 | 105.5 | 106.5 |
| Two tables, one receiving updates | 65.2 | 62.0 | 117.6 | 123.7 |
| Atomic updates to both tables | 64.1 | 70.0 | 115.3 | 108.7 |

All 18 runs acknowledged the first client attempt. The median time to the
first write fell for atomic updates and rose for the other two workloads.
Faster mirror sync alone did not consistently reduce client downtime.

Cold provisioning reuses verified catalog and directory data, writes
manifests with generated encoders and reads bounded metadata directly on
Linux and macOS. One 10,000-row `BenchmarkPromotionOnline` iteration per
build with `/usr/bin/time -l` measured the following costs.

| Metric | Before | After |
| --- | ---: | ---: |
| Total time | 5.52 s | 4.55 s |
| Cutover without serving | 27.96 ms | 30.01 ms |
| Go allocations | 19,306 | 17,173 |
| Cumulative allocated bytes | 19,555,472 | 17,377,312 |
| Maximum resident set size | 61.45 MiB | 62.47 MiB |
| macOS peak memory footprint | 34.41 MiB | 34.83 MiB |

Allocation counts cover the timed benchmark only. Memory peaks include
fixture setup and the test runner. These are process measurements, not
cluster totals. Peak RSS rose by 1.02 MiB. Remaining costs include
certificate creation, schema and manifest decoding, and page cache
metadata. The cold benchmark ends before the cluster serves traffic.
The continuous samples include local disk syncs and a new `psql` process.
Neither benchmark includes cross-host latency.

Without `--serve`, the command prints `active` and the selected root. Start the
cluster with `vibedb cluster dev --root <printed-root> --pg-listen 127.0.0.1:7432`.
Wait for quorum before redirecting clients. Activation does not start
listeners or migrate existing connections.

Each candidate builds its private voters once. It replays committed puts
and deletes from the journal, including multi-table decisions. A durable
pending position lets a replacement worker repeat an interrupted cut.
Replay groups writes by table and keeps the last change per key
within a window of up to 512 rows and 64 KiB of key and value data.
Larger journal batches bypass that window. The private gateway splits
them into proposals of at most 256 mutations.

With `--serve`, resume a stopped candidate with `--serve` again. Once the job
records that Raft owns the tables, the supervisor refuses direct edits to
the files. Before sending a cut, the supervisor saves its pending position
and the previous committed position in one durable record. After the last
cut, it records completion together with activation. If the supervisor dies
after a Raft acknowledgment but before that next record, the replacement
replays the pending cut on the private groups. Direct node startup also
rejects a job with a pending cut.

Without `--serve`, two workers and the supervisor checkpoint the three
replicas concurrently. They advance the saved position after row counts
and digests agree and the changed roots verify. Recovery checks the full
inventory when replaying an interrupted cut. The supervisor holds one
table's three SQL handles at a time. Opening a group audits its rows.
Allow time for startup audits and quorum election when starting the
cluster after fencing.

Keep the catalog and journal history stable throughout promotion. A schema
change or a recycled journal can invalidate the seed. A gap stops this
handoff. Before fencing, use a fresh transfer name and workspace to restart
from a new snapshot.

If the publisher exits after fencing, call
`handoff.OpenFencedCursor(originalCatalogPath, repositoryRoot)` on its disk.
Serve the returned cursor's handler at the original address. The cursor
validates the journal end against the source fence and cannot accept writes.
Call `handoff.Resume(ctx, originalCatalogPath, cursor.Position())` when a
candidate is ready. Keep serving if it returns `snapshot.ErrNotReady` and
retry after catch-up. Close the cursor after release.

## Save, sync and restore offline

The offline CLI and promotion accept ordinary durable SQL tables with
primary keys and local exact secondary indexes. Both online and offline
promotion capture local procedures and trigger functions with the table
image. Supply only the table and index declarations. Promotion derives
trigger bindings from the locked source catalog and includes them in the
initial replicated schema digest. Existing rows are copied without firing
triggers again.
The checksummed job carries these definitions to the RF3 catalog. Before
serving clients, the gateway imports the definitions and records a digest.
Retrying an interrupted import uses the same identities. Once the digest is
present, restarting a node preserves subsequent replacements and drops.
The entire job including schemas and routine records must fit in 4 MiB.

Both offline and live local snapshots preserve trigger functions and bindings.
Resolve unfinished jobs first. Views, sequences, roles, foreign keys, checks, columnar tables and
unique secondary indexes are unsupported on this path.

```sh
version=$(vibedb snapshot --db app.vdb --root /backups/app)
vibedb snapshot --root /backups/app --restore ./clone --version "$version"
```

Open `./clone/data.vdb` normally. Repeat the first command to sync the
repository after more writes. Omit `--version` to restore the latest
completed snapshot. Use a new destination each time.

Each sync reads the full source and verifies its indexes. SHA-256 identifies
each file. Unchanged files are reused across versions. A changed table
produces a new file, even for one changed row. The repository retains old
versions. Mirrors follow the latest published version and can skip intermediate
versions. There is no automatic retention policy.

The writer lock covers recovery, checkpoint and copy. A copy-on-write clone
is preferred when supported. Other filesystems use a reusable 256 KiB buffer.
The tool verifies the copy and syncs files before publishing the manifest
and latest version. Restore creates new journals in a private directory,
opens the restored database and publishes the directory by rename.

## Mirror across hosts

Use a private repository and a trusted publisher. Supply the same high-entropy
`VIBEDB_SNAPSHOT_TOKEN` through the service environment on each host. Anyone
with this token can read the entire backup history. Use a TLS certificate
valid for the publisher hostname and trusted by the receiver. Keep the key
outside the repository.

On the source host, run the publisher alongside the capture process.

```sh
vibedb snapshot --root /backups/app --listen :8443 --cert server.pem --key server.key
```

In another process, run the following for periodic capture. A busy database
causes a retry. Each successful capture holds the exclusive catalog lock
through verification and publication. A database kept open for writes
will need a maintenance window. This command does not stream the WAL.

```sh
vibedb snapshot --db /data/app.vdb --root /backups/app --every 5m
```

On the receiving host, run the following to mirror the latest snapshot.
Omit `--every` for one pull. Restore from the mirror with the same command
used for a local backup.

```sh
vibedb snapshot --root /mirror/app --from https://backup.example.org:8443 --every 10s
vibedb snapshot --root /mirror/app --restore ./clone
```

The first pull copies whole files. An unchanged poll reads only `CURRENT`.
For a changed file, the publisher scans both versions and sends differing
byte ranges in one ordered response. It compares 64 KiB blocks and trims
unchanged bytes within each block. If the publisher lacks the base,
it sends the whole file. The receiver patches a private copy, verifies
SHA-256 and syncs before replacing `CURRENT`. A failed transfer leaves the
previous version readable. Retries reuse complete files and restart the
interrupted file. The interval starts after each attempt.

Run the identical repeating command twice to provision a standby. Both
processes must see the **same destination directory and reliable exclusive
file lock**. The first owner pins the source path or URL in the repository.
The standby polls for ownership every 250 ms and reads the last published
version after the owner exits. A network partition alone never transfers
ownership. Separate destination disks hold independent mirrors. Provision
publisher availability separately.

## Coordinate mirrors on independent disks

Run one worker per destination. Use the same HTTPS publisher and mirror
name. Each worker needs its own session to a **separate quorum-backed SQL
database** with atomic conditional updates. Call
`snapshot.InitLedger(ctx, control)` once as the administrator. Mirror workers use `vibedb_snapshot_heads`.
Restrict worker grants to reading, inserting and updating that table.
Never delete or reset the row while a worker may still be running.

```go
mirror := snapshot.Source{
    URL: "https://backup.example.org:8443", Token: token,
    Name: "orders", Ledger: control,
    OnError: func(err error) { log.Printf("mirror attempt failed %v", err) },
}
return mirror.Run(ctx, "/mirror/orders", 10*time.Second, nil)
```

Every worker can download the next version. Each observes the shared
revision before asking the publisher for `CURRENT`. After verifying and
syncing the files and manifest, the worker conditionally advances the
revision. A delayed worker must observe the winning version or retry.
There is no leader timeout. If a worker exits, another can publish on its
next poll. This costs one transfer per mirror and requires the publisher
and control database to remain available. A disconnected mirror retains
its last local version. Each local `CURRENT` may lag the shared decision.
If the process loses its control session, restart it with a fresh session.

These workers coordinate backup publication. They never elect a SQL
writer or change ownership of a promoted database.

## Promote a database

Take and verify a backup first. Supply one file per table, with the original
CREATE TABLE followed by its CREATE INDEX statements. For example, a database
with one table could use this declaration.

```sql
CREATE TABLE items (id TEXT PRIMARY KEY, kind TEXT NOT NULL);
CREATE INDEX by_kind ON items (kind);
```

Choose a fresh root on a single host. Keep it at the same absolute path.
Repeat `--table-schema` for additional tables.

```sh
vibedb cluster promote --db app.vdb --root /data/rf3 \
  --table-schema items.sql --pg-listen 127.0.0.1:7432
vibedb cluster promote --root /data/rf3 --status
vibedb cluster dev --root /data/rf3 --pg-listen 127.0.0.1:7432
```

Each table starts as one range with three voters. Preparation copies the
verified pages and indexes before Raft computes its initial snapshot. Each
member has its own files and logs. Existing managed system tables are
provisioned alongside the imported tables. Connect through the new cluster
endpoint and prepare statements again.

## Recover an interrupted promotion

```sh
vibedb cluster promote --root /data/rf3
```

The job is stored in the destination under `.promotion`. Running the command
again resumes the retained plan and rechecks prepared members. The job
runs outside SQL because neither catalog is available throughout cutover.
Only one supervisor can own the root.

* Before cutover, the local writer lock prevents changes. If the process
  exits, the source can reopen. If a table changed, use a fresh destination.
  The old staged cluster cannot serve. To abandon an interrupted job before
  cutover, run `vibedb cluster promote --root /data/rf3 --cancel`. The
  cancelled root remains on disk and cannot be activated.
* Once all three images per table verify, an atomic replacement of the
  source catalog fences local opens, including older readers of the JSON
  catalog. After this decision, always resume the same root. Never remove
  the fence or put an old catalog back over the source.
* Only the active job permits startup. If a process dies between fencing
  and activation, neither side serves until the job resumes. A repeated
  command after activation leaves the cluster alone.

For automatic recovery, start a second supervisor on the same host with
access to the source, root and shard binary. It waits for the durable job
and exclusive lock, then resumes from the recorded phase. It exits when
the job is already active. A cancelled job stays cancelled.

```sh
vibedb cluster promote --root /data/rf3 --standby
```

The `--db` job prepares three local processes offline. It cannot enroll an existing
remote cluster or recover from loss of the host disk. Keep the original
files and backup until the new cluster is verified.
