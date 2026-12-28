# Save and mirror backup versions

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

The `snapshot` CLI captures content-addressed, versioned backups of a closed
standalone database and mirrors published versions over HTTPS. Because
scheduled polling can skip intermediate versions, deployments that need
continuous recovery points between snapshots should
[follow the journal](live-snapshots.md#follow-a-durable-database) instead.

## Save, sync and restore offline

Close the database before invoking `snapshot --db`, and resolve unfinished
jobs and verify schema eligibility before scheduling downtime.

| Supported on this path | Unsupported on this path |
| --- | --- |
| Durable row and columnar SQL tables with primary keys, local exact secondary indexes, CHECK constraints and foreign keys | Views, materialized views, sequences, roles, grants, unique indexes and every index with a method (`USING tin`, a vector index) |

Offline capture shares its schema check with promotion:

| Error after `snapshot ` on standard error (exit status 1) | Cause |
| --- | --- |
| `snapshot requires a standalone tables-only catalog` | No tables, or a view, sequence, role or grant. |
| `unfinished local jobs` | A job that is not cancelled, succeeded or failed. |
| `unsupported snapshot layout for "<table>"` | A materialized view. |
| `unsupported snapshot index "<index>"` | A unique index or an index with a method. |
| `use a dedicated empty snapshot directory` | `--root` exists, is not empty and is not a repository. |
| `file already exists` | The `--restore` destination exists. |

Invalid flag combinations—such as omitting `--root`, specifying two modes at
once, or passing `--version` without `--restore`—print `snapshot:` followed by
the reason and usage on standard error, exiting with status 2.

Offline, live local, and in-memory snapshots preserve trigger functions and
procedures; by contrast, a [remote export](live-snapshots.md#what-the-copy-contains)
refuses any table with a trigger.

### Restore a particular version

```sh
version=$(vibedb snapshot --db app.vdb --root /backups/app)
vibedb snapshot --root /backups/app --restore ./clone --version "$version"
```

The first command prints a 64-character hexadecimal version ID, returning the
same ID if nothing changed since the previous capture. The second prints the
restored catalog path, `./clone/data.vdb`, which can be opened directly. Repeat
the capture command after subsequent writes to append new versions, omit
`--version` to restore the latest completed snapshot, and always supply a fresh
destination directory.

Each sync reads the full source and verifies its indexes, identifying files by
SHA-256. Unchanged files are reused across versions, while any modified table
emits a new file even for a single-row update. Because the repository retains
old versions with no automatic retention policy, disk usage grows with distinct
object history; mirrors track only the latest published version and may skip
intermediate versions.

The writer lock spans recovery, checkpoint, and file copy. The tool uses
copy-on-write cloning where the filesystem supports it and otherwise copies
through a reusable 256 KiB buffer, verifying and syncing every file before
publishing the manifest and updating `CURRENT`. Restore writes into a private
directory, opens the restored database to verify it, and publishes the
directory by rename. Offline versions install each table with fresh journals,
whereas [live versions](live-snapshots.md) restore the captured journals and
replay saved changes.

## Mirror across hosts

Keep the repository private and pass a matching high-entropy
`VIBEDB_SNAPSHOT_TOKEN` through the service environment on both hosts, because
anyone holding that token can read the entire backup history. Configure a TLS
certificate valid for the publisher hostname and trusted by the receiver, and
store the private key outside the repository directory.

Run the HTTPS publisher alongside the capture process on the source host:

```sh
vibedb snapshot --root /backups/app --listen :8443 --cert server.pem --key server.key
```

In a separate process, run periodic capture against the source catalog. Each
successful capture holds the exclusive catalog lock through verification and
publication (a busy database triggers a retry), so a database kept open for
writes requires a maintenance window; this command does not stream the WAL.

```sh
vibedb snapshot --db /data/app.vdb --root /backups/app --every 5m
```

On the receiving host, poll the publisher continuously (or omit `--every` for a
single pull), and restore using the same `--restore` command as for a local
repository:

```sh
vibedb snapshot --root /mirror/app --from https://backup.example.org:8443 --every 10s
vibedb snapshot --root /mirror/app --restore ./clone
```

### Wire transfer behavior

| Mirror state | Transfer |
| --- | --- |
| Empty mirror | One bundled response containing the manifest and one copy of each unique file |
| Interrupted first pull or missing base | Individual requests for missing files |
| Same version | `CURRENT` only |
| Changed file with a known base | The publisher scans both versions, compares 64 KiB blocks, trims matching bytes, and streams only changed ranges in order |

The receiver patches a private copy, checks SHA-256, and syncs before
replacing `CURRENT`, so a failed pull leaves the previous version readable.
Subsequent attempts reuse verified files and restart only the interrupted file,
with the polling interval beginning after each attempt completes.

### First transfer on the wire

On an initial pull, the mirror sends `GET /CURRENT?bundle=1` with its bearer
token. Publishers returning an ordinary 64-byte ID remain compatible; when the
response includes `Vibedb-Bundle: 1`, the body carries the following fields in
order:

| Field | Encoding |
| --- | --- |
| Snapshot ID | 64 lowercase hexadecimal bytes identifying the manifest by SHA-256 |
| Manifest | Little-endian uint32 length, then up to 4 MiB of manifest bytes |
| Objects | One per distinct raw digest in ascending byte order. Each starts with a little-endian uint64 length below 2⁶³ followed by exactly that many bytes. |

The receiver verifies each object as it streams through a 64 KiB buffer.
Truncation, trailing bytes, a digest mismatch, or a rejected ownership check
leaves the version unpublished, while verified objects remain cached for the
next pull.

### Standby on the same disk

Two repeating workers can share **one directory with reliable exclusive
locking**. The active owner records the source path or URL, and the standby
retries the kernel lock every 25 ms. Upon acquiring the lock, it verifies that
the directory still references the same lock file, reads the last published
version, and resumes polling. Keep both the directory and `.supervisor.lock` in
place while workers run, because replacing the lock file allows two independent
locks to coexist. A network partition alone cannot transfer ownership, so plan
publisher availability separately.

## Coordinate mirrors on independent disks

To run one worker per independent destination disk under a shared mirror name,
give each worker its own session to a **separate quorum-backed SQL database**
supporting atomic conditional updates. Run `snapshot.InitLedger(ctx, control)`
once as administrator to create `vibedb_snapshot_heads` (used by mirror
workers) and `vibedb_handoffs` (used by [writer handoff](writer-handoff.md)),
and restrict mirror workers to reading, inserting, and updating only
`vibedb_snapshot_heads`. Never delete or reset a row while a worker may still
be running.

```go
mirror := snapshot.Source{
    URL: "https://backup.example.org:8443", Token: token,
    Name: "orders", Ledger: control,
    OnError: func(err error) { log.Printf("mirror attempt failed %v", err) },
}
return mirror.Run(ctx, "/mirror/orders", 10*time.Second, nil)
```

1. Each worker reads the shared revision before requesting `CURRENT`.
2. Each downloads, verifies, and syncs its own objects and manifest.
3. A conditional update advances the shared revision; a slower worker must
   observe the winning version or retry.

There is no leader timeout, so when one worker exits another can publish on
its next poll. Budget one transfer per mirror and keep both the publisher and
control database available. A disconnected mirror keeps its last local version
(which may lag the shared decision) and should restart with a fresh session
after losing its control connection. This mechanism coordinates backup
publication only; transferring write ownership requires a
[handoff](writer-handoff.md).

## Tests that pin this behaviour

| Claim | Test |
| --- | --- |
| An unchanged database captures to the same id, a changed one to a new id, and a second restore into the same directory fails. | `TestSnapshotVersions` in [cmd/vibedb/snapshot_test.go](../../cmd/vibedb/snapshot_test.go) |
| Capturing an open database fails and publishes no `CURRENT`. | `TestSnapshotRefusesBusyOrForeignDirectory` |
| An offline capture restores procedures and triggers. | `TestOfflineProcedureSnapshot` in [procedure_offline_test.go](../../snapshot/procedure_offline_test.go) |
| A mirror falls back to whole files when the publisher lost the base, and still checks the digest. | `TestSnapshotMissingBaseAndCorruption` in [peer_test.go](../../snapshot/peer_test.go) |
| A standby takes over the directory after the owner exits. | `TestSnapshotTakeover` |
| A stalled ledger worker cannot overwrite a later revision. | `TestSnapshotLedgerTakeover` in [coordination_test.go](../../snapshot/coordination_test.go) |
