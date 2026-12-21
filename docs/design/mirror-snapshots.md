# Save and mirror backup versions

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

Use the CLI to restore an independent local copy. Scheduled pulls can skip
versions. To receive changes between snapshots, [follow the journal](live-snapshots.md#follow-a-durable-database)
instead.

## Save, sync and restore offline

Close the database before using `snapshot --db`. Resolve unfinished jobs
and check the schema before scheduling downtime.

| Supported on this path | Unsupported on this path |
| --- | --- |
| Durable row and columnar SQL tables with primary keys, local exact secondary indexes, CHECK constraints and foreign keys | Views, materialized views, sequences, roles, grants, unique indexes and every index with a method (`USING tin`, a vector index) |

The capture shares its schema check with promotion:

| Error after `snapshot ` on standard error, exit status 1 | Cause |
| --- | --- |
| `snapshot requires a standalone tables-only catalog` | No tables, or a view, sequence, role or grant. |
| `unfinished local jobs` | A job that is not cancelled, succeeded or failed. |
| `unsupported snapshot layout for "<table>"` | A materialized view. |
| `unsupported snapshot index "<index>"` | A unique index or an index with a method. |
| `use a dedicated empty snapshot directory` | `--root` exists, is not empty and is not a repository. |
| `file already exists` | The `--restore` destination exists. |

A wrong combination of flags, such as a missing `--root`, two modes at
once or `--version` without `--restore`, prints `snapshot:` and what is
wrong, then the usage, on standard error and exits with status 2.

Offline, live local and in-memory snapshots preserve trigger functions
and procedures. A [remote export](live-snapshots.md#what-the-copy-contains)
refuses a table with a trigger.

### Restore a particular version

```sh
version=$(vibedb snapshot --db app.vdb --root /backups/app)
vibedb snapshot --root /backups/app --restore ./clone --version "$version"
```

The first command prints the 64-digit version id, and the same id again
when nothing changed since the last capture. The second prints the path of
the restored catalog, `./clone/data.vdb`. Open it normally. Repeat the first
command to sync the repository after more writes. Omit `--version` to restore the latest
completed snapshot. Use a new destination each time.

Each sync reads the full source and verifies its indexes. SHA-256 identifies
each file. Unchanged files are reused across versions. A changed table
produces a new file, even for one changed row. The repository retains old
versions. Mirrors follow the latest published version and can skip intermediate
versions. There is no automatic retention policy.

The writer lock covers recovery, checkpoint and copy. A copy-on-write clone
is preferred when supported. Other filesystems use a reusable 256 KiB buffer.
The tool verifies the copy and syncs files before publishing the manifest
and latest version. Restore works in a private directory, opens the
restored database and publishes the directory by rename. For an offline
version it installs each table with new journals. For a
[live version](live-snapshots.md) it restores the captured journals and
replays the saved changes.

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

### What crosses the network?

| State | Transfer |
| --- | --- |
| Empty mirror | One response contains the manifest and one copy of each unique file. |
| Interrupted first pull or missing base | Individual requests for missing files |
| Same version | `CURRENT` only |
| Changed file with a known base | The publisher scans both versions, compares 64 KiB blocks and trims matching bytes. It streams changed ranges in order. |

The receiver patches a private copy, checks SHA-256 and syncs before
replacing `CURRENT`. A failure leaves the previous version readable.
The next attempt reuses finished files and restarts the interrupted file.
The polling interval begins when an attempt ends.

### First transfer on the wire

The mirror requests `GET /CURRENT?bundle=1` with its bearer token.
A publisher that returns the ordinary 64-byte ID still works. When
the response carries `Vibedb-Bundle: 1`, read the following fields in order.

| Field | Encoding |
| --- | --- |
| Snapshot ID | 64 lowercase hexadecimal bytes identifying the manifest by SHA-256 |
| Manifest | Little-endian uint32 length, then up to 4 MiB of manifest bytes |
| Objects | One per distinct raw digest in ascending byte order. Each starts with a little-endian uint64 length below 2⁶³ followed by exactly that many bytes. |

The receiver verifies each object while writing through a 64 KiB buffer.
Truncation, extra bytes, a digest mismatch or a rejected ownership check
leave the version unpublished. The next pull reuses verified objects.

### Standby on the same disk

Run the repeating command twice against **one directory with reliable
exclusive locking**. The first owner records the source path or URL.
The standby retries the kernel lock every 25 ms. After acquiring it,
the worker checks that the directory still names the same lock file,
then reads the last published version and continues. Keep the directory
and `.supervisor.lock` in place while workers run. Replacing the lock
file can create two independent locks. A partition alone cannot transfer
ownership. Plan publisher availability separately.

## Coordinate mirrors on independent disks

Run one worker per destination. Use the same HTTPS publisher and mirror
name. Each worker needs its own session to a **separate quorum-backed SQL
database** with atomic conditional updates. Call
`snapshot.InitLedger(ctx, control)` once as the administrator. It creates
`vibedb_snapshot_heads`, which mirror workers use, and `vibedb_handoffs`,
which [writer handoff](writer-handoff.md) uses.
Restrict worker grants to reading, inserting and updating the first table.
Never delete or reset the row while a worker may still be running.

```go
mirror := snapshot.Source{
    URL: "https://backup.example.org:8443", Token: token,
    Name: "orders", Ledger: control,
    OnError: func(err error) { log.Printf("mirror attempt failed %v", err) },
}
return mirror.Run(ctx, "/mirror/orders", 10*time.Second, nil)
```

1. Each worker reads the shared revision before requesting `CURRENT`.
2. Each downloads, verifies and syncs its own files and manifest.
3. A conditional update advances the shared revision. A late worker must
   observe the winning version or retry.

There is no leader timeout. If one worker exits, another can publish on
its next poll. Budget one transfer per mirror and keep the publisher and
control database available. A disconnected mirror retains its last local
version. Its `CURRENT` may lag the shared decision. Restart with a fresh
session after losing the control connection.

This coordinates backup publication only. Use a [handoff](writer-handoff.md)
to move write ownership.

## Tests that pin this behaviour

| Claim | Test |
| --- | --- |
| An unchanged database captures to the same id, a changed one to a new id, and a second restore into the same directory fails. | `TestSnapshotVersions` in [cmd/vibedb/snapshot_test.go](../../cmd/vibedb/snapshot_test.go) |
| Capturing an open database fails and publishes no `CURRENT`. | `TestSnapshotRefusesBusyOrForeignDirectory` |
| An offline capture restores procedures and triggers. | `TestOfflineProcedureSnapshot` in [procedure_offline_test.go](../../snapshot/procedure_offline_test.go) |
| A mirror falls back to whole files when the publisher lost the base, and still checks the digest. | `TestSnapshotMissingBaseAndCorruption` in [peer_test.go](../../snapshot/peer_test.go) |
| A standby takes over the directory after the owner exits. | `TestSnapshotTakeover` |
| A stalled ledger worker cannot overwrite a later revision. | `TestSnapshotLedgerTakeover` in [coordination_test.go](../../snapshot/coordination_test.go) |
