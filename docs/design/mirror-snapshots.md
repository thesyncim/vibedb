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
| Durable SQL tables with primary keys, local exact secondary indexes, CHECK constraints and foreign keys | Views, sequences, roles, columnar tables and unique secondary indexes |

Live local and offline snapshots preserve trigger functions and bindings.

### Restore a particular version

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

### What crosses the network?

| State | Transfer |
| --- | --- |
| First pull or missing base | Whole files |
| Same version | `CURRENT` only |
| Changed file with a known base | The publisher scans both versions, compares 64 KiB blocks and trims matching bytes. It streams changed ranges in order. |

The receiver patches a private copy, checks SHA-256 and syncs before
replacing `CURRENT`. A failure leaves the previous version readable.
The next attempt reuses finished files and restarts the interrupted file.
The polling interval begins when an attempt ends.

### Standby on the same disk

Run the repeating command twice against **one directory with reliable
exclusive locking**. The first owner records the source path or URL.
The standby polls for ownership every 250 ms. After the owner exits,
the standby reads the last published version and continues. A partition
alone cannot transfer ownership. Plan publisher availability separately.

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
