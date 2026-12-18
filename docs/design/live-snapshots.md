# Save a running database and follow its changes

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

Use `Save` to make a local clone. If a durable database needs more frequent
recovery points, [follow the journal](#follow-a-durable-database) after the
initial snapshot. Check [capture restrictions](#what-the-copy-contains) first.

## Capture a live session

Import `github.com/thesyncim/vibedb/snapshot`. Finish the transaction and
close all cursors on the session you pass to `Save`. You retain ownership
of that session.

This example saves a version of `orders` and immediately restores it to
a new directory. Use an empty destination path that does not yet exist.

```go
source := snapshot.Source{DB: db, Name: "orders"}
id, err := source.Save(ctx, "/backups/orders")
if err != nil {
    return err
}
return snapshot.Restore("/backups/orders", id, "./clone")
```

Open `./clone/data.vdb` with `vibedb.Open` and verify the schema, key counts
and representative rows. Restore creates a local database even when the
source is remote. Keep another copy of the repository on a separate host.

### Schedule repeated saves

Give `Run` a dedicated session. For a live file database open one handle
with `driver.Open` from `github.com/thesyncim/vibedb/sql/driver`. Create
each worker's session with `NewSession(ctx)` on that handle. A second
file open would compete for the writer lease.

```go
source := snapshot.Source{
    DB: backupSession, Name: "orders",
    OnError: func(err error) { log.Printf("snapshot attempt failed %v", err) },
}
return source.Run(ctx, "/backups/orders", 5*time.Second, func(id string) {
    log.Printf("published %s", id)
})
```

`Run` executes attempts and callbacks on the calling goroutine. Cancel
its context to stop. For a private in-memory database, call `Save` between
writes instead. One session cannot run application queries during `Run`.

### What the copy contains

| Source | How it captures data | What to check first |
| --- | --- | --- |
| Local file | Copies catalog, jobs, table files, recovery journals and transaction decisions under catalog and table locks. It hashes, replays and verifies the private copy after releasing locks. | Resolve unfinished jobs. Roles, grants and sequences prevent capture. On filesystems without cloning, writers can pause for a full copy. |
| Memory | Writes primary-key tables into private durable files in bounded batches. | Synthetic keys, views, sequences and columnar tables are unsupported. |
| Native remote or distributed | Reads declared tables in ordered pages inside one repeatable-read transaction. | Use a transactional gateway with one declared primary key per table, simple scalar columns, exact indexes and foreign keys. Generated columns, defaults and checks prevent export. |

A portable table export omits users, grants, job history, views, sequences
and cluster placement. For a complete cluster recovery, use the
[cluster backup procedure](../operations/backup-restore.md).

Live captures publish a version 2 manifest. A local manifest includes
the recovery journals for that version. Repeated local saves skip unchanged
generations. Memory and portable exports rebuild files and may transfer
entire tables again.

A version mirror sees only completed saves. Multiple updates can arrive
together, and a crash can lose everything since the last save. Use the
journal cursor below if you need more frequent recovery points.

A [live snapshot preserves foreign keys](../../snapshot/live_test.go).
[Direct promotion](local-promotion.md#check-before-you-move) has stricter schema rules.

## Follow a durable database

A cursor starts with a consistent local snapshot. It then copies changes
to a separate journal. An acknowledged write can still be ahead of the
mirror. A slow mirror does not pin the database WAL.

### Publish the journal

Use a dedicated local session and repository. Register the handler on a
trusted HTTPS server with a private bearer token. Start serving before
entering the blocking `Follow` loop.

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

### Subscribe from another host

Give each mirror its own directory. On restart use the same path.
`OpenCursor` verifies the saved journal and resumes after its last
complete frame.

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

### Pick a restore point

Use `snapshot.ParsePosition` to decode saved positions. Choose the second
argument to `snapshot.Restore` according to what you want to recover.

| Argument | Result |
| --- | --- |
| `pos.String()` | The exact synced position you saved |
| Base snapshot ID | The initial snapshot without later frames |
| `""` | The latest complete local copy |

Retain the manifest, blobs and `<base>.wal` together. History consumes
disk until you remove it. After a torn write, reopen the mirror cursor
to repair the tail before restoring. A checksum failure stops recovery.

### Control lag and memory

Use one consumer per cursor. `Position()` reports the last synced point,
starting with the base snapshot. Drive both ends with `Next(ctx)` until it
returns false for manual progress. `Follow` drains available records before
waiting. Its interval controls idle polling on the publisher and retry
delay on the mirror.

The mirror streams one HTTPS response. Set a finite client timeout to
detect silent partitions and handle transient failures in `Source.OnError`.
Keep callbacks short. When `Follow` returns, its work has stopped.

A synchronous single-table journal append normally produces one hash-linked
frame. A multi-table frame carries the participating appends and their
decision log together. Several commits can share a frame between observations.
Only synced frames are served. Journal growth carries the new headers.

The cursor keeps positions per table and reuses record buffers. Recycling,
schema or job changes and groups above the recovery journal size bound
can force a new base snapshot. Reopening the publisher also takes a new
snapshot. Use cursors at both ends. The snapshot CLI and `Source.Run`
mirror base versions only.

See [snapshot](../../snapshot/) for the Go implementation.
