# Back up, clone or promote a local SQL database

[Documentation](../README.md) / [Design](README.md) / Local images

Close the local database before starting. Use the same VibeDB revision for
all commands. The examples assume the two [cluster binaries](../operations/local-cluster.md)
are on your PATH. Keep the staging and backup directories private.

## Choose a destination

| Goal | Operation | What happens to the source |
| --- | --- | --- |
| Save or refresh a backup | Run `snapshot --db` | Reopens locally after the command |
| Restore a backup or create independent clones | Run `snapshot --restore` for each new directory | The backup stays immutable |
| Transfer ownership to a new managed cluster | Run `cluster promote` | Permanently fenced at cutover |

This first version accepts ordinary durable SQL tables with primary keys and
local exact secondary indexes. It rejects unsupported objects such as views,
sequences, roles, foreign keys, checks, columnar tables and unique secondary
indexes. Resolve unfinished jobs first. In-memory sessions have no durable
image. Existing clusters have their own [operations guide](../operations/local-cluster.md).

## Save, sync and restore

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
versions. Copy the whole repository to independent storage for disaster
recovery. There is no live change feed or automatic retention policy.

The writer lock covers recovery, checkpoint and copy. A copy-on-write clone
is preferred when supported. Other filesystems use a reusable 256 KiB buffer.
The tool verifies the copy and syncs files before publishing the manifest
and latest version. Restore creates new journals in a private directory,
opens the restored database and publishes the directory by rename.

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

The job prepares three local processes offline. It cannot enroll an existing
remote cluster or automatically fail over the promotion coordinator. Keep
the original files and backup until the new cluster is verified.
