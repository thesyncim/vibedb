# Back up an embedded database

[Documentation](../README.md) / [Operations](README.md) / Embedded backup

This runbook covers backing up an embedded VibeDB database opened directly by a single Go process and verifying that the resulting copy reopens cleanly. Select the backup method based on how the application holds the database:

| Source | What to save |
| --- | --- |
| A SQL session that must stay open, or a memory session | Call [`Save`](../design/live-snapshots.md#capture-a-live-session) on an idle session. |
| A SQL database opened with `vibedb.Open("app.vdb")` that you can stop | Copy its whole directory after a clean close, as below. |
| A low-level `durable.Database` directory | Copy the closed directory and run the directory verifier on the copy. |
| A replicated cluster | Follow the [RF3 procedure](backup-restore.md). |

**Stop the writer before copying.** Copying files while the process is active can mix generations from different commits. Keep the application, and any supervisor that might automatically restart it, stopped for the entire duration of the copy.

## Prerequisites

- The database resides in its own directory. Opening `vibedb.Open("app.vdb")` creates `app.vdb`, `app.vdb.lock`, and `app.vdb.tables/` side by side, and additional companion files can appear alongside them over time.
- A destination path outside the source directory that does not already exist.
- A `vibedb-verify` binary built from the same revision that wrote the data:

  ```sh
  mkdir -p ./bin
  GOEXPERIMENT=simd go build -o ./bin/vibedb-verify ./cmd/vibedb-verify
  ```

## 1. Close the database

Close all cursors, snapshots, transactions, and sessions, then inspect the error returned by `Close`; investigate any persistence error even if teardown appeared to finish. For a low-level `durable.Database`, `CloseCompleted() == false` indicates that a table, descriptor, or writer lock is still held, so release those handles and call `Close` again before copying.

## 2. Copy the directory

Assign `source_dir` to the database directory and `backup_dir` to the new destination path. The `test ! -e` guard refuses to overwrite an existing destination.

```sh
(
  set -eu
  umask 077
  test ! -e "${backup_dir:?}"
  cp -pR "${source_dir:?}" "$backup_dir"
)
```

On success, the subshell prints nothing and exits with status `0`; exiting with status `1` and no output means `backup_dir` already exists.

Always copy the entire directory rather than selecting individual files. In addition to the three paths listed above, a catalog directory may contain the companion files below, and omitting any existing companion produces an incomplete backup:

| File | Holds |
| --- | --- |
| `app.vdb.jobs` | The journal of background jobs. |
| `app.vdb.txstage` | A [large transaction](../transactions.md#large-transactions) whose commit was interrupted. The next open finishes or discards it. |
| `app.vdb.bulkload` | The marker of a bulk load in progress. |

## 3. Verify the copy

**SQL database.** Run `vibedb-verify verify` against the copied catalog path so the verifier reads the catalog's table list and checks the store and recovery journal for every table it references:

```sh
./bin/vibedb-verify verify "$backup_dir"/app.vdb
```

Passing the `app.vdb.tables/` directory checks the same tables. Expect one
`member` line per table, then a summary and a result:

```text
member table="notes" file=9e19dea10b5f2eb099490a910c4c6839d22c4e971fc6f8971aacadcfca4b1024.vjc documents=2 index_check="" row_terms=0 postings=0 findings=0 unlisted=0 result=ok
summary txn_log=absent decisions=0 journals=1 members=1 unknown=0 findings=0
result ok
```

Confirm that the verifier exits with status `0` and prints `result ok`, with one `member` line and the expected `documents=` count for every table. If a store referenced by the catalog is absent, verification fails with `missing_table`. If a store lost its newest root after its recovery journal had already advanced past it, verification fails with `journal_ahead` and reopening that table will be refused.

**Low-level directory.** Pass the copied directory path directly:

```sh
./bin/vibedb-verify verify "$backup_dir"
```

Expect one `member table=... findings=0 ... result=ok` line per table, a `summary` line reporting `findings=0`, a final `result ok` line, and exit status `0`. An `unknown entry` line flags a file not owned by the database and should be investigated.

If any check fails, the verifier prints `finding kind=... detail="..."` lines, ends with `result fail findings=N`, and exits with status `1`. Keep the original source intact and consult [verification](verification.md) to interpret each finding kind. Record both the writer build's commit and the verifier output alongside the backup.

## 4. Test a restore

1. Leave the backup directory untouched and copy it into a new empty directory.
2. Open that second copy using the exact build that wrote it, passing the copied catalog path (such as `restore/app.vdb`) for SQL databases, or the directory path for low-level databases.
3. Compare the table list and row counts against your inventory, and read a known key both directly and through an index, because `vibedb-verify` cannot detect an omitted table.
4. Close the restored copy cleanly, then record the build revision, verification results, and restore duration.

If reopening fails, retain the source, backup, and restore copy for [diagnosis](verification.md). An error reporting `recovery journal is ahead of the store root` indicates that a table file is older than its journal, meaning either the copy mixed generations or a table file was damaged.

## Source map

- [vibedb.go](../../vibedb.go) opens the catalog.
- [sql/driver/catalog.go](../../sql/driver/catalog.go) names the lock, tables directory and job journal.
- [sql/driver/staged_commit.go](../../sql/driver/staged_commit.go) and [bulk_load.go](../../sql/driver/bulk_load.go) name the two markers.
- [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go) is the verifier.
