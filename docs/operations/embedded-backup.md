# Back up an embedded database

[Documentation](../README.md) / [Operations](README.md) / Embedded backup

Use this page to copy a database that one Go process opens from a file, and
to prove the copy opens. Choose the method by how the application holds its
data.

| Source | What to save |
| --- | --- |
| A SQL session that must stay open, or a memory session | Call [`Save`](../design/live-snapshots.md#capture-a-live-session) on an idle session. |
| A SQL database opened with `vibedb.Open("app.vdb")` that you can stop | Copy its whole directory after a clean close, as below. |
| A low-level `durable.Database` directory | Copy the closed directory and run the directory verifier on the copy. |
| A replicated cluster | Follow the [RF3 procedure](backup-restore.md). |

**Stop the writer first.** A copy taken while the process runs can mix
files from different commits. Keep the application stopped for the whole
copy, including any automatic restart by a supervisor.

## Prerequisites

- The database lives in a directory of its own. `vibedb.Open("app.vdb")`
  creates `app.vdb`, `app.vdb.lock` and `app.vdb.tables/` side by side, and
  later files join them.
- A destination path that does not exist yet, outside that directory.
- A `vibedb-verify` built from the revision that wrote the data:

  ```sh
  mkdir -p ./bin
  GOEXPERIMENT=simd go build -o ./bin/vibedb-verify ./cmd/vibedb-verify
  ```

## 1. Close the database

Close cursors, snapshots, transactions and sessions, and check the error
`Close` returns. Investigate a persistence error even if teardown
finished. For a low-level database, `CloseCompleted() == false` means a
table, descriptor or writer lock is still held. Release the outstanding
handles and call `Close` again.

## 2. Copy the directory

Set `source_dir` to the database's directory and `backup_dir` to the new
path. The guard refuses to write into an existing destination.

```sh
(
  set -eu
  umask 077
  test ! -e "${backup_dir:?}"
  cp -pR "${source_dir:?}" "$backup_dir"
)
```

The subshell prints nothing and exits with status 0. Status 1 with no
output means `backup_dir` already exists.

Copy the directory, never a list of files. Beside the three files above, a
catalog can have these companions, and a copy without one that existed is
not a backup:

| File | Holds |
| --- | --- |
| `app.vdb.jobs` | The journal of background jobs. |
| `app.vdb.txstage` | A [large transaction](../transactions.md#large-transactions) whose commit was interrupted. The next open finishes or discards it. |
| `app.vdb.bulkload` | The marker of a bulk load in progress. |

## 3. Verify the copy

**SQL database.** Verify the copied catalog. The verifier reads the
catalog's table list and checks the store and recovery journal of every
table it names:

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

Require `result ok` and exit status 0, a `member` line for every table you
expect, and the `documents=` count you expect for each. A table the
catalog names whose store is absent fails as `missing_table`. A store that
lost its newest root, while its recovery journal had already moved past
that root, fails as `journal_ahead`: open would refuse that table.

**Low-level directory.** Verify the directory itself:

```sh
./bin/vibedb-verify verify "$backup_dir"
```

Expect one `member table=... findings=0 ... result=ok` line per table, a
`summary` line with `findings=0`, a final `result ok` and exit status 0.
An `unknown entry` line names a file the database does not own. Find out
why it is there.

Any finding prints `finding kind=... detail="..."` lines, ends with `result
fail findings=N` and exits with status 1. Keep the source, and see
[verification](verification.md) for what each kind means.

Record the build's commit and the verifier output with the backup.

## 4. Test a restore

1. Leave the backup untouched. Copy it again into an empty directory.
2. Open that second copy with the build that wrote it. For SQL, pass the
   path of the copied catalog, such as `restore/app.vdb`. For a low-level
   database, pass the copied directory.
3. Compare the table list and row counts with your inventory. Read a known
   key directly and through an index. The verifier cannot tell that a
   whole table is missing.
4. Close the copy and require a clean close. Record the build, the results
   and how long the restore took.

If the open fails, keep both copies and the source for
[diagnosis](verification.md). An open that reports `recovery journal is
ahead of the store root` means a table file is older than its journal: the
copy mixed generations, or a table file was damaged.

## Source map

- [vibedb.go](../../vibedb.go) opens the catalog.
- [sql/driver/catalog.go](../../sql/driver/catalog.go) names the lock, tables directory and job journal.
- [sql/driver/staged_commit.go](../../sql/driver/staged_commit.go) and [bulk_load.go](../../sql/driver/bulk_load.go) name the two markers.
- [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go) is the verifier.
