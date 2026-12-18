# Back up an embedded database

[Documentation](../README.md) / [Operations](README.md) / Embedded backup

Choose a backup method by how the application opens its data.

| Source | What to save |
| --- | --- |
| Open SQL database | Use the [snapshot API](../design/local-promotion.md) on an idle session. This also covers in-memory databases. |
| Closed SQL database opened with `vibedb.Open("app.vdb")` | Copy the entire private parent directory, including the catalog, lock, tables and any job journal. |
| Low-level `durable.Database` | Copy the closed directory with its journals and `txn.vtm`. Verify that copy as described below. |
| Replicated cluster | Follow the [RF3 procedure](backup-restore.md). |

A live file copy can mix generations. Keep the application stopped for the
entire copy, including any automatic restart by a supervisor.

## Copy and verify

Close cursors, snapshots, transactions and sessions. Check the error
from `Close`. For a low-level database, `CloseCompleted() == false` means
you must release outstanding handles and retry. Investigate any persistence
error even if teardown completed.

**SQL catalog.** For a database in a dedicated directory, set
`source_dir` to that directory. Set `backup_dir` to a new path outside it.

```sh
(
  set -eu
  umask 077
  test ! -e "${backup_dir:?}"
  cp -pR "${source_dir:?}" "$backup_dir"
)
```

Check for the catalog, `app.vdb.lock`, the full `app.vdb.tables/` tree
and any [`app.vdb.jobs` journal](../../sql/driver/catalog.go) present in
the original. Continue with [the restore test](#test-a-restore).

**Low-level directory.** Build from the writer revision. Set `source_dir`
to the closed directory and `backup_dir` to a new path outside it.

```sh
(
  set -eu
  mkdir -p ./bin
  go build -o ./bin/vibedb-verify ./cmd/vibedb-verify
  test ! -e "${backup_dir:?}"
  cp -pR "${source_dir:?}" "$backup_dir"
  ./bin/vibedb-verify verify "$backup_dir"
)
```

Expect exit code zero, a successful result for every table and
`findings=0`. Investigate unexpected files. Record the writer commit and
the verification output alongside the backup.

## Test a restore

1. Leave the backup untouched. Restore a second copy into an empty directory.
2. Open that copy using the writer build. For SQL, pass the path to the
   copied catalog. For a low-level database, pass the copied directory.
3. Compare the table list and row counts with the application inventory.
   Check a known key both directly and through an index. A verifier cannot
   detect every omitted table.
4. Require a clean close. Record the build, test results and recovery time.
   If a check fails, keep both copies and the source for [diagnosis](verification.md).

## Source map

- [vibedb.go](../../vibedb.go) · [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go)
