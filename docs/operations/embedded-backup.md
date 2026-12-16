# Back up an embedded database

[Documentation](../README.md) / [Operations](README.md) / Embedded backup

Stop writers before copying files. For a live cluster use the
[RF3 procedure](backup-restore.md).

## Copy and verify

1. Release active results, sessions, snapshots and transactions. For a native
   database, require a successful `db.Close()`. If `db.CloseCompleted()` is
   false, release outstanding handles and retry. A persistence error needs
   investigation even if teardown finished.
2. Keep the whole directory, including journals and `txn.vtm`. For SQL,
   copy the catalog, its `.lock` file and its `.tables/` directory together.
3. For a native database, build the verifier from the writer revision.
   Set `source_dir` to the closed directory and `backup_dir` to an unused
   path outside it.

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

Expect exit code zero, a successful result for every collection and
`findings=0`. Investigate unexpected files. Record the writer commit and
the verification output alongside the backup.

## Test a restore

Make a second copy in a fresh directory. Open it with the original
application build, read a known key, run an indexed lookup and close cleanly.
Keep the first copy untouched. If a check fails, preserve the source and both
copies for [diagnosis](verification.md).

## Source map

- [vibedb.go](../../documents/vibedb.go) · [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go)
