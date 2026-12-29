# Offline promotion to three replicas

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

**Promotion permanently fences the source against local opens.** Stop the
application, verify the [schema restrictions](local-promotion.md#check-before-you-move),
and install both [cluster binaries](../operations/local-cluster.md) from the
same revision as the writer. Databases that must continue accepting writes
during preparation should use [online promotion](online-promotion.md).

## Keep columnar storage

Include `USING columnar` in the declaration for every columnar table. The
importer verifies storage layouts before preparing replicas and copies
checkpoint pages directly; omitting `USING columnar` on a columnar source or
adding it to a row table fails with `declared storage layout differs from the
source`. Changing storage layout requires a logical export.

## How procedures and triggers move

Both offline and online promotion take only table and index declarations;
VibeDB reads procedures, trigger functions, and bindings directly from the
locked source catalog. Bindings contribute to the initial replicated schema
digest, and copying existing rows does not fire triggers.

The checksummed promotion job record—including schemas and routines—must fit
within 4 MiB. Before enabling clients, the gateway imports the routine
definitions and writes a digest into the RF3 catalog so that retrying an
interrupted import preserves the original identities and a restart cannot undo
subsequent replacements or drops.

## Promote a database

Take and verify a backup before starting. Supply one schema file per table
containing the original `CREATE TABLE` followed by its `CREATE INDEX`
statements:

```sql
CREATE TABLE items (id TEXT PRIMARY KEY, kind TEXT NOT NULL);
CREATE INDEX by_kind ON items (kind);
```

Each declaration must preserve the source table's exact `CHECK` constraints,
`DEFAULT` and generated columns, identity specification, `JSON` and timestamp
column types, and foreign keys. Promotion checks those rules against the locked
source catalog before preparing any member and refuses additions, omissions, or
modifications. Existing rows are not revalidated against the constraints
because the source already enforced them; each replica copy is verified at the
file level and by row count.

Choose an empty root directory on a single host, keep it at the same absolute
path, and repeat `--table-schema` for each table:

```sh
vibedb cluster promote --db app.vdb --root /data/rf3 \
  --table-schema items.sql --pg-listen 127.0.0.1:7432
vibedb cluster promote --root /data/rf3 --status
vibedb cluster dev --root /data/rf3 --pg-listen 127.0.0.1:7432
```

The first two commands print one summary line containing the 64-digit job ID,
its phase, the count of prepared replicas out of three per table, and the
source and root paths (shown here for a two-table database):

```text
11871db4…b353a152 active 6/6 replicas /data/app.vdb -> /data/rf3
```

Once fenced, the source refuses local opens with `source catalog retired by
promotion job` and the job ID. Retrying the same job verifies the catalog
envelope behind the fence and syncs the directory without restaging replicas,
stopping on a truncated envelope or checksum failure. Preserve both the source
and cluster directories until recovery is complete.

Runtime failures print `cluster promote` followed by the reason on standard
error and exit with status 1; invalid flag combinations (such as a missing
`--root`) print `cluster promote: --root is required` and usage on standard
error and exit with status 2.

| Message | Cause |
| --- | --- |
| `cluster promote provide one declaration per local table` | The number of `--table-schema` files differs from the number of tables in the source. |
| `cluster promote table "bookings": declared FOREIGN KEY constraints differ from the source` | The declaration drops or changes a foreign key. The same form names `CHECK constraints`. |
| `cluster promote promotion requires an empty root` | `--root` exists and is not empty. |
| `cluster promote resume using --root alone` | The root already holds a job. Rerun with only `--root`. |

All four messages above were captured against a two-table database. Because a
refused declaration leaves a job record behind in the root, start the next
attempt in a new empty root directory.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A promotion killed at each phase is finished by rerunning it. Needs the shard binary. | `TestPromotion` in promotion_test.go |
| A table with a foreign key, a default and a check constraint is promoted with those rules. Needs the shard binary and `psql`. | `TestPromotionConstraints` in promotion_constraints_test.go |
| A declaration that differs from the source is refused. | `TestPromotionDeclarationParity` in [promotion_parity_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/clusterdriver/promotion_parity_test.go) |
| A node starts only on a root whose job record is intact, `active` and has no pending cut. | `TestPromotionGate` in [image_test.go](../../pkg/dbimage/image_test.go) |
| A promotion that carries procedures survives a crash and a retry. | `TestProcedurePromotionCrashAndRetry` in [procedure_promotion_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/procedure_promotion_test.go) |

Each table starts as a single range with three voters. Preparation copies the
verified pages and indexes before Raft computes its initial snapshot, giving
each member its own files and logs alongside the provisioned managed system
tables. Clients must connect to the new cluster endpoint and re-prepare
statements.

## Recover an interrupted promotion

```sh
vibedb cluster promote --root /data/rf3
```

The destination's `.promotion` record persists across crashes. A supervisor
acquires an exclusive lock on the root and validates prepared members before
advancing the job, running outside SQL because neither catalog remains
available throughout cutover.

| Last stage | Recovery action |
| --- | --- |
| Before cutover | The local writer lock protects preparation. If the process exits, the source can still be reopened; choose a fresh destination if a table changed. |
| Abandoning preparation | Run `vibedb cluster promote --root /data/rf3 --cancel` before fencing. The cancelled root stays on disk and cannot activate. |
| After fencing | Resume the same root. Neither side can serve until activation. **Never remove the fence or restore an old catalog over the source.** |
| Active | Start or verify the cluster. Rerunning promotion with `--root` alone leaves the active cluster untouched and exits with status 0. |

The irreversible fence occurs only after every copy of all three replicas for
every table has verified: an atomic catalog replacement blocks local opens,
including by older JSON catalog readers. Correspondingly, a cluster node
refuses to start on any root whose promotion job record is not `active`.

For automatic recovery, run a second supervisor on the same host with access to
the source, root, and shard binary. It waits for the durable job and exclusive
lock, resumes from the recorded phase, exits immediately if the job is already
active, and leaves a cancelled job cancelled:

```sh
vibedb cluster promote --root /data/rf3 --standby
```

Offline `--db` promotion prepares three local replicas per table on disk
without starting long-lived processes (`vibedb cluster dev` starts them). It
cannot enroll an existing remote cluster or survive loss of the host disk, so
retain the original files and a verified backup until the cluster is validated.
