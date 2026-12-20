# Move a closed database to three replicas

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

**Promotion permanently prevents local opens.** Stop the application and
verify the [schema restrictions](local-promotion.md#check-before-you-move).
Install both [cluster binaries](../operations/local-cluster.md) from the
same revision as the writer. For a database that must serve writes during
setup, use [online promotion](online-promotion.md).

## Keep columnar storage

For each columnar table, include `USING columnar` in its declaration.
The importer checks the layout before preparing replicas and copies the
checkpoint pages directly. Omitting the clause on a columnar source or
adding it to a row table fails with `declared storage layout differs from
the source`. Use a logical export to change layouts.

## How procedures and triggers move

For either form of promotion, supply only table and index declarations.
VibeDB reads procedures, trigger functions and bindings from the locked
catalog. Bindings contribute to the initial replicated schema digest.
Copying existing rows does not fire triggers.

The checksummed promotion job must fit in 4 MiB including schemas and
routines. Before enabling clients the gateway imports the definitions and
saves a digest in the RF3 catalog. Repeating an interrupted import uses
the original identities. Once recorded, the digest prevents a restart
from undoing later replacements and drops.

## Promote a database

Take and verify a backup first. Supply one file per table, with the original
CREATE TABLE followed by its CREATE INDEX statements. For example, a database
with one table could use this declaration.

```sql
CREATE TABLE items (id TEXT PRIMARY KEY, kind TEXT NOT NULL);
CREATE INDEX by_kind ON items (kind);
```

Keep CHECK constraints, DEFAULT and generated columns, identity, `JSON`
and timestamp column types and foreign keys in the declaration exactly as
the source defines them. Promotion compares each rule with the locked
source catalog and refuses a declaration that adds or omits one, before it
prepares any member. Copied rows are not checked again against those
rules, because the source already enforced them. Each copy is verified as
a file and by row count.

Choose a fresh root on a single host. Keep it at the same absolute path.
Repeat `--table-schema` for additional tables.

```sh
vibedb cluster promote --db app.vdb --root /data/rf3 \
  --table-schema items.sql --pg-listen 127.0.0.1:7432
vibedb cluster promote --root /data/rf3 --status
vibedb cluster dev --root /data/rf3 --pg-listen 127.0.0.1:7432
```

The first two commands print one line: the 64-digit job ID, its phase,
the replicas prepared out of three per table, and the source and root
paths. For a database with two tables:

```text
11871db4…b353a152 active 6/6 replicas /data/app.vdb -> /data/rf3
```

The source now refuses local opens with `source catalog retired by
promotion job` and the job ID. Use the cluster. Retrying the same job
verifies the catalog envelope behind the fence and syncs the directory
without staging again. A truncated envelope or checksum failure stops
the retry. Preserve the source and cluster files for recovery.

A failure prints `cluster promote` and the reason on standard error and
exits with status 1. A wrong combination of flags, such as a missing
`--root`, prints `cluster promote: --root is required` and the usage on
standard error and exits with status 2.

| Message | Cause |
| --- | --- |
| `cluster promote provide one declaration per local table` | The number of `--table-schema` files differs from the number of tables in the source. |
| `cluster promote table "bookings": declared FOREIGN KEY constraints differ from the source` | The declaration drops or changes a foreign key. The same form names `CHECK constraints`. |
| `cluster promote promotion requires an empty root` | `--root` exists and is not empty. |
| `cluster promote resume using --root alone` | The root already holds a job. Rerun with only `--root`. |

All four messages are from runs against a two-table database. The
refused declaration left a job record in the root, so start the next
attempt in a new root.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A promotion killed at each phase is finished by rerunning it. Needs the shard binary. | `TestPromotion` in [promotion_test.go](../../cmd/vibedb/promotion_test.go) |
| A table with a foreign key, a default and a check constraint is promoted with those rules. Needs the shard binary and `psql`. | `TestPromotionConstraints` in [promotion_constraints_test.go](../../cmd/vibedb/promotion_constraints_test.go) |
| A declaration that differs from the source is refused. | `TestPromotionDeclarationParity` in [promotion_parity_test.go](../../sql/driver/promotion_parity_test.go) |
| A node starts only on a root whose job record is intact, `active` and has no pending cut. | `TestPromotionGate` in [image_test.go](../../internal/dbimage/image_test.go) |
| A promotion that carries procedures survives a crash and a retry. | `TestProcedurePromotionCrashAndRetry` in [procedure_promotion_test.go](../../gateway/procedure_promotion_test.go) |

Each table starts as one range with three voters. Preparation copies the
verified pages and indexes before Raft computes its initial snapshot. Each
member has its own files and logs. Existing managed system tables are
provisioned alongside the imported tables. Connect through the new cluster
endpoint and prepare statements again.

## Recover an interrupted promotion

```sh
vibedb cluster promote --root /data/rf3
```

The destination's `.promotion` record survives a crash. A supervisor
holds an exclusive lock on the root and checks the prepared members
before continuing. The job runs outside SQL because neither catalog
remains available throughout cutover.

| Last stage | What to do |
| --- | --- |
| Before cutover | The local writer lock protects preparation. If the process exits, you can reopen the source. If a table changed, choose a fresh destination. |
| Abandoning preparation | Run `vibedb cluster promote --root /data/rf3 --cancel` before fencing. The cancelled root stays on disk and cannot activate. |
| After fencing | Resume the same root. Neither side can serve until activation. **Never remove the fence or restore an old catalog over the source.** |
| Active | Start or verify the cluster. Repeating promotion with `--root` alone leaves the active cluster alone and exits with status 0. |

The irreversible step occurs after all three copies of every table verify.
An atomic catalog replacement prevents local opens, including by older
JSON catalog readers.

The invariant behind this table: the source catalog is replaced with the
fence only after the job is durably recorded as prepared and every copy
has verified, and a node refuses to start on a root whose job is not
active.

For automatic recovery, start a second supervisor on the same host with
access to the source, root and shard binary. It waits for the durable job
and exclusive lock, then resumes from the recorded phase. It exits when
the job is already active. A cancelled job stays cancelled.

```sh
vibedb cluster promote --root /data/rf3 --standby
```

The `--db` job prepares the files of three local replicas per table
offline and starts no long-lived process; `vibedb cluster dev` starts
them. It cannot enroll an existing
remote cluster or recover from loss of the host disk. Keep the original
files and backup until the new cluster is verified.
