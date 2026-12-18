# Command-line reference

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Shipped binaries tied to one exact build. Usage errors generally exit `2`;
runtime failures exit `1` (`vibedb-operator` exits `2` on all errors;
`vibedb-verify` takes positional args and treats `-h` as a path).

| Binary | Role |
| --- | --- |
| `vibedb` | Local RF3 cluster launcher (`cluster dev`), PG16 `pg_dump` streaming importer (`import`), cluster diagnostics (`cluster doctor`), and operator CLI (PKI, policy, version, scaling, PITR, backup) |
| `vibedb-shard` | Physical-node (`serve-node`), RF3 member (`serve-rf3`), and static shard server |
| `vibedb-gateway` | Standalone gateway, schema rollout, restore activation, and offline backup repository list/release |
| `vibedb-verify` | Offline `verify`, `salvage`, and `repack` for durable store files |
| `vibedb-operator` | `VibeDBCluster` Kubernetes reconciling operator (`reconcile`), Kind manifest renderer/bootstrapper, and RF3 restore helpers |
| `vibedb-kube-qualify` | Kind qualification probe (`write`, `verify`, `measure`, `dns`) |

## `vibedb`

### `cluster dev`

Launches and supervises a local RF3 (or RF1 no-HA) development cluster
([local cluster guide](../operations/local-cluster.md)):

```sh
vibedb cluster dev --root <abs-path> [--replicas 3] [--physical-nodes 3|6] \
  [--pg-listen 127.0.0.1:7432 | --pg-listens addr1,addr2,...] \
  [--metrics-http-listens addr1,addr2,...] [--node-max-memory-bytes N] \
  [--table-schema file.sql]... [--global-index name]... \
  [--read-authority=true|false] \
  [--tls-ca-certificate ca.pem --tls-ca-key ca.key] \
  [--shard-binary path] [--diagnostics-on-exit]
```

Child readiness timeout: 30 s; shutdown grace: 10 s; retained child log tail:
64 KiB. Exits all children if any node stops.

`--node-max-memory-bytes` passes `-max-memory-bytes` to every physical node;
unset, each node derives its bound from a cgroup limit.

`--metrics-http-listens` gives each physical node, in order, its loopback
`/healthz`, `/readyz`, and Prometheus `/metrics` endpoint (`serve-node
-metrics-http-listen`). It needs exactly one distinct literal loopback address
per physical node and is not retained across restarts.

`--table-schema` reads a startup file with one `CREATE TABLE` and optional
named indexes. Declare unique indexes to make them global. Use
`--global-index` to select a named non-unique index for global placement.
The supervisor retains the declaration in `tables.vibejson`.

The startup loader and [online DDL](../api/pgwire.md) use different
validation paths. Test an online index build on a populated table through
SQL. See the [gateway tests](../../gateway/cluster_multicolumn_unique_and_fk_test.go)
for composite keys, duplicate rejection and rollback.

### `import` (`pg_dump` streaming loader)

Load a PostgreSQL 16 plain SQL dump into an embedded catalog or a live
wire endpoint. The importer accepts `COPY ... FROM stdin` and `--inserts`.
Use a fresh destination and check the import report before switching over.

```sh
vibedb import (--db <path> | --dsn <postgres://...>) \
  [--file <dump.sql | ->] [--batch-size 2000] [--batch-bytes 4194304] \
  [--insert-batch N] [--skip-unsupported] [--continue-on-error] [--bulk] \
  [--progress] [--json] [dump.sql | -]
```

The embedded driver supports [row and statement triggers](sql.md#row-validation-triggers)
for validation, field rewrites and audit inserts.
Unsupported trigger definitions and `ALTER TABLE ... ENABLE/DISABLE TRIGGER`
stop the import by default. Outside an explicit transaction,
`--skip-unsupported` reports and counts each skipped directive. Review these
before using the imported database. A skipped trigger will not enforce its
rule. In an explicit transaction a rejected statement stops the import
because the transaction may have aborted.

An ordinary import commits every COPY batch (at most 64 rows into the
embedded store) with a power-safe journal sync (`F_FULLFSYNC` on macOS).
`--bulk` (embedded `--db` only) defers those barriers for the whole import:

- The target database must have no tables. Before any barrier is deferred the
  importer writes and fences `<db>.bulkload` beside the catalog.
- Table files are written without fsync; `ALTER TABLE ... ADD PRIMARY KEY`
  rebuilds and `CREATE INDEX` leaf splits skip their checkpoint barriers too.
- Tables also write nothing that exists only for crash recovery: no
  recovery-journal record (a record only replays a write after a crash, and
  after a crash the marker refuses the database), so the journal neither grows
  nor forces a checkpoint each time it fills, and no hole punch releases file
  space a checkpoint freed (the load reuses that space). A table checkpoints
  when its dirty pages would pass a quarter of its page cache (64 MiB by
  default).
- At the end every table folds the loaded rows into a checkpoint before its
  journal accepts another record, is fenced at power-safe strength, the catalog
  and table directories are fenced, and only then is the marker removed. The
  command reports success after that, so a successful `--bulk` import is as
  durable as an ordinary one, and writes made after it are journaled as usual.
- If the import fails, is cancelled, or the process or machine dies before the
  end, the marker stays and every later open of the database fails with
  `database was left by an interrupted bulk load`. Delete `<db>`, `<db>.tables`,
  and `<db>.bulkload` and run the import again.
- `--bulk` with `--dsn` is rejected: a pgwire server owns its own durability.

Independently of `--bulk`, the replacement table built by a post-data
`ADD PRIMARY KEY` is private until it is published, so it is fenced once before
publication instead of once per 64-row batch, and duplicate keys are detected
from the replacement's row count instead of an in-memory set of every key.

#### Schema first, then data (`--bulk`)

`pg_dump` writes primary keys in its post-data section, after the rows, so a
dump loaded in its own order adds every primary key to a populated table and
rewrites that table under the new key: a second full load. With `--bulk` the
schema can be piped first instead:

```sh
{ pg_dump --schema-only --no-owner --no-privileges ...
  pg_dump --data-only ...; } | vibedb import --bulk --db new.vdb -
```

Install foreign keys before creating triggers on the same table. Adding a
foreign key after a trigger raises a dependency error (`2BP01`). Bulk
replay preserves the original statement order.

In `--bulk` mode the importer treats post-data statements by kind:

- `ALTER TABLE ... ADD [CONSTRAINT name] PRIMARY KEY` runs when it arrives. On
  a table that holds no rows yet it only changes the catalog, so the rows then
  load under their final key. On a populated table it is the same rewrite as
  before.
- Every other post-data statement is queued as text and replayed in its
  original order after the last statement of the stream, before the final
  durable fence: `CREATE [UNIQUE] INDEX`, `ADD CONSTRAINT` of a `UNIQUE`,
  `FOREIGN KEY`, `EXCLUDE` or `CHECK`, `ALTER TABLE ... CLUSTER ON`,
  `REPLICA IDENTITY`, `ENABLE`/`DISABLE ... TRIGGER`/`RULE`,
  `ENABLE ROW LEVEL SECURITY`, `ALTER INDEX`, `CREATE [CONSTRAINT] TRIGGER`,
  `CREATE RULE`, `CREATE POLICY`, `CREATE`/`ALTER STATISTICS`,
  `CREATE`/`ALTER EVENT TRIGGER`, `CREATE`/`ALTER PUBLICATION` and
  `SUBSCRIPTION`, `REFRESH MATERIALIZED VIEW`, and `COMMENT ON` or
  `SECURITY LABEL ON` such objects. COPY therefore maintains no secondary index
  and checks no deferred constraint, and a materialized view is refreshed over
  the loaded rows.
- Session settings (`SET`, `RESET`), `pg_dump`'s `SELECT pg_catalog.setval(...)`
  and `set_config(...)` calls, `COPY`, plain `INSERT ... VALUES` with literal
  values, and `GRANT`/`REVOKE`/`ALTER DEFAULT PRIVILEGES` run immediately.
- Any other statement (for example `UPDATE`, `DELETE`, `INSERT ... ON CONFLICT`,
  `INSERT ... SELECT`, another `SELECT`, `CALL`, `DO`, DDL) could observe a queued
  index, constraint or trigger, so the queue is replayed before it runs and
  the import reports `deferred post-data replayed early`. Later post-data
  statements are queued again. Statements inside an explicit `BEGIN ... COMMIT`
  are never deferred.

The same rule serves `pg_dump`'s own order: there the queue simply replays at
the end, so both orders build the same catalog, rows and indexes. A violated
`UNIQUE` or `FOREIGN KEY` is reported when its statement replays, as
`deferred post-data statement i of n`, after all rows were loaded; a duplicate
primary key fails the `COPY` itself in the schema-first order.
`--skip-unsupported` applies to replayed statements as to any other. The queue
holds statement text only and is bounded at 64 MiB; a stream that exceeds it
fails and must be imported in `pg_dump`'s own order. `--progress` prints one
line per replayed statement (`phase=post-data stmt=i/n`) at most once per
interval, and repeats the line of a statement still running, so a long index
build stays visible. After a `--bulk` import that rewrote populated tables to
add their primary keys, the command says how many. Without `--bulk` nothing is
deferred.

By default the import stops at the first statement or COPY block that fails.
`--continue-on-error` (embedded `--db` only) passes over the failure and goes
on with the next statement, as `psql` does without `ON_ERROR_STOP`:

- Each failure is printed to stderr when it happens and counted in the final
  summary. The exit status is 1 when anything was passed over, and `--json`
  lists the first 256 failures under `failure_list`.
- A failed COPY block keeps the rows committed before the failing batch and
  discards the rest of the block, so that table holds a prefix of its rows.
  The failure line says how many rows were kept.
- Row-by-row `INSERT` statements commit one at a time in this mode, so a
  failing row takes no other row with it.
- With `--bulk`, failed post-data statements are passed over the same way and
  the database is still fenced and left openable.
- The import still stops on a failure of the input stream (for example a COPY
  block cut off before its terminator), on cancellation, and at an explicit
  `BEGIN ... COMMIT` block that fails.

Measured on a real PG16 dump of one wide table (42,034 rows, about 9 KiB each,
with a `tsvector` and a `vector(1024)` column, five secondary indexes) plus the
1,616 parent rows its foreign key needs, and the schema's full post-data (188
statements), one run each (two in `pg_dump` order) on the loaded machine
described below (load average 60-100), so wall times are noisy:

| Order | rows loaded (COPY done) | post-data replay starts | total wall | user CPU |
|---|---|---|---|---|
| `pg_dump` order, before this change | - | - | 242 s | 73.6 s |
| `pg_dump` order | 45 s / 61 s | 76 s / 106 s | 353 s / 335 s | 75.0 s / 72.9 s |
| schema first | 42 s | 47 s | 146 s | 61.5 s |
| schema first, before this change | - | - | 425 s | 107.5 s |

In `pg_dump` order the gap between the end of COPY and the replay is the
primary-key rewrite of the loaded table; schema first it is gone. Before this
change the schema-first order maintained every index during COPY. Most of the
replay is the serial `hnsw` index build.

Measurements below were taken on an Apple M4 Max (macOS, APFS) while the
machine ran heavy unrelated work (load average 60-113 on 16 cores), so they are
noisy and understate what an idle machine does; treat the ratios, not the
absolute rates, as the result.

`vibedb import` CLI, synthetic dump of one 200,000-row table (18.19 MiB) with a
post-data `ADD PRIMARY KEY` and two `CREATE INDEX`, two runs each:

| Build | rows/s | MiB/s | wall | user CPU |
|---|---|---|---|---|
| before this change | 952 / 1,118 | 0.09 / 0.10 | 210 s / 179 s | 42.0 s / 41.5 s |
| ordinary import | 1,260 / 1,530 | 0.11 / 0.14 | 159 s / 131 s | 41.3 s / 41.3 s |
| `--bulk` | 1,681 / 2,280 | 0.15 / 0.21 | 119 s / 88 s | 41.3 s / 41.1 s |

`BenchmarkImportPGDumpShape` (`internal/pgdump`, 200,000 events, 20,001 accounts, 4
`--inserts` rows, a materialized view, and post-data PK/UNIQUE/FK/indexes), three interleaved runs, best
run: ordinary 1,538 rows/s, `--bulk` 2,191 rows/s.

On the 1,905-row LexSimplex benchmark dump (`BenchmarkLexSimplex_PGDumpImport`
and `...ImportBulk`) `--bulk` was slower in every run (for example 428 vs 308
rows/s): the dump is dominated by per-statement DDL cost, and `--bulk` adds a
fixed cost (the marker plus one checkpoint and power-safe fence per table at
the end) that its few COPY batches do not repay.

A CPU profile of a `--bulk` import shows the remaining per-row cost: most COPY
CPU, and most of the `ADD PRIMARY KEY` rebuild, re-renders and re-encodes the
target compact primary leaf for every 64-row batch.

`--bulk` on a synthetic dump of one 12,000-row table (226.99 MiB, about 19 KB
of text per row, a generated `tsvector` column), before and after `--bulk`
stopped writing recovery records and hole punches and checkpoints stopped
re-compressing out-of-line values, back to back on the loaded machine (load
average 26-53):

| | before | after |
|---|---|---|
| CPU profile samples | 13.30 s | 10.29 s |
| of which checkpoints | 2.18 s | 0.17 s |
| of which LZ4 compression | 3.91 s | 1.79 s |
| journal appends / grows / recycles (3,000-row prefix) | 78 / 48 / 97 | 3 / 2 / 9 |
| hole punches (3,000-row prefix) | 97 | 6 |
| user CPU of the whole command, two runs | 14.6 s / 13.0 s | 9.8 s / 10.8 s |
| peak RSS | 147 MB / 145 MB | 139 MB / 139 MB |
| database size on disk | 278 MB | 279 MB |

Wall time on that machine varied from 13 s to 60 s for the same binary, so it
is not reported. Generated columns are now 56% of the remaining CPU.

### `cluster doctor`

Probes gateway and shard observability endpoints (`/healthz`, `/readyz`,
`/metrics`, TLS certificates) to report endpoint health, Raft quorum, leader
balance, version skew, memory/page-cache utilization, `DiskSpaceGuard` headroom,
WAL/PITR/backup lag, TLS certificate expiry, and query health:

```sh
vibedb cluster doctor [--gateways <url,...>] [--shards <url,...>] \
  [--endpoints <url,...>] [--cluster-root <dir>] \
  [--ca-cert <pem>] [--cert <pem> --key <pem>] [--timeout 5s] [--json]
```

### PKI, policy, and version

```sh
# Mint operator cert & operator-profile.vibejson from cluster CA
vibedb cluster init-operator --ca-cert ca.pem --ca-key ca.key \
  --trust-domain-from existing-leaf.pem --address 127.0.0.1:17400 \
  --server-node <32-hex> --out-dir /abs/op [--policy policy.vibejson --update-policy] [--valid-days 30]

# Mint empty storage node credentials, prepare-node.vibejson & node-descriptor.vibejson
vibedb cluster init-node --ca-cert ca.pem --ca-key ca.key \
  --trust-domain-from existing-leaf.pem --root /abs/node-data --out-dir /abs/node-out \
  --policy /abs/authorization-policy.vibejson [--update-policy] --failure-domain rack-4 \
  --peer host:p1 --native host:p2 --snapshot host:p3 --control host:p4 \
  --grant-node <32-hex>[,<32-hex>...] [--gateway host:p5]

# Renew a leaf certificate for its existing key (same service-key digest), then
# apply it to the running process with SIGHUP
vibedb cluster rotate-cert --reuse-key --ca-cert ca.pem --ca-key ca.key \
  --cert leaf.pem --key leaf.key [--valid-for 8760h] [--node-descriptor node-descriptor.vibejson]

# Without --reuse-key a new P-256 key is generated: the service-key digest
# changes, so peers refuse the node until a fresh physical peer record is
# published and the process restarts
vibedb cluster rotate-cert --ca-cert ca.pem --ca-key ca.key \
  --cert leaf.pem --key leaf.key [--valid-for 8760h] [--node-descriptor node-descriptor.vibejson]

# Inspect or atomically edit authorization-policy.vibejson
vibedb cluster policy show   --policy /abs/authorization-policy.vibejson
vibedb cluster policy grant  --policy /abs/authorization-policy.vibejson --node-id <hex> --capabilities <cap>[,<cap>...]
vibedb cluster policy revoke --policy /abs/authorization-policy.vibejson --node-id <hex> (--all | --capabilities <cap>[,<cap>...])

# Verify, prune, or export a Raft log archive (filesystem path or s3://).
# status reports chain verification, per-group index ranges, and gaps;
# export writes archived entries to <dir> and does not restore a database.
vibedb cluster pitr status --archive <path|s3://...> [--json]
vibedb cluster pitr prune  --archive <path|s3://...> --before <RFC3339|LSN>
vibedb cluster pitr export --archive <path|s3://...> (--to-timestamp <RFC3339> | --to-lsn <n> | --latest) --out <dir>

# Print this binary's version window; --check-peers validates version
# strings you supply against it and does not query running nodes
vibedb cluster version [--check-peers 1.0,1.1] [--active 1.0] [--json]
```

### Session snapshots and promotion

```sh
vibedb snapshot --root <repo> --db <offline-catalog> [--every <duration>]
vibedb snapshot --root <repo> --listen <address> --cert <pem> --key <pem>
vibedb snapshot --root <repo> --from <https-url> [--every <duration>]
vibedb snapshot --root <repo> --restore <new-directory> [--version <sha256>]
vibedb cluster promote --root <dir> --db <offline-catalog> --table-schema <sql> --pg-listen <address>
vibedb cluster promote --root <dir> [--status | --cancel | --standby]
```

Set `VIBEDB_SNAPSHOT_TOKEN` on both HTTPS endpoints. See
[live snapshots and promotion](../design/local-promotion.md) to capture
an open session, provision standbys or plan a permanent ownership transfer.

### Backup and archive replay

```sh
vibedb cluster backup create --profile <file> [--backup-id <hex>] [--consistent] [--json]
vibedb cluster backup status --profile <file> --backup-id <hex> [--json]
vibedb cluster backup list --profile <file> [--json]
vibedb cluster pitr restore --archive <path> --output-dir <dir> [--group-id <group>] [--until-index <n>] [--until-time <RFC3339>] [--json]
```

Use [backup and restore](../operations/backup-restore.md) to choose between
a coordinated snapshot, independent group backups and a single group replay.

### Online cluster scaling

Authenticate via `--profile <operator-profile.vibejson>` (`topology` for reads;
`topology` + `membership` for mutations; pass `--request-id <64-hex>` for
idempotent retries; `--wait` up to `24h`; `--json` for full structured output):

```sh
vibedb cluster nodes        --profile <f> [--json] [--wait d]
vibedb cluster join         --profile <f> --node-file <desc> [--request-id hex] [--json] [--wait d]
vibedb cluster rebalance    --profile <f> [--desired-node-count n] [--max-moves n] [--max-migration-bytes n] [--hysteresis-ppm n] [--request-id hex] [--json] [--wait d]
vibedb cluster decommission --profile <f> --node <32-hex> --incarnation n [--request-id hex] [--json] [--wait d]
vibedb cluster status       --profile <f> --operation <64-hex> [--json] [--wait d]
```

## `vibedb-shard`

| Subcommand | Purpose |
| --- | --- |
| `prepare-node-rf3` / `prepare-node-group-rf3` | Prepare a physical node (shared node log + 0..4,096 groups) or add one group |
| `serve-node` | Serve a prepared physical node with embedded frontend |
| `prepare-rf3` / `serve-rf3` / `bootstrap-rf3` / `adopt-restored-rf3` | Prepare, serve, cold-bootstrap, or adopt standalone RF3 member(s) |
| `init` / `serve` | Static development shard (non-RF3) |

### `serve-node` flags

All CLI `RuntimeOps` flags are preserved across `SIGHUP` manifest reloads:

| Flag | Default | Meaning |
| --- | ---: | --- |
| `-manifest` | required | Canonical prepared physical-node manifest |
| `-reload-prepared-groups` | `false` | Allow `SIGHUP` to append durably prepared groups |
| `-execution-lanes` | `8` | Power-of-two Raft execution lanes (1–64) |
| `-metrics-http-listen` | `""` | Loopback HTTP observability listener (`/healthz`, `/readyz`, `/metrics`) |
| `-frontend-drain-grace-period` | `0` | Force-close lingering sessions after grace window (`0` waits indefinitely) |
| `-max-memory-bytes` | unset | Memory admission watermark and node memory plan bound; unset derives 90% of a finite cgroup limit, explicit `0` disables both ([limits](limits.md#process-memory-and-file-descriptors)) |
| `-min-free-disk-bytes` / `-disk-watermark-path` | `0` / manifest dir | Hard minimum free filesystem bytes admission watermark |
| `-slow-query-threshold` | `0` | Log slow reads/writes exceeding duration (`0` disables) |
| `-controller-lease-dir` | `""` | Shared dir for durable CAS-fenced controller lease failover |
| `-controller-lease-key` / `-controller-lease-ttl` | `vibedb/controller/primary` / `10s` | Lease key and TTL when `-controller-lease-dir` is set |
| `-pitr-archive-dir` / `-pitr-s3-bucket` | `""` / `""` | Raft log archive target, filesystem or S3-compatible, one per node (mutually exclusive; neither disables archiving); `-pitr-s3-endpoint`, `-pitr-s3-region`, `-pitr-s3-prefix`, `-pitr-s3-path-style` configure S3 ([archive](../operations/backup-restore.md#raft-log-archiving-and-wal-export)) |
| `-pitr-interval` / `-pitr-max-segment-records` | `5s` / `4096` | Archive flush interval and records per `VPIT` segment |
| `-pitr-retention-ceiling-bytes` | `1073741824` | Retained node-log bytes up to which checkpoints wait for a failing archiver; above it they proceed and the archive records a gap |
| `-otel-endpoint` / `-otel-service-name` / `-otel-sample-ratio` | `""` / service default / `1.0` | Optional OTLP/HTTP OpenTelemetry trace export (also reads `OTEL_EXPORTER_OTLP_*` / `OTEL_SERVICE_NAME`; empty uses 0-alloc `NoopTracer`); `vibedb-gateway serve` also supports `-stat-statements-max` and `-peer-observability-endpoint` |

Signals: `SIGUSR1` dumps `rf3-diagnostics.json`; `SIGINT`/`SIGTERM` stop
cleanly. `SIGHUP` reloads TLS credentials from the manifest's certificate, key,
and roots paths in `serve-node` and `serve-rf3` (and from
`--tls-certificate`/`--tls-key`/`--tls-roots` in `vibedb-gateway serve`), and
with `-reload-prepared-groups` also appends prepared groups (retaining all
`RuntimeOps`); the two reloads succeed or fail independently.

A credential reload loads and validates every file before applying anything.
A missing or corrupt file, an untrusted chain, or a leaf for a different key
is refused with one stderr line and the running credentials stay in force. On
success, new handshakes present the new certificate and trust the new roots;
established connections continue. Because the roots file is reloaded, a CA
can be rolled with overlap: add the new CA to every roots bundle and `SIGHUP`,
reissue leaves from the new CA with `--reuse-key` and `SIGHUP`, then remove
the old CA and `SIGHUP`.

## `vibedb-gateway`

| Subcommand | Purpose |
| --- | --- |
| `inspect` / `validate` | Inspect or validate a catalog file (`-catalog`) |
| `serve` | Standalone gateway (`-catalog`, `-catalog-route-seed`, TLS/policy, `-replica-control-manifest`, `-backup-repository`, `-metrics-http-listen`, `-max-memory-bytes`, `-min-free-disk-bytes`, `-disk-watermark-path`, `-slow-query-threshold`, `-pg-dev-listen`, etc.) |
| `schema-rollout` | Run one `N → N+1` schema rollout (`-schema-rollout-plan`) |
| `restore-activate` | Activate restored RF3 groups (`-manifest`) |
| `backup-repository list\|release` | List or release published backups in a stopped gateway's repository (`-repository`, `-backup-id`, `-max-*` limits); see [backup and restore](../operations/backup-restore.md#list-and-release-backups) |

## `vibedb-verify` and Kubernetes helpers

```sh
vibedb-verify verify  <store-file|database-dir>   # read-only structural, row-count and exact-index check; for a dir, per member plus txn pairing
vibedb-verify salvage <store-file> <output-file>  # read-only partial inline salvage
vibedb-verify repack  <store-file> <output-file>  # opens source read/write; use a copy!
```

- `vibedb-operator`: `reconcile`, `bootstrap`, `render`, `validate`, `prepare`,
  `prepare-gateway`, `restore-group`, `adopt-restore` ([Kubernetes](../operations/kubernetes.md),
  [backup/restore](../operations/backup-restore.md)).
- `vibedb-kube-qualify`: `write`, `verify`, `measure`, `dns` (Kind lane probes).

## Source map

- [cmd/vibedb/](../../cmd/vibedb/) · [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) · [cmd/vibedb-gateway/](../../cmd/vibedb-gateway/)
- [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go) · [cmd/vibedb-operator/](../../cmd/vibedb-operator/) · [cmd/vibedb-kube-qualify/](../../cmd/vibedb-kube-qualify/)
