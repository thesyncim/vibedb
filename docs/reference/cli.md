# Command-line reference

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Build all CLI binaries from the same repository revision, then pass `-h` to
any subcommand to inspect its exact flag list:

```sh
mkdir -p bin
GOEXPERIMENT=simd go build -o bin/ ./cmd/vibedb ./cmd/vibedb-shard ./cmd/vibedb-gateway ./cmd/vibedb-verify
./bin/vibedb cluster backup create -h
```

```text
Usage of cluster backup create:
  -allow-partial-transactions
        export each group's latest state independently instead of one consistent cut; a transaction across groups can be captured in only some of them
  -backup-id string
        64 lowercase hex digit backup operation ID
  ...
```

Invoking `vibedb`, `vibedb-shard`, or `vibedb-gateway` with no arguments
lists available subcommands. Flags accept either one or two leading dashes.
Most commands exit with status `2` on invalid arguments (including `-h`) and
status `1` on runtime errors; `vibedb` prints the specific error followed by
command usage to stderr. The Kubernetes operator exits with status `2` on any
error, and `vibedb-verify verify`, `salvage`, and `repack` accept no flags,
treating `-h` as a literal filename.

| Task | Binary |
| --- | --- |
| Start a local cluster, import data, or manage a deployment | [vibedb](#vibedb) |
| Prepare and serve storage nodes | [vibedb-shard](#vibedb-shard) |
| Serve a separate gateway, roll out a schema, or activate a restore | [vibedb-gateway](#vibedb-gateway) |
| Check a file offline or recover readable rows | [vibedb-verify](#vibedb-verify-and-kubernetes-helpers) |
| Manage Kubernetes or test a Kind deployment | [vibedb-operator and vibedb-kube-qualify](#vibedb-verify-and-kubernetes-helpers) |

In command synopses below, replace each `<placeholder>` with an actual
value. Square brackets denote optional arguments and vertical bars separate
alternatives; omit those metacharacters when invoking the command.

## `vibedb`

### `cluster dev`

Starts a [local cluster](../operations/local-cluster.md) with three replicas
by default. Use `--replicas 1` only for development without failover, since
both the PostgreSQL endpoint and per-node metrics listeners require three
replicas.

```sh
vibedb cluster dev --root "$PWD/dev-cluster" --pg-listen 127.0.0.1:7432
```

For custom placement, resource thresholds, or a startup schema, pass the
options below:

```text
vibedb cluster dev --root <abs-path> [--replicas 1|3] [--node-log] [--physical-nodes 3|6] \
  [--pg-listen 127.0.0.1:7432 | --pg-listens addr1,addr2,...] \
  [--metrics-http-listens addr1,addr2,...] [--node-max-memory-bytes N] \
  [--node-disk-soft-pressure-pct P] [--node-disk-hard-reserve-pct P] \
  [--node-disk-min-free-bytes N] \
  [--table-schema file.sql]... [--global-index name]... \
  [--read-authority=true|false] \
  [--tls-ca-certificate /abs/ca.pem --tls-ca-key /abs/ca.key] \
  [--shard-binary path] [--diagnostics-on-exit]
```

The supervisor waits up to 30 seconds for readiness; if any node exits, it
terminates the remaining child processes with a 10-second grace period. Pass
`--diagnostics-on-exit` to dump the trailing 64 KiB of each child log on
exit, and `--node-log` to enable shared node logs when initializing a fresh
RF3 cluster.

Specify `--node-max-memory-bytes` on every launch because it is not
persisted. Under `cluster dev`, omitting it or passing `0` lets each node
derive its bound from the cgroup limit, whereas passing `0` directly to
`serve-node -max-memory-bytes` disables the watermark entirely.

Similarly, `--node-disk-soft-pressure-pct`, `--node-disk-hard-reserve-pct`,
and `--node-disk-min-free-bytes` forward the [disk guard](limits.md)
thresholds to every node (and to the supervisor's `CREATE TABLE` check) for
that launch only; omit any flag to retain the node default.

`--metrics-http-listens` assigns each physical node, in order, its loopback
`/healthz`, `/readyz`, and Prometheus `/metrics` listener (`serve-node
-metrics-http-listen`). It requires exactly one distinct literal loopback
address per physical node and is not retained across restarts.

`--table-schema` reads a startup file containing a single `CREATE TABLE`
statement and optional named indexes. Unique indexes declared there become
global automatically, while `--global-index` promotes a named non-unique
index to global placement; the supervisor persists these declarations in
`tables.vibejson`. Because the startup loader and
[online DDL](../api/pgwire.md) follow different validation paths, verify
online index builds on populated tables over SQL (see the
[gateway tests](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/cluster_multicolumn_unique_and_fk_test.go) for
composite keys, duplicate rejection, and rollback).

### `import` (`pg_dump` streaming loader)

Imports a PostgreSQL 16 plain SQL dump using either `COPY ... FROM stdin` or
`--inserts` into a fresh destination, reading from stdin when no filename is
supplied:

```sh
vibedb import --db new.vdb --progress --json dump.sql
```

Replace `--db new.vdb` with `--dsn "$DESTINATION_URL"` to load into a running
PostgreSQL endpoint, in which case the server governs durability. The
`--bulk` and `--continue-on-error` flags apply only to local embedded
catalogs.

| Option | Default | Effect |
| --- | --- | --- |
| `--db` | none | Path of an embedded catalog. Provide either `--db` or `--dsn`. |
| `--dsn` | none | PostgreSQL connection URI of a running endpoint |
| `--file` or positional filename | stdin | Input file path, or `-` for stdin |
| `--batch-size` | 2,000 | Maximum rows per COPY transaction |
| `--batch-bytes` | 4,194,304 | Maximum COPY payload bytes per transaction |
| `--insert-batch` | 64 | Rows per INSERT generated from COPY |
| `--bulk` | off | Embedded only. [Defer syncs](#choose-a-durability-boundary) until the end of the load. |
| `--skip-unsupported` | off | Skip unsupported statements instead of failing |
| `--continue-on-error` | off | Embedded only. Skip a failing statement or COPY block and [report it](#read-the-report-before-switching-over). |
| `--progress` | off | Log progress to stderr |
| `--progress-interval` | 5s | Interval between stderr updates when `--progress` is enabled |
| `--json` | off | Write final statistics as JSON |

#### Choose a durability boundary

In ordinary mode, the importer syncs the recovery journal after each COPY
commit (at most 64 rows in the embedded store), using `F_FULLFSYNC` on macOS,
so completed batches can survive an interrupted load.

**Use `--bulk` only for a new catalog you can recreate.** It requires an
empty database, and an interrupted bulk load leaves a marker that blocks
subsequent opens. If opening fails with
`database was left by an interrupted bulk load`, re-import from the original
dump into a fresh path. To delete a failed load, confirm the destination path
first and remove the catalog file, its `<db>.tables` directory, and its
`<db>.bulkload` marker together—never remove the marker alone.

1. Before deferring syncs, the importer creates and syncs `<db>.bulkload`.
2. Table writes, primary-key rebuilds, and index splits may skip syncs;
   tables reuse freed storage, skip hole punching, and omit crash-recovery
   journal records. Dirty pages trigger a checkpoint at one quarter of the
   table page-cache budget (default cache size 64 MiB).
3. On completion, the importer checkpoints and syncs every table, syncs the
   catalog and table directories, and removes `<db>.bulkload`. Once finished,
   the catalog carries the same durability guarantees as an ordinary import
   and subsequent writes resume journaling.

#### Schema first, then data (`--bulk`)

A standard `pg_dump` file adds primary keys after loading table data, which
can force a rewrite of every populated table. To load rows directly under
their final primary keys, export schema and data from the same unchanging
source and confirm both dumps succeeded before importing:

```sh
pg_dump --schema-only --no-owner --no-privileges "$SOURCE_URL" > schema.sql &&
pg_dump --data-only --no-owner --no-privileges "$SOURCE_URL" > rows.sql &&
cat schema.sql rows.sql | vibedb import --bulk --db fresh.vdb --progress -
```

Statement deferral applies only in `--bulk` mode. Inside an explicit
transaction, statements execute strictly in order; outside one, the importer
applies the following rules:

| Statement | When it runs |
| --- | --- |
| `ADD PRIMARY KEY` with or without a constraint name | Immediately. An empty table requires only a catalog update, whereas a populated table requires a rewrite. |
| COPY, literal INSERT VALUES, SET, RESET, dump calls to `pg_catalog.setval` and `set_config`, grants, revokes, and default privileges | Immediately |
| Secondary indexes and other post-data definitions | Replayed in arrival order after the final statement, before the final sync |
| Anything else, including UPDATE, DELETE, INSERT SELECT, ON CONFLICT, SELECT, CALL, DO, and other DDL | Flushes pending definitions first; subsequent definitions may queue again. |

Post-data definitions encompass unique, foreign-key, exclusion, and check
constraints, clustering, replica identity, indexes, triggers, rules, row
security, policies, statistics, event triggers, publications, subscriptions,
materialized view refreshes, and associated comments and security labels.
Queueing a definition does not imply that the destination supports it. On
tables with both foreign keys and triggers, install foreign keys before
triggers to avoid `2BP01`.

The deferral queue holds up to 64 MiB of SQL text; if it overflows, retry in
standard dump order. With `--progress`, replay logs
`phase=post-data stmt=i/n` (including long index builds), and the final
report flags early replays and counts primary-key rewrites. In both modes, a
private replacement table syncs once before publication, and its row count
detects duplicate keys without holding every key in memory.

#### Read the report before switching over

By default, the first error aborts the import. Duplicate primary keys can
fail during `COPY` in schema-first order, while deferred unique or
foreign-key violations surface after `COPY` as
`deferred post-data statement i of n`.

- `--skip-unsupported` counts skipped directives, including those skipped
  during replay. Inspect every skip before switching traffic, since a
  missing [trigger](triggers.md#row-validation-triggers) leaves its rule
  unenforced; unsupported trigger definitions and
  `ALTER TABLE ... ENABLE/DISABLE TRIGGER` normally abort the load.
- `--continue-on-error` logs failures to stderr, exits with status `1` on a
  partial load, and records the first 256 errors in JSON under
  `failure_list`. For `COPY`, previously committed batches remain in place,
  their count is reported, and the remainder of that block is dropped, while
  individual `INSERT` statements commit separately. Even when post-data
  statements fail, a completed bulk load under this flag can leave an
  openable but incomplete database.
- Cancellation, malformed input (such as a missing `COPY` terminator), and a
  failed explicit transaction still terminate the load.

See [import measurements](import-measurements.md) for cases where bulk mode
reduced total time and cases where it added overhead.

### `cluster doctor`

Inspects `/healthz`, `/readyz`, `/metrics`, and TLS certificates across
gateways and shards, checking quorum, leader balance, and version skew
before evaluating certificate expiry, query error rates, disk headroom,
memory or page-cache pressure, and WAL, archive, or backup lag.

```text
vibedb cluster doctor [--gateways <url,...>] [--shards <url,...>] \
  [--endpoints <url,...>] [--cluster-root <dir>] \
  [--ca-cert <pem>] [--cert <pem> --key <pem>] [--server-name <name>] \
  [--insecure-skip-verify] [--timeout 5s] [--json]
```

Passing `--cluster-root` loads TLS defaults from `cluster.vibejson` and
endpoints from `doctor-endpoints.json` in that directory. Because
`vibedb cluster dev` writes `doctor-endpoints.json` whenever
`--metrics-http-listens` is configured,
`vibedb cluster doctor --cluster-root <root>` alone suffices to check a local
cluster. `--roots` is an alias for `--ca-cert`, and `--insecure-skip-verify`
skips chain validation while still reporting certificate expiry. Findings are
classified as warning or critical against these thresholds:

| Check | Warning | Critical |
| --- | --- | --- |
| Certificate expiry | `--tls-warn-days 30` | `--tls-crit-days 7` |
| Statement error ratio | `--error-rate-warn 0.05` | `--error-rate-crit 0.2` |
| Memory or page-cache use, percent | `--mem-warn-pct 80` | `--mem-crit-pct 92` |
| Transaction or query age | `--slow-tx-warn 5s` | `--slow-tx-crit 30s` |
| WAL or archive lag | `--wal-lag-warn 1m` | `--wal-lag-crit 5m` |
| Leader count over the cluster average | `--leader-skew-warn 1.5` | none |
| Age of the last successful backup | `--backup-max-age 24h` | none |

When a certificate's `NotBefore` start time is known, expiry thresholds
narrow to the final third (warning) and final tenth (critical) of its
lifetime so that a newly issued 30-day certificate does not trigger an
immediate alert.

### PKI, policy, and version

```text
# Mint operator cert & operator-profile.vibejson from cluster CA
vibedb cluster init-operator --ca-cert ca.pem --ca-key ca.key \
  --trust-domain-from existing-leaf.pem --address 127.0.0.1:17400 \
  --server-node <32-hex> --out-dir /abs/op [--policy policy.vibejson --update-policy] \
  [--node-id <32-hex>] [--roots roots.pem] [--valid-days 30]

# Mint empty storage node credentials, prepare-node.vibejson & node-descriptor.vibejson
vibedb cluster init-node --ca-cert ca.pem --ca-key ca.key \
  --trust-domain-from existing-leaf.pem --root /abs/node-data --out-dir /abs/node-out \
  --policy /abs/authorization-policy.vibejson [--update-policy] --failure-domain rack-4 \
  --peer host:p1 --native host:p2 --snapshot host:p3 --control host:p4 \
  --grant-node <32-hex>[,<32-hex>...] [--gateway host:p5] \
  [--node-id <32-hex>] [--incarnation 1] [--max-groups 64] [--max-receives 4] \
  [--migration-capacity 67108864] [--roots roots.pem] [--valid-days 30] \
  [--gateway-seed <node-id>@<host:port>@<spki-sha256-hex>]... \
  [--canonical-source-seed <node-id>@<host:port>@<spki-sha256-hex>]...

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

# Print this binary's version window. --check-peers tests supplied windows.
# --endpoints checks the active version and compares live wire and disk
# grammar IDs against this build. --json includes the IDs.
vibedb cluster version [--check-peers 1.0..1.1,1.0..1.1] [--active 1.0] [--json] \
  [--endpoints <url,...> [--ca-cert <pem>] [--client-cert <pem> --client-key <pem>] [--timeout 10s]]
```

Both `init-operator` and `init-node` accept `--cluster-id <32-hex>` paired
with `--cluster-incarnation <32-hex>` in place of `--trust-domain-from`.
With `--update-policy`, the new principal is added to `--policy` with
`membership` and `topology` for an operator, or `data_read` and `data_write`
for a storage node. All three certificate commands accept `--identity-oid`
(default `1.3.6.1.4.1.32473.1.1`).

`policy grant` and `policy revoke --capabilities` serialize capability names
in the canonical order required by the
[policy format](../design/security.md#read-a-policy) and reject unknown
names without modifying the file.

### Rolling upgrades

`cluster version` validates version strings offline, while
`cluster upgrade` inspects and advances a running cluster (pass its admin
endpoints with the coordinator listed first). Review the
[upgrade procedure](../operations/upgrades.md) before mutating cluster
state:

```sh
vibedb cluster upgrade status --endpoints "$ENDPOINTS" --json
vibedb cluster upgrade plan --endpoints "$ENDPOINTS" --target "$VERSION"
```

Pass a `major.minor` target to `plan` and `prepare --target` (optionally
with `--started-by` to record the plan). Progress with `advance` (optionally
`--phase rolling` or `--phase verifying`), complete with `finalize`, or stop
with `abort --reason`. Every subcommand accepts `--endpoints`, `--json`,
`--timeout` (`15s`), `--ca-cert`, `--client-cert`, and `--client-key`.

### Session snapshots and promotion

Each invocation performs one snapshot action; always restore into a new
directory. Because promotion permanently transfers write ownership, review
the [cutover guide](../design/local-promotion.md) before initiating a live
transfer:

```text
vibedb snapshot --root <repo> --db <offline-catalog> [--every <duration>]
vibedb snapshot --root <repo> --listen <address> --cert <pem> --key <pem>
vibedb snapshot --root <repo> --from <https-url> [--every <duration>]
vibedb snapshot --root <repo> --restore <new-directory> [--version <sha256>]
vibedb cluster promote --root <dir> --db <offline-catalog> --table-schema <sql> --pg-listen <address>
vibedb cluster promote --root <dir> --from <https-url> --handoff <name> --ledger <tls-address> --table-schema <sql> [--serve] [--standby]
vibedb cluster promote --root <dir> [--status | --cancel | --standby]
```

Use `--shard-binary <path>` with `cluster promote` to select the supervised
`vibedb-shard` executable. With `--serve`, configure
`VIBEDB_PROMOTION_VOTERS` and `VIBEDB_PROMOTION_LAUNCHER` for
[three-host placement](../design/promotion-voters.md); the launcher runs
`cluster promote --receive-voter <2|3> --root <dir> --shard-binary <path> [--serve]`
on each target host over a private authenticated stream. On the receiver,
`--serve` keeps an activated voter running after the stream closes until
stopped with `SIGTERM`. Adding both `--ledger <tls-address>` and
`--handoff <name>` lets the receiver
[recover a missing activation decision](../design/promotion-voters.md#recover-a-missing-activation-decision),
and adding `--standby` enables conditional claim after source release
(requiring ledger `UPDATE` as well as `SELECT` privileges). To restart a
stopped standby from its original disk without a launcher, replace
`--receive-voter` with `--resume-voter` while retaining `--serve --standby`,
the root, binary, ledger, and handoff flags; see
[standby restart](../design/promotion-voters.md#restart-both-standbys-without-the-supervisor).

Set `VIBEDB_SNAPSHOT_TOKEN` on both HTTPS endpoints. Refer to
[live snapshots and promotion](../design/local-promotion.md) for capturing
an open session, provisioning standbys, and planning ownership transfers.

### Backup and archive replay

See [backup and restore](../operations/backup-restore.md) to decide between a
cluster backup and single-group archive replay. By default, `create` captures
one consistent cluster timestamp; pass `--snapshot-timestamp` (Unix
nanoseconds) and optionally `--snapshot-logical` (logical tick) to select a
specific cut. Passing `--allow-partial-transactions` exports each group
independently instead, meaning a transaction spanning groups may appear in
only a subset of them. Record the returned 64-lowercase-hex-digit backup ID.

```text
vibedb cluster backup create --profile <file> [--backup-id <hex>] [--snapshot-timestamp <ns> [--snapshot-logical <n>] | --allow-partial-transactions] [--json] [--timeout 1m]
vibedb cluster backup status --profile <file> --backup-id <hex> [--json] [--timeout 1m]
vibedb cluster backup list --profile <file> [--json] [--timeout 1m]
```

Running `vibedb cluster backup --profile <file>` with no subcommand invokes
`create`.

For WAL archives, `pitr status` verifies the archive chain, per-group index
ranges, and gaps; `pitr export` copies entries to a directory; and
`pitr restore` replays a group (requiring `--group-id` when the archive
contains more than one group). All `pitr` subcommands accept `--json` and,
for S3-backed archives, `--s3-endpoint`, `--s3-region`, and
`--s3-path-style`. In `restore`, `--archive` and `--target-dir` are aliases
for `--archive-dir` and `--output-dir`.

```text
vibedb cluster pitr status --archive <path|s3://...> [--json]
vibedb cluster pitr export --archive <path|s3://...> (--to-timestamp <RFC3339> | --to-lsn <n> | --latest) --out <dir>
vibedb cluster pitr restore --archive-dir <path|s3://...> --output-dir <dir> [--group-id <group>] [--until-index <n>] [--until-time <RFC3339>] [--json]
```

**Before deleting history**, confirm your retention requirements and verify
the backups you plan to keep. You can release a single backup by ID or prune
archived entries prior to a timestamp or log position:

```text
vibedb cluster backup release --profile <file> --backup-id <hex> [--json]
vibedb cluster pitr prune --archive <path|s3://...> --before <RFC3339|LSN>
```

### Online cluster scaling

Reading cluster state requires the `topology` capability in the operator
profile, while mutating topology also requires `membership`. Save the
64-hex-digit request ID and reuse it whenever retrying a mutation. Pass
`--wait` to wait up to 24 hours, or poll `status` with the returned operation
ID; add `--json` for the complete response. If `--request-id` is omitted,
the command generates one automatically.

```text
vibedb cluster nodes        --profile <f> [--json] [--wait d]
vibedb cluster join         --profile <f> --node-file <desc> [--request-id hex] [--json] [--wait d]
vibedb cluster rebalance    --profile <f> [--desired-node-count n] [--max-moves n] [--max-migration-bytes n] [--hysteresis-ppm n] [--request-id hex] [--json] [--wait d]
vibedb cluster decommission --profile <f> --node <32-hex> --incarnation n [--request-id hex] [--json] [--wait d]
vibedb cluster status       --profile <f> --operation <64-hex> [--json] [--wait d]
```

## `vibedb-shard`

| Subcommand | Purpose |
| --- | --- |
| `prepare-node-rf3` / `prepare-node-group-rf3` | Prepare a physical node (shared node log + 0..4,096 groups) or add one group. The group form accepts `-image` for a verified offline promotion image. |
| `serve-node` | Serve a prepared physical node with embedded frontend |
| `prepare-rf3` / `serve-rf3` / `bootstrap-rf3` / `adopt-restored-rf3` | Prepare, serve, cold-bootstrap, or adopt standalone RF3 member(s) |
| `init` / `serve` | Static development shard (non-RF3) |

Every subcommand except `init` and `serve` requires `-manifest <path>`.
`init` takes `-store`, `-distribution`, `-shard`, and
`-allocation-generation`. `serve` adds `-listen`, `-epoch`,
`-routing-version`, TLS flags (`-tls-certificate`, `-tls-key`, `-tls-roots`,
`-tls-identity-oid`, `-tls-handshake-timeout`), `-authorization-policy`,
`-max-connections`, `-max-handshakes`, the `-pitr-*` flags below, and
`-dev-plaintext-loopback`.

### `serve-node` flags

Runtime flags remain in effect across `SIGHUP` manifest reloads.

| Flag | Default | Meaning |
| --- | ---: | --- |
| `-manifest` | required | Canonical prepared physical-node manifest |
| `-reload-prepared-groups` | `false` | Allow `SIGHUP` to append durably prepared groups |
| `-execution-lanes` | `8` | Power-of-two Raft execution lanes (1–64) |
| `-metrics-http-listen` | `""` | Loopback HTTP observability listener (`/healthz`, `/readyz`, `/metrics`) |
| `-frontend-drain-grace-period` | `0` | Force-close lingering sessions after grace window (`0` waits indefinitely) |
| `-max-memory-bytes` | unset | Defaults to 90% of a finite cgroup limit. Zero disables the watermark and [node memory plan](limits.md#process-memory-and-file-descriptors). |
| `-disk-min-free-bytes` / `-disk-watermark-path` | `268435456` / manifest data and WAL roots | Refuse new work below this many free bytes on the sampled filesystem. Soft pressure starts at twice the floor. Zero disables the byte floor. `-min-free-disk-bytes` is an alias. |
| `-disk-soft-pressure-pct` / `-disk-hard-reserve-pct` | `85` / `92` | Filesystem use, in percent, that starts soft pressure and the hard reserve. Zero disables that check. |
| `-distributed-txn-idle-timeout` | `5m` | Abort an interactive distributed transaction that has no statement, call or commit in flight for this long. Each one restarts the window when it ends; there is no total-lifetime limit. No background task enforces it: the first operation that meets the expired transaction aborts it. Zero disables. |
| `-pg-statement-timeout` / `-pg-idle-in-transaction-timeout` | `0` / `0` | Defaults for new PostgreSQL sessions. Zero disables. |
| `-stat-statements-max` | `5000` | Distinct SQL fingerprints kept in `/debug/v1/stat_statements` |
| `-peer-observability-endpoint` | none | Peer base URL for `?cluster=true` fan-out. Repeat or separate with commas. |
| `-await-promotion` | `false` | Preflight the manifest, then wait for supervisor activation on standard input |
| `-slow-query-threshold` | `0` | Log slow reads/writes exceeding duration (`0` disables) |
| `-controller-lease-dir` | `""` | Shared directory for the durable controller lease used during failover |
| `-controller-lease-key` / `-controller-lease-ttl` | `vibedb/controller/primary` / `10s` | Lease key and TTL when `-controller-lease-dir` is set |
| `-pitr-archive-dir` / `-pitr-s3-bucket` | `""` / `""` | Choose one archive destination per node. Leave both unset to disable archiving. |
| `-pitr-s3-endpoint`, `-pitr-s3-region`, `-pitr-s3-prefix`, `-pitr-s3-path-style` | provider-specific | Configure [S3 archive storage](../operations/backup-restore.md#raft-log-archiving-and-wal-export) |
| `-pitr-interval` / `-pitr-max-segment-records` | `5s` / `4096` | Archive flush interval and records per `VPIT` segment |
| `-pitr-retention-ceiling-bytes` | `1073741824` | Above this many retained node-log bytes, checkpoints proceed despite archive failure and record a gap. |
| `-otel-endpoint` / `-otel-service-name` / `-otel-sample-ratio` | `""` / service default / `1.0` | Configure OTLP/HTTP tracing via flags or `OTEL_EXPORTER_OTLP_*` and `OTEL_SERVICE_NAME`. With no endpoint the tracer allocates nothing. |

`serve-rf3` accepts the manifest, lane, memory, disk, metrics, archive, and
tracing flags above. The controller lease, transaction timeout, PostgreSQL,
drain, slow-query, statement-statistics, and promotion flags apply only to
`serve-node`.

#### Signals and credential rotation

Send `SIGUSR1` to write `rf3-diagnostics.json`, and `SIGINT` or `SIGTERM`
for a graceful shutdown. When `-reload-prepared-groups` is enabled, `SIGHUP`
can append prepared groups; verify its outcome separately from TLS reload.

On `SIGHUP`, both shard modes reload the certificate, key, and roots bundle
from their manifest, while the standalone gateway reloads
`--tls-certificate`, `--tls-key`, and `--tls-roots`. A missing or corrupt
file, untrusted chain, or changed key leaves the active credentials in place
and logs a refusal to stderr; a successful reload applies only to subsequent
handshakes.

Rotate a CA in three stages, sending `SIGHUP` and verifying new connections
after each step:

1. Add the new CA certificate to every roots bundle alongside the old one.
2. Reissue leaf certificates under the new CA with `--reuse-key`.
3. Remove the old CA certificate from the bundles.

## `vibedb-gateway`

Begin by inspecting and validating the catalog file. In replicated mode, keep
the initial catalog immutable, assign each gateway its own private route
seed, and configure the deployment's TLS and authorization policy settings
(see the [distributed setup guide](../operations/distributed.md)).

| Subcommand | Purpose |
| --- | --- |
| `inspect` / `validate` | Inspect or validate a catalog file (`-catalog`) |
| `serve` | Replicated mode requires both `-catalog` and `-catalog-route-seed`. Configure replica control with `-replica-control-manifest` and backups with `-backup-repository`. |
| `schema-rollout` | Run one `N → N+1` schema rollout (`-schema-rollout-plan`) |
| `restore-activate` | Activate restored RF3 groups (`-manifest`) |
| `backup-repository list\|release` | List or release published backups in a stopped gateway's repository (`-repository`, `-backup-id`, `-max-*` limits); see [backup and restore](../operations/backup-restore.md#list-and-release-backups) |

`schema-rollout` accepts all `serve` flags. Flags for `serve` are organized
into the groups below; run `vibedb-gateway serve -h` for full descriptions.

| Group | Flags and defaults |
| --- | --- |
| Listener and TLS | `-listen` (`127.0.0.1:0`), `-tls-certificate`, `-tls-key`, `-tls-roots`, `-tls-identity-oid`, `-tls-handshake-timeout` (`5s`), `-authorization-policy`, `-durable-ack-key` |
| Catalog authority | `-catalog`, `-catalog-route-seed`, `-catalog-relation`, `-catalog-client-id`, `-catalog-retry-home`, `-catalog-session-journal`, `-catalog-session-lease` (`24h`), `-catalog-attempts` (`8`), `-catalog-attempt-timeout` (`5s`), `-catalog-bootstrap-if-missing`, `-initial-node-directory`, `-register-table-catalog` (repeatable) |
| Shards and control | `-shard-peer` (repeatable), `-replica-control-manifest`, `-controller-interval` (`1s`), `-controller-lease-dir`, `-controller-lease-key` (`vibedb/controller/primary`), `-controller-lease-ttl` (`10s`), `-hot-shard-capacity`, `-hot-shard-interval` (`1s`) |
| Connection and read bounds | `-max-client-connections` (`1024`), `-max-client-handshakes` (`64`), `-max-shard-connections-per-pool` (`4096`), `-max-shard-handshakes-per-pool` (`64`), `-max-native-read-concurrency` (`256`), `-max-native-read-bytes` (`268435456`), `-max-native-scatter-concurrency` (`16`) |
| Transactions and sessions | `-distributed-txn-idle-timeout` (`5m`), `-pg-statement-timeout` (`0`), `-pg-idle-in-transaction-timeout` (`0`), `-frontend-drain-grace-period` (`0`) |
| Resources | `-max-memory-bytes`, `-min-free-disk-bytes` (`0`, disabled), `-disk-watermark-path` (catalog directory) |
| Backups | `-backup-repository`, `-backup-max-backups` (`16`), `-backup-max-artifacts` (`4096`), `-backup-max-artifact-bytes` (`68719476736`), `-backup-max-disk-bytes` (`274877906944`) |
| Schema rollout | `-schema-rollout-plan`, `-schema-rollout-once` |
| Observability | `-metrics-http-listen`, `-slow-query-threshold` (`0`), `-stat-statements-max` (`5000`), `-peer-observability-endpoint`, `-otel-endpoint`, `-otel-service-name`, `-otel-sample-ratio` (`1`) |
| Development only | `-dev-plaintext-loopback`, `-dev-static-catalog`, `-pg-dev-listen`, `-pg-dev-ddl-socket` |

## `vibedb-verify` and Kubernetes helpers

Stop all writers and preserve the original files before running offline
tools. Both `verify` and `salvage` open their inputs read-only, whereas
**`repack` opens its source for writing and should only be run on a copy.**
See the [verification guide](../operations/verification.md) for output
interpretation.

```text
vibedb-verify verify  <store-file|database-dir|sql-catalog>   # read-only structural, row-count, exact-index and journal-pairing check; for a dir or SQL catalog (or its .tables dir), per table
vibedb-verify salvage <store-file> <output-file>  # read-only partial inline salvage
vibedb-verify repack  <store-file> <output-file>  # opens source read/write; use a copy!
vibedb-verify backup  [--json] [--strict-single-keyspace] [--allow-foreign-build] [--fail-on-orphans] [--rate-limit-bytes <n>] <backup-repository-dir>
vibedb-verify pitr    [--json] [--max-hlc-gap <duration>] [--monotonic-timestamps] [--fail-on-orphans] [--rate-limit-bytes <n>] [--s3-endpoint <url>] [--s3-region <region>] [--s3-path-style] <pitr-archive-dir|uri>
```

The `backup` and `pitr` subcommands scrub a backup repository or log archive
offline; see [backup and restore](../operations/backup-restore.md).

- `vibedb-operator`: `reconcile`, `bootstrap`, `render`, `validate`, `prepare`,
  `prepare-gateway`, `restore-group`, `adopt-restore` ([Kubernetes](../operations/kubernetes.md),
  [backup/restore](../operations/backup-restore.md)).
- `vibedb-kube-qualify`: `write`, `verify`, `measure`, `dns`, `reconcile-qualify` (Kind lane probes).

## Source map

- [cmd/vibedb/](../../cmd/vibedb/) · [cmd/vibedb-shard/serve_node.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/serve_node.go) · [cmd/vibedb-gateway/](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-gateway)
- [cmd/vibedb-verify/main.go](../../cmd/vibedb-verify/main.go) · [cmd/vibedb-operator/](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-operator) · [cmd/vibedb-kube-qualify/](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-kube-qualify)
