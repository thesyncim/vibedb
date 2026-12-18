# Command-line reference

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Use tools built from the same revision. Most commands return `2` for bad
arguments and `1` for a runtime failure. The Kubernetes operator returns
`2` on any error. The verifier treats `-h` as a filename.

| Task | Binary |
| --- | --- |
| Start a local cluster, import data or manage a deployment | [vibedb](#vibedb) |
| Prepare and serve storage nodes | [vibedb-shard](#vibedb-shard) |
| Serve a separate gateway, roll out a schema or activate a restore | [vibedb-gateway](#vibedb-gateway) |
| Check a file offline or recover readable rows | [vibedb-verify](#vibedb-verify-and-kubernetes-helpers) |
| Manage Kubernetes or test a Kind deployment | [vibedb-operator and vibedb-kube-qualify](#vibedb-verify-and-kubernetes-helpers) |

Command summaries show syntax. Replace each `<placeholder>` with your own
value. Square brackets mark optional arguments. A vertical bar separates
alternatives. Omit these symbols when running the command.

## `vibedb`

### `cluster dev`

Start a [local cluster](../operations/local-cluster.md) with three
replicas. Use `--replicas 1` only for development without failover.
PostgreSQL and per-node metrics listeners require three replicas.

```sh
vibedb cluster dev --root "$PWD/dev-cluster" --pg-listen 127.0.0.1:7432
```

For custom placement and startup schema, use these options.

```text
vibedb cluster dev --root <abs-path> [--replicas 1|3] [--node-log] [--physical-nodes 3|6] \
  [--pg-listen 127.0.0.1:7432 | --pg-listens addr1,addr2,...] \
  [--metrics-http-listens addr1,addr2,...] [--node-max-memory-bytes N] \
  [--table-schema file.sql]... [--global-index name]... \
  [--read-authority=true|false] \
  [--tls-ca-certificate /abs/ca.pem --tls-ca-key /abs/ca.key] \
  [--shard-binary path] [--diagnostics-on-exit]
```

The supervisor waits 30 seconds for readiness. If a node stops, it shuts
down the other children with a 10-second grace period. Use
`--diagnostics-on-exit` to see the last 64 KiB of each child log.
`--node-log` selects shared node logs for a fresh RF3 cluster.

Set `--node-max-memory-bytes` on each launch. Here zero or omission lets
each node derive its bound from the cgroup. Passing zero directly to
`serve-node -max-memory-bytes` disables the watermark.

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

Use a PostgreSQL 16 plain SQL dump with either `COPY ... FROM stdin` or
`--inserts`. Start with a fresh destination. The importer reads standard
input if you omit the filename.

```sh
vibedb import --db new.vdb --progress --json dump.sql
```

To target a running PostgreSQL endpoint, replace `--db new.vdb` with
`--dsn "$DESTINATION_URL"`. The server controls durability. Only a
local catalog accepts `--bulk` and `--continue-on-error`.

| Option | Default | Effect |
| --- | --- | --- |
| `--file` or positional filename | stdin | Use a file or `-` for stdin |
| `--batch-size` | 2,000 | Maximum rows per COPY transaction |
| `--batch-bytes` | 4,194,304 | Maximum COPY payload bytes per transaction |
| `--insert-batch` | 64 | Rows per INSERT generated from COPY |
| `--progress-interval` | 5s | Frequency of stderr updates with `--progress` |
| `--json` | off | Write final statistics as JSON |

#### Choose a durability boundary

Ordinary import syncs the journal at each COPY commit (at most 64 rows
in the embedded store). On macOS this uses `F_FULLFSYNC`. Completed
batches can survive an interrupted load.

**Use `--bulk` only for a new catalog you can recreate.** It requires an
empty database. An interrupted bulk import leaves a marker that blocks
future opens. If you see `database was left by an interrupted bulk load`,
restart from the original dump at a fresh path. To reclaim the failed
load, first confirm the destination, then remove its catalog, its
`<db>.tables` directory and its `<db>.bulkload` marker together. Never
remove the marker alone.

1. Before deferring syncs, the importer writes and syncs `<db>.bulkload`.
2. Table writes, primary-key rebuilds and index splits can skip syncs.
   Tables reuse freed storage, skip hole punching and omit crash-recovery
   journal records. Dirty pages trigger a checkpoint at one quarter of
   the table page-cache budget (default cache size 64 MiB).
3. At completion the importer checkpoints and syncs each table, syncs
   the catalog and table directories, then removes the marker. Successful
   loads have the same durability as ordinary imports. Subsequent writes
   use the journal again.

#### Schema first, then data (`--bulk`)

A normal dump adds primary keys after loading rows. That can rewrite
each populated table. To load directly under the final key, take schema
and data dumps from the same unchanging source. Check both exports
succeeded before starting the import.

```sh
pg_dump --schema-only --no-owner --no-privileges "$SOURCE_URL" > schema.sql &&
pg_dump --data-only --no-owner --no-privileges "$SOURCE_URL" > rows.sql &&
cat schema.sql rows.sql | vibedb import --bulk --db fresh.vdb --progress -
```

Only bulk mode defers statements. Within an explicit transaction the
importer executes statements in order. Outside a transaction these
rules apply.

| Statement | When it runs |
| --- | --- |
| `ADD PRIMARY KEY` with or without a constraint name | Immediately. An empty table needs only a catalog change. A populated table needs a rewrite. |
| COPY, literal INSERT VALUES, SET, RESET, dump calls to `pg_catalog.setval` and `set_config`, grants, revokes and default privileges | Immediately |
| Secondary indexes and other post-data definitions | In arrival order after the last statement, before the final sync |
| Anything else, including UPDATE, DELETE, INSERT SELECT, ON CONFLICT, SELECT, CALL, DO and other DDL | Replay pending definitions first. Later definitions can queue again. |

Post-data includes unique, foreign-key, exclusion and check constraints,
clustering, replica identity, indexes, triggers, rules, row security,
policies, statistics, event triggers, publications, subscriptions,
materialized view refreshes and associated comments and security labels.
Queueing a definition does not imply the destination supports it. Install
foreign keys before triggers on the same table to avoid `2BP01`.

The queue holds up to 64 MiB of SQL text. If it overflows, retry in
standard dump order. Progress shows `phase=post-data stmt=i/n` during
replay, including long index builds. The report flags early replay and
counts primary-key rewrites. A private replacement table syncs once
before publication in both modes. Its row count reveals duplicate keys
without keeping every key in memory.

#### Read the report before switching over

By default, the first failure stops the import. Duplicate primary keys
can fail COPY in schema-first order. Deferred unique or foreign-key
violations appear as `deferred post-data statement i of n` after COPY.

- `--skip-unsupported` counts skipped directives, including during replay.
  Check every skip. A missing [trigger](triggers.md#row-validation-triggers)
  leaves its rule unenforced. Unsupported trigger definitions and
  `ALTER TABLE ... ENABLE/DISABLE TRIGGER` normally stop the load.
- `--continue-on-error` logs failures to stderr, returns status `1`
  for a partial load and lists the first 256 failures in JSON under
  `failure_list`. COPY retains earlier committed batches, reports the
  count and drops the rest of that block. Individual INSERT statements
  commit separately. Even with failed post-data statements, a completed
  bulk load in this mode can leave an openable, incomplete database.
- Cancellation, broken input such as a missing COPY terminator and a
  failed explicit transaction still stop the load.

See [import measurements](import-measurements.md) for examples where
bulk mode helped and where it cost more.

### `cluster doctor`

Check `/healthz`, `/readyz`, `/metrics` and TLS certificates on gateways
and shards. Start with quorum, leader balance and version skew. Then
look for certificate expiry, query failures, low disk space, memory or
page-cache pressure, and lag in the WAL, archive or backups.

```text
vibedb cluster doctor [--gateways <url,...>] [--shards <url,...>] \
  [--endpoints <url,...>] [--cluster-root <dir>] \
  [--ca-cert <pem>] [--cert <pem> --key <pem>] [--timeout 5s] [--json]
```

### PKI, policy, and version

```text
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

# Print this binary's version window; --check-peers validates version
# strings you supply against it and does not query running nodes
vibedb cluster version [--check-peers 1.0,1.1] [--active 1.0] [--json]
```

### Rolling upgrades

Use `cluster version` to check version strings offline. To inspect the
running cluster, pass its admin endpoints with the coordinator first.
Review the [upgrade procedure](../operations/upgrades.md) before changing
state.

```sh
vibedb cluster upgrade status --endpoints "$ENDPOINTS" --json
vibedb cluster upgrade plan --endpoints "$ENDPOINTS" --target "$VERSION"
```

Supply a `major.minor` target. Use `prepare --target` to record the
plan, optionally with `--started-by`. Use `advance` with optional
`--phase rolling` or `--phase verifying`, then `finalize`. Use `abort`
with `--reason` to record an aborted upgrade. Each command accepts
`--endpoints`, `--json`, `--timeout` (15s), `--ca-cert`, `--client-cert`
and `--client-key`.

### Session snapshots and promotion

Choose one snapshot action per invocation. Restore to a new directory.
Promotion transfers write ownership. Read the [cutover guide](../design/local-promotion.md)
before starting a live transfer.

```text
vibedb snapshot --root <repo> --db <offline-catalog> [--every <duration>]
vibedb snapshot --root <repo> --listen <address> --cert <pem> --key <pem>
vibedb snapshot --root <repo> --from <https-url> [--every <duration>]
vibedb snapshot --root <repo> --restore <new-directory> [--version <sha256>]
vibedb cluster promote --root <dir> --db <offline-catalog> --table-schema <sql> --pg-listen <address>
vibedb cluster promote --root <dir> --from <https-url> --handoff <name> --ledger <tls-address> --table-schema <sql> [--serve] [--standby]
vibedb cluster promote --root <dir> [--status | --cancel | --standby]
```

Set `VIBEDB_SNAPSHOT_TOKEN` on both HTTPS endpoints. See
[live snapshots and promotion](../design/local-promotion.md) to capture
an open session, provision standbys or plan a permanent ownership transfer.

### Backup and archive replay

Use [backup and restore](../operations/backup-restore.md) to choose between
a cluster backup and a single group replay. `create` takes one consistent
cluster timestamp by default. To select the timestamp, pass
`--snapshot-timestamp` in Unix nanoseconds and optionally
`--snapshot-logical` for its logical tick. `--allow-partial-transactions`
exports each group independently instead, and a transaction across groups
can then be restored in only some of them. Keep the backup ID.

```text
vibedb cluster backup create --profile <file> [--backup-id <hex>] [--snapshot-timestamp <ns> [--snapshot-logical <n>] | --allow-partial-transactions] [--json]
vibedb cluster backup status --profile <file> --backup-id <hex> [--json]
vibedb cluster backup list --profile <file> [--json]
```

Check the archive chain, per-group index ranges and gaps with `status`.
Use `export` to copy entries, or `restore` to replay a group. For S3
storage, configure `--s3-endpoint`, `--s3-region` and `--s3-path-style`
as needed.

```text
vibedb cluster pitr status --archive <path|s3://...> [--json]
vibedb cluster pitr export --archive <path|s3://...> (--to-timestamp <RFC3339> | --to-lsn <n> | --latest) --out <dir>
vibedb cluster pitr restore --archive-dir <path|s3://...> --output-dir <dir> [--group-id <group>] [--until-index <n>] [--until-time <RFC3339>] [--json]
```

**Before deleting history**, check retention requirements and verify
the backups you intend to keep. Release a specific backup by ID or
prune archived entries before a timestamp or log position.

```text
vibedb cluster backup release --profile <file> --backup-id <hex> [--json]
vibedb cluster pitr prune --archive <path|s3://...> --before <RFC3339|LSN>
```

### Online cluster scaling

The operator profile needs `topology` to read state. A change also needs
`membership`. Save the 64-hex-digit request ID and reuse it for retries
of that change. Pass `--wait` for up to 24 hours or poll `status` with
the operation ID. Use `--json` for the full response.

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
| `prepare-node-rf3` / `prepare-node-group-rf3` | Prepare a physical node (shared node log + 0..4,096 groups) or add one group |
| `serve-node` | Serve a prepared physical node with embedded frontend |
| `prepare-rf3` / `serve-rf3` / `bootstrap-rf3` / `adopt-restored-rf3` | Prepare, serve, cold-bootstrap, or adopt standalone RF3 member(s) |
| `init` / `serve` | Static development shard (non-RF3) |

### `serve-node` flags

Runtime options stay in effect when `SIGHUP` reloads the manifest.

| Flag | Default | Meaning |
| --- | ---: | --- |
| `-manifest` | required | Canonical prepared physical-node manifest |
| `-reload-prepared-groups` | `false` | Allow `SIGHUP` to append durably prepared groups |
| `-execution-lanes` | `8` | Power-of-two Raft execution lanes (1–64) |
| `-metrics-http-listen` | `""` | Loopback HTTP observability listener (`/healthz`, `/readyz`, `/metrics`) |
| `-frontend-drain-grace-period` | `0` | Force-close lingering sessions after grace window (`0` waits indefinitely) |
| `-max-memory-bytes` | unset | Defaults to 90% of a finite cgroup limit. Zero disables the watermark and [node memory plan](limits.md#process-memory-and-file-descriptors). |
| `-min-free-disk-bytes` / `-disk-watermark-path` | `0` / manifest dir | Refuse new work below this many free bytes on the selected filesystem |
| `-slow-query-threshold` | `0` | Log slow reads/writes exceeding duration (`0` disables) |
| `-controller-lease-dir` | `""` | Shared directory for the durable controller lease used during failover |
| `-controller-lease-key` / `-controller-lease-ttl` | `vibedb/controller/primary` / `10s` | Lease key and TTL when `-controller-lease-dir` is set |
| `-pitr-archive-dir` / `-pitr-s3-bucket` | `""` / `""` | Choose one archive destination per node. Leave both unset to disable archiving. |
| `-pitr-s3-endpoint`, `-pitr-s3-region`, `-pitr-s3-prefix`, `-pitr-s3-path-style` | provider-specific | Configure [S3 archive storage](../operations/backup-restore.md#raft-log-archiving-and-wal-export) |
| `-pitr-interval` / `-pitr-max-segment-records` | `5s` / `4096` | Archive flush interval and records per `VPIT` segment |
| `-pitr-retention-ceiling-bytes` | `1073741824` | Above this many retained node-log bytes, checkpoints proceed despite archive failure and record a gap. |
| `-otel-endpoint` / `-otel-service-name` / `-otel-sample-ratio` | `""` / service default / `1.0` | Configure OTLP/HTTP tracing via flags or `OTEL_EXPORTER_OTLP_*` and `OTEL_SERVICE_NAME`. With no endpoint the tracer allocates nothing. |

#### Signals and credential rotation

Use `SIGUSR1` to write `rf3-diagnostics.json` and `SIGINT` or `SIGTERM`
for a clean stop. With `-reload-prepared-groups`, `SIGHUP` can add
prepared groups. Check the outcome separately from TLS reload.

On `SIGHUP`, both shard modes reread the certificate, key and roots
from their manifest. The standalone gateway uses `--tls-certificate`,
`--tls-key` and `--tls-roots`. A missing or corrupt file, untrusted
chain or changed key leaves the old credentials active. Check stderr
for a refusal. A successful reload affects new handshakes only.

Rotate a CA in three stages. Send `SIGHUP` after each stage and verify
new connections before proceeding.

1. Add the new CA to every roots bundle alongside the old one.
2. Reissue leaf certificates with the new CA and `--reuse-key`.
3. Remove the old CA from the bundles.

## `vibedb-gateway`

Start by checking the catalog. In replicated mode, keep the initial
catalog immutable. Give each gateway a separate private route seed
and supply the deployment’s TLS and policy settings. See the [distributed setup guide](../operations/distributed.md).

| Subcommand | Purpose |
| --- | --- |
| `inspect` / `validate` | Inspect or validate a catalog file (`-catalog`) |
| `serve` | Replicated mode requires both `-catalog` and `-catalog-route-seed`. Configure replica control with `-replica-control-manifest` and backups with `-backup-repository`. |
| `schema-rollout` | Run one `N → N+1` schema rollout (`-schema-rollout-plan`) |
| `restore-activate` | Activate restored RF3 groups (`-manifest`) |
| `backup-repository list\|release` | List or release published backups in a stopped gateway's repository (`-repository`, `-backup-id`, `-max-*` limits); see [backup and restore](../operations/backup-restore.md#list-and-release-backups) |

For `serve`, use `-metrics-http-listen`, `-slow-query-threshold`,
`-stat-statements-max` and `-peer-observability-endpoint` to observe
the gateway. The resource flags are `-max-memory-bytes`,
`-min-free-disk-bytes` and `-disk-watermark-path`. The development
PostgreSQL listener uses `-pg-dev-listen`.

## `vibedb-verify` and Kubernetes helpers

Stop writers and preserve the original files first. Verification and
salvage read the source. **Repack opens its source for writing. Run it
only on a copy.** See the [verification guide](../operations/verification.md)
for how to interpret the result.

```text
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
