# Stability and compatibility

[Documentation](README.md) / Stability

VibeDB is unreleased development software. APIs, SQL behavior, wire protocols,
and on-disk formats can change between commits. Evaluate a pinned revision and
keep binaries, documentation, and data directories on the same build.

## Interface maturity

| Interface | Current scope | Primary boundary |
| --- | --- | --- |
| Native Go (`vibedb`) | JSON collections, exact indexes, `tin` full-text indexes, typed queries, serializable transactions, space reclaimed inline at commit and checkpoint with file tail truncation (no background compactor) | API and disk format can change |
| Full-text search (`tin`) | TINQL `==>` and BM25 `SCORE()` in Go, SQL, `pgwire`, and RF3 distributed gateway (exact global BM25, SIMD AVX2/NEON, Block-Max WAND); CRC32C-checksummed `.tin` sidecars with `io.ReaderAt` `SealedReader` streaming of every operator for `Collection.TinSearch` and SQL; mutations layer an in-memory delta over the on-disk postings | Each save rewrites the whole sidecar; per-generation key/slot tables and the delta index are copied; transactions with staged writes reject `==>` |
| Typed queries (`query`) | Compiled plans over heap and durable stores with bounded workspaces | Source capabilities and result lifetimes differ |
| `database/sql` | Embedded VibeDB SQL, DDL (sequences, `SERIAL`/identity, foreign keys, `GENERATED ... STORED`, `CREATE OR REPLACE VIEW`, materialized views, `ANALYZE` HLL stats, durable roles/COW RBAC), `MERGE INTO ... RETURNING`, transactions, savepoints (`COPY` exists only on the wire) | Bounded dialect; see [SQL reference](reference/sql.md) |
| PostgreSQL wire (`pgwire`) | v3 simple and extended protocol, TLS + SCRAM, `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`, `COPY FROM`/`COPY TO`, native binary/text `DataRow` streaming, ORM/`psql` catalog introspection (`pg_sequences`, `pg_matviews`, `information_schema.*`), `statement_timeout`, `idle_in_transaction_session_timeout`, `idle_session_timeout` (idle sessions are never closed by default), `pg_stat_activity`, `pg_stat_statements`, `pg_cancel_backend`/`pg_terminate_backend`; real-driver CI with `pgx`/`lib/pq`/`psql` (embedded) and `pgx` (cluster endpoint) | Not full PostgreSQL SQL, catalog, extension, or ORM compatibility; plain projections are typed `json`; the cluster endpoint has a narrower DDL and transaction surface ([PostgreSQL wire](api/pgwire.md)) |
| RF3 cluster | Physical nodes with embedded gateways, independent Multi-Raft groups (the manifest accepts up to 4,096 groups; the largest checked-in process test, `TestGatewayDevRepeatedSplitsOnDefaultTable`, serves seven; quiescent idle ranges), exactly-once writes, RF3 distributed DML (non-PK `UPDATE`/`DELETE`, `INSERT ... SELECT` with CAS fencing), distributed FTS, interactive multi-shard transactions with HLC global MVCC (`internal/hlc`, `internal/distributedtxn`), linearizable follower reads (`SET vibedb.read_policy = 'follower'`), closed timestamps derived from replicated state with bounded-staleness `ReadStale` reads (`internal/raftservice`, `shardservice`, `gateway`), per-node Raft log archiving with gap records and WAL export (`internal/pitr` `"VPIT"`; no point-in-time restore), shard-disjoint online splits/rebalance (one operation admitted per pressure cut), online 3↔4 scaling, opt-in active-standby controller lease (`-controller-lease-dir`, in-process tests only) | Development-grade; Linux process qualifications; no rolling mixed-build upgrades |
| Kubernetes | Disposable Kind qualification lane: `cmd/vibedb-operator` renders, validates, bootstraps, and prepares a static RF3 topology | No reconciling operator |

Generated ledgers link features directly to code and tests:
[embedded capabilities](capabilities.md) and
[distributed feature state](distributed-feature-state.md). See
[deployment readiness](operations/production-readiness.md) for operator
evidence levels.

## Build and data compatibility

- Reopen data only with the exact commit that wrote it. Rolling mixed-build
  upgrades and downgrades are not qualified end-to-end, and RF3 restore
  refuses a backup whose recorded wire or disk grammar differs from the
  running build. `vibedb cluster version --check-peers` validates version
  strings you supply against this binary's window; it does not query running
  nodes.
- Build identities require matching wire/disk grammar and symmetric capability
  agreement.
- Always take a restorable backup ([embedded](operations/embedded-backup.md) or
  [RF3](operations/backup-restore.md)) before changing builds; see
  [upgrades](operations/upgrades.md).

## Platform support

| What CI runs | Linux amd64 (`ubuntu-latest`) | Linux arm64 (`ubuntu-24.04-arm`) | macOS (`macos-latest`) |
| --- | --- | --- | --- |
| Unit, SQL, and SIMD suites (`scripts/ci/test-shard.sh`, `simd-tests`) | Yes | Yes | No |
| Storage race suites (`storage-race`) | Yes | Yes | No |
| Unit `process` shard (`cmd/vibedb-shard`, `cmd/vibedb-gateway`, `internal/gatewayruntime`; tests without an opt-in environment gate) | Yes | Yes | No |
| Distributed and process (`cmd/vibedb-shard`) race suites, and env-gated process qualifications (fault, scaling, split, restore, replica replacement, stale read) | Yes | No | No |
| `portable-rf3`: portable/sealed store tests in `internal/storeio`, `store/durable`, `sql/driver`; five named `multiraft`/`raftservice`/`rafttransport` tests; `TestPostgreSQLDevOnlineCreateTableAndRestart`; `TestServeRF3ShippedCompositionThreeProcesses` (learner add, restart, promotion, voter removal; `-count=3`) | Yes | No | Yes |

No CI job builds or tests macOS amd64. `cross-compile` compiles packages and
tests, without running them, for `linux/386`, `windows/386`,
`windows/amd64`, and `windows/arm64`. The quorum read-authority fast path is
default-on on Linux when the clock qualifies and unavailable on macOS (reads
fall back to `ReadIndex`).

See [durability](durability.md) for per-platform sync barriers.

## Known limitations

- **No point-in-time restore:** The Raft log archive (`-pitr-archive-dir`,
  `-pitr-s3-bucket`) stores raw committed entries per node and
  `vibedb cluster pitr export` writes them to a directory; nothing rebuilds a
  database from them, and data written before archiving began is absent.
  Restoring a database to a point in time would need base snapshots taken at
  known archive positions and replay of archived entries into a store
  ([Raft log archiving](operations/backup-restore.md#raft-log-archiving-and-wal-export)).

- **Cluster PostgreSQL endpoint:** DDL is `CREATE TABLE` with one
  single-column primary key, types, and `NOT NULL`, plus `ADD COLUMN`,
  non-unique indexes, `DROP`, and `TRUNCATE`; `DEFAULT`, `CHECK`, `UNIQUE`,
  foreign keys, `SERIAL`/identity/generated columns, sequences, unique indexes,
  and other `ALTER TABLE` actions are refused with `0A000`, and only virtual
  `pg_catalog` tables and discovery shims exist. A transaction block commits
  at most 64 written rows per table per shard group and `COPY FROM` at most 64
  rows (`54000` past it).

- **Failed online DDL:** No production path aborts a schema change that fails
  after its plan is recorded (`AbortSchemaRollout` in
  `gateway/schema_rollout.go` has no caller outside tests). A `CREATE TABLE`
  that fails there leaves its plan in place, and an `ALTER TABLE` that fails
  mid-rollout does not return and blocks later DDL.

- **JSON-only facade:** Root `vibedb` collections store canonical JSON on
  every profile and write path. `Engine.OpaqueValues` is rejected
  (`ErrInvalidOptions`), and a database directory or file that holds an opaque
  collection is refused at open (`ErrOpaqueCollection`); opaque byte values are
  a `store/durable` engine mode only.
- **Full-text memory:** A `.tin` sidecar gives zero-scan reopen, and a
  reopened durable collection serves every TINQL operator from it via
  `io.ReaderAt`, for `Collection.TinSearch` and SQL `==>`/`SCORE()` alike:
  read-only queries never load postings into the Go heap (key and slot
  tables, document lengths, the term directory, and the dictionary stay
  resident). Mutations do not hydrate: a derived generation keeps the
  on-disk postings and holds only a delta of the rewritten leaves' rows and
  a tombstone bitset, and background compaction folds them back to disk
  (sampled peak heap per compaction at 100,000 documents: 44.4 MB for a
  3,356-row delta, 57.8 MB for 50,188 rows; `BenchmarkTinCompactionPeakHeap`,
  Apple M4 Max, see [search](api/search.md)). Every
  durable save still rewrites the whole sidecar; each derived generation
  copies the key, slot, and key-to-ordinal tables and its parent's delta
  index and df memo; a query on a snapshot older than a later write builds
  by full scan; and a superseded base file stays open until the last
  cache entry, snapshot, or pending save or compaction holding a build
  over it releases it ([search](api/search.md#limitations)).
- **Online splits:** Linux launcher-qualified (`dev-hot-split.yml`): one
  split of a PK-only base relation; on the default table, a split, a split
  of the non-retained child, a restart, a second split of the retained root,
  and a split two levels below it; and, for a table created with a local
  index, a unique global index, and a non-unique global index, a split, a
  split of its non-retained child, and a restart. A base relation with a local
  index and a remote unique global index is process-qualified for one split
  (`ci.yml` `hot-shard-mutation`). `vibedb cluster dev` registers its split
  roots with nested descendant sources on node-log clusters and provisions
  local and single-column global indexes at table creation; the gateway
  derives a non-retained child's split source from the committed catalog (up
  to eight levels, while the child stays on its creation replicas and
  schema). A split completes only after its capture retirement has
  committed on the source group and its own sessions there are released,
  including on a shard-only `serve-rf3` node that proposes through a
  gateway. A split's catalog cursor never returns to an earlier phase; a pass
  that cannot act records a barrier reason instead (in-process qualified). A
  split's source leadership is handed back to the replica that holds its
  progress on every controller pass; the split waits while that replica is
  down and cannot finish if it is lost.
  A source's relation set must
  fit one
  40 KiB plan intent (24 KiB for three relations); a wider source is refused
  before admission. A split waits at its seal step while the source holds an
  exactly-once session other than its own. The controller admits one split or move per pressure
  cut, and a refused split of the selected hot source blocks other admissions
  for that catalog generation. Any other catalog publication (including
  `CREATE TABLE`) between a split's admission and its own publication leaves
  that split unable to finish
  ([limitations](design/topology-changes.md#limitations)). A split cannot relieve a single hot key; it is
  reported by `vibedb_hot_shard_unsplittable_sources` and no action is
  admitted ([topology changes](design/topology-changes.md#limitations)).
- **Abandoned durable requests:** A gateway recovery driver drives a
  coordinated Sealed request whose client stopped retrying to
  its terminal outcome, and settles a Planning request whose planning lease
  expired as not executed, releasing its ledger reservation. The production
  planning lease is 2^20 applied indexes on the ledger group and page
  appends do not renew it: an abandoned Planning request on a quiet ledger
  is not reclaimed (a capacity-demanded pass does not change that), and a
  slow live upload on a very busy ledger can be expired before it seals
  (nothing executes; the client gets a retryable expired error). A request
  whose wave a split or replica move overtook completes on its next attempt
  (the wave is sent under the group's new fences and the group answers it
  as the same wave, or aborts when the step moved the wave's keys away);
  one whose sealed target no longer resolves (a schema change before its
  first wave, a dropped table) stays stuck with its intents held, as do the
  two rarer cases in the
  [limitations](design/exactly-once-writes.md#limitations) (exported as
  `vibedb_txn_recovery_stuck`). A stuck request whose coordinator already
  began keeps that group's drain and transaction barrier: a write to two
  tables whose gateway is lost after its coordinator began on table A's
  group and before its waves for table B, followed by a completed schema
  change or `DROP TABLE` on B, leaves schema changes, table retirement,
  split seals and replica moves on A's group waiting until an operator
  intervenes. No automatic abort exists for this yet. Interactive `BEGIN`
  transactions are not
  recovered
  ([exactly-once writes](design/exactly-once-writes.md#abandoned-requests)).
  The ledger-home group deletes a lost gateway's pin session in the entry
  that takes its pin over or releases it, and a pin session that never held
  a pin can be reclaimed by the next accepted session Open from 120 s after
  its own Open on the commit clock. A group whose session bound is full of
  live sessions, or of ones not yet 120 s old, refuses new pin sessions, and
  so durable writes homed there, until one is released, taken over or
  lapses.
  A replica move whose target checkpoints away the base it just installed
  before the controller observes it again stays at its snapshot step: each
  pass fails with `ErrReplicaMoveBaseReplaced` while the target serves no
  certificate of its installed base, and its scale operation stays `moving`
  ([topology changes](design/topology-changes.md)).
  A split's seal and a replica move's ownership step wait on barrier
  `source_transactions_active` while the group holds an open transaction and
  demand a recovery pass; a stuck request or an interactive transaction on
  the group holds the split before its seal, or the move at four voters,
  until it settles
  ([transaction barriers](design/topology-changes.md#transaction-barriers)).
  A schema change or `DROP TABLE` waits for every transaction prepared on
  the table's groups: `ADD COLUMN` retries its shadow build while the group
  holds a transaction intent, and the drain each DDL takes stays pending
  while a participant is prepared or a coordinator is not yet retired. A
  coordinated write that begins on the group during the drain votes no but
  holds the drain until its gateway aborts and retires it. An abandoned
  transaction holds the DDL until the recovery driver settles it, once its
  execution-pin lease (5 s initial, 20 s renewed) lapses. While a drain is
  pending or active, a write that would prepare or apply on that group votes
  no and its client gets `40001`. An `ALTER TABLE ... ADD COLUMN` issued
  while writes to the same table are running can fail with `XX000`
  (`schemainstall: request conflicts with durable state`) and succeeds when
  retried ([exactly-once writes](design/exactly-once-writes.md)).
- **Cluster PKI & supervision:** `vibedb cluster init-operator`, `init-node`,
  `rotate-cert`, and `policy` bootstrap credentials from an existing CA.
  `rotate-cert --reuse-key` renews a leaf for its existing key and `SIGHUP`
  applies it (and a changed roots bundle) to running `serve-node`, `serve-rf3`,
  and gateway processes without closing connections;
  `vibedb_tls_cert_not_after_seconds` exports expiry on gateway and
  `serve-node` `/metrics`
  (shard-only `serve-rf3` has no Prometheus endpoint and logs expiry on
  reload). A new key needs a fresh physical peer record and a restart. CA
  custody and issuance and multi-host process supervision are
  operator-provided.
- **Multi-group read cuts & follower reads:** Multi-group scatter-gather reads
  carry one HLC timestamp (`hlc.ReadCut`) to every target, but each group
  serves its own current state, so outside a transaction the result is
  independent per-group cuts. Interactive
  multi-shard transactions (`internal/distributedtxn`) provide HLC global MVCC
  with 2PC recovery. `SET vibedb.read_policy = 'follower'` serves read-only
  statements outside transactions from a follower, linearizably and without a
  clock assumption (leader barrier plus applied floor;
  [reads](design/reads-and-time.md#linearizable-follower-reads)); it costs one
  extra leader round trip without data, reads from the healthiest responsive
  follower, and falls back to the leader when that follower cannot serve. Bounded-staleness `ReadStale` reads need no leader
  contact: each group publishes a closed timestamp with every applied index,
  derived from its replicated commit clock and prepared transactions
  ([reads](design/reads-and-time.md#bounded-staleness-follower-reads)). A
  session selects them with `SET vibedb.read_policy = 'stale'` and bounds them
  with `SET vibedb.read_staleness` (default 3 s, minimum 700 ms), as
  `gateway.Profile` does for the Go API. `stale-read-rf3.yml` runs both
  policies through `vibedb cluster dev` over PostgreSQL wire with concurrent
  writers, checks every stale result against a client-side freshness oracle,
  proves the serving path with the frontend's
  [replica-read counters](operations/observability.md#replica-read-serving),
  and SIGSTOPs the node leading the table's group. Replica selection hedges a
  slow probe ([replica selection](design/reads-and-time.md#replica-selection)),
  so while that node is frozen reads that need no leader stay under 2 s. A
  `stale` read whose cut no remaining replica has closed takes the
  leader-barrier fallback and waits for the election; leader reads whose
  cached hint still names the frozen leader hedge to the new leader once it
  is elected ([replica selection](design/reads-and-time.md#replica-selection)),
  so no read runs more than 3 s past the election, well under the 5 s attempt
  timeout a read waiting on the frozen member would cost. Proposals are never
  aborted by that watch; the next write starts from the new leader.
  No follower read is a snapshot at a chosen timestamp (`AS OF` is not
  supported).
- **Random-key batches into 256-slot leaves:** Batch splits leave both
  halves room to grow only for compact primary leaves
  ([format](format.md#page-envelope-and-collection-graph)). Collections with
  an exact or full-text index, and non-opaque members of a checkpoint group
  with `OverlaySlotGeometry`, keep maximal-prefix cuts on their 256-slot
  leaves, so random-key batches into a full leaf split it again on most later
  batches, each split paying its checkpoints and syncs. Batches whose new keys
  sort before a leaf's last row are never treated as appends: time-ordered
  keys followed by a fixed higher key fill compact leaves to about half.
- **Resource bounds:** `internal/resourceguard` refuses new gateway SQL and
  RF3 native data requests (socket or in-process) above memory and free-disk
  watermarks in the gateway, `serve-node`, and `serve-rf3`. On Linux it
  samples resident anonymous memory, derives its watermark and the Go soft
  memory limit from the cgroup limit, and fails startup when listener caps
  cannot fit in `RLIMIT_NOFILE`. With a finite memory bound the node also
  enforces one memory plan on admitted work: SQL reads reserve their result
  and workspace growth from a query share and fail with SQLSTATE
  `53200` when it is full, and a sample above the watermark cancels the
  largest running statements that hold at least 1 MiB; watermark refusals
  reach PostgreSQL clients as `53200` (memory) or `53100` (free disk) whether
  the gateway or an RF3 shard refused. The page-cache share is a reporting
  upper bound, not a reservation, for SQL tables: a collection with a primary
  overlay always takes its full 64 MiB arena (resident only as pages are
  cached), only RF3 system and capture collections shrink to fit the share,
  and grants are not rebalanced while collections stay open. Raft and connection buffers are only reported against
  the plan; Go runtime overhead, full-text index builds, and the other items
  listed in the limits reference are not accounted. Free-disk limits remain
  admission control only and outbound connection pools are not budgeted. The
  [node memory qualification](../.github/workflows/node-memory.yml) boots
  `cluster dev` with 50 tables under a container memory limit and, under a
  bound calibrated on the runner from its own idle and loaded memory, writes
  data until a node trips and sheds the reads running across the trip;
  query-share refusals are
  covered by unit tests only. The kernel OOM killer and `EMFILE`
  remain the hard ceilings. See
  [defaults and limits](reference/limits.md#process-memory-and-file-descriptors).

## Verification and compatibility

- **CI qualification:** See [qualification workflows](qualification/README.md)
  for every workflow's bounds, runner, and pass criteria.
  `seamless-scale-in-out.yml` runs the `shared-runner` profile in CI, not the
  stricter `dedicated` hardware latency targets.
- **Ground-truth & differential verification:** Test-only harnesses whose
  package tests run in the CI `unit (core)` shard: SQLancer-style TLP, NoREC,
  DQP, DML-maintenance, columnar, and `pgwire` differential oracles over the
  embedded SQL engine (`internal/sqloracle`), a SQLLogicTest runner over a
  146-record embedded corpus (`internal/sqllogictest`), and a 14-query TPC-H
  ground-truth parity test against Go-computed reference answers
  (`internal/tpch`). Also: the live PostgreSQL 18.6 grammar-guided differential
  oracle (`integration/pgcompat` `vibedb-pgdiff`, tracking semantic
  differences rather than certifying upstream PG parity; see
  [`integration/pgcompat`](../integration/pgcompat/README.md)), the
  Multi-Raft Chaos DST fuzzer (`internal/raftsim`), and a history checker with
  a reference model for timestamped snapshot reads (`internal/histcheck`,
  `internal/snapshotmodel`; no snapshot-read feature exists yet, see
  [the design page](design/snapshot-history-checker.md)).
- **Benchmarks:** See [performance](performance.md) and
  [benchmark methods](benchmarks/README.md). The
  [competitive registry](../bench/competitive/RESULTS.md) has no endorsed
  entries.
- **License and security:** No project license is published; third-party
  `LICENSE-*` files apply to incorporated work ([provenance](provenance.md)).
  See [Security](../SECURITY.md) for reporting and trust boundaries.
