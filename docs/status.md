# Stability and compatibility

[Documentation](README.md) / Stability

VibeDB is unreleased development software. APIs, SQL behavior, wire protocols,
and on-disk formats can change between commits. Evaluate a pinned revision and
keep binaries, documentation, and data directories on the same build.

## Interface maturity

| Interface | Current scope | Primary boundary |
| --- | --- | --- |
| Native Go (`vibedb`) | JSON collections, composite exact indexes (up to 8 columns), `tin` full-text indexes, typed queries, serializable transactions, transparent LZ4 overflow page compression and adaptive growable `.rjournal` (`internal/storeio`), space reclaimed inline at commit and checkpoint with file tail truncation (no background compactor) | API and disk format can change |
| Search, vector & hybrid (`tin`, `hnsw`, `sparsevec`, `colbert`, `hybrid`, `pgfts`, `trgm`, `rangeidx`) | TINQL `==>` and BM25 `SCORE()` in Go, SQL (Top-K Block-Max WAND & JOIN pushdown), `pgwire`, and RF3 distributed gateway (exact global BM25, SIMD AVX2/NEON); CRC32C-checksummed `.tin` sidecars with COW layered key/slot tables, inline hapax postings, raw `tinF` streaming, `SealedReader`, staged-tx overlay, UTF-8 highlighting/snippets, BM25F, and offline `Verify()`; zero-alloc SIMD HNSW (`internal/hnsw`: `F32`/`SQ8`/`SQ4`, `.vhnsw`, 8-shard distributed scatter-gather), BGE-M3 `SPARSEVEC` (`.vspv` WAND) + ColBERT `MaxSim` (`.vcolb`) + 4-signal `RRF` (`internal/hybrid`), PG FTS (`to_tsvector`/`ts_rank_cd`/`@@`, `.vfts` Portuguese `TIN`), `pg_trgm` BP128 (`.vtrgm` `ILIKE`/`%`/`<->`), and bi-temporal `DATERANGE` `EXCLUDE USING gist` (`.vrng`, SQLSTATE `23P01`) | Durable `.tin` saves rewrite the sidecar; snapshots older than later writes rebuild by scan |
| Typed queries (`query`) | Compiled plans over heap and durable stores with bounded workspaces, zero-alloc INLJ streaming joins, composite leftmost-prefix & multi-probe `IN` index scans, and SQL `TIN ==>` Top-K / JOIN pushdown | Source capabilities and result lifetimes differ |
| `database/sql` & UDFs | Embedded VibeDB SQL, transactional DDL (`BEGIN ... COMMIT`/`ROLLBACK`/`SAVEPOINT`), composite PKs/exact indexes (up to 8 columns), sequences, `SERIAL`/identity, foreign keys, `GENERATED ... STORED`, views, materialized views, `ANALYZE` HLL stats, durable roles/COW RBAC, compile-time zero-alloc `ext/` (`uuid-ossp`, `pgcrypto`, `citext`, `pg_trgm`, `pg_stat_statements`, `vector`, `unaccent`, `fuzzystrmatch`, `btree_gist`, `plpgsql`), zero-alloc `LANGUAGE sql`/`LANGUAGE plpgsql` (`internal/sqlfunc`), batched columnar TinyGo WASM 2.0 + SIMD JIT UDFs (`internal/wasmext`, `sdk/wasmext`), `MERGE INTO ... RETURNING`, `pg_dump` compatibility + streaming `vibedb import` CLI (`internal/pgdump`), transactions, savepoints (`COPY` exists only on the wire) | Bounded dialect; see [SQL reference](reference/sql.md) |
| PostgreSQL wire (`pgwire`) | v3 simple and extended protocol, TLS + SCRAM, text & binary typed parameter binding (`numeric`, `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `bytea`), real `RowDescription` `pg_class.oid`/`attnum`, `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify` (including cross-gateway RF3 peer fanout), `COPY FROM`/`COPY TO`, native binary/text `DataRow` streaming, PG16 `pg_dump` compatibility + `vibedb import`, `information_schema.*` and `pg_catalog.*` (`pg_roles`, `pg_sequences`, `pg_matviews`, `pg_tables`, `pg_views`, `pg_indexes`), `statement_timeout`, `idle_in_transaction_session_timeout`, `idle_session_timeout` (idle sessions are never closed by default), `pg_stat_activity`, `pg_stat_statements`, `pg_cancel_backend`/`pg_terminate_backend`; real-driver CI with `pgx`/`lib/pq`/`psql` (embedded) and `pgx` (cluster endpoint) | Not full upstream PostgreSQL parity; plain projections default to `json` (`OID 114`); cluster endpoint limits are listed in [PostgreSQL wire](api/pgwire.md) |
| RF3 cluster | Physical nodes with embedded gateways, independent Multi-Raft groups (the manifest accepts up to 4,096 groups; the largest checked-in process test, `TestGatewayDevRepeatedSplitsOnDefaultTable`, serves seven; quiescent idle ranges), exactly-once writes (`MaxDistinctMutations = 256`), RF3 distributed DML (`UPDATE`/`DELETE`, `UPDATE ... FROM`, `DELETE ... USING`, `INSERT ... SELECT`, `ON CONFLICT ... RETURNING`, `MERGE INTO ... RETURNING`, transactional `EXPLAIN ANALYZE SELECT`), distributed pessimistic row locks (Op-18 `FOR UPDATE`/`FOR NO KEY UPDATE`/`FOR SHARE`/`FOR KEY SHARE`, `OF <tables>`, `NOWAIT`/`SKIP LOCKED`, Wait-Die `40P01`, `lock_timeout` `55P03`), transactional DDL, full RF3 `ALTER TABLE` parity and online single-column `CREATE UNIQUE INDEX`, cluster-wide durable CAS RBAC (`pg_roles`, `\du`, SCRAM), session-scoped temp tables (`ON COMMIT`), extensions (`CREATE`/`DROP EXTENSION`), standalone distributed sequences, transparent view inlining and distributed materialized views (`REFRESH [CONCURRENTLY]`), distributed `ANALYZE` and live planner statistics, cross-gateway `LISTEN`/`NOTIFY`, RF3 global-index reads, parallel hash-repartitioned `GROUP BY`, coordinator projection pushdown, distributed `LIMIT+OFFSET` top-N & `AVG` pushdown, distributed FTS, Cascades/DPhyp cost-based query planner, interactive multi-shard transactions with HLC global MVCC (`internal/hlc`, `internal/distributedtxn`), atomic shard-side SSI validation (`IsolationSerializable`), idle/lifetime transaction reaping (`25P03`), startup recovery (`InteractiveCoordinator.Recover`), linearizable follower reads (`SET vibedb.read_policy = 'follower'`) with EWMA-band follower balancing, closed timestamps with `ReadStale` and `AS OF SYSTEM TIME` (`AsOfReadCut`), HLC-consistent live backups (`vibedb cluster backup --consistent`, LZ4, parallel collect, streaming verify), Raft log archiving + `vibedb cluster pitr restore` (`internal/pitr` `"VPIT"`), OTel OTLP/HTTP tracing + `vibedb cluster doctor`, mixed-version rolling upgrade coordination (`internal/clusterversion`), online splits/rebalance, online 3↔4 scaling, active-standby controller leases | Development-grade; Linux process qualifications; cross-grammar restore refuses mismatched builds |
| Kubernetes | Disposable Kind qualification lane (`deploy/kubernetes/qualify-kind.sh`) plus `VibeDBCluster` reconciling operator (`cmd/vibedb-operator reconcile`, `internal/kubeoperator`) supporting quorum-safe rolling upgrades, scaling, TLS rotation, and backup/restore | Development-grade; Kind & in-process E2E qualified |

Generated ledgers link features directly to code and tests:
[embedded capabilities](capabilities.md) and
[distributed feature state](distributed-feature-state.md). See
[deployment readiness](operations/production-readiness.md) for operator
evidence levels.

## Build and data compatibility

- On-disk catalog compatibility uses an explicit
  `[MinReadableFormatVersion, CurrentFormatVersion]` window (`1.0..1.1` in
  `internal/clusterversion`) with forward migration on open and fail-closed
  refusal of unknown future versions. Mixed-version rolling upgrade
  coordination and operator rollouts are qualified in E2E suites
  (`internal/gatewayruntime/rolling_upgrade_e2e_test.go`,
  `internal/kubeoperator/operator_upgrade_e2e_test.go`), while RF3 restore still
  refuses a backup whose recorded wire or disk grammar differs from the running
  build. `vibedb cluster version --check-peers` validates version strings you
  supply against this binary's window; it does not query running nodes.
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

- **Point-in-time restore & HLC-consistent backups:** The Raft log archive (`-pitr-archive-dir`,
  `-pitr-s3-bucket`) stores committed entries per node, `vibedb cluster pitr export`
  exports them, and `vibedb cluster pitr restore` replays archived `"VPIT"`
  entries (chunking >64 MiB outputs and batching `restored.vdb` commits) onto a
  restored base snapshot up to a target timestamp/LSN (`internal/pitr`).
  End-to-end HLC-coordinated live snapshots (`vibedb cluster backup --consistent`,
  `internal/clusterbackup`, `internal/clusterbackupservice`) pin all shard
  groups to one shared HLC timestamp with LZ4-compressed artifacts, parallel
  shard collection, fail-closed streaming SHA-256 verification, and an
  atomically committed consistency certificate sidecar. Data written before
  archiving began is absent from the archive
  ([Raft log archiving](operations/backup-restore.md#raft-log-archiving-and-wal-export)).

- **Cluster PostgreSQL endpoint:** DDL supports `CREATE TABLE` with one
  single-column primary key, column types, `NOT NULL`, literal/expression `DEFAULT`
  (including `DEFAULT nextval(...)`), column/table `CHECK` constraints,
  `GENERATED ALWAYS AS (...) STORED`, `SERIAL`/`BIGSERIAL`/`SMALLSERIAL` and
  `GENERATED ALWAYS/BY DEFAULT AS IDENTITY` (HLC-64 monotonic ID generator),
  single-column `UNIQUE` (lowered to colocated global unique index relations),
  single-column `FOREIGN KEY` (`RESTRICT`/`NO ACTION`/`CASCADE`/`SET NULL`),
  online single-column `CREATE UNIQUE INDEX` on populated tables (with
  SQL-standard multiple `NULL`s), full `ALTER TABLE` (`ADD`/`DROP COLUMN`,
  `RENAME TO`, `RENAME COLUMN`, `RENAME CONSTRAINT`, `SET`/`DROP NOT NULL`,
  `SET`/`DROP DEFAULT`, `ADD CHECK`, `DROP CONSTRAINT`,
  `ALTER COLUMN TYPE [USING ...]`), standalone distributed sequences
  (`CREATE`/`ALTER`/`DROP SEQUENCE`, `nextval`/`currval`/`lastval`/`setval`,
  `pg_sequences`), non-unique indexes, durable views (with transparent
  single-table view inlining for shard pruning), distributed materialized views
  (`CREATE`/`REFRESH [CONCURRENTLY]`/`DROP MATERIALIZED VIEW`, `pg_matviews`),
  distributed `ANALYZE`, cross-gateway `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`,
  cluster-wide durable CAS RBAC (`CREATE`/`ALTER`/`DROP ROLE`, `GRANT`/`REVOKE`,
  SCRAM login, `pg_roles`, `\du`), session-scoped temporary tables (`CREATE TEMP
  TABLE ... ON COMMIT PRESERVE ROWS | DELETE ROWS | DROP`), transactional DDL
  (`BEGIN ... COMMIT`/`ROLLBACK`/`SAVEPOINT`), `CREATE`/`DROP EXTENSION`,
  `DROP`, and `TRUNCATE`, plus queryable `pg_catalog.*` and
  `information_schema.*` virtual tables.
  Standalone and interactive DML support `INSERT VALUES`, `INSERT ... SELECT`,
  `ON CONFLICT DO NOTHING/UPDATE` (including `RETURNING`), `UPDATE ... FROM`,
  `DELETE ... USING`, `MERGE INTO ... RETURNING`, distributed pessimistic row
  locks (`SELECT ... FOR UPDATE`/`FOR NO KEY UPDATE`/`FOR SHARE`/`FOR KEY SHARE`,
  `OF <tables>`, `NOWAIT`/`SKIP LOCKED`, Wait-Die deadlock detection `40P01`,
  `lock_timeout` `55P03`), subqueries, CTEs,
  `ORDER BY`/`LIMIT`, `EXPLAIN ANALYZE SELECT`, global `UNIQUE` index
  maintenance, atomic shard-side SSI validation (`IsolationSerializable`), and
  coordinator idle/lifetime reaping (`25P03`). Refused with `0A000`: composite
  or missing primary keys, multi-column `UNIQUE`/`FOREIGN KEY` or
  multi-column/partial/`INCLUDE` `CREATE UNIQUE INDEX`, `CREATE TABLE ... USING`,
  `ALTER TABLE ADD CONSTRAINT FOREIGN KEY`, `ALTER TABLE ADD COLUMN` with
  `NOT NULL`/defaults/constraints, and `INSERT ... SELECT ... ON CONFLICT DO UPDATE`.
  Interactive multi-shard `BEGIN ... COMMIT` / `ROLLBACK` transactions are
  covered by process-level restart fault testing
  (`TestPostgreSQLDevInteractiveMultiShardTxnProcessFault`). Plain projections
  default to `json` (`OID 114`) or emit native PostgreSQL text and binary wire
  OIDs (`text`, `int8`, `float8`, `bool`, `date`, `time`, `timestamp`,
  `timestamptz`, `uuid`, `bytea`, `numeric`) under
  `SET vibedb.typed_results = on`, with `RowDescription` populating real
  `pg_class.oid` and 1-based `pg_attribute.attnum` for resolved columns. A
  transaction block commits at most 256 written rows per table per shard group
  (`replicatedstate.MaxDistinctMutations`);
  default autocommit `COPY FROM` stays strictly atomic at 256 rows (`54000` past
  it), while `SET vibedb.copy_chunk_rows = N` streams and commits multi-chunk
  loads past 256 rows in O(1) memory.

- **Failed online DDL:** `SchemaRolloutController.Execute` invokes
  `AbortSchemaRollout` when a schema rollout fails before authorization
  commitment, and `schemainstall.ErrConflict` maps to retryable SQLSTATE
  `40001` (`serialization_failure`) on `pgwire`. Once an `ALTER TABLE`
  reaches replica commit/activation, operators still resolve any partial
  failure via rollout reconciliation.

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
  Apple M4 Max, see [search](api/search.md)). Every durable save still rewrites
  the whole sidecar; derived generations share immutable base key/slot slices
  via copy-on-write overlays (O(delta) per derivation) and flatten on
  compaction; `==>` full-text search works inside uncommitted transactions with
  staged writes via dictionary-union overlays; a query on a snapshot older than
  a later write builds by full scan; and a superseded base file stays open until
  the last cache entry, snapshot, or pending save or compaction holding a build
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
  exactly-once session other than its own. The runtime operation sink admits one
  split or move per pressure cut (while `hotshard.DefaultPolicy()` supports
  bounded parallel cuts and `splitcontroller.CandidatePlanner` provides
  anti-starvation skipping for unplannable hot shards). Split-capture
  collections are created lazily on first capture activation (and skip
  `.rjournal` on WAL-backed shards). `splitcontroller.Plan.RebaseUnrelatedCatalog`
  is wired end-to-end so in-flight splits rebase across unrelated catalog
  publications (including `CREATE TABLE` on another distribution) when the
  split's own distribution manifest, placement, and source route are unchanged,
  and `SelectSourceLeaderReplica` follows the highest-term elected leader across
  source leadership handoffs
  ([limitations](design/topology-changes.md#limitations)). A split cannot relieve a single hot key; it is
  reported by `vibedb_hot_shard_unsplittable_sources` and no action is
  admitted ([topology changes](design/topology-changes.md#limitations)).
- **Abandoned durable requests:** A gateway recovery driver drives a
  coordinated Sealed request whose client stopped retrying to
  its terminal outcome, and settles a Planning request whose planning lease
  expired as not executed, releasing its ledger reservation. `PhasePlanning`
  supports both applied-index spans (up to `2^20`) and commit-clock wall
  leases (up to 24 h), with page appends renewing the lease so live uploads
  do not expire on busy groups and abandoned heads expire on idle groups. A
  request whose wave a split or replica move overtook completes on its next
  attempt, and deterministically stuck `PhaseSealed` requests (e.g., dropped
  target or schema/route mismatch) are automatically aborted and reclaimed to
  release target intents and drains. Gateway startup runs
  `InteractiveCoordinator.Recover` using the persisted `InstanceSalt` to
  settle in-doubt interactive `BEGIN` transactions
  ([exactly-once writes](design/exactly-once-writes.md#abandoned-requests)).
  The ledger-home group deletes a lost gateway's pin session in the entry
  that takes its pin over or releases it, and a pin session that never held
  a pin can be reclaimed by the next accepted session Open from 120 s after
  its own Open on the commit clock. A group whose session bound is full of
  live sessions, or of ones not yet 120 s old, refuses new pin sessions, and
  so durable writes homed there, until one is released, taken over or
  lapses.
  A replica move whose target checkpoints away its installed base
  (`ErrReplicaMoveBaseReplaced`) re-observes and recovers cleanly on the next
  controller pass ([topology changes](design/topology-changes.md)).
  A split's seal and a replica move's ownership step wait on barrier
  `source_transactions_active` while the group holds an open transaction and
  demand a recovery pass
  ([transaction barriers](design/topology-changes.md#transaction-barriers)).
  A schema change or `DROP TABLE` waits for every transaction prepared on
  the table's groups: `ADD COLUMN` retries its shadow build while the group
  holds a transaction intent, and concurrent `schemainstall` conflicts surface
  as retryable SQLSTATE `40001` (`serialization_failure`)
  ([exactly-once writes](design/exactly-once-writes.md)).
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
  extra leader round trip without data, rotates across equivalently healthy
  responsive followers within `max(2 ms, 25% of minEWMA)` to balance read load,
  and falls back to the leader when followers cannot serve. Bounded-staleness `ReadStale` reads need no leader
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
  `SELECT ... AS OF SYSTEM TIME` (`'-5s'`, RFC3339, nanosecond timestamps, or
  `follower_read_timestamp()`) is parsed in SQL and wired end-to-end with
  `ReadCutPinned` and `ReadAsOf` through `gateway`, `shardservice`,
  `raftservice`, `sql/driver`, and `replicatedstate.AsOfReadCut` to serve exact
  historical snapshots over armed before-image windows across multi-group joins
  (`TestPostgreSQLDevClusterConstraintsAndMultiGroupAsOf`).
- **Random-key batches into 256-slot leaves:** Balanced batch splits now leave
  both halves room to grow for both compact primary leaves and 256-slot indexed
  or checkpoint-group SQL leaves (`fitsSinglePrimaryLeaf`), avoiding repeated
  re-splits on random-key workloads. Batches whose new keys sort before a
  leaf's last row are still not treated as appends.
- **Resource bounds:** `internal/resourceguard` refuses new gateway SQL and
  RF3 native data requests (socket or in-process) above memory and free-disk
  watermarks in the gateway, `serve-node`, and `serve-rf3`. On Linux it
  samples resident anonymous memory, derives its watermark and the Go soft
  memory limit from the cgroup limit, and fails startup when listener caps
  cannot fit in `RLIMIT_NOFILE`. With a finite memory bound the node enforces
  all four shares of one memory plan (`SharePageCache`, `ShareQuery`,
  `ShareRaft`, `ShareConnections`): SQL reads and `.tin` full-text index
  builds/compactions reserve from `ShareQuery` and fail with SQLSTATE `53200`
  when full; PostgreSQL sessions reserve `SessionBaseBytes` (256 KiB) plus
  retained prepared-statement and portal buffers from `ShareConnections`
  (leaving `CancelRequest` unblocked); Raft groups reserve baseline state via
  recovery-safe `ReserveAtLeast` and dynamic inflight proposal batches via
  `TryReserve` against `ShareRaft`; and both RF3 system/capture collections and
  overlay-backed SQL tables shrink to fit `SharePageCache` while evicting clean
  unpinned pages back to the OS (`MADV_DONTNEED`) under share pressure or
  watermark trips alongside cancelling the largest running SQL reads that hold
  at least 1 MiB. Watermark refusals reach PostgreSQL clients as `53200`
  (memory) or `53100` (free disk, checked at admission, before streaming
  `COPY FROM` chunks, and before online compaction) whether the gateway or an
  RF3 shard refused. Live container limit resizes are picked up via
  `RefreshCgroupMemoryLimit()`. Go runtime overhead remains covered by headroom,
  and outbound connection pools are not budgeted. The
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
