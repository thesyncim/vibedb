# Stability and compatibility

[Documentation](README.md) · [Deployment checklist](operations/production-readiness.md)

VibeDB is under development. There is no release support window. Record the
commit used to write data and keep the corresponding binaries with your
backups. Test an upgrade on a copy before opening the original.

## Interface maturity

| If you depend on… | Check before adopting a build |
| --- | --- |
| [Go sessions](api/sql.md#one-api-for-three-deployments) | Run the same prepared workload against each intended deployment and verify transaction support. |
| [Embedded SQL](api/sql.md) | Run migrations and queries through the driver. Parser acceptance alone tells you little about execution. |
| [PostgreSQL clients](api/pgwire.md) | Exercise parameter binding, result types, catalog discovery and transaction handling with your driver version. |
| [Corpus and graph](api/corpus.md) | Test publication while readers still hold the previous generation. |
| [Replication](operations/README.md) | Rehearse node loss, backup and restore on the intended topology. Three local processes share a failure domain. |

## PostgreSQL compatibility

VibeDB accepts PostgreSQL v3 clients and implements part of the PostgreSQL
SQL dialect. The server reports `16.0` on connection. We compare query
behavior against PostgreSQL 18.6.

Use the [live PostgreSQL tests](../integration/pgcompat/README.md) to check
affected rows, returned values, errors and transaction state. For example,
the [joined update](reference/sql.md#update-delete-and-merge) supports
`RETURNING t.*` and explicit source columns in embedded SQL. Row assignments
accept a scalar projection without a `FROM` clause. [Procedures and anonymous
blocks](reference/sql.md#procedures-and-anonymous-blocks) cover SQL write
batches and a subset of PL/pgSQL. Stored procedures can run static
queries and mutations in branches and loops, bind dynamic commands with
`EXECUTE ... USING`, read results with `INTO [STRICT]` and recover using
`EXCEPTION` blocks. [Cursors and records](reference/sql.md#cursors-records-and-output-parameters)
support row processing. Export `REFCURSOR` parameters to
[return multiple results](reference/sql.md#returning-multiple-result-sets).
[Distributed scans](reference/sql.md#distributed-result-streaming) page keys
and rows for eligible projections, aggregates, sorts, outer and multiway joins and windows.
RF3 shares procedure definitions across
gateways. [Row triggers](reference/sql.md#row-validation-triggers)
support `OLD` and `NEW`, delete guards, conditional rewrites and nested
audit inserts in memory, on disk and in RF3. [Statement triggers and
cascades](reference/sql.md#statement-triggers-and-cascades) support
command audits and child row actions. [Transition tables](reference/sql.md#transition-tables)
support projections, inner and outer joins with compound predicates,
and grouped summaries with `HAVING`. Trigger
functions support bounded integer loops, scalar locals and protected
blocks that can recover from write errors. Test migrations that rely on
PostgreSQL type coercion, length limits, triggers or partitioned tables
before adopting a build.

The upstream smoke suite compares complete `psql` transcripts. Its
[required matches](../integration/pgcompat/approved-tests.txt) are a
regression check. Other scripts can report differences even when CI passes.
The [SQLite tests](development/testing-strategy.md#check-select-results-against-sqlite)
cover shared SELECT behavior only.

## Build and data compatibility

The [version command](operations/upgrades.md) checks the versions you supply.
It cannot discover your peers or verify a backup. Internal connections also
check protocol and disk formats. A restore requires matching wire and disk
grammar identities. Keep the original data until you have tested the replacement.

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

- The [SQL dialect](reference/sql.md) differs from PostgreSQL. The
  [workload tests](compatibility/sql-workload.md) cover specific examples.
- A [follower read](design/reads-and-time.md) may require a leader barrier.
  A staleness bound alone does not give a single snapshot across groups.
- A default [cluster backup](operations/backup-restore.md) takes independent
  cuts. A transaction can appear in only some of them. Check the recorded
  timestamp if you requested a coordinated backup.
- An interrupted write can have committed. Follow the [embedded](transactions.md)
  or [cluster](design/exactly-once-writes.md) recovery procedure before retrying.

## Verification and compatibility

Check the [embedded matrix](capabilities.md) for a specific operation and
profile. The [distributed ledger](distributed-feature-state.md) distinguishes
implementation from process tests. [Qualification workflows](qualification/README.md)
list the machines, flags and workloads used in CI. A passing test applies to
that configuration. Measure [performance](performance.md) on your own workload.
