# LexSimplex workload

[Benchmark guide](../../docs/performance.md)

This suite models a Portuguese legal research database with time ranges,
text indexes and graph joins. The generator produces synthetic names,
identifiers and legal text from deterministic inputs.

## What this suite tests

| Question | Where to look |
| --- | --- |
| Will the schema work? | `TestLexSimplexFeatureParityMatrix` in [compat_test.go](compat_test.go) checks the embedded driver, schema validators and wire endpoint separately. |
| Does the query use an index? | `TestLexSimplexJoinMaterializationAndPlans` records plans for lookups, prefixes, ranked search and joins. |
| What does it cost? | [bench_test.go](bench_test.go) measures point reads, historical queries, joins and text search. |

Check the actual endpoint and plan before comparing timing results.
An accepted startup schema alone cannot demonstrate online execution.

The [space test](space_test.go) checks the storage footprint separately
from execution time. The [import test](pgdump_import_test.go) exercises
the dump loader.

## Running

```bash
# Feature parity matrix, EXPLAIN plan audit, and space efficiency audit
GOEXPERIMENT=simd go test -v -count=1 ./bench/lexsimplex

# Race detector check
GOEXPERIMENT=simd go test -race -count=1 ./bench/lexsimplex

# Full benchmark suite with memory allocations and QPS
GOEXPERIMENT=simd go test -run='^$' -bench='.' -benchmem -benchtime=300ms ./bench/lexsimplex

# 32-bit cross-compile verification and unsafe import audit
GOOS=linux GOARCH=386 GOEXPERIMENT=simd go test -c -o /dev/null ./bench/lexsimplex
GOEXPERIMENT=simd go test -count=1 ./internal/unsafeaudit
```

## Live showdown against a real PostgreSQL database

`integration/pgclient/cmd/lexsimplex-showdown` compares a live PostgreSQL 16
LexSimplex database with the same data imported into VibeDB (for example with
`vibedb import`). It lives in the `integration/pgclient` module because it uses
pgx, which the root module does not depend on.

The suite ports the access patterns above to the real schema: primary-key,
unique-key and expression-index lookups, composite and prefix index lookups,
direct and two-step joins, `daterange @> date` lookups, citation fan-out
joins, generated-`tsvector` full-text search with
`websearch_to_tsquery('portuguese', ...)` and `ts_rank`/`ts_rank_cd`,
`pg_trgm` `LIKE`/`ILIKE`/`%`/`similarity`, pgvector `<=>`/`<->`
nearest-neighbour search, and analytics aggregates. Each query is written once
in PostgreSQL SQL and runs unchanged on both engines. Parameters are sampled
from the PostgreSQL data at startup with a fixed seed, so both engines get the
same inputs.

For every query the harness does the following:

1. Checks result equivalence. It compares row count and a hash of the
   canonicalised rows. For ranked full-text and HNSW top-K queries it reports
   key overlap with PostgreSQL's result instead.
2. Times both engines: warmup, then a serial phase and a concurrent phase.
   It reports p50/p95/p99/mean, throughput and the VibeDB/PostgreSQL ratio.
3. Reports a VibeDB error or mismatch with the failing statement and its
   arguments, then moves on to the next query.

The report also covers:

- storage: `pg_database_size`, per-table sizes, and the VibeDB directory's
  apparent and allocated bytes;
- PostgreSQL settings and container memory;
- the harness RSS;
- `count(*)` per table on both engines (queries over tables whose counts
  differ are reported as `data-differs`);
- FROM-less feature probes that isolate which SQL feature fails;
- whether each PostgreSQL plan (`EXPLAIN`) uses the intended indexes.

PostgreSQL is only read: sessions run with
`default_transaction_read_only=on`.

```bash
cd integration/pgclient
export LEXSIMPLEX_PG_URL='postgres://USER:PASSWORD@127.0.0.1:5432/lexsimplex?sslmode=disable'

# PostgreSQL alone: sample parameters, check every query returns rows and
# uses its intended indexes, and time it.
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --pg-only --out /tmp/showdown-pg.json

# Both engines, VibeDB embedded through the database/sql driver.
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --vibedb /path/to/lexsimplex.vdb --out /tmp/showdown.json

# Both engines, VibeDB served by an in-process loopback pgwire server and
# queried through pgx (the same client path as PostgreSQL).
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --vibedb /path/to/lexsimplex.vdb --vibedb-mode pgwire --out /tmp/showdown-pgwire.json

# Both engines, VibeDB behind an external pgwire server.
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --vibedb-dsn 'postgres://...' --out /tmp/showdown-ext.json
```

Useful flags:

| Flag | What it does |
|---|---|
| `--verify-only` | Skip the latency phases. |
| `--only` / `--skip` | Select queries by regular expression. |
| `--iterations`, `--heavy-iterations`, `--warmup`, `--concurrency`, `--phase-budget` | Size the timed phases. |
| `--param-sets`, `--seed` | Control parameter sampling. |
| `--explain=false`, `--probes=false`, `--count-tables=false` | Skip the plan check, the feature probes, or the table counts. |
| `--pg-container` | Container name for `docker stats`. |
| `--sample-from vibedb` | pgwire modes only. Samples parameters from VibeDB instead of PostgreSQL, so keys exist on both engines when the VibeDB database holds only a subset of the PostgreSQL rows. |
| `--embedded-rewrite-placeholders` | Embedded mode only. Rewrites `$n` to `?`, because the embedded driver accepts only `?` placeholders. The queries are then no longer verbatim, and the report says so. |

The JSON report goes to `--out`, and a Markdown report with the same base name
is written next to it. Both reports contain sampled parameter values and can
contain row values in mismatch details. Keep them out of the repository.

Latency is not strictly comparable on macOS:

- PostgreSQL runs in Docker Desktop's Linux VM and is reached over TCP, while
  embedded VibeDB runs natively in the harness process.
- `--vibedb-mode pgwire` and `--vibedb-dsn` put a pgwire round trip on the
  VibeDB side too.
- The VM boundary and the shared client/server process remain different.

Each report lists these caveats.
