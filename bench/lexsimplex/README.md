# LexSimplex workload

[Documentation](../../docs/README.md) · [Benchmark recipes](../../docs/benchmarks/README.md) · [How to compare builds](../../docs/performance.md)

Choose the synthetic suite for a repeatable local test. Use the
[live comparison](#live-showdown-against-a-real-postgresql-database)
when you have a PostgreSQL 16 database and a matching VibeDB import.
Only the second path needs real data.

## What this suite tests

The generator creates deterministic names, identifiers and Portuguese
legal text. The queries combine temporal ranges, text indexes and joins
between related legal documents.

| If you need to check | Start with |
| --- | --- |
| Whether each endpoint accepts the schema | [TestLexSimplexFeatureParityMatrix](compat_test.go) checks the embedded driver, schema validators and wire endpoint separately |
| Whether the intended indexes serve the query | [TestLexSimplexJoinMaterializationAndPlans](compat_test.go) inspects lookup, prefix, ranked search and join plans |
| Whether a dump loads correctly | [Import tests](pgdump_import_test.go) |
| How much space the data needs | [TestLexSimplexSpaceEfficiency](space_test.go) |
| Latency, allocations and throughput | [Benchmarks](bench_test.go) for point reads, historical queries, joins and text search |

Check the plans before comparing times. A startup schema validator
cannot tell you how an online query executes.

## Running

Run from the repository root. The first command needs no database or
network and took about two minutes on an Apple M4 Max.

```sh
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

The [comparison program](../../integration/pgclient/cmd/lexsimplex-showdown/)
uses pgx in a separate Go module. It opens PostgreSQL with
`default_transaction_read_only=on`. Load VibeDB from the same data
using [vibedb import](../../docs/reference/cli.md).

**Keep the output private.** Each run writes JSON at `--out` and
Markdown with the same base name. Both can include sampled parameters,
SQL arguments and mismatched row values. Choose a private output
directory outside the repository. Supply `LEXSIMPLEX_PG_URL` through
your environment.

1. Run PostgreSQL alone to check that the queries return rows and use
   the intended indexes.
2. Run both engines with `--verify-only`. Investigate `data-differs`
   before comparing times. This label means table counts differ.
3. Choose one connection mode below and repeat without `--verify-only`
   for serial and concurrent timings.

```sh
cd integration/pgclient
out=$(mktemp -d)

# PostgreSQL alone: sample parameters, check every query returns rows and
# uses its intended indexes, and time it.
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --pg-only --out "$out/postgres.json"

# Both engines, VibeDB embedded through the database/sql driver.
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --vibedb /path/to/lexsimplex.vdb --out "$out/embedded.json"

# Both engines, VibeDB served by an in-process loopback pgwire server and
# queried through pgx (the same client path as PostgreSQL).
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --vibedb /path/to/lexsimplex.vdb --vibedb-mode pgwire --out "$out/loopback.json"

# Both engines, VibeDB behind an external pgwire server.
GOEXPERIMENT=simd go run ./cmd/lexsimplex-showdown --vibedb-dsn 'postgres://...' --out "$out/external.json"
```

### Choose the comparison

Defaults are from the program's `-h` output.

| Flag | Default | What it does |
| --- | --- | --- |
| `--pg-url` | `$LEXSIMPLEX_PG_URL` | PostgreSQL URL. |
| `--out` | `lexsimplex-showdown.json` in the system temporary directory | JSON report path. The Markdown report gets the same name with `.md`. |
| `--verify-only` | off | Skip the latency phases. |
| `--only` / `--skip` | none | Select queries by regular expression on the query name. |
| `--iterations` | 200 | Timed executions per phase, per client in the concurrent phase. |
| `--heavy-iterations` | 5 | Timed executions per phase for full-scan analytics. |
| `--warmup` | 20 | Untimed executions before each engine's serial phase. |
| `--concurrency` | 8 | Clients in the concurrent phase. 1 disables it. |
| `--phase-budget` | 20s | Wall-clock cap per measured phase. |
| `--timeout` | 2m | Limit for one execution. |
| `--param-sets`, `--seed` | 16, 20261213 | Distinct parameter tuples sampled per query, and the sampling seed. |
| `--explain=false`, `--probes=false`, `--count-tables=false` | all on | Skip the plan check, the feature probes, or the table counts. |
| `--pg-container` | `lexsimplex-postgres` | Container name for `docker stats`. An empty value disables it. |
| `--sample-from vibedb` | `pg` | pgwire modes only. Samples parameters from VibeDB instead of PostgreSQL, so keys exist on both engines when the VibeDB database holds only a subset of the PostgreSQL rows. |
| `--embedded-rewrite-placeholders` | off | Embedded mode only. Rewrites `$n` to `?`, because the embedded driver accepts only `?` placeholders. The queries are then no longer verbatim, and the report says so. |

### Interpret the results

The program samples parameter sets once with a fixed seed and normally
sends the same SQL to both engines. It covers primary, unique, expression,
composite and prefix lookups, direct and two-step joins, date containment
(`daterange @> date`), citation fan-out and aggregates. Search cases use
Portuguese `websearch_to_tsquery`, generated `tsvector`, `ts_rank` and
`ts_rank_cd`, trigram matching and similarity, and vector distances
`<=>` and `<->`.

For ordinary queries compare row counts and hashes of normalized rows.
For ranked full-text and HNSW queries inspect overlap among top keys.
The program records failures and continues, so check the entire report.
Queries without FROM help isolate a failing SQL feature.

After warmup, compare p50, p95, p99, mean, throughput and the
VibeDB/PostgreSQL ratio. Check PostgreSQL settings, container memory,
harness RSS and query plans. Keep `pg_database_size` and per-table sizes
separate from apparent and allocated bytes in the VibeDB directory.

On macOS, Docker Desktop puts PostgreSQL in a Linux VM. Embedded VibeDB
runs in the client process. Loopback and external pgwire both include a
network round trip, but only the external mode separates the VibeDB
process from the client. Include these differences when sharing results.
