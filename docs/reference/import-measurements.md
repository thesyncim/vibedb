# PostgreSQL import measurements

[Documentation](../README.md) / [Reference](README.md) · [Command line](cli.md#import-pg_dump-streaming-loader) · [Benchmark recipes](../benchmarks/README.md)

The historical measurements below illustrate when `--bulk` import reduces
total work and when ordinary import is faster. All runs were collected on a
16-core Apple M4 Max running macOS on APFS while the host was heavily loaded
(load averages of 60–113 unless noted otherwise), and the original notes did
not record exact Git revisions. Treat these figures as guidance for picking
what to benchmark on your own dump rather than as throughput guarantees.

In the tables below, `a / b` reports both runs of a paired measurement.

## Measure your own dump

To compare ordinary and bulk import directly, time the same dump into two
fresh databases and inspect both wall time and user CPU. Keep the original
dump file, because `--bulk` requires an empty database and an interrupted
bulk load leaves a catalog that refuses to open. On Linux, replace
`/usr/bin/time -l` with GNU `time -v`.

```sh
/usr/bin/time -l vibedb import --db ordinary.vdb --file dump.sql --json
/usr/bin/time -l vibedb import --db bulk.vdb --file dump.sql --bulk --json
```

For the synthetic 200,000-row fixture, run the benchmark once per mode; it
reports `rows/s` for the `ordinary` and `bulk` sub-benchmarks:

```sh
GOEXPERIMENT=simd go test ./internal/pgdump -run '^$' -bench '^BenchmarkImportPGDumpShape$' -benchtime=1x
```

## Primary keys on a wide table

This PostgreSQL 16 dump contained 42,034 rows averaging roughly 9 KiB each,
with a `tsvector`, a `vector(1024)`, and five secondary indexes, plus 1,616
parent rows and 188 post-data statements. The table reports a single run per
ordering and build, except for two dump-order runs on the updated build. Load
averages ranged from 60 to 100.

| Order | rows loaded (COPY done) | post-data replay starts | total wall | user CPU |
|---|---|---|---|---|
| `pg_dump` order, earlier build | - | - | 242 s | 73.6 s |
| `pg_dump` order | 45 s / 61 s | 76 s / 106 s | 353 s / 335 s | 75.0 s / 72.9 s |
| schema first | 42 s | 47 s | 146 s | 61.5 s |
| schema first, earlier build | - | - | 425 s | 107.5 s |

In standard `pg_dump` order, the gap between the end of `COPY` and the start
of post-data replay is spent rewriting the populated table to install its
primary key; loading schema first eliminates that rewrite. The "earlier
build" row for schema-first loading is slower because that build also
maintained every secondary index during `COPY`. Most of the remaining replay
time is consumed by the serial `hnsw` index build.

## Synthetic dump and small-schema costs

In this run, the CLI loaded 200,000 rows (18.19 MiB) and then added a
primary key and two secondary indexes (each pair shows both runs):

| Build | rows/s | MiB/s | wall | user CPU |
|---|---|---|---|---|
| earlier build | 952 / 1,118 | 0.09 / 0.10 | 210 s / 179 s | 42.0 s / 41.5 s |
| ordinary import | 1,260 / 1,530 | 0.11 / 0.14 | 159 s / 131 s | 41.3 s / 41.3 s |
| `--bulk` | 1,681 / 2,280 | 0.15 / 0.21 | 119 s / 88 s | 41.3 s / 41.1 s |

In `BenchmarkImportPGDumpShape`, the best of three interleaved runs reached
1,538 rows/s in ordinary mode and 2,191 rows/s in bulk mode. That fixture
contains 200,000 events, 20,001 accounts, four rows from `--inserts`, a
materialized view, primary and foreign keys, unique constraints, and
secondary indexes.

The smaller [LexSimplex workload](../../bench/lexsimplex/README.md) showed
the opposite trade-off: across its 1,905 rows, ordinary import outperformed
bulk mode in every run (428 vs 308 rows/s in one pair). With only a handful
of `COPY` batches, DDL dominated the workload, and the final per-table
checkpoint and durability barrier in bulk mode cost more than the barriers
it avoided.

## Large text values

Profiling revealed that both `COPY` and primary-key reconstruction spent a
large fraction of their CPU time encoding compact primary leaves for each
64-row batch. A subsequent experiment measured skipping recovery-journal
writes and hole punching during bulk load and avoiding recompression of
out-of-line values during checkpoints.

That fixture held 12,000 rows (226.99 MiB), averaging about 19 KB of text
per row with a generated `tsvector` column. Pairs were run back to back with
load averages of 26–53:

| Measure | before | after |
|---|---|---|
| CPU profile samples | 13.30 s | 10.29 s |
| of which checkpoints | 2.18 s | 0.17 s |
| of which LZ4 compression | 3.91 s | 1.79 s |
| journal appends / grows / recycles (3,000-row prefix) | 78 / 48 / 97 | 3 / 2 / 9 |
| hole punches (3,000-row prefix) | 97 | 6 |
| user CPU of the whole command, two runs | 14.6 s / 13.0 s | 9.8 s / 10.8 s |
| peak RSS | 147 MB / 145 MB | 139 MB / 139 MB |
| database size on disk | 278 MB | 279 MB |

Because wall time on that host varied between 13 s and 60 s for the exact
same binary, it is omitted. Generated columns accounted for 56% of the
remaining CPU.
