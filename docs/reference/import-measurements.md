# PostgreSQL import measurements

[Documentation](../README.md) / [Reference](README.md) · [Command line](cli.md#import-pg_dump-streaming-loader) · [Benchmark recipes](../benchmarks/README.md)

These historical runs help explain when bulk import saves work.
They used an Apple M4 Max with 16 cores, macOS and APFS. The host
was busy (load averages of 60–113 unless specified). The original
notes did not identify exact revisions. Use these results to choose
a test for your dump, rather than to predict throughput.

In the tables, `a / b` gives both runs of a pair.

## Measure your own dump

Time the same dump both ways into new databases and compare wall time
and user CPU. `--bulk` requires a new database, and an interrupted bulk
import leaves one that refuses to open, so keep the dump. On Linux use
GNU `time -v` in place of `/usr/bin/time -l`.

```sh
/usr/bin/time -l vibedb import --db ordinary.vdb --file dump.sql --json
/usr/bin/time -l vibedb import --db bulk.vdb --file dump.sql --bulk --json
```

For the synthetic 200,000-row script, run the benchmark once per mode.
It reports `rows/s` for the sub-benchmarks `ordinary` and `bulk`.

```sh
GOEXPERIMENT=simd go test ./internal/pgdump -run '^$' -bench '^BenchmarkImportPGDumpShape$' -benchtime=1x
```

## Primary keys on a wide table

A PostgreSQL 16 dump held 42,034 rows of about 9 KiB each with a
`tsvector`, a `vector(1024)` and five secondary indexes. It also
included 1,616 parent rows and 188 post-data statements. The table
shows one run per ordering and build, except for two runs in dump
order on the updated build. Load averages ranged from 60 to 100.

| Order | rows loaded (COPY done) | post-data replay starts | total wall | user CPU |
|---|---|---|---|---|
| `pg_dump` order, earlier build | - | - | 242 s | 73.6 s |
| `pg_dump` order | 45 s / 61 s | 76 s / 106 s | 353 s / 335 s | 75.0 s / 72.9 s |
| schema first | 42 s | 47 s | 146 s | 61.5 s |
| schema first, earlier build | - | - | 425 s | 107.5 s |

In `pg_dump` order the gap between the end of COPY and the replay is the
primary-key rewrite of the loaded table; schema first it is gone. Before this
change the schema-first order maintained every index during COPY. Most of the
replay is the serial `hnsw` index build.

## Synthetic dump and small-schema costs

The CLI loaded 200,000 rows (18.19 MiB), then added a primary key and
two secondary indexes. Each pair shows both runs.

| Build | rows/s | MiB/s | wall | user CPU |
|---|---|---|---|---|
| earlier build | 952 / 1,118 | 0.09 / 0.10 | 210 s / 179 s | 42.0 s / 41.5 s |
| ordinary import | 1,260 / 1,530 | 0.11 / 0.14 | 159 s / 131 s | 41.3 s / 41.3 s |
| `--bulk` | 1,681 / 2,280 | 0.15 / 0.21 | 119 s / 88 s | 41.3 s / 41.1 s |

In `BenchmarkImportPGDumpShape`, the best of three interleaved runs
reached 1,538 rows/s in ordinary mode and 2,191 rows/s in bulk mode.
This fixture contains 200,000 events, 20,001 accounts, four rows from
`--inserts`, a materialized view, primary and foreign keys, unique
constraints and secondary indexes.

The smaller [LexSimplex workload](../../bench/lexsimplex/README.md)
reversed that result. On its 1,905 rows, ordinary import beat bulk mode
in every run (428 vs 308 rows/s in one pair). The per-table checkpoint
and durability barrier at the end of bulk import cost more than the
barriers saved on a handful of COPY batches. DDL dominated the run.

## Large text values

Profiling showed that COPY and primary-key reconstruction both spent
much of their CPU time encoding the compact primary leaf for each
64-row batch. A second experiment measured changes to recovery records,
hole punching and checkpoint compression. The new path skipped recovery
writes and hole punching during the load and avoided recompressing
out-of-line values at checkpoint.

The fixture held 12,000 rows (226.99 MiB), about 19 KB of text per row
and a generated `tsvector` column. The runs were back to back with load
averages of 26–53.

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

Wall time on that machine varied from 13 s to 60 s for the same binary, so it
is not reported. Generated columns accounted for 56% of the remaining CPU.
