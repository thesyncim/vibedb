# Performance and benchmarking

[VibeDB](../README.md) / [Documentation](README.md) / Performance

Define the exact timed operation before comparing builds, keeping
input data, query text, concurrency, and durability settings identical
and verifying query results in every build. Time to first row and full
result consumption should be measured separately.

## Reproduce the embedded benchmarks

The [README benchmark recipes](benchmarks/README.md#reproduce-the-readme-numbers)
record the revision, machine, Go version, and commands. Run them from
the repository root on an idle host and report the median of five
samples for each case.

| Benchmark | Measurement boundary | Metric |
| --- | --- | --- |
| [`BenchmarkEmbeddedRead`](../vibedb_test.go), prepared case | Bind an integer key, read the returned integer, and close the cursor (with statement preparation excluded and a warm cache for the file case). | `ns/op`, `B/op`, `allocs/op` |
| [`BenchmarkMemoryBatchInsert`](../memory_layout_bench_test.go) | Load 16,384 rows in batches of 64 and measure live Go heap growth after GC relative to an empty table. | `heap-B/row` by key type |

## Metric interpretation

| Resource | Measurement | Interpretation |
| --- | --- | --- |
| Latency | Distribution and tail percentiles at a fixed offered rate | Report throughput and failed requests alongside latency. |
| Allocation | `B/op` and `allocs/op`, plus byte and allocation totals per batch | Integer averages can hide occasional allocations. |
| Retained memory | Live heap after GC, scannable bytes, and peak process RSS | Mapped pages and other non-heap memory contribute to RSS. |
| Disk | Logical file lengths and allocated blocks, including indexes and journals | Compression and sparse files affect physical usage. |

For example, a [recorded run](benchmarks/cursor-results.md#cursor-reuse-under-contention)
with eight TCP sessions reported `0 allocs/op`, yet process totals
showed 15,960 bytes across 18 allocations over 1,000 rounds while the
Go runtime added three threads. Inspecting batch totals catches
occasional allocations that per-operation rounding masks.

## Harnesses

The [competitive suite](../bench/competitive/README.md) runs each
engine in isolation; its [coverage manifest](../bench/competitive/COVERAGE.md)
lists executable cases and the
[results registry](../bench/competitive/RESULTS.md) indexes published
comparisons.

| Command under `bench/competitive/cmd/` | Measurement |
| --- | --- |
| `mixed` | Embedded latency, throughput, memory, and disk usage |
| `mixedsuite` | Run-order effects using a Latin square and per-run TSV files |
| `footprint` | Logical size, allocated blocks, Go memory, and process RSS |
| `churndisk` | Disk growth under repeated mutations |
| `saturation` | Host throughput as load increases |
| `snapshotpressure` | Resources retained by pinned snapshots |
| `sqlsurface` | Embedded SQL and PostgreSQL endpoint costs |
| `lifecycle` | Stage timings including cold open |
| `outofram` | Streaming with a data set larger than RAM |

Use `TestRandomKeyBatchIngestReport` and `BenchmarkRandomKeyBatchIngest`
in [`store/durable`](../store/durable/) to measure leaf occupancy,
splits, and syncs by operation window. For RF3 fault testing, run the
[external process harness](../bench/rf3chaos/README.md) against the
deployment build.

## Allocation gate

Run either command from the repository root; the first compares
against the merge base with local `main`, and the second compares
against the previous commit.

```sh
go run ./bench/gate
go run ./bench/gate -base "$(git rev-parse HEAD^)"
```

The [gate](../bench/gate/README.md) runs seven benchmarks on the same
host and takes the minimum of three samples per metric, failing on any
increase in `allocs/op` or more than a 5% rise in `B/op`
(`BenchmarkFileStoreCreateFromFloor` checks `B/op` only; latency is
excluded). The [pull request workflow](../.github/workflows/bench-gate.yml)
compares against the PR base commit, while pushes to `main` skip the
gate.

## Comparison and publication rules

1. **Record the environment.** Save the revision, local changes,
   toolchain, lockfiles, hardware, OS, filesystem, cache budgets, seed
   or corpus digest, warmup procedure, [SIMD build mode](simd.md), and
   CPU capabilities.
2. **Match write guarantees.** Document the persistence boundary at
   acknowledgement for each engine, along with mapping policy,
   connection counts, and index coverage (for example, bbolt maps the
   entire file, the SQLite adapter uses a single connection, and plain
   key-value engines skip exact-index workloads).
3. **Retain raw samples.** Define exclusion rules beforehand and keep
   slow or failed repetitions. `publishcheck` verifies inventory,
   revision, and receipt digests in a trusted directory; review
   hardware and workload parity separately.
4. **Limit conclusions to measured work.** A single in-process Raft
   group measures local overhead rather than multi-host scale-out, and
   `BenchmarkScan` reads only one byte per document, so use a
   full-payload scan when estimating byte throughput.

## Source map

- [Allocation gate](../bench/gate/main.go) · [RF3 fault harness](../bench/rf3chaos/main.go)
- [Coverage manifest](../bench/competitive/internal/coverage/manifest.go) · [Publication checks](../bench/competitive/cmd/publishcheck)
- [CI evidence collection](../scripts/bench/run-ci-competitive-evidence.sh)
