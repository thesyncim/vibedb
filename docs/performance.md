# Performance and benchmarking

[VibeDB](../README.md) / [Documentation](README.md) / Performance

Define the timed operation before comparing builds. Use the same input,
query, concurrency and durability settings. Verify the result in each
build. Measure time to first row separately from full result consumption.

## Reproduce the embedded benchmarks

The [README benchmark recipes](benchmarks/README.md#reproduce-the-readme-numbers)
specify the revision, machine, Go version and commands. Run them from
the repository root on an idle host. Report the median of five samples
for each case.

| Benchmark | Measurement boundary | Metric |
| --- | --- | --- |
| [`BenchmarkEmbeddedRead`](../vibedb_test.go), prepared case | Bind an integer key, read the returned integer and close the cursor. Prepare the statement before timing. Use a warm cache for the file case. | `ns/op`, `B/op`, `allocs/op` |
| [`BenchmarkMemoryBatchInsert`](../memory_layout_bench_test.go) | Load 16,384 rows in batches of 64. Measure the live Go heap after GC relative to an empty table. | `heap-B/row` by key type |

## Metric interpretation

| Resource | Measurement | Interpretation |
| --- | --- | --- |
| Latency | Distribution and tail percentiles at a fixed offered rate | Record throughput and failed requests alongside latency. |
| Allocation | `B/op` and `allocs/op`, plus byte and allocation totals per batch | Integer averages can hide occasional allocations. |
| Retained memory | Live heap after GC, scannable bytes and peak process RSS | Mapped pages and other memory outside the Go heap contribute to RSS. |
| Disk | Logical file lengths and allocated blocks, including indexes and journals | Compression and sparse files affect physical usage. |

One [recorded run](benchmarks/cursor-results.md#cursor-reuse-under-contention)
with eight TCP sessions reported `0 allocs/op`. The process allocated
15,960 bytes in 18 allocations over 1,000 rounds. The Go runtime added
three threads during that batch. Use process totals to detect occasional
allocations.

## Harnesses

The [competitive suite](../bench/competitive/README.md) runs each engine
in isolation. Its [coverage manifest](../bench/competitive/COVERAGE.md)
lists executable cases. The [results registry](../bench/competitive/RESULTS.md)
indexes published comparisons.

| Command under `bench/competitive/cmd/` | Measurement |
| --- | --- |
| `mixed` | Embedded latency, throughput, memory and disk usage |
| `mixedsuite` | Run-order effects using a Latin square and per-run TSV files |
| `footprint` | Logical size, allocated blocks, Go memory and process RSS |
| `churndisk` | Disk growth under repeated mutations |
| `saturation` | Host throughput as load increases |
| `snapshotpressure` | Resources retained by pinned snapshots |
| `sqlsurface` | Embedded SQL and PostgreSQL endpoint costs |
| `lifecycle` | Stage timings including cold open |
| `outofram` | Streaming with a data set larger than RAM |

Use `TestRandomKeyBatchIngestReport` and `BenchmarkRandomKeyBatchIngest`
in [`store/durable`](../store/durable/) to measure leaf occupancy,
splits and syncs by operation window. For RF3 fault tests, run the
[external process harness](../bench/rf3chaos/README.md) against the
deployment build.

## Allocation gate

Run either command from the repository root. The default uses the merge
base with local `main`. The second command selects the previous commit.

```sh
go run ./bench/gate
go run ./bench/gate -base "$(git rev-parse HEAD^)"
```

The [gate](../bench/gate/README.md) compares seven benchmarks on the same
host. It uses the minimum of three samples for each metric. An increase
in `allocs/op` or a rise above 5% in `B/op` fails the gate.
`BenchmarkFileStoreCreateFromFloor` checks only `B/op`. The gate excludes
latency. The [pull request workflow](../.github/workflows/bench-gate.yml)
uses the PR base commit. Pushes to `main` skip this check.

## Comparison and publication rules

1. **Record the environment.** Save the revision, local changes,
   toolchain, lockfiles, hardware, OS, filesystem and cache budgets.
   Record the seed or corpus digest and warmup procedure. Specify the
   [SIMD build mode](simd.md) and CPU capabilities.
2. **Match write guarantees.** Document the persistence boundary at
   acknowledgement for each engine. Compare mapping policy, connection
   counts and index coverage. bbolt maps the entire file. The SQLite
   adapter uses one connection. Plain key-value engines skip exact-index
   workloads.
3. **Retain raw samples.** Define exclusion rules before the run.
   Preserve slow and failed repetitions. `publishcheck` validates the
   inventory, revision and receipt digests in a trusted directory.
   Review hardware and workload parity separately.
4. **Limit conclusions to measured work.** A single in-process Raft
   group measures local costs. Scale-out measurements require multiple
   hosts. `BenchmarkScan` reads one byte per document. Use a full-payload
   scan to estimate byte throughput.

## Source map

- [Allocation gate](../bench/gate/main.go) · [RF3 fault harness](../bench/rf3chaos/main.go)
- [Coverage manifest](../bench/competitive/internal/coverage/manifest.go) · [Publication checks](../bench/competitive/cmd/publishcheck)
- [CI evidence collection](../scripts/bench/run-ci-competitive-evidence.sh)
