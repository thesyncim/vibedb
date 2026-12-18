# Measure performance

[Documentation](README.md) · [Benchmark recipes](benchmarks/README.md) · [Stability](status.md)

How do you get a number you can trust? Start with one operation you can
verify. If your application fetches a single score, prepare the lookup,
check the returned score and close the cursor in both builds. A benchmark
that drains a whole result answers a different question.

For a first run, [reproduce the README numbers](benchmarks/README.md#reproduce-the-readme-numbers).
Two commands measure a prepared lookup and the heap a loaded table
retains. Run them on a quiet machine and take the median of five samples.

## Read the numbers

| Question | Measure | Common mistake |
| --- | --- | --- |
| Did requests get faster? | Latency at the same offered rate, including tail percentiles | Inferring speed from fewer allocations |
| How much memory did the operation allocate? | `B/op` and `allocs/op`, plus totals across a batch | Reading a rounded zero as proof of zero allocations |
| What memory remains live? | Heap after GC, scannable bytes and peak process RSS separately | Counting only Go heap when files are mapped |
| How much disk does the database need? | File lengths and allocated blocks, including indexes and journals | Treating compressed bytes as physical disk usage |

For example, one [TCP sample](benchmarks/cursor-results.md#cursor-reuse-under-contention)
reported zero allocations per operation and 18 allocations in 1,000
rounds. The Go runtime added three threads. The distinction matters
when sizing a process with many concurrent sessions.

## Harnesses

The [competitive suite](../bench/competitive/README.md) runs each engine
in isolation. Its [coverage manifest](../bench/competitive/COVERAGE.md)
tracks executable tests. Consult the [results registry](../bench/competitive/RESULTS.md)
for published comparisons.

| Question | Command under `bench/competitive/cmd/` |
| --- | --- |
| How fast is one embedded workload? | `mixed` measures latency, throughput, memory and disk. |
| Can run order explain a difference? | `mixedsuite` rotates engine order using a Latin square and saves each run as TSV. |
| Where did the memory and disk go? | `footprint` reports logical size, physical blocks, Go memory and RSS. |
| Does the file keep growing under churn? | `churndisk` follows disk usage. `saturation` finds the host's throughput plateau. |
| What does a pinned snapshot cost? | `snapshotpressure` measures retained resources. |
| How much does SQL add? | `sqlsurface` compares embedded SQL and the PostgreSQL endpoint. |
| What happens at cold open or under memory pressure? | `lifecycle` times each stage. `outofram` tests streaming when data exceeds RAM. |

Use `TestRandomKeyBatchIngestReport` and `BenchmarkRandomKeyBatchIngest`
in `store/durable` to inspect leaf occupancy, splits and synchronization
by operation window. For faults across three replicas, run the
[external process harness](../bench/rf3chaos/README.md) against the exact
build you intend to deploy.

## Allocation gate

```sh
go run ./bench/gate
go run ./bench/gate -base "$(git rev-parse HEAD^)"
```

The first command compares against the merge base with local `main`.
The second compares against the previous commit. Both builds run on the
same machine. The [gate](../bench/gate/README.md) rejects increases in
`allocs/op` and increases above 5% in `B/op` across seven selected tests.
`BenchmarkFileStoreCreateFromFloor` checks bytes only. The pull request
workflow uses the PR base commit. Pushes to `main` skip this gate.

## Comparison and publication rules

1. **Freeze the inputs.** Save the commit, local edits, Go version,
   lockfiles, hardware, OS, filesystem, cache budget, seed or corpus digest
   and warmup procedure.
2. **Match acknowledgements.** Identify what each engine has persisted
   when a write returns. Record the durability configuration. Compare
   mmap usage, connection counts and index coverage. For example, bbolt
   maps the whole file, the SQLite adapter uses one connection and plain
   key-value engines skip exact-index workloads.
3. **Keep the raw runs.** Include slow and failed repetitions. Document
   exclusion rules before running. `publishcheck` validates the inventory,
   revision and receipt digests in a trusted directory. A reviewer still
   needs to assess hardware and workload parity.
4. **Limit the conclusion.** A single in-process replica group measures
   local costs. Scale-out needs multiple hosts. `BenchmarkScan` reads
   one byte per document, so use a full-payload scan to estimate byte
   throughput.

## Source map

- [bench/gate/main.go](../bench/gate/main.go) · [bench/rf3chaos/main.go](../bench/rf3chaos/main.go)
- [bench/competitive/internal/coverage/manifest.go](../bench/competitive/internal/coverage/manifest.go) · [bench/competitive/cmd/publishcheck](../bench/competitive/cmd/publishcheck)
- [scripts/bench/run-ci-competitive-evidence.sh](../scripts/bench/run-ci-competitive-evidence.sh)
