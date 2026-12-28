# Check allocation regressions

[Documentation](../../docs/README.md) · [Benchmark recipes](../../docs/benchmarks/README.md) · [How to compare builds](../../docs/performance.md) · [CI workflow](../../.github/workflows/bench-gate.yml)

The gate builds the base revision in a temporary detached worktree.
It compares heap bytes and allocations against your checkout on the
same host. Keep `GOEXPERIMENT` consistent across both builds.

## Run

From the repository root, compare with the merge base of HEAD and local
`main`, or supply a revision you have fetched.

```sh
go run ./bench/gate
go run ./bench/gate -base origin/main
```

CI sets `GATE_BASE` to the PR base commit. An explicit `-base` takes
precedence. For debugging, add `-keep` to retain the temporary worktree.

The gate prints one row per benchmark under the header `BENCHMARK`,
`ALLOCS/OP base→head`, `B/OP base→head`, `ΔB/OP`, `VERDICT`. The last
line is `RESULT: PASS — no gated allocation or byte-count regression.`
or `RESULT: FAIL — a gated allocation or byte count regressed. See the
rows marked FAIL above.`

## Pass rules and exit codes

The gate takes the smallest value of each metric across three runs with
`-cpu=1` (preventing per-P `sync.Pool` shard cold-miss noise across Ps).
This reduces noise from runtime allocations and can miss occasional
allocations. Inspect raw batch totals separately for those. Measure
latency in a separate run.

| Program exit | Meaning |
| ---: | --- |
| 0 | All required measurements passed |
| 1 | A gated allocation count increased or bytes per operation increased by more than 5% |
| 2 | Setup, build or parsing failed, including a missing required measurement |

Use a compiled gate binary if a script needs to distinguish exit codes
1 and 2. `go run` can return 1 for either failure.

The [gate source](main.go) defines the benchmarks. All rows check
`B/op` and `allocs/op` except the first, where the allocation count
varies with the iteration count and only bytes are gated.

| Package | Benchmark | Iterations per run |
| --- | --- | ---: |
| `store/durable` | `BenchmarkFileStoreCreateFromFloor` | 5 |
| `store/durable` | `BenchmarkUnifiedScanAllBytesLowCardinality` | 5 |
| `store/durable` | `BenchmarkUnifiedScanAllBytesHighCardinality` | 5 |
| `internal/storeio` | `BenchmarkCompactPrimaryStripePointRead` | 20 |
| `query` | `BenchmarkStoreQueryIndexedProjection` | 20 |
| `query` | `BenchmarkStoreQueryIndexedCount` | 20 |
| `query` | `BenchmarkApplyKernelLeftExactMemoizationWarm` | 20 |
