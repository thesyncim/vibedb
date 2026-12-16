# Performance evidence

[Documentation](README.md) · [Stability](status.md)

Decide which quantity matters before running a benchmark. A change can
reduce allocations while increasing elapsed time. A smaller file can
still occupy more filesystem blocks. Keep those measurements separate.

Use the [methods](benchmarks/README.md) to reproduce a comparison.
Check the [results registry](../bench/competitive/RESULTS.md) before
quoting a figure for any revision.

## Harnesses

| Question | Tool | Establishes |
| --- | --- | --- |
| Did a hot path allocate more? | `go run ./bench/gate` | Same-machine `allocs/op` (0 increase) and `B/op` (≤5% increase) vs Git base for seven curated benchmarks (`BenchmarkFileStoreCreateFromFloor` gates `B/op` only); never gates time |
| Single embedded workload | `bench/competitive/cmd/mixed` | Isolated latency, throughput, memory, and disk |
| Comparable repeated runs | `bench/competitive/cmd/mixedsuite` | Latin-square execution order + raw per-run TSV |
| File & RSS footprint | `bench/competitive/cmd/footprint` | Apparent bytes, allocated blocks, Go memory, RSS |
| Churn disk growth / saturation | `bench/competitive/cmd/churndisk`, `bench/competitive/cmd/saturation` | Bounded disk growth and host-specific plateau |
| Snapshot pressure / SQL overhead | `bench/competitive/cmd/snapshotpressure`, `bench/competitive/cmd/sqlsurface` | Pinned-snapshot cost; embedded SQL / pgwire overhead |
| Cold open / out-of-RAM streaming | `bench/competitive/cmd/lifecycle`, `bench/competitive/cmd/outofram` | Isolated lifecycle timers; streaming bounds |
| RF3 fault survival | `go run ./bench/rf3chaos` | External-process fault evidence for one exact build |
| Random-key batch ingest | `TestRandomKeyBatchIngestReport`, `BenchmarkRandomKeyBatchIngest` (`store/durable`) | Leaf splits, durable syncs by kind, and leaf fill per window of operations |

`bench/competitive/COVERAGE.md` is generated from a 38-cell harness manifest;
"Implemented" means an executable harness exists, not a published result.

## Allocation gate

```sh
go run ./bench/gate
go run ./bench/gate -base <commit>
```

Local default compares against the merge base of `main`. CI runs the gate
only on pull requests (`bench-gate.yml`), passing the exact PR base; pushes to
`main` are not gated.

## Comparison and publication rules

- Record exact commit, dirty state, Go toolchain, lockfiles, host hardware/OS/FS,
  durability profile, cache budget, corpus digest/seed, warmup, and all raw
  per-run rows (never drop slow/failed repetitions without a predeclared rule).
- Match acknowledgement durability before comparing write latency.
- Account for engine differences (e.g., bbolt mmaps the whole file; SQLite
  adapter uses one connection; plain KV engines do not run exact-index lanes).
- Do not extrapolate single-group in-process RF3 latency into horizontal
  scaling claims, or `BenchmarkScan` (1 byte/doc) into byte-throughput claims.
- `publishcheck` validates inventory, revision, and receipt digests on a
  trusted directory; it does not certify workload fairness or hardware parity.

## Source map

- [bench/gate/main.go](../bench/gate/main.go) · [bench/rf3chaos/main.go](../bench/rf3chaos/main.go)
- [bench/competitive/internal/coverage/manifest.go](../bench/competitive/internal/coverage/manifest.go) · [bench/competitive/cmd/publishcheck](../bench/competitive/cmd/publishcheck)
- [scripts/bench/run-ci-competitive-evidence.sh](../scripts/bench/run-ci-competitive-evidence.sh)
