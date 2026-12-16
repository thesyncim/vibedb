# Benchmark methods

[Documentation](../README.md) / Benchmarks

Use the SQL comparison to compare engines, the physical-node comparison
to isolate a revision change and the scaling test to look for disruption
while replicas move. Each method defines its workload and pass criteria.

Record the exact binaries, configuration and raw results with the run.
See [performance evidence](../performance.md) for publication rules.

## Embedded SQL allocations

Run the direct-session and adapter benchmarks from the repository root.

```sh
go test . ./sql/driver -run '^$' -bench '^Benchmark(Memory|EmbeddedRead|EmbeddedJSON)' -benchmem -benchtime=10000x -count=3
```

`EmbeddedJSON` reads an integer and a nested JSON field in one lookup.
In `EmbeddedRead`, compare `Prepared` with repeated `QueryInto` calls using
the same caller-owned cursor. `Query` allocates a new cursor. `AlternatingSQL`
alternates two statements. `DistinctSQL` cycles through 10,000 different
numeric predicates. Both include parsing, validation, planning, execution,
typed cell access and close. SQL string generation happens before timing.

`MemorySearch` ranks one term. `MemorySearchChangingTerm` alternates
equal-length terms to check that the cached parse follows the current
argument. `MemorySearchTop10` checks the top ten rows among 2,048 matches
on a 4,096-row table. All three use a warm, unchanged in-memory text index.
Cold index construction, writes, complex TINQL and larger inputs can allocate.

`MemoryPoint/Pool` includes
Go’s `database/sql` adapter. `MemoryView` measures repeated queries over a
small, unchanged input. A write invalidates the retained scan snapshot.
`MemoryConflict` inserts an existing key and keeps the original row.
`MemoryMutationCTE` updates a row and returns its new value.
`MemoryMaterializedRefresh` replaces a view’s stored rows.

Run `go test . ./sql/driver -run 'Test(Memory|SessionQueryInto|EmbeddedJSON|EmbeddedRecompile).*ZeroAlloc'` without the race
detector to check the warm allocation guarantees independently of timing.

## Comparison methods

| Method | Covers |
| --- | --- |
| [RF3 SQL comparison](crdb-sql-method.md) | Matched-durability RF3 SQL comparison against CockroachDB |
| [Physical-node SQL comparison](fused-node-sql-method.md) | Multi-group physical-node SQL comparison protocol |
| [Online scale-in/out qualification](seamless-scale-in-out-method.md) | 3 → 4 → 3 scaling under open-loop traffic (`seamless-scale-in-out.yml`) |

## Harnesses

- **Allocation gate (`bench/gate`):** `go run ./bench/gate` rejects `allocs/op`
  regressions and `>5%` `B/op` regressions against base.
- **Competitive suite (`bench/competitive`):** See
  [bench/competitive/README.md](../../bench/competitive/README.md),
  [COVERAGE.md](../../bench/competitive/COVERAGE.md), and
  [RESULTS.md](../../bench/competitive/RESULTS.md).
- **RF3 chaos (`bench/rf3chaos`):** External-process fault injection harness
  ([bench/rf3chaos/README.md](../../bench/rf3chaos/README.md)).

## CI fixtures

`format-research-2026-09-05/rank-affine/checksum-alignment-control/` is a small
control fixture consumed by `.github/workflows/fused-node-rf3.yml` when the
optional primary-format comparison job is triggered manually.
