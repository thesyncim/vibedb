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
