# SIMD kernels

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

Compare the same query with `GOEXPERIMENT=simd` and `GOEXPERIMENT=nosimd`.
The Makefile enables the experiment by default. Eligible Go 1.27 builds
use NEON on arm64 or AVX2 on supported amd64 CPUs. A query can still take
a scalar path when the data layout does not match the kernel.

Check result equality first, including short inputs and the final partial
vector. Then measure the specific path on the target machine.

## Vectorized paths

| Path | Eligible queries / ops | Widths / lanes | Fallback |
| --- | --- | --- | --- |
| Packed equality count | Durable unindexed `COUNT(*) WHERE field = val` | 7/8-bit dict, 10/16-bit FOR | Scalar per-leaf or generic executor |
| Packed ordered count | Durable unindexed `COUNT(*) WHERE field < / <= / > / >= int` | 10/16-bit FOR | Generic executor if any leaf declines |
| Packed extrema | Durable unfiltered `MIN`/`MAX` over one FOR integer path | 10/16-bit FOR (`UMIN`/`UMAX`, `VPMIN*`/`VPMAX*`) | Generic executor if any leaf declines |
| Blocked Bloom insert | Join Bloom filter signature insertion (`query/join_bloom.go`) | 8 signature words in registers (probes stay scalar) | Fused scalar insert |
| Full-text fold & BM25 | `internal/tin` ASCII case folding (16-byte) and multi-doc BM25 | NEON `Float64x2` / AVX2 `Float64x4` | Scalar fold & BM25 |
| Graph adjacency | Unfiltered shard target extraction for rows of at least 32 edges | NEON, four targets at a time on Go 1.27 arm64 |

Exact decimal `SUM` and `AVG` are never vectorized. Every packed vector loop
only loads complete in-bounds vectors and handles tails in scalar code so
padding bits never affect counts.

## Full-text fold and BM25 kernels

ASCII folding is bit-exact across SIMD and scalar. BM25 is bit-exact too: every
lane performs the scalar operation order with separate multiply and add (no
FMA) and the scalar form forces the same roundings
(`TestBM25WideMatchesScalar`, `TestBM25BatchingIndependent`).
Single-document `ScoreSingle` (SQL `SCORE()`) uses the scalar form.

## Graph adjacency

A directed edge occupies four 32-bit words. The ARM64 kernel uses NEON
`UZP1` to collect the target from each of four records while preserving
order. It handles the last one to three edges individually. Short rows,
filtered rows, weighted edges and other architectures use scalar code.
Use `TestExpansionTails` and `BenchmarkShardExpand` in
[the graph package](../graph/targets_test.go) to compare builds.
The [analysis benchmarks](../graph/analysis_bench_test.go) include loopback
TCP and file-backed scratch.

## Testing and verification

```sh
GOEXPERIMENT=simd go build ./...
GOEXPERIMENT=nosimd go test ./internal/storeio ./internal/tin
GOEXPERIMENT=nosimd go test ./query -run '^TestFilePacked.*$'
GODEBUG=cpu.avx2=off GOEXPERIMENT=simd go test ./internal/storeio ./internal/tin
```

CI qualifies SIMD and scalar parity on AMD64 and ARM64 in `ci.yml` and runs
paired native AVX2 checks in [`.github/workflows/packed-simd.yml`](../.github/workflows/packed-simd.yml).

## Source map

- Packed codecs: [internal/storeio/compact_stream_codec.go](../internal/storeio/compact_stream_codec.go), `compact_stream_codec_simd_*.go`, [primary_graph_unified_filter.go](../internal/storeio/primary_graph_unified_filter.go)
- Join Bloom: [query/join_bloom.go](../query/join_bloom.go)
- Full-text kernels: [internal/tin/fold_wide.go](../internal/tin/fold_wide.go), [bm25_wide.go](../internal/tin/bm25_wide.go), [bm25.go](../internal/tin/bm25.go)
- Benchmarks & scripts: [scripts/bench/run-packed-extrema-avx2.sh](../scripts/bench/run-packed-extrema-avx2.sh)
