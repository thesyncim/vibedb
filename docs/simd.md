# Verify SIMD acceleration

[Documentation](README.md) · [Design](design/README.md) · [Stability](status.md)

The `Makefile` enables `GOEXPERIMENT=simd` by default, whereas plain
`go build` and `go run` leave it disabled and fall back to portable
scalar code that produces identical results. Under Go 1.27, a
supported CPU executes NEON kernels on arm64 or AVX2 kernels on amd64
whenever the query plan and data layout qualify.

To compare scalar and vectorized builds on the same input (including
final partial vectors) and measure timings on your CPU, run the graph
expansion tests and benchmarks in both modes from the repository root:

```sh
for mode in nosimd simd; do
  GOEXPERIMENT=$mode go test ./graph ./internal/graphwalk \
    -run 'TestExpansionTails|TestPacked' -bench '^Benchmark(ShardExpand|GraphPacked)$' \
    -benchmem -count=3
done
```

## Vectorized paths

Packed integers store deltas from a per-block frame-of-reference (FOR)
base, while dictionary pages store integer codes; kernel selection
depends on both the encoding and its bit width.

| Path | Eligible queries / ops | Widths / lanes | Fallback |
| --- | --- | --- | --- |
| Packed equality count | Durable unindexed `COUNT(*) WHERE field = val` | Dictionary codes or FOR deltas packed at 7, 8, 10 or 16 bits | Scalar per-leaf or generic executor |
| Packed ordered count | Durable unindexed `COUNT(*) WHERE field < / <= / > / >= int` | FOR deltas packed at 7, 8, 10 or 16 bits | Generic executor if any leaf declines |
| Packed extrema | Durable unfiltered `MIN`/`MAX` over one FOR integer path | FOR deltas packed at 7, 8, 10 or 16 bits (`UMIN`/`UMAX`, `VPMIN*`/`VPMAX*`) | Generic executor if any leaf declines |
| Blocked Bloom insert & batch probe | Join Bloom filter signature insertion and batch probing (`query/join_bloom.go`) | 8 signature words per key (insert); 4-key NEON / 8-key AVX2 batch probe with early exit | Fused scalar insert & probe |
| Full-text fold & BM25 | `internal/tin` ASCII case folding (16-byte) and multi-doc BM25 | NEON `Float64x2` / AVX2 `Float64x4` | Scalar fold & BM25 |
| Graph adjacency | Unfiltered shard target extraction for rows of at least 32 edges | NEON, four targets at a time on Go 1.27 arm64 | Scalar extraction |
| Packed graph membership | Distance and unit-cost routes with at least 64 bytes of validated target IDs | 16 IDs per iteration, AVX2 or NEON | Scalar search |

Any other bit width falls back to scalar loops, and exact decimal
`SUM` and `AVG` are never vectorized. Every packed vector loop loads
only full in-bounds vectors and handles trailing elements in scalar
code so padding bits never affect counts.

## Full-text fold and BM25 kernels

Batch size does not change output bits: both folded text and BM25
scores remain bit-for-bit identical across batch sizes because each
lane multiplies and adds separately to match scalar rounding
(`TestBM25WideMatchesScalar` and `TestBM25BatchingIndependent` enforce
this contract). Single-document scoring, including SQL `SCORE()`, uses
scalar `ScoreSingle`.

## Graph adjacency

Two distinct kernels operate during traversal.
[Membership](../internal/graphwalk/packed.go) tests whether a packed
batch already contains the target vertex before enqueuing that layer:
[AVX2](../internal/graphwalk/packed_amd64.go) compares two vectors of
eight IDs, while [NEON](../internal/graphwalk/packed_arm64.go) compares
four vectors of four IDs, and both process trailing IDs sequentially.

For live weighted SQL routes, replicated owners group eight edge
weights together so NEON or AVX2 can prune an entire group whose
cheapest leg exceeds the remaining budget once the gateway holds a
candidate path. Equal-cost ties, invalid signed weights, partial
groups, and candidate edges still go through scalar checks; use
`BenchmarkWeightPruning` in `./internal/graphwalk` to compare against
the scalar baseline.

Sealed graph extraction reads directed edges stored as four 32-bit
words each. On arm64, NEON `UZP1` gathers the target word from four
records in order and handles the final one to three edges in scalar
code, while short rows, filtered rows, weighted edges, and other
architectures stay scalar. Compare builds with `TestExpansionTails` and
`BenchmarkShardExpand` in [the graph package](../graph/targets_test.go);
the [analysis benchmarks](../graph/analysis_bench_test.go) also cover
loopback TCP and file-backed scratch.

## Testing and verification

```sh
GOEXPERIMENT=simd go build ./...
GOEXPERIMENT=nosimd go test ./internal/storeio ./internal/tin
GOEXPERIMENT=nosimd go test ./query -run '^TestFilePacked.*$'
GODEBUG=cpu.avx2=off GOEXPERIMENT=simd go test ./internal/storeio ./internal/tin
```

The first command verifies that the vectorized code compiles, the next
two exercise the scalar build, and the last keeps the vectorized build
while forcing the Go runtime to behave as though AVX2 is unavailable,
testing the amd64 runtime fallback.

`ci.yml` verifies SIMD and scalar parity on amd64 and arm64, and the
[packed-simd workflow](../.github/workflows/packed-simd.yml) runs native
checks on an amd64 runner (requiring AVX2) and on an arm64 runner.

## Source map

| Area | Source |
| --- | --- |
| Packed pages | [Codecs](../internal/storeio/compact_stream_codec.go), `compact_stream_codec_simd_*.go` and [filter dispatch](../internal/storeio/primary_graph_unified_filter.go) |
| Join filters | [Blocked Bloom insert](../query/join_bloom.go) |
| Text retrieval | [ASCII folding](../internal/tin/fold_wide.go), [batch scores](../internal/tin/bm25_wide.go) and [scalar scores](../internal/tin/bm25.go) |
| Native performance checks | [AVX2 extrema script](../scripts/bench/run-packed-extrema-avx2.sh) |
