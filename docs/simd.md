# Verify SIMD acceleration

[Documentation](README.md) · [Design](design/README.md) · [Stability](status.md)

Is the vector code actually running, and does it return the same answer
as the scalar code? The Makefile enables `GOEXPERIMENT=simd` by default.
A plain `go build` or `go run` leaves it off and uses the portable code,
which returns the same results. On Go 1.27 a supported CPU can use NEON
on arm64 or AVX2 on amd64. The query plan and data layout decide which
instructions run.

Start with a graph expansion. This loop runs the same tests and
benchmarks in both builds, so you can compare results for the same
input, including the final partial vector, and then compare timings on
your CPU. Run it from the repository root.

```sh
for mode in nosimd simd; do
  GOEXPERIMENT=$mode go test ./graph ./internal/graphwalk \
    -run 'TestExpansionTails|TestPacked' -bench '^Benchmark(ShardExpand|GraphPacked)$' \
    -benchmem -count=3
done
```

## Vectorized paths

Packed integers store differences from a per-block base, called a
frame of reference (FOR). Dictionary pages store codes instead. Both
the representation and the bit width matter when choosing a kernel.

| Path | Eligible queries / ops | Widths / lanes | Fallback |
| --- | --- | --- | --- |
| Packed equality count | Durable unindexed `COUNT(*) WHERE field = val` | Dictionary codes or FOR deltas packed at 7, 8, 10 or 16 bits | Scalar per-leaf or generic executor |
| Packed ordered count | Durable unindexed `COUNT(*) WHERE field < / <= / > / >= int` | FOR deltas packed at 7, 8, 10 or 16 bits | Generic executor if any leaf declines |
| Packed extrema | Durable unfiltered `MIN`/`MAX` over one FOR integer path | FOR deltas packed at 7, 8, 10 or 16 bits (`UMIN`/`UMAX`, `VPMIN*`/`VPMAX*`) | Generic executor if any leaf declines |
| Blocked Bloom insert & batch probe | Join Bloom filter signature insertion and batch probing (`query/join_bloom.go`) | 8 signature words per key (insert); 4-key NEON / 8-key AVX2 batch probe with early exit | Fused scalar insert & probe |
| Full-text fold & BM25 | `internal/tin` ASCII case folding (16-byte) and multi-doc BM25 | NEON `Float64x2` / AVX2 `Float64x4` | Scalar fold & BM25 |
| Graph adjacency | Unfiltered shard target extraction for rows of at least 32 edges | NEON, four targets at a time on Go 1.27 arm64 | Scalar extraction |
| Packed graph membership | Distance and unit-cost routes with at least 64 bytes of validated target IDs | 16 IDs per iteration, AVX2 or NEON | Scalar search |

Packed values at any other bit width use scalar loops. Exact decimal
`SUM` and `AVG` are never vectorized. Every packed vector loop loads only
complete in-bounds vectors and handles tails in scalar code, so padding
bits never affect counts.

## Full-text fold and BM25 kernels

Changing batch size must leave both the folded text and the BM25
score bit-for-bit identical. Each lane multiplies and adds separately
to match scalar rounding. `TestBM25WideMatchesScalar` and
`TestBM25BatchingIndependent` check that contract. A single document
uses scalar `ScoreSingle`, including SQL `SCORE()`.

## Graph adjacency

Two kernels answer different questions. [Membership](../internal/graphwalk/packed.go)
checks whether a packed batch already contains the goal before adding
that layer to the traversal queue. [AVX2](../internal/graphwalk/packed_amd64.go)
compares two vectors of eight IDs. [NEON](../internal/graphwalk/packed_arm64.go)
compares four vectors of four IDs. Both finish short tails one ID at a time.

For live weighted SQL routes, replicated owners group eight weights
together. Once the gateway has a route to the destination, NEON or AVX2
can reject a whole group whose cheapest leg exceeds the remaining budget.
Equal costs still need tie breaking. Invalid signed weights, partial groups
and candidate edges go through scalar checks. Compare
`BenchmarkWeightPruning` against its scalar baseline in `./internal/graphwalk`.

Sealed graph extraction reads directed edges of four 32-bit words each. The ARM64 kernel uses NEON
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

The first command proves the vector code compiles. The next two run the
scalar build. The last keeps the vector build but tells the Go runtime
the CPU has no AVX2, which exercises the runtime fallback on amd64.

CI checks SIMD and scalar parity on AMD64 and ARM64 in `ci.yml`. The
[packed-simd workflow](../.github/workflows/packed-simd.yml) runs native
checks on an AMD64 runner, where it requires AVX2, and on an ARM64 runner.

## Source map

| Area | Source |
| --- | --- |
| Packed pages | [Codecs](../internal/storeio/compact_stream_codec.go), `compact_stream_codec_simd_*.go` and [filter dispatch](../internal/storeio/primary_graph_unified_filter.go) |
| Join filters | [Blocked Bloom insert](../query/join_bloom.go) |
| Text retrieval | [ASCII folding](../internal/tin/fold_wide.go), [batch scores](../internal/tin/bm25_wide.go) and [scalar scores](../internal/tin/bm25.go) |
| Native performance checks | [AVX2 extrema script](../scripts/bench/run-packed-extrema-avx2.sh) |
