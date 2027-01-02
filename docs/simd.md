# Verify SIMD acceleration

[Documentation](README.md) · [Design](design/README.md) · [Stability](status.md)

Vectorized kernels accelerate packed column scans, index probes, text
and vector search, graph traversal, page checksums, and wire encoding.
Each kernel has a portable scalar counterpart that returns the same
result, so enabling SIMD changes the running time of a query and never
its answer.

The `Makefile` enables `GOEXPERIMENT=simd` by default, whereas plain
`go build` and `go run` leave it disabled and use the scalar code.
Under Go 1.27, a supported CPU executes NEON kernels on arm64 or AVX2
kernels on amd64 whenever the query plan and data layout qualify.

To compare scalar and vectorized builds on the same input (including
final partial vectors) and measure timings on your CPU, run the graph
expansion tests and benchmarks in both modes from the repository root:

```sh
for mode in nosimd simd; do
  GOEXPERIMENT=$mode go test ./graph github.com/thesyncim/vibegraph/graphwalk \
    -run 'TestExpansionTails|TestPacked' -bench '^Benchmark(ShardExpand|GraphPacked)$' \
    -benchmem -count=3
done
```

[Dispatch](#dispatch-and-fallback) · [Vectorized paths](#vectorized-paths) · [Tails and alignment](#tails-and-alignment) · [Testing](#testing-and-verification)

## Dispatch and fallback

Kernels are written in Go with the `simd/archsimd` intrinsics rather
than in assembly. Three conditions decide which version runs:

| Level | Condition | Otherwise |
| --- | --- | --- |
| Build | `GOEXPERIMENT=simd`, `GOARCH` of `arm64` or `amd64`, and, for nearly every kernel, Go 1.27 exactly | The scalar file is compiled in |
| CPU | NEON is assumed on arm64; amd64 tests for AVX2 when the process starts | The scalar function stays selected |
| Input | The length, bit width, and encoding suit the kernel | The scalar loop handles that input |

A binary built with `GOAMD64=v1` remains safe on a processor without
AVX2 because the CPU test precedes every AVX2 call. A few kernels test
for more: page checksums use the arm64 `PMULL` instruction, and on
amd64 `PCLMULQDQ` or AVX-512 `VPCLMULQDQ`, while floating-point column
decoding on amd64 requires AVX-512. Builds with any other Go release use
scalar code for the kernels constrained to Go 1.27.

Assembly files exist only in `internal/cpuwait`, for spin-wait hints,
and `internal/exprjit`, for call trampolines. The
[expression compiler](design/exprjit.md) emits its own NEON and AVX2
machine code and is separate from the kernels described here.

## Vectorized paths

Packed integers store deltas from a per-block frame-of-reference (FOR)
base, while dictionary pages store integer codes; kernel selection
depends on both the encoding and its bit width.

### Query scans

| Path | Eligible queries / ops | Widths / lanes | Fallback |
| --- | --- | --- | --- |
| Packed equality count | Durable unindexed `COUNT(*) WHERE field = val` | Dictionary codes or FOR deltas packed at 7, 8, 10 or 16 bits | Scalar per-leaf or generic executor |
| Packed ordered count | Durable unindexed `COUNT(*) WHERE field < / <= / > / >= int` | FOR deltas packed at 7, 8, 10 or 16 bits | Generic executor if any leaf declines |
| Packed interval count | Durable unindexed `COUNT(*)` with a lower and an upper integer bound on one field | FOR deltas packed at 7, 8, 10 or 16 bits | Generic executor if any leaf declines |
| Packed extrema | Durable unfiltered `MIN`/`MAX` over one FOR integer path | FOR deltas packed at 7, 8, 10 or 16 bits (`UMIN`/`UMAX`, `VPMIN*`/`VPMAX*`) | Generic executor if any leaf declines |
| Batch filter masks | `int64` `=`, `<`, `>` and `float64` `>` over batches of up to 1,024 rows (`query/vec_batch_simd_*_test.go`) | One mask bit per row; NEON packs 8 comparison results per iteration, AVX2 compares 4 lanes at a time | Scalar mask construction |
| Batch arithmetic and sums | `int64` and `float64` columns in the same batches | 8 values per iteration on NEON | Scalar loops |
| Group lookup | Hash aggregation control bytes (`query/swisstable_agg_simd_*.go`) | 16 control bytes per probe | Scalar probe |
| Blocked Bloom insert & batch probe | Join Bloom filter signature insertion and batch probing (`query/join_bloom.go`) | 8 signature words per key (insert); 4-key NEON / 8-key AVX2 batch probe with early exit | Fused scalar insert & probe |

The packed counts and extrema support only the four widths listed. Any
other width falls back to scalar loops or to the generic executor.
Column batches decoded by `internal/columnbatch` have their own unpack,
filter, and integer sum kernels, which accept more widths. Exact decimal
`SUM` and `AVG` are never vectorized.

### Storage and wire formats

| Path | Kernel | Vector threshold |
| --- | --- | --- |
| Page checksum ([`vibekit/pagechecksum`](https://github.com/thesyncim/vibekit/blob/v0.6.0/pagechecksum/pagechecksum.go)) | CRC32C by carry-less multiplication | 256 bytes with `PMULL` or `VPCLMULQDQ`, 128 bytes with AVX and `PCLMULQDQ`; shorter pages use `hash/crc32` |
| Zero padding ([`zerospan`](../pkg/storeio/zerospan/span.go)) | Checks that reserved bytes are zero and measures zero suffixes | 64 bytes on arm64; amd64 uses the scalar 32-byte block |
| Leaf and column codecs (`internal/storeio`) | FOR group unpacking, ALP decoding, `BWV1` byte slices, FSST scanning, dictionary masks, zone maps | Per codec |
| Term leaves and postings (`internal/storeio`, `internal/pgfts`, `internal/tin`) | 128-value bit-packed block decoding, roaring set operations | One full block |
| Column batches (`internal/columnbatch`, `internal/colwire`) | Unpacking, filters, reductions, null bitmaps, JSON escape search | Per kernel |
| Replicated batches (`internal/replication`) | Byte-packed `int64`, `float64`, and `float32` columns | One vector |
| PostgreSQL input and output (`pgwire`, `vibeexpr/pginput`, `internal/pgdump`) | Big-endian integer fields, bytea hexadecimal, bit strings, escape scanning | One vector |
| SQL and JSON scanning (`sql`, `vibeexpr/jsonb`, `internal/textscan`) | Whitespace, identifiers, digits, string ends, escapes | 16 bytes |

`zerospan` replaces the per-package padding loops in the storage and
log decoders. [`All`](../pkg/storeio/zerospan/span.go) accepts an
empty slice and reports whether every byte is zero, and `Trailing`
returns the exact length of the zero suffix by scanning from the end.
Superblocks, sealed containers, checkpoint certificates, Raft log
headers, and segment records use them to reject nonzero reserved bytes.

### Search, sets, and transactions

| Path | Kernel |
| --- | --- |
| Full-text search (`internal/tin`, `corpus/lexstats`) | [ASCII folding and BM25](#full-text-fold-and-bm25-kernels) |
| Dense vectors (`internal/hnsw`, `corpus/deltavec`, `ext`) | L2, inner product, and cosine distance over `float32`, with quantized and RaBitQ code scans in `internal/hnsw` |
| Late interaction (`internal/colbert`) | MaxSim over `float32`, 8-bit, 2-bit, and binary token codes, and token encoding |
| Sparse vectors (`internal/sparsevec`) | Inner product, L2, and norm over sorted index lists |
| Trigram and filter sets (`internal/trgm`, `internal/filterset`) | Sorted-list intersection and bitmap `AND`, `OR`, `ANDNOT`, and population count |
| Range indexes (`internal/rangeidx`) | Point, overlap, containment, and adjacency tests over a block of bounds |
| Dense bitmaps (`internal/bitmap`) | Word-wise `AND`, `ANDNOT`, and `OR` |
| Transaction visibility (`internal/delta`) | Sum of visible `int64` values, 8 rows per iteration |
| Graph traversal (`graph`, `vibegraph/graphwalk`) | [Target extraction, membership, and weight pruning](#graph-adjacency) |
| Linked vector kernels (`vibedb-ext`) | Shared SIMD distance and dot products over borrowed float32 vectors |

## Tails and alignment

Every kernel accepts unaligned input and loads only full vectors that
lie inside the slice. Elements left after the last full vector go to a
narrower vector step or to scalar code, so padding bits never affect a
count and no kernel reads past its input. Kernels that write output
store only within the caller's slice.

Mask kernels keep the same rule at the bit level. The batch filters
assemble one 64-bit word from eight groups of eight comparisons on
arm64, and compute the final partial word one row at a time, leaving the
unused high bits zero.

## Full-text fold and BM25 kernels

ASCII folding processes 32 bytes per iteration as two 16-byte vectors,
then one 16-byte vector, then single bytes. Bytes outside `A` to `Z`,
including every byte of a multi-byte UTF-8 sequence, pass through
unchanged. BM25 scores documents in groups of eight on NEON
(`Float64x2`) and four at a time on AVX2 (`Float64x4`).

Batch size does not change output bits: both folded text and BM25
scores remain bit-for-bit identical across batch sizes because each
lane multiplies and adds separately to match scalar rounding
(`TestBM25WideMatchesScalar` and `TestBM25BatchingIndependent` enforce
this contract). Single-document scoring, including SQL `SCORE()`, uses
scalar `ScoreSingle`.

## Graph adjacency

Two distinct kernels operate during traversal.
[Membership](https://github.com/thesyncim/vibegraph/blob/v0.3.0/graphwalk/packed.go) tests whether a packed
batch already contains the target vertex before enqueuing that layer.
Batches of at least 16 bytes (four IDs) use vectors:
[AVX2](https://github.com/thesyncim/vibegraph/blob/v0.3.0/graphwalk/packed_amd64.go) compares two vectors of
eight IDs, while [NEON](https://github.com/thesyncim/vibegraph/blob/v0.3.0/graphwalk/packed_arm64.go) compares
four vectors of four IDs, and both finish with narrower vectors and
then single IDs.

For live weighted SQL routes, replicated owners group eight edge
weights together so NEON or AVX2 can prune an entire group whose
cheapest leg exceeds the remaining budget once the gateway holds a
candidate path. Equal-cost ties, invalid signed weights, partial
groups, and candidate edges still go through scalar checks; use
`BenchmarkWeightPruning` in `github.com/thesyncim/vibegraph/graphwalk` to compare against
the scalar baseline.

Sealed graph extraction reads directed edges stored as four 32-bit
words each. On arm64, NEON `UZP1` gathers the target word from eight
records per iteration, then from four, in order, and scalar code
handles the final one to three edges. There is no minimum row length:
a row of four edges already uses one vector step. Filtered rows, rows
that return edge details, and other architectures stay scalar. Compare
builds with `TestExpansionTails` and `BenchmarkShardExpand` in
[the graph package](https://github.com/thesyncim/vibegraph/blob/main/graph/targets_test.go); the
[analysis benchmarks](https://github.com/thesyncim/vibegraph/blob/main/graph/analysis_bench_test.go) also cover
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

Parity tests compare each kernel with its scalar counterpart across
lengths, offsets, and boundary values:

| Area | Test |
| --- | --- |
| Zero padding | `TestPaddingParity` in [zerospan](../pkg/storeio/zerospan/span_test.go) |
| Column batches | `TestSIMDVsScalarParity` in [columnbatch](https://github.com/thesyncim/vibecodec/blob/main/columnbatch/simd_codec_test.go) |
| Bitmaps and visible sums | `TestDenseParity` in `internal/bitmap`, `TestVisibleSumParity` in `internal/delta` |
| PostgreSQL input | `TestPGInputSIMDScanMatchesNaive` and `TestByteaVectorParity` in `vibeexpr/pginput` |
| Text folding and BM25 | `TestFoldASCIIWideParityAndZeroAllocs`, `TestBM25WideMatchesScalar` in `internal/tin` |
| Token codes | `TestTokenEncodingScalarParity` in `internal/colbert` |
| Graph targets and membership | `TestExpansionTails` in `graph`, `TestPacked` in `vibegraph/graphwalk` |

`ci.yml` verifies SIMD and scalar parity on amd64 and arm64, and the
[packed-simd workflow](../.github/workflows/packed-simd.yml) runs native
checks on an amd64 runner (requiring AVX2) and on an arm64 runner. Both
workflows repeat the packed-count tests on amd64 with AVX2 disabled.

## Source map

| Area | Source |
| --- | --- |
| Packed pages | [Codecs](../pkg/storeio/compact_stream_alias.go) (`vibecodec/compactstream`) and [filter dispatch](../pkg/storeio/primary_graph_unified_filter.go) |
| Checksums and padding | [NEON CRC32C](https://github.com/thesyncim/vibekit/blob/v0.6.0/pagechecksum/pagechecksum_simd_arm64.go), [AVX CRC32C](https://github.com/thesyncim/vibekit/blob/v0.6.0/pagechecksum/pagechecksum_simd_amd64.go), [zerospan](../pkg/storeio/zerospan/) |
| Batch filters | [NEON masks](../query/vec_batch_simd_arm64_test.go), [AVX2 masks](../query/vec_batch_simd_amd64_test.go), and [tests](../query/vec_filter_pack_test.go) |
| Join filters | [Blocked Bloom insert](../query/join_bloom.go) |
| Text retrieval | [ASCII folding](https://github.com/thesyncim/vibetin/blob/main/tin/fold_wide.go), [batch scores](https://github.com/thesyncim/vibetin/blob/main/tin/bm25_wide.go) and [scalar scores](https://github.com/thesyncim/vibetin/blob/main/tin/bm25.go) |
| Graph traversal | [Target extraction](https://github.com/thesyncim/vibegraph/blob/main/graph/targets_arm64.go) and [membership](https://github.com/thesyncim/vibegraph/blob/v0.3.0/graphwalk/packed.go) |
| Vectors | [HNSW distances](https://github.com/thesyncim/vibevec/blob/main/hnsw/distance_arm64.go), [MaxSim](https://github.com/thesyncim/vibevec/blob/main/colbert/maxsim_arm64.go), and [bitmaps](https://github.com/thesyncim/vibekit/blob/main/bitmap/dense_arm64.go) |
| Native performance checks | [AVX2 extrema script](../scripts/bench/run-packed-extrema-avx2.sh) |
