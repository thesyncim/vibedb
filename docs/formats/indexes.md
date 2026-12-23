# Index formats

[Documentation](../README.md) / [Formats](README.md) / Indexes

How are learned primary-key routers, flat single-layer vector graphs, and
Block-Max WAND full-text posting indexes laid out and validated? This document
specifies the byte layouts verified at revision `d3c96e218`.

## Contents

- [`VLI2` multi-level PGM learned index](#vli2-multi-level-pgm-learned-index)
- [`RS01` (`RS1`) single-pass RadixSpline learned index](#rs01-rs1-single-pass-radixspline-learned-index)
- [`VRB1` 64-bit banded Ribbon semi-join filter](#vrb1-64-bit-banded-ribbon-semi-join-filter)
- [`SRF1` SuRF fast succinct trie range filter](#srf1-surf-fast-succinct-trie-range-filter)
- [`DRF1` dyadic Rosetta range filter](#drf1-dyadic-rosetta-range-filter)
- [`HLC1` Hilbert 2D/3D leaf directory](#hlc1-hilbert-2d3d-leaf-directory)
- [`HK1` exponential-decay HeavyKeeper Top-K sketch](#hk1-exponential-decay-heavykeeper-top-k-sketch)
- [`VVR1` Vamana + RaBitQ-ex vector graph](#vvr1-vamana--rabitq-ex-vector-graph)
- [`PGB1` and `BP1S` BP128 Block-Max WAND full-text index](#pgb1-and-bp1s-bp128-block-max-wand-full-text-index)

---

## `VLI2` multi-level PGM learned index

Authoritative source: [`internal/storeio/vli2_pgm_index.go`](../../internal/storeio/vli2_pgm_index.go).

`VLI2` encodes a multi-level Piecewise Geometric Model (PGM) index over sorted
non-decreasing `uint64` or signed `int64` keys (mapped bijectively via
`uint64(k) ^ (1<<63)` so signed order equals unsigned order). Each level
guarantees predictions fall within `±epsilon` positions of the true lower bound.

### Header (40 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VLI2"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `keyKind`: `0=uint64`, `1=int64` |
| 6 | 1 | `u8` | Reserved (must be `0`) |
| 7 | 1 | `u8` | `numLevels` (`0` iff `numKeys == 0`; else in `[1, 64]`) |
| 8 | 4 | `u32` | `epsilon` in `[1, 1<<20]` (`VLI2DefaultEpsilon = 16`) |
| 12 | 4 | `u32` | `totalSegs` (`0` iff `numKeys == 0`) |
| 16 | 8 | `u64` | `numKeys` |
| 24 | 8 | `u64` | `minKey` (ordered `uint64`; `<= maxKey` when `numKeys > 0`) |
| 32 | 8 | `u64` | `maxKey` (ordered `uint64`) |

### Body and trailer

1. **Level offset table** (`(numLevels + 1) * 4` bytes, LE `u32`):
   - `offs[0] == 0`, strictly ascending, `offs[numLevels] == totalSegs`.
   - Note: an empty index (`numKeys == 0`, `numLevels == 0`) still writes the
     single `offs[0] = 0` entry (total size `40 + 4 + 4 = 48` bytes).
2. **Segment array** (`totalSegs * 24` bytes, little-endian):
   - `[0, 8)` `key: u64` (strictly ascending within each level)
   - `[8, 16)` `slope: f64` (finite and `>= 0`)
   - `[16, 24)` `intercept: i64` (bounded in `[-epsilon - 4, numKeys + epsilon + 4]`)
   - Prediction formula: `intercept + round(float64(k - key) * slope)` for `k > key`.
3. **Trailer** (4 bytes, LE): Castagnoli CRC32C over `[0, len-4)`.

### Fail-closed invariants

`OpenVLI2ViewInto` computes `wantLen` with `uint64` arithmetic:
`40 + uint64(numLevels+1)*4 + uint64(totalSegs)*24 + 4`, verifies exact length,
checks full Castagnoli CRC32C before trusting any offset, and validates every
level offset and segment invariant (key monotonicity, finite non-negative slope,
bounded intercept). Construction stops adding upper levels once the top level
has `<= 16` segments (`vli2TopLinearThreshold = 16`).

---

## `RS01` (`RS1`) single-pass RadixSpline learned index

Authoritative source: [`query/sota_radix_spline_index.go`](../../query/sota_radix_spline_index.go).

The serialized magic bytes are ASCII **`"RS01"`** (`0x31305352` LE). `RS1`
combines a flat radix lookup table with exact 128-bit integer streaming spline
knots guaranteeing `lower_bound(keys, key)` falls within `±epsilon`.

### Header (40 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"RS01"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `keyKind`: `0=uint64`, `1=int64` (sign-bit flipped) |
| 6 | 1 | `u8` | `radixBits` in `[1, 16]` (`RadixSplineDefaultBits = 16`) |
| 7 | 1 | `u8` | `radixShift` in `[0, 64]` |
| 8 | 4 | `u32` | `epsilon` in `[1, 1<<20]` (`RadixSplineDefaultEpsilon = 32`) |
| 12 | 4 | `u32` | `splineCount` (`0` iff `numKeys == 0`) |
| 16 | 8 | `u64` | `numKeys` |
| 24 | 8 | `u64` | `minKey` (`<= maxKey` when `numKeys > 0`) |
| 32 | 8 | `u64` | `maxKey` |

### Body and trailer

1. **Radix table** (`((1 << radixBits) + 1) * 4` bytes, LE `u32`):
   - `radix[0] == 0`, non-decreasing, bounded by `splineCount - 1`, final entry equals `splineCount - 1`.
2. **Spline knots** (`splineCount * 16` bytes, LE):
   - `[0, 8)` `key: u64` (strictly ascending; first equals `minKey`, last equals `maxKey`).
   - `[8, 16)` `pos: u64` (non-decreasing, `<= numKeys`).
3. **Trailer** (4 B LE): Castagnoli CRC32C over `[0, len-4)`.

`OpenRadixSplineInto` verifies exact `uint64` length, CRC32C before touching
tables, radix monotonicity, and knot ordering with zero allocations.

---

## `VRB1` 64-bit banded Ribbon semi-join filter

Authoritative source: [`query/sota_ribbon_semijoin_filter.go`](../../query/sota_ribbon_semijoin_filter.go).

Bit-sliced 64-bit GF(2) banded linear-system filter for semi-join pushdown,
`IN (...)` pruning, and broadcast predicates (`fpBits` in `[1, 16]`, default
`8` for FPR `2^-8`).

### Header (24 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VRB1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `fpBits` in `[1, 16]` |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `seed` |
| 16 | 4 | `u32` | `numKeys` |
| 20 | 4 | `u32` | `numSlots` (`<= 1<<28`; `0` iff `numKeys == 0`, else `>= numKeys`) |

Payload: `numBlocks * fpBits * 8` bytes (LE `u64` words, where
`numBlocks = ceil(numSlots / 64)` when `numSlots > 0`, else `0`).
Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`.
In memory, `UnmarshalRibbonFilterInto` appends one zero guard block of
`fpBits` words so branchless probes avoid end-of-slice bounds branches.

---

## `SRF1` SuRF fast succinct trie range filter

Authoritative source: [`internal/storeio/surf_filter.go`](../../internal/storeio/surf_filter.go).

Encodes sorted unique byte keys as an upper LOUDS-Dense level stack and lower
LOUDS-Sparse level stack with optional hash or order-preserving real suffixes.

### Header (48 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"SRF1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `suffixType`: `0=SuRFSuffixNone`, `1=SuRFSuffixHash`, `2=SuRFSuffixReal` |
| 6 | 1 | `u8` | `suffixBits` (`0` for None; `[1, 16]` for Hash/Real) |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `keyCount` |
| 12 | 4 | `u32` | `denseLevels` |
| 16 | 4 | `u32` | `denseNodes` (`> 0` iff `denseLevels > 0`) |
| 20 | 4 | `u32` | `sparseNodes` |
| 24 | 4 | `u32` | `sparseEdges` |
| 28 | 4 | `u32` | `densePrefixLeaves` (`<= denseLeaves`) |
| 32 | 4 | `u32` | `denseLeaves` (`<= totalLeaves`) |
| 36 | 4 | `u32` | `sparsePrefixLeaves` (`<= totalLeaves - denseLeaves`) |
| 40 | 4 | `u32` | `totalLeaves` |
| 44 | 4 | `u32` | `sparseChildBase` (`<= sparseNodes`) |

Payload order (contiguous):
`dLabels`, `dLabelsRank`, `dChild`, `dChildRank`, `dPrefix`, `dPrefixRank`,
`sLabels`, `sLOUDS`, `sLOUDSRank`, `sLOUDSStart`, `sChild`, `sChildRank`,
`sPrefix`, `sPrefixRank`, `suffixes` (`ceil(totalLeaves * suffixBits / 8)` B).
Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`.
`OpenSuRFFilterInto` bounds total size (`<= 256 MiB`), guards `denseNodes * 256`,
verifies exact `uint64` length and CRC32C, and checks exact popcounts of
`sLOUDS == sparseNodes` (when `sparseEdges > 0`), `dPrefix == densePrefixLeaves`,
and `sPrefix == sparsePrefixLeaves`.

---

## `DRF1` dyadic Rosetta range filter

Authoritative source: [`internal/storeio/rosetta_filter.go`](../../internal/storeio/rosetta_filter.go).

`DRF1` builds a hierarchy of byte-aligned Bloom filters over right-shifted
dyadic prefixes of sorted `uint64` (or sign-bit-flipped `int64`) keys.

### Header (40 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"DRF1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 1 | `u8` | `levelCount` in `[0, 64]` (must equal `popcount(levelMask)`; `0` when `keyCount <= 1`) |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `keyCount` |
| 12 | 4 | `u32` | `payloadLen` (sum of Bloom byte lengths) |
| 16 | 8 | `u64` | `minKey` (`<= maxKey` when `keyCount > 0`) |
| 24 | 8 | `u64` | `maxKey` |
| 32 | 8 | `u64` | `levelMask` (bit `s` set iff dyadic shift `s` is active) |

### Directory (16 bytes per level, strictly ascending `shift`)

| Entry offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 1 | `u8` | `shift` in `[0, 63]` |
| 1 | 1 | `u8` | `hashes` in `[1, 12]` (`rosettaMaxHashFuncs`) |
| 2 | 2 | `byte[2]` | Reserved (must be `0`) |
| 4 | 4 | `u32` | `bitOff` (contiguous byte offset into payload) |
| 8 | 4 | `u32` | `bitCount` (`>= 8` and multiple of `8`) |
| 12 | 4 | `u32` | `distinct` (`> 0`) |

Payload holds the concatenated Bloom bit arrays; trailing 4-byte LE Castagnoli
CRC32C covers `[0, len-4)`. Total size is capped at `rosettaMaxFileBytes = 256 MiB`.

---

## `HLC1` Hilbert 2D/3D leaf directory

Authoritative source: [`internal/storeio/hilbert_cluster.go`](../../internal/storeio/hilbert_cluster.go).

`HLC1` serializes sorted, disjoint 2D (`32x2 -> u64`) or 3D (`21x3 -> u64`,
matching `VZM2` bit-for-bit) Hilbert curve leaf intervals `[Lo, Hi]`.

### Header (24 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"HLC1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `dims`: `2` or `3` |
| 6 | 2 | `byte[2]` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `leafCount` (`<= MaxUint32 / 16`) |
| 12 | 4 | `u32` | Reserved (must be `0`) |
| 16 | 4 | `u32` | `payLen` (must equal `leafCount * 16`) |
| 20 | 4 | `u32` | Castagnoli CRC32C over payload `[24, len)` |

Payload: `leafCount` entries of `{Lo: u64 LE, Hi: u64 LE}` (`Lo <= Hi`, and
`Lo > prev.Hi` strictly disjoint and sorted).

---

## `HK1` exponential-decay HeavyKeeper Top-K sketch

Authoritative source: [`query/heavy_keeper.go`](../../query/heavy_keeper.go).

The 4-byte header magic is **`'H', 'K', '1', 0x01`** (`0x01314b48` LE).
`HeavyKeeper` uses a pure-integer fixed-point decay table (default
`25/27 = 1/1.08`, zero `math.Pow`), a flat `depth * width` bucket matrix, and
a bounded Top-K min-heap.

### Header (40 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | bytes | Magic `'H', 'K', '1', 0x01` (`0x01314b48` LE) |
| 4 | 2 | `u16` | `depth` in `[1, 8]` (default `2`) |
| 6 | 2 | `u16` | `flags` (must be `0`) |
| 8 | 4 | `u32` | `width` (power of 2 in `[16, 65536]`, default `256`) |
| 12 | 4 | `u32` | `topK` in `[1, 4096]` (default `32`) |
| 16 | 4 | `u32` | `heapLen` in `[0, topK]` |
| 20 | 4 | `u32` | `decayNum` (`> 0` and `< decayDen`, default `25`) |
| 24 | 4 | `u32` | `decayDen` (default `27`) |
| 28 | 4 | `u32` | Reserved (must be `0`) |
| 32 | 8 | `u64` | `seed` |

### Body and trailer

1. **Bucket matrix** (`depth * width * 8` bytes, LE): `{fp: u32, count: i32}`
   (`count >= 0`; `fp == 0` iff `count == 0`).
2. **Heap entries** (`heapLen * 16` bytes, LE): `{key: u64, count: i32 > 0, pad: u32 = 0}`.
3. **Trailer** (4 B LE): Castagnoli CRC32C over `[0, len-4)`.

---

## `VVR1` Vamana + RaBitQ-ex vector graph

Authoritative source: [`internal/hnsw/vamana_rabitq_flat.go`](../../internal/hnsw/vamana_rabitq_flat.go).

`VVR1` stores a flat, single-layer Vamana graph paired with inline 4-bit (or
2-bit) RaBitQ-ex 16-vector FastScan quantization blocks in pointer-free slabs.

### Header (56 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VVR1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `metric` (valid `hnsw.Metric`: Cosine, L2, or InnerProduct) |
| 6 | 1 | `u8` | `bits`: `2` or `4` (default `4`) |
| 7 | 1 | `u8` | `flags`: bit `0` (`vvr1FlagHasCentroid = 1`); bits `1..7` must be `0` |
| 8 | 4 | `u32` | `dim` in `[1, 65536]` (`maxAllowedDim`) |
| 12 | 4 | `u32` | `maxDegree` (`R`) in `[1, 255]` (default `32`) |
| 16 | 4 | `u32` | `count` (number of vectors) |
| 20 | 4 | `u32` | `entryPoint` (`0` if `count == 0`; else `< count`) |
| 24 | 4 | `u32` | `byteGroups` (must match `rabitqExGeometry(dim, bits)`) |
| 28 | 4 | `u32` | Reserved (must be `0`) |
| 32 | 8 | `u64` | `seed` (must be non-zero) |
| 40 | 4 | `f32` | `alpha` (DiskANN RobustPrune multiplier; finite and `>= 1.0`, default `1.2`) |
| 44 | 4 | `u32` | `rbqLen` (`centBytes + blkBytes + metaBytes`) |
| 48 | 4 | `u32` | Reserved (must be `0`) |
| 52 | 4 | `u32` | Castagnoli CRC32C over `hdr[0:52] ∥ payload[56:]` |

### Payload layout

1. **Degrees slab** (`degPad = (count + 3) &^ 3` bytes):
   - One `u8` out-degree per vector (`<= maxDegree`).
   - Trailing padding bytes `[count, degPad)` must be `0`.
2. **Adjacency slab** (`count * maxDegree * 4` bytes, LE `u32`):
   - Dense row-major slots; active neighbor IDs `[0, deg)` must satisfy `nid < count`.
3. **Optional centroid** (`dim * 4` bytes, LE `f32`): present iff `flags & 1 != 0`.
4. **RaBitQ-ex FastScan blocks** (`ceil(count / 16) * byteGroups * 16` bytes):
   - Interleaved 16-vector LUT FastScan blocks.
5. **Per-vector metadata** (`count * rabitqExMetaFloats * 4` bytes, LE `f32`):
   - `(factor, normSq, rawNorm)` per vector (`rabitqExMetaFloats = 3` floats = 12 B/vector).

### Fail-closed validation

`OpenVamanaRaBitQZeroCopy` performs overflow-safe `uint64` arithmetic for every
section (`degPad`, `adjBytes`, `blkBytes`, `metaBytes`, `rbqBytes`, `total`),
verifies exact equality with `len(src) - 56`, verifies CRC32C over
`hdr[0:52] ∥ payload[56:]`, checks zero degree padding, and checks every active
vector's degree (`<= maxDegree`) and every active neighbor ID (`< count`) so
`SearchInto` cannot read out of bounds even on a forged CRC buffer.

---

## `PGB1` and `BP1S` BP128 Block-Max WAND full-text index

Authoritative sources: [`internal/pgfts/bm25_bp128.go`](../../internal/pgfts/bm25_bp128.go),
[`internal/pgfts/bm25_bmw_wand.go`](../../internal/pgfts/bm25_bmw_wand.go),
[`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go).

### `PGB1` inverted index header (36 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"PGB1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `cfg` (`pgfts.Config`, `<= ConfigPortuguese`) |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `numDocs` |
| 12 | 4 | `u32` | `numTerms` (`< MaxUint32`) |
| 16 | 4 | `u32` | `numBlocks` |
| 20 | 4 | `u32` | `termDataLen` |
| 24 | 4 | `u32` | `postingsLen` |
| 28 | 4 | `u32` | `totalDocLen` |
| 32 | 4 | `u32` | Castagnoli CRC32C over payload `[36, len)` |

### `PGB1` payload tables (contiguous, little-endian)

1. `docLens[numDocs]` (`u32` each).
2. `termOffs[numTerms + 1]` (`u32`, monotonic, `offs[0] == 0`, `offs[numTerms] == termDataLen`).
3. `termData[termDataLen]` (terms must be strictly lexicographically ascending).
4. `termBlockOffs[numTerms + 1]` (`u32`, monotonic, `offs[0] == 0`, `offs[numTerms] == numBlocks`).
5. `termDF[numTerms]` (`u32`, exact document frequency per term).
6. `blockMeta[numBlocks]` (16 bytes each):
   - `[0, 4)` `lastDocID: u32`
   - `[4, 8)` `dataOff: u32`
   - `[8, 10)` `maxTF: u16`
   - `[10, 12)` `minDocLen: u16`
   - `[12]` `count: u8` (`1..128`)
   - `[13]` `docBits: u8` (`0..32`; delta-1 docID bit width)
   - `[14]` `tfBits: u8` (`0..32`; `tf-1` bit width; `0` bytes when every `tf == 1`)
   - `[15]` reserved (`0`)
7. `postings[postingsLen]`: concatenated BP128 bit-packed blocks (up to `128` docs/block).

`BP128BMWIndex` ([`bm25_bmw_wand.go`](../../internal/pgfts/bm25_bmw_wand.go))
is an in-memory overlay derived from an immutable `BP128Index`. It adds:
- `blockMaxQ[numBlocks]` (`u8`, 1 byte per 128-doc block): conservative quantized
  BM25 upper bound so no posting score in any block exceeds its bound.
- `termMaxSc[numTerms]` (`f64`): exact per-term maximum BM25 upper bound.

### `BP1S` durable sidecar envelope (36 bytes, little-endian)

Persisted at `<tableFile>.bp128.<sha256(fieldPath)[:6] hex>` via temp file,
`fsync`, and atomic rename:

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"BP1S"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `cfg` (`pgfts.Config`) |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `generation` (durable table snapshot generation) |
| 16 | 4 | `u32` | `numDocs` |
| 20 | 4 | `u32` | `keyArenaLen` |
| 24 | 4 | `u32` | `pgb1Len` |
| 28 | 4 | `u32` | `fieldPathLen` |
| 32 | 4 | `u32` | Castagnoli CRC32C over payload `[36, len)` |

Payload order: `fieldPath[fieldPathLen]`, `keyOffs[(numDocs+1)*4]` (monotonic,
`[0]==0`, `[numDocs]==keyArenaLen`), `keyArena[keyArenaLen]`, `pgb1[pgb1Len]`.
`DecodeBP128TableIndex` verifies exact length using `uint64` arithmetic,
CRC32C, `fieldPath`, `cfg`, monotonic key offsets, and cross-checks
`pgb1Idx.NumDocs() == numDocs && pgb1Idx.Config() == cfg`.
