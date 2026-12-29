# Chapter 3: Index Access Methods, Postings, Vector, Full-Text, Graph, and Learned Indexes

[Documentation](../README.md) / [Internals and Formats](README.md)

This chapter specifies the on-disk byte layouts, in-memory representations,
validation invariants, checksum rules, concurrency contracts, and failure
modes of VibeDB's live index access methods verified at repository revision
`fbc9715d1`.

Every serialized format described here is an **unstable development format**:
incompatible changes may reuse version `1` without backwards compatibility.
Decoders always fail closed on wrong magic bytes, unsupported versions,
non-zero reserved bytes or unknown flag bits, integer overflow in section
sizing, trailing bytes, ordering/cardinality violations, and checksum
mismatches.

Cross-references to sibling chapters remain file-level:
[Storage leaves and sidecar bundle](storage-leaves.md),
[WAL and durability](wal-and-durability.md),
[Distributed and replication](distributed-and-replication.md), and
[Wire protocols](wire-protocols.md).

---

## 3.1 Index Access Method Matrix and Common Conventions

Like PostgreSQL's pluggable index access methods (B-Tree, GIN, GiST, BRIN),
VibeDB dispatches each predicate class to a specialized, cache-conscious index
structure. Unlike PostgreSQL heap-TID indexes, VibeDB's durable exact indexes
store **stable-slot liveness-masked tile postings**, while specialized vector,
full-text, trigram, range, and graph indexes attach as snapshot-generation-pinned
sidecars.

| Access Method / Structure | Magic / Container | Predicates Accelerated | Residency | Mutation / Sidecar Model |
| --- | --- | --- | --- | --- |
| Ordered-primary exact term leaf | `VJTL` / `VJDS` | `=`, compound equality, range, `ORDER BY` over scalar JSON paths | Resident leaf slice + durable page/pack | Copy-on-write per epoch; O(dirty leaves) checkpoint fold |
| Primary exact leaf pack | `VXP1` | Envelopes 1+ `VJTL`/`VJDS` leaves in one `<= 64 KiB` page | Durable page payload (raw or LZ4) | Replaced when pack has zero live members |
| Hybrid roaring postings | `VRP1` | `AND`, `OR`, `AND NOT`, cardinality, docID scans | Zero-copy `noscan` buffer | Immutable; reused inside `BSI1` and sidecars |
| Adaptive in-RAM posting set | *(in-memory)* | Secondary exact posting algebra over `uint32` docIDs | Heap `ExactPostingSet` (Array/Run/Bitset) | Caller-mutated; concurrent reads when immutable |
| Multi-level PGM learned index | `VLI2` | Lower-bound / range routing on sorted `uint64`/`int64` keys | Zero-copy `noscan` buffer | Immutable per build; rebuilt on container write |
| Learned-CDF leaf directory | `LCI1` | O(1) fence routing on monotone leaf keys (`<= 64` dynamic splits) | Cached in `leafDirLCI` per router generation | Bounded 64-entry delta buffer; synchronous `Rebuild` |
| Binary Fuse filter (8/16-bit) | `BFF1` | Point-membership pruning (0% false negatives) | Immutable `noscan` slice | Rebuilt on write; safe for concurrent `Contains` |
| Elias-Fano monotone sequence | `EF01` | Compressed sorted `uint64` postings, `At`, `NextGEQ` | Immutable `noscan` slices | Rebuilt on write; concurrent read-only queries |
| Roaring trigram index (compact) | `TRG1` | Substring `LIKE '%...%'` over byte slices | `bitmap.Arena` + open-addressed `uint32` table | Immutable; concurrent reads with distinct scratch |
| Slab-indexed ART | *(in-memory)* | Exact `[]byte -> uint64` dictionary/index lookup | Pointer-free tagged-`uint32` slabs | Single-writer; zero GC pointer scanning |
| Flat Vamana + RaBitQ-ex graph | `VVR1` | Approximate KNN & ACORN 2-hop filtered vector search | Zero-copy `noscan` slabs + `VVRMAP01` map | Rebuilt when dirty; atomic sidecar write |
| HNSW dense vector graph | `VHNSW001` / `VHNSW002` | Exact/SQ8/SQ4 KNN vector search | Mutable `.vhnsw` or 64 KiB-aligned mmap v2 | Dirty threshold flush (`256` ops) + `VHMAP001` map |
| RaBitQ / IVF-RaBitQ quantizers | `RBQ1`, `RBQ2`, `IVR1`, `IRX1` | 1/2/4-bit residual FastScan KNN candidate generation | Pointer-free slabs; `IRX1` embeds `RBQ2` lists | Atomic save; `RBQ2` uses 16-vector LUT FastScan |
| ColBERT multi-vector index | `VCOLB001` / `VCOLB002` | Late-interaction MaxSim token scoring | Mutable `.vcolb` or 64 KiB-aligned mmap v2 | Atomic save; SHA-256 + CRC32C verified |
| Sparse vector index | `VSPV0001` / `VSPV002\x00` | Weighted inner-product / BP128 WAND sparse retrieval | Mutable `.vspv` or 64 KiB-aligned mmap v2 | Atomic save + `VSMAP001` map |
| PostgreSQL FTS BP128 index | `PGB1` / `BP1S` | `tsvector @@ tsquery` and exact BM25 / Block-Max WAND top-K | Immutable `noscan` sidecar | `<tableFile>.bp128.<sha256[:6]>` pinned to generation |
| `tin` full-text engine | `tinF`, `tinG`, `tinI`, `tinS`, `tinD`, `tinC` | BM25, phrase, positional, and distributed scatter-gather FTS | Streaming `io.ReaderAt` (`tinF`) or RAM (`Index`) | Immutable sealed segments + wire formats |
| Trigram sidecar (durable) | `VTRGM001` / `VTRGMEND` | `LIKE` / `ILIKE` / regex trigram prefiltering | `.vtrgm` file + `VTMAP001` map | Atomic save; CRC32C verified |
| Range & exclusion sidecar | `VRNG0001` / `VRNGEND1` | Interval overlap / `EXCLUDE` / `daterange` scans | `.vrng` file + `VRMAP001` (v1/v2) map | Atomic save; dual header+footer CRC32C |
| Bidirectional property graph | `VGRAPH01` (v1/v2), `BFS1` | Temporal CSR traversal, hyperedges, BFS streaming | 64 KiB-aligned mmap (`MADV_RANDOM`/`SEQUENTIAL`) | Immutable sealed image; `BFS1` RPC frame |
| Column stats & BSI sidecars | `VST1`, `BSI1`, `VBD1` | Cardinality, histograms, MCVs, bit-sliced OLAP predicates | Zero-copy `noscan` views inside `VSB1` | Snapshot-pinned; compressed-domain bitmap algebra |

### 3.1.1 Byte Order, Checksums, and Pointer-Free Views

- **Endianness:** All multi-byte integers and IEEE-754 floats are
  **little-endian** unless explicitly marked big-endian (such as
  prefix-truncated key comparison buffers).
- **CRC32C:** All CRC32C fields use the Castagnoli polynomial via the shared
  table in `internal/crc32c` (`crc32.Castagnoli`, reflected). `storeio.PageChecksum`
  computes this checksum. Exact coverage varies by format — some place CRC32C
  in the header (covering `[0, crcOff) ∥ [crcOff+4, end)` or payload only) and
  others append a 4-byte trailer over `[0, len-4)`. Every table below states
  the exact coverage range.
- **Pointer-free (`noscan`) views:** Zero-copy view types (`VLI2View`,
  `RoaringView`, `BSIView`, `DictBSIView`, `VCS1StatsView`, `VamanaRaBitQ`
  zero-copy mode, `SealedIndexV2`) store only slice headers, offsets, and
  scalar values so Go's GC performs zero pointer scanning over raw buffers.
- **Memory safety:** Callers owning a borrowed buffer (`raw`, `encoded`, or
  `MmapRegion`) must keep it immutable and live for the entire lifetime of any
  derived view.

### 3.1.2 Shared `SealedV2` 64 KiB-Aligned Container (`VHNSW002`, `VCOLB002`, `VSPV002`)

`internal/storeio/sealed_mmap.go` (removed) previously provided a read-only
mmap container shared by `VHNSW002`, `VCOLB002`, and `VSPV002`. Every non-empty
section and the header page were aligned to `SectionAlign = 65536` (64 KiB),
matching 4 KiB Linux, 16 KiB Apple Silicon, 64 KiB Linux/ARM64 pages, and
Windows 64 KiB `MapViewOfFile` granularity.

```text
+-------------------------------------------------------------------+
| Page 0 (64 KiB aligned):                                          |
|   [0..128)   SealedHeaderV2 (magic, ver=2, flags, counts, SHA256) |
|   [128..)    SealedSectionDesc[SectionCount] (32 B each, <= 64)   |
|   [...]      Format-specific fixed metadata struct (48 or 64 B)   |
+-------------------------------------------------------------------+
| Section 1..N (each starts at a 64 KiB boundary, CRC32C verified)  |
+-------------------------------------------------------------------+
```

**`SealedHeaderV2` (128 bytes, little-endian, compile-time asserted for 32/64-bit):**

| Offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 8 | ASCII/bytes | `Magic` (`VHNSW002`, `VCOLB002`, or `VSPV002\x00`) |
| 8 | 4 | `u32` | `Version` (`SealedContainerVersion = 2`) |
| 12 | 4 | `u32` | `Flags` |
| 16 | 4 | `u32` | `SectionAlign` (`65536`) |
| 20 | 4 | `u32` | `SectionCount` (`<= MaxSealedSections = 64`) |
| 24 | 8 | `u64` | `Generation` |
| 32 | 4 | `u32` | `OrdinalCount` |
| 36 | 4 | `u32` | `TierACount` |
| 40 | 8 | `u64` | `FileSize` |
| 48 | 4 | `u32` | `MetaSize` |
| 52 | 4 | `u32` | `HeaderCRC32C` |
| 56 | 8 | `u64` | `Reserved0` |
| 64 | 32 | `byte[32]` | `FileSHA256` |
| 96 | 32 | `byte[32]` | `Reserved1` |

Each `SealedSectionDesc` (32 bytes, LE) holds `ID: u32`, `Flags: u32`,
`Offset: u64`, `Length: u64`, `CRC32C: u32`, `ElemSize: u32`. Typed views use
`SealedScalar` (fixed-width numeric scalars) or `SealedRecord` (compile-time
size/offset-asserted structs with runtime reflection verifying zero Go
pointers). `MmapRegion` pins in-flight readers with `pinClosedBit = 1 << 62`
and recovers mapped I/O faults as `ErrMappedFault` via `debug.SetPanicOnFault`.
Big-endian hosts fail closed with `ErrSealedEndianUnsupported`.

### 3.1.3 Shared Sidecar ID-Map Format (`VHMAP001`, `VSMAP001`, `VFMAP001`, `VTMAP001`, `VRMAP001`)

SQL driver sidecars map dense 1-based internal `docID` ordinals back to table
primary keys using `sql/driver/sidecar_map.go` and
`sql/driver/sidecar_vector_map.go`.

| Sidecar Magic | Owner | Header Version |
| --- | --- | --- |
| `VHMAP001` | HNSW vector index (`sql/driver/hnsw_index.go`) | `1` |
| `VSMAP001` | Sparse vector index (`sql/driver/sparsevec_index.go`) | `1` |
| `VFMAP001` | PostgreSQL FTS index (`sql/driver/pgfts_index.go`) | `1` |
| `VTMAP001` | Trigram index (`sql/driver/trgm_index.go`) | `1` |
| `VRMAP001` | Range / exclusion index (`sql/driver/range_index.go`, `range_exclude.go`) | `1` (global) / `2` (partitioned) |

Header (32 bytes, LE): `magic[8]`, `version: u32`, `tableGen: u64`,
`nextDocID: u64`, `entryCount: u32`. Each live entry stores `docID: u64`,
`keyLen: u32`, `key[keyLen]` (v2 appends a length-prefixed partition key). A
trailing 32-byte **SHA-256** digest covers `[0, len-32)`. `nextDocID` is
bounded at `1 << 28` on load. A separate minimal `VVRMAP01` map (8 B magic +
4 B `count: u32` + `count * u64` docIDs + 4 B trailing CRC32C) is used for
`VVR1` flat Vamana indexes (`sql/driver/hnsw_persist.go`).

---

## 3.2 Exact Secondary Indexes, Term Leaves, Packs, and Roaring Postings

### 3.2.1 Extraction Plan and Epoch Residency

Durable exact indexes on ordered-primary tables are compiled once into an
immutable `ExactIndexPlan` (alias for `exacttrie.Plan` in
`github.com/thesyncim/vibetin/exacttrie`, adapted in
`store/durable/exact_index_trie.go`):

- Tracks up to `MaxExactTrieCols = 64` unique leaf JSON paths (exact 1:1 with a
  `uint64` dirty-column bitmask) and rejects JSON pointer nesting deeper than
  `MaxExactTrieDepth = 32`.
- Stores a flat prefix trie (`trieNode`, `trieEdge`, optional power-of-two
  `edgeHash`) plus a shared-prefix canonical-term DAG (`dagNode`). When every
  indexed path is a single-segment top-level key (`IsFlatOnly()`), typed columns
  (`ExactTypedColumn`) encode terms without parsing JSON.
- Safe for concurrent use across writers and readers once built; each caller
  supplies its own scratch buffers (`ExactExtractScratch`, `ExactTermScratch`).

Committed exact indexes are represented in memory as `primaryExactResident`
(`store/durable/store_file_primary_exact.go`): an ordered slice of
`primaryExactLeaf` records produced by a deterministic content-defined cutter.
Untouched leaves are shared by reference across epochs, keeping checkpoint
folds **O(dirty leaves)**. Probes binary-search `(firstKey, firstTile)` via
`primaryExactLeafAt`; giant terms spanning multiple leaves share `firstKey`
and ascend by `firstTile` (`piece == true`).

Before growing caller mask buffers or an `IndexWorkspace`, planners query
`Snapshot.IndexProbeMemoryBound` (`store/durable/store_file_index_bound.go`),
which derives a conservative retained-capacity bound from catalog geometry
without reading index pages or allocating.

### 3.2.2 `VJTL` Exact-Term Index Leaf

Authoritative sources: [`internal/storeio/index_term_leaf.go`](../../pkg/storeio/index_term_leaf.go),
[`vibetin/termleaf/leaf.go`](https://github.com/thesyncim/vibetin/blob/v0.3.0/termleaf/leaf.go).

`VJTL` encodes sorted canonical scalar tuples and their live-slot tile
postings within a hard 16-bit offset ceiling (`IndexTermLeafMaxBytes = 65535`).
Restart-front coding resets every `IndexTermLeafRestartInterval = 8` terms.

**Header (32 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VJTL"` (`0x4c544a56` LE) |
| 4 | 1 | `u8` | `version` (`DevelopmentFormatVersion`) |
| 5 | 1 | `u8` | `restartInterval` (must equal `8`) |
| 6 | 2 | `u16` | `flags` (only bits in `indexTermLeafKnownFlags = 31` allowed) |
| 8 | 4 | `u32` | `totalBytes` (must equal `len(encoded)`, `<= 65535`) |
| 12 | 2 | `u16` | `termCount` (`> 0`) |
| 14 | 2 | `u16` | `postingCount` (`>= termCount`) |
| 16 | 2 | `u16` | `descriptorAt` (must equal `32`) |
| 18 | 2 | `u16` | `keyAt` (`== equalityAt + equalitySlots * 2`) |
| 20 | 2 | `u16` | `postingAt` (`>= keyAt`) |
| 22 | 2 | `u16` | `dictionaryAt` (`>= postingAt`) |
| 24 | 2 | `u16` | `dictionaryN` |
| 26 | 2 | `u16` | `dictionaryDataAt` (`== dictionaryAt + dictionaryN * 8`) |
| 28 | 4 | `u32` | Castagnoli CRC32C over `[0, 28) ∥ 0x00000000 ∥ [32, totalBytes)` |

```text
+------------+------------------+----------------+--------+----------+------+------+
| Header 32B | Descriptors 12*T | Equality 2*S   | Keys   | Postings | Dict | Data |
+------------+------------------+----------------+--------+----------+------+------+
```

**Checksum and admission rules:**
- `indexTermLeafChecksum` zeroes `[28, 32)` conceptually and computes CRC32C
  across the entire leaf.
- `OpenIndexTermLeaf` performs full admission (checksum, section geometry,
  restart-front coding, canonical key order, posting order, adaptive codec
  validity, live-slot containment via `IndexTermLeafLiveLookup`, and
  dictionary selection) with zero allocations on success.
- `OpenBuiltIndexTermLeaf` skips checksum, key, and posting re-admission for
  bytes just emitted by the same caller in-process.
- Equality probes hash `RouteHash & (equalitySlots - 1)` into the open-addressed
  `uint16` table (empty slots are `0xffff`).
- Global-direct flags (`1..3` = `Direct1Contiguous` / `DirectN1Contiguous` /
  `DirectN2Contiguous`; `4` = `SameN1`; `8` = `SameRow`; `16` = `SameMask`)
  compact homogeneous posting runs directly after a uvarint `globalBase`.
- `IndexTermLeafView` borrows both `encoded` and the liveness masks returned
  by `IndexTermLeafLiveLookup` for its entire lifetime.
- Sentinel error: `ErrIndexTermLeafCorrupt`.

### 3.2.3 `VJDS` Dense Single-Row Exact-Term Leaf

Authoritative source: [`vibetin/termleaf/dense.go`](https://github.com/thesyncim/vibetin/blob/v0.3.0/termleaf/dense.go).

When `>= 4` fixed-width terms each carry a single chunk-0 posting with
identical common prefix and tail (`directBlock == indexTermLeafDirect1SameRow`),
`openIndexTermLeaf` dispatches the `"VJDS"` (`0x53444a56` LE) compact layout
instead of `VJTL` — eliminating per-term descriptors and the equality table.

**Header (32 bytes, little-endian):**

| Offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VJDS"` (`0x53444a56` LE) |
| 4 | 1 | `u8` | `version` (`DevelopmentFormatVersion`) |
| 5 | 1 | `u8` | `stride` (`0`=sequential, `1`=u8, `2`=u16, `3`=`denseStepStride`, `9..15`=bit-packed) |
| 6 | 2 | `u16` | `termCount` |
| 8 | 2 | `u16` | `keyLen` |
| 10 | 2 | `u16` | `prefixLen` |
| 12 | 2 | `u16` | `midWidth` (varying middle bytes per key) |
| 14 | 8 | `u64` | `low` (base posting position) |
| 22 | 1 | `u8` | `alphabetLen` (`<= 16`; `> 0` activates alphabet bitmap mode) |
| 23 | 1 | `u8` | `words` (number of 8-byte bitmap words when `alphabetLen > 0`) |
| 24 | 4 | `u32` | `base` (ordinal base for bitmap mode) |
| 28 | 4 | `u32` | Reserved (`0`, cleared on write) |

Body: full `firstKey[keyLen]`, followed either by `(termCount-1) * midWidth`
varying middle slices or by `alphabet[alphabetLen] + bitmap[8*words]`,
followed by posting offsets sized by `stride`. `VJDS` relies on the enclosing
page/pack integrity envelope (e.g., `SJPAGE00` or `VXP1`).

### 3.2.4 `VXP1` Primary Exact Leaf Pack

Authoritative source: [`internal/storeio/primary_exact_pack.go`](../../pkg/storeio/primary_exact_pack.go).

`VXP1` bundles multiple `VJTL`/`VJDS` leaves into a single page-enveloped
record capped at `PrimaryExactPackMaxDecodedBytes = 64 KiB` (including
`PageHeaderSize + PageTrailerSize`).

**Header (32 bytes, plain, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VXP1"` (`0x31505856` LE) |
| 4 | 1 | `u8` | `codec`: `0=raw`, `1=LZ4` |
| 5 | 1 | `u8` | `version`: `1` |
| 6 | 2 | `u16` | `count` (`1..PrimaryExactPackMaxMembers`) |
| 8 | 4 | `u32` | `decodedBytes` (`dirBytes + leafBytes`) |
| 12 | 4 | `u32` | `storedBytes` (`== decodedBytes` for raw; `< decodedBytes` for LZ4) |
| 16 | 4 | `u32` | `dirBytes` (must equal `count * 8`) |
| 20 | 4 | `u32` | `totalBytes` (must equal `32 + storedBytes == len(pack)`) |
| 24 | 4 | `u32` | `frameCRC32C` (`PageChecksum` over **decoded** `directory ∥ leaves`) |
| 28 | 4 | `u32` | Reserved (must be `0`) |

Directory entries (8 bytes each, LE): `indexID: u32`, `offset: u16`,
`length: u16`. LZ4 compression is admitted **only** if rounding up to the
caller's power-of-two `physicalQuantum` saves at least one quantum; ties keep
raw. In `PrimaryExactPackDecoder`, raw member views borrow `src` directly;
every view is invalidated by `Reset`, `Prepare`, or the next `Open` call
(even a failing one). Sentinels: `ErrPrimaryExactPackBounds`,
`ErrPrimaryExactPackCorrupt`, `ErrPrimaryExactPackIndex`.

### 3.2.5 `VRP1` Hybrid Roaring + Run + Elias-Fano Postings

Authoritative source: [`postings/roaring_postings.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/roaring_postings.go).

`VRP1` stores sorted unique `uint32` document IDs partitioned into 65,536-ID
chunks. For each chunk, `BuildVRP1Into` picks the strictly smallest encoding
among four adaptive containers.

**Header (20 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VRP1"` (`0x31505256` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `flags`: `0` |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `chunkCount` (`<= 65536`) |
| 12 | 8 | `u64` | `totalCard` (sum of container cardinalities) |

**Directory (`chunkCount * 12` bytes, strictly ascending `key`, LE):**
- `[0, 2)` `key: u16` (high 16 bits of docID)
- `[2]` `kind: u8` (`0=RoaringArray`, `1=RoaringBitmap`, `2=RoaringRun`, `3=RoaringEliasFano`)
- `[3]` reserved (`0`)
- `[4, 6)` `cardMinus1: u16` (`card = cardMinus1 + 1`)
- `[6, 8)` `elemCount: u16`
- `[8, 12)` `offset: u32` (contiguous offset into payload; must equal running `curOff`)

**Container payloads:**
- **Array (`0`):** `elemCount * u16` LE, strictly ascending, `1..4096`, `elemCount == card`.
- **Bitmap (`1`):** `1024 * u64` LE (`8192 B`), `elemCount == 0`, popcount equals `card`.
- **Run (`2`):** `elemCount * (start: u16, lenMinus1: u16)` LE, `1..2048` non-adjacent runs.
- **Elias-Fano (`3`):** `[lowBits: u8][0: u8][highByteLen: u16 LE][lowPacked][highUnary]`,
  `card <= 4096`, canonical `lowBits = 16 - bits.Len32(card - 1)`.

**Trailer (4 bytes, LE):** Castagnoli CRC32C (`PageChecksum`) over
`[0, len-4)`. `OpenVRP1Into` validates all invariants with zero allocations;
`openVRP1TrustedInto` (package-internal only) skips CRC32C and re-scanning
for buffers just produced inside `storeio`. SIMD set ops dispatch via
`roaring_postings_simd_{amd64,arm64,std}.go`. Sentinel: `ErrVRP1Corrupt`.

### 3.2.6 In-Memory `ExactPostingSet`

Prior source: `store/durable/exact_posting_hybrid.go` (removed).

`ExactPostingSet` is the mutable/in-memory counterpart used by secondary
indexes inside `store/durable`. Each 65,536-docID chunk selects among three
flat arena pools: `postingKindArray` (`<= 4096` sorted `uint16`),
`postingKindRun` (`<= 2048` inclusive `[start, end]` runs when `2*runs < card`
and `4*runs < 8192`), or `postingKindBitset` (`[1024]uint64`, 8 KiB). All 6
container-pair combinations execute directly without materializing docID
slices, achieving zero warm allocations with `ExactPostingScratch`.

---

## 3.3 Learned Indexes, Filters, and Succinct Sequences

<a id="vli2-multi-level-pgm-learned-index"></a>

### 3.3.1 `VLI2` Multi-Level PGM Learned Index

Authoritative source: [`internal/storeio/vli2_pgm_index_impl_test.go`](../../pkg/storeio/vli2_pgm_index_impl_test.go).

`VLI2` encodes a multi-level Piecewise Geometric Model (PGM) index over sorted
non-decreasing `uint64` or signed `int64` keys (bijectively mapped via
`uint64(k) ^ (1 << 63)` so signed order equals unsigned order). Each level
guarantees predictions fall within `±epsilon` positions of the true lower
bound. Construction stops adding upper levels once the top level has `<= 16`
segments (`vli2TopLinearThreshold = 16`).

**Header (40 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VLI2"` (`0x32494c56` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `keyKind`: `0=uint64`, `1=int64` |
| 6 | 1 | `u8` | Reserved (must be `0`) |
| 7 | 1 | `u8` | `numLevels` (`0` iff `numKeys == 0`; else `[1, 64]`) |
| 8 | 4 | `u32` | `epsilon` in `[1, 1<<20]` (`VLI2DefaultEpsilon = 16`) |
| 12 | 4 | `u32` | `totalSegs` (`0` iff `numKeys == 0`) |
| 16 | 8 | `u64` | `numKeys` |
| 24 | 8 | `u64` | `minKey` (`<= maxKey` when `numKeys > 0`) |
| 32 | 8 | `u64` | `maxKey` |

**Body and trailer:**
1. **Level offset table** (`(numLevels + 1) * 4` B, LE `u32`): `offs[0] == 0`,
   strictly ascending, `offs[numLevels] == totalSegs`. Empty indexes still write
   `offs[0] = 0` (total size `40 + 4 + 4 = 48` B).
2. **Segment array** (`totalSegs * 24` B, LE): `[0, 8)` `key: u64` (strictly
   ascending within each level), `[8, 16)` `slope: f64` (finite, `>= 0`),
   `[16, 24)` `intercept: i64` (bounded in `[-epsilon-4, numKeys+epsilon+4]`).
   Prediction: `intercept + round(float64(k - key) * slope)` for `k > key`.
3. **Trailer** (4 B, LE): Castagnoli CRC32C over `[0, len-4)`.

`OpenVLI2ViewInto` validates exact `uint64` length, CRC32C before touching
offsets, and every segment invariant with zero heap allocations. Sentinels:
`ErrVLI2Corrupt`, `ErrVLI2Unsorted`, `ErrVLI2InvalidEpsilon`.

### 3.3.2 `LCI1` Learned-CDF Leaf Directory

Authoritative sources: [`index/learned_cdf.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/learned_cdf.go),
[`store/durable/leaf_directory_lci.go`](../../store/durable/leaf_directory_lci.go).

`LCI1` is a single-pass O(L) ShrinkingCone piecewise-linear CDF index with a
small power-of-two radix directory (`<= lciMaxRadix = 4096`) and a bounded
64-entry sorted delta buffer (`lciMaxDelta = 64`) for dynamic leaf splits.

**Header (48 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"LCI1"` (`0x3149434c` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `eps` in `[1, 64]` (default `lciDefEps = 4`) |
| 6 | 1 | `u8` | `radixShift` (`< 64`) |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `numKeys` |
| 16 | 8 | `u64` | `minKey` (`<= maxKey` when `numKeys > 0`) |
| 24 | 8 | `u64` | `maxKey` |
| 32 | 4 | `u32` | `numSegs` (`0` iff `numKeys == 0`) |
| 36 | 4 | `u32` | `numRadix` (`<= 4098`) |
| 40 | 4 | `u32` | `numDelta` (`<= 64`) |
| 44 | 4 | `u32` | Reserved (must be `0`) |

**Body and trailer:**
1. `segs[numSegs]` (`24 B` each, LE): `firstKey: u64`, `slope: f64` (finite,
   `>= 0`), `firstPos: u32`, `reserved: u32 = 0`. Both `firstKey` and
   `firstPos` must be strictly increasing and within `[minKey, maxKey]` /
   `[0, numKeys)`.
2. `radix[numRadix]` (`u32` LE): non-decreasing, `<= numSegs`, final entry
   equals `numSegs` when `numRadix > 0`.
3. `delta[numDelta]` (`12 B` each, LE): `key: u64` (strictly ascending),
   `leafID: u32`.
4. **Trailer** (4 B, LE): Castagnoli CRC32C over `[0, len-4)`.

In `store/durable/leaf_directory_lci.go`, `leafDirLCI` builds lazily and
synchronously on the first lookup when a `ResidentPrimaryRouter` has at least
`lciMinLeaves = 64` leaves and all real fence keys share a common prefix
differing in at most 8 trailing bytes. Ineligible key spaces cache
`eligible = false` and fall back to `ResidentPrimaryRouter.Route`. Sentinels:
`ErrInvalidArg`, `ErrCorrupt`, `ErrDeltaFull`, `ErrDuplicate`.

### 3.3.3 `BFF1` Binary Fuse Filter (8-bit and 16-bit)

Authoritative source: [`index/binary_fuse.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/binary_fuse.go).

`BFF1` implements a Graf-Lemire 3-wise Binary Fuse filter with either 8-bit
(~0.39% FPR) or 16-bit (~0.0015% FPR) fingerprints and 0% false negatives.
Duplicate keys are deduplicated during construction (`bffMaxAttempts = 100`).

**Header (32 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"BFF1"` (`0x31464642` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `widthBits`: `8` or `16` |
| 6 | 1 | `u8` | `segLenLog2` in `[2, 18]` (`0` when `numKeys == 0`) |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `seed` |
| 16 | 4 | `u32` | `numKeys` |
| 20 | 4 | `u32` | `segCount` |
| 24 | 4 | `u32` | `arrayLen` (must equal `(segCount + 2) << segLenLog2`) |
| 28 | 4 | `u32` | Reserved (must be `0`) |

Payload: `arrayLen` bytes (8-bit) or `arrayLen * 2` bytes LE (16-bit).
Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`. Probe hashes use
`bffMix64(key + seed)` and `bits.Mul64(h, segCountLen)`.

### 3.3.4 `EF01` Elias-Fano Monotone Sequence

Authoritative source: [`index/elias_fano.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/elias_fano.go).

`EF01` compresses a non-decreasing `uint64` sequence to near
`2 + floor(log2(universe/n))` bits/item with O(1) random access (`At`) and
successor search (`NextGEQ`). Select directories sample every `efSelStep = 256`
bits, flagging sparse spans `>= 1 << 14` (`efSelLongThresh`) with
`efSelLongFlag = 1 << 31`.

**Header (64 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"EF01"` (`0x31304645` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 1 | `u8` | `lowBits` (`0..63`) |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `n` (`< 1 << 31`) |
| 16 | 8 | `u64` | `base` (minimum value) |
| 24 | 8 | `u64` | `last` (`>= base`) |
| 32 | 4 | `u32` | `lowWords` (`u64` words) |
| 36 | 4 | `u32` | `upperWords` (`u64` words, `== (upperBits+63)>>6`) |
| 40 | 4 | `u32` | `sel1SuperLen` (`u32` entries) |
| 44 | 4 | `u32` | `sel1LongLen` (`u64` entries) |
| 48 | 4 | `u32` | `sel0SuperLen` (`u32` entries) |
| 52 | 4 | `u32` | `sel0LongLen` (`u64` entries) |
| 56 | 8 | `u64` | `upperBits` (`== n + ((last-base)>>lowBits) + 1`, `< 1 << 31`) |

Payload order (LE): `lower`, `upper`, `sel1Super`, `sel1Long`, `sel0Super`,
`sel0Long`. Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`.
`UnmarshalInto` validates popcounts, directory entries, and zero padding bits.

### 3.3.5 `TRG1` Roaring Trigram Index

Authoritative source: [`index/trigram_roaring.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/trigram_roaring.go).

`TRG1` maps packed 3-byte trigrams (`<= 0x00FFFFFF`) to roaring bitmaps in a
flat pointer-free `bitmap.Arena`, resolved via an open-addressed `uint32` hash
table rebuilt on open (no Go maps on query hot paths; 0 B/op with
`TrigramScratch`).

**Header (36 bytes, little-endian):**

| Offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"TRG1"` (`0x31475254` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 3 | `byte[3]` | Reserved (`0`) |
| 8 | 4 | `u32` | `numDocs` |
| 12 | 4 | `u32` | `nEnt` (trigram directory entries) |
| 16 | 4 | `u32` | `nChk` (`bitmap.ChunkMeta` entries) |
| 20 | 4 | `u32` | `nArr` (`u16` array elements) |
| 24 | 4 | `u32` | `nBmp` (`u64` bitmap words) |
| 28 | 4 | `u32` | `nRun` (`u32` run elements) |
| 32 | 4 | `u32` | Reserved (`0`) |

Body order: `entries[nEnt]` (`16 B`: `gram`, `off`, `len`, `card`; strictly
ascending `gram`), `chunks[nChk]` (`16 B`: `key: u16`, `kind: u8`, `rsv: u8`,
`card: u32`, `off: u32`, `cnt: u32`), `arrays[nArr]` (`u16`), `bitmaps[nBmp]`
(`u64`), `runs[nRun]` (`u32`). Trailing 4-byte LE Castagnoli CRC32C covers
`[0, len-4)`. Sentinel: `ErrTrigramCorrupt`.

### 3.3.6 Pointer-Free Slab-Indexed `ART`

Authoritative source: [`index/art_swar.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/art_swar.go).

`ART` is an in-memory Adaptive Radix Tree keyed directly by `[]byte` with
`uint64` values. Node4, Node16, Node48, Node256, and leaves live in typed
slices referenced by tagged `uint32` slab IDs (`artLeafFlag = 1 << 31`,
`artKindShift = 29`, 29-bit `artIdxMask`), with `10`-byte inline path
compression (`artInlinePrefixCap`). Overflow panics with `ErrARTOverflow`.
Not safe for concurrent mutation.

---

## 3.4 Dense, Multi-Vector, and Sparse Vector Indexes

### 3.4.1 `VVR1` Flat Vamana + RaBitQ-ex Vector Graph

Authoritative sources: [`internal/hnsw/vamana_rabitq_flat.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/vamana_rabitq_flat.go),
[`internal/hnsw/filtered_vvr.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/filtered_vvr.go).

`VVR1` pairs a flat, single-layer Vamana proximity graph (default `R = 32`,
`LBuild = 100`, DiskANN RobustPrune `alpha = 1.2`) with inline 4-bit (or
2-bit) RaBitQ-ex 16-vector FastScan quantization blocks. Predicate-filtered
queries (`FilteredVVRScratch`) adaptively choose between exact SIMD RaBitQ-ex
bitmap scans (`FilteredModeExactBitmap`) and ACORN 2-hop predicate-aware graph
expansion (`FilteredModeACORN`).

**Header (56 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VVR1"` (`0x31525656` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `metric` (Cosine, L2, or InnerProduct) |
| 6 | 1 | `u8` | `bits`: `2` or `4` (default `4`) |
| 7 | 1 | `u8` | `flags`: bit `0` = `vvr1FlagHasCentroid`; bits `1..7` must be `0` |
| 8 | 4 | `u32` | `dim` in `[1, 65536]` (`maxAllowedDim`) |
| 12 | 4 | `u32` | `maxDegree` (`R`) in `[1, 255]` |
| 16 | 4 | `u32` | `count` |
| 20 | 4 | `u32` | `entryPoint` (`0` if `count == 0`; else `< count`) |
| 24 | 4 | `u32` | `byteGroups` (must match `rabitqExGeometry(dim, bits)`) |
| 28 | 4 | `u32` | Reserved (must be `0`) |
| 32 | 8 | `u64` | `seed` (must be non-zero) |
| 40 | 4 | `f32` | `alpha` (finite, `>= 1.0`) |
| 44 | 4 | `u32` | `rbqLen` (`centBytes + blkBytes + metaBytes`) |
| 48 | 4 | `u32` | Reserved (must be `0`) |
| 52 | 4 | `u32` | Castagnoli CRC32C over `hdr[0:52] ∥ payload[56:]` |

Payload slabs:
1. **Degrees** (`degPad = (count + 3) &^ 3` B): `u8` out-degree per vector (`<= maxDegree`), zero padding.
2. **Adjacency** (`count * maxDegree * 4` B, LE `u32`): row-major; active neighbor IDs must satisfy `< count`.
3. **Optional centroid** (`dim * 4` B, LE `f32`): present iff `flags & 1 != 0`.
4. **RaBitQ-ex FastScan blocks** (`ceil(count / 16) * byteGroups * 16` B): interleaved 16-vector LUT blocks.
5. **Metadata** (`count * 12` B, LE `f32`): `(factor, normSq, rawNorm)` per vector.

`OpenVamanaRaBitQZeroCopy` performs overflow-safe sizing, CRC32C verification,
zero-padding checks, and validates every degree and active neighbor ID so
`SearchInto` cannot read out of bounds even on a forged checksum. Sentinel:
`ErrVVR1Corrupt`.

### 3.4.2 `VHNSW001` and `VHNSW002` Dense HNSW Sidecars

Authoritative sources: [`internal/hnsw/persist.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/persist.go),
[`internal/hnsw/sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/sealed_v2.go).

- **`VHNSW001` (`.vhnsw`):** 72-byte LE header + optional 1 MiB-chunked LZ4
  body (`maxLZ4ChunkSize = 4 MiB`) + 44-byte footer.
  - Header: `magic="VHNSW001"[8]`, `ver=1: u32`, `flags: u32` (`1`=LZ4,
    `2`=HasFloat32, `4`=HasSQ8, `8`=HasSQ4), `dim: u32`, `metric: u8`,
    `quant: u8`, `pad: u16=0`, `maxM: u32`, `maxM0: u32`, `efC: u32`,
    `efS: u32`, `rerank: u32`, `count: u32`, `entryPoint: u32`,
    `maxLevel: u32`, `rngState: u64`, `hdrCRC32C: u32` over `[0, 64)`, `rsv: u32=0`.
  - Footer (44 B): `bodyCRC32C: u32`, `bodySHA256[32]`, `magic="VHNSWEND"[8]`.
  - Atomic save: temp file -> `chmod 0600` -> flush -> `fsync` -> close ->
    rename -> dir `fsync`.
- **`VHNSW002` (mmap v2):** Uses `SealedV2` (Section 3.1.2) with magic
  `VHNSW002`, 64-byte `vhnswV2Meta`, and section IDs `1..13` (`ExtIDs`,
  `Deleted`, `NodeLevels`, `L0Count`, `L0Neighbors`, `UpperOffset`,
  `UpperCounts`, `UpperNeighbors`, `SQ8Vectors`, `SQ8Meta`, `SQ4Vectors`,
  `SQ4Meta`, `F32Vectors`). External docID lookup is built lazily via
  `BuildDocIDLookup` (`ErrDocIDLookupNotBuilt` otherwise).

### 3.4.3 `RBQ1`, `RBQ2`, `IVR1`, and `IRX1` RaBitQ Quantizers

Authoritative sources: [`internal/hnsw/rabitq.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/rabitq.go),
[`internal/hnsw/rabitq_ex.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/rabitq_ex.go),
[`internal/hnsw/ivf_rabitq.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/ivf_rabitq.go),
[`internal/hnsw/ivf_rabitq_ex.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/ivf_rabitq_ex.go).

All four formats use deterministic multi-block FWHT orthogonal rotation (0 B
rotation matrix RAM) and Castagnoli CRC32C over the payload stored inside the
header:

| Magic | Hdr | Exact Header Layout (LE) | Payload |
| --- | ---: | --- | --- |
| `RBQ1` | 32 B | `magic[4]`, `ver=1`, `metric`, `flags` (`1`=centroid), `0`, `dim: u32`, `words: u32`, `count: u32`, `seed: u64`, `crc: u32` (`[28, 32)`) | optional centroid, `codes[count*words]` (`u64`), `meta[count*4]` (`f32`) |
| `RBQ2` | 36 B | `magic[4]`, `ver=1`, `metric`, `bits` (`2`/`4`), `flags` (`1`=centroid), `dim: u32`, `byteGroups: u32`, `count: u32`, `seed: u64`, `rsv=0: u32`, `crc: u32` (`[32, 36)`) | optional centroid, 16-vec FastScan `blocks`, `meta[count*3]` (`f32`) |
| `IVR1` | 36 B | `magic[4]`, `ver=1`, `metric`, `flags` (`1`=dotXC), `0`, `dim: u32`, `words: u32`, `kLists: u32`, `count: u32`, `seed: u64`, `crc: u32` (`[32, 36)`) | `centroids`, `listOffsets[k+1]`, `vecIDs`, `codes`, `meta[count*4]`, optional `dotXC` |
| `IRX1` | 36 B | `magic[4]`, `ver=1`, `metric`, `bits`, `flags` (`1`=dotRC, required iff `metric != L2`), `dim: u32`, `kLists: u32`, `count: u32`, `seed: u64`, `rsv=0: u32`, `crc: u32` (`[32, 36)`) | coarse centroids, offsets, docIDs, tombstones, optional `dotRC`, length-prefixed `RBQ2` lists |

`RBQ2` FastScan uses NEON `TBL.16B` on `arm64` and AVX2 `VPSHUFB` on `amd64`
(`rabitq_fastscan_{amd64,arm64,std}.go`).

### 3.4.4 `VCOLB001`/`VCOLB002` (ColBERT) and `VSPV0001`/`VSPV002` (Sparse Vectors)

Authoritative sources: [`internal/colbert/persist.go`](https://github.com/thesyncim/vibevec/blob/main/colbert/persist.go),
[`internal/colbert/sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/colbert/sealed_v2.go),
[`internal/sparsevec/persist.go`](https://github.com/thesyncim/vibevec/blob/main/sparsevec/persist.go),
[`internal/sparsevec/sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/sparsevec/sealed_v2.go).

- **ColBERT `.vcolb` (`VCOLB001`):** 64-byte LE header (`magic[8]`, `ver=1`,
  `flags` bit `0`=asymmetric query, `dim: u32`, `quant: u8`, `pad[3]`,
  `numDocs: u32`, `deletedCount: u32`, `totalTokens: u64`, `rsv[16]`,
  `hdrCRC32C: u32` over `[0, 56)`, `rsv: u32`) + body + 44-byte footer
  (`crc32c: u32`, `sha256[32]`, `"VCOLBEND"`).
- **ColBERT mmap v2 (`VCOLB002`):** `SealedV2` container with 48-byte
  `vcolbV2Meta` and sections `1..5` (`ExtIDs`, `DocOffsets`, `Deleted`,
  `TokenData`, `TokenMeta`).
- **Sparse vector `.vspv` (`VSPV0001`):** 64-byte LE header (`magic[8]`,
  `ver=1`, `flags`: bit `0`=hasNegative, bit `1`=BP128; `dim: u32`,
  `quant: u8`, `blockSize: u8`, `pad: u16`, `numDocs: u32`, `deletedCount: u32`,
  `numTerms: u32`, `rsv: u32`, `totalPostings: u64`, `totalBlocks: u64`,
  `hdrCRC32C: u32` over `[0, 56)`, `rsv: u32`) + body + 44-byte footer
  (`crc32c: u32`, `sha256[32]`, `"VSPVEND!"`).
- **Sparse vector mmap v2 (`VSPV002\x00`):** `SealedV2` container with 64-byte
  `vspvV2Meta`, 48-byte `vspvTermEntry` records, and sections `1..10`
  (`ExtIDs`, `Deleted`, `TermDict`, `BlkMaxDoc`, `BlkMaxW`, `BlkScale`,
  `PostDocs`, `PostW16`, `PostW8`, `PostWF32`).

In `sql/driver/hnsw_index.go` and `sql/driver/hnsw_persist.go`, SQL vector
indexes register in `hnsw_indexes.json`, flush after `hnswFlushDirtyThreshold = 256`
mutations, and validate `tableGen` on reopen.

---

## 3.5 Full-Text Search, Trigram, and Range Indexes

### 3.5.1 `PGB1`, `BP128BMWIndex`, and `BP1S` Sidecar

Authoritative sources: [`internal/pgfts/bm25_bp128.go`](https://github.com/thesyncim/vibetin/blob/main/pgfts/bm25_bp128.go),
[`internal/pgfts/bm25_bmw_wand.go`](https://github.com/thesyncim/vibetin/blob/main/pgfts/bm25_bmw_wand.go),
[`internal/pgfts/config.go`](https://github.com/thesyncim/vibetin/blob/main/pgfts/config.go),
[`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go).

Supports PostgreSQL regconfigs `simple`, `english` (127 stopwords), and
`portuguese` (202 stopwords) with zero-alloc accent folding tables.

**`PGB1` header (36 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"PGB1"` (`0x31424750` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `cfg` (`<= ConfigPortuguese`) |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `numDocs` |
| 12 | 4 | `u32` | `numTerms` (`< MaxUint32`) |
| 16 | 4 | `u32` | `numBlocks` |
| 20 | 4 | `u32` | `termDataLen` |
| 24 | 4 | `u32` | `postingsLen` |
| 28 | 4 | `u32` | `totalDocLen` |
| 32 | 4 | `u32` | Castagnoli CRC32C over payload `[36, len)` |

Payload order: `docLens[numDocs]` (`u32`), `termOffs[numTerms+1]` (`u32`,
monotonic, `[0]==0`, `[numTerms]==termDataLen`), `termData[termDataLen]`
(strictly ascending), `termBlockOffs[numTerms+1]` (`u32`), `termDF[numTerms]`
(`u32`), `blockMeta[numBlocks]` (`16 B`: `lastDocID: u32`, `dataOff: u32`,
`maxTF: u16`, `minDocLen: u16`, `count: u8` `1..128`, `docBits: u8` `0..32`,
`tfBits: u8` `0..32`, `pad: u8=0`), and BP128-packed `postings[postingsLen]`
(`tfBits == 0` encodes `tf == 1` in 0 bytes). Default BM25 parameters:
`k1 = 1.2`, `b = 0.75`.

`BP128BMWIndex` adds an in-memory Block-Max WAND overlay (`BMWModeOR` /
`BMWModeAND`) storing conservative per-block quantized BM25 upper bounds and
per-term maxima, reporting pruning counters via `BMWStats`.

**`BP1S` durable sidecar envelope (36 bytes, little-endian):**
Stored at `<tableFile>.bp128.<sha256(fieldPath)[:6] hex>` via temp file,
`fsync`, and atomic rename. Header: `magic="BP1S"`, `ver=1`, `cfg`, `pad[2]`,
`generation: u64`, `numDocs: u32`, `keyArenaLen: u32`, `pgb1Len: u32`,
`fieldPathLen: u32`, `crc32c: u32` over `[36, len)`. Payload:
`fieldPath`, `keyOffs[numDocs+1]` (`u32`), `keyArena`, `pgb1`.
`OpenOrBuildBP128TableIndex` rebuilds automatically on generation mismatch or
corruption. Sentinel: `ErrBP128SidecarCorrupt`.

### 3.5.2 `tin` Sealed Streaming and Wire Formats

Authoritative sources: [`internal/tin/sealed_stream.go`](https://github.com/thesyncim/vibetin/blob/main/tin/sealed_stream.go),
[`internal/tin/sealed_stream_write.go`](https://github.com/thesyncim/vibetin/blob/main/tin/sealed_stream_write.go),
[`internal/tin/segment.go`](https://github.com/thesyncim/vibetin/blob/main/tin/segment.go),
[`internal/tin/snapshot_wire.go`](https://github.com/thesyncim/vibetin/blob/main/tin/snapshot_wire.go),
[`internal/tin/seal_wire.go`](https://github.com/thesyncim/vibetin/blob/main/tin/seal_wire.go),
[`internal/tin/distributed.go`](https://github.com/thesyncim/vibetin/blob/main/tin/distributed.go).

`tin` defines six magic-tagged formats:

| Magic | Role | Framing & Integrity |
| --- | --- | --- |
| `tinF` | Streaming on-disk sealed index (`io.ReaderAt`) | Written front-to-back: 40 B block headers + packed payloads, 24 B/term directory (bit 31 = inline hapax), doc-length table, `CompactDict`, **64 B footer** (`magic`, `ver=1`, `flags`, `minDocLen`, `nDocs`, `tokens`, `nTerms`, `dirOff`, `docLenOff`, `dictOff`, `fileCRC32C` over `[0, size-4)`). Plus per-block `payloadCRC`. |
| `tinS` | Single sealed posting list wire unit | `magic[4]`, `ver=1`, `n: u32`, `occ: u64`, `nBlocks: u32`, `first[nBlocks]: u64`, per-block metadata + 8×`u16` position checkpoints, length-prefixed `ids`, `cnts`, `bases`, `pos`. |
| `tinG` | Shippable segment | `magic[4]`, `ver=1`, `nDocs: u64`, `tokens: u64`, sorted vocabulary, doc lengths, length-prefixed `tinS` lists. |
| `tinI` | Complete `tin.Index` snapshot | `magic[4]`, `ver=1`, `nDocs: u32`, `tokens: u64`, `minDocLen: u32`, front-coded dict, docs, open/sealed postings, trailing 4 B Castagnoli CRC32C over all preceding bytes. |
| `tinD` | Distributed `ShardStats` RPC payload | `magic[4]`, `ver=1`, `ShardID`, `DocCount`, `TotalDocLen`, sorted `TermDFs`. |
| `tinC` | Distributed `GlobalStats` RPC payload | `magic[4]`, `ver=1`, merged global corpus statistics for exact cluster-wide BM25. |

### 3.5.3 `VTRGM001` Durable Trigram Sidecar

Authoritative source: [`internal/trgm/persist.go`](https://github.com/thesyncim/vibetin/blob/main/trgm/persist.go).

- **Header (64 B, LE):** `magic="VTRGM001"[8]`, `ver=1: u32`, `flags: u32`
  (`1`=CaseSensitive, `2`=Unaccent, `4`=DocIDsSorted), `slotCount: u32`,
  `liveCount: u32`, `entryCount: u32`, `totalBlocks: u32`, `packedBytes: u64`,
  `tailBytes: u64`, `rsv: u64=0`, `hdrCRC32C: u32` over `[0, 56)`, `rsv: u32=0`.
- **Body:** delta-varint `slotToDoc`, postings blocks, and contiguous
  delta-varint `TailArena`. Untrusted streams cap allocations at `1 GiB`.
- **Footer (24 B, LE):** `bodyCRC32C: u32`, `totalFileBytes: u64`,
  `rsv: u32=0`, `magic="VTRGMEND"[8]`.

### 3.5.4 `VRNG0001` Range and Exclusion Sidecar

Authoritative source: [`internal/rangeidx/persist.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/rangeidx/persist.go).

- **Header (64 B, LE):** `magic="VRNG0001"[8]`, `ver=1: u32`,
  `kind: u32` (`1`=Global, `2`=Partitioned), `flags: u32=0`, `rsv: u32=0`,
  `rowCount: u64`, `nonEmptyCount: u64`, `emptyCount: u64`, `partCount: u64`,
  `hdrCRC32C: u32` over `[0, 56)`, `rsv: u32=0`. Enforces
  `rowCount == nonEmptyCount + emptyCount` and caps partition keys at `1 MiB`,
  row counts at `math.MaxInt32 / 8`.
- **Footer (28 B, LE):** `bodyBytes: u64`, `bodyCRC32C: u32`,
  `footerCRC32C: u32` (over `[0, 12) ∥ [16, 28)`), `magic="VRNGEND1"[8]`,
  `rsv: u32=0`.
- Sentinels: `ErrCorruptFile`, `ErrUnsupportedVer`, `ErrWrongIndexKind`.

---

## 3.6 Property Graph Storage and Traversal

### 3.6.1 `VGRAPH01` Bidirectional CSR Graph (v1 and v2)

Authoritative sources: [`internal/vgraph/format.go`](https://github.com/thesyncim/vibegraph/blob/main/format.go),
[`internal/vgraph/reader.go`](https://github.com/thesyncim/vibegraph/blob/main/reader.go),
[`internal/vgraph/errors.go`](https://github.com/thesyncim/vibegraph/blob/main/errors.go).

`VGRAPH01` is a 64 KiB-aligned (`FileAlign = 65536`), 128-byte-array-aligned
(`ArrayAlign = 128`) bidirectional CSR graph image split into two mmap advice
regions: a random-access lookup region (`MADV_RANDOM`, sections `0..7`) and a
sequential CSR region (`MADV_SEQUENTIAL`, sections `8..17`).

**`FileHeader` (768 bytes, little-endian, offset `0`):**

| Offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 8 | ASCII | `Magic`: `"VGRAPH01"` |
| 8 | 4 | `u32` | `Version`: `1` (base) or `2` (with fixed-width edge payloads) |
| 12 | 4 | `u32` | `HeaderFlags`: bit `0` = `HeaderFlagEdgePayloads` (required in v2, forbidden in v1) |
| 16 | 8 | `u64` | `Generation` |
| 24 | 8 | `u64` | `HashSeed` |
| 32 | 8 | `u64` | `FileSize` |
| 40 | 16 | `u64×2` | `RandomRegionOff`, `RandomRegionLen` |
| 56 | 16 | `u64×2` | `SeqRegionOff`, `SeqRegionLen` |
| 72 | 16 | `u64×2` | `OutEdgeCount`, `InEdgeCount` |
| 88 | 20 | `u32×5` | `NodeCount`, `SpanCount`, `HyperCount`, `HashCap`, `DocSpanCount` |
| 108 | 4 | `u32` | `Reserved0` |
| 112 | 32 | `byte[32]` | `NormalizerHash` |
| 144 | 32 | `byte[32]` | `BaseContentSHA256` |
| 176 | 576 | `SectionDesc[18]` | 32 B each (`Offset: u64`, `Length: u64`, `XXH64: u64`, `CRC32C: u32`, `Flags: u32`) |
| 752 | 12 | `byte[12]` | `Reserved1` |
| 764 | 4 | `u32` | `HeaderCRC32C` |

Fixed sections: `0..7` (`HashTable`, `Kinds`, `ScopeMasks`, `FromDays`,
`ToDays`, `Flags`, `KeyHashes`, `TreeLinks`) and `8..17` (`OutOffsets`,
`OutEdges`, `InOffsets`, `InEdges`, `Spans`, `HyperOffsets`, `HyperTuples`,
`DocSpans`, `ColdOffsets`, `ColdBlob`).

In `FormatVersion2`, a 512-byte **`PayloadHeader`** immediately follows at
offset `768`: `PayloadEdgeCount: u64`, `Flags: u32`, `Reserved0: u32`,
`Widths[256]: u8` (per-EdgeType width `0..64`), `Sections[5]` (`OutRank`,
`InRank`, `Offsets`, `InMap`, `Blob`), `Reserved1[76]`, and
`PayloadHeaderCRC32C: u32` at `[508, 512)`.

Special sentinels: `InvalidNodeID = MaxUint32`, `InvalidSpanID = MaxUint32`,
`UnknownDay = MinInt32`. Implicit doc-span expansion is capped at
`MaxImplicitDocSpanCount = 1 << 20`.

### 3.6.2 `BFS1` Distributed Graph Traversal Stream

Authoritative source: [`graph/traversal_stream.go`](https://github.com/thesyncim/vibegraph/blob/main/graph/traversal_stream.go).

`TraversalClient` speaks a lockstep little-endian framing protocol over a
dedicated authenticated stream (`traversalMagic = 0x31534642`, ASCII `"BFS1"`):

- Request header: `40 B` starting with `BFS1`.
- Response header: `16 B` (`magic: u32`, `count: u32`, continuation).
  - Reserved counts: `staleRange = 0xffffffff` (`ErrTraversalRange`),
    `missingView = 0xfffffffe` (`ErrMissingView`).
  - Compression flag: bit 31 (`compressedIDs = 1 << 31`) marks an LZ4 block
    prefixed by `size: u32` for scans with `>= 256` IDs when compression strictly
    shrinks the frame (`size < n*4 - 4`).

---

## 3.7 Column Statistics and Bit-Sliced Index Sidecars

### 3.7.1 `VST1` Table and Column Statistics Block

> **Wire magic note:** The wire magic is **`"VST1"`** (`0x31545356` LE),
> separating statistics blocks inside `VSB1` section 4 from compact primary
> leaf stripes (`"VCS1"`, `internal/storeio/compact_primary_stripe.go`,
> documented in [Storage leaves and sidecar bundle](storage-leaves.md)). Go
> exported symbols in `internal/storeio` retain `VCS1*` names (`VCS1StatsView`,
> `VCS1ColumnView`, `VCS1Builder`, `OpenVCS1Into`, `OpenVCS1Stats`, and
> `VSB1.VCS1`).

Authoritative sources:
[`vibecodec/vcs1/vcs1_stats.go`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vcs1/vcs1_stats.go),
[`vibecodec/vcs1/vcs1_stats_builder.go`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vcs1/vcs1_stats_builder.go).

**Header (32 bytes, little-endian):**

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VST1"` (`0x31545356` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `flags`: `0` |
| 6 | 2 | `u16` | `colCount` (`<= 1024`) |
| 8 | 8 | `u64` | `rowCount` |
| 16 | 2 | `u16` | `corrCount` (`<= 4096`) |
| 18 | 2 | `u16` | Reserved (must be `0`) |
| 20 | 4 | `u32` | `payloadLen` |
| 24 | 8 | `u64` | `generation` |

**Body and trailer:**
1. **Column directory** (`colCount * 16` B, strictly ascending `colID`, LE):
   `colID: u32`, `offset: u32`, `length: u32`, `kind: u8` (`1=Int64`,
   `2=Float64`, `3=String`, `4=Bool`), `flags: u8` (`1`=MinMax, `2`=HLL,
   `4`=Hist, `8`=ExactNDV), `bucketCount: u8` (`<= 64`), `rsv: u8=0`.
2. **Column payloads** (`payloadLen - corrCount*24` B): 48-byte fixed header
   (`nonNullCount`, `nullCount`, `ndv`, `minVal`, `maxVal` as `u64`;
   `avgWidth: u32`; `mcvCount: u16 <= 8`; `rsv: u16=0`), optional `1024 B`
   HyperLogLog sketch (`p = 10`, exact tracking up to `VCS1ExactNDVCap = 64`),
   optional equi-depth histogram (`bucketCount * 16 B`: `upper: u64`,
   `count: u32`, `distinct: u32`), optional MCV table (`mcvCount * 16 B`:
   `key: u64`, `count: u64`).
3. **Correlation table** (`corrCount * 24` B, strictly ascending `(colA, colB)`,
   `colA < colB`): `colA: u32`, `colB: u32`, `corrMilli: i16`,
   `fdABMilli: u16`, `fdBAMilli: u16`, `flags: u16` (`1`=VCD1/`VCS1CorrFlagVCD1`,
   `2`=VDF1/`VCS1CorrFlagVFD1`),
   `jointNDV: u64`.
4. **Trailer** (4 B, LE): Castagnoli CRC32C over `[0, len-4)`.

### 3.7.2 `BSI1` Bit-Sliced Index

Authoritative source: [`postings/vrp1_bsi.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi.go).

`BSI1` encodes a FOR-shifted numeric column as an existence bitmap (`ebm`) plus
`bitWidth` (`0..64`) individual `VRP1` bit-slices (O'Neil & Quass, SIGMOD
1997), executing `=`, `BETWEEN`, `IN`, `Kth`, and `GROUP BY` sums directly on
8 KiB chunk bitmaps with zero row decoding.

**Header (32 bytes, little-endian):**

| Offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"BSI1"` (`0x31495342` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `bitWidth` (`0..64`; `0` for constant or all-null) |
| 6 | 1 | `u8` | `flags`: `0` |
| 7 | 1 | `u8` | Reserved (`0`) |
| 8 | 4 | `u32` | `rows` |
| 12 | 8 | `i64` | `minVal` |
| 20 | 8 | `i64` | `maxVal` |
| 28 | 4 | `u32` | `ebmLen` (byte length of existence `VRP1`) |

Body: `sliceLens[bitWidth]` (`u32` LE), `ebm` (`VRP1`), `slice[0..bitWidth-1]`
(each `VRP1`). Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`.
Sentinel: `ErrBSI1Corrupt`.

### 3.7.3 `VBD1` Order-Preserving String Dictionary BSI

Authoritative source: [`postings/vrp1_bsi_dict.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi_dict.go).

`VBD1` maps up to `DefaultDictBSIMaxCard = 16384` unique non-null strings in
strict lexicographical order to IDs `0..card-1` stored in an embedded `BSI1`
block (so `NULL` stays distinct from `""` via `BSI1`'s existence bitmap).

**Header (24 bytes, little-endian):**

| Offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VBD1"` (`0x31444256` LE) |
| 4 | 1 | `u8` | `version`: `1` |
| 5 | 1 | `u8` | `flags`: `0` |
| 6 | 2 | `u16` | Reserved (`0`) |
| 8 | 4 | `u32` | `rows` |
| 12 | 4 | `u32` | `card` (unique non-null strings) |
| 16 | 4 | `u32` | `dataLen` |
| 20 | 4 | `u32` | `bsiLen` |

Body: `offsets[card+1]` (`u32` LE, `[0]==0`, `[card]==dataLen`),
`data[dataLen]` (strictly ascending byte slices), embedded `BSI1` (`bsiLen` B).
Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`. Sentinels:
`ErrVBD1Corrupt`, `ErrVBD1HighCard`.

---

## 3.8 Removed Legacy Formats

The following legacy prototype formats referenced in older documentation revisions
are **no longer present** in the source tree at revision `fbc9715d1`:

| Legacy Magic | Prior Source Path | Status |
| --- | --- | --- |
| `RS01` | `query/sota_radix_spline_index.go` | Deleted (superseded by `VLI2` / `LCI1`) |
| `VRB1` | `query/sota_ribbon_semijoin_filter.go` | Deleted (superseded by `BFF1`) |
| `SRF1` | `internal/storeio/surf_filter.go` | Deleted |
| `DRF1` | `internal/storeio/rosetta_filter.go` | Deleted |
| `HLC1` | `internal/storeio/hilbert_cluster.go` | Deleted (`VSK1` retains Hilbert 2D/3D encoding in `vsk1_curves.go`) |
| `HK1\x01` | `query/heavy_keeper.go` | Deleted |
| `GCR1` | `internal/index/graph_csr.go` | Deleted (use `VGRAPH01`) |
| `HVQ1` | `internal/hnsw/hybrid_cascade.go` | Deleted (use `VVR1` filtered search) |
| `IVH1` | `internal/hnsw/ivf_hybrid.go` | Deleted (use `IRX1` / `VVR1`) |
| `VPKQ` | `internal/storeio/prefix_quotient_index.go` | Deleted |

---

## 3.9 Source Map

| Subsystem | Source File | Key Symbols |
| --- | --- | --- |
| Shared `SealedV2` container | `internal/storeio/sealed_mmap.go` (removed) | `SealedHeaderV2`, `SealedSectionDesc`, `SectionAlign`, `SealedContainerVersion`, `MmapRegion` |
| Shared sidecar ID maps | [`sql/driver/sidecar_map.go`](../../sql/driver/sidecar_map.go), [`sql/driver/sidecar_vector_map.go`](../../sql/driver/sidecar_vector_map.go) | `sidecarMapHeaderSize`, `sidecarMapWriter`, `saveVectorMap`, `loadVectorMap` |
| Exact index extraction plan | [`store/durable/exact_index_trie.go`](../../store/durable/exact_index_trie.go), [`vibetin/exacttrie/trie.go`](https://github.com/thesyncim/vibetin/blob/v0.4.0/exacttrie/trie.go) | `ExactIndexPlan`, `ExactTypedColumn`, `MaxExactTrieCols`, `MaxExactTrieDepth` |
| Exact index epoch residency | [`store/durable/store_file_primary_exact.go`](../../store/durable/store_file_primary_exact.go), [`store/durable/store_file_index_bound.go`](../../store/durable/store_file_index_bound.go) | `primaryExactLeaf`, `primaryExactResident`, `primaryExactLeafAt`, `IndexProbeMemoryBound` |
| Adaptive in-RAM postings | `store/durable/exact_posting_hybrid.go` (removed) | `ExactPostingSet`, `ExactPostingScratch`, `postingKindArray`, `postingKindRun`, `postingKindBitset` |
| `VJTL` exact-term leaf | [`internal/storeio/index_term_leaf.go`](../../pkg/storeio/index_term_leaf.go), [`vibetin/termleaf/leaf.go`](https://github.com/thesyncim/vibetin/blob/v0.3.0/termleaf/leaf.go) | `OpenIndexTermLeaf`, `OpenBuiltIndexTermLeaf`, `IndexTermLeafView`, `IndexTermLeafMaxBytes`, `termleaf.OpenWithCodec` |
| `VJDS` dense term leaf | [`vibetin/termleaf/dense.go`](https://github.com/thesyncim/vibetin/blob/v0.3.0/termleaf/dense.go) | `denseLeafMagic`, `appendDenseLeaf`, `denseStepStride` |
| `VXP1` leaf pack | [`internal/storeio/primary_exact_pack.go`](../../pkg/storeio/primary_exact_pack.go) | `PrimaryExactPackEncoder`, `PrimaryExactPackDecoder`, `PrimaryExactPackMaxDecodedBytes` |
| `VRP1` roaring postings | [`postings/roaring_postings.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/roaring_postings.go) | `BuildVRP1Into`, `OpenVRP1Into`, `RoaringView`, `RoaringScratch`, `RoaringKind` |
| `VLI2` PGM index | [`internal/storeio/vli2_pgm_index_impl_test.go`](../../pkg/storeio/vli2_pgm_index_impl_test.go), [`vibecodec/vli2/vli2_pgm_build.go`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vli2/vli2_pgm_build.go) | `VLI2Magic`, `OpenVLI2View`, `OpenVLI2ViewInto`, `VLI2View`, `VLI2DefaultEpsilon` |
| `LCI1` learned-CDF dir | [`index/learned_cdf.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/learned_cdf.go), [`store/durable/leaf_directory_lci.go`](../../store/durable/leaf_directory_lci.go) | `LearnedCDF`, `BuildLearnedCDF`, `OpenLCI1`, `leafDirLCI`, `lciMinLeaves` |
| `BFF1` Binary Fuse filter | [`index/binary_fuse.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/binary_fuse.go) | `BinaryFuse8`, `BinaryFuse16`, `BuildBinaryFuse8`, `OpenBinaryFuse8`, `OpenBinaryFuse16` |
| `EF01` Elias-Fano sequence | [`index/elias_fano.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/elias_fano.go) | `EliasFano`, `BuildEliasFano`, `MarshalInto`, `UnmarshalEliasFano`, `UnmarshalInto` |
| `TRG1` roaring trigrams | [`index/trigram_roaring.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/trigram_roaring.go) | `TrigramIndex`, `TrigramScratch`, `BuildTrigramIndex`, `OpenTRG1` |
| In-memory slab ART | [`index/art_swar.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/art_swar.go) | `ART`, `NewART`, `ErrARTOverflow`, `artLeafFlag` |
| `VVR1` Vamana + RaBitQ-ex | [`internal/hnsw/vamana_rabitq_flat.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/vamana_rabitq_flat.go), [`internal/hnsw/filtered_vvr.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/filtered_vvr.go) | `VamanaRaBitQ`, `VamanaRaBitQConfig`, `OpenVamanaRaBitQZeroCopy`, `FilteredVVRScratch`, `FilteredSearchMode` |
| `VHNSW001` / `VHNSW002` | [`internal/hnsw/persist.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/persist.go), [`internal/hnsw/sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/sealed_v2.go) | `SaveToFile`, `WriteToWithOptions`, `VHNSW002Magic`, `ErrDocIDLookupNotBuilt` |
| `RBQ1` / `RBQ2` / `IVR1` / `IRX1` | [`internal/hnsw/rabitq.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/rabitq.go), [`internal/hnsw/rabitq_ex.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/rabitq_ex.go), [`internal/hnsw/ivf_rabitq.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/ivf_rabitq.go), [`internal/hnsw/ivf_rabitq_ex.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/ivf_rabitq_ex.go) | `RaBitQStore`, `RaBitQExStore`, `IVFRaBitQ`, `IVFRaBitQEx`, `UnmarshalIVFRaBitQEx` |
| ColBERT `VCOLB001` / `002` | [`internal/colbert/persist.go`](https://github.com/thesyncim/vibevec/blob/main/colbert/persist.go), [`internal/colbert/sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/colbert/sealed_v2.go) | `Save`, `Open`, `Verify`, `VCOLB002Magic`, `vcolbV2Meta` |
| SparseVec `VSPV0001` / `002` | [`internal/sparsevec/persist.go`](https://github.com/thesyncim/vibevec/blob/main/sparsevec/persist.go), [`internal/sparsevec/sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/sparsevec/sealed_v2.go) | `Save`, `Open`, `Verify`, `VSPV002Magic`, `vspvV2Meta`, `vspvTermEntry` |
| SQL driver vector persistence | [`sql/driver/hnsw_index.go`](../../sql/driver/hnsw_index.go), [`sql/driver/hnsw_persist.go`](../../sql/driver/hnsw_persist.go) | `hnswMapMagic`, `vvr1MapMagic`, `hnswFlushDirtyThreshold`, `saveVVR1MapFile`, `loadVVR1MapFile` |
| `PGB1`, BMW, and `BP1S` | [`internal/pgfts/bm25_bp128.go`](https://github.com/thesyncim/vibetin/blob/main/pgfts/bm25_bp128.go), [`internal/pgfts/bm25_bmw_wand.go`](https://github.com/thesyncim/vibetin/blob/main/pgfts/bm25_bmw_wand.go), [`internal/pgfts/config.go`](https://github.com/thesyncim/vibetin/blob/main/pgfts/config.go), [`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go) | `BP128Index`, `UnmarshalBP128Index`, `BP128BMWIndex`, `BMWStats`, `BP128TableIndex`, `DecodeBP128TableIndex` |
| `tin` FTS engine & wire | [`internal/tin/sealed_stream.go`](https://github.com/thesyncim/vibetin/blob/main/tin/sealed_stream.go), [`internal/tin/sealed_stream_write.go`](https://github.com/thesyncim/vibetin/blob/main/tin/sealed_stream_write.go), [`internal/tin/segment.go`](https://github.com/thesyncim/vibetin/blob/main/tin/segment.go), [`internal/tin/snapshot_wire.go`](https://github.com/thesyncim/vibetin/blob/main/tin/snapshot_wire.go), [`internal/tin/seal_wire.go`](https://github.com/thesyncim/vibetin/blob/main/tin/seal_wire.go), [`internal/tin/distributed.go`](https://github.com/thesyncim/vibetin/blob/main/tin/distributed.go) | `CompactDict`, `streamMagic`, `MarshalSegment`, `MarshalSnapshot`, `MarshalSealed`, `ShardStats` |
| `VTRGM001` trigram sidecar | [`internal/trgm/persist.go`](https://github.com/thesyncim/vibetin/blob/main/trgm/persist.go) | `vtrgmHeaderMagic`, `vtrgmFooterMagic`, `Open`, `Save` |
| `VRNG0001` range sidecar | [`internal/rangeidx/persist.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/rangeidx/persist.go) | `vrngHeaderMagic`, `vrngFooterMagic`, `SaveToFile`, `WriteTo` |
| `VGRAPH01` property graph | [`internal/vgraph/format.go`](https://github.com/thesyncim/vibegraph/blob/main/format.go), [`internal/vgraph/reader.go`](https://github.com/thesyncim/vibegraph/blob/main/reader.go), [`internal/vgraph/errors.go`](https://github.com/thesyncim/vibegraph/blob/main/errors.go) | `Magic`, `FormatVersion`, `FormatVersion2`, `FileHeader`, `PayloadHeader`, `EdgeTypeMask` |
| `BFS1` graph traversal stream | [`graph/traversal_stream.go`](https://github.com/thesyncim/vibegraph/blob/main/graph/traversal_stream.go) | `TraversalClient`, `traversalMagic`, `staleRange`, `missingView`, `compressedIDs` |
| `VST1` column stats block | [`internal/storeio/vcs1_stats.go`](../../pkg/storeio/vcs1_stats.go), [`vibecodec/vcs1/vcs1_stats_builder.go`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vcs1/vcs1_stats_builder.go) | `VCS1StatsView`, `VCS1ColumnView`, `VCS1Builder`, `VCS1Kind`, `VCS1CorrEntry`, `VCS1HLLPrecision` |
| `BSI1` bit-sliced index | [`postings/vrp1_bsi.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi.go) | `BSIView`, `BSIScratch`, `ErrBSI1Corrupt`, `openVRP1TrustedInto` |
| `VBD1` string dict BSI | [`postings/vrp1_bsi_dict.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi_dict.go) | `DictBSIView`, `DictBSIScratch`, `DefaultDictBSIMaxCard`, `ErrVBD1Corrupt` |
