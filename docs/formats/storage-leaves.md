# Chapter 1: Physical Storage, Page Layout, and Compression Engines

[Documentation](../README.md) / [Internals and Formats](README.md)

What bytes live on disk, what layouts live in memory, and how does VibeDB pack,
checksum, borrow, and validate rows and columns without relying on Go heap
pointers?

On disk, every durable table page lives inside a fixed 64-byte header,
8-byte Castagnoli CRC32C trailer `SJPAGE00` envelope whose `PageKind` byte
selects exactly one decoder—primarily `VCS1` compact document stripes or `VCLF`
typed columnar leaves, supplemented by fixed-schema `VRS1`/`VRT1`
storage and snapshot-pinned `VSB1` sidecar bundles. In memory, tables use
off-heap anonymous `storemem.Block` regions. Multi-byte integers throughout this
chapter are **little-endian** unless
explicitly stated otherwise, byte ranges are half-open `[start, end)`, and
**CRC32C** always refers to the Castagnoli polynomial (`0x82F63B78` reflected,
shared table in `internal/crc32c.Table`, computed via `storeio.PageChecksum`).

**All formats described here are unstable development formats.**
`SJPAGE00` and `SJINL000` envelopes use `storeio.DevelopmentFormatVersion`
(`0`). The `VCLF` leaf and `VCSD` stripe are identified by their magic bytes
alone and have no version field. Other headers specify their versions below.
Decoders reject unknown magic tags, unsupported versions, non-zero reserved
bits, unknown flags, truncated inputs, trailing bytes, integer overflows,
and checksum mismatches.

---

## 1.1 Storage Architecture and Wiring Status

The table below distinguishes formats wired into the active durable and
in-memory SQL engines from codecs used in specific bridges, benchmarks, or
standalone packages.

```text
SQL and COPY
  ├─ Document rows        → VCS1 compact stripes
  ├─ Typed columns        → VCLF leaves → VCSD stripes
  └─ Fixed-schema tuples  → VRT1 tuples → VRS1 stripes

Durable primary leaves use SJPAGE00 pages with a 64-byte header and
an 8-byte trailer. VSB1 sidecars hold optional indexes and statistics.
```

| Format / Magic | Hex (LE `u32` / bytes) | Role | Wiring status |
| --- | --- | --- | --- |
| `SJPAGE00` | 8 B ASCII | Common physical page envelope | **Live** — every durable page (`pkg/storeio`) |
| `SJINL000` | 8 B ASCII | Inline root superblock (2 copies) | **Live** — dual 4 KiB roots (`pkg/storeio`) |
| `VCS1` (leaf) | `0x31534356` | Compact document primary stripe | **Live** — default `PagePrimaryLeaf` (`store/durable`) |
| `VCLF` | `0x464c4356` | Typed columnar primary leaf | **Live** — columnar `PagePrimaryLeaf` (`store/durable`, `pkg/storeio`) |
| `VCSD` | `0x44534356` | Typed columnar stripe | **Live** — inline and external stripes (`vibecodec/columnbatch`) |
| `VRS1` | `0x31535256` | Fixed-schema compact typed stripe | **Live** — `VRT1` compact primary-leaf stripe format (`pkg/storeio`) |
| `VRT1` | `0x31545256` | Fixed-schema single-row typed tuple | **Live** — `Table.SetTypedTupleSchema` (`store/durable`) |
| `VS` | `0x5356` (2 B) | Structural string/value column (incl. FSST, ALP, VRT1) | **Live** — embedded in `VCS1`, `VRS1` |
| `VTD1` | `0x31445456` | Shared table template + FSST dict | **Live** — referenced by `VCS1` leaves |
| `VFD1` / `VFC1` | `0x31444656` / `0x31434656` | Shared-`TableDict` FSST column | **Live** — embedded in `VCS1` leaves |
| `ALP1` | `0x31504c41` | Adaptive lossless float64 / decimal | **Live** — embedded in `VS`, `VRS1` |
| `VRA1` | `0x31415256` | 8-way interleaved rANS byte codec | **Live** — embedded in `CTR1`, `XCR1` |
| `BWV1` | `0x31565742` | MSB-first ByteSlice integer banks | **Live** — cluster `VZT1` predicate payload |
| `UCT1` | `0x31544355` | Columnar container (`CTR1`/`XCR1`/raw) | **Live** — cluster snapshots and grouped pushdown |
| `CTR1` | `0x31525443` | Unified MDL columnar tree frame | **Live** — backend inside `UCT1` (`vibecodec/codec`) |
| `XCR1` | `0x31524358` | FD-quotient + conditional `VRA1` codec | **Live** — backend inside `UCT1` (`vibecodec/codec`) |
| `AFM1`, `HXP1`, `GSH1`, `CMDL`, `CNCD` | see Section 1.7 | Sub-codecs inside `CTR1` | **Live** — `vibecodec/codec` |
| `VSB1` | `0x31425356` | Snapshot-pinned sidecar bundle (v2) | **Live** — `store/durable` sidecar bundle |
| `VZM1` | `0x314d5a56` | Extent zonemaps | **Live** — `VSB1` section 0 |
| `TBI1` / `BSI1` | `0x31494254` / `0x31495342` | Table numeric bit-sliced index | **Live** — `VSB1` section 1 |
| `TDI1` / `VBD1` | `0x31494454` / `0x31444256` | Table string dictionary BSI | **Live** — `VSB1` section 2 |
| `TVC1` / `VCD1` / `VDF1` | `0x31435654` / `0x31444356` / `0x31464456` | Cross-column delta / FD fold | **Live** — `VSB1` section 3 |
| `VST1` (stats) | `0x31545356` | Table/column stats block | **Live** — `VSB1` section 4 |
| `VRP1` / `VBM1` | `0x31505256` / `0x314d4256` | Hybrid postings / canonical 64K bitmap | **Live** — `BSI1`, bitmap codecs |
| `VSK1` | `0x314b5356` | Smart skip index (Fuse/Token/Trigram) | **Live** — `pkg/storeio` |

> [!NOTE]
> The following legacy tags documented in earlier revisions no longer exist in
> the repository source tree and have been removed from this chapter: `CSC1`,
> `TTD1`, `VPR1`, `DML1`, `VDV1`, `VLD1`, `VCC2`, `VHA1`, `VMH1`, `VPKQ`,
> `HCS1`, `VJS1`, `VER1`, `VBF1`, `VDW1`, `VDP1`, `ISDM`, `VGCB`, and the
> separate 24-byte-header BitWeaving/V vertical layout that previously shared
> the `BWV1` tag. Only the 32-byte-header `BWV1` ByteSlice layout remains.

All historical 4-byte ASCII magic collisions in this layer have been resolved:

| Former tag | Retained format | Renamed format (hex) |
| --- | --- | --- |
| `VCS1` | Compact primary document leaf inside `PagePrimaryLeaf` (`compact_primary_stripe.go`) | **`VST1`** (`0x31545356`) — column statistics block inside `VSB1` section 4 (`vcs1_stats.go`, `vibecodec/vcs1/vcs1_stats_builder.go`; Go symbols retain `VCS1*`) |
| `VFD1` | Shared-`TableDict` FSST string column inside a `VCS1` leaf (`table_dict.go`) | **`VDF1`** (`0x31464456`) — FD dictionary fold inside `TVC1` (`vcc1_correlation.go`, `vcc1_funcdep.go`; Go symbols retain `VFD1*`) |
| `VTD1` | Shared immutable `TableDict` (`table_dict.go`) | **`VTX1`** (`0x31585456`) — interactive MVCC decision record (`internal/distributedtxn/interactive_mvcc.go`) |
| `VSP1` | Format 0 split image archive (`image_archive.go`) | **`VQS1`** (`0x31535156`) — out-of-core query spill block (`query/out_of_core_exec.go`) |

---

## 1.2 Physical Page Envelope (`SJPAGE00`), Checksums, and Direct I/O

Every durable table file begins with two fixed `InlineSuperblockSize` (`4096` B)
root copies identified by `"SJINL000"` (`pkg/storeio/inline_superblock.go`).
All other durable pages use the common `SJPAGE00` envelope
(`pkg/storeio/page.go`). The physical allocation quantum is
`physicalPageQuantum = 4096` B (4 KiB), and `MaxPhysicalPageSize = 64 << 20`
(64 MiB).

### `SJPAGE00` physical page layout

```text
 0                   8       10      12   13      16              20
 +-------------------+--------+-------+----+------+---------------+---------------+
 |    "SJPAGE00"     | ver=0  | hdr=64|Kind| 0x00 |   PageSize    | PayloadLength |
 +-------------------+--------+-------+----+------+---------------+---------------+
 24                                  32                                  40
 +-----------------------------------+-----------------------------------+
 |            Generation             |             LogicalID             |
 +-----------------------------------+-----------------------------------+
 40                                                                      56
 +-----------------------------------------------------------------------+
 |                            StoreID (16 B)                             |
 +-----------------------------------------------------------------------+
 56                                                                      64
 +-----------------------------------------------------------------------+
 |                       reserved (8 B, must be 0)                       |
 +-----------------------------------------------------------------------+
 64                                                      64+PayloadLength
 |                     kind-specific payload bytes                       |
 +-------------------------------------------------------+---------------+
 |            zero padding (must be 0 on seal)           | CRC32C | ~CRC |
 +-------------------------------------------------------+---------------+
                                                          len-8    len-4  len
```

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 8 | ASCII | Magic `"SJPAGE00"` |
| 8 | 2 | `u16` | `pageVersion` (`DevelopmentFormatVersion = 0`) |
| 10 | 2 | `u16` | `PageHeaderSize` (must equal `64`) |
| 12 | 1 | `u8` | `PageKind` (1..20; table below) |
| 13 | 3 | `byte[3]` | Reserved (must be `0`) |
| 16 | 4 | `u32` | `PageSize` (whole multiple of 4096 B; power-of-two except where noted) |
| 20 | 4 | `u32` | `PayloadLength` (`<= PageSize - 64 - 8`) |
| 24 | 8 | `u64` | `Generation` (non-zero; `< 1<<48` for `CopyPageWithGeneration`) |
| 32 | 8 | `u64` | `LogicalID` (non-zero; stable across COW replacement) |
| 40 | 16 | `byte[16]` | `StoreID` (non-zero; prevents cross-file page grafting) |
| 56 | 8 | `byte[8]` | Reserved (must be `0`) |
| 64 | `PayloadLength` | `byte[]` | Payload slice, capacity-clipped by `OpenPage` |
| `64+PayloadLength` | var | `byte[]` | Zero padding (`InitPage`/`SealPage` enforce zero) |
| `PageSize-8` | 4 | `u32` | Castagnoli CRC32C over `[0, PageSize-8)` |
| `PageSize-4` | 4 | `u32` | Bitwise complement `^crc32c` |

### `PageKind` identifiers

`validPageKind` accepts values `PageOverflow` (`1`) through
`PageMigrationRetirementList` (`20`). Most kinds require a power-of-two
`PageSize`; `PageOverflow`, `PagePrimaryLeaf`, `PagePrimaryExactPack`, and
`PagePrimaryExactInventory` accept any whole multiple of `physicalPageQuantum`
(4 KiB) up to `MaxPhysicalPageSize` (64 MiB).

| Value | Constant | Payload role |
| ---: | --- | --- |
| 1 | `PageOverflow` | Continuation extent for values exceeding one home page |
| 2 | `PageIndexPosting` | Packed posting-list page for query-time index |
| 3 | `PageFreeImage` | Base image of free-extent set |
| 4 | `PageFreeDelta` | Per-commit diff in free-set chain |
| 5 | `PageFreeIndex` | Segment index over `PageFreeImage` |
| 6 | `PageCatalogSegment` | Canonical Store catalog segment |
| 7 | `PagePrimaryCatalog` | Hybrid primary graph root (`StateRoot.PrimaryRoot`) |
| 8 | `PagePrimaryLocator` | Tablet local-ID locator (`BucketID` -> leaf ref & slot) |
| 9 | `PageTabletRoute` | Segmented route block over tablet leaves |
| 10 | `PagePrimaryAnchor` | Lexical anchor map fencing `BucketID` intervals |
| 11 | `PagePrimaryLeaf` | Ordered primary leaf (`VCS1` or `VCLF`) |
| 12 | `PagePrimaryExactRoot` | Immutable exact-index root beside primary graph |
| 13 | `PagePrimaryExactLeaf` | Canonical exact-index term leaf (see [Indexes](indexes.md)) |
| 14 | `PagePrimaryExactCatalog` | Depth-bounded exact-index catalog page |
| 15 | `PagePrimaryExactPack` | Packed canonical exact-index leaves |
| 16 | `PagePrimaryExactInventory` | Sorted enumeration of reachable exact-index packs |
| 17 | `PageMigrationExactRun` | External-sort run during online index rebuild |
| 18 | `PageMigrationStagingChain` | Backward link over staged migration extents |
| 19 | `PageMigrationPadding` | Authenticated unused tail quanta in staging extent |
| 20 | `PageMigrationRetirementList` | Extents freed once migration target installs |

### `PageRef` (32 bytes)

Every pointer in the durable table graph is a fixed `PageRefSize = 32` byte
descriptor (`pkg/storeio/state_root.go`) encoding `Offset`, `LogicalID`,
`Generation`, `Length`, and `Kind`.

### Inline Superblock (`SJINL000`)

The two fixed root pages (`InlineSuperblockSize = 4096` B) hold the entire
`StateRoot` payload directly at offset `96` (`inlineSuperblockStateOffset`)
plus a trailing cumulative free-delta run ending at byte `4088`
(`inlineSuperblockChecksumFrom`). Bytes beyond `InlineFreeDelta.count` stay zero
and are validated zero. Spilling when full returns `ErrInlineFreeDeltaFull`.

### Checksums and SIMD Acceleration

`storeio.PageChecksum` delegates to
[`vibekit/pagechecksum`](https://github.com/thesyncim/vibekit/blob/v0.6.0/pagechecksum/pagechecksum.go),
using the Castagnoli polynomial (`vibekit/crc32c.Table`).
- On `amd64` and `arm64` under `go1.27` with `goexperiment.simd`,
  `pagechecksum` folds using hardware carry-less multiply (`PMULL` on ARM64,
  `PCLMULQDQ` / `VPCLMULQDQ` on AMD64).
- All other builds use `hash/crc32.Checksum`.
- In-place page patching uses pure-Go `GF(2)` shift matrices via
  [`vibecodec/crc32cpatch`](https://github.com/thesyncim/vibecodec/blob/v0.5.0/crc32cpatch/crc32cpatch.go)
  (wrapped in `pkg/storeio/crc32c_gf2_patch_impl_test.go`, 4 KiB static table) to
  update the trailer CRC32C in O(1) without re-hashing unchanged bytes.

### Direct I/O and `PageCache`

`OpenPageCacheFile` and `OpenPageCommitFile` (`pkg/storeio/page_file.go`)
accept `DirectOff`, `DirectTry`, and `DirectRequire`. On Linux
(`page_file_linux.go`), `Try` and `Require` reopen the same inode through
`/proc/self/fd/<fd>` with `O_DIRECT` so read policy never mutates the writer's
open file description. On non-Linux targets (`page_file_other.go`),
`DirectRequire` returns `ErrDirectIOUnsupported`.

`PageCache` (`pkg/storeio/page_cache.go`, backed by
[`vibemem/pagecache`](https://github.com/thesyncim/vibemem/blob/v0.3.3/pagecache/cache.go))
stores pages in a fixed off-heap slot arena on Unix (pointer-free slice
fallback elsewhere) with 88-byte pointer-free frame descriptors, S3-FIFO/CLOCK
whole-extent eviction (`small`, `main`, and ghost rings), and optional
zero-rehash admission via `PageCacheOptions.ValidateLoaded`.

---

## 1.3 Compact Document Primary Leaves (`VCS1`)

`VCS1` (`pkg/storeio/compact_primary_stripe.go`) is the default
schema-free document encoding inside `PagePrimaryLeaf`. It groups rows sharing
the same JSON structural skeleton (shape) into columnar scalar streams, using
extent classes rounded up to 4 KiB quanta up to `CommonPrimaryLeafMaxExtentBytes`
(`64 << 10`, 64 KiB). Maximum rows per leaf: `CompactPrimaryStripeMaxRows = 4096`.
Maximum key bytes: `CommonPrimaryLeafMaxKeyBytes = 256`.

For a full codec search where every surviving row comes from the incoming
changes, the merge validates the key order and plans the new values directly.
A partial replacement still decodes the base values needed for the merge.

When a checkpoint tries structural string encoding, the codec leases
temporary storage until it accepts or rejects the candidate. A winning
encoding lives in the builder's output buffer. After the last merged key
lookup, `UnifiedPrimaryLeafBuilder.ClearBorrowed` drops stream and union
references to the source page and dictionaries before the page is released.

### `VCS1` leaf header (40 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCS1"` (`0x31534356`) |
| 4 | 4 | `u32` | `rows` (`0..4096`) |
| 8 | 2 | `u16` | `shapeCount` (`0` iff `rows == 0`; `<= rows`) |
| 10 | 1 | `u8` | `shapeWidth` (bits per row shape code; `bits.Len(shapeCount-1)` without overflow, `bits.Len(shapeCount)` with overflow) |
| 11 | 1 | `u8` | `flags` (bitmask below; unknown bits rejected) |
| 12 | 4 | `u32` | `keyBytes` (length of compressed primary-key stream) |
| 16 | 4 | `u32` | `shapeCodeBytes` (`ceil(rows * shapeWidth / 8)`) |
| 20 | 4 | `u32` | `rankBytes` (`ceil(rows / 64) * shapeCount * 2`) |
| 24 | 4 | `u32` | `shapeBytes` (concatenated shape/template + stream payloads) |
| 28 | 4 | `u32` | `slotBytes` (`0` or `rows` when `rows <= CommonPrimaryLeafWideSlots = 256`) |
| 32 | 2 | `u16` | `summaryCount` (`<= PageCatalogMaxSkipIndexes`; `0` iff `summaryBytes == 0`) |
| 34 | 2 | `u16` | Reserved (must be `0`) |
| 36 | 4 | `u32` | `summaryBytes` (`<= CompactPrimarySummaryMaxBytes`) |

Header flag bits at offset `11`:

| Bit | Constant | Meaning |
| --- | --- | --- |
| 0 | `compactPrimaryHasOverflow` | Overflow bitmap + `PageRef` (`32` B) array present for oversized rows |
| 1 | `compactPrimaryHasStamps` | Per-row `RowStamp` section present |
| 2 | `compactPrimaryHasUnion` | Union-shape layout (`compact_primary_union.go`) |
| 3 | `compactPrimaryHasStructural` | At least one stream uses embedded [`VS` structural encoding](#16-column-compression-codecs-and-frames) |
| 4 | `compactPrimaryHasTableDict` | At least one stream references an external `VTD1` `TableDict` (must be supplied via `OpenCompactPrimaryStripeWithDict`) |
| 5 | `compactPrimaryHasVCC1` | At least one stream uses cross-column correlation (`compactStreamCrossDelta` / `compactStreamCrossFD`) |

Immediately following the 40-byte header:
1. Shape directory: `shapeCount * 4` bytes.
2. Key stream (`keyBytes` B): self-delimiting `compactStream` (12 B header + `2 * dictCount` directory + dict bytes + data).
3. Optional slot permutation (`slotBytes` B, when non-identity and `rows <= 256`).
4. Optional overflow bitmap (`ceil(rows / 8)` B, unused tail bits must be `0`) and `overflowCount * 32` B `PageRef` entries.
5. Packed row shape codes (`shapeCodeBytes` B) and 64-row restart rank table (`rankBytes` B).
6. Shape template/stream data (`shapeBytes` B), summary section (`summaryBytes` B), and optional stamp section.

### Scalar stream kinds (`compact_stream_alias.go`)

Every column stream starts with a 12-byte header: `kind: u8`, `width: u8`,
`dictCount: u16`, `count: u32`, `dictBytes: u16`, `dataBytes: u16`. Restart
stride is `compactStreamRestart = 64` rows so point reads never replay an
unbounded prefix.

| Tag | Constant | Encoding |
| ---: | --- | --- |
| 0 | `compactStreamDictionary` | Value dictionary + packed codes |
| 1 | `compactStreamFront` | Front-coded sorted strings |
| 2 | `compactStreamFOR` | Frame-of-reference integer packing |
| 3 | `compactStreamDelta` | Delta-encoded integers |
| 4 | `compactStreamDate` | Packed calendar dates (`int32` days) |
| 5 | `compactStreamPrefixInt` | Fixed-prefix + packed integer suffix |
| 6 | `compactStreamDeltaPack` | Tightly bit-packed integer deltas |
| 7 | `compactStreamAlphabet` | Restricted-alphabet bit packing |
| 8 | `compactStreamRankAffine` | Rank-affine integer prediction |
| 9 | `compactStreamStructural` | Embedded `VS` column (requires `compactPrimaryHasStructural`) |
| 10 | `compactStreamDictFSST` | Shared `VTD1` FSST column `VFD1`/`VFC1` (requires `compactPrimaryHasTableDict`) |
| 11 | `compactStreamCrossDelta` | Cross-column delta stream (requires `compactPrimaryHasVCC1`) |
| 12 | `compactStreamCrossFD` | Cross-column FD stream (requires `compactPrimaryHasVCC1`) |

### Canonicalization (`unified_canonical_form.go`)

Before encoding, `AppendCanonicalIndexed` and `AppendCanonicalIndexedSpans`
normalize every document into deterministic JSON: object keys sorted stably by
decoded UTF-8 bytes, duplicate keys retained in order, no interstitial
whitespace, canonical string escapes, verbatim number spellings. Callers reuse
`CanonicalWorkspace` for zero-allocation steady-state canonicalization and
receive a borrowed `CanonicalSpanIndex` certificate tying the output directly
to its ordered scalar-hole spans.

### Shared Table Dictionary (`VTD1`, `VFD1`, `VFC1`)

Defined in `pkg/storeio/table_dict.go`:

- **`VTD1` dictionary** (`28` B header + template section + FSST section + `4` B trailing CRC32C):
  `magic("VTD1", 4 B)`, `version(u16=1)`, `flags(u16)`, `gen(u64)`,
  `tplCount(u16)`, `fsstCount(u16)`, `tplSecLen(u32)`, `fsstSecLen(u32)`.
  Maximum entries per table: `MaxTableDictEntries = 0xFFFF` (`TableDictNoneID = 0xFFFF` sentinel).
  Single-template cap: `1 MiB`; single FSST entry cap: `1 + 255 + 255*8 = 2296` B.
- **`VFD1` / `VFC1` column header** (`10` B): `magic(4 B)`, `dictID(u16)`,
  `rows(u32)`, followed by raw offset index and FSST code stream. `"VFC1"`
  guarantees deterministic greedy `fsstTable.encodeRow` output, permitting
  exact compressed-domain `EQ`/`IN` comparisons without decoding.

---

## 1.4 Typed Columnar Primary Leaves (`VCLF`)

When a table stores typed batches directly without JSON framing,
`PagePrimaryLeaf` carries a `VCLF` leaf (`pkg/storeio/columnar_primary_leaf.go`)
wrapping a `VCSD` stripe from `vibecodec/columnbatch`.
`admitColumnarPrimaryLeaf` (`store/durable/store_file_columnar.go`) accepts
empty `VCS1` and empty `VCLF` leaves alike, but fails closed with
`ErrColumnarLeafMismatch` if a non-empty `VCS1` leaf exists in a columnar table.

### `VCLF` primary leaf wrapper (24-byte header, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCLF"` (`0x464c4356`) |
| 4 | 2 | `u16` | Flags. Zero denotes a standard leaf. Bit 0 selects a wide leaf with skip metadata. Bits 1, 2 and 3 select an external stripe, external keys and ordinal keys respectively. |
| 6 | 2 | `u16` | Column count, at most 4,096 |
| 8 | 4 | `u32` | Row count, at most 4,096 on standard leaves or 65,536 on wide leaves |
| 12 | 4 | `u32` | Key section length in bytes |
| 16 | 4 | `u32` | Stripe section length in bytes |
| 20 | 4 | `u32` | Skip section length in bytes, zero on standard leaves |

Sections follow in header order and fill the payload exactly. Only wide leaves
can use bits 1–3. The reader rejects unknown magic values and flags.

**Clustered keys.** A nonempty ordinal run stores its first key as one
big-endian uint64. Row `i` has physical key `base + i`. The last key must
fit in uint64. Ordinals stay inline even when the stripe spills. Lookup
uses subtraction and range scans preserve bytewise prefix and exclusive
bound semantics. A scan that requests keys materializes them in caller
scratch. The SQL primary key remains a column and participates in duplicate
and conflict checks.

**Other sorted keys.** A restart table contains `ceil(rows / 16)`
little-endian uint32 offsets. Each anchor stores `uvarint(len) + key`.
Intervening keys use `(shared<<4 | suffixLen) + suffix` when both counts
are below 15, and `0xFF + uvarint(shared) + uvarint(suffixLen) + suffix`
otherwise. This encoding preserves gaps after filtering.

**External sections.** An overflow reference contains a `PageRef` and
the uint32 logical byte length. An external key reference also includes
the first and last keys, each prefixed by a uint16 length. An external
stripe holds the same directory and data as an inline stripe, with a
4 MiB limit. Wide leaves end in a `WSK1` skip section that can contain
`VTT1` filters.

Leaf payload ceiling is `ColumnarPrimaryLeafMaxPayload = 65536 - 64 - 8 = 65464` B
(`ErrCommonPrimaryLeafFull` if exceeded). Extent sizing rounds up to 4 KiB
quanta via `ColumnarPrimaryLeafExtentClass`.

### Inner `columnbatch` `VCSD` stripe (16-byte header, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCSD"` (`0x44534356`) |
| 4 | 4 | `u32` | `numCols` (`<= MaxBatchCols = 4096`) |
| 8 | 4 | `u32` | `numRows` (`<= MaxBatchRows = 4096`, or `MaxWideStripeRows = 65536` for `ValidateWideStripe`) |
| 12 | 4 | `u32` | CRC32C of bytes 0–11 followed by the directory |

The directory starts at byte 16 and contains one 12-byte entry per column.
Each entry uses little-endian fields.

| Entry offset | Type | Meaning |
| ---: | --- | --- |
| 0 | `u32` | Absolute exclusive end of the column span |
| 4 | `u32` | CRC32C of the complete span, including the name |
| 8 | `u16` | Bits 0–8 hold the name length (0–256), bits 9–10 hold validity flags, bits 11–13 hold the physical type, bits 14–15 must be zero |
| 10 | `u8` | Physical encoding |
| 11 | `i8` | Decimal scale |

The first span begins at `16 + 12 * numCols`. Each subsequent span begins
at the preceding end. The final end equals the stripe length. Each span
contains the name, an optional null bitmap and the encoded data. Validity
flags 0, 1 and 2 mean bitmap present, all valid and all null. Value 3 is
invalid. A bitmap occupies `NullWords(rows) * 8` bytes.

The [directory reader](https://github.com/thesyncim/vibecodec/blob/v0.15.4/columnbatch/stripe_directory.go)
checks prefix integrity and bounds before accessing column bytes. Projected
overflow reads verify each requested span independently. Full validation
checks every span. Compressed operators and scalar decoders use the same
entry offsets. Page checksums remain mandatory.

A `PreparedWideBlock` owns the encoded bytes until its next preparation or
reset. Its worker can reuse `WideBlockScratch` as soon as `Prepare` returns.
Each COPY partition reserves slots in dispatch order. Workers publish into
those slots, and conflict checks wait for the workers. At 64 MiB of staged
blocks a partition waits for outstanding preparation. All blocks stay staged
until commit, so active memory can grow with the size of the transaction.
Publication and abort both join the workers before releasing the blocks.
The shared pool keeps up to eight idle groups, each limited to 256 block
descriptors and 8 MiB of arenas.

During a raw scan, inline stripes, keys and skip views borrow the pinned leaf for
the callback. `AppendStripeInto` copies data into caller-owned storage.
A parallel scan divides consecutive routes among workers on the first use of
its scratch, after a change in worker or route count, or after a worker error.
This gives every worker a chance to size its buffers. Repeated scans claim
individual routes from a shared counter to balance uneven work. All workers
finish before the scan returns and releases the pinned read window.

After page-cache admission, `PeekAdmittedCachedOverflowPage` checks
framing and snapshot bounds. Readers check the declared chain length
and offset against that same view before calling `AppendData`. The view
borrows the pinned page through decompression and LZ4 validation.
Compression and eager validation share up to eight idle byte buffers
of at most 1,088 KiB each. Compression uses a separate pool of up to
eight idle LZ4 compressors.

The overflow page map sizes its prefix from the leaf's column count.
The first reader verifies that width before publishing the directory.
A slot, each active reader and each FIFO record hold independent references.
A key entry owns its immutable restart block. FIFO eviction detaches the
slot only if it still points at that entry. A reader can finish a seek
even after another read has replaced the slot. The last release detaches
the views before returning the entry and its storage.

Single-batch scans read spans directly, including full projections. A full
scan spanning multiple batches gathers the encoded stripe once. A reader
owns its page and column buffers through the last decode. A batch probe
keeps gathered keys until it changes leaves or the session ends.

The [table's overflow storage](../../store/durable/store_file_columnar_memory.go)
leases bytes from VibeMem. On systems with anonymous mappings these bytes
live outside the Go heap. The portable fallback uses the Go heap. Go retains
all pointers, descriptors and references. A table keeps up to eight idle
key entries, eight stripe entries and eight readers. Each idle entry keeps
at most 512 KiB of payload. A reader can keep a 256 KiB page and a 512 KiB
column. One additional reader may keep a full stripe up to 4 MiB and its
page. These idle limits are separate from the active cache budget.
Table close drains idle leases after outstanding reads and cache pins end.
A probe ending late releases its own buffer even if the table has closed.

`columnbatch.Encoding` tags (`1..11`): `EncRaw` (`1`), `EncDeltaFOR` (`2`),
`EncDict` (`3`), `EncRLE` (`4`), `EncConst` (`5`), `EncAllNull` (`6`),
`EncLZ4` (`7`), `EncDoD` (`8`), `EncALP` (`9`), `EncFSST` (`10`),
`EncTemplate` (`11`).

`ScanColumnarInto` and `ScanColumnarParallel` (`store/durable/store_file_columnar.go`)
project only requested column indices directly into reusable pooled
`*columnbatch.Batch` buffers at snapshot isolation with zero JSON decoding.

---

## 1.5 Fixed-Schema Stripes and Typed Tuples (`VRS1`, `VRT1`)

Fixed-schema SQL tables attach an immutable compiled schema via
`Table.SetTypedTupleSchema` (`store/durable/store_file_typed_tuple.go`). All
three formats share the column kind enum (`MaxVRT1StripeColumns = 1024`,
`MaxTypedTupleColumns = 1024`): `1=Int64` (8 B), `2=Float64` (8 B),
`3=Bool` (1 B), `4=Text` (variable), `5=Timestamp` (8 B Unix nanos),
`6=UUID` (16 B raw).

### `VRT1` single-row typed tuple

```text
 0      4    5    6      8               8+bitmapBytes         varOffStart       varDataOff
 +------+----+----+------+---------------+---------------------+-----------------+--------------+
 |"VRT1"|v=1 | 0  | cols | null bitmap   | fixed column slots  | u32 text offsets| text bytes   |
 +------+----+----+------+---------------+---------------------+-----------------+--------------+
```

`bitmapBytes = ceil(colCount / 8)` (bit `i = 1` indicates SQL NULL). Fixed
columns are packed densely in schema order; text columns store `varCount * 4` B
offsets relative to `varDataOff`.

### `VRS1` compact columnar stripe (`pkg/storeio/compact_primary_vrt1.go`)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VRS1"` (`0x31535256`) |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 2 | `u16` | `colCount` in `[1, 1024]` |
| 8 | 4 | `u32` | `rowCount` (`<= MaxVRT1StripeRows = 1<<20`) |
| 12 | `colCount * 8` | `{u32, u32}[]` | `(offset, length)` directory relative to stripe start |
| var | var | `byte[]` | Column blocks; leading byte is `(codec << 1) | hasNulls` |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

Column codecs (`VRT1ColumnCodec`): `0=Const`, `1=FOR`, `2=DeltaFOR`,
`3=BoolPack`, `4=UUIDRaw`, `5=ALP` (embedded `ALP1`), `6=Structural` (embedded
`VS`), `7=TextDict` (`<= 256` entries). When `hasNulls == 1`, a
`ceil(rowCount / 8)` B bitmap (zeroed tail bits enforced) precedes the codec
body.

The historical `TVR1` sidecar envelope and `sql/driver` `VRS1` query/JIT/join
stack have been retired; active `VRT1` typed tuples and `VRS1` compact
primary-leaf stripes remain live in `pkg/storeio` and `store/durable`.

---

## 1.6 Column Compression Codecs and Frames

### `ALP1` adaptive lossless float64 and exact decimal ([`vibecodec/alp`](https://github.com/thesyncim/vibecodec/blob/v0.3.1/alp/alp_codec.go))

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"ALP1"` (`0x31504c41`) |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `mode`: `0=Float64Raw`, `1=Float64FOR`, `2=Float64Delta`, `3=DecimalRaw`, `4=DecimalFOR`, `5=DecimalDelta` |
| 6 | 1 | `u8` | `flags`: bit `0` (`alpFlagHasCRC = 1`) enables trailing CRC32C |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `rows` (`<= alpMaxRows = 1<<24`) |
| 12 | 4 | `u32` | `bodyLen` |
| 16 | `bodyLen` | `byte[]` | `exp`/`fac` in `[0, 18]` (floats) or `scale` in `[0, 18]` (decimals); `posWidth = 2` if `rows <= 65536` else `4` |
| `16+bodyLen` | 0 or 4 | `u32` | Optional Castagnoli CRC32C over `[0, 16+bodyLen)` when `flags & 1 != 0` |

Float64 encoding verifies bit-exactness with
`math.Float64bits(alpReconstruct(q, exp, fac)) == math.Float64bits(v)` so
`-0.0`, NaN payloads, infinities, and subnormals are routed through the
exception stream without precision loss.

### `VS` structural string column and FSST (`pkg/storeio/structural_column.go`, [`vibecodec/structuralfsst`](https://github.com/thesyncim/vibecodec/blob/v0.3.1/structuralfsst/structural_fsst.go))

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 2 | ASCII | Magic `"VS"` (`0x5356`) |
| 2 | 1 | `u8` | Version `1` |
| 3 | 1 | `u8` | `kind`: `0=Raw`, `1=Timestamp`, `2=UUID`, `3=IP`, `4=FSST`, `5=ALP`, `6=VRT1` |
| 4 | 4 | `u32` | `rows` (`<= structuralMaxRows = 1<<24`) |
| 8 | var | `byte[]` | Kind-specific payload |

For `kind = 4` (`StructuralFSST`): `symCnt: u8` (`1..255`), `lens[symCnt]: u8[]`
(each `1..8`), concatenated symbol bytes, raw row offset index (16-row block
offsets), and compressed codes. Code `255` (`fsstEscapeCode`) escapes one
literal byte; trailing `255` or any code `>= symCnt` fails with
`ErrStructuralCorrupt`. `kind = 6` (`StructuralVRT1`) byte-plane-transposes
fixed-schema `VRT1` tuple prefixes with FSST/raw variable tails.

### `BWV1` MSB-first ByteSlice banks (`pkg/storeio/bwv1_byteslice.go`)

Stores integers as contiguous MSB-first byte banks (`banks[firstDiff..7]`) so
range predicates short-circuit at the most significant differing byte. Signed
`int64` keys flip the sign bit (`uint64(v) ^ (1<<63)`) so signed order equals
unsigned lexicographic byte order. Leading constant banks `[0..firstDiff-1]` are
elided.

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"BWV1"` (`0x31565742`) |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `flags`: bit `0` (`bwv1FlagSigned = 1`); bits `1..7` must be `0` |
| 6 | 1 | `u8` | `firstDiff` in `[0, 8]` (`8` = constant; `0` when `count == 0`) |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `count` (`<= MaxUint32`) |
| 12 | 8 | `u64` | `minKey` (order-preserving; `<= maxKey`) |
| 20 | 8 | `u64` | `maxKey` |
| 28 | 4 | `u32` | Reserved (must be `0`) |
| 32 | `count * stored` | `byte[]` | `stored = 0` if `count == 0 \|\| firstDiff == 8`, else `8 - firstDiff` banks |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

SIMD scan kernels reside in `bwv1_byteslice_simd_amd64.go` and
`bwv1_byteslice_simd_arm64.go`.

### `VRA1` 8-way interleaved rANS (`pkg/storeio/rans_column_codec.go`)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VRA1"` (`0x31415256`) |
| 4 | 1 | `u8` | `mode`: `0=Raw`, `1=Const`, `2=RANS`, `3=DeltaRANS`, `4=XorRANS` |
| 5 | 1 | `u8` | `flags` (must be `0`) |
| 6 | 4 | `u32` | `origLen` |
| 10 | var | `byte[]` | Mode payload (`ransProbBits = 12`, `ransScale = 4096`, `ransL = 65536`, `ransLanes = 8`) |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

---

## 1.7 Multi-Column Codecs (`vibecodec/codec`)

The cluster uses `vibecodec/codec` for snapshot chunks and grouped
pushdown results. These containers have separate header and body checksums.

### `UCT1` unified MDL-racing container (`unified_table_codec.go`)

`EncodeUnifiedTableInto` races `CTR1` (null-free tables, including `Float64`),
`XCR1` (`Int64`/`Bytes`, including nullable columns), and `Raw` fallback,
emitting the strictly smallest frame.

```text
 0      4    5       6      8      12        16          20               20+bodyLen
 +------+----+-------+------+------+---------+-----------+----------------+----------+
 |"UCT1"|v=1 |backend|flags0| rows | bodyLen | headerCRC | backend payload| bodyCRC  |
 +------+----+-------+------+------+---------+-----------+----------------+----------+
```

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"UCT1"` (`0x31544355`) |
| 4 | 1 | `u8` | `UnifiedTableVersion = 1` |
| 5 | 1 | `u8` | `backend`: `0=Raw`, `1=CTR1`, `2=XCR1` |
| 6 | 2 | `u16` | `flags` (must be `0`) |
| 8 | 4 | `u32` | `rows` (`<= MaxUint32`) |
| 12 | 4 | `u32` | `bodyLen` |
| 16 | 4 | `u32` | `headerCRC`: Castagnoli CRC32C over `[0, 16)` |
| 20 | `bodyLen` | `byte[]` | Complete backend frame (or raw columns) |
| `20+bodyLen` | 4 | `u32` | `bodyCRC`: Castagnoli CRC32C over `[20, 20+bodyLen)` |

### `CTR1` unified MDL columnar tree (`tree.go`)

24-byte header (`magic="CTR1"`, `ver=1`, `0, 0, 0`, `rows: u32`, `cols: u32`,
`bodyLen: u32`, `headerCRC: u32` over `[0, 20)`) + body + 4-byte `bodyCRC`.
Supports 15 per-column strategies (`TreeStrategy`): `StratRaw`, `StratRANS`,
`StratFOR`, `StratFORRANS`, `StratDeltaFORRANS`, `StratDictRANS`,
`StratDiffPred`, `StratRatioPred`, `StratSumPred`, `StratScaledInt`,
`StratHexPack`, `StratShredRANS`, `StratCondRANS`, `StratDotQuad`, `StratAFM1`.
Dictionary caps: `treeMaxDictInt = 4096`, `treeMaxDictStr = 8192`.

### `XCR1` FD-quotient and conditional `VRA1` (`fd_quotient_xcr1.go`)

20-byte header (`magic="XCR1"`, `ver=1`, `flags=0`, `rows: u32`,
`colCount: u16` (`<= 1024`), `bodyLen: u32`, `headerCRC: u32` over `[0, 16)`)
+ per-column blocks + 4-byte `bodyCRC`. Each column (`1=Bytes`, `2=Int64`)
races `Raw`, `VRA1`, `FOR`, `Dict` (`<= 4096`), `FDCat` (parent modal map +
optional exception bitmap/codes), and `FDIntResidual` (`VRA1`-compressed ZigZag
residuals). `xcrNoParent = 0xFFFF`; `xcrMaxFDParents = 6`.

### `CTR1` sub-codecs and sibling codec frames

| Magic | Header | CRC32C | Source | Key parameters / limits |
| --- | --- | --- | --- | --- |
| `AFM1` | 24 B (`ver=1`, `mode`, `exp`, `fac`, `count`, `patches`, `bodyLen`) | hdr `[20,24)` + body trailer | `alp_markov.go` | Modes: `Raw`, `Const`, `RANS`, `ByteXORRANS`, `ByteDeltaRANS`, `ALP` |
| `HXP1` | 28 B (`ver=1`, `flags`, `fixedLen:u16`, `n`, `dashMask:u64`, `bodyLen`) | hdr `[24,28)` + body trailer | `hex_pack.go` | Flags: `Upper`, `FixedLen`, `HasDash` (4-bit nibble packing) |
| `GSH1` | 28 B (`ver=1`, `mode`, `tidBits`, `0`, `rows`, `tpls`, `fbs`, `bodyLen`) | hdr `[24,28)` + body trailer | `shred.go` | `ShredMaxTemplates = 4096`, `ShredMaxSegs = 32` |
| `CMDL` | 24 B (`ver=1`, `0`, `maxInDeg=2`, `maxDepth=3`, `epoch:u64`, `cols`, `0`) | trailing 4 B over `[0, len-4)` | `cond_mdl.go` | Bayes-net DAG, `cmdlMaxCols = 256`, `cmdlMaxArena = 1<<22` |
| `CNCD` | 28 B (`ver=1`, `bitWidth`, `parentCount`, `0`, `rows`, `cardY`, `packedLen`, `patchBMLen`, `patchCount`) | trailing 4 B over `[0, len-4)` | `cond.go` | `DecodeCodeAt`: `<= 3` lookups for non-patched rows |

---

## 1.8 Sidecar Bundle (`VSB1`), Correlation, Bitmaps, and Skip Indexes

### `VSB1` snapshot-pinned sidecar bundle (`pkg/storeio/vsb1_sidecar_bundle.go`)

`VSB1` (version `2`) bundles five optional snapshot-pinned sections in one
atomic, mmap-loadable file bounded by `vsbMaxFileBytes = (1<<31) - 1`.

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VSB1"` (`0x31425356`) |
| 4 | 1 | `u8` | Version `2` |
| 5 | 3 | `byte[3]` | Flags / reserved (must be `0`) |
| 8 | 16 | `byte[16]` | `StoreID` |
| 24 | 8 | `u64` | `Generation` |
| 32 | 28 | mixed | `PrimaryRoot`: `Offset(8)`, `LogicalID(8)`, `Generation(8)`, `Length(4)` |
| 60 | 1 | `u8` | `PrimaryRoot.Kind` |
| 61 | 3 | `byte[3]` | Padding (must be `0`) |
| 64 | 8 | `u64` | `FileEnd` |
| 72 | 8 | `u64` | `RowCount` |
| 80 | 8 | `u64` | Reserved (must be `0`) |
| 88 | 40 | `5 * {u32, u32}` | Section table: `[0] VZM1`, `[1] TBI1`, `[2] TDI1`, `[3] TVC1`, `[4] VST1` |

Sections must be strictly contiguous starting at byte `128` with zero gaps and
zero trailing bytes before the 4-byte LE Castagnoli CRC32C over `[0, len-4)`.

Durable section wrappers in `store/durable/`:
- `TBI1` (`80` B header + CRC32C, `store_file_bsi.go`): wraps `BSI1` columns.
- `TDI1` (`80` B header + CRC32C, `store_file_bsi_dict.go`): wraps `VBD1` columns.
- `TVC1` (`84` B header + CRC32C, `store_file_vcc1.go`): wraps `VCD1`/`VDF1` entries.

### Embedded sidecar payloads

- **`VZM1`** (`zonemap_table.go`): `16` B header (`"VZM1"`, `ver=1`, `0`,
  `cols: u16`, `leaves: u32`, `namesLen: u32`) + column-major kinds/names/bounds
  + `4` B CRC32C.
- **`VCD1`** ([`vibecodec/vcd1`](https://github.com/thesyncim/vibecodec/blob/v0.3.2/vcd1/vcd1.go), `vcc1_correlation.go`): `32` B header (`"VCD1"`, `ver=1`,
  `bitWidth`, `flags` bit0=`HasNullB`, `0`, `rows`, `minDelta: i64`,
  `excCount`, `nullVRPLen`, `packedLen`) + packed deltas + exceptions + optional
  `VRP1` + `4` B CRC32C.
- **`VDF1` (correlation)** ([`vibecodec/vdf1`](https://github.com/thesyncim/vibecodec/blob/v0.3.2/vdf1/vdf1.go), `vcc1_funcdep.go`): `28` B
  header (`"VDF1"`, `0x31464456` LE, `ver=1`, `0[3]`, `rows`, `cardA`, `cardB`,
  `excCount`, `dataBLen`) + `fdMap[cardA]` (`VFDNullCode = 0xFFFFFFFF`) +
  `offsetsB[cardB+1]` + `dataB` + exceptions + `4` B CRC32C. Default exception
  cap: `DefaultVFDMaxExcPct = 5`. Go symbol names retain `VFD1*` identifiers
  (`OpenVFD1Into`, `VFDNullCode`, `DefaultVFDMaxExcPct`, `VCS1CorrFlagVFD1`).
- **`VRP1`** (`roaring_postings.go`): `20` B header (`"VRP1"`, `ver=1`,
  `flags=0`, `rsv=0`, `chunkCount`, `totalCard: u64`) + `12` B directory entries
  (`0=Array`, `1=Bitmap`, `2=Run`, `3=EliasFano`) + payloads + `4` B CRC32C.
- **`BSI1`** (`vrp1_bsi.go`): `32` B header (`"BSI1"`, `ver=1`,
  `bitWidth` 0..64, `0`, `0`, `rows`, `minVal: i64`, `maxVal: i64`, `ebmLen`) +
  slice lengths + `VRP1` `ebm` + `VRP1` bit slices + `4` B CRC32C.
- **`VBD1`** (`vrp1_bsi_dict.go`): `24` B header (`"VBD1"`, `ver=1`, `0`, `0`,
  `rows`, `card`, `dataLen`, `bsiLen`) + `offsets` + ascending strings + `BSI1`
  + `4` B CRC32C.
- **`VST1` (stats)** (`vcs1_stats.go`, `vibecodec/vcs1/vcs1_stats_builder.go`): `32` B header
  (`"VST1"`, `0x31545356` LE, `ver=1`, `flags=0`, `colCount <= 1024`,
  `rowCount: u64`, `corrCount <= 4096`, `rsv=0`, `payloadLen`,
  `generation: u64`) + `16` B col directory + `48` B col headers (optional
  1024 B HLL `p=10`, `<= 64` histogram buckets, `<= 8` MCVs) + `24` B
  correlation table + `4` B CRC32C. Go exported symbols retain `VCS1*` names
  (`VCS1StatsView`, `VCS1Builder`, `OpenVCS1Into`, `OpenVCS1Stats`,
  `VSB1.VCS1`).
- **`VBM1`** (`internal/bitmap/codec.go`): `28` B header (`"VBM1"`, `ver=1`,
  `0[3]`, `card`, `chunkCount`, `arrLen`, `bmpLen`, `runLen`) + `16` B chunk
  entries (`0=Array`, `1=Bitmap`, `2=Run`) + slabs + `4` B CRC32C.
- **`VSK1`** (`vsk1_smart_skip_index.go`): `32` B header (`"VSK1"`, `ver=1`,
  `numCols` 1..64, `bboxDims` 0/2/3, `flags` bit0=`VSK1FlagHilbert`, `numLeaves`,
  `totalRows`, `rsv=0`, `metaLen`, `filterLen`, header CRC `[28,32)` over
  `hdr[0:28] ∥ payload[32:]`). Per-`(leaf, col)` descriptor is `36` B. Filter
  kinds: `0=None`, `1=Single`, `2=Fuse8`, `3=Fuse16`, `4=TokenFuse8`,
  `5=TrigramFuse8`. Col flag bit `3` marks `VSK1ColHasFoldToASCII`.

---

## 1.9 In-Memory Engines and Off-Heap Storage

`storemem.Allocate` allocates zeroed regions outside the Go heap on Unix
and uses pointer-free slices on other platforms. The store uses these
blocks for mapped documents, keys, packed indexes and durable scratch.
`storemem.MappedBytes()` reports mapped memory. `Block.Close` is idempotent
and retains the mapping metadata on release error so callers can retry.

---

## 1.10 Concurrency, Ownership, and Lifetime Rules

From `store/durable/OWNERSHIP.md` and `pkg/storeio/page_cache.go`:

- **File ownership:** if the caller supplied an `*os.File` to `Create` or `Open`,
  the caller closes it **only after** `table.CloseCompleted()` returns `true`.
  For `OpenDatabase`, the database owns and closes its files. Never read, seek,
  truncate, lock, rename, or unlink a borrowed file.
- **Borrowed views and callbacks:** `OpenPage`, `AdmittedCachedCompactPrimaryStripe`,
  `AdmittedCachedColumnarPrimaryLeaf`, `DecodeCascadeBytesViewInto`,
  `RangeRaw`, and `ColumnarKeys` return slices aliasing internal buffers or
  `PageCache` arena slots. Copy bytes before returning from callbacks or closing
  snapshots; keeping a Go slice reachable does **not** prevent page reuse.
- **Snapshots and write batches:** each `Snapshot` / `DatabaseSnapshot` belongs
  to one caller and must be closed on every exit path. `WriteBatch` is valid
  only within its callback on a single goroutine.
- **PageCache pin discipline:** `tryPinFrameReady` reads atomic `pins`/`epoch`
  as an Add-first seqlock pair while holding no frame lock. Mutations transition
  the frame to `pageCacheExclusive` under `frame.lock`. Pre-parsed
  `compactStripeHeaderCacheEntry` entries store only integer offsets—never Go
  pointers—so recycled buffers cannot be aliased.
- **Scratch confinement:** `*Scratch`, `*Builder`, `*StripeEncoder`, and
  `CanonicalWorkspace` instances are single-goroutine reusable workspaces; warm
  reuse with `dst[:0]` yields zero steady-state heap allocations.

---

## 1.11 Hard Limits and Sentinel Errors

| Limit / Error | Value / package | Enforced by |
| --- | --- | --- |
| `physicalPageQuantum` / `InlineSuperblockSize` | `4096` B | `pkg/storeio` |
| `MaxPhysicalPageSize` | `64 MiB` | `pkg/storeio` |
| `CommonPrimaryLeafMaxExtentBytes` | `64 KiB` | `pkg/storeio` |
| `CommonPrimaryLeafMaxKeyBytes` | `256` B | `pkg/storeio` |
| `CompactPrimaryStripeMaxRows` / `ColumnarPrimaryLeafMaxRows` / `MaxBatchRows` | `4096` | `pkg/storeio`, `vibecodec/columnbatch` |
| `MaxWideStripeRows` | `65536` | `vibecodec/columnbatch` |
| `MaxBatchCols` | `4096` | `vibecodec/columnbatch` |
| `MaxVRT1StripeColumns` / `MaxTypedTupleColumns` | `1024` | `pkg/storeio`, `store/durable` |
| `MaxVRT1StripeRows` | `1 << 20` | `pkg/storeio` |
| `alpMaxRows` / `structuralMaxRows` | `1 << 24` | `pkg/storeio` |
| `vpc2MaxFrameLen` / `vpc2MaxRawBody` / `stripeMaxArenaSize` | `64 MiB` | `pkg/storeio`, `vibecodec/columnbatch` |
| `vsbMaxFileBytes` | `(1 << 31) - 1` | `pkg/storeio` |
| `ErrPageCorrupt`, `ErrPageCacheClosed`, `ErrPageCachePinned`, `ErrPageCacheReference`, `ErrPageLeaseClosed`, `ErrDirectIOUnsupported` | `pkg/storeio` | Page envelope, cache, direct I/O |
| `ErrSuperblockCorrupt`, `ErrSuperblockNotFound`, `ErrSuperblockConflict`, `ErrInlineFreeDeltaFull` | `pkg/storeio` | Superblocks & inline free delta |
| `ErrCommonPrimaryLeafCorrupt`, `ErrCommonPrimaryLeafFull` | `pkg/storeio` | `VCS1` / `VCLF` leaves |
| `ErrColumnarLeafMismatch`, `ErrColumnarSchemaMismatch` | `store/durable` | Mixed `VCS1`/`VCLF` guard |
| `ErrCompactVRT1Corrupt`, `ErrCompactVRT1Schema`, `ErrCompactVRT1Type`, `ErrTypedTupleCorrupt`, `ErrTypedTupleSchema`, `ErrTypedTupleType` | `pkg/storeio`, `store/durable` | `VRS1`, `VRT1` |
| `ErrALPCorrupt`, `ErrALPWrongMode`, `ErrStructuralCorrupt`, `ErrStructuralWrongKind`, `ErrBWV1Corrupt`, `ErrRANSCorrupt`, `ErrTableDictCorrupt` | `pkg/storeio` | Column codecs & `VTD1` |
| `ErrUnifiedTableCorrupt`, `ErrTreeCorrupt`, `ErrXCR1Corrupt`, `ErrHexPackCorrupt` | `vibecodec/codec` | `UCT1`, `CTR1`, `XCR1`, `HXP1` |
| `ErrVSB1Corrupt`, `ErrVSK1Corrupt` | `pkg/storeio` | Sidecar bundle & skip index |

---

## 1.12 Source Map

- **Page envelope, checksums, direct I/O, cache:**
  [`page.go`](../../pkg/storeio/page.go) (`InitPage`, `SealPage`, `OpenPage`, `PageKind`),
  [`superblock.go`](../../pkg/storeio/superblock.go) (`physicalPageQuantum`, `MaxPhysicalPageSize`),
  [`inline_superblock.go`](../../pkg/storeio/inline_superblock.go) (`InlineFreeDelta`),
  [`page_file.go`](../../pkg/storeio/page_file.go) (`OpenPageCacheFile`, `OpenPageCommitFile`),
  [`page_file_linux.go`](../../pkg/storeio/page_file_linux.go),
  [`page_file_other.go`](../../pkg/storeio/page_file_other.go),
  [`vibekit/pagechecksum`](https://github.com/thesyncim/vibekit/blob/v0.6.0/pagechecksum/pagechecksum.go),
  [`crc32c_gf2_patch_impl_test.go`](../../pkg/storeio/crc32c_gf2_patch_impl_test.go),
  [`page_cache.go`](../../pkg/storeio/page_cache.go) (`PageCache`, `PageCacheOptions`),
  [`OWNERSHIP.md`](../../store/durable/OWNERSHIP.md).
- **`VCS1` compact document leaves & `VTD1`:**
  [`compact_primary_stripe.go`](../../pkg/storeio/compact_primary_stripe.go) (`CompactPrimaryStripeView`, `OpenCompactPrimaryStripeWithDict`),
  [`compact_primary_stripe_encode.go`](../../pkg/storeio/compact_primary_stripe_encode.go),
  [`compact_stream_alias.go`](../../pkg/storeio/compact_stream_alias.go),
  [`unified_canonical_form.go`](../../pkg/storeio/unified_canonical_form.go) (`AppendCanonicalIndexed`, `CanonicalSpanIndex`),
  [`table_dict.go`](../../pkg/storeio/table_dict.go) (`TableDict`).
- **`VCLF` leaves and `VCSD` stripes**
  [`columnar_primary_leaf.go`](../../pkg/storeio/columnar_primary_leaf.go) (`ColumnarPrimaryLeafBuilder`, `EncodeBestColumnarPrimaryLeaf`),
  [`store_file_columnar.go`](../../store/durable/store_file_columnar.go) (`ScanColumnarInto`, `ScanColumnarParallel`),
  [`stripe_codec.go`](https://github.com/thesyncim/vibecodec/blob/v0.15.4/columnbatch/stripe_codec.go) (`StripeMagic`, `ValidateStripe`, `ValidateWideStripe`),
  [`stripe_directory.go`](https://github.com/thesyncim/vibecodec/blob/v0.15.4/columnbatch/stripe_directory.go) (`OpenStripeDirectory`, `StripeDirectory.DecodeChunkInto`),
  [`stripe_codec_encode.go`](https://github.com/thesyncim/vibecodec/blob/v0.15.4/columnbatch/stripe_codec_encode.go) (`StripeEncoder`),
  [`batch.go`](https://github.com/thesyncim/vibecodec/blob/v0.15.4/columnbatch/batch.go) (`MaxBatchRows`, `MaxWideStripeRows`, `MaxBatchCols`).
- **`VRS1` / `VRT1` fixed-schema storage:**
  [`compact_primary_vrt1.go`](../../pkg/storeio/compact_primary_vrt1.go) ([`vibecodec/vrs1`](https://github.com/thesyncim/vibecodec/blob/v0.5.0/vrs1/vrs1.go): `VRT1Schema`, `CompileVRT1Schema`, `CompactVRT1Stripe`),
  [`store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go) (`TypedTupleSchema`, `SetTypedTupleSchema`).
- **Column compression codecs (`pkg/storeio/`):**
  [`alp_codec.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.1/alp/alp_codec.go) (`ALPView`, `ALPMode`),
  [`structural_column.go`](../../pkg/storeio/structural_column.go) (`StructuralColumn`, `StructuralKind`),
  [`structural_fsst.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.1/structuralfsst/structural_fsst.go),
  [`bwv1_byteslice.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/bwv1/bwv1_byteslice.go) (`BWV1Column`, `EncodeBWV1Int64`),
  [`rans_column_codec.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/rans/rans_column_codec.go) (`RANSMode`, `RANSScratch`).
- **Multi-column codecs (`vibecodec/codec`)**
  [`unified_table_codec.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/unified_table_codec.go) (`UnifiedTableMagic`, `EncodeUnifiedTableInto`),
  [`tree.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/tree.go) (`TreeMagic`, `TreeFrame`, `TreeStrategy`),
  [`fd_quotient_xcr1.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/fd_quotient_xcr1.go) (`XCR1Magic`, `XCR1Mode`),
  [`alp_markov.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/alp_markov.go) (`ALPMagic`),
  [`hex_pack.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/hex_pack.go) (`HexPackMagic`),
  [`shred.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/shred.go) (`ShredMagic`),
  [`cond_mdl.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/cond_mdl.go) (`OpenCondModel`),
  [`cond.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/cond.go) (`OpenCondColumn`).
- **Sidecars, correlation, bitmaps, skip indexes:**
  [`vsb1_sidecar_bundle.go`](../../pkg/storeio/vsb1_sidecar_bundle.go) (`VSB1View`),
  [`zonemap_table.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/zonemap/zonemap_table.go),
  [`vcd1.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.2/vcd1/vcd1.go),
  [`vdf1.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.2/vdf1/vdf1.go),
  [`vcc1_correlation.go`](../../pkg/storeio/vcc1_correlation.go),
  [`vcc1_funcdep.go`](../../pkg/storeio/vcc1_funcdep.go),
  [`roaring_postings.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/roaring_postings.go),
  [`vrp1_bsi.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi.go),
  [`vrp1_bsi_dict.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi_dict.go),
  [`vcs1_stats.go`](../../pkg/storeio/vcs1_stats.go),
  [`vibecodec/vcs1/vcs1_stats_builder.go`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vcs1/vcs1_stats_builder.go),
  [`vsk1_smart_skip_index.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/smartskip/vsk1_smart_skip_index.go),
  [`store_file_bsi.go`](../../store/durable/store_file_bsi.go),
  [`store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go),
  [`store_file_vcc1.go`](../../store/durable/store_file_vcc1.go),
  [`codec.go`](https://github.com/thesyncim/vibekit/blob/main/bitmap/codec.go).
- **In-memory engines:**
  [`store.go`](../../store/store.go),
  [`block.go`](../../internal/storemem/block.go) (`Block`, `MappedBytes`).
