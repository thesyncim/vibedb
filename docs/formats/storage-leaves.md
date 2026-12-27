# Chapter 1: Physical Storage, Page Layout, and Compression Engines

[Documentation](../README.md) / [Internals and Formats](README.md)

What bytes live on disk, what layouts live in memory, and how does VibeDB pack,
checksum, borrow, and validate rows and columns without relying on Go heap
pointers?

On disk, every durable table page lives inside a fixed 64-byte header,
8-byte Castagnoli CRC32C trailer `SJPAGE00` envelope whose `PageKind` byte
selects exactly one decoder—primarily `VCS1` compact document stripes or `VCSB`
typed columnar leaves, supplemented by fixed-schema `VRS1`/`VRT1`/`TVR1`
storage and snapshot-pinned `VSB1` sidecar bundles. In memory, tables use
off-heap anonymous `storemem.Block` regions, L1-resident `InMemColumnarTable`
micro-stripes, and hybrid hot/sealed `PAX1` blocks wrapping `UCT1` columnar
frames. Multi-byte integers throughout this chapter are **little-endian** unless
explicitly stated otherwise, byte ranges are half-open `[start, end)`, and
**CRC32C** always refers to the Castagnoli polynomial (`0x82F63B78` reflected,
shared table in `internal/crc32c.Table`, computed via `storeio.PageChecksum`).

**All formats described here are unstable development formats.**
`storeio.DevelopmentFormatVersion` is `0` for `SJPAGE00`/`SJINL000` envelopes,
and leaf/codec headers use version byte `1` (or `2` for `VSB1`). Decoders fail
closed on unknown magic tags, unsupported versions, non-zero reserved or flag
bits, truncated inputs, trailing bytes, integer overflows, and checksum
mismatches.

---

## 1.1 Storage Architecture and Wiring Status

The table below distinguishes formats wired into the active durable and
in-memory SQL engines from codecs used in specific bridges, benchmarks, or
standalone packages.

```text
+-----------------------------------------------------------------------------+
|                            SQL / Driver Layer                               |
|  VCS1 docs  |  VCSB columnar  |  VRS1/TVR1 fixed-schema  |  PAX1/InMem RAM  |
+------+------+--------+--------+------------+-------------+---------+--------+
       |               |                     |                       |
       v               v                     v                       v
+--------------+ +--------------+   +-----------------+    +------------------+
| PagePrimary  | | PagePrimary  |   | TVR1 sidecar    |    | internal/paxblock|
| Leaf: "VCS1" | | Leaf: "VCSB" |   | envelope + VRS1 |    | hot -> "PAX1"    |
| (compact     | | (columnbatch |   | + VRT1 tuples   |    | wrapping "UCT1"  |
|  shapes, VS, | |  StripeEnc)  |   | + VLI2 PK index |    | ("CTR1" / "XCR1" |
|  VTD1/VFD1)  | |              |   |                 |    |  / Raw) + BFF1   |
+------+-------+ +------+-------+   +--------+--------+    +------------------+
       |                |                    |
       +--------+-------+                    |
                v                            v
+-------------------------------+  +------------------------------------------+
| SJPAGE00 Envelope (64B + 8B)  |  | Optional VSB1 v2 Snapshot Sidecar Bundle |
| PageCache (off-heap / S3-FIFO)|  | VZM1 | TBI1/BSI1 | TDI1/VBD1 | TVC1/VCD1 |
| Direct I/O on Linux (O_DIRECT)|  |      |           |           | VCS1 stats|
+-------------------------------+  +------------------------------------------+
```

| Format / Magic | Hex (LE `u32` / bytes) | Role | Wiring status |
| --- | --- | --- | --- |
| `SJPAGE00` | 8 B ASCII | Common physical page envelope | **Live** — every durable page (`internal/storeio`) |
| `SJINL000` | 8 B ASCII | Inline root superblock (2 copies) | **Live** — dual 4 KiB roots (`internal/storeio`) |
| `VCS1` (leaf) | `0x31534356` | Compact document primary stripe | **Live** — default `PagePrimaryLeaf` (`store/durable`) |
| `VCSB` | `0x42534356` | Typed columnar primary leaf | **Live** — columnar `PagePrimaryLeaf` (`store/durable`, `internal/columnbatch`) |
| `VRS1` | `0x31535256` | Fixed-schema compact typed stripe | **Live** — SQL fixed-schema fast path (`sql/driver`, `store/durable`) |
| `VRT1` | `0x31545256` | Fixed-schema single-row typed tuple | **Live** — `Table.SetTypedTupleSchema` (`store/durable`) |
| `TVR1` | `0x31525654` | Snapshot-pinned `VRS1` envelope | **Live** — `TableVRS1Index` persistence (`store/durable`) |
| `VS` | `0x5356` (2 B) | Structural string/value column (incl. FSST, ALP, VRT1) | **Live** — embedded in `VCS1`, `VRS1` |
| `VTD1` | `0x31445456` | Shared table template + FSST dict | **Live** — referenced by `VCS1` leaves |
| `VFD1` / `VFC1` | `0x31444656` / `0x31434656` | Shared-`TableDict` FSST column | **Live** — embedded in `VCS1` leaves |
| `ALP1` | `0x31504c41` | Adaptive lossless float64 / decimal | **Live** — embedded in `VS`, `VRS1`, `VPC2`, `VPK1` |
| `VRA1` | `0x31415256` | 8-way interleaved rANS byte codec | **Live** — embedded in `VPC2`, `CTR1`, `XCR1` |
| `VPC2` | `0x32435056` | Per-column codec cascade frame | **Live** — `VPK1` decode/encode & `pgwire` edge tunnel (`vzw1_edge_tunnel.go`) |
| `BWV1` | `0x31565742` | MSB-first ByteSlice integer banks | **Live (optional/codec)** — `internal/storeio`, embedded in `VPK1` |
| `VPK1` / `VPTD` | `0x314b5056` / `0x44545056` | Binary relational leaf / shared FSST dict | **Not wired into `store/durable` pages** — used by `bench/olapbench/clickbench_tpch.go`, `internal/parquet/parquet.go`, and `pgwire/vzw1_edge_tunnel.go` |
| `VPT2` | `0x32545056` | Multi-leaf `VPK1` + `VLI2` container | **Not wired into `store/durable` pages** — used by `bench/olapbench/clickbench_tpch.go` and `internal/parquet/parquet.go` |
| `UCT1` | `0x31544355` | MDL-racing container (`CTR1`/`XCR1`/Raw) | **Live** — `PAX1`, `internal/colwire`, `internal/replicatedstate`, `shardservice`, `sql/driver/memory_fast_exec.go` |
| `CTR1` | `0x31525443` | Unified MDL columnar tree frame | **Live** — backend inside `UCT1` (`internal/codec`) |
| `XCR1` | `0x31524358` | FD-quotient + conditional `VRA1` codec | **Live** — backend inside `UCT1` (`internal/codec`) |
| `AFM1`, `HXP1`, `GSH1`, `CMDL`, `CNCD` | see Section 1.7 | Sub-codecs inside `CTR1` | **Live** — `internal/codec` |
| `FRL1` | `0x314c5246` | Cross-column formula synthesis frame | **Codec library** — `internal/codec/formula_synth.go` |
| `PAX1` | `0x31584150` | Sealed hybrid in-memory block | **Live** — `store/pax_table.go`, `store/inmem_columnar.go`, `sql/driver/memory_pax_exec.go` |
| `VSB1` | `0x31425356` | Snapshot-pinned sidecar bundle (v2) | **Live** — `store/durable` sidecar bundle |
| `VZM1` / `VZM2` | `0x314d5a56` / `0x324d5a56` | Extent zonemaps / Morton-Hilbert pruner | **Live** — `VSB1` section 0 / clustering |
| `TBI1` / `BSI1` | `0x31494254` / `0x31495342` | Table numeric bit-sliced index | **Live** — `VSB1` section 1 |
| `TDI1` / `VBD1` | `0x31494454` / `0x31444256` | Table string dictionary BSI | **Live** — `VSB1` section 2 |
| `TVC1` / `VCD1` / `VFD1` | `0x31435654` / `0x31444356` / `0x31444656` | Cross-column delta / FD fold | **Live** — `VSB1` section 3 |
| `VCS1` (stats) | `0x31534356` | Table/column stats block | **Live** — `VSB1` section 4 |
| `VRP1` / `VBM1` | `0x31505256` / `0x314d4256` | Hybrid postings / canonical 64K bitmap | **Live** — `BSI1`, bitmap codecs |
| `VSK1` | `0x314b5356` | Smart skip index (Fuse/Token/Trigram) | **Live** — `internal/storeio` |
| `VCSW` | `0x57534356` | Copy-on-write column-swap chunk | **Codec library** — `internal/storeio/column_swap_update.go` |

> [!NOTE]
> The following legacy tags documented in earlier revisions no longer exist in
> the repository source tree and have been removed from this chapter: `CSC1`,
> `TTD1`, `VPR1`, `DML1`, `VDV1`, `VLD1`, `VCC2`, `VHA1`, `VMH1`, `VPKQ`,
> `HCS1`, `VJS1`, `VER1`, `VBF1`, `VDW1`, `VDP1`, `ISDM`, `VGCB`, and the
> separate 24-byte-header BitWeaving/V vertical layout that previously shared
> the `BWV1` tag. Only the 32-byte-header `BWV1` ByteSlice layout remains.

Four ASCII tags are intentionally reused across distinct container contexts;
readers always dispatch from the enclosing file, page kind, or decoder API
rather than probing magic bytes:

| Tag | Context A | Context B |
| --- | --- | --- |
| `VCS1` | Compact primary document leaf inside `PagePrimaryLeaf` (`compact_primary_stripe.go`) | Column statistics block inside `VSB1` section 4 (`vcs1_stats.go`) |
| `VFD1` | Shared-`TableDict` FSST string column inside a `VCS1` leaf (`table_dict.go`) | Functional-dependency dictionary fold inside `TVC1` (`vcc1_correlation.go`) |
| `VPC2` | Per-column codec cascade frame (`cascade_frame_codec.go`) | Local publisher checkpoint file (see [WAL and durability](wal-and-durability.md)) |
| `VSP1` | Split image archive (`image_archive.go`) | Out-of-core query spill block (`query/out_of_core_exec.go`) |

---

## 1.2 Physical Page Envelope (`SJPAGE00`), Checksums, and Direct I/O

Every durable table file begins with two fixed `InlineSuperblockSize` (`4096` B)
root copies identified by `"SJINL000"` (`internal/storeio/inline_superblock.go`).
All other durable pages use the common `SJPAGE00` envelope
(`internal/storeio/page.go`). The physical allocation quantum is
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
| 11 | `PagePrimaryLeaf` | Ordered primary leaf (`VCS1` or `VCSB`) |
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
descriptor (`internal/storeio/state_root.go`) encoding `Offset`, `LogicalID`,
`Generation`, `Length`, and `Kind`.

### Inline Superblock (`SJINL000`)

The two fixed root pages (`InlineSuperblockSize = 4096` B) hold the entire
`StateRoot` payload directly at offset `96` (`inlineSuperblockStateOffset`)
plus a trailing cumulative free-delta run ending at byte `4088`
(`inlineSuperblockChecksumFrom`). Bytes beyond `InlineFreeDelta.count` stay zero
and are validated zero. Spilling when full returns `ErrInlineFreeDeltaFull`.

### Checksums and SIMD Acceleration

`storeio.PageChecksum` uses the Castagnoli polynomial (`internal/crc32c.Table`).
- On `amd64` and `arm64` under `go1.27` with `goexperiment.simd`,
  `page_checksum_simd_amd64.go` and `page_checksum_simd_arm64.go` fold using
  hardware carry-less multiply (`PMULL` on ARM64, PCLMUL on AMD64).
- All other builds use `hash/crc32.Checksum` in `page_checksum_std.go`.
- In-place page patching uses pure-Go `GF(2)` shift matrices (`crc32cShiftMat`,
  4 KiB static table in `internal/storeio/crc32c_gf2_patch.go`) to update the
  trailer CRC32C in O(1) without re-hashing unchanged bytes.

### Direct I/O and `PageCache`

`OpenPageCacheFile` and `OpenPageCommitFile` (`internal/storeio/page_file.go`)
accept `DirectOff`, `DirectTry`, and `DirectRequire`. On Linux
(`page_file_linux.go`), `Try` and `Require` reopen the same inode through
`/proc/self/fd/<fd>` with `O_DIRECT` so read policy never mutates the writer's
open file description. On non-Linux targets (`page_file_other.go`),
`DirectRequire` returns `ErrDirectIOUnsupported`.

`PageCache` (`internal/storeio/page_cache.go`) stores pages in a fixed
off-heap slot arena on Unix (pointer-free slice fallback elsewhere) with
88-byte pointer-free `pageCacheFrame` descriptors (enforced by
`TestPageCacheFrameControlIsPointerFree`), S3-FIFO/CLOCK whole-extent eviction
(`small`, `main`, and ghost rings), and optional zero-rehash admission via
`PageCacheOptions.ValidateLoaded`.

---

## 1.3 Compact Document Primary Leaves (`VCS1`)

`VCS1` (`internal/storeio/compact_primary_stripe.go`) is the default
schema-free document encoding inside `PagePrimaryLeaf`. It groups rows sharing
the same JSON structural skeleton (shape) into columnar scalar streams, using
extent classes rounded up to 4 KiB quanta up to `CommonPrimaryLeafMaxExtentBytes`
(`64 << 10`, 64 KiB). Maximum rows per leaf: `CompactPrimaryStripeMaxRows = 4096`.
Maximum key bytes: `CommonPrimaryLeafMaxKeyBytes = 256`.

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

### Scalar stream kinds (`compact_stream_codec.go`)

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

Defined in `internal/storeio/table_dict.go`:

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

## 1.4 Typed Columnar Primary Leaves (`VCSB`)

When a table stores typed batches directly without JSON framing,
`PagePrimaryLeaf` carries a `VCSB` leaf (`internal/storeio/columnar_primary_leaf.go`)
wrapping a `columnbatch` stripe (`internal/columnbatch/stripe_codec.go`).
`admitColumnarPrimaryLeaf` (`store/durable/store_file_columnar.go`) accepts
empty `VCS1` and empty `VCSB` leaves alike, but fails closed with
`ErrColumnarLeafMismatch` if a non-empty `VCS1` leaf exists in a columnar table.

### `VCSB` primary leaf wrapper (24-byte header, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCSB"` (`0x42534356`) |
| 4 | 1 | `u8` | `ColumnarPrimaryLeafVersion = 1` |
| 5 | 1 | `u8` | `flags` (must be `0`) |
| 6 | 2 | `u16` | `colCount` (`<= columnbatch.MaxBatchCols = 4096`) |
| 8 | 4 | `u32` | `rows` (`<= ColumnarPrimaryLeafMaxRows = 4096`) |
| 12 | 4 | `u32` | `keyBlockLen` |
| 16 | 4 | `u32` | `stripeLen` |
| 20 | 4 | `u32` | Reserved (must be `0`) |
| 24 | `keyBlockLen` | `byte[]` | Restart-anchor front-coded sorted keys (restart interval `16`) |
| `24+keyBlockLen` | `stripeLen` | `byte[]` | Embedded `columnbatch` `VCSB` stripe |

Key block layout: `ceil(rows / 16) * 4` B LE offset table, followed by
`uvarint(len) + key` at restart anchors (`i % 16 == 0`), and either
`(shared<<4 | suffixLen) + suffix` (when both `< 15`) or
`0xFF + uvarint(shared) + uvarint(suffixLen) + suffix` otherwise.

Leaf payload ceiling is `ColumnarPrimaryLeafMaxPayload = 65536 - 64 - 8 = 65464` B
(`ErrCommonPrimaryLeafFull` if exceeded). Extent sizing rounds up to 4 KiB
quanta via `ColumnarPrimaryLeafExtentClass`.

### Inner `columnbatch` `VCSB` stripe (16-byte header, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCSB"` (`0x42534356`) |
| 4 | 1 | `u8` | `StripeVersion = 1` |
| 5 | 1 | `u8` | `flags` (must be `0`) |
| 6 | 2 | `u16` | `numCols` (`<= MaxBatchCols = 4096`) |
| 8 | 4 | `u32` | `numRows` (`<= MaxBatchRows = 4096`, or `MaxWideStripeRows = 65536` for `ValidateWideStripe`) |
| 12 | 4 | `u32` | Castagnoli CRC32C over `buf[0:12] ∥ buf[16:]` |

Each column entry encodes: `nameLen: u16` (`<= 256`), `name`, `colType: u8`,
`enc: u8`, `colFlags: u8` (`1=allValid`, `2=allNull`; `3` rejected), `scale: i8`,
`payloadLen: u32` (`<= 64 MiB` arena cap), optional `NullWords(rows) * 8` B
validity bitmap (unused tail bits zeroed), and codec payload.

`columnbatch.Encoding` tags (`1..11`): `EncRaw` (`1`), `EncDeltaFOR` (`2`),
`EncDict` (`3`), `EncRLE` (`4`), `EncConst` (`5`), `EncAllNull` (`6`),
`EncLZ4` (`7`), `EncDoD` (`8`), `EncALP` (`9`), `EncFSST` (`10`),
`EncTemplate` (`11`).

`ScanColumnarInto` and `ScanColumnarParallel` (`store/durable/store_file_columnar.go`)
project only requested column indices directly into reusable pooled
`*columnbatch.Batch` buffers at snapshot isolation with zero JSON decoding.

---

## 1.5 Fixed-Schema Stripes, Tuples, and Snapshot Envelopes (`VRS1`, `VRT1`, `TVR1`)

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

### `VRS1` compact columnar stripe (`internal/storeio/compact_primary_vrt1.go`)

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

### `TVR1` snapshot-pinned durable `VRS1` envelope (`store/durable/store_file_vrs1_table.go`)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"TVR1"` (`0x31525654`) |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 2 | `u16` | `colCount` |
| 8 | 16 | `byte[16]` | `StoreID` |
| 24 | 8 | `u64` | `Generation` |
| 32 | 8 | `u64` | `PrimaryRoot.Offset` |
| 40 | 4 | `u32` | `PrimaryRoot.Length` |
| 44 | 4 | `u32` | Reserved (must be `0`) |
| 48 | 8 | `u64` | `FileEnd` |
| 56 | 8 | `u64` | `RowCount` |
| 64 | 8 | `u64` | `SchemaHash` |
| 72 | 4 | `u32` | `stripeLen` (`76 + stripeLen + 4 == len(src)`) |
| 76 | `stripeLen` | `byte[]` | Embedded `VRS1` stripe |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

`TableVRS1Index` pairs a `TVR1` stripe with an optional in-memory `VLI2`
learned PGM-Index (see [Indexes](indexes.md)) when an `int64` primary key
column is strictly ascending, plus an atomic `VRS1DeltaOverlay` for live writes.
The SQL driver routes eligible queries through `sql/driver/vrs1_fixed_schema.go`
using a wait-free `catalogLayoutEpoch` cache check.

---

## 1.6 Column Compression Codecs and Frames

### `ALP1` adaptive lossless float64 and exact decimal (`internal/storeio/alp_codec.go`)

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

### `VS` structural string column and FSST (`internal/storeio/structural_column.go`, `structural_fsst.go`)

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

### `BWV1` MSB-first ByteSlice banks (`internal/storeio/bwv1_byteslice.go`)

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

### `VRA1` 8-way interleaved rANS (`internal/storeio/rans_column_codec.go`)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VRA1"` (`0x31415256`) |
| 4 | 1 | `u8` | `mode`: `0=Raw`, `1=Const`, `2=RANS`, `3=DeltaRANS`, `4=XorRANS` |
| 5 | 1 | `u8` | `flags` (must be `0`) |
| 6 | 4 | `u32` | `origLen` |
| 10 | var | `byte[]` | Mode payload (`ransProbBits = 12`, `ransScale = 4096`, `ransL = 65536`, `ransLanes = 8`) |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

### `VPC2` per-column codec cascade frame (`internal/storeio/cascade_frame_*.go`)

Selects the winning inner codec from an O(1) stratified sample (`8 * 8 = 64`
rows) and optionally applies the strictly smallest outer wrapper among raw,
LZ4 (`>= 10%` smaller required), or `VRA1` rANS when `rawBodyLen >= 64`.

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VPC2"` (`0x32435056`) |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `colKind`: `0=Int64`, `1=Float64`, `2=Bytes` |
| 6 | 1 | `u8` | `codec` (`CascadeCodec` enum below) |
| 7 | 1 | `u8` | `flags`: bit `0` (`vpc2FlagLZ4 = 1`), bit `1` (`vpc2FlagRANS = 2`); mutually exclusive; bits `2..7` must be `0` |
| 8 | 4 | `u32` | `rowCount` (`<= vpc2MaxRows = 1<<20`) |
| 12 | 4 | `u32` | `rawBodyLen` (`<= vpc2MaxRawBody = 64 MiB`) |
| 16 | 4 | `u32` | `storedLen` (`== rawBodyLen` when `flags == 0`) |
| 20 | 4 | `u32` | Reserved (must be `0`) |
| 24 | `storedLen` | `byte[]` | Inner payload (or LZ4 / `VRA1` wrapped) |
| `24+storedLen` | 4 | `u32` | Castagnoli CRC32C over `[0, 24+storedLen)` |

`CascadeCodec` values: `0=Raw`, `1=Const`, `2=RLE`, `3=DeltaFOR`,
`4=DoubleDelta`, `5=Gorilla`, `6=Dict` (`<= 65536` entries), `7=FixedRaw`,
`8=FixedHex`, `9=ALP`. Limits: `vpc2MaxFrameLen = 64 MiB`,
`vpc2MaxStrBytes = 16 MiB`.

### `VPK1`, `VPTD`, and `VPT2` (benchmark / Parquet / edge-tunnel container)

These three formats remain in `internal/storeio/` (`vpk1_binary_leaf*.go`,
`vpk2_vli2_table.go`) and are consumed by `bench/olapbench/clickbench_tpch.go`,
`internal/parquet/parquet.go` (`WriteVPT2FromParquet`), and
`pgwire/vzw1_edge_tunnel.go` (`VZW1SharedDictCache`, `VZW1ChunkVPK2Raw`). They
are **not** wired into `store/durable`'s `PagePrimaryLeaf` storage path.

- **`VPK1`** (32 B LE header + `colCount * 16` B directory + column blocks + optional 16 B PK anchors every 64 rows + 4 B trailing CRC32C):
  `magic("VPK1", 4)`, `ver(1)`, `hFlags(1; bit0=HasPK)`, `colCount(u16; 1..64)`,
  `rows(u32; <= 1<<20)`, `schemaHash(u64 FNV-1a)`, `rsv(u32=0)`, `payloadLen(u32)`,
  `anchorCount(u16)`, `rsv(u16=0)`. Supports `Int64` (`Const`, `U8..U64`, `BWV1`,
  `DoubleDelta`; tag `5` rejected), `Float64` (`Raw`, `Const`, `ALP1`, `Gorilla`),
  `Bool` (`Bitset`), and `String` (`Raw`, `Dict8`, `Dict16`, `FSST`, `SharedFSST`).
- **`VPTD`** (20 B LE header + `symCnt` lengths in `[1,8]` + symbol bytes + 4 B CRC32C):
  `magic("VPTD", 4)`, `ver(1)`, `symCnt(u8; 1..255)`, `rsv(u16=0)`,
  `dictID(u64 FNV-1a)`, `symBytesLen(u32)`.
- **`VPT2`** (64 B LE header + optional `VPTD` (`<= 64 KiB`) + `VLI2` PGM-Index + `leafCount * 32` B contiguous directory + `VPK1` leaves + 4 B CRC32C):
  `magic("VPT2", 4)`, `ver(1)`, `flags(1; bit0=HasTableDict)`, `colCount(u16)`,
  `leafCount(u32)`, `maxLeafRows(u32; 1..1<<20)`, `totalRows(u64)`, `schemaHash(u64)`,
  `dictID(u64)`, `dictLen(u32)`, `vli2Len(u32)`, `dirOff(u32)`, `leavesOff(u32)`,
  `rsv(u64=0)`.

---

## 1.7 Modern Multi-Column Codec Suite (`internal/codec/`)

The `internal/codec` package implements dual-CRC32C (header CRC + body CRC)
columnar containers used by `PAX1`, `internal/colwire`, `internal/replicatedstate`,
`shardservice/exprjit_pushdown.go`, and `sql/driver/memory_fast_exec.go`.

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
| `FRL1` | 24 B (`ver=1`, `0`, `nCols:u16`, `rows`, `bodyLen`, `0`) | hdr `[20,24)` + body trailer | `formula_synth.go` | `frlMaxCols = 128`, `frlMaxRows = 1<<22`, `frlMaxStrBytes = 256 MiB` |
| `CMDL` | 24 B (`ver=1`, `0`, `maxInDeg=2`, `maxDepth=3`, `epoch:u64`, `cols`, `0`) | trailing 4 B over `[0, len-4)` | `cond_mdl.go` | Bayes-net DAG, `cmdlMaxCols = 256`, `cmdlMaxArena = 1<<22` |
| `CNCD` | 28 B (`ver=1`, `bitWidth`, `parentCount`, `0`, `rows`, `cardY`, `packedLen`, `patchBMLen`, `patchCount`) | trailing 4 B over `[0, len-4)` | `cond.go` | `DecodeCodeAt`: `<= 3` lookups for non-patched rows |

---

## 1.8 Sidecar Bundle (`VSB1`), Correlation, Bitmaps, and Skip Indexes

### `VSB1` snapshot-pinned sidecar bundle (`internal/storeio/vsb1_sidecar_bundle.go`)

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
| 88 | 40 | `5 * {u32, u32}` | Section table: `[0] VZM1`, `[1] TBI1`, `[2] TDI1`, `[3] TVC1`, `[4] VCS1` |

Sections must be strictly contiguous starting at byte `128` with zero gaps and
zero trailing bytes before the 4-byte LE Castagnoli CRC32C over `[0, len-4)`.

Durable section wrappers in `store/durable/`:
- `TBI1` (`80` B header + CRC32C, `store_file_bsi.go`): wraps `BSI1` columns.
- `TDI1` (`80` B header + CRC32C, `store_file_bsi_dict.go`): wraps `VBD1` columns.
- `TVC1` (`84` B header + CRC32C, `store_file_vcc1.go`): wraps `VCD1`/`VFD1` entries.

### Embedded sidecar payloads

- **`VZM1`** (`zonemap_table.go`): `16` B header (`"VZM1"`, `ver=1`, `0`,
  `cols: u16`, `leaves: u32`, `namesLen: u32`) + column-major kinds/names/bounds
  + `4` B CRC32C.
- **`VZM2`** (`vzm2_zorder_cluster.go`): `24` B header (`"VZM2"`, `ver=1`,
  `dims`/`curve`, 2D/3D Morton or Hilbert clustering; `VZM2Bits3D = 21`,
  `VZM2MaxCoord3D = (1<<21)-1`).
- **`VCD1`** (`vcc1_correlation.go`): `32` B header (`"VCD1"`, `ver=1`,
  `bitWidth`, `flags` bit0=`HasNullB`, `0`, `rows`, `minDelta: i64`,
  `excCount`, `nullVRPLen`, `packedLen`) + packed deltas + exceptions + optional
  `VRP1` + `4` B CRC32C.
- **`VFD1` (correlation)** (`vcc1_correlation.go`): `28` B header (`"VFD1"`,
  `ver=1`, `0[3]`, `rows`, `cardA`, `cardB`, `excCount`, `dataBLen`) +
  `fdMap[cardA]` (`VFDNullCode = 0xFFFFFFFF`) + `offsetsB[cardB+1]` + `dataB` +
  exceptions + `4` B CRC32C. Default exception cap: `DefaultVFDMaxExcPct = 5`.
- **`VRP1`** (`roaring_postings.go`): `20` B header (`"VRP1"`, `ver=1`,
  `flags=0`, `rsv=0`, `chunkCount`, `totalCard: u64`) + `12` B directory entries
  (`0=Array`, `1=Bitmap`, `2=Run`, `3=EliasFano`) + payloads + `4` B CRC32C.
- **`BSI1`** (`vrp1_bsi.go`): `32` B header (`"BSI1"`, `ver=1`,
  `bitWidth` 0..64, `0`, `0`, `rows`, `minVal: i64`, `maxVal: i64`, `ebmLen`) +
  slice lengths + `VRP1` `ebm` + `VRP1` bit slices + `4` B CRC32C.
- **`VBD1`** (`vrp1_bsi_dict.go`): `24` B header (`"VBD1"`, `ver=1`, `0`, `0`,
  `rows`, `card`, `dataLen`, `bsiLen`) + `offsets` + ascending strings + `BSI1`
  + `4` B CRC32C.
- **`VCS1` (stats)** (`vcs1_stats.go`): `32` B header (`"VCS1"`, `ver=1`,
  `flags=0`, `colCount <= 1024`, `rowCount: u64`, `corrCount <= 4096`, `rsv=0`,
  `payloadLen`, `generation: u64`) + `16` B col directory + `48` B col headers
  (optional 1024 B HLL `p=10`, `<= 64` histogram buckets, `<= 8` MCVs) + `24` B
  correlation table + `4` B CRC32C.
- **`VBM1`** (`internal/bitmap/codec.go`): `28` B header (`"VBM1"`, `ver=1`,
  `0[3]`, `card`, `chunkCount`, `arrLen`, `bmpLen`, `runLen`) + `16` B chunk
  entries (`0=Array`, `1=Bitmap`, `2=Run`) + slabs + `4` B CRC32C.
- **`VSK1`** (`vsk1_smart_skip_index.go`): `32` B header (`"VSK1"`, `ver=1`,
  `numCols` 1..64, `bboxDims` 0/2/3, `flags` bit0=`VSK1FlagHilbert`, `numLeaves`,
  `totalRows`, `rsv=0`, `metaLen`, `filterLen`, header CRC `[28,32)` over
  `hdr[0:28] ∥ payload[32:]`). Per-`(leaf, col)` descriptor is `36` B. Filter
  kinds: `0=None`, `1=Single`, `2=Fuse8`, `3=Fuse16`, `4=TokenFuse8`,
  `5=TrigramFuse8`. Col flag bit `3` marks `VSK1ColHasFoldToASCII`.
- **`VCSW`** (`column_swap_update.go`): `24` B header (`"VCSW"`, `ver=1`,
  `kind` 1=`Int64`/2=`Float64`/3=`Bytes`, `0[2]`, `rows`, `version: u64`,
  `payloadLen`) + payload + `4` B CRC32C.

---

## 1.9 In-Memory Engines and Off-Heap Storage

VibeDB maintains three complementary in-memory layers with zero Go pointers in
hot data arrays:

1. **Anonymous off-heap blocks (`internal/storemem/block.go`)**: `storemem.Allocate`
   allocates zeroed fixed-size regions outside the Go heap on Unix (pointer-free
   slice fallback elsewhere), tracked atomically via `memlife.TagStoreMem` and
   exposed through `storemem.MappedBytes()`. `Block.Close` is idempotent and
   retains the mapping metadata on release error so callers can retry. Used by
   `store` mapped documents/keys/packed indexes and `store/durable` scratch.
2. **L1-resident columnar micro-stripes (`store/inmem_columnar.go`)**:
   `InMemColumnarTable` stores typed columns (`InMemColInt64`, `InMemColFloat64`,
   `InMemColBool`, `InMemColDictString`) in `InMemStripeSize = 1024`-row stripes
   (`inMemBitWords = 16` `u64` words = 128 B null/selection bitmap per stripe).
   Primary-key lookups use a pointer-free 16-slot SWAR SwissTable
   (`inMemSwissIndex`) storing only 4-byte `rowID`s and verifying exact keys
   against the FOR-delta PK stripe.
3. **Hybrid hot/sealed `PAX1` blocks (`internal/paxblock/seal.go`, `store/pax_table.go`)**:
   Mutable hot rows ingest into typed column slices; `Block.Seal` synchronously
   (zero background goroutines) seals them into an immutable `PAX1` frame:

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"PAX1"` (`0x31584150`) |
| 4 | 1 | `u8` | `paxVersion = 1` |
| 5 | 1 | `u8` | `flags`: bit `0` (`paxFlagPKFilter`), bit `1` (`paxFlagPostings`) |
| 6 | 2 | `u16` | `nCols` |
| 8 | 4 | `u32` | `rows` |
| 12 | 4 | `i32` | `pkCol` (`-1` if none) |
| 16 | 4 | `u32` | `uctLen` (embedded `UCT1` frame) |
| 20 | 4 | `u32` | `bffLen` (optional `BinaryFuse8` PK filter; see [Indexes](indexes.md)) |
| 24 | 4 | `u32` | `postLen` (optional boolean mini posting lists) |
| 28 | 4 | `u32` | Header CRC32C over `[0, 28)` |
| 32 | `nCols * 20` | struct[] | Column metadata: `kind(1)`, `nullable(1)`, `zmFlags(1)`, `0(1)`, `min(8)`, `max(8)` |
| var | `uctLen + bffLen + postLen` | `byte[]` | `UCT1` body, optional `BFF1` filter, optional postings |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[32, len-4)` |

---

## 1.10 Concurrency, Ownership, and Lifetime Rules

From `store/durable/OWNERSHIP.md` and `internal/storeio/page_cache.go`:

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
| `physicalPageQuantum` / `InlineSuperblockSize` | `4096` B | `internal/storeio` |
| `MaxPhysicalPageSize` | `64 MiB` | `internal/storeio` |
| `CommonPrimaryLeafMaxExtentBytes` | `64 KiB` | `internal/storeio` |
| `CommonPrimaryLeafMaxKeyBytes` | `256` B | `internal/storeio` |
| `CompactPrimaryStripeMaxRows` / `ColumnarPrimaryLeafMaxRows` / `MaxBatchRows` | `4096` | `internal/storeio`, `internal/columnbatch` |
| `MaxWideStripeRows` | `65536` | `internal/columnbatch` |
| `MaxBatchCols` | `4096` | `internal/columnbatch` |
| `MaxVRT1StripeColumns` / `MaxTypedTupleColumns` | `1024` | `internal/storeio`, `store/durable` |
| `MaxVRT1StripeRows` / `vpk1MaxRows` / `vpc2MaxRows` | `1 << 20` | `internal/storeio` |
| `alpMaxRows` / `structuralMaxRows` | `1 << 24` | `internal/storeio` |
| `vpc2MaxFrameLen` / `vpc2MaxRawBody` / `stripeMaxArenaSize` | `64 MiB` | `internal/storeio`, `internal/columnbatch` |
| `vsbMaxFileBytes` | `(1 << 31) - 1` | `internal/storeio` |
| `InMemStripeSize` | `1024` rows | `store` |
| `ErrPageCorrupt`, `ErrPageCacheClosed`, `ErrPageCachePinned`, `ErrPageCacheReference`, `ErrPageLeaseClosed`, `ErrDirectIOUnsupported` | `internal/storeio` | Page envelope, cache, direct I/O |
| `ErrSuperblockCorrupt`, `ErrSuperblockNotFound`, `ErrSuperblockConflict`, `ErrInlineFreeDeltaFull` | `internal/storeio` | Superblocks & inline free delta |
| `ErrCommonPrimaryLeafCorrupt`, `ErrCommonPrimaryLeafFull` | `internal/storeio` | `VCS1` / `VCSB` leaves |
| `ErrColumnarLeafMismatch`, `ErrColumnarSchemaMismatch` | `store/durable` | Mixed `VCS1`/`VCSB` guard |
| `ErrCompactVRT1Corrupt`, `ErrCompactVRT1Schema`, `ErrCompactVRT1Type`, `ErrTableVRS1Corrupt`, `ErrTableVRS1Schema`, `ErrTypedTupleCorrupt`, `ErrTypedTupleSchema`, `ErrTypedTupleType` | `internal/storeio`, `store/durable` | `VRS1`, `VRT1`, `TVR1` |
| `ErrALPCorrupt`, `ErrALPWrongMode`, `ErrStructuralCorrupt`, `ErrStructuralWrongKind`, `ErrBWV1Corrupt`, `ErrRANSCorrupt`, `ErrCascadeCorrupt`, `ErrCascadeLimit`, `ErrTableDictCorrupt` | `internal/storeio` | Column codecs & `VTD1` |
| `ErrVPK1Corrupt`, `ErrVPK1SchemaMismatch`, `ErrVPK1DictMismatch`, `ErrVPK2TableCorrupt` | `internal/storeio` | `VPK1`, `VPTD`, `VPT2` |
| `ErrUnifiedTableCorrupt`, `ErrTreeCorrupt`, `ErrXCR1Corrupt`, `ErrHexPackCorrupt` | `internal/codec` | `UCT1`, `CTR1`, `XCR1`, `HXP1` |
| `ErrVSB1Corrupt`, `ErrVSK1Corrupt` | `internal/storeio` | Sidecar bundle & skip index |

---

## 1.12 Source Map

- **Page envelope, checksums, direct I/O, cache:**
  [`page.go`](../../internal/storeio/page.go) (`InitPage`, `SealPage`, `OpenPage`, `PageKind`),
  [`superblock.go`](../../internal/storeio/superblock.go) (`physicalPageQuantum`, `MaxPhysicalPageSize`),
  [`inline_superblock.go`](../../internal/storeio/inline_superblock.go) (`InlineFreeDelta`),
  [`page_file.go`](../../internal/storeio/page_file.go) (`OpenPageCacheFile`, `OpenPageCommitFile`),
  [`page_file_linux.go`](../../internal/storeio/page_file_linux.go),
  [`page_file_other.go`](../../internal/storeio/page_file_other.go),
  [`page_checksum_std.go`](../../internal/storeio/page_checksum_std.go),
  [`page_checksum_simd_amd64.go`](../../internal/storeio/page_checksum_simd_amd64.go),
  [`page_checksum_simd_arm64.go`](../../internal/storeio/page_checksum_simd_arm64.go),
  [`crc32c_gf2_patch.go`](../../internal/storeio/crc32c_gf2_patch.go),
  [`page_cache.go`](../../internal/storeio/page_cache.go) (`PageCache`, `PageCacheOptions`),
  [`OWNERSHIP.md`](../../store/durable/OWNERSHIP.md).
- **`VCS1` compact document leaves & `VTD1`:**
  [`compact_primary_stripe.go`](../../internal/storeio/compact_primary_stripe.go) (`CompactPrimaryStripeView`, `OpenCompactPrimaryStripeWithDict`),
  [`compact_primary_stripe_encode.go`](../../internal/storeio/compact_primary_stripe_encode.go),
  [`compact_stream_codec.go`](../../internal/storeio/compact_stream_codec.go),
  [`unified_canonical_form.go`](../../internal/storeio/unified_canonical_form.go) (`AppendCanonicalIndexed`, `CanonicalSpanIndex`),
  [`table_dict.go`](../../internal/storeio/table_dict.go) (`TableDict`).
- **`VCSB` typed columnar leaves & `columnbatch`:**
  [`columnar_primary_leaf.go`](../../internal/storeio/columnar_primary_leaf.go) (`ColumnarPrimaryLeafBuilder`, `EncodeBestColumnarPrimaryLeaf`),
  [`store_file_columnar.go`](../../store/durable/store_file_columnar.go) (`ScanColumnarInto`, `ScanColumnarParallel`),
  [`stripe_codec.go`](../../internal/columnbatch/stripe_codec.go) (`StripeMagic`, `ValidateStripe`, `ValidateWideStripe`),
  [`stripe_codec_encode.go`](../../internal/columnbatch/stripe_codec_encode.go) (`StripeEncoder`),
  [`batch.go`](../../internal/columnbatch/batch.go) (`MaxBatchRows`, `MaxWideStripeRows`, `MaxBatchCols`).
- **`VRS1` / `VRT1` / `TVR1` fixed-schema storage:**
  [`compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go) (`VRT1Schema`, `CompileVRT1Schema`, `CompactVRT1Stripe`),
  [`store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go) (`TypedTupleSchema`, `SetTypedTupleSchema`),
  [`store_file_vrs1_table.go`](../../store/durable/store_file_vrs1_table.go) (`TableVRS1Index`, `VRS1ColViewScratch`),
  [`vrs1_fixed_schema.go`](../../sql/driver/vrs1_fixed_schema.go) (`tryExecVRS1Query`).
- **Column compression codecs (`internal/storeio/`):**
  [`alp_codec.go`](../../internal/storeio/alp_codec.go) (`ALPView`, `ALPMode`),
  [`structural_column.go`](../../internal/storeio/structural_column.go) (`StructuralColumn`, `StructuralKind`),
  [`structural_fsst.go`](../../internal/storeio/structural_fsst.go),
  [`bwv1_byteslice.go`](../../internal/storeio/bwv1_byteslice.go) (`BWV1Column`, `EncodeBWV1Int64`),
  [`rans_column_codec.go`](../../internal/storeio/rans_column_codec.go) (`RANSMode`, `RANSScratch`),
  [`cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go) (`EncodeCascadeInt64Into`, `DecodeCascadeInt64Into`),
  [`cascade_frame_select.go`](../../internal/storeio/cascade_frame_select.go) (`CascadeCodec`, `CascadeColKind`),
  [`vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go) (`VPKTableDict`),
  [`vpk2_vli2_table.go`](../../internal/storeio/vpk2_vli2_table.go) (`VPK2Table`, `BuildVPK2Table`),
  [`parquet.go`](../../internal/parquet/parquet.go) (`WriteVPT2FromParquet`),
  [`vzw1_edge_tunnel.go`](../../pgwire/vzw1_edge_tunnel.go) (`VZW1SharedDictCache`).
- **Modern multi-column codec suite (`internal/codec/`):**
  [`unified_table_codec.go`](../../internal/codec/unified_table_codec.go) (`UnifiedTableMagic`, `EncodeUnifiedTableInto`),
  [`tree.go`](../../internal/codec/tree.go) (`TreeMagic`, `TreeFrame`, `TreeStrategy`),
  [`fd_quotient_xcr1.go`](../../internal/codec/fd_quotient_xcr1.go) (`XCR1Magic`, `XCR1Mode`),
  [`alp_markov.go`](../../internal/codec/alp_markov.go) (`ALPMagic`),
  [`hex_pack.go`](../../internal/codec/hex_pack.go) (`HexPackMagic`),
  [`shred.go`](../../internal/codec/shred.go) (`ShredMagic`),
  [`formula_synth.go`](../../internal/codec/formula_synth.go) (`FormulaMagic`),
  [`cond_mdl.go`](../../internal/codec/cond_mdl.go) (`OpenCondModel`),
  [`cond.go`](../../internal/codec/cond.go) (`OpenCondColumn`).
- **Sidecars, correlation, bitmaps, skip indexes:**
  [`vsb1_sidecar_bundle.go`](../../internal/storeio/vsb1_sidecar_bundle.go) (`VSB1View`),
  [`zonemap_table.go`](../../internal/storeio/zonemap_table.go),
  [`vzm2_zorder_cluster.go`](../../internal/storeio/vzm2_zorder_cluster.go),
  [`vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go),
  [`roaring_postings.go`](../../internal/storeio/roaring_postings.go),
  [`vrp1_bsi.go`](../../internal/storeio/vrp1_bsi.go),
  [`vrp1_bsi_dict.go`](../../internal/storeio/vrp1_bsi_dict.go),
  [`vcs1_stats.go`](../../internal/storeio/vcs1_stats.go),
  [`vsk1_smart_skip_index.go`](../../internal/storeio/vsk1_smart_skip_index.go),
  [`column_swap_update.go`](../../internal/storeio/column_swap_update.go),
  [`store_file_bsi.go`](../../store/durable/store_file_bsi.go),
  [`store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go),
  [`store_file_vcc1.go`](../../store/durable/store_file_vcc1.go),
  [`codec.go`](../../internal/bitmap/codec.go).
- **In-memory engines:**
  [`store.go`](../../store/store.go),
  [`inmem_columnar.go`](../../store/inmem_columnar.go) (`InMemStripeSize`, `inMemSwissIndex`),
  [`pax_table.go`](../../store/pax_table.go) (`PAXTableSchema`),
  [`seal.go`](../../internal/paxblock/seal.go) (`Block.Seal`, `SealStats`),
  [`block.go`](../../internal/storemem/block.go) (`Block`, `MappedBytes`).
