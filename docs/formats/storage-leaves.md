# Storage leaves and sidecar bundle

[Documentation](../README.md) / [Formats](README.md) / Storage leaves

How are typed columnar leaves, compressed column blocks, differential MVCC
patches, and snapshot-pinned sidecar bundles encoded on disk? This document
specifies every byte offset, flag bit, CRC32C range, and fail-closed validation
rule for each format at revision `d3c96e218`.

## Contents

- [`VPK1` binary relational leaf](#vpk1-binary-relational-leaf)
- [`VPTD` table-shared FSST dictionary](#vptd-table-shared-fsst-dictionary)
- [`VPT2` multi-leaf table container](#vpt2-multi-leaf-table-container)
- [`VPC2` per-column codec cascade frame](#vpc2-per-column-codec-cascade-frame)
- [`ALP1` adaptive lossless float64 and decimal block](#alp1-adaptive-lossless-float64-and-decimal-block)
- [`BWV1` byte-sliced and BitWeaving/V integer columns](#bwv1-byte-sliced-and-bitweavingv-integer-columns)
- [`CSC1` recursive cascading column codec](#csc1-recursive-cascading-column-codec)
- [`VS` structural string column (including FSST)](#vs-structural-string-column-including-fsst)
- [`VCC2`, `VCD1`, and `VFD1` cross-column correlation](#vcc2-vcd1-and-vfd1-cross-column-correlation)
- [`VRS1`, `VRT1`, and `TVR1` fixed-schema typed storage](#vrs1-vrt1-and-tvr1-fixed-schema-typed-storage)
- [`DML1` differential MVCC patch log](#dml1-differential-mvcc-patch-log)
- [`TTD1` columnar XOR time-travel delta log](#ttd1-columnar-xor-time-travel-delta-log)
- [`VDV1` 3-tier roaring leaf delete vector](#vdv1-3-tier-roaring-leaf-delete-vector)
- [`VCSW` copy-on-write column-swap chunk](#vcsw-copy-on-write-column-swap-chunk)
- [`VLD1` lazy tombstone secondary index delete frame](#vld1-lazy-tombstone-secondary-index-delete-frame)
- [`VPR1` piggyback inline repack metadata](#vpr1-piggyback-inline-repack-metadata)
- [`VSB1` snapshot-pinned sidecar bundle](#vsb1-snapshot-pinned-sidecar-bundle)
- [`VRP1`, `BSI1`, `VBD1`, and `VCS1` sidecar payloads](#vrp1-bsi1-vbd1-and-vcs1-sidecar-payloads)
- [`VBM1` canonical 64K container bitmap](#vbm1-canonical-64k-container-bitmap)
- [`VSK1` smart skip index](#vsk1-smart-skip-index)
- [`HCS1` homomorphic sketch bundle](#hcs1-homomorphic-sketch-bundle)

---

## `VPK1` binary relational leaf

Authoritative source: [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go).

`VPK1` stores up to 64 typed columns (`vpk1MaxCols`) and up to 1,048,576 rows
(`vpk1MaxRows = 1 << 20`) per leaf without JSON framing.

### Header (32 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VPK1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `hFlags`: bit `0` (`vpk1FlagHasPK = 1`) indicates column 0 is strictly ascending non-null `VPK1Int64` with trailing anchors |
| 6 | 2 | `u16` | `colCount` in `[1, 64]` |
| 8 | 4 | `u32` | `rows` in `[0, 1<<20]` |
| 12 | 8 | `u64` | `schemaHash` (FNV-1a 64-bit over `colCount`, each `kind` byte, name length `u32`, name bytes) |
| 20 | 4 | `u32` | Reserved (must be `0`) |
| 24 | 4 | `u32` | `payloadLen` |
| 28 | 2 | `u16` | `anchorCount` (if `hFlags & 1 != 0 && rows > 0`, must equal `ceil(rows / 64)`; otherwise `0`) |
| 30 | 2 | `u16` | Reserved (must be `0`) |

### Layout

1. **Column directory** (`colCount * 16` bytes at payload offset `0`):
   - `[0]` `kind` (`1=Int64`, `2=Float64`, `3=Bool`, `4=String`)
   - `[1]` `enc` (encoding tag below)
   - `[2]` `flags` (bit `0`: `vpk1ColFlagAllValid`; bit `1`: `vpk1ColFlagHasZoneMap`)
   - `[3]` `bitWidth` (encoding-specific width, stored bank count, or ALP mode)
   - `[4, 8)` `off` (`u32`, payload-relative, `>= colCount*16`)
   - `[8, 12)` `dataLen` (`u32`, `off + dataLen <= payloadLen - anchorCount*16`)
   - `[12, 16)` `nonNull` (`u32`, `<= rows`)
2. **Column data blocks** (inside `[colCount*16, payloadLen - anchorCount*16)`):
   - Optional null bitmap of `ceil(rows / 8)` bytes when `flags & vpk1ColFlagAllValid == 0` (bit `r` set = row `r` non-null).
   - For `Int64` and `Float64` (`vpk1ColFlagHasZoneMap` required): 24-byte zonemap (`min`, `max`, `sum`, each 8 B LE).
   - Encoded body determined by `(kind, enc)`.
3. **Key anchors** (`anchorCount * 16` bytes at the end of the payload when `hFlags & 1 != 0`):
   - Every 64th row (`vpk1AnchorStride = 64`): `key: i64 LE` (`[0, 8)`), `rowIdx: u32 LE` (`[8, 12)`), `reserved: u32 = 0` (`[12, 16)`).
4. **Trailer** (4 bytes, LE): Castagnoli CRC32C over `[0, 32 + payloadLen)`.

### Column encoding tags

| Column kind | `enc` | Constant | Body layout |
| --- | ---: | --- | --- |
| `VPK1Int64` | 0 | `VPK1EncIntConst` | Empty if `nonNull == 0`; else `base: i64 LE` (8 B) |
| `VPK1Int64` | 1–4 | `VPK1EncIntU8`..`U64` | `base: i64 LE` (8 B) + `rows * {1,2,4,8}` B LE unsigned deltas |
| `VPK1Int64` | 6 | `VPK1EncIntBWV1` | Embedded [`BWV1` ByteSlice](#bwv1-byte-sliced-and-bitweavingv-integer-columns) block (`AllValid` required; `bitWidth == StoredBanks()`) |
| `VPK1Int64` | 7 | `VPK1EncIntDoubleDelta` | `first: u64`, `firstD: u64`, `baseDD: u64`, `w: u8` (`<= 64`, equals `bitWidth`), packed `(rows-2) * w` bits (`AllValid` and `rows >= 3` required) |
| `VPK1Float64` | 0 | `VPK1EncFloatRaw` | `rows * 8` B IEEE-754 LE |
| `VPK1Float64` | 1 | `VPK1EncFloatConst` | Empty if `nonNull == 0`; else 8 B IEEE-754 LE |
| `VPK1Float64` | 2 | `VPK1EncFloatALP` | Embedded [`ALP1`](#alp1-adaptive-lossless-float64-and-decimal-block) float64 block (`AllValid` required; `mode < ALPModeDecimalRaw`) |
| `VPK1Float64` | 3 | `VPK1EncFloatGorilla` | Bit-exact Gorilla/Chimp XOR stream (`AllValid` required) |
| `VPK1Bool` | 0 | `VPK1EncBoolBitset` | `ceil(rows / 8)` B LSB-first bitset |
| `VPK1String` | 0 | `VPK1EncStrRaw` | `(rows+1) * u32 LE` monotonic offsets + concatenated bytes |
| `VPK1String` | 1–2 | `vpk1StrDict8` / `vpk1StrDict16` | `dictCount: u16` (`<= 256` for Dict8) + `(dictCount+1) * u32` offsets + dict bytes + `rows * {1,2}` B codes |
| `VPK1String` | 3 | `VPK1EncStrFSST` | Embedded [`VS` StructuralFSST](#vs-structural-string-column-including-fsst) column (`AllValid` required) |
| `VPK1String` | 4 | `VPK1EncStrSharedFSST` | `dictID: u64 LE` + raw offset index + FSST code bytes referencing a [`VPTD`](#vptd-table-shared-fsst-dictionary) (`AllValid` required) |

Integer encoding tag `5` is not implemented and is rejected as corrupt by
`OpenVPK1WithDictInto`.

### `RawColumnChunk` zero-copy view

`VPK1View.RawColumnChunk(col)` returns a `VPK1RawChunk` borrowing directly from
the validated leaf payload with zero transcoding: `Kind`, `Encoding`, `Flags`,
`BitWidth`, `Rows`, `NonNullCount`, `DictID`, `NullBitmap` (nil when `AllValid`),
`Data` (post-bitmap/post-zonemap body), and `Raw` (full column slice).

### Fail-closed checks

`OpenVPK1WithDictInto` enforces exact `uint64(32) + uint64(payloadLen) + 4 == uint64(len(src))`
(rejecting truncation and trailing bytes), CRC32C match, optional `expectedSchemaHash`
(`ErrVPK1SchemaMismatch`), non-overlapping column bounds inside `dataLimit`,
matching `anchorCount`, exact inner byte counts for every encoding, valid FSST
symbol codes (rejecting codes `>= symCnt` and trailing escape `255`), and
matching `VPKTableDict.ID()` (`ErrVPK1DictMismatch`).

---

## `VPTD` table-shared FSST dictionary

Authoritative source: [`internal/storeio/vpk1_binary_leaf.go`](../../internal/storeio/vpk1_binary_leaf.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VPTD"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `symCnt` in `[1, 255]` |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `dictID` (FNV-1a 64-bit over `symCnt`, `lens`, and symbol bytes) |
| 16 | 4 | `u32` | `symBytesLen` |
| 20 | `symCnt` | `u8[]` | Symbol lengths, each in `[1, 8]` |
| `20+symCnt` | `symBytesLen` | `byte[]` | Concatenated symbol bytes |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

`UnmarshalVPKTableDict` verifies exact total length via `uint64` arithmetic,
CRC32C, every symbol length in `[1, 8]`, sum of lengths equal to `symBytesLen`,
and recomputed FNV-1a `dictID == storedID`.

---

## `VPT2` multi-leaf table container

Authoritative source: [`internal/storeio/vpk2_vli2_table.go`](../../internal/storeio/vpk2_vli2_table.go).

`VPT2` bundles an optional embedded `VPTD` dictionary, a [`VLI2`](indexes.md#vli2-multi-level-pgm-learned-index)
PGM-Index over leaf minimum primary keys, a contiguous leaf directory, and
sorted-PK `VPK1` leaves.

### Header (64 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VPT2"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `flags`: bit `0` (`vpt2FlagHasTableDict = 1`); bits `1..7` must be `0` |
| 6 | 2 | `u16` | `colCount` in `[1, 64]` |
| 8 | 4 | `u32` | `leafCount` (must be `0` iff `totalRows == 0`) |
| 12 | 4 | `u32` | `maxLeafRows` in `[1, 1<<20]` |
| 16 | 8 | `u64` | `totalRows` |
| 24 | 8 | `u64` | `schemaHash` |
| 32 | 8 | `u64` | `dictID` (non-zero iff `flags & 1 != 0`) |
| 40 | 4 | `u32` | `dictLen` (`(0, 65536]` if `flags & 1 != 0`, else `0`) |
| 44 | 4 | `u32` | `vli2Len` |
| 48 | 4 | `u32` | `dirOff` (must equal `64 + dictLen + vli2Len`) |
| 52 | 4 | `u32` | `leavesOff` (must equal `dirOff + leafCount*32`) |
| 56 | 8 | `u64` | Reserved (must be `0`) |

### Directory entries (32 bytes each, little-endian)

| Entry offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 8 | `i64` | `minPK` (`<= maxPK`; `> prevMaxPK` for `i > 0`) |
| 8 | 8 | `i64` | `maxPK` |
| 16 | 4 | `u32` | `leafRel` (offset from `leavesOff`; strictly contiguous, no gaps/overlaps) |
| 20 | 4 | `u32` | `leafLen` (`> 0`) |
| 24 | 8 | `u64` | `rowStart` (equals cumulative prior leaf row counts) |

Trailer: 4-byte LE Castagnoli CRC32C over `[0, len-4)`.
`OpenVPK2TableViewWithDict` cross-checks the embedded `VLI2` key kind (`int64`),
length (`leafCount`), min/max endpoints against `dir[0].minPK` and
`dir[leafCount-1].minPK`, every leaf via `OpenVPK1WithDictInto`, each leaf's
`hasPK` / `colCount` / `minInt` / `maxInt`, and rejects mismatches with
`ErrVPK1DictMismatch` or `ErrVPK2TableCorrupt`.

---

## `VPC2` per-column codec cascade frame

Authoritative source: [`internal/storeio/cascade_frame_codec.go`](../../internal/storeio/cascade_frame_codec.go).

(Distinct from the `.publisher-v1` checkpoint magic `VPC2` in
[Format 0](../format.md#local-publisher-checkpoint).)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VPC2"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `colKind` (`0=Int64`, `1=Float64`, `2=Bytes`) |
| 6 | 1 | `u8` | `codec` (`0=Raw`, `1=Const`, `2=RLE`, `3=DeltaFOR`, `4=DoubleDelta`, `5=Gorilla`, `6=Dict`) |
| 7 | 1 | `u8` | `flags`: bit `0` (`vpc2FlagLZ4 = 1`) outer LZ4 wrap; bits `1..7` must be `0` |
| 8 | 4 | `u32` | `rowCount` (`<= 1<<20`) |
| 12 | 4 | `u32` | `rawBodyLen` (`<= 64 MiB`) |
| 16 | 4 | `u32` | `storedLen` (`== rawBodyLen` when `!LZ4`) |
| 20 | 4 | `u32` | Reserved (must be `0`) |
| 24 | `storedLen` | `byte[]` | Codec payload (or LZ4 block when flag bit 0 is set) |
| `24+storedLen` | 4 | `u32` | Castagnoli CRC32C over `[0, 24+storedLen)` |

Limits: `vpc2MaxFrameLen = 64 MiB`, `vpc2MaxStrBytes = 16 MiB`,
`vpc2MaxDictCount = 65536`.

---

## `ALP1` adaptive lossless float64 and decimal block

Authoritative source: [`internal/storeio/alp_codec.go`](../../internal/storeio/alp_codec.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"ALP1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `mode` (`0=Float64Raw`, `1=Float64FOR`, `2=Float64Delta`, `3=DecimalRaw`, `4=DecimalFOR`, `5=DecimalDelta`) |
| 6 | 1 | `u8` | `flags`: bit `0` (`alpFlagHasCRC = 1`) appends 4-byte CRC32C |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `rows` (`<= 1<<24`) |
| 12 | 4 | `u32` | `bodyLen` |
| 16 | `bodyLen` | `byte[]` | Mode-specific payload (`exp`/`fac` in `[0, 18]` for floats; `scale` in `[0, 18]` for decimals; `posWidth = 2` if `rows <= 65536` else `4`) |
| `16+bodyLen` | 0 or 4 | `u32` | Optional Castagnoli CRC32C over `[0, 16+bodyLen)` when `flags & 1 != 0` |

Float64 reconstruction checks `math.Float64bits(alpReconstruct(q, exp, fac)) == math.Float64bits(v)`
so `-0.0`, NaN payloads, infinities, and subnormals remain bit-exact via the
exception stream.

---

## `BWV1` byte-sliced and BitWeaving/V integer columns

Two distinct layouts share the `"BWV1"` magic tag and are selected strictly by
caller decoder API (never auto-detected by magic alone).

### ByteSlice bank layout (32-byte header)

Authoritative source: [`internal/storeio/bwv1_byteslice.go`](../../internal/storeio/bwv1_byteslice.go).

Stores integers as contiguous MSB-first byte banks (`banks[firstDiff..7]`) so
range predicates short-circuit at the most significant differing byte. Signed
`int64` keys flip the sign bit (`uint64(v) ^ (1<<63)`) so signed order equals
unsigned lexicographic byte order.

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"BWV1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `flags`: bit `0` (`bwv1FlagSigned = 1`); bits `1..7` must be `0` |
| 6 | 1 | `u8` | `firstDiff` in `[0, 8]` (`8` = all rows identical; `0` when `count == 0`) |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `count` (`<= MaxUint32`) |
| 12 | 8 | `u64` | `minKey` (order-preserving unsigned key; `<= maxKey`) |
| 20 | 8 | `u64` | `maxKey` |
| 28 | 4 | `u32` | Reserved (must be `0`) |
| 32 | `count * stored` | `byte[]` | `stored = 0` if `count == 0` or `firstDiff == 8`, else `8 - firstDiff` contiguous `count`-byte banks |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

`OpenBWV1View` validates exact length using `uint64` arithmetic, `minKey <= maxKey`,
canonical `firstDiff == bwv1FirstDiffBank(minKey, maxKey)` when `count > 0`, and
CRC32C.

### BitWeaving/V vertical bit-sliced layout (24-byte header)

Authoritative sources: [`internal/storeio/bitweaving.go`](../../internal/storeio/bitweaving.go),
[`internal/storeio/bitweaving_scan.go`](../../internal/storeio/bitweaving_scan.go).

Encodes FOR-shifted unsigned or sign-bit-flipped `int64` values into L1D-sized
groups of up to `bwvGroupWords = 16` 64-bit words (`1,024` rows per group),
storing bit planes **MSB-first** so early-stop predicate scans
(`BitWeavingEq`, `Ne`, `Lt`, `Le`, `Gt`, `Ge`, fused `Between`) halt as soon as
all candidate lanes in a 64-row word are resolved.

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"BWV1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `bitWidth` in `[0, 64]` |
| 6 | 2 | `u16` | `flags`: bit `0` (`bwvFlagNulls = 1`), bit `1` (`bwvFlagSigned = 2`); bits `2..15` must be `0` |
| 8 | 4 | `u32` | `rows` |
| 12 | 4 | `u32` | `bodyLen` (equals `nullBytes + numWords * bitWidth * 8`, where `numWords = ceil(rows / 64)`) |
| 16 | 8 | `u64` | `base` (order-preserving minimum; if `bitWidth < 64`, `base <= MaxUint64 - ((1<<bitWidth)-1)`) |
| 24 | `bodyLen` | `byte[]` | Optional `numWords * 8` validity bitmap (bit=1 non-null; unused tail bits must be `0`) + MSB-first bit-plane groups |
| `24+bodyLen` | 4 | `u32` | Castagnoli CRC32C over `[0, 24+bodyLen)` |

`OpenBitWeavingInto` validates magic, version, `bitWidth <= 64`, reserved flag
bits, overflow-guarded `base`, exact `bodyLen`, CRC32C, and zeroed validity
bitmap tail bits.

---

## `CSC1` recursive cascading column codec

Authoritative source: [`internal/storeio/cascade_codec.go`](../../internal/storeio/cascade_codec.go).

`CSC1` encodes one typed column as a recursive tree of compression nodes
(depth bounded by `cscMaxDepth = 4`) chosen via O(1) stratified sampling
(`cscSampleMax = 64`). Predicate pushdown (`CascadeOpEq`, `Ne`, `Lt`, `Le`, `Gt`,
`Ge`, `Between`, `In`) evaluates directly over the compressed representation.

### Header (16 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CSC1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `colType`: `0=CascadeTypeInt64`, `1=CascadeTypeFloat64`, `2=CascadeTypeBytes` |
| 6 | 2 | `u16` | `flags`: bit `0` (`cscFlagNulls = 1`); bits `1..15` must be `0` |
| 8 | 4 | `u32` | `rows` |
| 12 | 4 | `u32` | `bodyLen` (`>= 1`; `16 + bodyLen + 4 == len(src)`) |
| 16 | `bodyLen` | `byte[]` | Optional `ceil(rows / 8)` validity bitmap (when `flags & 1 != 0`; unused tail bits must be `0`) + root node |
| `16+bodyLen` | 4 | `u32` | Castagnoli CRC32C over `[0, 16+bodyLen)` |

### Recursive node scheme tags (leading `u8`)

| Tag | Constant | Role |
| ---: | --- | --- |
| 0 | `CascadeConstant` | Single constant value for all rows in node |
| 1 | `CascadeUncompressedInt` | Raw LE `int64` values |
| 2 | `CascadeBitPackFOR` | Frame-of-reference base + bit-packed offsets |
| 3 | `CascadeDeltaFOR` | First-order delta + FOR bit-packing |
| 4 | `CascadeRLE` | Run-length encoding with recursive value and run-length child nodes |
| 5 | `CascadeDict` | Dictionary (`<= cscMaxDict = 4096`) with recursive dict and code child nodes (supports dict-of-FSST) |
| 6 | `CascadeALP` | Embedded [`ALP1`](#alp1-adaptive-lossless-float64-and-decimal-block) float64 block |
| 7 | `CascadePseudoDecimal` | Fixed decimal scaling (`scale <= 6`) + exception list (`excN <= rows`) |
| 8 | `CascadeFSST` | Length-prefixed embedded [`VS` StructuralFSST](#vs-structural-string-column-including-fsst) payload |
| 9 | `CascadeUncompressedBytes` | `(rows + 1) * u32` LE offsets + concatenated raw bytes |
| 10 | `CascadeSparseNull` | Top-level view tag reported when `cscFlagNulls` is set |

`OpenCascadeInto` validates magic, version, `colType`, reserved flags, exact
length, CRC32C, zeroed null-bitmap tail bits, depth bound (`<= cscMaxDepth + 1`),
and consumes the entire body with zero trailing bytes.

---

## `VS` structural string column (including FSST)

Authoritative sources: [`internal/storeio/structural_column.go`](../../internal/storeio/structural_column.go),
[`internal/storeio/structural_fsst.go`](../../internal/storeio/structural_fsst.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 2 | ASCII | Magic `"VS"` |
| 2 | 1 | `u8` | Version `1` |
| 3 | 1 | `u8` | `kind`: `0=Raw`, `1=Timestamp`, `2=UUID`, `3=IP`, `4=FSST`, `5=ALP` |
| 4 | 4 | `u32` | `rows` (`<= 1<<24`) |
| 8 | variable | `byte[]` | Kind-specific payload |

For `kind = 4` (`StructuralFSST`):

1. `symCnt: u8` (`<= 255`).
2. `lens[symCnt]: u8[]` (each in `[1, 8]`).
3. Concatenated symbol bytes (exact sum of `lens`).
4. Raw row offset index (`rawOffsetIndex`) and compressed code bytes.
5. Code `255` (`fsstEscapeCode`) escapes the next literal byte; decoders fail
   with `ErrStructuralCorrupt` on a trailing `255` or any code `>= symCnt`.

For shared-dictionary FSST columns inside compact leaves,
[`internal/storeio/table_dict.go`](../../internal/storeio/table_dict.go) defines
a 10-byte header (`magic[4]`, `dictID u16`, `rows u32`) with magic `"VFD1"` or
canonical `"VFC1"`, referencing an immutable `"VTD1"` dictionary (28-byte header
+ template section + FSST section + 4-byte trailing CRC32C).

---

## `VCC2`, `VCD1`, and `VFD1` cross-column correlation

### `VCC2` multi-column MST correlation frame

Authoritative source: [`internal/storeio/vcc2_correlation_mst.go`](../../internal/storeio/vcc2_correlation_mst.go).

Stores up to 64 columns (`VCCMaxCols = 64`) as an acyclic Maximum Spanning
Forest of root, affine-integer residual, and FD-dictionary-folded child columns.

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCC2"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `flags` (must be `0`) |
| 6 | 2 | `u16` | `colCount` in `[1, 64]` |
| 8 | 4 | `u32` | `rows` (`<= 1<<24`) |
| 12 | 4 | `u32` | `payloadLen` |
| 16 | 2 | `u16` | `edgeCount` (number of entries with `parent >= 0`) |
| 18 | 2 | `u16` | Reserved (must be `0`) |
| 20 | 4 | `u32` | Reserved (must be `0`) |

Payload starts with `colCount * 20`-byte directory entries:
`kind: u8` (`1=Int64`, `2=String`), `enc: u8` (`0=IntConst`, `1=IntFOR`,
`2=IntAffine`, `10=StrRaw`, `11=StrDict`, `12=StrFDFromDict`), `parent: i8`
(`-1` for root or `[0, colCount)`), `bitWidth: u8`, `off: u32`, `dataLen: u32`,
`dictN: u32`, `excN: u32`. Trailing 4-byte LE Castagnoli CRC32C covers
`[0, 24 + payloadLen)`.

`OpenVCC2ViewInto` rejects self-loops, out-of-range parents, and cycles
(`ErrVCC2Cycle`), overlapping spans, and exact length mismatches.

- `VCCEncIntAffine` body: `parent(1) | bw(1) | div(4) | mul(8) | bias(8) | excCount(4)`
  (26 B) + bitpacked residuals + `excCount * (row u32, val i64)`.
- `VCCEncStrFDFromDict` body: `parentIdx(1) | childDictCount(2) | childDictOff[(dictCount+1)*4] | childDictBytes | mapLen(4) | mapCodes(1B or 2B) | excCount(4) | excPairs(u32 row, u16 code)`.

### `VCD1` cross-column delta block

Authoritative source: [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCD1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `bitWidth` (`<= 64`) |
| 6 | 1 | `u8` | `flags`: bit `0` (`vcdFlagHasNullB = 1`); bits `1..7` must be `0` |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `rows` |
| 12 | 8 | `i64` | `minDelta` baseline (`colB - colA`) |
| 20 | 4 | `u32` | `excCount` (12 B each: `rowID u32`, `val i64`, strictly ascending `rowID < rows`) |
| 24 | 4 | `u32` | `nullVRPLen` (`0` if `flags & 1 == 0`) |
| 28 | 4 | `u32` | `packedLen` (must equal `ceil(rows * bitWidth / 8)`) |

Body order: `packed`, `exceptions`, optional `nullVRP` (`VRP1`), trailing 4-byte
LE Castagnoli CRC32C over `[0, len-4)`.

### `VFD1` functional-dependency dictionary fold

Authoritative source: [`internal/storeio/vcc1_correlation.go`](../../internal/storeio/vcc1_correlation.go).

(Distinct from the shared-`TableDict` FSST column tag `VFD1` in
`internal/storeio/table_dict.go`.)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VFD1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 3 | `byte[3]` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `rows` |
| 12 | 4 | `u32` | `cardA` (determinant cardinality) |
| 16 | 4 | `u32` | `cardB` (dependent cardinality) |
| 20 | 4 | `u32` | `excCount` (8 B each: `rowID u32`, `codeB u32`, strictly ascending `rowID < rows`) |
| 24 | 4 | `u32` | `dataBLen` |

Body order: `fdMap[cardA]` (`u32`, each `< cardB` or `0xFFFFFFFF` NULL sentinel),
`offsetsB[cardB+1]` (`u32`, `offsets[0] == 0`, `offsets[cardB] == dataBLen`),
`dataB` (strictly lexicographically ascending entries), `excPairs[excCount]`,
trailing 4-byte LE Castagnoli CRC32C over `[0, len-4)`.

---

## `VRS1`, `VRT1`, and `TVR1` fixed-schema typed storage

Column kinds shared across all three formats: `1=Int64` (8 B), `2=Float64` (8 B),
`3=Bool` (1 B), `4=Text` (var-length), `5=Timestamp` (8 B Unix nanos),
`6=UUID` (16 B raw). Maximum columns: `1024`.

### `VRS1` columnar stripe

Authoritative source: [`internal/storeio/compact_primary_vrt1.go`](../../internal/storeio/compact_primary_vrt1.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VRS1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 2 | `u16` | `colCount` in `[1, 1024]` |
| 8 | 4 | `u32` | `rowCount` (`<= 1<<20`) |
| 12 | `colCount * 8` | `{u32, u32}[]` | Column directory: `(offset, length)` relative to stripe start |
| variable | variable | `byte[]` | Column blocks; leading byte is `(codec << 1) | hasNulls` (`0=Const`, `1=FOR`, `2=DeltaFOR`, `3=BoolPack`, `4=UUIDRaw`, `5=ALP`, `6=Structural`, `7=TextDict`) |
| `len-4` | 4 | `u32` | Castagnoli CRC32C over `[0, len-4)` |

### `VRT1` single-row typed tuple

Authoritative source: [`store/durable/store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go).

8-byte header (`"VRT1"`, version `1`, reserved/column metadata), followed by
`ceil(colCount / 8)` null-bitmap bytes, fixed-width column slots,
`varCount * 4`-byte text offsets, and concatenated text bytes.

### `TVR1` snapshot-pinned durable `VRS1` envelope

Authoritative source: [`store/durable/store_file_vrs1_table.go`](../../store/durable/store_file_vrs1_table.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"TVR1"` |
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

---

## `DML1` differential MVCC patch log

Authoritative source: [`internal/storeio/dml1_differential_mvcc.go`](../../internal/storeio/dml1_differential_mvcc.go).

### Header (32 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"DML1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 2 | `u16` | `colCount` in `[1, 64]` |
| 8 | 4 | `u32` | `baseRows` (`<= 1<<20`) |
| 12 | 4 | `u32` | `entryCount` |
| 16 | 4 | `u32` | `strLen` |
| 20 | 8 | `u64` | `baseSchemaHash` |
| 28 | 4 | `u32` | Castagnoli CRC32C over `hdr[0:28] ∥ payload[32:]` |

### Record layout (24 bytes each, little-endian)

| Record offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 8 | `u64` | `txID` (must be non-decreasing across entries) |
| 8 | 8 | `u64` | `val` (`int64`/`float64` bits, `bool` 0/1, or `strOff \| (strLen << 32)`) |
| 16 | 4 | `u32` | `rowID` (`< baseRows`) |
| 20 | 2 | `u16` | `colID` (`0` for Delete/Restore; `< colCount` otherwise) |
| 22 | 1 | `u8` | `op` (`1=SetInt64`, `2=SetFloat64`, `3=SetBool`, `4=SetBytes`, `5=SetNull`, `6=Delete`, `7=Restore`) |
| 23 | 1 | `u8` | `flags` (must be `0`) |

The string delta arena (`strLen` bytes) immediately follows the entry array.
`UnmarshalDML1` checks overflow with `entryCount > math.MaxUint64/24`, verifies
exact length, CRC32C, schema hash (`ErrDML1SchemaMismatch`), non-decreasing
`txID` (`ErrDML1NonMonotonicTx`), and `off <= strLen && ln <= strLen - off` for
every `SetBytes` entry.

---

## `TTD1` columnar XOR time-travel delta log

Authoritative source: [`store/durable/columnar_delta_log.go`](../../store/durable/columnar_delta_log.go).

`TTD1` records only changed column deltas per update using self-inverse
byte-masked XOR encoding inside pointer-free append-only slabs. Transactions
are ordered monotonically (`txID >= lastTxID`), and each `rowID` maintains a
backward-linked chain terminating at `ttdNoPrev = 0xFFFFFFFF`.

### Header (20 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"TTD1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 2 | `u16` | `numCols` in `[1, 64]` |
| 8 | 4 | `u32` | `nRows` (length of `rowHead` array) |
| 12 | 4 | `u32` | `nMetas` (count of serialized delta entries) |
| 16 | 4 | `u32` | `dataLen` (byte length of delta arena) |

### Body and trailer

1. `rowHead[nRows]` (`u32` LE each; `0xFFFFFFFF` or `< nMetas`).
2. `metas[nMetas]` (`29` bytes each, LE):
   - `[0, 8)` `txID: u64` (non-decreasing across entries)
   - `[8, 16)` `colMask: u64` (no bits set `>= numCols`)
   - `[16, 20)` `prev: u32` (`0xFFFFFFFF` or `< entryIndex`)
   - `[20, 24)` `rowID: u32` (`< nRows`)
   - `[24, 28)` `off: u32` (`<= dataLen`)
   - `[28]` `op: u8` (`1=ttdOpUpdate`, `2=ttdOpInsert`, `3=ttdOpDelete`)
3. `data[dataLen]`: byte-masked XOR delta payload (`DeltaCellNull`, `Int64`, `Float64`, `Bool`).
4. Trailer (4 B LE): Castagnoli CRC32C over `[0, len-4)`.

`UnmarshalColumnarDeltaLog` verifies exact `uint64` length, CRC32C, monotonic
`txID`, acyclic backward `prev < i` links, valid `op`, and bounded `colMask`.

---

## `VDV1` 3-tier roaring leaf delete vector

Authoritative source: [`internal/storeio/delete_vector.go`](../../internal/storeio/delete_vector.go).

`VDV1` stores ordered, versioned positional deletes per leaf using Tier 0
whole-leaf drop flags (`entryFlagDropped = 1`), Tier 1 embedded
[`VBM1`](#vbm1-canonical-64k-container-bitmap) roaring bitmaps, and Tier 2
lazy single-pass compaction.

### Header (24 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VDV1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 3 | `byte[3]` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `LeafID` |
| 16 | 4 | `u32` | `RowCount` |
| 20 | 4 | `u32` | `entryCount` |

### Entries (16-byte header each, little-endian)

| Entry offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 8 | `u64` | `txID` (strictly positive and non-decreasing) |
| 8 | 1 | `u8` | `flags`: bit `0` (`entryFlagDropped = 1`); bits `1..7` must be `0` |
| 9 | 3 | `byte[3]` | Reserved (must be `0`) |
| 12 | 4 | `u32` | `payloadLen` (`0` when `entryFlagDropped` set; else valid `VBM1` frame) |

Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`.
`UnmarshalDeleteVectorInto` verifies exact frame consumption, CRC32C,
monotonic `txID`, empty payload on dropped entries, and decodes each active
entry via `bitmap.UnmarshalInto`.

---

## `VCSW` copy-on-write column-swap chunk

Authoritative source: [`internal/storeio/column_swap_update.go`](../../internal/storeio/column_swap_update.go).

`VCSW` stores one immutable, versioned column chunk so bulk `UPDATE`s swap
only modified column chunks across MVCC manifests without rewriting untouched
columns.

### Header (24 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCSW"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `kind`: `1=ColumnInt64`, `2=ColumnFloat64`, `3=ColumnBytes` |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `rows` |
| 12 | 8 | `u64` | `version` |
| 20 | 4 | `u32` | `payloadLen` (`24 + payloadLen + 4 == len(src)`) |

Payload layout:
- `ColumnInt64` / `ColumnFloat64`: `rows * 8` bytes LE (`int64` or IEEE-754 `float64`).
- `ColumnBytes`: `offsets[(rows+1) * 4]` (LE `u32`, `offsets[0] == 0`, monotonic, `offsets[rows] == dataLen`), `dataLen: u32`, `bytesData[dataLen]`.
- Trailer (4 B LE): Castagnoli CRC32C over `[0, 24 + payloadLen)`.

---

## `VLD1` lazy tombstone secondary index delete frame

Authoritative source: [`internal/storeio/lazy_index_delete.go`](../../internal/storeio/lazy_index_delete.go).

`VLD1` wraps a single generation-stamped shared tombstone bitmap (`VBM1`)
across all secondary and full-text indexes of a table, triggering lazy physical
compaction at `DefaultLazyCompactWatermarkBps = 3000` (30.00%).

### Frame layout (24-byte header + `VBM1` + 4-byte CRC32C)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VLD1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 3 | `byte[3]` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `generation` |
| 16 | 4 | `u32` | `watermarkBps` (`<= 10000`) |
| 20 | 4 | `u32` | `bodyLen` (byte length of embedded `VBM1` frame) |
| 24 | `bodyLen` | `byte[]` | Embedded [`VBM1`](#vbm1-canonical-64k-container-bitmap) bitmap |
| `24+bodyLen` | 4 | `u32` | Castagnoli CRC32C over `[0, 24 + bodyLen)` |

---

## `VPR1` piggyback inline repack metadata

Authoritative source: [`internal/storeio/piggyback_repack.go`](../../internal/storeio/piggyback_repack.go).

`VPR1` persists per-leaf live/dead byte accounting used by the synchronous,
micro-budgeted worst-first inline repacker and under-filled leaf coalescer
(`DefaultMinBloatPct = 5`, `DefaultCoalesceFillPct = 35`).

### Header (24 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VPR1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `minBloatPct` |
| 6 | 1 | `u8` | `coalesceFillPct` |
| 7 | 1 | `u8` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `totalLive` (must equal sum of `liveBytes` across all leaf records) |
| 16 | 4 | `u32` | `liveCount` |
| 20 | 4 | `u32` | Reserved (must be `0`) |

Payload: `liveCount * 20` bytes in key order (`id: u64`, `targetBytes: u32 > 0`,
`liveBytes: u32`, `deadBytes: u32`). Trailing 4-byte LE Castagnoli CRC32C
covers `[0, len-4)`.

---

## `VSB1` snapshot-pinned sidecar bundle

Authoritative source: [`internal/storeio/vsb1_sidecar_bundle.go`](../../internal/storeio/vsb1_sidecar_bundle.go).

`VSB1` (header version byte `2`) unifies five optional snapshot-pinned sidecar
sections in a single atomic, mmap-loadable file bounded by `vsbMaxFileBytes = (1<<31) - 1`.

### Header (128 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VSB1"` |
| 4 | 1 | `u8` | Version `2` |
| 5 | 3 | `byte[3]` | Flags / reserved (must be `0`) |
| 8 | 16 | `byte[16]` | `StoreID` |
| 24 | 8 | `u64` | `Generation` |
| 32 | 8 | `u64` | `PrimaryRoot.Offset` |
| 40 | 8 | `u64` | `PrimaryRoot.LogicalID` |
| 48 | 8 | `u64` | `PrimaryRoot.Generation` |
| 56 | 4 | `u32` | `PrimaryRoot.Length` |
| 60 | 1 | `u8` | `PrimaryRoot.Kind` |
| 61 | 3 | `byte[3]` | Padding (must be `0`) |
| 64 | 8 | `u64` | `FileEnd` |
| 72 | 8 | `u64` | `RowCount` |
| 80 | 8 | `u64` | Reserved (must be `0`) |
| 88 | 40 | `5 * {u32 off, u32 len}` | Section table: `[0]` `VZM1`, `[1]` `TBI1`, `[2]` `TDI1`, `[3]` `TVC1`, `[4]` `VCS1` |

Sections must be strictly contiguous starting at byte `128` with zero gaps and
zero trailing bytes before the 4-byte LE Castagnoli CRC32C trailer covering
`[0, len-4)`. Section envelopes in `store/durable/`:

- `TBI1` (`80 B` header + CRC32C): [`store/durable/store_file_bsi.go`](../../store/durable/store_file_bsi.go), wraps `BSI1` columns.
- `TDI1` (`80 B` header + CRC32C): [`store/durable/store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go), wraps `VBD1` columns.
- `TVC1` (`84 B` header + CRC32C): [`store/durable/store_file_vcc1.go`](../../store/durable/store_file_vcc1.go), wraps `VCD1` and `VFD1` entries.
- `VZM1` (`16 B` header + column-major mins/maxs/blooms/nulls + CRC32C): [`internal/storeio/zonemap_table.go`](../../internal/storeio/zonemap_table.go).

---

## `VRP1`, `BSI1`, `VBD1`, and `VCS1` sidecar payloads

### `VRP1` hybrid Roaring + Run + Elias-Fano postings

Authoritative source: [`internal/storeio/roaring_postings.go`](../../internal/storeio/roaring_postings.go).

- Header (20 B LE): `magic="VRP1"`, `ver=1`, `flags=0`, `reserved=0`, `chunkCount: u32`, `totalCard: u64`.
- Directory (`chunkCount * 12 B`, strictly ascending `key: u16`): `key(2) | kind(1) | rsv(1) | cardMinus1(2) | elemCount(2) | offset(4)`.
- Container kinds: `0=Array` (`elemCount * u16`, `1..4096`), `1=Bitmap` (`8192 B` = `1024 * u64`), `2=Run` (`elemCount * (start u16, lenMinus1 u16)`, `1..2048`), `3=EliasFano` (`[lowBits:u8][0:u8][highByteLen:u16][lowPacked][highUnary]`, `card <= 4096`).
- Trailer: 4-byte LE Castagnoli CRC32C over `[0, len-4)`.

### `BSI1` bit-sliced index

Authoritative source: [`internal/storeio/vrp1_bsi.go`](../../internal/storeio/vrp1_bsi.go).

- Header (32 B LE): `magic="BSI1"`, `ver=1`, `bitWidth(u8, 0..64)`, `flags=0`, `rsv=0`, `rows(u32)`, `minVal(i64)`, `maxVal(i64)`, `ebmLen(u32)`.
- Slice table: `bitWidth * u32` lengths.
- Payloads: `ebm` (`VRP1`), then `slice[0..bitWidth-1]` (each `VRP1`).
- Trailer: 4-byte LE Castagnoli CRC32C over `[0, len-4)`.

### `VBD1` order-preserving string dictionary `BSI1`

Authoritative source: [`internal/storeio/vrp1_bsi_dict.go`](../../internal/storeio/vrp1_bsi_dict.go).

- Header (24 B LE): `magic="VBD1"`, `ver=1`, `flags=0`, `rsv=0`, `rows(u32)`, `card(u32)`, `dataLen(u32)`, `bsiLen(u32)`.
- Body: `offsets[(card+1)*4]` (monotonic, `[0]==0`, `[card]==dataLen`), `data[dataLen]` (strictly ascending lexicographically), `bsi[bsiLen]` (`BSI1` of IDs `0..card-1`).
- Trailer: 4-byte LE Castagnoli CRC32C over `[0, len-4)`.
- Default cardinality cap: `DefaultDictBSIMaxCard = 16384`.

### `VCS1` table and column statistics block

Authoritative source: [`internal/storeio/vcs1_stats.go`](../../internal/storeio/vcs1_stats.go).

(Distinct from the compact primary leaf stripe `VCS1` in
[Format 0](../format.md#read-a-compact-leaf).)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCS1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `flags` (must be `0`) |
| 6 | 2 | `u16` | `colCount` (`<= 1024`) |
| 8 | 8 | `u64` | `rowCount` |
| 16 | 2 | `u16` | `corrCount` (`<= 4096`) |
| 18 | 2 | `u16` | Reserved (must be `0`) |
| 20 | 4 | `u32` | `payloadLen` (excludes header, directory, correlation table, and trailer) |
| 24 | 8 | `u64` | `generation` |

Followed by:
- Column directory (`colCount * 16 B`, strictly ascending `colID`): `colID(4) | offset(4) | length(4) | kind(1: 1=Int64,2=Float64,3=String,4=Bool) | flags(1: bit0=HasMinMax, bit1=HasHLL, bit2=HasHist, bit3=ExactNDV) | bucketCount(1, <=64) | rsv(1=0)`.
- Column payloads (48 B fixed header: `nonNull(8) | nullCount(8) | ndv(8) | minVal(8) | maxVal(8) | avgWidth(4) | mcvCount(2, <=8) | rsv(2=0)`, optional 1024 B HLL (`p=10`), optional `bucketCount * 16 B` equi-depth histogram `{upper u64, count u32, distinct u32}`, optional `mcvCount * 16 B` MCV table `{key u64, count u64}`).
- Correlation table (`corrCount * 24 B`, strictly ascending `(colA, colB)`, `colA < colB`): `colA(4) | colB(4) | corrMilli(i16, [-1000,1000]) | fdABMilli(u16, [0,1000]) | fdBAMilli(u16, [0,1000]) | flags(u16: bit0=VCD1, bit1=VFD1) | jointNDV(u64)`.
- Trailer: 4-byte LE Castagnoli CRC32C over `[0, len-4)`.

`OpenVCS1Into` enforces `nonNull + nullCount == rowCount`, `minVal <= maxVal`,
`hasHist == (bucketCount > 0)`, histogram bucket sums equal to `nonNull`, and
strictly bounded MCV counts.

---

## `VBM1` canonical 64K container bitmap

Authoritative sources: [`internal/bitmap/codec.go`](../../internal/bitmap/codec.go),
[`internal/bitmap/container.go`](../../internal/bitmap/container.go).

`VBM1` is the canonical wire codec for shared pointer-free 64K-doc adaptive
`Array`/`Bitmap`/`Run` containers (`ChunkSize = 65536`, `ChunkWords = 1024`,
`MaxArrayCard = 4096`).

### Header (28 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VBM1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 3 | `byte[3]` | Reserved (must be `0`) |
| 8 | 4 | `u32` | `card` (must equal sum of chunk cardinalities) |
| 12 | 4 | `u32` | `chunkCount` (`<= 65536`) |
| 16 | 4 | `u32` | `arrLen` (`u16` elements) |
| 20 | 4 | `u32` | `bmpLen` (`u64` words) |
| 24 | 4 | `u32` | `runLen` (`u32` packed runs) |

### Body and trailer

1. **Chunk directory** (`chunkCount * 16 B`, strictly ascending `key: u16`):
   - `[0, 2)` `key: u16`
   - `[2]` `kind: u8` (`0=ChunkArray`, `1=ChunkBitmap`, `2=ChunkRun`)
   - `[3]` reserved (`0`)
   - `[4, 8)` `card: u32` (`1..65536`)
   - `[8, 12)` `off: u32` (index into corresponding slab)
   - `[12, 16)` `count: u32` (`1..4096` for Array, `1024` for Bitmap, `1..65535` for Run)
2. **Slabs**: `Arrays[arrLen]` (`u16`), `Bitmaps[bmpLen]` (`u64`), `Runs[runLen]` (`u32`, packed `start | ((end-start) << 16)`).
3. **Trailer** (4 B LE): Castagnoli CRC32C over `[0, len-4)`.

`UnmarshalInto` computes exact total size with `uint64` arithmetic, validates
CRC32C, rejects non-zero reserved bytes, enforces strictly ascending chunk keys,
verifies slab bounds for every chunk, and checks `sumCard == card`.

---

## `VSK1` smart skip index

Authoritative source: [`internal/storeio/vsk1_smart_skip_index.go`](../../internal/storeio/vsk1_smart_skip_index.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VSK1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `numCols` in `[1, 64]` |
| 6 | 1 | `u8` | `bboxDims` (`0`, `2`, or `3`) |
| 7 | 1 | `u8` | `flags`: bit `0` (`VSK1FlagHilbert = 1`); else Morton Z-order |
| 8 | 4 | `u32` | `numLeaves` |
| 12 | 4 | `u32` | `totalRows` |
| 16 | 4 | `u32` | Reserved (must be `0`) |
| 20 | 4 | `u32` | `metaLen` |
| 24 | 4 | `u32` | `filterLen` |
| 28 | 4 | `u32` | Castagnoli CRC32C over `hdr[0:28] ∥ payload[32:]` |

Payload order:
1. `leafRowCounts[numLeaves]` (`u32` each).
2. Optional `bboxes[numLeaves]`, each `16 + 8*bboxDims` bytes (`minCode u64`, `maxCode u64`, then `bboxDims * (minCoord u32, maxCoord u32)`).
3. `descs[numLeaves * numCols]` (`36 B` each): `minVal(i64) | maxVal(i64) | distinct(u32) | seed(u32) | filterOff(u32) | segLen(u32) | segCount(u16) | kind(u8: 0=None,1=Single,2=Fuse8,3=Fuse16) | flags(u8: bit0=HasNull, bit1=AllNull, bit2=IsStringHash)`.
4. `filters[filterLen]`: 8-bit or 16-bit Binary-Fuse / 3-partition XOR fingerprint arrays.

`OpenVSK1ZeroCopy` guards every multiplication against `uint64` overflow before
computing `metaLen == leavesLen + bboxesLen + descsLen`.

---

## `HCS1` homomorphic sketch bundle

Authoritative source: [`query/sota_homomorphic_sketches.go`](../../query/sota_homomorphic_sketches.go).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"HCS1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `hllP` (`[4, 16]` when HLL flag set; default `14`) |
| 6 | 2 | `u16` | `flags`: bit `0` Moments (required), bit `1` HLL, bit `2` HLLDense, bit `3` KLL, bit `4` SpaceSaving, bit `5` DisjointDistinct |
| 8 | 8 | `u64` | `Count` |
| 16 | 8 | `u64` | `NullCount` (`<= Count`) |
| 24 | 8 | `i64` | `Min` (`<= Max` when `Count > NullCount`) |
| 32 | 8 | `i64` | `Max` |
| 40 | 8 | `i64` | `Sum.Hi` (signed 128-bit sum high half) |
| 48 | 8 | `u64` | `Sum.Lo` (signed 128-bit sum low half) |
| 56 | 8 | `f64` | `Mean` (must be finite) |
| 64 | 8 | `f64` | `M2` (Welford/Chan sum of squared deviations; finite and `>= 0`) |
| 72 | 8 | `u64` | `ExactDistinct` |

Optional sections follow in order:
- **HLL++:** if `HLLDense`, `ceil((1<<hllP) * 6 / 8)` bytes of 6-bit packed registers; else `count: u32` + `count * u32` packed `(reg<<6)|rho`.
- **KLL:** `k: u16 | numLevels: u8 | rsv: u8` + `numLevels * u32` level lengths + `totalCount: u64` + level `i64` values.
- **SpaceSaving:** `cap: u16 | numEntries: u16` + `numEntries * 24 B` `{key i64, count u64, err u64}`.
- **Trailer:** 4-byte LE Castagnoli CRC32C over `[0, len-4)`.
