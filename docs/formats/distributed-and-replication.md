# Distributed exchange and replication binary formats

[Documentation](../README.md) / [Reference](../reference/README.md) · [Choose a protocol](../reference/protocols.md) · [Wire protocols](wire-protocols.md)

Use this specification to decode, validate, or audit the columnar binary
formats used in replicated Raft mutation batches (`VCR1`), shard-to-coordinator
streaming (`VZT1`), and worker-to-worker exchange blocks (`XCB2`).

All offsets are zero-based. All multi-byte integers in `VCR1`, `VZT1`, and
`XCB2` are **little-endian**. Every CRC32C checksum uses the Castagnoli
polynomial (`crc32.Castagnoli`).

## Contents

- [`VCR1`: columnar Raft batch codec](#vcr1-columnar-raft-batch-codec)
- [`VDS1`: Merkle leaf delta snapshot stream](#vds1-merkle-leaf-delta-snapshot-stream)
- [`VDSQ`: deterministic cross-shard batch envelope](#vdsq-deterministic-cross-shard-batch-envelope)
- [`VZT1`: zero-transcode shard streaming](#vzt1-zero-transcode-shard-streaming)
- [`XCB2`: columnar exchange block framing](#xcb2-columnar-exchange-block-framing)
- [Source map](#source-map)

## `VCR1`: columnar Raft batch codec

Implemented in
[`internal/replication/vcr1_columnar_batch_log.go`](../../internal/replication/vcr1_columnar_batch_log.go)
with mutation-batch envelope integration and cursor auto-dispatch in
[`internal/replication/compact_batch_codec.go`](../../internal/replication/compact_batch_codec.go).

`VCR1` transposes a batch of row mutations (`INSERT` / `UPDATE` / `DELETE`)
into strictly contiguous, non-overlapping columnar sections protected by a
trailing Castagnoli CRC32C. `CompactBatchEncoder.EncodeInto` encodes eligible
multi-row batches without auxiliary metadata in both `RMB1` and `VCR1` and
emits `VCR1` whenever it is strictly smaller. `CompactBatchCursor.Open`
auto-dispatches on the `"VCR1"` magic bytes.

### Header layout (56 bytes)

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCR1"` (`0x56 0x43 0x52 0x31`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Flags, must equal `0` (reserved) |
| 6 | 2 | `uint16` | `colCount` (`<= 1024`) |
| 8 | 4 | `uint32` | `rowCount` (`<= MaxMutations` = `65,536`) |
| 12 | 4 | `uint32` | `opOff` (must equal `56`) |
| 16 | 4 | `uint32` | `pkOff` (`opOff + ceil(rowCount * 2 / 8)`) |
| 20 | 4 | `uint32` | `lsnOff` |
| 24 | 4 | `uint32` | `schemaOff` |
| 28 | 4 | `uint32` | `nullOff` (`schemaOff + colCount * 16`) |
| 32 | 4 | `uint32` | `dataOff` |
| 36 | 4 | `uint32` | `totalLen` (must equal `len(frame)`, including 56-byte header and 4-byte trailer) |
| 40 | 16 | bytes | Reserved; every byte must equal `0x00` |

### Section order

Sections are strictly contiguous with no padding or gap bytes:

1. **Op section `[opOff .. pkOff)`:** 2 bits per row, LSB-first:
   `0` = `VCROpInsert`, `1` = `VCROpUpdate`, `2` = `VCROpDelete`. Code `3` and
   any nonzero unused high bits in the final byte are rejected (`ErrVCR1Corrupt`).
2. **PK section `[pkOff .. lsnOff)`:** Encoded `uint64` stream (empty if
   `rowCount == 0`).
3. **LSN section `[lsnOff .. schemaOff)`:** Encoded `uint64` stream (empty if
   `rowCount == 0`).
4. **Schema directory `[schemaOff .. nullOff)`:** `colCount` 16-byte entries:

   | Offset | Bytes | Type | Meaning |
   | ---: | ---: | --- | --- |
   | 0 | 1 | `uint8` | `VCRColKind`: `0` = `VCRColInt64`, `1` = `VCRColString` |
   | 1 | 1 | `uint8` | `encMode` (stream encoding tag) |
   | 2 | 1 | `uint8` | Column flags: `1<<0` = `vcrColFlagHasNull`, `1<<1` = `vcrColFlagAllNull`; other bits must be `0` |
   | 3 | 1 | `uint8` | Reserved, must equal `0` |
   | 4 | 4 | `uint32` | `nullOff` relative to header `nullOff` (strictly cumulative) |
   | 8 | 4 | `uint32` | `dataOff` relative to header `dataOff` (strictly cumulative) |
   | 12 | 4 | `uint32` | `dataLen` (byte length of column payload) |

5. **Null section `[nullOff .. dataOff)`:** Concatenated `ceil(rowCount / 8)`-byte
   LSB-first bitmaps emitted only for columns with `vcrColFlagHasNull` set
   (`1` = NULL). Unused high bits in the last byte must be `0`. For
   `rowCount > 0`, `vcrColFlagAllNull` requires `vcrColFlagHasNull` to be set.
6. **Data section `[dataOff .. totalLen-4)`:** Concatenated column payloads.
   For `rowCount == 0` or `vcrColFlagAllNull`, `dataLen` must be `0` and
   `encMode` must be `0` (`vcrStrEncEmpty`).
7. **Trailer `[totalLen-4 .. totalLen)`:** Castagnoli CRC32C (LE `uint32`)
   over `[0 .. totalLen-4)`.

### Integer / `uint64` stream encodings

The first byte of every non-empty integer stream is its mode tag (which must
also match the directory `encMode` for typed `VCRColInt64` columns). Bit-packed
streams store `width` bits per value LSB-first across
`ceil(count * width / 8)` bytes, rejecting extra bytes or nonzero trailing
bits.

| Mode | Name | Payload after mode byte |
| ---: | --- | --- |
| 0 | `vcrIntEncConst` | `val` (u64 LE, exact length 8) |
| 1 | `vcrIntEncDeltaFOR` | `first` (u64 LE), `base` (u64 LE), `width` (u8, `<= 64`), bit-packed `rowCount - 1` wrapping deltas (`cur += base + d[i-1]`; empty when `width == 0`) |
| 2 | `vcrIntEncFOR` | `base` (u64 LE), `width` (u8, `<= 64`), bit-packed `rowCount` offsets (`vals[i] = base + d[i]`; empty when `width == 0`) |
| 3 | `vcrIntEncRLE` | `runCount` (u32 LE, `<= rowCount`), `runCount` records of `(val u64 LE, cnt u32 LE)`; `cnt >= 1`, sum equals `rowCount` |
| 4 | `vcrIntEncRaw` | `rowCount` little-endian `uint64` values |

### String stream encodings

`encMode` is stored in the column directory (no leading mode byte in the
payload):

| Mode | Name | Payload |
| ---: | --- | --- |
| 0 | `vcrStrEncEmpty` | Empty (only valid when `rowCount == 0` or `vcrColFlagAllNull`) |
| 1 | `vcrStrEncConst` | `len` (u32 LE, `<= 4 MiB`), `len` bytes |
| 2 | `vcrStrEncRLE` | `runs` (u32 LE, `<= rowCount`), `runs` records of `(cnt u32 LE, len u32 LE, bytes)` |
| 3 | `vcrStrEncDict` | `dictCount` (u32 LE, `1..4096`), `(dictCount + 1)` monotonic u32 LE offsets starting at `0`, concatenated dictionary bytes, `codeWidth` (u8, must equal `bits.Len64(dictCount - 1)`), bit-packed `rowCount` codes (empty when `codeWidth == 0`) |
| 4 | `vcrStrEncRaw` | `(rowCount + 1)` monotonic u32 LE offsets starting at `0`, concatenated string bytes |

### Bounds and limits

| Constant | Value | Source |
| --- | --- | --- |
| `vcrMaxRows` (`MaxMutations`) | `65,536` (`1<<16`) | [`internal/replication/types.go`](../../internal/replication/types.go) |
| `vcrMaxCols` | `1,024` | [`internal/replication/vcr1_columnar_batch_log.go`](../../internal/replication/vcr1_columnar_batch_log.go) |
| `vcrMaxFrameLen` (`MaxCommandBytes`) | `16 MiB` | [`internal/replication/types.go`](../../internal/replication/types.go) |
| `vcrMaxStrLen` (`MaxMutationValueBytes`) | `4 MiB` | [`internal/replication/types.go`](../../internal/replication/types.go) |
| `vcrMaxDictCount` | `4,096` | [`internal/replication/vcr1_columnar_batch_log.go`](../../internal/replication/vcr1_columnar_batch_log.go) |

### Replication mutation-batch envelope

When `CompactBatchEncoder` wraps a `Mutation` batch inside `VCR1`
([`internal/replication/compact_batch_codec.go`](../../internal/replication/compact_batch_codec.go)):

- Eligible only when `len(muts) >= 2`, no mutation carries `Times`, compare
  metadata, or `ReturnDoc`, and every kind is `MutationPut` (`VCROpInsert`),
  `MutationPutAbsent` (`VCROpUpdate`), or `MutationDelete` (`VCROpDelete`).
- Every row's `LSN` slot carries the identical 64-bit tag:
  - Bits `63..56`: `0x56` (`'V'`, `vcrBatchMagicTag`).
  - Bit `48` (`vcrBatchKeyModeBit`): `0` = raw key in col 0, `1` = shared key
    prefix in col 0 and numeric suffix in `PKs` (`padWidth <= 20` in bits
    `7..0`).
  - Bit `40` (`vcrBatchValModeBit`): `0` = raw value in col 1 (`Cols == 2`),
    `1` = flat homogeneous JSON object split into packed static skeleton in
    col 1 (`uint16 segCount`, then `segCount` of `uint16 len` + bytes, total
    `<= 8,192` bytes) and up to `64` typed field columns (`Cols == 2 + fields`).
  - Mask `0x00fe_feff_ffff_ff00` must be `0`.
- On any decode error, `DecodeVCR1ViewInto` sets `dst.Rows = 0` before
  returning `ErrVCR1Corrupt` or `ErrVCR1Limit`.

## `VDS1`: Merkle leaf delta snapshot stream

Implemented in
[`replication/sota_delta_snapshot_stream.go`](../../replication/sota_delta_snapshot_stream.go).

`VDS1` transfers only dirty or deleted leaves between a leader and follower
whose states are summarized by a flat binary Merkle tree (`VDSMerkleTree`) of
deterministic 128-bit `VDSFingerprint` hashes (endian-independent
little-endian `bits.Mul64` dual-lane hash; internal nodes use level-separated
`CombineNodeFingerprint`).

### Frame layout (48-byte header + payload + 4-byte CRC32C)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VDS1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `kind`: `1=VDSFrameReplace`, `2=VDSFrameDelete`, `3=VDSFrameCommit` |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `SnapshotID` |
| 16 | 8 | `u64` | `SeqNo` |
| 24 | 4 | `u32` | `LeafIndex` |
| 28 | 4 | `u32` | `payloadLen` (`<= VDSMaxLeafBytes = 16 MiB`; must be `0` for Delete and Commit) |
| 32 | 16 | `2 * u64` | `Fingerprint` (128-bit leaf hash for Replace; root hash for Commit) |
| 48 | `payloadLen` | `byte[]` | Raw leaf payload (empty for Delete/Commit) |
| `48+payloadLen` | 4 | `u32` | Castagnoli CRC32C over `[0, 48 + payloadLen)` |

### Fail-closed validation

- `DecodeVDSFrame` checks minimum size (`52` bytes, returning `ErrVDSTruncated`),
  magic, version, valid `kind`, zero reserved bytes, `payloadLen <= 16 MiB`,
  empty payload on Delete/Commit, full length via `uint64` arithmetic,
  CRC32C (`ErrVDSCorrupt`), and for `VDSFrameReplace` recomputes
  `ComputeFingerprint(payload) == Fingerprint` (`ErrVDSFingerprintMismatch`).
- `VDSFrameCommit` verifies the follower's reconstructed global Merkle root
  (`ErrVDSRootMismatch`). Sequence/snapshot checks emit `ErrVDSOutOfOrder` and
  `ErrVDSSnapshotMismatch`.

## `VDSQ`: deterministic cross-shard batch envelope

Implemented in
[`replication/deterministic_sequencer.go`](../../replication/deterministic_sequencer.go).

`VDSQ` frames a globally ordered epoch of multi-shard transactions (`DetBatch`)
for deterministic execution without distributed 2PC coordination.

### Header (24 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VDSQ"` |
| 4 | 8 | `u64` | `Epoch` |
| 12 | 4 | `u32` | `txCount` (`<= 1<<16`) |
| 16 | 4 | `u32` | `opCount` (`<= 1<<20`) |
| 20 | 4 | `u32` | Reserved flags (must be `0`) |

### Transaction blocks (interleaved in sequence order)

For each of `txCount` transactions, a 20-byte header is immediately followed by
its `opCount` 24-byte operation records:

| Structure | Offset | Length | Type | Field / constraint |
| --- | ---: | ---: | --- | --- |
| Tx header (20 B) | 0 | 4 | `u32` | `Seq` (strictly ascending across batch) |
| Tx header (20 B) | 4 | 4 | `u32` | `OpCount` (`> 0`; total across all txs must equal header `opCount`) |
| Tx header (20 B) | 8 | 4 | `u32` | `Kind` (`1=DetTxPut`, `2=DetTxConditionalPut`, `3=DetTxTransfer`, `4=DetTxDelete`) |
| Tx header (20 B) | 12 | 8 | `u64` | `ExpectedVal` |
| Op record (24 B) | 0 | 4 | `u32` | `Shard` |
| Op record (24 B) | 4 | 1 | `u8` | `Kind` (`1=DetOpRead`, `2=DetOpWrite`, `3=DetOpAdd`, `4=DetOpSub`, `5=DetOpDelete`) |
| Op record (24 B) | 5 | 3 | `byte[3]` | Padding (must be `0`) |
| Op record (24 B) | 8 | 8 | `u64` | `Key` |
| Op record (24 B) | 16 | 8 | `u64` | `Val` |

Trailing 4-byte LE Castagnoli CRC32C covers `[0, len-4)`.
`DecodeDetBatchInto` fails closed on truncation (`ErrDetTruncated`), trailing
bytes (`ErrDetTrailingBytes`), bad magic (`ErrDetBadMagic`), non-zero flags
(`ErrDetBadFlags`), CRC mismatch (`ErrDetBadCRC`), invalid layout/kind
(`ErrDetBadLayout`), and non-monotonic `Seq` (`ErrDetBadOrder`), resetting `dst`
so partial state is never exposed.

## `VZT1`: zero-transcode shard streaming

Implemented in
[`gateway/sota_zero_transcode_stream.go`](../../gateway/sota_zero_transcode_stream.go)
with consumer integration in
[`gateway/exchange_grouped.go`](../../gateway/exchange_grouped.go) and
[`gateway/sota_distributed_agg.go`](../../gateway/sota_distributed_agg.go).

`VZT1` wraps raw encoded storage chunks (or validated `CWPT` passthrough
frames, or flat partial-aggregate columns) with optional pushdown filters and
two Castagnoli CRC32C checks (header-only for early rejection, full-frame
before trusting payload bytes).

### Header layout (32 bytes)

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VZT1"` (`0x56 0x5A 0x54 0x31`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Header flags (`VZT1Flag*`) |
| 6 | 2 | `uint16` | `colCount` |
| 8 | 4 | `uint32` | `rowCount` |
| 12 | 4 | `uint32` | `keepRows` (`popcount(selMask)` when `VZT1FlagHasSelMask` is set; must equal `rowCount` otherwise) |
| 16 | 4 | `uint32` | `chunkSeq` (strictly `0, 1, 2, ...` inside `VZT1StreamWriter`/`VZT1StreamReader`) |
| 20 | 4 | `uint32` | `metaLen` (pushdown sections + `colCount * 20`-byte descriptors) |
| 24 | 4 | `uint32` | `payloadLen` (concatenated column null masks and payloads) |
| 28 | 4 | `uint32` | `headerCRC`: Castagnoli CRC32C over bytes `[0..27]` |

### Header flags

| Bit | Constant | Value | Meaning |
| --- | --- | --- | --- |
| 0 | `VZT1FlagHasSelMask` | `0x01` | Selection bitmap present in pushdown section |
| 1 | `VZT1FlagHasBloom` | `0x02` | `DBL1` bloom filter sub-section present in pushdown section |
| 2 | `VZT1FlagHasBWV1` | `0x04` | `BWV1` predicate column sub-section present in pushdown section |
| 3 | `VZT1FlagCWPTPayload` | `0x08` | Frame wraps validated `CWPT` passthrough stream bytes |
| 4 | `VZT1FlagFinalChunk` | `0x10` | Terminal chunk of a `VZT1` stream |

Unknown flag bits return `ErrVZT1BadFlags`.

### Pushdown section (inside `metaLen`, ordered by flag bit)

1. **`VZT1FlagHasSelMask`:** `ceil(rowCount / 8)` bytes, LSB-first. Unused
   high bits in the final byte must be `0`, and `popcount(selMask)` must equal
   `keepRows` (else `ErrVZT1BadPushdown`).
2. **`VZT1FlagHasBloom`:** 12-byte header followed by `bloomLen` bytes
   (`bloomLen > 0`):
   - `[0..3]`: ASCII magic `"DBL1"` (`vzt1BloomMagic0..3`). Note: the standalone
     predicate-transfer wire format in
     [`gateway/sota_distributed_predicate_transfer.go`](../../gateway/sota_distributed_predicate_transfer.go)
     uses the 5-byte magic `"DBLM1"`, whereas the embedded `VZT1` sub-header
     writes and validates the 4-byte magic `"DBL1"`.
   - `[4]`: `kHashes` (`uint8`)
   - `[5]`: reserved, must equal `0`
   - `[6..7]`: `blockCount` (`uint16` LE)
   - `[8..11]`: `bloomLen` (`uint32` LE)
3. **`VZT1FlagHasBWV1`:** `bwv1Len` (`uint32` LE, `> 0`) followed by
   `bwv1Len` bytes validated fail-closed via `storeio.OpenBWV1View`.

### Column descriptors (`colCount * 20` bytes inside `metaLen`)

Immediately after the pushdown section, `metaLen` must hold exactly
`colCount * 20` bytes (`ErrVZT1BadDescriptor`):

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 1 | `uint8` | `encoding` (`storeio.RawStreamKind` `0..10` or `VZT1Enc*` `0x80..0x85`) |
| 1 | 1 | `uint8` | `subKind` |
| 2 | 1 | `uint8` | Column flags: `1<<0` = `VZT1ColFlagHasNullMask`, `1<<1` = `VZT1ColFlagEmpty`, `1<<2` = `VZT1ColFlagAllNull` |
| 3 | 1 | `uint8` | Reserved, must equal `0` |
| 4 | 4 | `uint32` | `nullOff` within `payload` (`0` when no null mask) |
| 8 | 4 | `uint32` | `nullLen` (`ceil(rowCount/8)` when `VZT1ColFlagHasNullMask`, else `0`) |
| 12 | 4 | `uint32` | `dataOff` within `payload` (`0` when `dataLen == 0`) |
| 16 | 4 | `uint32` | `dataLen` |

Column encoding tags:
- `0..10` share values with `storeio.RawStreamKind` in
  [`internal/storeio/passthrough.go`](../../internal/storeio/passthrough.go):
  `0` None, `1` FOR, `2` Delta, `3` DeltaPack, `4` Dictionary, `5` Structural,
  `6` PrefixInt, `7` RankAffine, `8` Alphabet, `9` CrossDelta, `10` CrossFD.
- `0x80` `VZT1EncRawI64`, `0x81` `VZT1EncRawF64`, `0x82` `VZT1EncRawU32`,
  `0x83` `VZT1EncRawBool`, `0x84` `VZT1EncRawBytes`, `0x85` `VZT1EncCWPTFrame`.

### Payload, trailer, and bounds

- Null masks and column payloads appear consecutively in descriptor order with
  zero gap bytes; total consumed payload must equal `payloadLen`.
- When `VZT1ColFlagAllNull` or `VZT1ColFlagEmpty` is set, `dataLen` must be
  `0` and `dataOff` must be `0`.
- Trailer (4 bytes): `frameCRC` (`uint32` LE), Castagnoli CRC32C over
  `[0 .. 32 + metaLen + payloadLen)`.
- Default maximum frame size (`vzt1DefaultMaxFrame`): `64 MiB`. Callers may
  tighten `MaxRows`, `MaxCols`, `MaxMetaBytes`, `MaxPayloadBytes`, and
  `MaxFrameBytes` via `VZT1Limits` (`ErrVZT1LimitExceeded`).
- On any decode error, `DecodeVZT1ViewInto` resets the target `VZT1FrameView`.
- `VZT1StreamReader.Next` enforces `dst.ChunkSeq == nextSeq`
  (`ErrVZT1BadSequence`) and stops after `VZT1FlagFinalChunk`.

## `XCB2`: columnar exchange block framing

Implemented in
[`internal/exchange/block_csb2.go`](../../internal/exchange/block_csb2.go) and
dispatched from [`internal/exchange/block.go`](../../internal/exchange/block.go).
`XCB2` wraps a [`colwire` `CSB2` multi-column stream frame](../../internal/colwire/stream_frame_v2.go)
with typed null/boolean side bitmaps, optional LZ4 block compression, and
Castagnoli CRC32C integrity checks.

As a little-endian `uint32`, `"XCB2"` is `0x32424358` (~843 MiB), which is
above `MaxBatchBytes` (`4 MiB`), so `ReadBlock` distinguishes `XCB2` from
`colwire` v1 blocks unambiguously by checking the first 4 bytes.

### Exchange limits

From [`internal/exchange/mailbox.go`](../../internal/exchange/mailbox.go) and
[`internal/exchange/block.go`](../../internal/exchange/block.go):

| Constant | Value |
| --- | --- |
| `MaxProducers` | `1,024` |
| `MaxQueuedBatches` | `4,096` |
| `MaxProducerBatches` | `64` |
| `MaxBatchRows` | `65,536` (`64 << 10`) |
| `MaxBatchBytes` | `4 MiB` |
| `MaxMailboxRows` | `16,777,216` (`16 << 20`) |
| `MaxMailboxBytes` | `1 GiB` |
| `MaxBlockColumns` | `65,536` (`1 << 16`) |
| `MaxBlockCells` | `1,048,576` (`1 << 20`) |
| `maxDecodedBlock` | `16 MiB` (`4 * MaxBatchBytes`) |
| `xcb2MinRows` | `2` (1-row blocks use `colwire` v1) |
| `xcb2LZ4MinBytes` | `256` (LZ4 applied only if `compLen + 4 < rawLen - rawLen/8`) |

### Header layout (`8 + colCount + 4` bytes)

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"XCB2"` (`0x58 0x43 0x42 0x32`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Flags: `0x01` = `xcb2FlagLZ4`; all other bits must equal `0` |
| 6 | 2 | `uint16` | `colCount` (must be nonzero and match expected column count) |
| 8 | `colCount` | `uint8[]` | Per-column kind byte |
| `8+colCount` | 4 | `uint32` | `headerCRC`: Castagnoli CRC32C over bytes `[0 .. 8+colCount)` |

### Column kind bytes

Bit 7 (`xcbColHasNullBit = 0x80`) indicates an LSB-first `ceil(rows/8)`-byte
null bitmap in the side section. Bits `6..0` (`xcbColKindMask = 0x7f`) encode
the column class:

| Value | Constant | Embedded in `CSB2`? | Side bitmaps |
| ---: | --- | --- | --- |
| 0 | `xcbColInt64` | Yes (`StreamColInt64`) | Null bitmap if `0x80` set |
| 1 | `xcbColDecimal` | Yes (`StreamColDecimal`) | Null bitmap if `0x80` set |
| 2 | `xcbColDict` | Yes (`StreamColDict`, `DefaultStreamDictMaxEntries` = `65,536`) | Null bitmap if `0x80` set |
| 3 | `xcbColStructural` | Yes (`StreamColStructural`: UUID, UTC timestamp, IPv4, or text fallback) | Null bitmap if `0x80` set |
| 4 | `xcbColBool` | No (side-only) | Null bitmap if `0x80` set, plus LSB-first bool bitmap |
| 5 | `xcbColNull` | No (side-only, all NULL) | None (`0x80` forbidden; returns `ErrBlockData`) |

### Body layout and conditional trailer CRC32C

Let `csbCols` be the count of columns that are neither `xcbColBool` nor
`xcbColNull`, and `sideLen` be the total byte length of all null and bool
bitmaps in column order (`ceil(rows/8)` per bitmap).

The logical uncompressed payload `rawPayload` is:
- If `csbCols == 0`: `rowCount` (`uint32` LE, must equal `batch.Rows`),
  followed by `sideLen` bitmap bytes, with no `CSB2` frame.
- If `csbCols > 0`: `sideLen` bitmap bytes (may be empty), followed by one
  `CSB2` multi-column stream frame (`"CSB2"`, version `1`, 16-byte header,
  `5 * csbCols`-byte directory, encoded streams, and internal `CSB2` CRC32C;
  see [`internal/colwire/stream_frame_v2.go`](../../internal/colwire/stream_frame_v2.go)).

Wire encoding after `headerCRC` depends on `xcb2FlagLZ4`, `sideLen`, and
`csbCols`:

| Condition | Body bytes | Trailing `XCB2` body CRC32C |
| --- | --- | --- |
| `xcb2FlagLZ4` set | `rawLen` (u32 LE, `sideLen <= rawLen <= 16 MiB`) + LZ4 block | Yes (4 B LE over `[rawLen \|\| compressed]`) |
| `xcb2FlagLZ4` clear, `sideLen > 0 \|\| csbCols == 0` | `rawPayload` | Yes (4 B LE over `rawPayload`) |
| `xcb2FlagLZ4` clear, `sideLen == 0 && csbCols > 0` | `rawPayload` (pure `CSB2` frame) | None (`CSB2` carries its own CRC32C) |

### Validation and fallback rules

- Any invalid magic, version, unknown flag bit, column count mismatch,
  `xcbColNull | 0x80`, bad `headerCRC`, bad body CRC32C, LZ4 length mismatch,
  decoded size `> maxDecodedBlock` (`16 MiB`), `rowCount` mismatch, or invalid
  embedded decimal/clean-string byte returns `ErrBlockData`.
- Clean strings (`xcbColDict`, `xcbColStructural`) store unquoted content and
  reject embedded `"` or `\` on decode (`isValidCleanStringContent`).
- Blocks with fewer than `2` rows or any cell incompatible with the homogeneous
  column classes (`isCSB2Int` rejects `-0`; `isCSB2Decimal` rejects NaN/Inf;
  strings containing escapes or quotes) fall back cleanly to `colwire` v1 in
  `AppendBlock` / `block.finish`.

## Source map

| Topic | Source |
| --- | --- |
| `VCR1` columnar codec | [`internal/replication/vcr1_columnar_batch_log.go`](../../internal/replication/vcr1_columnar_batch_log.go) |
| `VCR1` mutation-batch envelope and `CompactBatchCursor` | [`internal/replication/compact_batch_codec.go`](../../internal/replication/compact_batch_codec.go) |
| `VDS1` Merkle delta snapshot stream | [`replication/sota_delta_snapshot_stream.go`](../../replication/sota_delta_snapshot_stream.go) |
| `VDSQ` deterministic cross-shard batch envelope | [`replication/deterministic_sequencer.go`](../../replication/deterministic_sequencer.go) |
| Replication limits | [`internal/replication/types.go`](../../internal/replication/types.go) |
| `VZT1` stream framing | [`gateway/sota_zero_transcode_stream.go`](../../gateway/sota_zero_transcode_stream.go) |
| `VZT1` grouped and aggregate consumers | [`gateway/exchange_grouped.go`](../../gateway/exchange_grouped.go), [`gateway/sota_distributed_agg.go`](../../gateway/sota_distributed_agg.go) |
| `RawStreamKind` tags | [`internal/storeio/passthrough.go`](../../internal/storeio/passthrough.go) |
| `DBLM1` standalone predicate transfer | [`gateway/sota_distributed_predicate_transfer.go`](../../gateway/sota_distributed_predicate_transfer.go) |
| `XCB2` exchange envelope | [`internal/exchange/block_csb2.go`](../../internal/exchange/block_csb2.go), [`internal/exchange/block.go`](../../internal/exchange/block.go) |
| Exchange bounds | [`internal/exchange/mailbox.go`](../../internal/exchange/mailbox.go) |
| Embedded `CSB2` stream framing | [`internal/colwire/stream_frame_v2.go`](../../internal/colwire/stream_frame_v2.go) |
