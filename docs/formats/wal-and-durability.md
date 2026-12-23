# WAL and durability formats

[Documentation](../README.md) / [Formats](README.md) / WAL and durability

How does the canonical `VJW` codec family encode both compressed recovery
journal batches and standalone binary WAL frames, and how does recovery
distinguish a torn trailing append from corruption? This page specifies the
wire bytes verified at revision `e0e0c5707`.

For the Format 0 recovery journal header (`VJOURNAL`), `VRED` envelope,
flag-8 publisher proof chaining, and `VTXNMRK\x00` cross-table decision log,
see [Recovery journal](../format.md#recovery-journal).

## Contents

- [`VJW` codec family overview](#vjw-codec-family-overview)
- [`VJW1` compressed batch body (inside `VRED` kinds 7 and 8)](#vjw1-compressed-batch-body-inside-vred-kinds-7-and-8)
- [`VJW2` standalone binary WAL frame](#vjw2-standalone-binary-wal-frame)
- [Torn-tail vs corruption recovery rules](#torn-tail-vs-corruption-recovery-rules)
- [Dual-buffer ring state encoding](#dual-buffer-ring-state-encoding)
- [`VGCB` group-commit batch envelope](#vgcb-group-commit-batch-envelope)
- [`SMF1` checkpoint manifest (`MANIFEST.sota`)](#smf1-checkpoint-manifest-manifestsota)

---

## `VJW` codec family overview

Authoritative shared primitives: [`internal/storeio/vjw_common.go`](../../internal/storeio/vjw_common.go).

The `VJW` family shares one Castagnoli CRC32C helper (`vjwChecksum`, delegating
to `PageChecksum`), varint encoders (`appendVJWVarint`, `readVJWVarint`,
`appendVJWTaggedVarint`), 8-byte-strided `vjwCommonPrefix`, and `vjwAllZeroBytes`.
Two distinct 32-bit little-endian magic constants separate the two framing
layers so neither decoder can ever accept the other's bytes:

| Layer | Constant | ASCII | Hex (LE `u32`) | Source |
| --- | --- | --- | --- | --- |
| Recovery journal batch body | `vjwBatchMagic` | `"VJW1"` | `0x31574a56` | [`internal/storeio/vjw1_journal_codec.go`](../../internal/storeio/vjw1_journal_codec.go) |
| Standalone binary WAL frame | `vjwWALMagic` | `"VJW2"` | `0x32574a56` | [`internal/storeio/vjw2_binary_wal.go`](../../internal/storeio/vjw2_binary_wal.go) |

---

## `VJW1` compressed batch body (inside `VRED` kinds 7 and 8)

Authoritative sources: [`internal/storeio/vjw1_journal_codec.go`](../../internal/storeio/vjw1_journal_codec.go),
[`internal/storeio/recovery_journal.go`](../../internal/storeio/recovery_journal.go).

### Envelope mapping

| `VRED` wire kind | Constant | Logical replay kind |
| ---: | --- | --- |
| 7 | `RecoveryRecordKindCompressedBatch` | `RecoveryRecordKindBatch` (kind 3) |
| 8 | `RecoveryRecordKindCompressedDeltaBatch` | `RecoveryRecordKindDeltaBatch` (kind 5) |

The enclosing 32-byte `VRED` prefix (`magic="VRED"`, `kind`, `0`, `sequence`,
`generation`, `entryCount`, `len(vjwBody)`), trailing checksum pair (CRC32C and
its bitwise complement), and sector padding are unchanged from
[Replay a record](../format.md#replay-a-record).

### `VJW1` body header (16 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | `u32` | Magic `0x31574a56` (`"VJW1"`) |
| 4 | 4 | `u32` | `rawLen` (uncompressed front-coded entry stream length; `0 < rawLen <= RecoveryJournalMaxCapacityBytes`) |
| 8 | 4 | `u32` | `arenaLen` (key reconstruction arena bound; `<= RecoveryJournalMaxCapacityBytes`) |
| 12 | 4 | `u32` | Reserved flags (must be `0`) |
| 16 | `len(body)-16` | `byte[]` | Raw LZ4 block (`len(compData) < rawLen` strictly enforced) |

### Uncompressed front-coded entry stream

Each of `entryCount` entries encodes:

1. `entryKind`: `u8` (allowed subset for the logical batch kind; stamped put
   kind `6` carries the 12-byte row stamp prefix inside its value).
2. `shared`: unsigned LEB128 varint (prefix length shared with previous entry's key; `0` for entry 0).
3. `suffixLen`: unsigned LEB128 varint.
4. `valueLen`: unsigned LEB128 varint.
5. `suffix`: `suffixLen` bytes.
6. `value`: `valueLen` bytes.

The encoder emits a `VJW1` compressed record **only** when:
- the uncompressed padded record exceeds one sector (`uncompressedPadded > sectorSize`),
- LZ4 strictly shrinks the raw stream (`n < rawLen`), and
- the sector-padded compressed record is strictly smaller than the uncompressed
  padded record (`padded < uncompressedPadded`).

### Fail-closed validation

- `sequence == 0`, `generation == 0`, `entryCount == 0`, or non-zero `src[6:8]`
  on a checksum-valid record is a hard semantic error.
- `entryCount > rawLen / 5` is rejected before decompression (minimum encoded
  entry is 1 B kind + 3 varint bytes + 1 B key).
- For kind 8 (delta batch), `generation < entryCount` is a hard semantic error.
- On a checksum mismatch, if `recoveryStandaloneLayoutAuthenticated(src)` holds,
  recovery fails closed as semantic corruption rather than treating the sector
  as a truncatable tail.
- `lz4.UncompressBlock` must return exactly `rawLen` bytes.

---

## `VJW2` standalone binary WAL frame

Authoritative source: [`internal/storeio/vjw2_binary_wal.go`](../../internal/storeio/vjw2_binary_wal.go).

Every `VJW2` frame is self-delimiting and carries **two** Castagnoli CRC32C
checksums: a header CRC32C that rejects bit-flips in `keyLen`/`valLen` before
reading payload bytes, and a full-frame trailer CRC32C.

### Frame layout (little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | `u32` | Magic `0x32574a56` (`"VJW2"`) |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | `op`: `1=VJWOpPut`, `2=VJWOpDelete`, `3=VJWOpBatch` |
| 6 | 2 | `u16` | `flags` (must be `0`) |
| 8 | 8 | `u64` | `lsn` |
| 16 | 4 | `u32` | `keyLen` |
| 20 | 4 | `u32` | `valLen` |
| 24 | 4 | `u32` | `headerCRC`: Castagnoli CRC32C over `[0, 24)` |
| 28 | `keyLen` | `byte[]` | Raw key bytes |
| `28+keyLen` | `valLen` | `byte[]` | Raw value bytes |
| `28+keyLen+valLen` | 4 | `u32` | `frameCRC`: Castagnoli CRC32C over `[0, 28 + keyLen + valLen)` |

Total framing overhead: `vjwWALOverhead = 32` bytes (`28` header + `4` trailer).
Maximum frame size: `vjwMaxRecordBytes = (1<<24) - 1` (`16 MiB - 1`), ensuring
safe 32-bit offset arithmetic and exact fit in the 24-bit ring offset field.

### Typed binary payload tags

For structured non-JSON tuple payloads inside `Val`, `vjw2_binary_wal.go`
provides zero-allocation field appenders:

| Tag | Constant | Encoding |
| ---: | --- | --- |
| 0 | `VJWFieldNull` | Tag byte only |
| 1 | `VJWFieldBool` | Tag byte + `0x00` or `0x01` |
| 2 | `VJWFieldInt64` | Tag byte + 8 B LE `int64` |
| 3 | `VJWFieldFloat64` | Tag byte + 8 B LE IEEE-754 `float64` |
| 4 | `VJWFieldBytes` | Tag byte + unsigned LEB128 length + raw bytes |

---

## Torn-tail vs corruption recovery rules

`ScanVJWStream(raw, fn)` walks sequentially from byte `0` and returns
`(validEnd, count, err)`:

| Condition at `raw[pos:]` | Result | Meaning |
| --- | --- | --- |
| `rem[0] == 0` and every remaining byte is `0` | `(pos, count, nil)` | Clean zero-filled preallocated tail |
| `rem[0] == 0` and any later byte is non-zero | `(pos, count, ErrVJWCorrupt)` | Non-zero data after zero hole (fail closed) |
| `len(rem) < 28` and bytes match a valid prefix of `"VJW2" + ver(1) + validOp + flags(0)` | `(pos, count, nil)` | Torn trailing frame header; caller truncates to `pos` |
| `len(rem) < 28` and any byte violates that header prefix | `(pos, count, ErrVJWCorrupt)` | Corrupt trailing/mid-stream bytes (fail closed) |
| Header CRC32C valid, `total > vjwMaxRecordBytes` | `(pos, count, ErrVJWCorrupt)` | Oversized/forged length (fail closed) |
| Header CRC32C valid, `len(rem) < total` | `(pos, count, nil)` | Torn trailing frame body; caller truncates to `pos` |
| Bad magic, version, op, flags, header CRC, or frame CRC | `(pos, count, ErrVJWCorrupt)` | Corruption (fail closed; never skip ahead) |

Notice how `DecodeVJWInto` checks the header CRC **before** checking `len(raw) < need`,
so a corrupted `keyLen`/`valLen` in a complete record returns `ErrVJWCorrupt`
rather than being mistaken for `ErrVJWTruncated`.

---

## Dual-buffer ring state encoding

`VJWGroupWAL` ([`internal/storeio/vjw2_binary_wal.go`](../../internal/storeio/vjw2_binary_wal.go))
uses two cache-line-padded (`128 B`) ring halves (`DefaultVJWRingBytes = 4 MiB`,
`DefaultVJWMaxSlots = 512`, hard cap `vjwMaxSlotsCap = 1023`). Each ring's
atomic `uint64` state packs:

| Bits | Width | Field |
| --- | ---: | --- |
| `0..23` | 24 | Reserved byte offset in `ring.buf` (`<= 16 MiB - 1`) |
| `24..33` | 10 | Reserved slot count in this epoch (`<= 1023`) |
| `34` | 1 | `vjwSealedBit` (rejects new reservations while flushing) |
| `35..63` | 29 | Epoch tag (prevents ABA on ring reuse) |

Writers reserve space via CAS and encode `VJW2` frames + both CRC32Cs outside
any mutex. The single flusher seals the active ring, flips to the peer ring,
writes the sealed ring sequentially, calls `fsync` (`SOTASyncStrict`) or
`F_FULLFSYNC` (`SOTASyncPowerSafe`), and wakes epoch waiters.

---

## `VGCB` group-commit batch envelope

Authoritative source: [`store/durable/sota_group_commit_batcher.go`](../../store/durable/sota_group_commit_batcher.go).

`GroupCommitBatcher` packs concurrent writer `CommitTicket` submissions into a
single contiguous `VGCB` envelope written and synced once per wave
(`gcbMaxBatchBytes = 16 MiB`, `gcbDefaultMaxBatch = 512`).

### Envelope header (28 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VGCB"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Reserved (must be `0`) |
| 6 | 2 | `u16` | `flags` (must be `0`) |
| 8 | 8 | `u64` | `batchGen` (strictly increasing from `1`) |
| 16 | 4 | `u32` | `recordCount` (`> 0`) |
| 20 | 4 | `u32` | `payloadBytes` |
| 24 | 4 | `u32` | `headerCRC32C`: Castagnoli CRC32C over `[0, 24)` |

### Packed records (17-byte header each, little-endian)

Each of `recordCount` records inside `[28, 28 + payloadBytes)` contains:

| Record offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 1 | `u8` | `op`: `1=CommitOpPut`, `2=CommitOpDelete`, `3=CommitOpLeaf` |
| 1 | 8 | `u64` | `lsn` |
| 9 | 4 | `u32` | `keyLen` |
| 13 | 4 | `u32` | `valLen` |
| 17 | `keyLen` | `byte[]` | Raw key bytes |
| `17+keyLen` | `valLen` | `byte[]` | Raw value bytes |

Trailing 4-byte LE `batchCRC32C` covers `[0, 28 + payloadBytes)`.

### Recovery rules (`ScanGroupCommitBytes`)

- All-zero tail (`rem[0] == 0` and all remaining bytes `0`) returns clean EOF at `pos`;
  non-zero bytes after a zero byte fail closed with `ErrGroupCommitCorrupt`.
- Short trailing header matching a valid `"VGCB" + ver(1) + rsv(0) + flags(0)` prefix
  returns clean truncation at `pos`.
- Valid `headerCRC32C` with `total <= 16 MiB` and `len(rem) < total` returns clean
  truncation at `pos`.
- Bad magic/version/flags, `headerCRC32C` failure, non-monotonic `batchGen`,
  `total > 16 MiB`, bad `batchCRC32C`, invalid `op`, or record boundary mismatch
  (sum of records `!= payloadBytes`) fails closed with `ErrGroupCommitCorrupt`
  before any record in that batch is emitted.

---

## `SMF1` checkpoint manifest (`MANIFEST.sota`)

Authoritative source: [`store/durable/sota_vjw2_durable_wal.go`](../../store/durable/sota_vjw2_durable_wal.go).

`SOTAEngine` stores its WAL at `wal.vjw2`, immutable columnar leaves at
`leaf-*.vpk1`, and the atomic checkpoint manifest at `MANIFEST.sota`.

### Header (40 bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"SMF1"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 3 | `byte[3]` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `schemaHash` |
| 16 | 8 | `u64` | `checkpointLSN` |
| 24 | 8 | `u64` | `nextLeafSeq` |
| 32 | 4 | `u32` | `leafCount` |
| 36 | 4 | `u32` | Reserved (must be `0`) |

### Leaf entries (40 bytes each, little-endian)

| Entry offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 8 | `u64` | `seq` |
| 8 | 8 | `i64` | `minPK` (`<= maxPK`; `> prev.maxPK` for `i > 0`) |
| 16 | 8 | `i64` | `maxPK` |
| 24 | 4 | `u32` | `rows` (`> 0`) |
| 28 | 4 | `u32` | `fileSize` |
| 32 | 4 | `u32` | `fileCRC` |
| 36 | 4 | `u32` | Reserved padding |

Trailer: 4-byte LE Castagnoli CRC32C over `[0, 40 + leafCount*40)`.
`decodeSOTAManifest` rejects any length mismatch via `uint64` arithmetic,
bad CRC32C, schema hash mismatch (`ErrSOTASchemaMismatch`), empty leaf (`rows == 0`),
or overlapping/unsorted `[minPK, maxPK]` leaf ranges.
