# Chapter 5: Distributed Exchange, Replicated State, and Raft Transport

[Internals Manual](README.md) · [Architecture](ARCHITECTURE.md) · [Chapter 4: Wire Protocols](wire-protocols.md) · [Format 0](../format.md)

This chapter specifies the live binary encodings that carry columnar batches,
replicated state-machine commands, distributed transaction control records,
row-lock RPCs, Raft consensus messages, and snapshot/split artifact streams
between VibeDB nodes at revision `fbc9715d1`.

**All formats are unstable development formats.** Decoders fail closed on wrong
magic bytes, unsupported version bytes, nonzero reserved fields, truncated
inputs, trailing bytes, integer overflows, and failing checksums.

- [5.1 Columnar Exchange and Zero-Transcode Streaming](#51-columnar-exchange-and-zero-transcode-streaming)
- [5.2 Replicated Mutation Codecs and State-Machine Envelopes](#52-replicated-mutation-codecs-and-state-machine-envelopes)
- [5.3 Distributed Transactions and Row-Lock Wire](#53-distributed-transactions-and-row-lock-wire)
- [5.4 Raft Transport, Peer TLS, Multi-Raft, and Artifact Transfer](#54-raft-transport-peer-tls-multi-raft-and-artifact-transfer)
- [5.5 Shared Shard RPC Framing and Lane Codecs](#55-shared-shard-rpc-framing-and-lane-codecs)
- [5.6 Failure Modes, Fencing, and Validation Matrix](#56-failure-modes-fencing-and-validation-matrix)
- [5.7 Source Map](#57-source-map)

## 5.1 Columnar Exchange and Zero-Transcode Streaming

How do shards, coordinators, and exchange workers move typed columnar batches
without transcoding through JSON or row-oriented cells? VibeDB layers
specialized framing codecs over validated storage streams:

```text
Storage leaf (VCS1 or VCLF containing VCSD)
   |
   +--> CWPT (passthrough raw streams) -------+--> shardservice ResponseRows
   |       \                                  |
   |        +-- selective row mask --> CSBA --+--> pgwire direct emitters
   |                                  (wraps CSB2 + CSD1 / CSW1)
   |
   +--> XCB2 (shuffle mailbox block) ---------> exchange.Mailbox --> reducer
   |        (wraps CSB2 + side bitmaps + optional LZ4)
   |
   +--> VZT1 (pushdown tunnel: SelMask/DBLM1/BWV1) --> gateway agg / exchange
   |
   +--> UCT1 (MDL-racing CTR1 / XCR1 / Raw) --> colwire adapter / snapshot chunk
   |
   +--> EJI1 (verified exprjit IR) --> shard --> PJA1 (partial aggregate reply)
```

All integers in `CSB2`, `CSD1`, `CSW1`, `CWPT`, `CSBA`, `XCB2`, `VZT1`,
`DBLM1`, `UCT1`, `EJI1`, and `PJA1` are **little-endian**. Every CRC32C uses
the Castagnoli polynomial (`internal/crc32c.Table` / `storeio.PageChecksum`).

### `CSB2`: multi-column streaming wire frame

Implemented in
[`internal/colwire/stream_frame_v2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/stream_frame_v2.go).
`StreamBatchEncoder` emits strictly ordered frames (`frameSeq = 0, 1, 2, ...`)
carrying FOR-delta integers, `ALP1` floats/decimals, cross-frame `CSD1`
dictionaries, and `CSW1` structural/LZ4 text columns. On decode failure,
`StreamBatchDecoder.DecodeBatchInto` rolls back every `CSD1` dictionary
snapshot taken during the frame.

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CSB2"` (`0x43 0x53 0x42 0x32`, LE u32 `0x32425343`) |
| 4 | 2 | `u16` | Version, must equal `1` |
| 6 | 2 | `u16` | `colCount` (`<= 4,096`) |
| 8 | 4 | `u32` | `rowCount` (`<= 1<<24`) |
| 12 | 4 | `u32` | `frameSeq` (strictly `0, 1, 2, ...`) |
| 16 | `5 * colCount` | entries | Directory: `encoding(u8) \| byteLen(u32)` per column |
| `16 + 5*colCount` | sum of `byteLen` | bytes | Concatenated column payloads |
| `len - 4` | 4 | `u32` | Castagnoli CRC32C over `[0, len - 4)` |

| `StreamColType` | `StreamColEnc` | Payload encoding |
| --- | --- | --- |
| `StreamColInt64` (`0`) | `StreamEncFORDelta` (`0`) | Zigzag FOR-delta bitpacked `int64` |
| `StreamColFloat64` (`1`) | `StreamEncALPFloat64` (`1`) | `CSW1` (`CSWKindALPFloat64 = 16`) wrapping `ALP1` |
| `StreamColDecimal` (`2`) | `StreamEncALPDecimal` (`2`) | `CSW1` (`CSWKindALPDecimal = 17`) wrapping `ALP1` or decimal FOR fast path |
| `StreamColDict` (`3`) | `StreamEncDict` (`3`) | Cross-frame delta `CSD1` dictionary frame |
| `StreamColStructural` (`4`) | `StreamEncStructural` (`4`) or `StreamEncTextLZ4` (`5`) | `CSW1` structural/FSST codec or LZ4-compressed text block |

`OpenCSB2FrameView` validates the CRC32C, header, and directory once and
exposes borrowed per-column slices via `CSB2FrameView.Column` without
allocating warm. `OpenBatchColumn` validates and slices one column directly
for compressed-domain pushdown.

### `CSD1` and `CSW1`: streaming delta dictionary and structural column

Implemented in
[`internal/colwire/stream_dict.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/stream_dict.go)
(with direct `pgwire` consumer helpers in
[`pgwire/csb2_direct.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pgwirecluster/csb2_direct.go)).

**`CSD1` (cross-frame delta dictionary, 24-byte header + deltas + bitpacked IDs + 4-byte CRC32C):**

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CSD1"` (`0x43 0x53 0x44 0x31`, LE u32 `0x31445343`) |
| 4 | 2 | `u16` | Version, must equal `1` |
| 6 | 1 | `u8` | `bitWidth` (`0..32`) |
| 7 | 1 | `u8` | Flags, must equal `0` |
| 8 | 8 | `u64` | `prevGen` (must equal decoder's current `generation`) |
| 16 | 4 | `u32` | `deltaCount` (new entries appended in this frame) |
| 20 | 4 | `u32` | `rowCount` (`<= 1<<24`) |
| 24 | variable | bytes | `deltaCount` entries of `(uvarint len, raw bytes)` (`len <= 1 MiB`) |
| ... | `ceil(rowCount * bitWidth / 8)` | bytes | LSB-first bitpacked `uint32` IDs (unused tail bits must be `0`) |
| `len - 4` | 4 | `u32` | Castagnoli CRC32C over `[0, len - 4)` |

Limits: `DefaultStreamDictMaxEntries = 65,536`, `MaxStreamDictEntries = 1<<20`,
`maxStreamDictEntryBytes = 1 MiB`. Any bad ID, length overflow, nonzero tail
bit, or generation mismatch rolls back appended dictionary entries and returns
`ErrStreamDictCorrupt`, `ErrStreamDictGeneration`, `ErrStreamDictFull`, or
`ErrStreamDictID`.

**`CSW1` (structural / `ALP1` wire column, 12-byte header + payload + 4-byte CRC32C):**

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CSW1"` (`0x43 0x53 0x57 0x31`, LE u32 `0x31575343`) |
| 4 | 2 | `u16` | Version, must equal `1` |
| 6 | 1 | `u8` | `kind`: `storeio.StructuralKind` (`0..4`), `CSWKindALPFloat64` (`16`), or `CSWKindALPDecimal` (`17`) |
| 7 | 1 | `u8` | Flags, must equal `0` |
| 8 | 4 | `u32` | `rows` (must match inner `StructuralColumn.Len()` or `ALPView.Rows()`) |
| 12 | variable | bytes | `storeio` structural column bytes or `ALP1` block |
| `len - 4` | 4 | `u32` | Castagnoli CRC32C over `[0, len - 4)` |

### `CWPT`: zero-transcode storage passthrough frame

Implemented in
[`internal/colwire/passthrough.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/passthrough.go) and
[`internal/colwire/passthrough_pushdown.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/passthrough_pushdown.go).
`CWPT` carries raw `storeio.RawColumnStream` payloads straight from a shard's
compact storage leaf to the receiver.

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CWPT"` (`0x43 0x57 0x50 0x54`, LE u32 `0x54505743`) |
| 4 | 1 | `u8` | Version, must equal `1` |
| 5 | 1 | `u8` | Flags (see below) |
| 6 | 2 | `u16` | `cols` |
| 8 | 4 | `u32` | `rows` |
| 12 | 4 | `u32` | `bodyLen` |
| 16 | 4 | `u32` | `crc32c`: Castagnoli CRC32C over `body` (`[20, 20 + bodyLen)`) |

Notice the CRC32C coverage difference: `CWPT` checksums only `body`, not the
20-byte header.

Flags in byte `5` combine at most one layout mode with at most one row-subset
modifier (`passthroughFlagLimit` and `passthroughFlagSlice` are mutually
exclusive; `passthroughFlagRowMask` is exclusive with both):

- **Layout modes (mutually exclusive):**
  - `0x00`: unmasked single-shape; each column entry is
    `kind(u8) | subkind(u8) | rawLen(u32) | raw(rawLen)`.
  - `passthroughFlagMasked` (`0x01`): union-shape; each column entry is
    `kind(u8) | subkind(u8) | maskMode(u8) | reserved(u8=0) | rawLen(u32) | [presentMask] | raw(rawLen)`.
  - `passthroughFlagMultiShape` (`0x02`): multi-shape leaf; starts with
    `shapeCount(u16) | shapeWidth(u8) | reserved(u8=0) | shapeCodesLen(u32) | shapeCodes | shapeRows[shapeCount](u32)`
    followed by `shapeCount * cols` masked column entries.
- **Row-subset modifiers (at most one):**
  - `passthroughFlagRowMask` (`0x20`): prefixes body with `keepRows(u32) | keepMask(ceil(rows/8))`.
  - `passthroughFlagSlice` (`0x40`): prefixes body with `skipRows(u32) | takeRows(u32)`.
  - `passthroughFlagLimit` (`0x80`): prefixes body with `takeRows(u32)`.

`PassthroughDecoder.Decode` validates every column via
`storeio.OpenRawColumnStreamInto` and verifies cross-column stream DAGs via
`storeio.ValidateRawCrossStreamsDAG`.

### `CSBA`: adaptive sparse-filter envelope

Produced by `sqlReadSink.tryAppendCSBA` in
[`shardservice/replicated_query_encode.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_query_encode.go)
and validated by `parseCSBAFrame` in
[`shardservice/result_rows.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/result_rows.go) and
[`pgwire/csba.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pgwirecluster/csba.go).

When a filtered `CWPT` leaf selects strictly fewer than half its rows
(`keepRows * 2 < frame.Rows`), the shard attempts to repack only the surviving
rows into `CSBA` wrapping a `CSB2` frame and emits `CSBA` only when
`20 + bodyLen < rawCWPTLeafSize`.

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CSBA"` (`0x43 0x53 0x42 0x41`, LE u32 `0x41425343`) |
| 4 | 1 | `u8` | Version, must equal `1` |
| 5 | 1 | `u8` | Flags: `csbaFlagNulls` (`0x01`); other bits must be `0` |
| 6 | 2 | `u16` | `ncols` (must match `limits.Columns`, `> 0`) |
| 8 | 4 | `u32` | `keepRows` |
| 12 | 4 | `u32` | `bodyLen` |
| 16 | 4 | `u32` | Castagnoli CRC32C over `body` (`[20, 20 + bodyLen)`) |

Body layout inside `bodyLen`:
1. `colTypes[ncols]` (`uint8`, each `<= colwire.StreamColStructural`).
2. When `csbaFlagNulls` is set: `nullColMask[ceil(ncols/8)]` (unused high bits
   must be `0`), followed by `popcount(nullColMask) * ceil(keepRows/8)` row
   null bitmap bytes in column order.
3. One complete, independently CRC32C-checked `CSB2` frame covering the
   `keepRows` surviving rows.

### `XCB2`: columnar exchange block framing

Implemented in
[`internal/exchange/block_csb2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block_csb2.go) and
dispatched by `ReadBlock` / `BlockDecoder.Read` in
[`internal/exchange/block.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block.go).

As a little-endian `uint32`, `"XCB2"` is `0x32424358` (~843 MiB), far above
`MaxBatchBytes` (`4 MiB`), so `isXCB2` separates `XCB2` from `colwire` v1
blocks without ambiguity.

| Constant | Value | Source |
| --- | --- | --- |
| `MaxProducers` | `1,024` | [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `MaxQueuedBatches` | `4,096` | [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `MaxProducerBatches` | `64` | [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `MaxBatchRows` | `65,536` (`64 << 10`) | [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `MaxBatchBytes` | `4 MiB` | [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `MaxMailboxRows` | `16,777,216` (`16 << 20`) | [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `MaxMailboxBytes` | `1 GiB` | [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `MaxBlockColumns` | `65,536` (`1 << 16`) | [`internal/exchange/block.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block.go) |
| `MaxBlockCells` | `1,048,576` (`1 << 20`) | [`internal/exchange/block.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block.go) |
| `maxDecodedBlock` | `16 MiB` (`4 * MaxBatchBytes`) | [`internal/exchange/block.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block.go) |
| `xcb2MinRows` | `2` | [`internal/exchange/block_csb2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block_csb2.go) |
| `xcb2LZ4MinBytes` | `256` (applied only when `nComp + 4 < rawLen - rawLen/8`) | [`internal/exchange/block_csb2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block_csb2.go) |

**Header layout (`8 + colCount + 4` bytes):**

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"XCB2"` (`0x58 0x43 0x42 0x32`, LE u32 `0x32424358`) |
| 4 | 1 | `u8` | Version, must equal `1` |
| 5 | 1 | `u8` | Flags: `xcb2FlagLZ4` (`0x01`); other bits must be `0` |
| 6 | 2 | `u16` | `colCount` (nonzero, must match expected column count) |
| 8 | `colCount` | `u8[]` | Per-column kind (`0..5`, bit `0x80` = `xcbColHasNullBit`) |
| `8 + colCount` | 4 | `u32` | `headerCRC`: Castagnoli CRC32C over `[0, 8 + colCount)` |

Column kind bytes (bits `6..0` = `xcbColKindMask`): `0` `xcbColInt64`,
`1` `xcbColDecimal`, `2` `xcbColDict`, `3` `xcbColStructural`, `4` `xcbColBool`
(side-only bitmap), `5` `xcbColNull` (side-only all-NULL; `0x80` forbidden).

**Body and conditional trailer CRC32C:** let `csbCols` count columns that are
neither `xcbColBool` nor `xcbColNull`, and `sideLen` be total null+bool bitmap
bytes (`ceil(rows/8)` per bitmap).

- When `csbCols == 0`, raw payload is `rowCount(u32) | sideBitmaps`.
- When `csbCols > 0`, raw payload is `sideBitmaps | CSB2 frame`.
- If `xcb2FlagLZ4` is set, wire body is `rawLen(u32) | lz4Block` followed by a
  4-byte Castagnoli CRC32C over `[rawLen || lz4Block]`.
- If `xcb2FlagLZ4` is clear and `sideLen > 0 || csbCols == 0`, wire body is
  `rawPayload` followed by a 4-byte Castagnoli CRC32C over `rawPayload`.
- If `xcb2FlagLZ4` is clear and `sideLen == 0 && csbCols > 0`, there is no
  trailing `XCB2` CRC32C because the embedded `CSB2` frame carries its own.

Blocks with `< 2` rows or incompatible cells (`-0`, NaN/Inf, escaped strings)
fall back transparently to `colwire` v1.

### `VZT1` and `DBLM1`: zero-transcode shard streaming and predicate transfer

Implemented in
[`gateway/zero_transcode_stream.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/zero_transcode_stream.go),
[`gateway/exchange_grouped.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/exchange_grouped.go),
[`gateway/distributed_agg_vzt1.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_agg_vzt1.go), and
[`gateway/distributed_predicate_transfer.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_predicate_transfer.go).

**`VZT1` header (32 bytes, default max frame `64 MiB`):**

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VZT1"` (`0x56 0x5a 0x54 0x31`, LE u32 `0x31545a56`) |
| 4 | 1 | `u8` | Version, must equal `2` |
| 5 | 1 | `u8` | Flags: `0x01` `HasSelMask`, `0x02` `HasBloom`, `0x04` `HasBWV1`, `0x08` `CWPTPayload`, `0x10` `FinalChunk` |
| 6 | 2 | `u16` | `colCount` |
| 8 | 4 | `u32` | `rowCount` |
| 12 | 4 | `u32` | `keepRows` (`popcount(selMask)` if `HasSelMask`, else `rowCount`) |
| 16 | 4 | `u32` | `chunkSeq` (strictly `0, 1, 2, ...` inside `VZT1StreamWriter`/`VZT1StreamReader`) |
| 20 | 4 | `u32` | `metaLen` (pushdown sub-sections + `colCount * 8` descriptors) |
| 24 | 4 | `u32` | `payloadLen` (contiguous null masks + column payloads) |
| 28 | 4 | `u32` | `headerCRC`: Castagnoli CRC32C over `[0, 28)` |

Pushdown sub-sections inside `metaLen` (ordered by flag bit):
1. `VZT1FlagHasSelMask`: `ceil(rowCount/8)` LSB-first bytes (high bits `0`).
2. `VZT1FlagHasBloom`: one complete `DBLM1` frame (24-byte header, Castagnoli
   CRC32C, and optional 32-byte blocks), validated in place via
   `distBloomFrame`. The legacy 4-byte `DBL1` sub-header is retired.
3. `VZT1FlagHasBWV1`: `bwv1Len(u32)` followed by `bwv1Len` bytes validated via
   `storeio.OpenBWV1View`.

Per-column descriptors (`8` bytes each): `encoding(u8) | subKind(u8) | colFlags(u8) | reserved(u8=0) | end(u32)`.
`end` is the exclusive cumulative end offset of `[nullMask || data]` relative
to the payload base; column `i` starts at `0` for `i == 0` or the previous
column's `end`. When `VZT1ColFlagHasNullMask` is set, the first
`ceil(rowCount/8)` bytes of the column span hold the LSB-first null bitmap and
the remaining bytes hold raw column payload data. Decoders require
`0 <= prevEnd <= end <= payloadLen` in checked 64-bit arithmetic,
`maskBytes <= end - prevEnd`, and `lastEnd == payloadLen` (or
`payloadLen == 0` when `colCount == 0`). Zero-length columns may repeat `end`.
Encoding tags `0..10` share values with `storeio.RawStreamKind`; raw typed
tags are `0x80` `VZT1EncRawI64`, `0x81` `VZT1EncRawF64`, `0x82` `VZT1EncRawU32`,
`0x83` `VZT1EncRawBool`, `0x84` `VZT1EncRawBytes`, and `0x85` `VZT1EncCWPTFrame`.
Column flags: `0x01` `VZT1ColFlagHasNullMask`, `0x02` `VZT1ColFlagEmpty`,
`0x04` `VZT1ColFlagAllNull`. A 4-byte trailing `frameCRC` covers
`[0, 32 + metaLen + payloadLen)`.

**`DBLM1` unified predicate-transfer Bloom filter (24-byte header, max `1 MiB` payload):**

Both standalone semi-join predicate transfers and `VZT1FlagHasBloom` pushdown
headers inside `VZT1` share the single 5-byte magic `"DBLM1"`
(`0x44 0x42 0x4c 0x4d 0x31`):

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 5 | ASCII | Magic `"DBLM1"` |
| 5 | 1 | `u8` | Version, must equal `1` |
| 6 | 2 | `u16` | Flags: bit `0` = empty/reject-all, bit `1` = full/admit-all (mutually exclusive) |
| 8 | 4 | `u32` | `blockCount` (power of two, `1..32,768`; 32 B per 256-bit block) |
| 12 | 4 | `u32` | `keyCount` |
| 16 | 4 | `u32` | `seed` (deterministic cross-architecture SplitMix64/byte-mix seed) |
| 20 | 4 | `u32` | Castagnoli CRC32C over `[0, 20) \|\| payload` |

### `EJI1` and `PJA1`: expression JIT pushdown and partial aggregates

Implemented in
[`internal/exprjit/ir_wire.go`](https://github.com/thesyncim/vibeexpr/blob/main/ir_wire.go) and
[`shardservice/exprjit_pushdown.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/exprjit_pushdown.go).

- **`EJI1` (`0x45 0x4a 0x49 0x31`, LE u32 `0x31494a45`):** 20-byte header
  (`IRWireVersion = 1`) carrying portable verified `exprjit` IR nodes with a
  trailing 4-byte Castagnoli CRC32C. Presence bits `0x01..0x20` mark optional
  node fields; bits `0xC0` are reserved and must be `0`.
- **`PJA1` (`0x50 0x4a 0x41 0x31`, LE u32 `0x31414a50`):** 20-byte header
  (`magic(4) | version(u8=1) | flags(u8) | sink(u8) | hasMin(u8) | rows(u64) | bodyLen(u32)`),
  sink-specific body (`SinkCount`, `SinkSumI64`, `SinkMinMaxSumCount`,
  `SinkHashGroupSum` optionally `UCT1`-compressed when `pjaFlagUCT1 = 0x01`
  and `gc >= 16`, or `SinkFilterBitmask`), and a trailing 4-byte Castagnoli
  CRC32C over `[0, len - 4)`.

## 5.2 Replicated Mutation Codecs and State-Machine Envelopes

All Raft-replicated data commands are carried in a deterministic outer
envelope (`VDBCMD\x00\x00`) whose relation batches use raw mutation records,
`RMB1` template-compressed frames, or `VCR1` columnar frames.

### `VDBCMD\x00\x00` and `VDBCMP\x00\x00`: command and completion envelopes

Implemented in
[`internal/replication/command.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/command.go),
[`internal/replication/command_encode.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/command_encode.go),
[`internal/replication/completion.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/completion.go),
and [`internal/replication/types.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/types.go).

Both envelopes use **little-endian** integers and an **8-byte trailer**
containing `crc32c(u32 LE)` followed immediately by `^crc32c(u32 LE)` over
`[0, len - 8)`.

**`VDBCMD\x00\x00` header (256 bytes, max total `MaxCommandBytes = 16 MiB`):**

| Offset | Bytes | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 8 | bytes | Magic `"VDBCMD\x00\x00"` |
| 8 | 2 | `u16` | `commandCodecSentinel` (must equal `0`) |
| 10 | 1 | `u8` | `commandWireKind` (`1..13`; see below) |
| 11 | 1 | `u8` | `CommandAuthorityClass` (`0` Data, `1` Topology, `2` RequestLedger, `5` ExecutionSession, `6` MembershipStableData; `3`, `4`, `7` retired) |
| 12 | 2 | `u16` | Header bytes (`256`) |
| 14 | 2 | `u16` | Flags: `commandFlagCompactBatches` (`1`) when relation payloads are `RMB1`/`VCR1` |
| 16 | 4 | `u32` | Total envelope length |
| 20 | 4 | `u32` | Body length (`total - 256 - 8`) |
| 24 | 4 | `u32` | Total mutation count across all relation batches (`<= 65,536`) |
| 28 | 2 | `u16` | Relation batch count (`<= 59`, `MaxRelationsPerBundle`) |
| 30 | 2 | `u16` | Inline `RelationID` when batch count equals `1` (else `0`) |
| 32 | 32 | `2 * 16 B` | `ClusterID`, `ClusterIncarnation` |
| 64 | 8 | `u64` | `TopologyRecoveryEpoch` |
| 72 | 32 | `2 * 16 B` | `ShardIncarnation`, `GroupID` |
| 104 | 64 | `8 * u64` | `AllocationGeneration`, `ReplicaSetVersion`, `ActivePolicyGeneration`, `ProtectionEpoch`, `OwnershipEpoch`, `SchemaGeneration`, `RoutingVersion`, `RouteGeneration` |
| 168 | 16 | `16 B` | `ClientID` |
| 184 | 16 | `2 * u64` | `ClientEpoch`, `ClientSequence` |
| 200 | 32 | `32 B` | `Fingerprint` (SHA-256) |
| 232 | 8 | `8 B` | `RetryHome` |
| 240 | 6 | `3 * u16` | `len(Tenant)`, `len(Distribution)`, `len(Shard)` (each `<= 255`) |
| 246 | 2 | bytes | Zero padding |
| 248 | 8 | `u64` | `AckThrough` |

Wire command kinds: `1` `MutationBatch`, `2` `SessionRetire`,
`3` `SessionRelease`, `4` `SessionOpen`, `5` `SessionRenew`,
`6` `SessionRevoke`, `7` `Transaction` (`VTRC`), `8` `RouteGate`,
`9` `RequestLedger`, `10` `ExecutionPin`, `11` `RetainedPrune`,
`12` `SplitCaptureActivate`, `13` `SplitCaptureRetire`.

`AppendCommandCompact` sets `commandFlagCompactBatches` only when at least
one batch has `>= 8` rows (`compactBatchMinRows`) and the resulting envelope is
strictly smaller than raw `AppendCommand`.

**`VDBCMP\x00\x00` completion envelope (288-byte header, max `128 KiB`):**
carries `completionCodecFormat = 1`, `CompletionStorage` (`1` Inline `<= 64 KiB`,
`2` DigestReference `<= 16 MiB`), `ResultFormat(u16)`, `ResultCode(u32)`, full
cluster/shard/route fences (`32..152`), `ClientID`/`Epoch`/`Sequence`/
`AppliedSequence` (`152..192`), `Fingerprint` (`192..224`), `ResultDigest`
(`224..256`), `RetryHome` (`256..264`), `ResultLength` (`264..272`), identity
lengths (`272..278`), reserved zeros (`278..288`), identities, inline result,
and the 8-byte `CRC32C || ^CRC32C` trailer.

### `RMB1`: replicated mutation batch codec

Implemented in
[`internal/replication/compact_batch_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/compact_batch_codec.go)
with template/cursor helpers in `compact_batch_template.go` and
`compact_batch_cursor.go`.

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"RMB1"` (`0x52 0x4d 0x42 0x31`, LE u32 `0x31424d52`) |
| 4 | 1 | `u8` | Version, must equal `1` |
| 5 | 1 | `u8` | Mode: `0` `rmbModeRaw`, `1` `rmbModeTemplate` |
| 6 | 1 | `u8` | Flags: `0x01` `rmbFlagHasAux` (per-row Times, compare digest, or ReturnDoc) |
| 7 | 1 | `u8` | Reserved, must equal `0` |
| 8 | 4 | `u32` | `rows` (`<= MaxMutations = 65,536`) |
| 12 | 4 | `u32` | `bodyLen` |
| 16 | `bodyLen` | bytes | Key stream (`raw`, `prefix`, or `prefix+int`), kind meta (`const` or `per-row`), optional aux stream, then raw values or up to `16` templates (`<= 64` holes, dict `<= 64` entries of `<= 64 B`, static `<= 8,192 B`) |
| `16 + bodyLen` | 4 | `u32` | Castagnoli CRC32C over `[0, 16 + bodyLen)` |

`CompactBatchEncoder.EncodeInto` encodes eligible auxiliary-free batches with
`>= 2` rows into both `RMB1` and `VCR1`, emitting `VCR1` only when strictly
smaller. `CompactBatchCursor.Open` auto-dispatches on `"VCR1"` vs `"RMB1"`.

### `VCR1`: vectorized columnar Raft batch codec

Implemented in
[`internal/replication/vcr1_columnar_batch_log.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/vcr1_columnar_batch_log.go)
(helpers in `vcr1_integer.go`, `vcr1_string.go`, `compact_batch_vcr1.go`).

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VCR1"` (`0x56 0x43 0x52 0x31`, LE u32 `0x31524356`) |
| 4 | 1 | `u8` | Version, must equal `1` |
| 5 | 1 | `u8` | Flags, must equal `0` |
| 6 | 2 | `u16` | `colCount` (`<= 1,024`) |
| 8 | 4 | `u32` | `rowCount` (`<= 65,536`) |
| 12 | 4 | `u32` | `opOff` (must equal `56`) |
| 16 | 4 | `u32` | `pkOff` (`opOff + ceil(rowCount * 2 / 8)`) |
| 20 | 4 | `u32` | `lsnOff` |
| 24 | 4 | `u32` | `schemaOff` |
| 28 | 4 | `u32` | `nullOff` (`schemaOff + colCount * 16`) |
| 32 | 4 | `u32` | `dataOff` |
| 36 | 4 | `u32` | `totalLen` (must equal `len(frame)`) |
| 40 | 16 | bytes | Reserved, every byte must equal `0x00` |

Sections are strictly contiguous: 2-bit LSB-first op codes (`0` insert,
`1` update, `2` delete; `3` invalid), `PK` `uint64` stream, `LSN` `uint64`
stream, `colCount * 16`-byte directory (`kind(u8) | encMode(u8) | flags(u8) | reserved(u8=0) | nullOff(u32) | dataOff(u32) | dataLen(u32)`),
null bitmaps (only for columns with `vcrColFlagHasNull = 0x01`), column data
payloads (`vcrIntEnc*` `0..4`: Const, DeltaFOR, FOR, RLE, Raw; `vcrStrEnc*`
`0..4`: Empty, Const, RLE, Dict `<= 4,096`, Raw), and a trailing 4-byte
Castagnoli CRC32C over `[0, totalLen - 4)`.

When wrapping replication `Mutation` batches, every row's `LSN` carries the
same tag: bits `63..56` = `0x56` (`'V'`), bit `48` = prefix+numeric suffix key
mode (`padWidth` in bits `7..0`), bit `40` = transposed flat JSON value mode
(`<= 64` fields), and reserved mask `0x00fe_feff_ffff_ff00` must be `0`.

### `JID1` and `JCP1`: apply-time JSON patch descriptors

Implemented in
[`internal/replication/json_delta.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/json_delta.go)
and materialized at apply time in
[`internal/replicatedstate/json_delta.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/json_delta.go)
(bounded `memlife.BytePool` scratch `jsonDeltaRowsPool`). Both evaluate at
Raft apply time against the live row so retries and failover replay the
logical operation rather than a gateway preimage:

- **`JID1` (`0x4a 0x49 0x44 0x31`, LE u32 `0x3144494a`):** unified
  `1..1024`-field integer-delta descriptor (`JID2` is retired). 6-byte header
  (`magic(4) | fieldCount(u16, 1..1024)`) + `fieldCount` records of
  `(colLen u16, delta i64, UTF-8 colName)`. One increment costs `16 + len(col)`
  bytes; a two-field descriptor with two 5-byte column names (such as `count`
  and `total`) is `36` bytes (`6 + 15 + 15`). `OpenJSONInt64Delta` requires
  `fieldCount == 1`, while `OpenJSONInt64Deltas` iterates `1..1024` fields.
  Duplicate columns, invalid UTF-8, empty/oversized names, and trailing bytes
  are rejected.
- **`JCP1` (`0x4a 0x43 0x50 0x31`, LE u32 `0x3150434a`):** 8-byte header
  (`magic(4) | count(u16, 1..1024) | reserved(u16=0)`) + `count` records of
  `(colLen u16, valLen u32, UTF-8 colName, rawJSON)`. Duplicate columns are
  rejected.

### `VDBRSM\x00\x00` and hidden transaction state records

Implemented in
[`internal/replicatedstate/state_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/state_codec.go)
and [`internal/replicatedstate/transaction_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_codec.go).
Every record in `internal/replicatedstate` uses **little-endian** integers and
a trailing **32-byte domain-separated SHA-256** checksum over `domain || body`.

- **`VDBRSM\x00\x00`** (`stateCodecFormat = 2`): fixed extensible headers of
  `424`, `464`, `504`, `528`, `560`, `624`, `672`, `680`, or `688` bytes
  (strictly canonical — an extension header is rejected if its added fields
  are all zero), followed by `Distribution`, `Shard`, and deterministic
  `pb.ConfState` protobuf bytes (`openConfStateCanonical`).
- **Transaction state records** (keyed by prefix byte `0x10..0x14`):
  `VDBTCTL\x00` (`380 B` base or `404 B` paged control header),
  `VDBTPAY\x00` (`96 B` header), `VDBTPAG\x00` (`112 B` header),
  `VDBTMUT\x00` (`160 B` header), `VDBTINT\x00` (`80 B` header), and
  `VDBTREL\x00` (relation payload, `transaction_relation_codec.go`).
- **Additional replicated-state records:** `VDBMAN\x00\x00` (manifest
  transition), `VDBOWN\x00\x00` (ownership transition), `VDBSCH\x00\x00`
  (schema transition), `VDBSES\x00\x00` / `VDBSLT\x00\x00` /
  `VDBAUT\x00\x00` (session, retry slot, authority binding), `VDBRBASE`
  (snapshot base certificate), `VDBSCUR\x00` (snapshot cursor), and
  `VDBRGRES` (route-gate result).

### `VDBSNAP\x00` snapshot artifacts and `UCT1` chunk compression

Implemented in
[`internal/replicatedstate/snapshot_artifact.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact.go)
and [`internal/replicatedstate/snapshot_uct1.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_uct1.go).

An artifact stream consists of four magic-tagged, domain-SHA-256-sealed record
types: `VDBSNAP\x00` (64-byte fixed header prefix), `VDBSREL\x00` (128-byte
relation descriptor), `VDBSCHK\x00` (96-byte chunk header; chunk flag `0x01`
= LZ4, flag `0x02` = `UCT1` two-column `(key, value)` container racing `CTR1`,
`XCR1`, and `Raw`), and `VDBSEND\x00` (240-byte final certificate footer).
`DefaultSnapshotArtifactChunkBytes = 4 MiB`; `MinSnapshotArtifactChunkBytes = 4 KiB`.

## 5.3 Distributed Transactions and Row-Lock Wire

All records in `internal/distributedtxn` are **little-endian** with a trailing
4-byte Castagnoli CRC32C over `[0, len - 4)`. Row-lock wire payloads in
`shardservice/row_lock_wire.go` are **big-endian** (matching `shardservice`
RPC framing).

### Coordinator, target, interactive, and journal records

| Magic | Hex (LE u32) | Fixed header | Role & source |
| --- | --- | ---: | --- |
| `VTC1` | `0x31435456` | `48 B` (+ `76 B`/target) | Inline coordinator record (`<= 64` targets, `<= 32 KiB`); [`internal/distributedtxn/codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/codec.go) |
| `VTP1` | `0x31505456` | `120 B` | Target staging record (`<= 256` intent scopes, `<= 16 MiB` mutation); [`internal/distributedtxn/codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/codec.go) |
| `VTX1` | `0x31585456` | `32 B` | Interactive MVCC decision record (`ver=1` or `2`; distinct from `storeio` `VTD1` `TableDict`); [`internal/distributedtxn/interactive_mvcc.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go) |
| `VTI1` | `0x31495456` | `44 B` | Interactive MVCC write-intent record; [`internal/distributedtxn/interactive_mvcc.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go) |
| `VTCI` | `0x49435456` | `44 B` (+ `8 B`/participant) | Interactive transaction coordinator lease record; [`internal/distributedtxn/interactive_record.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_record.go) |
| `VTJ1` | `0x314a5456` | `40 B` | Local transaction journal entry; [`internal/distributedtxn/journal.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/journal.go) |
| `VTCT` | `0x54435456` | `37 B` total | Compacted coordinator tombstone; [`internal/distributedtxn/journal.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/journal.go) |
| `VTTT` | `0x54545456` | `68 B` total | Compacted target tombstone; [`internal/distributedtxn/journal.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/journal.go) |
| `VTM1` | `0x314d5456` | `32 B` (+ `80 B`/entry fixed) | Segmented manifest page (`64 KiB` max page, `64 MiB` max manifest); [`internal/distributedtxn/manifest.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/manifest.go) |
| `VTCM` | `0x4d435456` | `112 B` (+ `4 B` CRC) | Manifest coordinator descriptor (`ReplicatedManifestCoordinatorRecordBytes = 116`); [`internal/distributedtxn/manifest.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/manifest.go) |

### `VTRC`: replicated transaction control body

Implemented in
[`internal/distributedtxn/replicated_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/replicated_codec.go).
Carried inside `VDBCMD\x00\x00` kind `7` (`CommandTransaction`) without
duplicating the outer command's native relation mutation batches.

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VTRC"` (`0x56 0x54 0x52 0x43`, LE u32 `0x43525456`) |
| 4 | 1 | `u8` | `FormatVersion` (`1`) |
| 5 | 1 | `u8` | `ReplicatedRole` (`1` Coordinator, `2` Target) |
| 6 | 1 | `u8` | `ReplicatedOperation` (codes `1..3`, `7..11` retired; never reuse) |
| 7 | 1 | `u8` | `ReplicatedPayloadKind` (code `3` retired) |
| 8 | 2 | `u16` | Header bytes (`176`) |
| 10 | 1 | `u8` | Paged flag (`1` when `TargetPage.Paged`) |
| 11 | 1 | `u8` | Reserved (`0`) |
| 12 | 4 | `u32` | Total `VTRC` byte length |
| 16 | 4 | `u32` | `payloadBytes` (`8` when carrying a paged target index) |
| 20 | 4 | `u32` | Reserved (`0`) |
| 24 | 8 | `u64` | `ExpectedRevision` |
| 32 | 16 | `16 B` | Transaction `ID` |
| 48 | 32 | `2 * 16 B` | Target `CoordinatorGroup` + `CoordinatorShardIncarnation` (for commit ops, `[48:56]` = `CommitTimestamp.WallTime`, `[56:60]` = `CommitTimestamp.Logical`) |
| 80 | 8 | `u64` | `CoordinatorAllocation` |
| 88 | 32 | `32 B` | `MutationDigest` (SHA-256; paged targets chain via `AdvanceTargetPageChain` / `FinishTargetPageChain`) |
| 120 | 1 | `u8` | `BucketBits` (`8..24` when scopes non-empty, else `0`) |
| 121 | 1 | `u8` | Reserved (`0`) |
| 122 | 2 | `u16` | `len(IntentScopes)` (`<= 256`) |
| 124 | 4 | `u32` | `TargetOrdinal` |
| 128 | 8 | `u64` | `ControllerEpoch` |
| 136 | 32 | `32 B` | `ExecutionPinDigest` |
| 168 | 8 | `i64` | `BeginWall` (reclaim-floor fence) |
| 176 | `8 * scopes` | pairs | Sorted disjoint half-open `(Start u32, End u32)` intervals |
| ... | `payloadBytes` | bytes | `VTCM` + up to `15` `VTM1` pages, `VTCI`, 9-byte retirement summary, or 8-byte page index |
| `len - 4` | 4 | `u32` | Castagnoli CRC32C over `[0, len - 4)` |

### Distributed row-lock wire (`Op-18` request / `Kind-19` result)

Implemented in
[`shardservice/row_lock_wire.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/row_lock_wire.go). All
multi-byte integers are **big-endian**. `MaxReplicatedRowLockKeys = 1,024`.

**Request (`rowLockRequestHeaderBytes = 47` bytes + key entries):**

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 1 | `u8` | Version, must equal `1` |
| 1 | 1 | `u8` | `RowLockAction`: `1` Acquire, `2` Release, `3` Renew, `4` Verify |
| 2 | 1 | `u8` | Flags: `0x01` `rowLockFlagHasPriorLocks` |
| 3 | 1 | `u8` | `RowLockStrength`: `0` None, `1` KeyShare, `2` Share, `3` NoKeyUpdate, `4` Update |
| 4 | 1 | `u8` | `RowLockWaitMode`: `0` Block, `1` NoWait, `2` SkipLocked |
| 5 | 16 | `16 B` | `OwnerID` (nonzero; same identity domain as `distributedtxn.ID`) |
| 21 | 8 | `u64` | `OwnerTS` |
| 29 | 8 | `u64` | `OwnerTag` (opaque gateway owner tag for idle-holder settlement) |
| 37 | 4 | `u32` | `LeaseTTLMs` |
| 41 | 4 | `u32` | `WaitTimeoutMs` (must be `0` for Release/Renew/Verify) |
| 45 | 2 | `u16` | `keyCount` (`<= 1,024`; `0` required for Renew; `>= 1` for Acquire) |
| 47 | variable | entries | `Relation(u16) \| keyLen(u16, 1..256) \| key(keyLen)` |

**Result (`rowLockResultHeaderBytes = 15` bytes + optional bitmap):**
`flags(u8, 0x01=OwnerActive) | Term(u64, >0) | KeyCount(u16) | AcquiredCount(u16 <= KeyCount) | bitmapLen(u16) | AcquiredBitmap`.
Bit `i` (LSB-first) indicates whether key `i` was acquired or verified held.

## 5.4 Raft Transport, Peer TLS, Multi-Raft, and Artifact Transfer

### `VDRF`: Raft peer transport framing

Implemented in
[`internal/rafttransport/frame.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/frame.go) and
[`internal/rafttransport/stream.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/stream.go).
All integers in `VDRF` frames are **big-endian**. Every frame on an
authenticated peer stream is prefixed by a 4-byte unsigned length
(`StreamRecordHeaderBytes = 4`).

| Offset | Bytes | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | `u32` | Magic `"VDRF"` (BE `0x56445246`) |
| 4 | 2 | `u16` | `frameCodecFormat`, must equal `2` |
| 6 | 1 | `u8` | `kind`: `1` Ordinary, `2` Authority, `3` Ping |
| 7 | 1 | `u8` | `flags`: `0` or `0x01` `frameFlagQuiescence` (only valid on `kind == 1` heartbeat/resp) |
| 8 | 72 | struct | `GroupKey`: `ClusterID(16) \| ClusterIncarnation(16) \| TopologyRecoveryEpoch(u64) \| ShardIncarnation(16) \| GroupID(16)` |
| 80 | 8 | `u64` | `From` member ID (`!= 0`, `!= To`; zero for Ping) |
| 88 | 8 | `u64` | `To` member ID (`!= 0`; zero for Ping) |
| 96 | 4 | `u32` | `payloadSize` (`8` for Ping) |

Header extensions immediately after byte `100`:
- **`frameKindAuthority` (`140`-byte header):** `rosterDigest(32)` at
  `[100:132]` and `authorityVersion(u64)` at `[132:140]`. Payload is fixed
  `raftauthority.CanonicalMessageBytes`.
- **`frameFlagQuiescence` (`140`-byte header):** 40-byte `QuiescenceMarker`
  (`Term`, `Commit`, `Leader`, `Incarnation`, `Epoch`, each BE `u64`).
- **`frameKindPing` (`100`-byte header + `8`-byte payload):** bytes `[8:96]`
  must all be `0`; payload is nonzero sender `bootIncarnation(u64)`.

`MaxFrameBytes = 140 + raftmodel.MaxInboundMessageBytes`. Frames carry **no**
authentication material; peer identity is bound strictly by mTLS.

### Peer TLS identity and traffic-class ALPN separation

Implemented in
[`internal/rafttransport/identity.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/identity.go).
Leaf certificates carry a 48-byte private enterprise X.509 extension
(`1.3.6.1.4.1.<enterprise>.1.1`) binding `(TrustDomain, NodeID)`. Each
protocol plane uses a distinct TLS ALPN so a credential from one surface
cannot be replayed on another:

| `TrafficClass` | Value | ALPN |
| --- | --- | --- |
| `TrafficOrdinary` | `1` | `vibedb-raft-ordinary` |
| `TrafficSnapshot` | `2` | `vibedb-raft-snapshot` |
| `TrafficShardNative` | `3` | `vibedb-shard-native` |
| `TrafficGatewayClient` | `4` | `vibedb-gateway-client` |
| `TrafficShardSQL` | `5` | `vibedb-shard-sql` |
| `TrafficShardControl` | `6` | `vibedb-shard-control` |
| `TrafficGatewayControl` | `7` | `vibedb-gateway-control` |

Certificate chain limits: `AbsoluteMaxPeerCertificateChain = 8`,
`AbsoluteMaxPeerCertificateDERBytes = 1 MiB`. Renewals may not change the
OID, identity, build profile, or leaf `SubjectPublicKeyInfo`.

### `VDBGATE\x00`: internal build compatibility preface

Implemented in
`internal/buildgate/preface.go`. Fixed
`104`-byte preface (`PrefaceBytes`) exchanged during peer handshake:

| Offset | Bytes | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 8 | bytes | Magic `"VDBGATE\x00"` |
| 8 | 16 | `16 B` | `WireGrammar` ID |
| 24 | 16 | `16 B` | `DiskGrammar` ID |
| 40 | 32 | `4 * u64` | `Provided` capability bitset (big-endian words) |
| 72 | 32 | `4 * u64` | `Required` capability bitset (big-endian words) |

### `VBENROL\x00` / `VBENACK\x00`: enrollment control RPC

Implemented in
[`internal/rafttransport/enrollment_control.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/enrollment_control.go).
Multiplexed on `TrafficShardControl` via `shardcontrol.Mux` discriminator
`"VBENROL\x00"`. Carries a fixed 232-byte `membershipgrant.Grant` plus
intent coordinates and a bounded endpoint string. Replies are `"VBENACK\x00"`
with response kind `0` (committed ACK receipt) or `1` (conflict carrying the
registry's actual current `DirectoryRevision`).

### `internal/multiraft`: bounded single-owner scheduling

Implemented in
[`internal/multiraft/host.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/multiraft/host.go). `Host`
schedules Raft groups on one strict single-owner lane (zero hidden goroutines,
no wall clock, no sockets). `ExecutionLanes` partitions groups
deterministically across independent `Host` instances.

| Bound constant | Value |
| --- | --- |
| `AbsoluteMaxGroups` | `4,096` |
| `AbsoluteMaxQueueItems` | `65,536` |
| `AbsoluteMaxGroupItems` | `4,096` |
| `AbsoluteMaxOutboxItems` | `65,536` |
| `AbsoluteMaxPendingTicks` | `4,096` |
| `AbsoluteMaxQueueBytes` | `1 GiB` |
| `AbsoluteMaxGroupBytes` | `128 MiB` |
| `AbsoluteMaxOutboxBytes` | `1 GiB` |

### Snapshot transfer (`VBSNAP\x00\x00`, `VBSREQ\x00\x00`, `BKI1`) and split artifacts (`VBSPREQ\x00`)

- **Snapshot transfer** ([`internal/snapshottransfer/descriptor.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/descriptor.go), [`service.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/service.go), [`bki1_wire.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/bki1_wire.go)):
  - `VBSNAP\x00\x00` fixed `232`-byte **big-endian** transfer descriptor binding
    `GroupKey`, source/target member IDs, `TargetStore(16)`, incarnations,
    `SchemaGeneration`, `ReplicaSetVersion`, `SnapshotIndex`, `SnapshotTerm`,
    `Lineage(32)`, `ArtifactHash(32)`, `ArtifactBytes(u64)`,
    `ChunkBytes(u32, 4 KiB..8 MiB)`, and zero tail `[228:232]`.
  - Stream discriminators: `"VBSREQ\x00\x00"` (request) and `"VBSRES\x00\x00"`
    (72-byte response header; status `1` Chunk, `2` Complete, `3` Busy,
    `4` Refused).
  - **`BKI1`** ([`internal/backupimage/stream.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/backupimage/stream.go)):
    24-byte LE stream header (`"BKI1"`, `ver=1`, chunk shift `12..22`,
    default `64 KiB`), 12-byte chunk headers (`chunkFlagLZ4 = 0x01`) + 4-byte
    CRC32C, and 36-byte EOF trailer (`chunkCount(u64) | totalRawBytes(u64) | totalRawCRC(u32) | trailerCRC(u32)`).
    Pooled through `imageblock.BorrowBKI1Codec`.
- **Range-split artifact transfer** ([`internal/splitartifact/protocol.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/splitartifact/protocol.go)):
  - Multiplexed on the shared `TrafficSnapshot` listener using discriminator
    `"VBSPREQ\x00"` (`RequestBytes = 136`, `IdentityBytes = 112`, big-endian)
    and reply magic `"VBSPRES\x00"` (`ResponseBytes = 72`; status `1` Chunk,
    `2` Complete, `3` Receipts). Chunk bounds: `4 KiB..8 MiB`, max `64`
    reconnects.

## 5.5 Shared Shard RPC Framing and Lane Codecs

Implemented in
[`shardservice/wire_frame_shared.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/wire_frame_shared.go)
and [`shardservice/codec_lanes.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/codec_lanes.go).

Every `shardservice` RPC frame uses a **5-byte big-endian outer header**:
`tag(u8) | length(u32 BE)` where `length` equals `4 + bodyLen` (read and
validated against `replicatedFrameByteBudget` before allocation;
`maxFrameArenaBytes = 64 KiB` caps retained encoder arenas per connection).

```text
+--------+--------------------+------------------------+
| tag u8 | length = 4+body BE | body (big-endian) ...  |
+--------+--------------------+------------------------+
   1 B           4 B                 length - 4 B
```

`codec_lanes.go` encodes the three distributed execution lane payloads inside
`shardservice` frames:
- `RepartitionRequest`: `exchange.ID(16)`, `Stage`, `Attempt`, `Producer`,
  `KeyColumns`, `Targets` (binding `AllocationGeneration`, `RoutingVersion`,
  `OwnershipEpoch`), `BlockRows`, `BlockBytes`, and `MaxMemory`.
- `ExchangeRequest` / `ExchangeReply`: `ExchangeOpen`, `ExchangePush`,
  `ExchangePull` (with optional idempotent `AckProducer`/`AckSequence`),
  `ExchangeCancel`, and `ExchangeReduce`.
- `TransactionRequest` / `TransactionReply`: stages `VTRC` controls,
  manifest coordinators (`VTCM` + `VTM1`), individual manifest segments, or
  state probes.

## 5.6 Failure Modes, Fencing, and Validation Matrix

| Surface | Primary fence / invariant | Failure outcome |
| --- | --- | --- |
| `CSB2` / `CSD1` | `frameSeq` and `prevGen` must match; CRC32C checked before decode | Dictionary rolled back atomically; `ErrStreamBatchSequence` / `ErrStreamDictGeneration` / `ErrStreamBatchCorrupt` |
| `CWPT` / `CSBA` | Body CRC32C, `RawStreamView` + cross-stream DAG check, unused mask bits zero | Decoder releases borrowed slices; `ErrCorrupt` / `errBadResultRows` |
| `XCB2` | Header CRC32C + conditional body CRC32C + `maxDecodedBlock = 16 MiB` | `ErrBlockData`; `< 2` rows or incompatible cells fall back to `colwire` v1 |
| `VZT1` | Dual CRC32C (header + full frame), `popcount(selMask) == keepRows`, monotonic `chunkSeq` | `VZT1FrameView` reset; `ErrVZT1BadCRC` / `ErrVZT1BadPushdown` / `ErrVZT1BadSequence` |
| `VDBCMD` / `VDBCMP` | `CRC32C \|\| ^CRC32C` trailer, exact header/body sizes, retired authority/op codes refused | `ErrEnvelopeCorrupt` / `ErrEnvelopeSemantic` / `ErrUnsupportedFormat` |
| `RMB1` / `VCR1` | Trailing CRC32C, strictly contiguous offsets, zero reserved bytes, no unused tail bits | `CompactBatchCursor` / `DecodeVCR1ViewInto` resets `Rows = 0`; `ErrVCR1Corrupt` / `ErrCompactBatchCorrupt` |
| `VTRC` | Trailing CRC32C, monotonic `ExpectedRevision`, `BeginWall >= reclaimFloor`, `ControllerEpoch` | `ErrCorrupt` / stale-fence refusal; paged chain mismatch fails commit |
| `VDRF` / mTLS | ALPN traffic-class isolation, cert OID identity binding, roster digest & authority version | `ErrUnauthorized` / `ErrInvalidFrame` / `ErrUnsupportedFrame` |
| `VDBGATE` | Exact 104 B preface, matching `WireGrammar` / `DiskGrammar` and required capability bits | `ErrInvalidPreface` / `ErrPeerBuild` |
| `exchange.Mailbox` | `(Operation, Stage, Partition, Attempt)` key, per-producer sequence + SHA-256 retry check | `ErrSequence` / `ErrProducerBusy` / `ErrProducerFinal` / `ErrBatchLimit` / `ErrTotalLimit` |

## 5.7 Source Map

| Topic | Source |
| --- | --- |
| `CSB2` multi-column stream frame | [`internal/colwire/stream_frame_v2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/stream_frame_v2.go) (`StreamBatchEncoder`, `StreamBatchDecoder`, `OpenCSB2FrameView`) |
| `CSD1` delta dict & `CSW1` structural/ALP1 | [`internal/colwire/stream_dict.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/stream_dict.go) (`StreamDictEncoder`, `StreamDictDecoder`, `OpenALPWire`), [`pgwire/csb2_direct.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pgwirecluster/csb2_direct.go) |
| `CWPT` passthrough & masked/multi-shape | [`internal/colwire/passthrough.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/passthrough.go), [`internal/colwire/passthrough_pushdown.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/passthrough_pushdown.go) (`PassthroughDecoder`) |
| `CSBA` adaptive sparse-filter envelope | [`shardservice/replicated_query_encode.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_query_encode.go) (`tryAppendCSBA`), [`shardservice/result_rows.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/result_rows.go) (`parseCSBAFrame`), [`pgwire/csba.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pgwirecluster/csba.go) |
| `XCB2` exchange block & mailbox | [`internal/exchange/block_csb2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block_csb2.go), [`internal/exchange/block.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block.go), [`internal/exchange/mailbox.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/mailbox.go) |
| `VZT1` zero-transcode tunnel | [`gateway/zero_transcode_stream.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/zero_transcode_stream.go), [`gateway/exchange_grouped.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/exchange_grouped.go), [`gateway/distributed_agg_vzt1.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_agg_vzt1.go) |
| `DBLM1` predicate-transfer Bloom filter | [`gateway/distributed_predicate_transfer.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_predicate_transfer.go) (`DistBloomFilter`, `DecodeDistBloomInto`, `distBloomFrame`) |
| `EJI1` IR & `PJA1` partial agg pushdown | [`internal/exprjit/ir_wire.go`](https://github.com/thesyncim/vibeexpr/blob/main/ir_wire.go) (`IRWireMagic`), [`shardservice/exprjit_pushdown.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/exprjit_pushdown.go) (`ShardExprJITExecutor`) |
| `VDBCMD` & `VDBCMP` envelopes | [`internal/replication/command.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/command.go), [`command_encode.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/command_encode.go), [`completion.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/completion.go), [`types.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/types.go) |
| `RMB1` & `VCR1` mutation batch codecs | [`internal/replication/compact_batch_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/compact_batch_codec.go), [`vcr1_columnar_batch_log.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/vcr1_columnar_batch_log.go) |
| `JID1` / `JCP1` JSON patch descriptors | [`internal/replication/json_delta.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/json_delta.go), [`internal/replicatedstate/json_delta.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/json_delta.go) |
| `VDBRSM` & transaction state codecs | [`internal/replicatedstate/state_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/state_codec.go), [`transaction_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_codec.go) |
| `VDBSNAP` artifacts & `UCT1` chunks | [`internal/replicatedstate/snapshot_artifact.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact.go), [`snapshot_uct1.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_uct1.go) |
| `VTC1`, `VTP1`, `VTX1`, `VTI1`, `VTCI`, `VTJ1`, `VTM1`, `VTCM`, `VTRC` | [`internal/distributedtxn/codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/codec.go), [`interactive_mvcc.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go), [`interactive_record.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_record.go), [`journal.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/journal.go), [`manifest.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/manifest.go), [`replicated_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/replicated_codec.go) |
| Row-lock wire (`Op-18` / `Kind-19`) | [`shardservice/row_lock_wire.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/row_lock_wire.go) (`AppendReplicatedRowLockRequest`, `OpenReplicatedRowLockResultValue`) |
| `VDRF` Raft transport, TLS & enrollment | [`internal/rafttransport/frame.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/frame.go), [`stream.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/stream.go), [`identity.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/identity.go), [`enrollment_control.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/enrollment_control.go) |
| `VDBGATE` internal build preface | `internal/buildgate/preface.go` (`AppendPreface`, `OpenPreface`) |
| Multi-Raft scheduler | [`internal/multiraft/host.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/multiraft/host.go) (`Host`, `ExecutionLanes`) |
| `VBSNAP`, `VBSREQ`, `BKI1` snapshot transfer | [`internal/snapshottransfer/descriptor.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/descriptor.go), [`service.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/service.go), [`bki1_wire.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/bki1_wire.go), [`internal/backupimage/stream.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/backupimage/stream.go) |
| `VBSPREQ` / `VBSPRES` split artifact stream | [`internal/splitartifact/protocol.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/splitartifact/protocol.go) |
| Shared shard RPC framing & lanes | [`shardservice/wire_frame_shared.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/wire_frame_shared.go), [`shardservice/codec_lanes.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/codec_lanes.go) |
