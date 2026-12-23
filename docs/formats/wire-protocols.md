# Wire protocols, binary COPY, and transport negotiation

[Documentation](../README.md) / [Reference](../reference/README.md) · [Choose a protocol](../reference/protocols.md) · [Native wire](../reference/native-wire.md)

Use this specification to implement, decode, or audit the binary wire paths in
[`pgwire/`](../../pgwire/): `VBPW`, `VZW1`, `VTR1`, binary `COPY` (`PGCOPY`),
and `_vibedb_wire` startup negotiation. For the native `VD` SQL protocol, see
[native-wire.md](../reference/native-wire.md).

All offsets are zero-based. Unless stated otherwise, CRC32C denotes the
Castagnoli polynomial (`crc32.Castagnoli`), stored as an unsigned 32-bit
integer in the frame's endianness.

## Contents

- [Connection negotiation (`_vibedb_wire`)](#connection-negotiation-_vibedb_wire)
- [`VBPW`: binary batch pipeline](#vbpw-binary-batch-pipeline)
- [`VZW1`: passthrough tunnel](#vzw1-passthrough-tunnel)
- [`VTR1`: pre-rendered PostgreSQL v3 `DataRow` emitter](#vtr1-pre-rendered-postgresql-v3-datarow-emitter)
- [`PGCOPY`: PostgreSQL binary `COPY` framing](#pgcopy-postgresql-binary-copy-framing)
- [Source map](#source-map)

## Connection negotiation (`_vibedb_wire`)

A client selects framing during PostgreSQL v3 startup by sending startup
parameter `_vibedb_wire` (`SOTAWireParam`). Two entry points implement this
negotiation: [`pgwire.Server`](../../pgwire/session_auth.go) (full
authentication, TLS, and catalog session setup) and
[`ServeSOTAWireConn`](../../pgwire/session_sota_wire.go) (standalone batch
listener).

### Accepted values

| Value | Constant | `SOTAWireMode` | Requirement |
| --- | --- | --- | --- |
| `""` or `"pgv3"` | `SOTAWirePGv3` | `SOTAWireModePGv3` (0) | Default PostgreSQL v3 framing; `PipelineExec` required on `ServeSOTAWireConn` |
| `"vbp"` | `SOTAWireVBP` | `SOTAWireModeVBP` (1) | Requires `VBPExec` or `VBPExecFactory` (`pgwire.Server`) or `VBPExec` (`ServeSOTAWireConn`) |
| `"vzw1"` | `SOTAWireVZW1` | `SOTAWireModeVZW1` (2) | Requires `VZW1Handler` |
| Any other value | — | — | Fatal `ErrorResponse`, SQLSTATE `0A000` (`feature_not_supported`) |

### `pgwire.Server` handshake sequence

Implemented in [`pgwire/session_auth.go`](../../pgwire/session_auth.go)
(`startup`, `negotiate`, `startupParameter`, `reportParameters`,
`serveSOTAWireUpgrade`) with server options in
[`pgwire/server.go`](../../pgwire/server.go):

1. **Optional `SSLRequest` (`80877103`) or `GSSENCRequest` (`80877104`):**
   - Packet length must be 8 bytes (empty body); trailing bytes fail with a
     protocol error.
   - Each request code may appear at most once before TLS is active (repeats
     or post-TLS requests fail with SQLSTATE `08P01`).
   - `SSLRequest` with `TLSConfig != nil` requires zero unread buffered bytes
     in `s.r.br` (pipelining `SSLRequest` with a TLS ClientHello fails with
     `08P01`), replies with a single byte `'S'`, and runs the TLS server
     handshake under `ReadTimeout`.
   - Otherwise the server replies with a single byte `'N'` and continues
     reading startup packets.
2. **Optional `CancelRequest` (`80877102`):**
   - Rejected without reply when `RequireTLS` is set and TLS is inactive.
   - Consumes two big-endian `int32` fields (`pid`, `secret`), signals the
     matching session, and closes the connection with no reply.
3. **`StartupMessage` (`protocolVersion30` = `196608` = `3<<16 | 0`):**
   - Maximum startup packet size: `maxStartupPacket` = `10,000` bytes.
   - Rejected with SQLSTATE `28000` when `RequireTLS` is set and TLS is
     inactive.
   - Unknown protocol version codes fail with SQLSTATE `0A000`.
   - Reads NUL-terminated `(name, value)` pairs ending with an empty name
     byte (`0x00`).
   - `_vibedb_wire` is validated in `startupParameter`. If the requested mode
     is disabled on the server, negotiation fails fatally with SQLSTATE
     `0A000`. `"pgv3"` or `""` removes `_vibedb_wire` from `s.params`.
   - Requires non-empty `user` (SQLSTATE `28000`). If `Server.opts.Database`
     is set, `database` must match (SQLSTATE `28000`); if `database` is empty,
     it defaults to `user`.
   - Reserves baseline connection memory (`SessionBaseBytes`) from `nodemem`
     (SQLSTATE `53200` on exhaustion) and admits the connection slot (SQLSTATE
     `53300` if closed or at connection limit) before running authentication.
4. **Authentication and session setup:**
   - Runs `opts.Auth.authenticate`, opens the backend SQL session, applies
     limits, catalog defaults, role admission, startup privilege checks, read
     staleness, and read policy.
5. **Startup reply burst (flushed before switching framing):**
   - `AuthenticationOk`: `'R'`, int32 BE `8`, int32 BE `0`.
   - `ParameterStatus` (`'S'`) messages, including `_vibedb_wire` when
     `s.params["_vibedb_wire"]` is non-empty (`"vbp"` or `"vzw1"`).
   - `BackendKeyData` (`'K'`, `pid`, `secret`).
   - `ReadyForQuery` (`'Z'`, int32 BE `5`, status byte `'I'`, `'T'`, or `'E'`).
6. **Protocol switch (`serveSOTAWireUpgrade`):**
   - If `s.params["_vibedb_wire"]` is non-empty, `s.terminated` is set to
     `true` and the server verifies `s.r.br.Buffered() == 0` (any pipelined
     bytes after startup fail with `ErrSOTAWireProtocol`).
   - For `"vbp"`, resolves `VBPExecFactory(id)` (falling back to `VBPExec`; if
     the returned executor implements `io.Closer`, it is closed on return) and
     enters `HandlePipelinedOrVBP(..., SOTAWireModeVBP, ...)`, passing
     `ReadTimeout: opts.IdleSessionTimeout`, `WriteTimeout: opts.WriteTimeout`,
     and `RequireCRC32C: opts.RequireVBPCRC32C`.
   - For `"vzw1"`, calls `opts.VZW1Handler(conn, id, opts.VZW1Budget, opts.VZW1Dicts)`.
     When `opts.VZW1Handler != nil`, `Server` defaults nil `VZW1Budget` to
     `NewWireMemBudget(64<<20, DefaultMaxConnMemBytes)` (64 MiB global,
     64 KiB per connection) and nil `VZW1Dicts` to `NewVZW1SharedDictCache()`.

### `ServeSOTAWireConn` handshake sequence

Implemented in [`pgwire/session_sota_wire.go`](../../pgwire/session_sota_wire.go):

1. Reads an 8-byte big-endian `(pktLen, code)` header in a loop.
   - Bounds: `8 <= pktLen <= sotaWireMaxStartupBytes` (`65,536` bytes),
     otherwise `ErrSOTAWireFrameLimit`.
   - `SSLRequest` (`80877103`) or `GSSENCRequest` (`80877104`) must have
     `pktLen == 8` (else `ErrSOTAWireProtocol`), replies with `'N'`, and loops.
   - `code != 196608` fails with `ErrSOTAWireProtocol`.
   - Body must end with `0x00` and contain NUL-terminated `(key, value)` pairs
     terminated by an empty key with no trailing bytes.
2. Runs optional `cfg.StartupParams(params)`; errors emit a FATAL
   `ErrorResponse` with SQLSTATE `28000`.
3. Selects mode from `params["_vibedb_wire"]`. Missing handler or unknown
   mode emits a FATAL `ErrorResponse` with SQLSTATE `0A000` and returns
   `ErrSOTAWireUnsupported`.
4. Sends `AuthenticationOk` (`'R'`, BE len `8`, BE `0`), `ParameterStatus`
   (`'S'`, `"_vibedb_wire"`, ack value `"pgv3"` / `"vbp"` / `"vzw1"`), and
   `ReadyForQuery` (`'Z'`, BE len `5`, `'I'`), then enters
   `HandlePipelinedOrVBP`.

### Stream loop framing

- **`SOTAWireModeVBP` (`serveVBPLoop`):** Each `VBPW` frame on the TCP stream
  is preceded by a **4-byte little-endian `frameLen`** excluding the prefix.
  `frameLen == 0` closes the loop cleanly. Otherwise
  `12 <= frameLen <= maxFrame` (default `maxMessageBody` = `16 MiB`), else
  `ErrSOTAWireFrameLimit`. When `RequireCRC32C` is true, `frame[5]` must have
  `VBPFlagCRC32C` set (else `ErrSOTAWireCRCRequired`). Requests with
  `VBPFlagStateless == 0` lazily initialize separate `reqSess` and `respSess`
  `VBPSession` instances on the connection. Responses are length-prefixed with
  the same 4-byte LE prefix and written in a single `Write`.
- **`SOTAWireModePGv3` (`servePGv3PipelineLoop`):** Buffers standard PG v3
  messages up to `maxFrame` (default `16 MiB`). Waits for a `Sync` (`'S'`),
  `Flush` (`'H'`), or `Terminate` (`'X'`, length 4) boundary before calling
  `ExecutePipelinedBatchInto` and writes each batch reply in a single `Write`.

## `VBPW`: binary batch pipeline

Implemented in [`pgwire/sota_vbp_wire.go`](../../pgwire/sota_vbp_wire.go).
Encodes a batch of `QueryCount` pipelined calls or results in columnar layout,
with optional connection-scoped ring dictionary and temporal column anchors.
All multi-byte fixed-width integers are **little-endian**. Variable-length
integers use standard unsigned LEB128 (`binary.AppendUvarint` /
`binary.Uvarint`).

### Frame layout

The raw `VBPW` frame (inside the 4-byte LE stream length prefix when carried
by `serveVBPLoop`) is:

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VBPW"` (`0x56 0x42 0x50 0x57`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Header flags (`VBPFlag*`) |
| 6 | 2 | `uint16` | `colCount` (`0..256`) |
| 8 | 2 | `uint16` | `epoch` (pre-frame rolling 16-bit digest; initial value `0xA55A`) |
| 10 | 2 | `uint16` | `queryCount` (`0..65535`) |
| 12 | 0 or 4 | `uint32` | Optional `stmtID`, present iff `VBPFlagHasStmtID` (`1<<7`) is set |
| 12/16 | var | bytes | Request or response body |
| end-4 | 0 or 4 | `uint32` | Optional Castagnoli CRC32C over `[0 .. end-4)`, present iff `VBPFlagCRC32C` (`1<<0`) is set |

### Header flags

| Bit | Constant | Value | Meaning |
| --- | --- | --- | --- |
| 0 | `VBPFlagCRC32C` | `0x01` | Trailing 4-byte LE Castagnoli CRC32C covers header + optional `stmtID` + body |
| 1 | `VBPFlagAllOK` | `0x02` | Response has zero per-query errors; error section omitted |
| 2 | `VBPFlagAll1Row` | `0x04` | Every non-error query returned 1 row; row-count vector omitted |
| 3 | `VBPFlagAll0Row` | `0x08` | Every non-error query returned 0 rows; row-count vector omitted |
| 4 | `VBPFlagIsResp` | `0x10` | `0` for request, `1` for response |
| 5 | `VBPFlagStateless` | `0x20` | No `VBPSession` state used; invalid combined with `VBPFlagReset` |
| 6 | `VBPFlagReset` | `0x40` | Resets `VBPSession` to initial state; header `epoch` must equal `0xA55A` |
| 7 | `VBPFlagHasStmtID` | `0x80` | 4-byte LE `stmtID` follows offset 12 |

Validation rules in `openVBPFrame` and decoders:
- `expectResp != (flags&VBPFlagIsResp != 0)` returns `ErrVBPCorrupt`.
- `VBPFlagStateless | VBPFlagReset` returns `ErrVBPCorrupt`.
- `VBPFlagAll0Row | VBPFlagAll1Row` on a response returns `ErrVBPCorrupt`.
- Trailing unconsumed body bytes return `ErrVBPCorrupt`.

### Bounds and limits

| Constant | Value | Enforcement |
| --- | --- | --- |
| `vbpMaxCols` | `256` | `colCount > 256` returns `ErrVBPLimit` |
| `vbpMaxQueries` | `65,535` | `queryCount > 65535` returns `ErrVBPLimit` |
| `vbpMaxTotalValues` | `1,048,576` (`1<<20`) | `totalRows > 1<<20` or `colCount * totalRows > 1<<20` returns `ErrVBPLimit` |
| `vbpMaxErrorBytes` | `4,096` | Each error `Code` and `Message` byte length |
| `vbpRingCap` | `1,024` | FIFO dictionary ring slots (power of two) |
| `vbpHashCap` | `2,048` | Open-addressing hash table over live ring slots |
| `vbpArenaCap` | `128 KiB` | Ring byte arena capacity |
| `vbpAnchorSlotBytes` | `256` | Inline per-column fallback bytes anchor buffer |
| `vbpMaxDictVal` | `4,096` | Max byte length of a ring-cached or `RingMix` miss value |
| `vbpMaxDictEntries` | `256` | Max entries in stateless `BytesDict` |
| `vbpMaxPalette` | `256` | Max ring slot references in `BytesRingPalette` |

### Request and response bodies

- **Request body:** `colCount` encoded columns, each with `total = queryCount`
  values.
- **Response body:**
  1. If `VBPFlagAllOK == 0`: `errCount` (uvarint, `1..queryCount`), followed by
     `errCount` sparse records sorted strictly by `QueryIndex`:
     `idxDelta` (uvarint; `idx = prevNext + idxDelta`, `prevNext = idx + 1`),
     `codeLen` (uvarint) + `code` bytes, `msgLen` (uvarint) + `msg` bytes.
     `okCount = queryCount - errCount`.
  2. If neither `VBPFlagAll0Row` nor `VBPFlagAll1Row` is set: `okCount` row
     counts encoded with `encodeVBPStatelessU64` (leading integer encoding tag
     byte + body, no anchor state). `totalRows = sum(rowCounts)`.
  3. `colCount` encoded columns, each with `total = totalRows` values.

### Column framing

Each column begins with a 2-byte header:

| Offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 1 | `VBPColKind`: `1` = `int64`, `2` = `uint64`, `3` = `bytes` |
| 1 | 1 | `nullFlag`: `0` (no nulls) or `1` (bitmap follows); `> 1` is `ErrVBPCorrupt` |

When `nullFlag == 1`, a `ceil(total / 8)`-byte LSB-first bitmap follows where
bit `1` marks SQL NULL. Unused high bits in the final byte must be zero
(`ErrVBPCorrupt`). If `nonNull = total - popcount(nulls)` is `0`, no encoding
tag or payload bytes follow. Otherwise a 1-byte encoding tag precedes the
encoding body for the `nonNull` non-null values.

### Integer encodings (`VBPColInt64`, `VBPColUint64`)

Bit-packed arrays write `bw` bits per value LSB-first across
`ceil(count * bw / 8)` bytes, with byte-aligned LE loops for `bw` in
`{8, 16, 32, 64}` and `bw <= 64`.

| Tag | Name | Mode | Body after tag |
| --- | --- | --- | --- |
| `0x00` | `vbpEncIntSameAnchor` | Stateful | Empty; repeats `anchor.intVal` |
| `0x01` | `vbpEncIntAnchorConstStep` | Stateful | Empty; `cur = anchor.intVal`, `cur += anchor.intStep` per value |
| `0x02` | `vbpEncIntAnchorFOR` | Stateful | `zzMin` (uvarint, zigzag `int64` `aMin`), `bw` (u8), packed `nonNull` deltas (`vals[i] = anchor.intVal + uint64(aMin) + d[i]`) |
| `0x03` | `vbpEncIntConst` | Both | `value` (uvarint) |
| `0x04` | `vbpEncIntFOR` | Both | `minVal` (uvarint), `bw` (u8), packed `nonNull` deltas (`vals[i] = minVal + d[i]`) |
| `0x05` | `vbpEncIntDelta` | Both | `first` (u64 LE), `baseStep` (u64 LE), `bw` (u8), packed `nonNull - 1` step deltas (`cur += baseStep + d[i]`) |
| `0x06` | `vbpEncIntRaw64` | Both | `nonNull` little-endian `uint64` values |

### Bytes encodings (`VBPColBytes`)

| Tag | Name | Mode | Body after tag |
| --- | --- | --- | --- |
| `0x10` | `vbpEncBytesSameAnchor` | Stateful | Empty; repeats column's anchored byte slice |
| `0x11` | `vbpEncBytesRingConst` | Stateful | `ringID` (uvarint, `< 1024`) |
| `0x12` | `vbpEncBytesRingPalette` | Stateful | `palCount` (uvarint, `1..256`), `palCount` `ringID` uvarints (`< 1024`), `codeBW` (u8), packed `nonNull` palette indices |
| `0x13` | `vbpEncBytesRingMix` | Stateful | `missBitmap` (`ceil(nonNull/8)` bytes, LSB-first, `1` = miss, unused tail bits `0`), `missCount` uvarint-length-prefixed miss values (each `<= 4096` bytes; non-empty misses insert into the FIFO ring in order), `hitBW` (u8), packed `hitCount = nonNull - missCount` ring slot IDs |
| `0x14` | `vbpEncBytesConst` | Stateless | `len` (uvarint) + bytes |
| `0x15` | `vbpEncBytesDict` | Stateless | `dictCount` (uvarint, `1..256`), `dictCount` uvarint-length-prefixed entries, `codeBW` (u8), packed `nonNull` dictionary indices |
| `0x16` | `vbpEncBytesRLE` | Stateless | `runs` (uvarint, `1..nonNull`), then `runs` records of `(runLenMinus1 uvarint, len uvarint, bytes)` |
| `0x17` | `vbpEncBytesRaw` | Both | `nonNull` uvarint-length-prefixed byte slices |

### Stateful epoch and atomic commit

- `VBPSession` initializes `epoch = 0xA55A`, empty FIFO ring (1,024 slots,
  128 KiB byte arena), and empty per-column anchors.
- When `ringInsert` appends a non-empty miss value, if `writePos + len > 128 KiB`
  the write cursor wraps to offset `0` and advances `streamPos` by the skipped
  tail bytes; oldest slots are evicted until `count < 1024` and
  `end - tail.start <= 128 KiB`.
- Every ring insertion mixes `(epoch, slotIdx, vbpFastHashBytes(val), len)` into
  `epoch` (`vbpMixEpoch`). Every decoded column mixes its updated temporal
  anchor (last integer + last step, or last bytes hash + length) into `epoch`
  (`vbpMixAnchorEpoch`).
- During decode, ring insertions and anchor updates are staged in `VBPScratch`
  (`simSlots`, `pendingMiss`, `pendingAnch`). Live `VBPSession` state is
  mutated only in `commitVBPSession` after CRC32C, epoch, bounds, and
  trailing-byte checks all succeed.
- Epoch mismatch, missing session on a stateful frame, non-`0xA55A` epoch with
  `VBPFlagReset`, or referencing an evicted/uninitialized slot or anchor
  returns `ErrVBPDesync`.

## `VZW1`: passthrough tunnel

Implemented in
[`pgwire/sota_vzw1_edge_tunnel.go`](../../pgwire/sota_vzw1_edge_tunnel.go).
Carries already-encoded column chunks verbatim alongside raw PostgreSQL v3
control/protocol bytes, bounded by a global and per-connection memory budget.
All integers are **little-endian**.

### Frame layout

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VZW1"` (`0x56 0x5A 0x57 0x31`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | `VZW1FrameType` (`1..4`) |
| 6 | 2 | `uint16` | `colCount` (`0..4096`; `0` for simple frames) |
| 8 | 4 | `uint32` | `rows` (`0` for simple frames) |
| 12 | 4 | `uint32` | `seq` (monotonically incremented per direction starting at `1` in `VZW1EdgeProxy`) |
| 16 | 4 | `uint32` | `payloadLen` (`<= 16 MiB`) |
| 20 | 4 | `uint32` | `headerCRC`: Castagnoli CRC32C over bytes `[0..19]` |
| 24 | 8 | `uint64` | `dictID` (shared `storeio.VPKTableDict` ID, `0` when unused) |
| 32 | `payloadLen` | bytes | Frame payload (directory + chunks for `DataPassthrough`) |
| `32+payloadLen` | 4 | `uint32` | `bodyCRC`: Castagnoli CRC32C over bytes `[0 .. 32+payloadLen)` |

### Frame types (`VZW1FrameType`)

| Value | Constant | Payload |
| ---: | --- | --- |
| 1 | `VZW1FrameDataPassthrough` | `colCount` 12-byte directory entries followed immediately by concatenated raw chunk bytes |
| 2 | `VZW1FrameDictInstall` | Serialized `storeio.VPKTableDict`, validated via `storeio.UnmarshalVPKTableDict` |
| 3 | `VZW1FramePGWireRaw` | Raw PostgreSQL v3 bytes forwarded verbatim |
| 4 | `VZW1FrameEndOfStream` | Empty payload marking clean half-close |

### Chunk directory entry (`VZW1FrameDataPassthrough`)

Each entry is 12 bytes (`vzw1DirLen`):

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 1 | `uint8` | `VZW1ChunkKind` |
| 1 | 1 | `uint8` | `Encoding` (codec sub-tag) |
| 2 | 1 | `uint8` | `BitWidth` |
| 3 | 1 | `uint8` | `Flags` |
| 4 | 4 | `uint32` | `dataLen` (byte length of chunk data) |
| 8 | 4 | `uint32` | `nonNull` (count of non-null rows) |

`VZW1ChunkKind` values:

| Value | Constant | Notes |
| ---: | --- | --- |
| 1 | `VZW1ChunkInt64` | Decoded by `VZW1EdgeProxy` via `storeio.DecodeCascadeInt64Into` |
| 2 | `VZW1ChunkFloat64` | Decoded by `VZW1EdgeProxy` via `storeio.DecodeCascadeFloat64Into` |
| 3 | `VZW1ChunkBool` | Framed verbatim; not decoded by `VZW1EdgeProxy` |
| 4 | `VZW1ChunkString` | Decoded by `VZW1EdgeProxy` via `storeio.DecodeCascadeBytesViewInto` |
| 5 | `VZW1ChunkVPC2` | Raw `storeio.EncodeCascade*` frame; framed verbatim, not decoded by `VZW1EdgeProxy` |
| 6 | `VZW1ChunkVPK2Raw` | Raw `VPK1View.RawColumnChunk` bytes; framed verbatim, not decoded by `VZW1EdgeProxy` |

In `VZW1EdgeProxy.decodeVZW1PassthroughToPGDataRows`, any chunk kind other
than `Int64` (1), `Float64` (2), or `String` (4) fails with `ErrVZW1Corrupt`.

### Bounds, memory budget, and error rules

- `vzw1MaxFramePayload` = `16 MiB`; `vzw1MaxCols` = `4,096`.
- `ReadVZW1FrameInto` verifies magic, version, `headerCRC`, and
  `payloadLen <= 16 MiB` before growing `dstBuf` or reading the payload.
  Growth reserves `total - cap(dstBuf)` bytes against `VZW1ConnBudget`
  (enforcing both `DefaultMaxConnMemBytes = 64 KiB` per connection and the
  global `WireMemBudget` ceiling, returning `ErrVZW1BudgetExceeded` on breach).
- `OpenVZW1FrameInto` verifies `ft` in `[1..4]`, `headerCRC`, `colCount`,
  `payloadLen`, exact buffer sufficiency (`ErrVZW1Truncated`), `bodyCRC`
  (`ErrVZW1Corrupt`), and that summed directory `dataLen` values equal
  `payloadLen - colCount*12` with no gap or trailing bytes (`ErrVZW1Corrupt`).
- `VZW1EdgeProxy` enforces strict sequential `seq` starting at `1`
  (`ErrVZW1Sequence`), and rejects a `DataPassthrough` frame with nonzero
  `dictID` absent from `VZW1SharedDictCache` (`ErrVZW1DictMissing`).
- `EncodeVZW1PassthroughInto` and `EncodeVZW1SimpleFrameInto` return
  `ErrVZW1BufferTooSmall` instead of reallocating when `dst` lacks capacity.

## `VTR1`: pre-rendered PostgreSQL v3 `DataRow` emitter

Implemented in
[`pgwire/sota_vtr1_fragment_emitter.go`](../../pgwire/sota_vtr1_fragment_emitter.go).
`VTR1` is an in-process wire emitter, not a distinct network frame header: its
output is standard PostgreSQL v3 `DataRow` messages (`'D'`, BE `int32`
`msgLen`, BE `uint16` `colCount`, followed by `colCount` field slices of
`[4B BE len][bytes]` with `0xffffffff` = `-1` for SQL NULL).

### Fragment slab and memory cap

- `VTR1DictFragments` stores pre-framed `[4B BE len][payload]` slices once per
  dictionary code in a flat byte slice (`slab`) indexed by a `[]uint32` offset
  table (`len = dictLen + 1`).
- Default cap: `VTR1DefaultMaxMemBytes` = `1 MiB`. Passing `<= 0` to `Reset`
  selects `1 MiB`.
- Accounted bytes (`memBytes`) equal `(dictLen + 1) * 4 + len(slab)`.
- If a dictionary build would exceed `maxMemBytes` (or `len(slab)` would exceed
  `math.MaxUint32`), `evict()` clears the slab, sets `evicted = true`, and
  returns `nil` so callers fall back transparently to direct field formatting
  with identical wire bytes.
- Individual entries exceeding `math.MaxInt32` bytes fail with
  `ErrVTR1RowTooLarge`.
- `VTR1NullCode` = `0xffffffff` (`math.MaxUint32`) marks SQL NULL in
  dictionary code arrays.

### Supported column kinds (`VTR1ColumnKind`)

| Kind | Encoding |
| --- | --- |
| `VTR1ColDictText` | Dictionary codes over flat `(DictData, DictOffsets)` or cached `VTR1DictFragments` |
| `VTR1ColDictInt64` | Dictionary codes over `[]int64`; text decimal or 8-byte BE binary |
| `VTR1ColDictFloat64` | Dictionary codes over `[]float64`; `appendFloat8Text` text or 8-byte BE IEEE-754 binary |
| `VTR1ColDictBool` | Dictionary codes over `[]bool`; text `'t'`/`'f'` or 1-byte binary `0x01`/`0x00` |
| `VTR1ColInt64` | Direct `[]int64`; text decimal or 8-byte BE binary |
| `VTR1ColFloat64` | Direct `[]float64`; `appendFloat8Text` text or 8-byte BE IEEE-754 binary |
| `VTR1ColBool` | Direct `[]bool`; text `'t'`/`'f'` or 1-byte binary `0x01`/`0x00` |

### Bounds and emission rules

- `len(cols) > 65,535` or `rowCount < 0` returns `ErrVTR1InvalidInput`.
- Optional `Nulls` slice must be empty or have length `>= rowCount`; any nonzero
  byte encodes SQL NULL (`0xffffffff`).
- Out-of-range dictionary code (`code >= dictLen` and `code != VTR1NullCode`)
  returns `ErrVTR1InvalidInput` and rolls back the partial frame (`dst[:start]`).
- Any `DataRow` whose `msgLen` (excluding the `'D'` tag) exceeds
  `math.MaxInt32` fails with `ErrVTR1RowTooLarge`.
- `VTR1EmitRowRepeatInto` and `VTR1EmitRLERunsInto` emit each unique row once
  and replicate it via doubling `copy()`.

## `PGCOPY`: PostgreSQL binary `COPY` framing

Implemented in [`pgwire/copy_binary.go`](../../pgwire/copy_binary.go) and
dispatched from [`pgwire/copy.go`](../../pgwire/copy.go) when `FORMAT BINARY`
or `BINARY` is specified. All integers are **big-endian**.

### Stream layout

| Section | Bytes | Encoding |
| --- | --- | --- |
| Signature | 11 | `"PGCOPY\n\xff\r\n\x00"` (`50 47 43 4f 50 59 0a ff 0d 0a 00`) |
| Flags | 4 | `uint32` BE; must equal `0` (any nonzero bit rejected with SQLSTATE `0A000`) |
| Header extension length | 4 | `uint32` BE; must equal `0` (any nonzero length rejected with SQLSTATE `0A000`) |
| Tuples (repeated) | var | `int16` BE `fieldCount` (`>= 0`, must equal column count), then `fieldCount` fields of `(int32 BE len, [len]byte)` where `len == -1` encodes SQL NULL |
| Trailer | 2 | `int16` BE `-1` (`0xff 0xff`) |

Fixed header length (`copyBinaryHeaderLen`): `19` bytes (`11 + 4 + 4`).

### Type encodings

Binary field encodings follow PostgreSQL network byte order. `pgEpochDays` =
`10957` (days from `1970-01-01` to `2000-01-01`).

| Kind | SQL types | Wire length | Encoding and validation |
| --- | --- | ---: | --- |
| `copyBinInt2` | `SMALLINT`, `INT2`, `SMALLSERIAL`, `SERIAL2` | 2 | Two's-complement `int16` BE |
| `copyBinInt4` | `INTEGER`, `INT`, `INT4`, `SERIAL`, `SERIAL4` | 4 | Two's-complement `int32` BE |
| `copyBinInt8` | `BIGINT`, `INT8`, `BIGSERIAL`, `SERIAL8` | 8 | Two's-complement `int64` BE |
| `copyBinFloat4` | `REAL`, `FLOAT4` | 4 | IEEE-754 `float32` BE; NaN/Inf rejected on import (SQLSTATE `22003`) |
| `copyBinFloat8` | `DOUBLE PRECISION`, `DOUBLE`, `FLOAT`, `FLOAT8` | 8 | IEEE-754 `float64` BE; NaN/Inf rejected on import (SQLSTATE `22003`) |
| `copyBinFloatAny` | Untyped numeric metadata | 4 or 8 | Accepts either `float32` or `float64` BE on import; writes 8-byte `float64` on export |
| `copyBinBool` | `BOOLEAN`, `BOOL` | 1 | `0x00` (false) or `0x01` (true); `> 1` rejected (SQLSTATE `22P04`) |
| `copyBinBytea` | `BYTEA` | var | Raw bytes (decoded from `\x` hex on export if hex-formatted) |
| `copyBinUUID` | `UUID` | 16 | Raw 16-byte UUID |
| `copyBinDate` | `DATE` | 4 | `int32` BE days since `2000-01-01`; `MinInt32`/`MaxInt32` (infinity) rejected with `22003` |
| `copyBinTimestamp` | `TIMESTAMP [WITHOUT TIME ZONE]` | 8 | `int64` BE microseconds since `2000-01-01 00:00:00`; `MinInt64`/`MaxInt64` rejected with `22003` |
| `copyBinTimestamptz` | `TIMESTAMPTZ`, `TIMESTAMP WITH TIME ZONE` | 8 | `int64` BE microseconds since `2000-01-01 00:00:00 UTC`; `MinInt64`/`MaxInt64` rejected with `22003` |
| `copyBinJSON` | `JSON` | var | UTF-8 JSON bytes validated by `vibejson.Validate` |
| `copyBinJSONB` | `JSONB` | `1 + N` | Leading version byte `1` (`copyBinaryJSONBVer`), followed by UTF-8 JSON bytes validated by `vibejson.Validate` |
| `copyBinText` | Fallback | var | Raw UTF-8 text bytes |

### Decoder failure rules (`copyBinaryDecoder`)

- Incomplete header, tuple, or missing `-1` trailer at EOF returns SQLSTATE
  `22P04` (`bad_copy_file_format`).
- Unrecognized signature, wrong `fieldCount`, `fieldLength < -1`, data after
  the `-1` trailer, wrong fixed-type length, invalid boolean byte, or JSONB
  version byte `!= 1` returns SQLSTATE `22P04`.
- Nonzero `flags` or nonzero `extLen` returns SQLSTATE `0A000`
  (`feature_not_supported`).
- Invalid JSON/JSONB payload returns SQLSTATE `22P02`
  (`invalid_text_representation`).
- Non-finite float or infinite/out-of-range binary date/timestamp returns
  SQLSTATE `22003` (`numeric_value_out_of_range`).

## Source map

| Topic | Source |
| --- | --- |
| Handshake and upgrade (`pgwire.Server`) | [`pgwire/server.go`](../../pgwire/server.go), [`pgwire/session_auth.go`](../../pgwire/session_auth.go), [`pgwire/proto.go`](../../pgwire/proto.go), [`pgwire/pgerror.go`](../../pgwire/pgerror.go) |
| Standalone negotiation and framing loops | [`pgwire/session_sota_wire.go`](../../pgwire/session_sota_wire.go) |
| `VBPW` codec and session ring | [`pgwire/sota_vbp_wire.go`](../../pgwire/sota_vbp_wire.go) |
| `VZW1` tunnel, budget, and edge proxy | [`pgwire/sota_vzw1_edge_tunnel.go`](../../pgwire/sota_vzw1_edge_tunnel.go) |
| `VTR1` fragment slab and `DataRow` emitter | [`pgwire/sota_vtr1_fragment_emitter.go`](../../pgwire/sota_vtr1_fragment_emitter.go) |
| `PGCOPY` binary codec and typed binders | [`pgwire/copy_binary.go`](../../pgwire/copy_binary.go), [`pgwire/copy.go`](../../pgwire/copy.go), [`pgwire/typed_params.go`](../../pgwire/typed_params.go) |
