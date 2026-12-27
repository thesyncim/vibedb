# Chapter 4: Client Wire Protocols, Binary COPY, and Direct Columnar Streaming

[Documentation](../README.md) / [Internals and Formats](README.md)

This chapter specifies the exact bytes that cross a VibeDB client socket in
every supported wire mode: the PostgreSQL v3 frontend/backend protocol
(including TLS, SCRAM-SHA-256, simple and extended query state machines,
pipelining, cancellation, and error/notice fields), `PGCOPY` binary and text/CSV
`COPY` framing, the compact `VDB1` binary wire protocol, direct
columnar-to-`DataRow` writers (`CWPT`, `CSBA`, `CSB2`, `VRS1`, `UCT1`,
`LateMatDataRowWriter`), the optional `_vibedb_wire` negotiated extensions
(`VBPW`, `VZW1`, and standalone `VWF1`), and a concise summary of the native
`VD` SQL TCP wire protocol (version 1). For protocol selection guidance, see
[Choose a protocol](../reference/protocols.md). For the full native `VD`
specification, see [Native SQL wire format](../reference/native-wire.md). For
internal cluster and storage container layouts referenced below, see
[Storage leaves](storage-leaves.md) and
[Distributed exchange](distributed-and-replication.md).

All offsets are zero-based. Byte ranges are half-open `[start, end)`.
**CRC32C** always refers to the reflected Castagnoli polynomial
(`crc32.Castagnoli`, shared via `internal/crc32c.Table` and
`storeio.PageChecksum`), stored as an unsigned 32-bit integer in the enclosing
frame's endianness.

| Protocol / Writer | Magic (ASCII / hex) | Endianness | Live Wiring Status |
| --- | --- | --- | --- |
| PostgreSQL v3 (`pgwire.Server`) | Untagged startup (`196608` = `0x00030000`) | Big-endian | **Live-wired** production client listener |
| `PGCOPY` binary & text/CSV `COPY` | `"PGCOPY\n\xff\r\n\x00"` (`50 47 43 4f 50 59 0a ff 0d 0a 00`) | Big-endian | **Live-wired** via `executeCopy` and optional `BackendCopyDirectExporter` |
| `VDB1` compact binary wire | `"VDB1\x00\x01\x00\x00"` (`56 44 42 31 00 01 00 00`) | Big-endian | **Live-wired** via `peekBinaryWireMagic` in `pgwire/session.go` and `pgwire/reactor.go` (`Trust` only, no `RequireTLS`); benchmark caller in `bench/pgcompare/workload.go` |
| `CWPT` passthrough writer | `"CWPT"` (`0x43 0x57 0x50 0x54`) | Little-endian | **Live-wired** via `BackendRows.SetCWPTStream` (called from `gateway/pgwire_query.go`) |
| `CSBA` adaptive envelope + `CSB2` | `"CSBA"` (`0x43 0x53 0x42 0x41`) wrapping `"CSB2"` (`0x43 0x53 0x42 0x32`) | Little-endian | **Live-wired** inside `BackendRows.SetCWPTStream` / `CWPTDataRowWriter.beginCSBA` |
| `VRS1` direct PGv3 writer | In-memory `VRS1` stripe -> PGv3 `'D'` | Big-endian output | **Live-wired** via `BackendDirectPGv3Writer` (`*postgresStatement` in `gateway/pgwire_direct.go`) |
| `ColwireDataRowWriter` | Internal `colwire.Decoder` -> PGv3 `'D'` | Big-endian output | **Live-wired** in `pgwire/row_encoder.go` and `pgwire/backend.go` |
| `BlitBinaryDataRowsInto` | Columnar stripes -> PGv3 `'D'` | Big-endian output | Helper in `pgwire/binary_blit.go`; called by `pgwire/pipeline_batch.go` and `pgwire/row_encoder.go` |
| `UCT1` wire writer | `"UCT1"` (`0x55 0x43 0x54 0x31`) | Little-endian | **Library/test only** — no callers of `EncodeUCT1BatchInto` or `AppendColumnarFrame` outside `pgwire/` and `internal/colwire/` tests |
| `LateMatDataRowWriter` | `durable.Table.ExecuteLateMat` -> PGv3 `'D'` | Big-endian output | **Library/test only** — no callers outside `pgwire/latemat_direct_test.go` |
| `_vibedb_wire=vbp` (`VBPW`) | `"VBPW"` (`0x56 0x42 0x50 0x57`) | Little-endian | **Hook only — no external production registration** (`VBPExec`, `VBPExecFactory`, and `ServeSOTAWireConn` have zero callers in `cmd/` or `gateway/`) |
| `_vibedb_wire=vzw1` (`VZW1`) | `"VZW1"` (`0x56 0x5a 0x57 0x31`) | Little-endian | **Hook only — no external production registration** (`VZW1Handler` has zero callers in `cmd/` or `gateway/`) |
| `VWF1` unified wire frame | `"VWF1"` (`0x56 0x57 0x46 0x31`) | Little-endian | **Library/test only** — zero non-test callers import `internal/wire` |
| Native SQL TCP wire v1 (`VD`) | `"VD\x01"` (`0x56 0x44 0x01`) | Little-endian (`CancelJob` u64 BE) | **Live-wired** via `ServeRemote` in `remote_wire.go` (see [native-wire.md](../reference/native-wire.md)) |

---

## Contents

- [4.1 Protocol Dispatch and Connection Startup](#41-protocol-dispatch-and-connection-startup)
- [4.2 PostgreSQL v3 Frontend/Backend Protocol](#42-postgresql-v3-frontendbackend-protocol)
- [4.3 Error and Notice Response Fields and SQLSTATE Mapping](#43-error-and-notice-response-fields-and-sqlstate-mapping)
- [4.4 `PGCOPY`: Binary and Text/CSV `COPY` Framing](#44-pgcopy-binary-and-textcsv-copy-framing)
- [4.5 `VDB1`: Compact Native Binary Wire Protocol](#45-vdb1-compact-native-binary-wire-protocol)
- [4.6 Direct Columnar-to-`DataRow` Wire Writers](#46-direct-columnar-to-datarow-wire-writers)
- [4.7 Optional Negotiated Extensions (`_vibedb_wire`: `VBPW`, `VZW1`, and `VWF1`)](#47-optional-negotiated-extensions-_vibedb_wire-vbpw-vzw1-and-vwf1)
- [4.8 Native SQL TCP Wire v1 (`VD`)](#48-native-sql-tcp-wire-v1-vd)
- [4.9 Hard Limits, Memory Budgets, and Failure Modes](#49-hard-limits-memory-budgets-and-failure-modes)
- [4.10 Source Map](#410-source-map)

---

## 4.1 Protocol Dispatch and Connection Startup

Every accepted connection on `pgwire.Server` (`Serve` or `ServeConn` in
[`pgwire/server.go`](../../pgwire/server.go)) is owned by one goroutine for
startup. Before reading an untagged PostgreSQL startup packet, the server
configures TCP keepalive (`KeepAliveIdle = 15s`, `KeepAliveInterval = 15s`,
`KeepAliveCount = 9`) and peeks the first bytes for `VDB1` magic:

```text
TCP / Unix Accept
        │
        ▼
  admitConnection (MaxConnections + cancelRequestSlots=8 cushion)
        │
        ▼
  peekBinaryWireMagic()
   ├── matches "VDB1\x00\x01\x00\x00" ──► binaryStartup() ──► reactor handoff or binaryLoop()
   └── otherwise ──► startup() (PostgreSQL v3)
                        ├── SSLRequest (80877103) / GSSENCRequest (80877104)
                        ├── CancelRequest (80877102) ──► signal session, close (no reply)
                        └── StartupMessage (196608 = 3<<16|0)
                                 │
                                 ▼
                           negotiate()
                            ├── reserveConnMem (SessionBaseBytes = 256 KiB)
                            ├── parse NUL-terminated (name, value) pairs + _vibedb_wire
                            ├── register(s) (assign PID + secret before auth!)
                            ├── opts.Auth.authenticate (Trust or SCRAM-SHA-256)
                            ├── backend.NewSession + limits + catalog defaults + role admission
                            ├── flush: AuthenticationOk ('R'), ParameterStatus ('S'),
                            │          BackendKeyData ('K'), ReadyForQuery ('Z')
                            └── if _vibedb_wire != "": serveSOTAWireUpgrade()
                                else: reactor handoff or loop()
```

### Pre-startup admission and defaults

`pgwire.NewServerWithBackend` validates `Options.Auth` (explicit `Trust()` or
`SCRAM(...)` is required; `nil` is rejected) and normalizes zero-valued
resource fields:

| Option | Default | Notes |
| --- | --- | --- |
| `MaxConnections` | `DefaultMaxConnections = 128` | `UnlimitedConnections = -1` disables; pre-startup admission adds `cancelRequestSlots = 8` |
| `ReadTimeout` | `DefaultReadTimeout = 10s` | Bounds startup packet, TLS handshake, and each auth reply |
| `WriteTimeout` | `DefaultWriteTimeout = 30s` | Bounds socket writes |
| `MessageReadTimeout` | `DefaultMessageReadTimeout = 5m` | Bounds body transfer of one tagged message and waits inside `COPY FROM STDIN` |
| `MaxResultRows` / `MaxResultBytes` | `UnlimitedResults = -1` | Optional per-statement result caps |
| `MaxIntermediateBytes` | `query.DefaultIntermediateBytes` | Bounds derived tables, CTEs, and subplans |
| `IdleSessionTimeout` | `0` (disabled) | Terminates idle non-tx session with `FATAL` `57P05` |
| `IdleInTransactionSessionTimeout` | `0` (disabled) | Rolls back and terminates with `FATAL` `25P03` |
| `StatementTimeout` | `0` (disabled) | Cancels running statement with `57014` |

### Startup packet layout (untagged)

Unlike post-startup messages, the startup packet has no 1-byte tag:

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | `int32` BE | Packet length including itself (`8 <= len <= 10000` = `maxStartupPacket`) |
| 4 | 4 | `int32` BE | Protocol version (`196608` = `3.0`) or request code |
| 8 | `len-8` | bytes | Request-specific body |

Request codes defined in [`pgwire/proto.go`](../../pgwire/proto.go):

| Code (decimal) | Constant | Body | Server Action |
| ---: | --- | --- | --- |
| `196608` (`3<<16\|0`) | `protocolVersion30` | NUL-terminated `(key, value)` pairs ending with `0x00` | Rejected with `28000` if `RequireTLS && !tlsActive`; enters `negotiate` |
| `80877102` | `codeCancelRequest` | `int32` BE `pid`, `int32` BE `secret` (8 bytes total) | Ignored without reply if `RequireTLS && !tlsActive`; otherwise calls `cancelRequest(pid, secret)` and closes with **no reply** |
| `80877103` | `codeSSLRequest` | Empty (packet len must be 8) | At most once before TLS (else `08P01`). If `TLSConfig != nil` and `s.r.br.Buffered() == 0`, writes single byte `'S'` and runs TLS handshake under `ReadTimeout`; else writes `'N'` |
| `80877104` | `codeGSSENCRequest` | Empty (packet len must be 8) | At most once before TLS (else `08P01`). Always replies single byte `'N'` |
| Any other | — | — | `FATAL` `ErrorResponse` with SQLSTATE `0A000` |

Pipelining a TLS `ClientHello` behind `SSLRequest` fails with `08P01` because
`s.r.br.Buffered()` must be zero before swapping the transport wrapper.

### Startup parameters and `_vibedb_wire`

`startupParameter` in [`pgwire/session_auth.go`](../../pgwire/session_auth.go)
enforces valid UTF-8 on every name and value (`22021` on invalid UTF-8):

- `user`: required (non-empty, else `FATAL` `28000`).
- `database`: defaults to `user` when empty; if `Options.Database != ""`, must
  match exactly (`FATAL` `28000`).
- `options`: empty/whitespace accepted; non-empty rejected with `FATAL` `0A000`.
- `replication`: empty or `"false"` accepted; any other value rejected with
  `FATAL` `0A000`.
- `_vibedb_wire` (`SOTAWireParam`):
  - `""` or `"pgv3"` (`SOTAWirePGv3`): removes `_vibedb_wire` and stays on standard PostgreSQL v3.
  - `"vbp"` (`SOTAWireVBP`): requires `Options.VBPExec != nil || Options.VBPExecFactory != nil`, else `FATAL` `0A000`.
  - `"vzw1"` (`SOTAWireVZW1`): requires `Options.VZW1Handler != nil`, else `FATAL` `0A000`.
  - Any other value: `FATAL` `0A000`.
- All other parameters go through `resolveSettable` (same policy as `SET`);
  unrecognized or invalid parameters fail startup fatally.

### Authentication (`Trust` and `SCRAM-SHA-256`)

Session admission (`s.server.register(s)`) runs **before** authentication so
unauthenticated peers cannot trigger unbounded PBKDF2 work past
`MaxConnections`. The random backend cancellation key (`secret`) is created
before registration so concurrent cancel requests never race on `s.secret`.

Implemented in [`pgwire/scram.go`](../../pgwire/scram.go) (RFC 5802 / RFC 7677):

- **Offered mechanism:** `SCRAM-SHA-256` only (`authSASL = 10`,
  `authSASLContinue = 11`, `authSASLFinal = 12`). `SCRAM-SHA-256-PLUS`,
  `p=` channel-binding headers, mandatory `m=` extensions, and non-empty GS2
  authorization identities (`a=...`) are rejected fatally with `0A000`.
- **SASLprep:** Not implemented. `NewVerifier` rejects passwords containing
  bytes outside printable ASCII `[0x20, 0x7e]`.
- **Mock authentication:** Every attempt derives a deterministic per-user mock
  verifier (`defaultIterations = 4096`, `saltLength = 16`, `nonceLength = 18`
  raw bytes before base64) using a server-wide 32-byte random `mockSecret` so
  unknown usernames take the same PBKDF2 work and fail at the client proof with
  `28P01`.
- **Downgrade protection:** The client's `gs2Header` (`"n,,"` or `"y,,"`) is
  verified against the base64-encoded `c=` attribute in `client-final`.

```text
Client                                      Server (SCRAM-SHA-256)
  │──── StartupMessage (3.0, user=...) ──────►│
  │◄─── AuthenticationSASL ('R', 10,          │
  │       "SCRAM-SHA-256\0\0") ───────────────│
  │──── SASLInitialResponse ('p',             │
  │       "SCRAM-SHA-256\0", i32 len,         │
  │       "n,,n=,r=<cnonce>") ───────────────►│
  │◄─── AuthenticationSASLContinue ('R', 11,  │
  │       "r=<cnonce><snonce>,s=<b64>,i=4096")│
  │──── SASLResponse ('p',                    │
  │       "c=<b64(gs2)>,r=<nonce>,p=<proof>")►│
  │◄─── AuthenticationSASLFinal ('R', 12,     │
  │       "v=<b64(serverSig)>") ──────────────│
  │◄─── AuthenticationOk ('R', 0) ────────────│
  │◄─── ParameterStatus ('S') * N ────────────│
  │◄─── BackendKeyData ('K', pid, secret) ────│
  │◄─── ReadyForQuery ('Z', 'I') ─────────────│
```

`reportParameters` always emits `server_version = "16.0"`,
`server_version_num = "160000"`, `server_encoding = "UTF8"`,
`integer_datetimes = "on"`, `is_superuser = "off"`, `session_authorization`,
optional `_vibedb_wire` (when `"vbp"` or `"vzw1"`), and every reportable
parameter from `parameters`.

### Standalone `_vibedb_wire` entry point (`ServeSOTAWireConn`)

[`pgwire/session_wire.go`](../../pgwire/session_wire.go) provides an alternate
listener entry point (`ServeSOTAWireConn`) that skips catalog session setup and
`SCRAM`. It accepts `8 <= pktLen <= 65536` (`sotaWireMaxStartupBytes`), replies
`'N'` to `SSLRequest`/`GSSENCRequest`, runs optional `cfg.StartupParams`,
emits `AuthenticationOk` + `ParameterStatus("_vibedb_wire", ackVal)` +
`ReadyForQuery('I')`, and enters `HandlePipelinedOrVBP`. Note that
`ServeSOTAWireConn` has **no callers outside `pgwire/` tests**.

---

## 4.2 PostgreSQL v3 Frontend/Backend Protocol

All post-startup PostgreSQL v3 messages share one framing rule:

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 1 | `byte` | Message type tag (unique only within direction) |
| 1 | 4 | `int32` BE | Length of message **including these 4 bytes, excluding the tag** (`>= 4`) |
| 5 | `len-4` | bytes | Message body (`len-4 <= maxMessageBody = 16 MiB`) |

`reader.next` in [`pgwire/reader.go`](../../pgwire/reader.go) rejects
`length < 4` (`errBadLength`) and `length - 4 > max` (`errMessageTooLarge`)
before any allocation. It borrows complete coalesced frames directly from
`bufio.Reader` via `Peek` with zero copy, and caps its retained body buffer at
`retainedBuffer = 64 KiB` so one oversized message cannot pin megabytes on an
idle connection. Every `fields` cursor accessor latches on the first error;
`fields.count(elem)` rejects counts where `n < 0 || n > 32767 || n*elem > len(f.b)`.
`fields.end()` rejects any trailing unconsumed bytes.

`writer` in [`pgwire/writer.go`](../../pgwire/writer.go) frames backend
messages directly inside `out` (initial cap `4 KiB`, auto-flush watermark
`writeFlushThreshold = 64 KiB`). It patches the 4-byte length in place at
`end()`, latches the first socket error, and drops `out` after flush if
`cap(out) > retainedBuffer`.

### Frontend message tags (`pgwire/proto.go`, `pgwire/message.go`)

| Tag | Constant | Body Layout | Notes |
| :---: | --- | --- | --- |
| `'B'` | `msgBind` | `portal` (cstr), `stmt` (cstr), `paramFmtCnt` (i16), `paramFmts[]` (i16), `paramCnt` (i16), `params[]` (`i32 len` + bytes; `-1` = NULL), `resFmtCnt` (i16), `resFmts[]` (i16) | Max `name` len `256`; max `paramCnt` `32767`; format codes must be `0` or `1` |
| `'C'` | `msgClose` | `target` (`'S'` or `'P'`), `name` (cstr) | Any other `target` fails with `08P01` |
| `'D'` | `msgDescribe` | `target` (`'S'` or `'P'`), `name` (cstr) | Any other `target` fails with `08P01` |
| `'E'` | `msgExecute` | `portal` (cstr), `maxRows` (i32, `>= 0`; `0` = all rows) | Negative `maxRows` fails with `08P01` |
| `'F'` | `msgFunctionCall` | — | Refused with `0A000` (`errUnimplementedSubprotocol`) |
| `'H'` | `msgFlush` | Empty | Drains `directPending` if any, then flushes `writer.out` |
| `'P'` | `msgParse` | `name` (cstr), `query` (cstr), `oidCnt` (i16), `paramOIDs[]` (i32) | Named statements cannot be overwritten (`42P05`); unnamed can |
| `'Q'` | `msgQuery` | `query` (cstr) | Simple query; text format throughout |
| `'S'` | `msgSync` | Empty | Clears error-recovery state (`s.failed`); emits `ReadyForQuery` |
| `'X'` | `msgTerminate` | Empty | Cleanly terminates session |
| `'d'` | `msgCopyData` | Raw chunk bytes | Valid only inside `COPY FROM STDIN`; otherwise `0A000` |
| `'c'` | `msgCopyDone` | Empty | Valid only inside `COPY FROM STDIN`; otherwise `0A000` |
| `'f'` | `msgCopyFail` | `errMsg` (cstr) | Valid only inside `COPY FROM STDIN`; otherwise `0A000` |
| `'p'` | `msgPasswordOrSASL` | Raw auth reply bytes | Valid only during authentication (`nextAuthReply`) |

### Backend message tags (`pgwire/proto.go`, `pgwire/writer.go`)

| Tag | Constant | Body Layout |
| :---: | --- | --- |
| `'1'` | `msgParseComplete` | Empty (`len = 4`) |
| `'2'` | `msgBindComplete` | Empty (`len = 4`) |
| `'3'` | `msgCloseComplete` | Empty (`len = 4`) |
| `'A'` | `msgNotificationResponse` | `pid` (i32), `channel` (cstr), `payload` (cstr) |
| `'C'` | `msgCommandComplete` | `tag` (cstr, e.g. `"SELECT 5"`, `"INSERT 0 1"`, `"COPY 100"`) |
| `'D'` | `msgDataRow` | `colCnt` (i16), `colCnt` × (`i32 len` + bytes; `-1` = NULL) |
| `'E'` | `msgErrorResponse` | Field list `(code u8, value cstr)*`, terminator `0x00` (see Section 4.3) |
| `'G'` | `msgCopyInResponse` | `overallFmt` (u8: `0`/`1`), `colCnt` (i16), `colCnt` × `colFmt` (i16) |
| `'H'` | `msgCopyOutResponse` | `overallFmt` (u8: `0`/`1`), `colCnt` (i16), `colCnt` × `colFmt` (i16) |
| `'I'` | `msgEmptyQuery` | Empty (`len = 4`) |
| `'K'` | `msgBackendKeyData` | `pid` (i32), `secret` (i32) |
| `'N'` | `msgNoticeResponse` | Field list `'S'`, `'V'`, `'C'`, `'M'`, terminator `0x00` |
| `'R'` | `msgAuthentication` | `authCode` (i32: `0` OK, `3` cleartext, `10` SASL, `11` SASLCont, `12` SASLFinal) + payload |
| `'S'` | `msgParameterStatus` | `name` (cstr), `value` (cstr) |
| `'T'` | `msgRowDescription` | `colCnt` (i16), `colCnt` × (`name` cstr, `tableOID` i32, `attrNum` i16, `typeOID` i32, `typeLen` i16, `typeMod` i32, `format` i16) |
| `'Z'` | `msgReadyForQuery` | `txStatus` (u8: `'I'` idle, `'T'` in tx, `'E'` failed tx) |
| `'c'` | `msgCopyDone` | Empty (`len = 4`) |
| `'n'` | `msgNoData` | Empty (`len = 4`) |
| `'s'` | `msgPortalSuspended` | Empty (`len = 4`) |
| `'t'` | `msgParameterDesc` | `paramCnt` (i16), `paramCnt` × `typeOID` (i32) |

### Simple query vs. extended query state machines

#### Simple Query (`'Q'`, `pgwire/session_simple.go`)

1. Destroys both the unnamed prepared statement (and all portals derived from
   it) and the unnamed portal (`destroyUnnamed`).
2. Attempts shaped autocommit write fast paths (`tryShapedWrite`) and single/
   multi-row literal autocommit `INSERT` fast paths (`TryExecSimpleInsert`,
   `TryExecSimpleMultiInsert`) when `SessionIdle`.
3. Runs `preflightSimpleQuery`:
   - At most `maxSimpleStatements = 1024` non-empty statements per `'Q'`.
   - DDL (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `REFRESH`, `ANALYZE`, `GRANT`,
     `REVOKE`) outside `pg_temp` must be the sole statement in `'Q'` (`0A000`).
   - Multi-statement batches outside a transaction block run in one implicit
     transaction (rolled back as a unit if any statement fails). A single DML
     statement also opens an implicit transaction so a racing `CancelRequest`
     can roll it back before `CommandComplete`.
   - Explicit transaction commands in a multi-statement `'Q'` must start with
     `BEGIN` (if idle), contain at most one `BEGIN`, and place any terminal
     `COMMIT`/`ROLLBACK` last (`0A000`).
4. On the first error, execution stops for the rest of `'Q'`, emits one
   `ErrorResponse`, rolls back any implicit transaction, consumes any racing
   cancel flag, and closes with **exactly one** `ReadyForQuery`.
5. Every `RowDescription` and `DataRow` on `'Q'` uses text format (`0`).

```text
Client                          Server (Simple Query)
  │──── Query ('Q', "SELECT 1; SELECT 2") ─────►│
  │◄─── RowDescription ('T', format=0) ─────────│
  │◄─── DataRow ('D', "1") ─────────────────────│
  │◄─── CommandComplete ('C', "SELECT 1") ──────│
  │◄─── RowDescription ('T', format=0) ─────────│
  │◄─── DataRow ('D', "2") ─────────────────────│
  │◄─── CommandComplete ('C', "SELECT 2") ──────│
  │◄─── ReadyForQuery ('Z', 'I') ───────────────│
```

#### Extended Query (`pgwire/extended.go`, `pgwire/session_extended.go`)

```text
Client                          Server (Extended Query)
  │──── Parse ('P', "", sql, [oids]) ──────────►│
  │──── Bind ('B', "", "", pf, params, rf) ────►│
  │──── Describe ('D', 'S', "") ───────────────►│
  │──── Execute ('E', "", maxRows=0) ──────────►│
  │──── Sync ('S') ────────────────────────────►│
  │◄─── ParseComplete ('1') ────────────────────│
  │◄─── BindComplete ('2') ─────────────────────│
  │◄─── ParameterDescription ('t', [oids]) ─────│
  │◄─── RowDescription ('T') | NoData ('n') ────│
  │◄─── DataRow ('D') * N ──────────────────────│
  │◄─── CommandComplete ('C') | PortalSuspended ('s')
  │◄─── ReadyForQuery ('Z', 'I'|'T'|'E') ───────│
```

Key protocol invariants:

- **Error recovery (`s.failed`):** Any `Parse`, `Bind`, `Describe`, `Execute`,
  or `Close` error calls `rejectExtended`, which drains any earlier
  `directPending` replies first, marks any active transaction failed, sets
  `s.failed = true`, flushes the `ErrorResponse` immediately, and discards
  **every** subsequent message (including `Flush`) until `Sync`. Only `Sync`
  clears `s.failed` and emits `ReadyForQuery`.
- **Single active cursor per connection:** A session holds one runtime executor
  slot. Executing another statement while a portal is suspended transitions the
  prior portal to `portalInvalidated`; resuming it returns SQLSTATE `55000`.
- **Format code rule (`formatFor`):** `0` codes means all text; `1` code applies
  to every item; otherwise length must equal the parameter or column count.
- **Direct pipeline deferral (`pgwire/session_extended_direct_pipeline.go`):**
  Eligible autocommit DML writes are queued onto a bounded worker pool
  (`directPipelineDepth = 16`, `directPreparedCacheMaxEntries = 32` per pooled
  session). Their `ParseComplete`, `BindComplete`, `NoData`, `CommandComplete`,
  and `Sync`'s `ReadyForQuery` (when more bytes are already buffered) are
  appended in strict submission order to `s.directPending` and drained before
  any non-deferred reply, `Close`, `Flush`, or `ErrorResponse`.
- **Pre-flush row verification (`sendRuntimeRows`):** Rows are written into
  `w.out`. Until the first buffer flush (`p.rowsVerified`), an error or cancel
  truncates `w.out` back to `base`, and `e.verify` checks the remaining rows of
  the run before flushing. Thus a non-streamed result fails before its first
  row or not at all.
- **Standalone pipelined batch executor (`ExecutePipelinedBatchInto`):**
  [`pgwire/pipeline_batch.go`](../../pgwire/pipeline_batch.go) decodes
  consecutive `Bind`/`Execute`/`Describe`/`Close`/`Flush`/`Sync` frames under
  one `Begin`/`End` snapshot, with optional `PipelineWriteBatchExecutor` to
  coalesce `N >= 2` consecutive writes before `Sync` into one durable commit.
  Partial trailing frames return `NeedMore = true` with exact `Consumed`.
  Default limits: `MaxMessageBytes = 16 MiB`, `MaxMessages = 4096`,
  `MaxParams = 65535`, `MaxNameBytes = 256`. Used by `servePGv3PipelineLoop`
  in `pgwire/session_wire.go`.

### Type OIDs and `RowDescription` resolution

Declared PostgreSQL type OIDs ([`pgwire/proto.go`](../../pgwire/proto.go),
[`pgwire/extended_bind.go`](../../pgwire/extended_bind.go)):

| Constant | OID | `wireOp` (text / binary) | Binary Wire Layout |
| --- | ---: | --- | --- |
| `oidBool` | `16` | `opBool` / `opBoolBinary` | 1 B (`0x00` / `0x01`) |
| `oidBytea` | `17` | `opBytea` / `opByteaBinary` | Raw bytes (text uses `\x` hex) |
| `oidName` | `19` | `opString` / `opString` | Raw UTF-8 |
| `oidInt8` | `20` | `opInt8` / `opInt8Binary` | 8 B `int64` BE |
| `oidInt2` | `21` | `opInt2` / `opInt2Binary` | 2 B `int16` BE |
| `oidInt4` | `23` | `opInt4` / `opInt4Binary` | 4 B `int32` BE |
| `oidText` | `25` | `opString` / `opString` | Raw UTF-8 |
| `oidJSON` | `114` | `opJSON` / `opJSON` | UTF-8 JSON (same in both formats) |
| `oidFloat4` | `700` | *(bind only)* | 4 B IEEE-754 `float32` BE |
| `oidFloat8` | `701` | `opFloat8` / `opFloat8Binary` | 8 B IEEE-754 `float64` BE |
| `oidUnknown` | `705` | *(bind only)* | Unspecified text literal |
| `oidBPChar` | `1042` | `opString` / `opString` | Raw UTF-8 |
| `oidVarchar` | `1043` | `opString` / `opString` | Raw UTF-8 |
| `oidDate` | `1082` | `opString` / `opDateBinary` | 4 B `int32` BE days since `2000-01-01` (`pgEpochDays = 10957`) |
| `oidTime` | `1083` | `opString` / `opTimeBinary` | 8 B `int64` BE microseconds since midnight |
| `oidTimestamp` | `1114` | `opTimestamp` / `opTimestampBinary` | 8 B `int64` BE microseconds since `2000-01-01 00:00:00` |
| `oidTimestamptz` | `1184` | `opTimestampTZ` / `opTimestampTZBinary` | 8 B `int64` BE microseconds since `2000-01-01 00:00:00 UTC` |
| `oidInterval` | `1186` | `opString` / `opIntervalBinary` | 16 B (`int64` BE micros, `int32` BE days, `int32` BE months) |
| `oidTimetz` | `1266` | `opString` / `opTimeTZBinary` | 12 B (`int64` BE micros, `int32` BE zone offset seconds) |
| `oidNumeric` | `1700` | `opNumeric` / `opNumericBinary` | PostgreSQL base-10000 `var` numeric header + digits |
| `oidVoid` | `2278` | — | Void return metadata |
| `oidUUID` | `2950` | `opString` / `opUUIDBinary` | 16 B raw RFC 4122 UUID |
| `oidJSONB` | `3802` | `opJSON` / `opJSONBBinary` | 1 B version (`0x01`) + UTF-8 JSON bytes |

`RowDescription` enriches `tableOID` (`pg_class.oid`) and `attrNum`
(`pg_attribute.attnum`) using deterministic FNV-1a 32-bit hashing with linear
probing in `[16384, 2147483647)` ([`pgwire/rowdesc_oid.go`](../../pgwire/rowdesc_oid.go)).
OIDs are allocated in sorted order: tables (`"rel:<name>"`, then
`"idx:<name>:<name>_pkey"` if non-matview with primary key, then secondary
indexes `"idx:<name>:<idxName>"`), then views (`"view:<name>"`), matching
virtual `pg_catalog`. Attribute numbers are 1-based over declared schema
columns (deduplicated by `Path`), then `PrimaryKey`, then indexed paths.
Subquery enrichment recursion is bounded at `maxRowDescSubqueryDepth = 8`.

---

## 4.3 Error and Notice Response Fields and SQLSTATE Mapping

Implemented in [`pgwire/pgerror.go`](../../pgwire/pgerror.go),
[`pgwire/pgerror_repl.go`](../../pgwire/pgerror_repl.go), and
[`pgwire/pgerror_norepl.go`](../../pgwire/pgerror_norepl.go).

### `ErrorResponse` (`'E'`) and `NoticeResponse` (`'N'`) fields

Each field is a single byte identifier followed by a NUL-terminated UTF-8
string; a lone `0x00` byte ends the message. Diagnostic fields marked
*truncated* are capped at `maxErrorFieldBytes = 4096` bytes on valid UTF-8 rune
boundaries with `"..."` appended so a huge SQL token cannot bloat the writer.

| Code | Field | `ErrorResponse` | `NoticeResponse` | Truncated |
| :---: | --- | :---: | :---: | :---: |
| `'S'` | Localized severity (`"ERROR"`, `"FATAL"`, `"WARNING"`, etc.) | Always | Always | No |
| `'V'` | Non-localized severity (repeats `'S'`) | Always | Always | No |
| `'C'` | 5-character ASCII SQLSTATE | Always | Always | No |
| `'M'` | Primary human-readable message | If non-empty | Always | Yes (`4096` B) |
| `'D'` | Detail | If non-empty | — | Yes (`4096` B) |
| `'H'` | Hint | If non-empty | — | Yes (`4096` B) |
| `'W'` | Context / Where (e.g. `"COPY t, line 4"`) | If non-empty | — | Yes (`4096` B) |
| `'P'` | 1-based **character** (UTF-8 rune) position in SQL | If `> 0` | — | No |
| `'s'` | Schema name | If non-empty | — | Yes (`4096` B) |
| `'t'` | Table name | If non-empty | — | Yes (`4096` B) |
| `'c'` | Column name | If non-empty | — | Yes (`4096` B) |
| `'n'` | Constraint name | If non-empty | — | Yes (`4096` B) |

**Severity contract:** `ERROR` leaves the session open (a client waits for
`ReadyForQuery`). `FATAL` terminates the connection immediately after flushing
(`writer.fatalSent = true` suppresses duplicate fatal messages).

### Classification precedence and cycle safety

Before inspecting any error chain with `errors.Is`/`errors.As`,
`errorTreeAcyclic` walks linear unwrap chains (up to 16 nodes inline) or runs
a DFS capped at `maxProtocolErrorTreeNodes = 1024`. Cyclic or excessively deep
error trees fail closed as `XX000` (`invalidErrorTree`).

`asPGErrorAcyclic` applies strict precedence so retry safety is never masked:

1. Direct `*pgError` pointer returned as-is.
2. **Unknown commit/completion outcome (`40003`) dominates everything** —
   including cancellation (`57014`) and nested `*pgError` values inside
   `errors.Join`. Checks `durable.ErrCommitOutcomeUnknown`,
   `distributedtxn.ErrCommitOutcomeUnknown` (when built without `norepl`), and
   `schemainstall.ErrOutcomeUnknown`.
3. Nested `*pgError` (shallow-cloned with outer `cause` chain attached).
4. Any error implementing `SQLState() string` returning a valid 5-char ASCII
   code (plus optional `SQLHint()` and `SQLDetail()`).
5. `query.SpillBudgetError` mapped through `temp_file_limit` (`53400`/limit).
6. Exact resource/limit table (`54000`), AST/typed SQL errors, runtime error
   table, distributed transaction mappings (`pgerror_repl.go`), post-distributed
   mappings, `context.DeadlineExceeded`/`context.Canceled` (`57014`), fallback
   `XX000`.

### Key SQLSTATE codes

| SQLSTATE | Condition / Source |
| --- | --- |
| `08P01` | Protocol violation (bad length, trailing bytes, invalid target/format, duplicate `SSLRequest`) |
| `0A000` | Feature not supported (unsupported dialect, `_vibedb_wire`, `COPY` binary flags/extLen, `FunctionCall`, DDL in multi-statement `'Q'`, `SCRAM-SHA-256-PLUS`) |
| `21000` | Cardinality violation |
| `22003` | Numeric value out of range (incl. non-finite float / infinite binary date/timestamp) |
| `22012` | Division by zero |
| `22021` | Invalid UTF-8 in startup parameters |
| `22023` | Invalid parameter value |
| `22P02` | Invalid text representation (incl. malformed JSON/JSONB in `COPY`) |
| `22P03` | Invalid binary representation |
| `22P04` | Bad `COPY` file format (wrong `PGCOPY` header, field count, trailer, fixed length, bool byte, JSONB version) |
| `23502` / `23503` / `23505` / `23514` / `23P01` | `NOT NULL`, foreign key, unique/PK, check, exclusion violations |
| `25001` / `25006` / `25P01` / `25P02` / `25P03` / `25P04` | Active tx, read-only tx, no active tx, failed tx, idle-in-tx timeout, tx timeout |
| `26000` / `34000` / `3B001` | Invalid statement name, cursor name, savepoint specification |
| `28000` / `28P01` | Invalid authorization / invalid password |
| `40001` | Serialization failure / tx conflict / `distributedtxn.ErrTxnRestartRequired` |
| `40003` | Statement completion unknown (do **not** retry blindly; reconcile state) |
| `42501` | Insufficient privilege |
| `42601` / `42701`–`42712` / `42804` / `42883` / `42P01`–`42P17` | Syntax, undefined/duplicate object/column/table/function, datatype mismatch |
| `53100` / `53200` / `53300` | Disk full (`ENOSPC` / watermark), out of memory (`nodemem` / watermark), too many connections |
| `54000` | Program limit exceeded (statements, portals, retention budgets, batch/key/doc/tx size) |
| `55000` | Object not in prerequisite state (invalidated portal, open cursor, unpopulated matview) |
| `57014` / `57P03` / `57P05` | Query canceled / statement timeout, cannot connect now, idle session timeout |
| `XX000` | Internal error (incl. panic recovery and cyclic error trees) |

---

## 4.4 `PGCOPY`: Binary and Text/CSV `COPY` Framing

Implemented in [`pgwire/copy.go`](../../pgwire/copy.go),
[`pgwire/copy_binary.go`](../../pgwire/copy_binary.go),
[`pgwire/copy_from.go`](../../pgwire/copy_from.go),
[`pgwire/copy_to.go`](../../pgwire/copy_to.go), and
[`pgwire/copy_export_direct.go`](../../pgwire/copy_export_direct.go).

### Subprotocol message flow

```text
COPY FROM STDIN                               COPY TO STDOUT
Client                    Server              Client                    Server
  │── Q/P+B+E ("COPY...") ─►│                   │── Q/P+B+E ("COPY...") ─►│
  │◄─ CopyInResponse ('G') ─│                   │◄─ CopyOutResponse ('H')─│
  │── CopyData ('d') * N ──►│                   │◄─ CopyData ('d') * N ───│
  │── CopyDone ('c') ──────►│                   │◄─ CopyDone ('c') ───────│
  │◄─ CommandComplete       │                   │◄─ CommandComplete       │
  │   ("COPY <rows>") ──────│                   │   ("COPY <rows>") ──────│
  │◄─ ReadyForQuery ('Z') ──│                   │◄─ ReadyForQuery ('Z') ──│
```

- On `COPY FROM STDIN`, `nextCopyData` ignores `Flush` (`'H'`) and `Sync`
  (`'S'`) messages, treats a zero-length `CopyData` payload as distinct from
  `CopyDone`, and handles `CopyFail` (`'f'`) by aborting the load. Batches
  default to `defaultCopyBatchRows = 4096`, further bounded by
  `maxParameters / paramCols`, `vibedb.copy_chunk_rows`, and endpoint row limits.
- On `COPY TO STDOUT`, the server checks `BackendCopyDirectExporter` first
  (streaming compressed column blocks directly into `CopyData` frames via
  `writeRaw`), and otherwise falls back to `copy_to.go`, coalescing rows up to
  `copyExportFrameBytes = 60 KiB` (`copyExportBufCap = 76 KiB`).

### `PGCOPY` binary stream layout (big-endian)

Fixed header length (`copyBinaryHeaderLen`): `19` bytes (`11 + 4 + 4`).

| Offset / Section | Bytes | Encoding and Validation |
| --- | --- | --- |
| 0 (Signature) | 11 | `"PGCOPY\n\xff\r\n\x00"` (`50 47 43 4f 50 59 0a ff 0d 0a 00`) |
| 11 (Flags) | 4 | `uint32` BE; must equal `0` (any non-zero bit rejected with `0A000`) |
| 15 (Header extension length) | 4 | `uint32` BE; must equal `0` (any non-zero length rejected with `0A000`) |
| 19+ (Tuples, repeated) | var | `int16` BE `fieldCount` (`>= 0`, must equal column count), then `fieldCount` × (`int32` BE `len`, `[len]byte`). `len == -1` denotes SQL NULL; `len < -1` is rejected with `22P04`. |
| Trailer | 2 | `int16` BE `-1` (`0xff 0xff`). Trailing bytes after trailer fail with `22P04`. |

### Binary column type encodings

`pgEpochDays = 10957` (days from `1970-01-01` to `2000-01-01`).

| Kind | SQL Types | Wire Length | Encoding & Validation |
| --- | --- | ---: | --- |
| `copyBinInt2` | `SMALLINT`, `INT2`, `SMALLSERIAL`, `SERIAL2` | 2 | Two's-complement `int16` BE |
| `copyBinInt4` | `INTEGER`, `INT`, `INT4`, `SERIAL`, `SERIAL4` | 4 | Two's-complement `int32` BE |
| `copyBinInt8` | `BIGINT`, `INT8`, `BIGSERIAL`, `SERIAL8` | 8 | Two's-complement `int64` BE |
| `copyBinFloat4` | `REAL`, `FLOAT4` | 4 | IEEE-754 `float32` BE; NaN/Inf rejected on import (`22003`) |
| `copyBinFloat8` | `DOUBLE PRECISION`, `DOUBLE`, `FLOAT`, `FLOAT8` | 8 | IEEE-754 `float64` BE; NaN/Inf rejected on import (`22003`) |
| `copyBinFloatAny` | Untyped numeric metadata | 4 or 8 | Accepts 4 B or 8 B float on import; exports 8 B `float64` BE |
| `copyBinBool` | `BOOLEAN`, `BOOL` | 1 | `0x00` (false) or `0x01` (true); `> 1` rejected (`22P04`) |
| `copyBinBytea` | `BYTEA` | var | Raw bytes |
| `copyBinUUID` | `UUID` | 16 | Raw 16-byte UUID |
| `copyBinDate` | `DATE` | 4 | `int32` BE days since `2000-01-01`; `MinInt32`/`MaxInt32` rejected (`22003`) |
| `copyBinTimestamp` | `TIMESTAMP [WITHOUT TIME ZONE]` | 8 | `int64` BE micros since `2000-01-01 00:00:00`; `MinInt64`/`MaxInt64` rejected (`22003`) |
| `copyBinTimestamptz` | `TIMESTAMPTZ`, `TIMESTAMP WITH TIME ZONE` | 8 | `int64` BE micros since `2000-01-01 00:00:00 UTC`; `MinInt64`/`MaxInt64` rejected (`22003`) |
| `copyBinJSON` | `JSON` | var | UTF-8 JSON validated by `vibejson.Validate` (`22P02` on invalid) |
| `copyBinJSONB` | `JSONB` | `1 + N` | Version byte `1` (`copyBinaryJSONBVer`, else `22P04`) + UTF-8 JSON (`22P02` on invalid) |
| `copyBinText` | Fallback | var | Raw UTF-8 text |

### `copyBinaryDecoder` failure rules

- Incomplete header, tuple spanning EOF, or missing `-1` trailer at EOF: `22P04`.
- Wrong signature, wrong `fieldCount`, `fieldLength < -1`, trailing bytes after
  `-1` trailer, wrong fixed-type length, invalid boolean byte, or JSONB version
  `!= 1`: `22P04`.
- Non-zero `flags` or non-zero `extLen`: `0A000`.
- Invalid JSON/JSONB payload: `22P02`.
- Non-finite float or infinite/out-of-range binary date/timestamp: `22003`.

---

## 4.5 `VDB1`: Compact Native Binary Wire Protocol

Implemented in [`pgwire/binary_wire.go`](../../pgwire/binary_wire.go) and
**live-wired** on every `pgwire.Server` listener via `peekBinaryWireMagic` in
[`pgwire/session.go`](../../pgwire/session.go) and inline fast paths in
[`pgwire/reactor.go`](../../pgwire/reactor.go). All multi-byte integers are
**big-endian**. Benchmark client caller: `bench/pgcompare/workload.go`
(`pgwire.DialBinary`).

### Handshake

1. Client sends 8-byte magic `"VDB1\x00\x01\x00\x00"` (`56 44 42 31 00 01 00 00`),
   followed by `u16 userLen` + `user` (`1..256` B), `u16 dbLen` + `database`
   (`0..256` B).
2. Server requires `Options.RequireTLS == false` (else status `3`) and
   `Options.Auth` to be `Trust()` (else status `2`). Database mismatch returns
   status `1` (fatal `3D000`). Reserves `SessionBaseBytes` and calls
   `server.register(s)`.
3. Success reply: single byte `0x00` (`binStatusOK`). Failure reply: `u8 status`,
   `u16 msgLen`, `msg` bytes (capped at 1,024 B).

Status bytes: `0` = OK, `1` = error, `2` = auth required, `3` = TLS required,
`4` = bad protocol.

### Post-handshake opcodes and framing

| Opcode | Name | Request Body | Success Reply |
| ---: | --- | --- | --- |
| `1` | `binOpPrepare` | `u32 sqlLen` (`1..16 MiB`) + SQL | `u8(0)`, `u32 stmtID`, `u16 nCols`, `nCols × u32 colOID` |
| `2` | `binOpExecInt64` | `u8 flags` (`bit 0` = binary result), `u16 nParams` (`0..2`), `u32 stmtID`, `nParams × i64` (`binExecReq1Len = 16`, `binExecReq2Len = 24`) | `u8(0)`, `u32 rows`, `u32 payloadLen`, `payload` (packed PGv3 `DataRow` frames for SELECT) |
| `3` | `binOpClose` | Empty | Closes connection cleanly (no reply) |
| `4` | `binOpExecTypedInsert` | `u8 flags`, `u16 nParams` (`1..DirectInsertMaxParams=8`), `u32 stmtID`, `nParams × arg` (`0` + `i64`, or `1` + `u16 len` + bytes) | `u8(0)`, `u32 rowsAffected`, `u32(0)` |

Error reply after handshake: `u8 status`, `u32 msgLen` (capped at 4,096 B),
`msg` bytes.

On the reactor pool, `tryBinaryExecInline` serves read-only `binOpExecInt64`
SELECTs directly on the reactor goroutine via `BackendDirectPGv3Int64Writer`
with zero allocations. `tryBinaryDMLInline` coalesces up to
`pipeDMLMaxBatch = 16` back-to-back matching `UPDATE`/`DELETE` or typed `INSERT`
frames into a single `runWrites` call and emits pre-baked 9-byte reply headers
when every row reports the same count (`0` or `1`).

---

## 4.6 Direct Columnar-to-`DataRow` Wire Writers

These writers bypass `query.Cell` boxing and intermediate JSON formatting by
translating compressed columnar wire frames directly into big-endian PostgreSQL
v3 `DataRow` (`'D'`) frames.

### `CWPT`: Zero-recompress passthrough frame (**live-wired**)

Implemented in [`internal/colwire/passthrough.go`](../../internal/colwire/passthrough.go),
[`internal/colwire/passthrough_pushdown.go`](../../internal/colwire/passthrough_pushdown.go),
and [`pgwire/cwpt_direct.go`](../../pgwire/cwpt_direct.go). Live-wired through
`BackendRows.SetCWPTStream` (called from
[`gateway/pgwire_query.go`](../../gateway/pgwire_query.go)). All integers are
**little-endian**.

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CWPT"` (`0x43 0x57 0x50 0x54`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Flags (base mode OR optional pushdown modifier) |
| 6 | 2 | `uint16` | `cols` |
| 8 | 4 | `uint32` | `rows` (leaf row count) |
| 12 | 4 | `uint32` | `bodyLen` |
| 16 | 4 | `uint32` | Castagnoli CRC32C over `body` (`[20, 20+bodyLen)`) |
| 20 | `bodyLen` | bytes | Optional modifier header + column stream entries |

Flags (`hdr[5]`):

- Base modes (mutually exclusive): `0x00` (plain), `0x01` (`passthroughFlagMasked`,
  per-column `maskMode` + optional `present_mask`), `0x02`
  (`passthroughFlagMultiShape`, `shapeCount` + `shapeCodes` + `shapeRows`).
- Pushdown modifiers (mutually exclusive): `0x20` (`passthroughFlagRowMask`,
  `u32 keepRows` + LSB-first row bitmap), `0x40` (`passthroughFlagSlice`,
  `u32 skipRows`, `u32 takeRows`), `0x80` (`passthroughFlagLimit`,
  `u32 takeRows`).

Each plain column entry (`passthroughColHdr = 6` B) is `kind(u8)`
(`storeio.RawStreamKind`, `RawStreamFOR..RawStreamCrossFD`), `subkind(u8)`,
`rawLen(u32)`, `raw[rawLen]`. Masked entries (`8` B header) add `maskMode(u8)`,
`reserved(u8=0)`, and optional `present_mask((rows+7)/8)`. Multi-shape frames
prepend an 8-byte meta header (`shapeCount u16`, `shapeWidth u8`, `reserved u8=0`,
`shapeCodesLen u32`).

### `CSBA` adaptive envelope and `CSB2` (**live-wired** inside `SetCWPTStream`)

Implemented in [`pgwire/csba.go`](../../pgwire/csba.go) (`ParseCSBAFrame`,
`csbaStreamState`), [`pgwire/csb2_direct.go`](../../pgwire/csb2_direct.go)
(`CSB2DataRowWriter`), and
[`internal/colwire/stream_frame_v2.go`](../../internal/colwire/stream_frame_v2.go).
`CSBA` wraps a `CSB2` frame with column types and optional per-column NULL
bitmaps so adaptive shard→gateway streams can interleave `CWPT` and `CSB2` on
one stream. All integers are **little-endian**.

`CSBA` header (`csbaHdrLen = 20` B):

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CSBA"` (`0x43 0x53 0x42 0x41`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Flags (`0x01` = `csbaFlagNulls`; any other bit rejected) |
| 6 | 2 | `uint16` | `cols` (`> 0`) |
| 8 | 4 | `uint32` | `rows` |
| 12 | 4 | `uint32` | `bodyLen` |
| 16 | 4 | `uint32` | Castagnoli CRC32C over `body` (`[20, 20+bodyLen)`) |

`CSBA` body: `colTypes[cols]` (`StreamColType`, `0..4`), optional
`nullColMask[(cols+7)/8]` (unused high bits must be `0`) + `popcount(nullColMask)`
× `nullRows[(rows+7)/8]`, followed by an inner `CSB2` frame (`>= 20` B).

Inner `CSB2` frame (`streamBatchHeaderBytes = 16` B, `dirEntryLen = 5` B):

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"CSB2"` (`0x43 0x53 0x42 0x32`) |
| 4 | 2 | `uint16` | Version, must equal `1` |
| 6 | 2 | `uint16` | `colCount` (`<= 4096`) |
| 8 | 4 | `uint32` | `rowCount` (`<= 1<<24`) |
| 12 | 4 | `uint32` | `frameSeq` (monotonic `0..N`, enforced strictly) |
| 16 | `5*colCount` | entries | Each: `enc(u8)` (`StreamColEnc`: `0` FORDelta, `1` ALPFloat64, `2` ALPDecimal, `3` Dict/`CSD1`, `4` Structural/`CSW1`, `5` TextLZ4), `byteLen(u32)` |
| `16+5*colCount` | var | bytes | Concatenated column payloads |
| `end-4` | 4 | `uint32` | Castagnoli CRC32C over `[0, end-4)` |

- **`CSD1` delta dictionary payload** (`internal/colwire/stream_dict.go`):
  24-byte LE header (`"CSD1"`, `ver u16=1`, `bitWidth u8`, `flags u8=0`,
  `prevGen u64`, `deltaCount u32`, `rowCount u32`), `deltaCount`
  uvarint-length-prefixed new entries (0 B on steady-state frames), bit-packed
  IDs, trailing 4-byte CRC32C. `CSB2DataRowWriter` pre-frames entries with their
  4-byte BE PG length prefix (or 5 bytes including version `0x01` for binary
  `jsonb`) and rolls back dictionary snapshots atomically on any decode/emit error.
- **`CSW1` structural column payload** (`internal/colwire/stream_dict.go`):
  12-byte LE header (`"CSW1"`, `ver u16=1`, `kind u8`, `flags u8=0`, `rows u32`),
  inner codec payload (`storeio.StructuralKind`, `CSWKindALPFloat64 = 16`, or
  `CSWKindALPDecimal = 17`), trailing 4-byte CRC32C. `CSB2DataRowWriter` emits
  UUID (binary 16 B / direct text 36 B), IPv4 (LUT text), UTC timestamps
  (`pgEpochDays`), and `ALP1` decimal FOR directly without string round-trips.

### `VRS1` direct PGv3 writer (**live-wired**)

Implemented in [`pgwire/vrs1_direct.go`](../../pgwire/vrs1_direct.go)
(`tryExecuteDirectPGv3`). Invoked from `executeRuntimeQuery` when `limit == 0`,
`kind == KindSelect`, `len(directColOIDs) > 0`, `SessionIdle`, and the runtime
statement implements `BackendDirectPGv3Writer` (satisfied by
`*postgresStatement` in [`gateway/pgwire_direct.go`](../../gateway/pgwire_direct.go)).
Flushes via a pooled `directPGv3Flusher` using `writeRaw`. For the `VRS1`
stripe layout itself, see [Storage leaves](storage-leaves.md).

### `BlitBinaryDataRowsInto` and `ColwireDataRowWriter`

- `BlitBinaryDataRowsInto` ([`pgwire/binary_blit.go`](../../pgwire/binary_blit.go))
  serializes contiguous `BlitColumn` stripes (`BlitInt32`, `BlitInt64`,
  `BlitFloat64`, `BlitUUID`, `BlitText`) with optional LSB-first `Nulls` bitmap
  directly into big-endian PGv3 binary `DataRow` frames. Uses unrolled /
  NEON/AVX2 byte-swap helpers (`binary_blit_simd_*.go`) for packed LE single
  columns. Called by `AppendPipelineBinaryDataRows` (`pgwire/pipeline_batch.go`)
  and `pgwire/row_encoder.go`.
- `ColwireDataRowWriter` ([`pgwire/colwire_direct.go`](../../pgwire/colwire_direct.go))
  is **live-wired** in `pgwire/row_encoder.go` and `pgwire/backend.go` for
  `colwire.Decoder` and `CWPT`/`CSBA` batches. It falls back transparently to
  `rowEncoder` on `errDirectNeedFallback` (e.g. escaped JSON strings under text
  OID).

### `UCT1` and `LateMatDataRowWriter` (**library/test only**)

- **`UCT1`** ([`internal/colwire/uct1_frame.go`](../../internal/colwire/uct1_frame.go),
  `ColwireDataRowWriter.AppendColumnarFrame`): Wraps `internal/codec`
  `UnifiedTableMagic` (`"UCT1"`, racing `CTR1`, `XCR1`, and raw). Rejects null
  columns (`ErrUCT1WireCorrupt`). No callers exist outside `pgwire/` and
  `internal/colwire/` tests.
- **`LateMatDataRowWriter`** ([`pgwire/latemat_direct.go`](../../pgwire/latemat_direct.go)):
  Encodes rows from `durable.Table.ExecuteLateMat` directly into PGv3 `DataRow`
  frames (including a fast path for `inet` OID `869`). No callers exist outside
  `pgwire/latemat_direct_test.go`.

---

## 4.7 Optional Negotiated Extensions (`_vibedb_wire`: `VBPW`, `VZW1`, and `VWF1`)

> [!NOTE]
> **Production registration status:** Although `pgwire.Server` parses
> `_vibedb_wire=vbp` and `_vibedb_wire=vzw1` when the corresponding `Options`
> hooks are configured, **no external production caller** in `cmd/` or
> `gateway/` registers `VBPExec`, `VBPExecFactory`, `VZW1Handler`, or calls
> `ServeSOTAWireConn`. Likewise, **zero non-test Go files** import
> `internal/wire` (`VWF1`). These formats are documented from live library
> source and unit tests.

### Stream loop framing (`pgwire/session_wire.go`)

After `serveSOTAWireUpgrade` verifies `s.r.br.Buffered() == 0` (else
`ErrSOTAWireProtocol`):

- **`SOTAWireModeVBP` (`serveVBPLoop`):** Each `VBPW` frame is prefixed with a
  **4-byte little-endian `frameLen`** (excluding the prefix). `frameLen == 0`
  closes cleanly; otherwise `12 <= frameLen <= maxFrame` (default `16 MiB`, else
  `ErrSOTAWireFrameLimit`). When `RequireCRC32C` is true, `frame[5]&VBPFlagCRC32C`
  must be set (else `ErrSOTAWireCRCRequired`). Stateful frames lazily allocate
  separate `reqSess` and `respSess` `VBPSession` instances.
- **`SOTAWireModePGv3` (`servePGv3PipelineLoop`):** Buffers PGv3 frames up to
  `maxFrame` (default `16 MiB`), waits for `Sync` (`'S'`), `Flush` (`'H'`), or
  `Terminate` (`'X'`, len 4), executes via `ExecutePipelinedBatchInto`, and
  writes the batch reply in one syscall.
- **`SOTAWireModeVZW1`:** Hands `conn`, `SessionIdentity`, `VZW1Budget`
  (defaulting to `NewWireMemBudget(64<<20, 64<<10)`), and `VZW1Dicts`
  (defaulting to `NewVZW1SharedDictCache()`) to `Options.VZW1Handler`.

### `VBPW`: Binary batch pipeline (`pgwire/vbp_*.go`)

All fixed-width multi-byte integers are **little-endian**. Variable integers
are unsigned LEB128 (`binary.AppendUvarint` / `binary.Uvarint`).

#### Frame layout

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VBPW"` (`0x56 0x42 0x50 0x57`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Flags (`VBPFlag*`) |
| 6 | 2 | `uint16` | `colCount` (`0..256` = `vbpMaxCols`) |
| 8 | 2 | `uint16` | `epoch` (pre-frame rolling 16-bit digest; initial `vbpInitEpoch = 0xA55A`) |
| 10 | 2 | `uint16` | `queryCount` (`0..65535` = `vbpMaxQueries`) |
| 12 | 0 or 4 | `uint32` | Optional `stmtID`, iff `VBPFlagHasStmtID` (`0x80`) |
| 12/16 | var | bytes | Request or response body |
| `end-4` | 0 or 4 | `uint32` | Optional Castagnoli CRC32C over `[0, end-4)`, iff `VBPFlagCRC32C` (`0x01`) |

#### Header flags

| Bit | Constant | Mask | Meaning |
| ---: | --- | :---: | --- |
| 0 | `VBPFlagCRC32C` | `0x01` | Trailing 4-byte LE CRC32C over header + optional `stmtID` + body |
| 1 | `VBPFlagAllOK` | `0x02` | Zero per-query errors; error section omitted |
| 2 | `VBPFlagAll1Row` | `0x04` | Every non-error query returned 1 row; row-count vector omitted |
| 3 | `VBPFlagAll0Row` | `0x08` | Every non-error query returned 0 rows; row-count vector omitted |
| 4 | `VBPFlagIsResp` | `0x10` | `0` = request, `1` = response |
| 5 | `VBPFlagStateless` | `0x20` | No `VBPSession` state; invalid combined with `VBPFlagReset` |
| 6 | `VBPFlagReset` | `0x40` | Resets `VBPSession` to initial state; `epoch` must equal `0xA55A` |
| 7 | `VBPFlagHasStmtID` | `0x80` | 4-byte LE `stmtID` follows offset 12 |

#### Body and column framing

- **Request body:** `colCount` columns, each with `total = queryCount` values.
- **Response body:**
  1. If `VBPFlagAllOK == 0`: `errCount` (uvarint, `1..queryCount`), then
     `errCount` sparse records sorted strictly by `QueryIndex`:
     `idxDelta` (uvarint; `idx = prevNext + idxDelta`, `prevNext = idx + 1`),
     `codeLen` (uvarint) + `code`, `msgLen` (uvarint) + `msg` (each `<= 4096` B).
  2. If neither `VBPFlagAll0Row` nor `VBPFlagAll1Row` is set:
     `okCount = queryCount - errCount` row counts via `encodeVBPStatelessU64`.
  3. `colCount` columns, each with `total = totalRows` values (`totalRows <= 1<<20`
     and `colCount * totalRows <= 1<<20`).

Each column starts with `VBPColKind` (`1` = `int64`, `2` = `uint64`, `3` = `bytes`)
and `nullFlag` (`0` = no nulls, `1` = LSB-first `ceil(total/8)`-byte bitmap with
zero tail bits). If `nonNull == 0`, no tag or payload follows; otherwise a 1-byte
encoding tag precedes the body:

| Tag | Constant | Kind / Mode | Body After Tag |
| :---: | --- | --- | --- |
| `0x00` | `vbpEncIntSameAnchor` | Int / Stateful | Empty; repeats `anchor.intVal` |
| `0x01` | `vbpEncIntAnchorConstStep` | Int / Stateful | Empty; `cur = anchor.intVal`, `cur += anchor.intStep` |
| `0x02` | `vbpEncIntAnchorFOR` | Int / Stateful | `zzMin` (uvarint zigzag), `bw` (u8), packed `nonNull` deltas |
| `0x03` | `vbpEncIntConst` | Int / Both | `value` (uvarint) |
| `0x04` | `vbpEncIntFOR` | Int / Both | `minVal` (uvarint), `bw` (u8), packed `nonNull` deltas |
| `0x05` | `vbpEncIntDelta` | Int / Both | `first` (u64 LE), `baseStep` (u64 LE), `bw` (u8), packed `nonNull-1` step deltas |
| `0x06` | `vbpEncIntRaw64` | Int / Both | `nonNull` × `uint64` LE |
| `0x10` | `vbpEncBytesSameAnchor` | Bytes / Stateful | Empty; repeats column's anchored bytes |
| `0x11` | `vbpEncBytesRingConst` | Bytes / Stateful | `ringID` (uvarint, `< 1024`) |
| `0x12` | `vbpEncBytesRingPalette` | Bytes / Stateful | `palCount` (uvarint, `1..256`), `palCount` `ringID` uvarints, `codeBW` (u8), packed indices |
| `0x13` | `vbpEncBytesRingMix` | Bytes / Stateful | `missBitmap` (`ceil(nonNull/8)` B), `missCount` uvarint-len miss values (each `<= 4096` B), `hitBW` (u8), packed ring slot IDs |
| `0x14` | `vbpEncBytesConst` | Bytes / Stateless | `len` (uvarint) + bytes |
| `0x15` | `vbpEncBytesDict` | Bytes / Stateless | `dictCount` (uvarint, `1..256`), entries, `codeBW` (u8), packed indices |
| `0x16` | `vbpEncBytesRLE` | Bytes / Stateless | `runs` (uvarint), `runs` × `(runLenMinus1, len, bytes)` |
| `0x17` | `vbpEncBytesRaw` | Bytes / Both | `nonNull` uvarint-length-prefixed byte slices |

**Atomic stateful commit:** `VBPSession` keeps a 1,024-slot FIFO ring
(`vbpRingCap = 1024`), 2,048-slot hash table (`vbpHashCap = 2048`), 128 KiB
byte arena (`vbpArenaCap = 128 KiB`), and 256-byte inline per-column anchor
fallbacks (`vbpAnchorSlotBytes = 256`). Ring insertions and anchor updates are
staged in `VBPScratch` and committed in `commitVBPSession` **only** after
CRC32C, epoch (`vbpMixEpoch` / `vbpMixAnchorEpoch`), bounds, and trailing-byte
checks all succeed. Epoch mismatch, missing session, or evicted slot references
return `ErrVBPDesync`.

### `VZW1`: Passthrough tunnel (`pgwire/vzw1_edge_tunnel.go`)

All multi-byte integers are **little-endian**. `vzw1HdrLen = 32`,
`vzw1DirLen = 12`, `vzw1MaxCols = 4096`, `vzw1MaxFramePayload = 16 MiB`.

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VZW1"` (`0x56 0x5a 0x57 0x31`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | `VZW1FrameType`: `1` `DataPassthrough`, `2` `DictInstall`, `3` `PGWireRaw`, `4` `EndOfStream` |
| 6 | 2 | `uint16` | `colCount` (`0..4096`; `0` for simple frames) |
| 8 | 4 | `uint32` | `rows` (`0` for simple frames) |
| 12 | 4 | `uint32` | `seq` (strictly monotonic per direction starting at `1` in `VZW1EdgeProxy`) |
| 16 | 4 | `uint32` | `payloadLen` (`<= 16 MiB`) |
| 20 | 4 | `uint32` | `headerCRC`: Castagnoli CRC32C over `[0, 20)` |
| 24 | 8 | `uint64` | `dictID` (shared `storeio.VPKTableDict` ID; `0` when unused) |
| 32 | `payloadLen` | bytes | Payload (for `DataPassthrough`: `colCount × 12 B` directory + raw chunks) |
| `32+payloadLen` | 4 | `uint32` | `bodyCRC`: Castagnoli CRC32C over `[0, 32+payloadLen)` |

Each 12-byte chunk directory entry is `kind(u8)`, `encoding(u8)`,
`bitWidth(u8)`, `flags(u8)`, `dataLen(u32 LE)`, `nonNull(u32 LE)`.
`VZW1ChunkKind` values: `1` `Int64`, `2` `Float64`, `3` `Bool`, `4` `String`,
`5` `VPC2`, `6` `VPK2Raw`. In `VZW1EdgeProxy.decodeVZW1PassthroughToPGDataRows`,
any chunk kind other than `Int64`, `Float64`, or `String` fails with
`ErrVZW1Corrupt`.

Memory safety: `ReadVZW1FrameInto` verifies magic, version, `headerCRC`, and
`payloadLen <= 16 MiB` before reserving buffer growth against `VZW1ConnBudget`
(enforcing `DefaultMaxConnMemBytes = 64 KiB` per connection and the lock-free
global `WireMemBudget` ceiling, returning `ErrVZW1BudgetExceeded` on breach).
`VZW1SharedDictCache` validates installed dictionaries via
`storeio.UnmarshalVPKTableDict` (0 B/conn). Missing referenced `dictID` returns
`ErrVZW1DictMissing`; sequence mismatch returns `ErrVZW1Sequence`.

### `VWF1`: Unified columnar wire frame (`internal/wire/frame.go`)

All integers are **little-endian**. `frameHeaderLen = 32`, `frameDirLen = 16`,
`frameMaxCols = 256`, `frameMaxRows = 1<<24`.

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VWF1"` (`0x56 0x57 0x46 0x31`) |
| 4 | 1 | `uint8` | Version, must equal `1` |
| 5 | 1 | `uint8` | Reserved, must equal `0` |
| 6 | 2 | `uint16` | `colCount` (`1..256`) |
| 8 | 4 | `uint32` | `rows` (`0..1<<24`) |
| 12 | 4 | `uint32` | `bodyLen` |
| 16 | 8 | `uint64` | `estDecoded` (checked against `memLimitBytes` **before** decoding) |
| 24 | 4 | `uint32` | Reserved, must equal `0` |
| 28 | 4 | `uint32` | Header CRC32C over `[0, 28)` |
| 32 | `bodyLen` | bytes | `colCount × 16 B` directory (`kind u8`, `enc u8`, `reserved u16=0`, `nullLen u32`, `dataOff u32`, `dataLen u32`) + payloads |
| `32+bodyLen` | 4 | `uint32` | Body CRC32C over `[32, 32+bodyLen)` |

`ColKind`: `1` `Int64`, `2` `Float64`, `3` `Bool`, `4` `Bytes`.
`ColEncoding`: `0` `Raw`, `1` `Const`, `2` `RLE`, `3` `FOR`, `4` `Dict`,
`5` `RANS` (`VRA1`), `6` `Shred` (`GSH1`). `TranscodeToPGv3DataRowsInto`
(`internal/wire/pgv3_transcode.go`) converts decoded `VWF1` frames to PGv3
`DataRow` messages. Currently **library/test only**.

---

## 4.8 Native SQL TCP Wire v1 (`VD`)

The native SQL TCP wire protocol is implemented in
[`remote_wire.go`](../../remote_wire.go) (`ServeRemote` / Go client in
[`remote.go`](../../remote.go)) — not in `gateway/`, whose `replicated_native*.go`
files implement internal cluster replication. It has no login, role selection,
or TLS upgrade handshake; callers supply an already-authenticated stream.

| Offset | Bytes | Type | Meaning |
| ---: | ---: | --- | --- |
| 0 | 2 | ASCII | Magic `"VD"` (`0x56 0x44`) |
| 2 | 1 | `uint8` | Version `1` |
| 3 | 1 | `uint8` | Request opcode (`1..14`, high nibble = cursor preview tag) or response status (`0` = OK, `1..26`, `255`) |
| 4 | 4 | `uint32` LE | Body length excluding this 8-byte header (`<= remoteLimit = 16 MiB`) |
| 8 | `size` | bytes | Body (responses always start with 1-byte session state: `0` idle, `1` in tx, `2` failed tx, `3` closed) |

There is no checksum, padding, or request ID (one request in flight per
direction). `CancelJob` (opcode `14`) carries a **big-endian** `uint64` job ID;
all other integers are little-endian. Result cells are JSON values bounded by
`maxRemoteCells = 1<<20` (`rowCount <= maxRemoteCells / max(1, colCount)`).
For the full opcode table, argument type tags (`0..10`), cursor previews, and
error status codes (`1..26`, `255`), see
[Native SQL wire format](../reference/native-wire.md).

---

## 4.9 Hard Limits, Memory Budgets, and Failure Modes

| Limit / Constant | Value | Scope | Failure Mode |
| --- | --- | --- | --- |
| `maxStartupPacket` | `10,000` B | `pgwire.Server` startup | Connection closed / `08P01` |
| `sotaWireMaxStartupBytes` | `65,536` B | `ServeSOTAWireConn` startup | `ErrSOTAWireFrameLimit` |
| `maxMessageBody` | `16 MiB` | PGv3, `VBPW`, `VZW1`, `VD` frames | `08P01` / `ErrSOTAWireFrameLimit` / `ErrVZW1Corrupt` / `ErrRemoteLimit` |
| `retainedBuffer` | `64 KiB` | Per-session PGv3 read/write buffer cap | Oversized buffer released after message/flush |
| `maxIdentifier` | `256` B | Statement/portal names (`VDB1` user/db too) | `08P01` / `ErrBinaryWireProtocol` |
| `maxStatements` / `maxPortals` | `1,024` | Per-session PGv3 object tables | `54000` |
| `maxSimpleStatements` | `1,024` | Statements inside one `'Q'` message | `54000` |
| `maxResultColumns` | `1,024` | PGv3 result width | `54000` |
| `maxParameters` | `32,767` | PGv3 `Bind` count (`int16` ceiling) | `08P01` |
| `maxPreparedInputBytes` / `maxPreparedBindBytes` / `maxPortalBytes` | `16 MiB` each | Per-session aggregate retention | `54000` |
| `SessionBaseBytes` | `256 KiB` | Reserved from `nodemem.Connections` on startup | `FATAL` `53200` |
| `SessionWorstCaseBytes` | `80 MiB` | `5 × 16 MiB` (body + prepared + bind + portal + `DataRow`) | Reported by node memory plan |
| `maxErrorFieldBytes` | `4 KiB` | `ErrorResponse` diagnostic strings | UTF-8-safe truncation with `"..."` |
| `maxProtocolErrorTreeNodes` | `1,024` | `pgError` unwrap cycle check | `XX000` (`invalidErrorTree`) |
| `DefaultMaxConnMemBytes` | `64 KiB` | Per-connection `VZW1ConnBudget` cap | `ErrVZW1BudgetExceeded` |
| `vbpMaxCols` / `vbpMaxQueries` / `vbpMaxTotalValues` | `256` / `65,535` / `1<<20` | `VBPW` batch dimensions | `ErrVBPLimit` |
| `vbpRingCap` / `vbpArenaCap` / `vbpMaxDictVal` | `1,024` / `128 KiB` / `4,096` B | `VBPSession` ring dictionary | FIFO eviction; `ErrVBPDesync` on stale ref |
| `pipeDMLMaxBatch` / `DirectInsertMaxParams` | `16` / `8` | `VDB1` inline DML batching | Falls back to single execution / error |
| `directPipelineDepth` | `16` | PGv3 in-flight async autocommit writes | Bounds concurrency to pool lane count |
| `maxRemoteCells` | `1<<20` | Native `VD` query reply cells | `ErrRemoteLimit` |

---

## 4.10 Source Map

| Topic | Source File(s) and Key Symbols |
| --- | --- |
| PGv3 server, defaults, keepalive, lifecycle | [`pgwire/server.go`](../../pgwire/server.go) (`Server`, `Options`, `NewServerWithBackend`, `BeginDrain`, `Close`) |
| PGv3 tags, OIDs, limits, memory constants | [`pgwire/proto.go`](../../pgwire/proto.go) (`maxMessageBody`, `maxStartupPacket`, `SessionBaseBytes`, `SessionWorstCaseBytes`) |
| PGv3 reader, `fields` cursor, writer | [`pgwire/reader.go`](../../pgwire/reader.go) (`reader`, `fields`), [`pgwire/writer.go`](../../pgwire/writer.go) (`writer`), [`pgwire/message.go`](../../pgwire/message.go) (`frontendMessage`, `decodeFrontend`, `formatFor`) |
| Startup, TLS, `_vibedb_wire` negotiation, `nodemem` | [`pgwire/session_auth.go`](../../pgwire/session_auth.go) (`startup`, `negotiate`, `startupParameter`, `reportParameters`, `serveSOTAWireUpgrade`, `reserveConnMem`, `syncConnMem`) |
| SCRAM-SHA-256 and Trust authentication | [`pgwire/scram.go`](../../pgwire/scram.go) (`Trust`, `SCRAM`, `NewVerifier`, `scramAuth`, `parseClientFirst`, `parseClientFinal`) |
| Simple query state machine & command tags | [`pgwire/session_simple.go`](../../pgwire/session_simple.go) (`simpleQuery`, `preflightSimpleQuery`, `runSimple`, `appendRuntimeCommandTag`) |
| Extended query, portal lifecycle, error recovery | [`pgwire/extended.go`](../../pgwire/extended.go) (`extended`, `rejectExtended`, `finishExtendedBatch`, `handleParse`, `handleBind`), [`pgwire/session_extended.go`](../../pgwire/session_extended.go) (`execute`, `executeRuntimeQuery`, `sendRuntimeRows`), [`pgwire/extended_bind.go`](../../pgwire/extended_bind.go) (`bindParameter`) |
| Direct pipeline async DML & standalone pipeline batch | [`pgwire/session_extended_direct_pipeline.go`](../../pgwire/session_extended_direct_pipeline.go) (`directPipelineDepth`, `directPooledSession`), [`pgwire/pipeline_batch.go`](../../pgwire/pipeline_batch.go) (`ExecutePipelinedBatchInto`, `PipelineWriteBatchExecutor`) |
| `RowDescription` OID & `attnum` enrichment | [`pgwire/rowdesc_oid.go`](../../pgwire/rowdesc_oid.go) (`rowDescCatalog`, `pgCatalogOIDAlloc`, `lookupTableColumn`) |
| Error/Notice encoding & SQLSTATE classification | [`pgwire/pgerror.go`](../../pgwire/pgerror.go) (`pgError`, `errorResponse`, `asPGError`, `asPGErrorIn`, `errorTreeAcyclic`), [`pgwire/pgerror_repl.go`](../../pgwire/pgerror_repl.go), [`pgwire/pgerror_norepl.go`](../../pgwire/pgerror_norepl.go) |
| `PGCOPY` binary & text/CSV `COPY` | [`pgwire/copy.go`](../../pgwire/copy.go), [`pgwire/copy_binary.go`](../../pgwire/copy_binary.go) (`copyBinaryDecoder`, `resolveCopyBinaryKind`, `convertCopyBinaryFieldSlot`, `appendCopyBinaryCell`), [`pgwire/copy_from.go`](../../pgwire/copy_from.go), [`pgwire/copy_to.go`](../../pgwire/copy_to.go), [`pgwire/copy_export_direct.go`](../../pgwire/copy_export_direct.go) (`BackendCopyDirectExporter`) |
| `VDB1` compact native binary wire | [`pgwire/binary_wire.go`](../../pgwire/binary_wire.go) (`binaryWireMagic`, `binaryStartup`, `binaryLoop`, `tryBinaryExecInline`, `tryBinaryDMLInline`, `BinaryClient`, `DialBinary`), [`pgwire/session.go`](../../pgwire/session.go) (`serve`), [`pgwire/reactor.go`](../../pgwire/reactor.go) |
| `CWPT` passthrough & pushdown framing | [`internal/colwire/passthrough.go`](../../internal/colwire/passthrough.go) (`PassthroughDecoder`, `AppendPassthroughBatch`), [`internal/colwire/passthrough_pushdown.go`](../../internal/colwire/passthrough_pushdown.go), [`pgwire/cwpt_direct.go`](../../pgwire/cwpt_direct.go) (`CWPTDataRowWriter`), [`pgwire/backend.go`](../../pgwire/backend.go) (`BackendRows.SetCWPTStream`), [`gateway/pgwire_query.go`](../../gateway/pgwire_query.go) |
| `CSBA`, `CSB2`, `CSD1`, `CSW1` | [`pgwire/csba.go`](../../pgwire/csba.go) (`IsCSBA`, `ParseCSBAFrame`, `csbaStreamState`), [`pgwire/csb2_direct.go`](../../pgwire/csb2_direct.go) (`CSB2DataRowWriter`), [`internal/colwire/stream_frame_v2.go`](../../internal/colwire/stream_frame_v2.go) (`StreamBatchEncoder`, `StreamBatchDecoder`), [`internal/colwire/stream_dict.go`](../../internal/colwire/stream_dict.go) (`StreamDictEncoder`) |
| `VRS1` direct PGv3 writer | [`pgwire/vrs1_direct.go`](../../pgwire/vrs1_direct.go) (`tryExecuteDirectPGv3`), [`gateway/pgwire_direct.go`](../../gateway/pgwire_direct.go) (`*postgresStatement`) |
| Binary stripe blit & `ColwireDataRowWriter` | [`pgwire/binary_blit.go`](../../pgwire/binary_blit.go) (`BlitBinaryDataRowsInto`), [`pgwire/colwire_direct.go`](../../pgwire/colwire_direct.go) (`ColwireDataRowWriter`, `AppendColumnarFrame`) |
| `UCT1` & `LateMatDataRowWriter` (library/test only) | [`internal/colwire/uct1_frame.go`](../../internal/colwire/uct1_frame.go) (`EncodeUCT1BatchInto`, `DecodeUCT1BatchInto`), [`pgwire/latemat_direct.go`](../../pgwire/latemat_direct.go) (`LateMatDataRowWriter`) |
| Standalone `_vibedb_wire` loops | [`pgwire/session_wire.go`](../../pgwire/session_wire.go) (`ServeSOTAWireConn`, `HandlePipelinedOrVBP`, `serveVBPLoop`, `servePGv3PipelineLoop`) |
| `VBPW` codec, ring dictionary, and client | [`pgwire/vbp_wire.go`](../../pgwire/vbp_wire.go) (`EncodeVBPRequestInto`, `DecodeVBPRequestViewInto`, `EncodeVBPResponseInto`, `DecodeVBPResponseViewInto`, `ExecuteVBPBatchInto`), [`pgwire/vbp_session.go`](../../pgwire/vbp_session.go) (`VBPSession`, `VBPScratch`, `commitVBPSession`), [`pgwire/vbp_client.go`](../../pgwire/vbp_client.go) (`VBPClient`, `DialVBP`) |
| `VZW1` tunnel, memory budget, and edge proxy | [`pgwire/vzw1_edge_tunnel.go`](../../pgwire/vzw1_edge_tunnel.go) (`WireMemBudget`, `VZW1ConnBudget`, `VZW1SharedDictCache`, `EncodeVZW1PassthroughInto`, `OpenVZW1FrameInto`, `ReadVZW1FrameInto`, `VZW1EdgeProxy`) |
| `VWF1` unified wire frame (library/test only) | [`internal/wire/frame.go`](../../internal/wire/frame.go) (`EncodeFrameInto`, `DecodeFrameInto`), [`internal/wire/pgv3_transcode.go`](../../internal/wire/pgv3_transcode.go) (`TranscodeToPGv3DataRowsInto`) |
| Native SQL TCP wire v1 (`VD`) | [`remote_wire.go`](../../remote_wire.go) (`packet`, `remoteErrors`), [`remote.go`](../../remote.go), [`docs/reference/native-wire.md`](../reference/native-wire.md) |
