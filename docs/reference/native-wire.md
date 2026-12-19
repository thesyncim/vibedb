# Native SQL wire format, version 1

[Documentation](../README.md) / [Reference](README.md) · [Choose a protocol](protocols.md) · [Go client](../api/native-tcp.md)

Use this page to decode a capture or implement a client for
[`ServeRemote`](../../remote_server.go). Pin both ends to the same VibeDB
revision. The version byte identifies the framing. It does not negotiate
the SQL dialect, metadata enums or storage format.

**Authenticate the stream before the first frame.** The application supplies
a connected stream and a dedicated, authorized database session per client.
On an untrusted network use TLS with peer verification. There is no login,
encryption, role selection or TLS upgrade in the native handshake.

## A complete exchange

The client sends one request and waits for one reply. There are no request
IDs. The following trace opens a session, starts a read-only transaction at
Read Committed and rolls it back. Each line is a complete frame in hex.
The vertical bar separates the header from the body.

```text
client  56 44 01 01  00 00 00 00 |
server  56 44 01 00  02 00 00 00 | 00 01
client  56 44 01 06  02 00 00 00 | 01 01
server  56 44 01 00  01 00 00 00 | 01
client  56 44 01 08  00 00 00 00 |
server  56 44 01 00  01 00 00 00 | 00
```

The first reply says the session is idle and supports cursor previews.
The next two replies show the session entering and leaving a transaction.
Close the stream to end the session. The server closes its database
session, releases prepared statements and rolls back any open transaction.

## Frame layout

All integer fields are little-endian except the job ID in `CancelJob`.
Offsets start at zero. There is no padding, checksum or message terminator.

| Offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 2 | ASCII `VD` |
| 2 | 1 | Version `01` |
| 3 | 1 | Request opcode or response status |
| 4 | 4 | Unsigned body size in bytes, excluding this eight-byte header |
| 8 | size | Body, at most 16 MiB in either direction |

Read exactly eight header bytes, validate the size before allocating,
then read the entire body. A stream read can contain part of a frame or
several frames. Keep any following bytes for the next frame. The Go
client allows only one outstanding request and rejects extra reply bytes.

Every response body starts with a one-byte session state, including
errors. Save that byte before interpreting the rest of the response.

| State | Client action |
| ---: | --- |
| 0 | Idle. Issue a statement or begin a transaction. |
| 1 | In a usable transaction. |
| 2 | Failed transaction. Roll back to a valid savepoint or roll back the transaction. |
| 3 | Closed. Discard the connection and every statement ID. |

Status zero means success. For any other status the remaining bytes are
the error message, truncated to 65,536 bytes, with no length prefix.
See [error handling](#error-handling) before retrying a write.

## Operations

The table uses **decimal** opcodes. Send Hello exactly once as the first
frame. Start with the high four bits clear. Only clients using
[previews](#optional-cursor-previews) need to change them.

`raw` consumes the rest of the body. `bytes` means a u32 byte count followed
by that many bytes. `text` uses the same layout for a string. A flag is one
byte, zero or one. Empty means zero bytes after the mandatory response
state, or zero body bytes for a request.

| Code | Operation | Request body | Success after state |
| ---: | --- | --- | --- |
| 1 | Hello | Empty | Feature byte, absent on older servers |
| 2 | Prepare | Raw SQL | Raw JSON descriptor |
| 3 | Release | u32 statement ID | Empty |
| 4 | Query | Execution | Rows and optional portal list |
| 5 | Exec | Execution | i64 affected rows |
| 6 | Begin | Read-only flag, u8 isolation | Empty |
| 7 | Commit | Empty | Empty |
| 8 | Rollback | Empty | Empty |
| 9 | Savepoint | Raw name | Empty |
| 10 | RollbackTo | Raw name | Empty |
| 11 | ReleaseSavepoint | Raw name | Empty |
| 12 | Tables | Empty | Raw JSON array of [TableInfo](../../sql/driver/introspect.go) |
| 13 | Jobs | Empty | Raw JSON array of [Info](../../internal/dbjob/jobs.go) |
| 14 | CancelJob | **Big-endian** u64 job ID | Flag indicating acceptance |

Isolation codes are 0 for default, 1 for Read Committed, 2 for Repeatable
Read and 3 for Serializable. Check the backend's supported modes.
A successful cancellation request can precede completion. Poll Jobs for
the terminal state. Preserve unsigned 64-bit job IDs when parsing JSON.
A nil Go slice encodes as JSON `null`.

## Prepare and execute

Prepare sends the SQL itself, with no inner length. The descriptor uses
Go's JSON field names. Keep at least `ID`, `Rows` and `Names` until release.

| Field | Use |
| --- | --- |
| `ID` | Nonzero u32 scoped to this connection |
| `Statement`, `Rows` | [Statement kind](../../sql/dml.go) and whether the statement returns rows |
| `Params` | Ordered objects with `Kind`, `Type`, `Position`, `TypePosition` and `TargetDefault` from the [driver](../../sql/driver/runtime.go) |
| `Names`, `Schema` | Result column names and [OutputColumn](../../query/plan.go) objects |

The server admits 1,024 live statements per connection. It assigns IDs
in increasing order and refuses new plans if the counter is exhausted.
Release an ID after closing its cursor. Never reuse an ID on a new stream.

Query and Exec share an execution body. Use Query for statements with
results, including writes with `RETURNING`.

```text
direct    u32(0)   text(SQL)   u32(argument_count)   argument ...
prepared  u32(ID)              u32(argument_count)   argument ...
```

Send at most 65,535 arguments. Each begins with a tag byte. SQL NULL,
an empty string and a raw JSON null have different encodings.

| Tag | Value | Following bytes |
| ---: | --- | --- |
| 0 | SQL NULL | None |
| 1, 2 | False, true | None |
| 3 | Signed integer | i64, two's complement |
| 4 | Floating point | IEEE 754 binary64, little-endian |
| 5 | String | text |
| 6 | Byte slice | bytes |
| 7 | Exact number | text of the decimal spelling |
| 8 | Raw JSON | bytes containing the JSON value |
| 9 | Unsigned integer | u64 |
| 10 | Timestamp | text in RFC3339Nano format, sent in UTC by the Go client |

For example, suppose statement 7 looks up a score by integer ID and
returns one column. Query it with 42. The reply contains the number 99.

```text
client  56 44 01 04  11 00 00 00 | 07 00 00 00  01 00 00 00  03 2a 00 00 00 00 00 00 00
server  56 44 01 00  0b 00 00 00 | 00  01 00 00 00  02 00 00 00  39 39
```

The request has 17 body bytes. The reply has 11, including the state.
The last two bytes are ASCII digits because result cells use JSON.

A capture of the [Go client](../../remote.go) on a server that advertises
previews shows the same reply and the same request body. Its opcode byte
is `14`, because that client sets the [preview](#optional-cursor-previews)
nibble on every Query.

## Decode a query reply

1. Read the session state and check the status.
2. For a direct query, read the description below. For a prepared query,
   use the saved descriptor. A prepared reply starts immediately with
   the row count after the state.
3. Read the u32 row count. The column count is the number of names.
   Reject a row count above `1,048,576 / max(1, column_count)` before
   multiplying counts or reserving space.
4. Read one nonempty `bytes` value per cell in row order. Each is a
   [JSON value](../../query/result.go). Decode numbers without losing
   precision. JSON `null` occupies four payload bytes.
5. If bytes remain on an initial query, decode the portal list below.
   Reject trailing data elsewhere.

```text
description  u32(name_count)   text(name) ...
             u32(schema_count) column ...
column       text(header) u32(ordinal) u16(type) u8(reduction)
             u8(representation) u8(timestamp_kind) flag(is_timestamp)
```

Both description counts are bounded by 65,535. Interpret the metadata
using the pinned [query package](../../query/plan.go). A single result must
fit in one reply. To page through a large cursor use bounded SQL
`FETCH FORWARD` requests within the transaction.

## Optional cursor previews

A procedure can return one row in an active transaction and export
between one and eight named cursors. In that case the server appends a
u32 count followed by that many unique, nonempty `text` names. No list
means no count field. A basic client can leave the opcode unchanged and
issue a direct `FETCH ALL FROM "name"` for each cursor in order. Double
embedded double quotes in the identifier. Keep the transaction open.

Bit zero in the Hello feature byte advertises previews. An absent byte
means no previews. To use them, set the Query opcode's high nibble to 1
(`0x14` for Query). After the name list, read length-prefixed `bytes`
records until the end of the frame. Each record contains a description,
row count and cells, without another header, state or portal list.
These records cover a consecutive prefix of the names and use at most
8 KiB total, including lengths. Stop at the first missing preview and
fetch the remaining results normally.

Reading a preview locally must advance the matching server cursor.
On the next request, set the high nibble to one plus the number of
consecutive previews consumed. For example, after consuming two previews,
send `0x34` for the next Query or `0x37` for Commit. Acknowledge only
consumed sets. The server applies the acknowledgement before the new
operation. A tag of 1 is valid only on Query or Release. A plain Release
while previews are pending preserves the offer. An exact direct fetch
with zero arguments lets the server advance the current result without
recompiling SQL. See the [preview tests](../../remote_preview_test.go).

## Error handling

An invalid frame header, excessive frame size or missing or repeated
Hello can close the stream without a reply. A well-framed request can
return a nonzero status and a valid state. Use the status for decisions.
The text is diagnostic and may change.

| Status | Meaning, in code order |
| --- | --- |
| 1, 2 | Protocol error, session or frame limit |
| 3 | Duplicate primary key |
| 4–6 | No transaction, transaction active, transaction failed |
| 7–9 | Prepared statement closed, session closed, cursor open |
| 10, 11 | Canceled, deadline exceeded |
| 12, 13 | Unknown commit outcome, transaction conflict |
| 14–16 | Unique violation, foreign key violation, read-only transaction |
| 17–19 | Table missing, table exists, savepoint missing |
| 20–23 | Unsupported isolation, transaction too large, DDL in transaction, unsupported transaction lane |
| 24 | Unknown remote outcome |
| 25, 26 | Graph limit, invalid graph vertex |
| 255 | Unclassified server error |

**A lost reply can hide a committed write.** The [Go client](../../remote.go)
closes the stream on cancellation during a request. It reports an unknown
outcome on a transport failure during Query, Exec or Commit. Even a Query
limit error can follow a published `RETURNING` mutation. Reconcile against
application state before resubmitting. The protocol provides no automatic
reconnect or deduplication token.

Use the [codec](../../remote_wire.go), [server](../../remote_server.go),
[preview encoder](../../remote_preview.go) and
[malformed-frame tests](../../remote_protocol_test.go) to check a decoder.
