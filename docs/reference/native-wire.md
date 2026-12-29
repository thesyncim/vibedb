# Native SQL wire format, version 1

[Documentation](../README.md) / [Reference](README.md) · [Choose a protocol](protocols.md) · [Go client](../api/native-tcp.md)

This specification documents the framing and message layout implemented by
[`ServeRemote`](../../remote_server.go) for decoding packet captures or
implementing clients. Both endpoints must run the same VibeDB revision: the
protocol version byte identifies the framing only and does not negotiate the
SQL dialect, metadata enums, or storage format.

**Authenticate the stream before the first frame.** The host application is
responsible for passing a connected stream and a dedicated, authorized
database session per client, using mutually verified TLS over untrusted
networks. The native handshake provides no login, encryption, role selection,
or TLS upgrade.

## A complete exchange

The protocol is strictly request-response with no request IDs: the client
sends one frame and waits for one reply. The hex trace below opens a
session, starts a read-only Read Committed transaction, and rolls it back.
Each line is a complete frame, with `|` separating the 8-byte header from
the body:

```text
client  56 44 01 01  00 00 00 00 |
server  56 44 01 00  02 00 00 00 | 00 01
client  56 44 01 06  02 00 00 00 | 01 01
server  56 44 01 00  01 00 00 00 | 01
client  56 44 01 08  00 00 00 00 |
server  56 44 01 00  01 00 00 00 | 00
```

The first reply reports that the session is idle (`00`) and advertises
cursor preview support (`01`); the next two replies show the session
entering (`01`) and leaving (`00`) a transaction. Closing the stream ends the
session, releases its prepared statements, and rolls back any open
transaction.

## Frame layout

All integer fields are little-endian except the job ID in `CancelJob`.
Offsets are zero-based, with no padding, checksum, or message terminator.

| Offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 2 | ASCII `VD` |
| 2 | 1 | Version `01` |
| 3 | 1 | Request opcode or response status |
| 4 | 4 | Unsigned body size in bytes, excluding this eight-byte header |
| 8 | size | Body, at most 16 MiB in either direction |

Readers should consume exactly eight header bytes, validate the body length
before allocating, and then read the full body. Because a stream read may
return a partial frame or span multiple frames, retain any leftover bytes
for the next frame. The Go client allows at most one request in flight and
rejects unexpected trailing bytes in a reply.

Every response body—including errors—begins with a one-byte session state
that callers should record before interpreting the remainder of the payload:

| State | Client action |
| ---: | --- |
| 0 | Idle. Issue a statement or begin a transaction. |
| 1 | In a usable transaction. |
| 2 | Failed transaction. Roll back to a valid savepoint or roll back the transaction. |
| 3 | Closed. Discard the connection and every statement ID. |

A status byte of `0` indicates success. For any nonzero status, the
remaining bytes carry an unprefixed error message truncated to 65,536 bytes.
Review [error handling](#error-handling) before retrying any write.

## Operations

Opcodes in the table below are **decimal**. Send `Hello` exactly once as
the opening frame, leaving the high four bits of the opcode byte clear
unless using [cursor previews](#optional-cursor-previews).

In the column descriptions, `raw` consumes the remainder of the body,
`bytes` denotes a `u32` byte count followed by that many bytes, and `text`
uses the same length-prefixed layout for UTF-8 strings. A flag is a single
byte (`0` or `1`), and "Empty" means zero body bytes in a request or zero
bytes after the mandatory session-state byte in a response.

| Code | Operation | Request body | Success after state |
| ---: | --- | --- | --- |
| 1 | Hello | Empty | Feature byte. Bit 0 advertises result previews, which a client must opt into on each request. |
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
| 13 | Jobs | Empty | Raw JSON array of [Info](../../pkg/dbjob/jobs.go) |
| 14 | CancelJob | **Big-endian** u64 job ID | Flag indicating acceptance |

Isolation codes are `0` (default), `1` (Read Committed), `2` (Repeatable
Read), and `3` (Serializable); verify which modes the target backend
supports. Because a `CancelJob` reply may confirm acceptance before the job
actually stops, poll `Jobs` until the terminal state appears. Preserve full
unsigned 64-bit precision when parsing job IDs, and note that a nil Go
slice encodes as JSON `null`.

## Prepare and execute

`Prepare` sends raw SQL text with no inner length prefix and returns a JSON
descriptor using Go's exported field names. Clients must retain at least
`ID`, `Rows`, and `Names` until the statement is released.

| Field | Use |
| --- | --- |
| `ID` | Nonzero u32 scoped to this connection |
| `Statement`, `Rows` | [Statement kind](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/dml.go) and whether the statement returns rows |
| `Params` | Ordered objects with `Kind`, `Type`, `Position`, `TypePosition`, and `TargetDefault` from the [driver](../../sql/driver/runtime.go) |
| `Names`, `Schema` | Result column names and [OutputColumn](../../query/plan.go) objects |

Each connection permits up to 1,024 live prepared statements. The server
assigns IDs monotonically and refuses further plans once the counter is
exhausted; release each ID after closing its cursor and never reuse an ID
across streams.

`Query` and `Exec` share the execution body layout below. Use `Query` for
any statement that produces rows, including writes with a `RETURNING`
clause.

```text
direct    u32(0)   text(SQL)   u32(argument_count)   argument ...
prepared  u32(ID)              u32(argument_count)   argument ...
```

Each request accepts at most 65,535 arguments, each prefixed with a tag
byte so that SQL `NULL`, empty strings, and raw JSON `null` remain distinct:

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

The trace below executes prepared statement `7` with a single integer
argument `42` and receives a single numeric result cell `99`:

```text
client  56 44 01 04  11 00 00 00 | 07 00 00 00  01 00 00 00  03 2a 00 00 00 00 00 00 00
server  56 44 01 00  0b 00 00 00 | 00  01 00 00 00  02 00 00 00  39 39
```

The request body is 17 bytes long, and the 11-byte reply body begins with
the session state (`00`), row count (`1`), and cell length (`2`), followed
by ASCII `99` because result cells are JSON-encoded. When capturing the
[Go client](../../remote.go) against a server that advertises previews, the
request body and reply match, except the request opcode byte is `14` because
the Go client sets the [preview](#optional-cursor-previews) nibble on every
`Query`.

## Decode a query reply

1. Read the session state byte and verify the response status.
2. For a direct query, parse the description block below; for a prepared
   query, reuse the cached descriptor, since a prepared reply starts directly
   with the row count after the state byte.
3. Read the `u32` row count, using the length of `Names` as the column
   count. Reject any row count exceeding `1,048,576 / max(1, column_count)`
   before multiplying counts or allocating buffers.
4. Read one nonempty `bytes` value per cell in row-major order, each holding
   a [JSON value](../../query/result.go). Decode numbers without losing
   precision, noting that JSON `null` occupies four payload bytes.
5. On an initial query, if bytes remain after the cells, decode the portal
   list described below; reject trailing bytes in all other replies.

```text
description  u32(name_count)   text(name) ...
             u32(schema_count) column ...
column       text(header) u32(ordinal) u16(type) u8(reduction)
             u8(representation) u8(timestamp_kind) flag(is_timestamp)
```

Both description counts are capped at 65,535. Interpret column metadata
against the pinned [query package](../../query/plan.go). Because a single
result must fit inside one reply frame, page through large cursors with
bounded SQL `FETCH FORWARD` requests within the transaction.

## Optional cursor previews

A procedure executing inside an active transaction can return one row and
export between one and eight named cursors. In that case, the server appends
a `u32` count followed by that many unique, nonempty `text` cursor names
(omitting the count entirely when there are no exported cursors). A basic
client can leave the opcode unchanged and fetch each cursor in order using
`FETCH ALL FROM "name"`, doubling any embedded double quotes while keeping
the transaction open.

Bit `0` of the `Hello` feature byte advertises preview support; an absent
byte indicates no preview support. To opt in, set the high nibble of the
`Query` opcode to `1` (`0x14`). Following the cursor name list, the server
appends length-prefixed `bytes` records through the end of the frame, each
containing a description, row count, and cells without an extra header,
state byte, or portal list. Those records cover a consecutive prefix of the
exported names and are capped at 8 KiB total (including length prefixes);
stop at the first unpreviewed cursor and fetch the rest normally.

Consuming a preview locally must advance the matching server cursor. On the
next request, set the high nibble to one plus the number of consecutive
previews consumed (for example, `0x34` for a `Query` or `0x37` for a
`Commit` after consuming two previews). Acknowledge only consumed sets; the
server applies the acknowledgement before executing the new operation. A
nibble value of `1` is valid only on `Query` or `Release`, and a plain
`Release` issued while previews are pending preserves the offer. An exact
direct fetch with zero arguments lets the server advance the current result
without recompiling SQL. See the [preview tests](../../remote_preview_test.go).

## Error handling

A malformed frame header, oversized body, or missing or repeated `Hello` can
close the stream without sending a reply. Well-framed failures return a
nonzero status byte paired with a valid session state; branch on the numeric
status code rather than the diagnostic message text, which may change.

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

**A lost reply can hide a committed write.** On cancellation during a
request, the [Go client](../../remote.go) closes the stream, and on a
transport failure during `Query`, `Exec`, or `Commit` it reports an unknown
outcome. Even a `Query` limit error can occur after a `RETURNING` mutation
has already been published. Because the protocol defines no automatic
reconnect or deduplication token, reconcile against application state before
resubmitting.

Use the [codec](../../remote_wire.go), [server](../../remote_server.go),
[preview encoder](../../remote_preview.go), and
[malformed-frame tests](../../remote_protocol_test.go) to validate custom
decoders.
