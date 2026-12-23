# Which protocol should I use?

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

For a Go application that owns its connections, use the
[native SQL protocol](native-wire.md). For an existing PostgreSQL tool or
driver, use the [PostgreSQL listener](../api/pgwire.md). The gateway's
JSON listener and the binary replica service serve different clients.
Sending a native SQL Hello to either will fail.

## Protocol map

| What you want to do | Endpoint | First exchange |
| --- | --- | --- |
| Query in process | `vibedb` or `sql/driver` | Direct Go calls |
| Run a remote Go session | `ServeRemote` on an application-provided stream | Authenticate the stream, then send [Hello](native-wire.md#a-complete-exchange) |
| Use psql, JDBC or Bun | Embedded or gateway pgwire | PostgreSQL v3 startup, optionally preceded by SSLRequest |
| Send routed requests or administer a cluster | Gateway client | Mutual TLS, ALPN `vibedb-gateway-client`, then canonical JSON lines |
| Contact a replicated shard | RF3 service | Mutual TLS, ALPN `vibedb-shard-native`, then binary requests |
| Execute SQL on a static shard | `vibedb-shard serve` | Mutual TLS, ALPN `vibedb-shard-sql`, then binary SQL frames |
| Replicate logs or transfer snapshots | Raft peer | Separate `vibedb-raft-ordinary` and `vibedb-raft-snapshot` streams |
| Coordinate topology changes | Shard or gateway control | `vibedb-shard-control` or `vibedb-gateway-control` |
| Check a process | HTTP monitoring listener | `GET /healthz`, `/readyz` or `/metrics` (Prometheus 0.0.4) |

A successful health probe does not exercise authentication, routing or
SQL. To test the complete path, run a query through the intended listener
with the application identity.

## PostgreSQL wire adapter

An embedded server binds clients to a local catalog. Use explicit
`Trust` only within a trusted loopback or Unix socket boundary. For
network connections configure TLS and SCRAM-SHA-256. A remote RF3
gateway requires `PGTLSConfig` and `PGUsers`.

The RF3 gateway can run autocommit SQL writes and, with the replicated
catalog, interactive transactions spanning shards. It checks the
versions of rows targeted by updates and deletes before applying changes.
Check [write forms and transaction limits](../api/pgwire.md#writes-on-the-cluster-endpoint)
before selecting a batch size.

## Gateway newline-delimited JSON

Send one canonical JSON object per line. Keep each request within 1 MiB,
including the newline. Cluster control responses have a separate 4 MiB
limit. Use the encoder for the operation. Some decoders check exact field
order and spelling, so reformatting a request can invalidate it.

### Read a row

Use `query` for routed SQL projections, including `SELECT *`. Use `get`
for one RF3 storage key encoded in unpadded URL-safe base64. Replace
`KEY` with that encoding.

```json
{"op":"get","table":"documents","key":"KEY","consistency":"linearizable"}
```

With `at_least_applied`, supply the exact `route_id` and `applied` floor.
A replica meeting that floor can still be behind the latest commit.

Use `read_batch` to fetch complete rows by primary key. Select `"$doc"`
and bind every key column by equality, even for declared SQL tables.
Set `max_result_bytes` for the whole reply.

```json
{"op":"read_batch","class":"interactive","max_result_bytes":65536,"statements":[{"sql":"SELECT \"$doc\" FROM documents WHERE id = ?","params":[{"kind":"string","text":"doc-7"}]}]}
```

Match `found[i]` and `documents[i]` to statement `i`. A missing key yields
`false` and `null`. The `observations` array records a position for each
Raft group. The groups can observe different points in time.

### Write and recover a result

Use `exec` for a single-owner SQL write. The gateway rejects a scatter
write on this path. It also rejects decoded `put` and `delete` requests
before storage I/O.

For a durable RF3 batch, preserve the identity across retries.

1. Open a lane with `issuer_open`. Save the installation ID, issuer epoch,
   lane ordinal and grant digest.
2. Persist the encoded `exec_batch` before sending it. The identity fields
   are `request_id`, `installation_id`, `issuer_epoch`, `lane_ordinal`,
   `grant_digest` and `issuer_sequence`. The first 16 hex digits of
   `request_id` are the request's begin time, in Unix nanoseconds, taken
   once when the request is first issued. The rest is random. The gateway
   rejects a zero begin, and a begin more than its maximum clock offset
   (500 ms) ahead of its own clock.
3. If the result is `outcome_unknown`, replay the exact bytes with the
   original identity. Issuing a fresh request can apply the change twice.
   A reply cannot report both `committed` and `outcome_unknown`.
4. After saving the terminal result, send `ack_exec_batch` with the
   acknowledgement capability. Follow the [recovery contract](../design/exactly-once-writes.md)
   when restarting an issuer.

### Operate the cluster

Use `metrics` for measurements and `backup`, `backup_status`, `backup_list`
and `backup_release` for backup operations. The cluster control envelope
uses `cluster_nodes`, `cluster_join`, `cluster_rebalance`,
`cluster_decommission` and `cluster_status`. Gateways use `ddl_forward`
to route schema changes to another gateway.

## RF3 native service and static shard

Shard frames begin with a one-byte tag followed by a **big-endian**
32-bit length. The length includes its own four bytes and excludes the
tag. A body of 20 bytes therefore starts after a length field of 24,
and the complete frame occupies 25 bytes. The first body byte is the
wire version, currently 1.

| Request | Reply | Purpose |
| --- | --- | --- |
| `Q` | `R` | Static single-owner SQL at the leader |
| `P` | `A` | RF3 discovery, proposals and reads, including fenced SQL |
| `M` | `A` | Membership changes |
| `T`, `L` | `A` | Transaction and request-ledger recovery reads |
| `E`, `G` | `A` | Execution pin and route gate reads |
| `N`, `O` | `A` | Execution pin and open request scans |
| `X` | `Y` | Multiplexed full request with a stream ID |
| `C` | `Z` | Multiplexed compact request with a stream ID |

A compact request refers to a route handle on that connection. If the
server reports an unknown or evicted handle, retry with a full request.
The [multiplexer](../../shardservice/replicated_mux_wire.go) defaults to
256 in-flight operations and 256 route handles, each configurable up to
4,096.

RF3 checks authorization and the expected serving state before executing.
Linearizable reads use a leader ReadIndex or quorum read authority.
Static SQL can capture mutation candidates without applying changes.
The optional `0xdc` marker carries keys and old documents, and `0xe4`
carries before and after images.

### Live graph probes

Inside an RF3 SQL request, `0xec` introduces a relation ID (u32), source
and target ordinals (two u16s), schema hash (u64), packed IDs and an
inclusive resume key. The optional `0xed` extension adds weight and filter
ordinals (two u16s) and a length-prefixed text value. Ordinals start at
one. Zero omits that field. Upgrade shard readers before sending extensions.

Optional marker `0xee` follows the projection if present. Its u32 holds
the edge key ordinal in bits 0–15 and the grouped weight flag in bit 16.
Higher bits are reserved. A length-prefixed predicate follows, either empty
or the table alias, one NUL byte and the SQL expression.

The response is one bytea cell. Each record starts with a little-endian
u32 destination. An ungrouped weight adds a little-endian u64, followed
by the optional signed little-endian i64 edge key. In grouped mode each
block of up to eight records starts with all its weights, then the
destinations with their optional keys. Only the last block can be short.
A resume key and little-endian u32 trailer follow the records. The
low 16 bits give the key length and the high 16 bits count completed
sources. See the [page decoder](../../internal/graphwalk/probe.go).

## Placement tuple identity

Route using the same codec and bucket width that built the catalog.
Tuple codec v1 accepts one to eight scalar fields. Each field starts
with a tag byte.

| Tag | Field | Encoding |
| --- | --- | --- |
| `0x30` | Exact JSON number | Order-preserving base-100 decimal |
| `0x40` | String | Raw bytes with each `00` written as `00 ff`, ended by `00 00` |

Tag `0x00` is never written, so a zeroed buffer cannot pass for a field.
Encoded tuples compare bytewise in tuple order: numbers sort before
strings, numbers by value and strings by byte. The numbers `5`, `5.0`
and `5e0` map identically, as do zero and negative zero. Booleans,
nulls, arrays and objects cannot participate.

Native mapper v1 hashes the canonical tuple with xxHash64. The high
8–24 bits select a [virtual bucket](../../distribution/bucket.go).
The default width of 20 gives 1,048,576 buckets. Rebuild placement
artifacts when changing the tuple encoding or mapper parameters.

## TLS, build gate, and control protocols

Cluster services use mutual TLS 1.3. The negotiated ALPN selects a traffic
class. The [peer certificate](../../internal/rafttransport/identity.go)
has a critical 48-byte extension containing the cluster ID, cluster
incarnation and node ID in that order, each 16 bytes. DNS names and
common names do not establish peer identity.

After TLS, peers exchange a fixed 104-byte [build preface](../../internal/buildgate/preface.go).
Use the same Git revision throughout the cluster. If negotiation fails,
compare identities, ALPN and the following fields before debugging SQL.

| Byte range, inclusive | Value |
| --- | --- |
| 0–7 | ASCII `VDBGATE` followed by a zero byte |
| 8–23 | Wire grammar ID |
| 24–39 | Disk grammar ID |
| 40–71 | Provided capabilities, four big-endian u64 words |
| 72–103 | Required capabilities in the same layout |

Split control uses one stream per request. A request begins with
`VBSPLIT` and a zero byte, a response with `VBSDONE` and a zero byte.
Next comes a **little-endian** u32 body size. Fixed fields occupy
168 request bytes or 104 response bytes, including the length of the
canonical JSON payload. The payload can occupy up to 1 MiB. An
`Accepted` response proves the durable record for that step exists.
`Retry` leaves execution uncertain.

## Source map

Binary format specifications:

- [Wire protocols, binary COPY, and transport negotiation](../formats/wire-protocols.md) — `VBPW`, `VZW1`, `VTR1`, `PGCOPY`, and `_vibedb_wire` handshake.
- [Distributed exchange and replication binary formats](../formats/distributed-and-replication.md) — `VCR1`, `VZT1`, and `XCB2`.

| If you are checking | Read |
| --- | --- |
| JSON envelope and point reads | [Gateway dispatcher](../../internal/gatewayruntime/serve.go), [request decoder](../../internal/gatewayruntime/serve_request_wire.go), [key format](../../internal/gatewayruntime/data_wire.go) |
| Durable writes | [Open](../../internal/gatewayruntime/issuer_open_wire.go), [execute](../../internal/gatewayruntime/durable_exec_batch_wire.go), [acknowledge](../../internal/gatewayruntime/exec_batch_ack_wire.go) |
| Replica frames and placement | [SQL codec](../../shardservice/codec.go), [RF3 codec](../../shardservice/replicated_wire.go), [placement](../../distribution/) |
| Operator requests | [Cluster control](../../internal/clustercontrol/control.go), [split control](../../shardcontrol/protocol.go), [TLS profiles](../../internal/servicetls/) |
