# Protocols and wire formats

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Go applications that manage their own connections can use the
[native SQL protocol](native-wire.md). PostgreSQL tools and drivers
connect to the [PostgreSQL listener](../api/pgwire.md). The gateway
JSON listener and binary replica service both reject a native SQL
`Hello`.

## Protocol map

| Client or operation | Endpoint | First exchange |
| --- | --- | --- |
| In-process SQL | `vibedb` or `sql/driver` | Direct Go calls |
| Remote Go session | `ServeRemote` on an application-provided stream | Authenticate the stream, then send [Hello](native-wire.md#a-complete-exchange) |
| `psql`, JDBC or Bun | Embedded or gateway pgwire | PostgreSQL v3 startup, optionally preceded by SSLRequest |
| Routed requests and cluster administration | Gateway client | Mutual TLS, ALPN `vibedb-gateway-client`, then canonical JSON lines |
| Replicated shard requests | RF3 service | Mutual TLS, ALPN `vibedb-shard-native`, then binary requests |
| Static shard SQL | `vibedb-shard serve` | Mutual TLS, ALPN `vibedb-shard-sql`, then binary SQL frames |
| Log replication and snapshot transfer | Raft peer | Separate `vibedb-raft-ordinary` and `vibedb-raft-snapshot` streams |
| Topology changes | Shard or gateway control | `vibedb-shard-control` or `vibedb-gateway-control` |
| Process health and metrics | HTTP monitoring listener | `GET /healthz`, `/readyz` or `/metrics` (Prometheus 0.0.4) |

A successful health probe leaves authentication, routing and SQL
untested. Run a query through the application listener with the
application identity to verify the complete path.

## PostgreSQL wire adapter

An embedded server binds clients to a local catalog. Restrict explicit
`Trust` to trusted loopback connections or Unix sockets. Configure TLS
and SCRAM-SHA-256 for network connections. A remote RF3 gateway
requires `PGTLSConfig` and `PGUsers`.

The RF3 gateway supports autocommit SQL writes. A replicated catalog
also supports interactive transactions across shards. The gateway
checks target row versions before applying updates and deletes.
Check [write forms and transaction limits](../api/pgwire.md#writes-on-the-cluster-endpoint)
before selecting a batch size.

## Gateway newline-delimited JSON

Send one canonical JSON object per line. Each request can occupy up
to 1 MiB including the newline. Cluster control responses have a
separate 4 MiB limit. Use the encoder for the operation. Some decoders
require exact field order and spelling. Reformatting can invalidate
a request.

### Row reads

Use `query` for routed SQL projections, including `SELECT *`. Use `get`
for one RF3 storage key. Replace `KEY` with the key encoded in unpadded
URL-safe base64.

```json
{"op":"get","table":"documents","key":"KEY","consistency":"linearizable"}
```

With `at_least_applied`, supply the exact `route_id` and `applied` floor.
A replica that meets the floor can still lag the latest commit.

Use `read_batch` for complete rows by primary key. Select `"$doc"`
and bind every key column by equality, even for declared SQL tables.
`max_result_bytes` bounds the entire reply.

```json
{"op":"read_batch","class":"interactive","max_result_bytes":65536,"statements":[{"sql":"SELECT \"$doc\" FROM documents WHERE id = ?","params":[{"kind":"string","text":"doc-7"}]}]}
```

`found[i]` and `documents[i]` correspond to statement `i`. A missing
key yields `false` and `null`. The `observations` array records one
position per Raft group. Groups can observe different points in time.

### Writes and outcome recovery

`exec` accepts a single-owner SQL write. The gateway rejects scatter
writes on this path. It rejects decoded `put` and `delete` requests
before storage I/O.

**Preserve the identity and encoded bytes of each durable RF3 batch.**
A new request after a lost reply can apply the change twice.

1. Open a lane with `issuer_open`. Save the installation ID, issuer
   epoch, lane ordinal and grant digest.
2. Set the first 16 hex digits of `request_id` to the begin time in
   Unix nanoseconds at first issue. Generate the remaining digits
   randomly. The gateway rejects a zero begin time or one more than
   500 ms ahead of its clock.
3. Persist the encoded `exec_batch` before sending it. Its identity
   fields are `request_id`, `installation_id`, `issuer_epoch`,
   `lane_ordinal`, `grant_digest` and `issuer_sequence`.
4. On `outcome_unknown`, replay the exact bytes with the original
   identity. A reply cannot report both `committed` and `outcome_unknown`.
5. Save the terminal result before sending `ack_exec_batch` with the
   acknowledgement capability. Follow the [recovery contract](../design/exactly-once-writes.md)
   when restarting an issuer.

### Cluster operations

| Operation | Request names |
| --- | --- |
| Measurements | `metrics` |
| Backup lifecycle | `backup`, `backup_status`, `backup_list`, `backup_release` |
| Cluster control envelope | `cluster_nodes`, `cluster_join`, `cluster_rebalance`, `cluster_decommission`, `cluster_status` |
| Forward schema changes to another gateway | `ddl_forward` |

## RF3 native service and static shard

Shard frames start with a one-byte tag followed by a **big-endian**
32-bit length. The length includes its own four bytes and excludes the
tag. A 20-byte body has a length field of 24 and a total frame size of
25 bytes. The first body byte is the wire version, currently 1.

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

A compact request references a route handle scoped to the connection.
Retry with a full request if the server reports an unknown or evicted
handle. The [multiplexer](../../shardservice/replicated_mux_wire.go)
defaults to 256 in-flight operations and 256 route handles. Each limit
is configurable up to 4,096.

RF3 checks authorization and expected serving state before execution.
Linearizable reads use a leader ReadIndex or quorum read authority.
Static SQL can capture mutation candidates without applying changes.
Optional marker `0xdc` carries keys and old documents. Marker `0xe4`
carries before and after images.

### Live graph probes

Upgrade shard readers before sending RF3 SQL extensions. Field ordinals
start at one. Zero omits the field.

| Marker | Fields in wire order |
| --- | --- |
| `0xec` | Relation ID (u32), source and target ordinals (two u16s), schema hash (u64), packed IDs and an inclusive resume key |
| `0xed` (optional) | Weight and filter ordinals (two u16s) and a length-prefixed text value |
| `0xee` (optional) | Edge projection flags and ordinal (u32), then a length-prefixed predicate |

`0xee` follows the projection when `0xed` is present. Bits 0–15 of
the u32 hold the edge key ordinal. Bit 16 selects grouped weights.
Higher bits are reserved. A nonempty predicate contains the table
alias, one NUL byte and the SQL expression.

The reply contains one `bytea` cell. Numeric fields in the cell use
**little-endian** encoding.

- An ungrouped record starts with the destination (u32). The optional
  weight (u64) precedes the optional signed edge key (i64).
- A grouped block starts with the weights for up to eight records.
  The destinations and their optional keys follow. Only the final
  block can contain fewer than eight records.
- The resume key and a u32 trailer follow the records. The low 16 bits
  encode the key length. The high 16 bits count completed sources.
  See the [page decoder](../../internal/graphwalk/probe.go).

## Placement tuple identity

Use the codec and bucket width that built the catalog. Tuple codec v1
accepts one to eight scalar fields. Each field starts with a tag byte.

| Tag | Field | Encoding |
| --- | --- | --- |
| `0x30` | Exact JSON number | Order-preserving base-100 decimal |
| `0x40` | String | Raw bytes with each `00` written as `00 ff`, ended by `00 00` |

The codec never emits tag `0x00`. A zeroed buffer cannot represent a
field. Encoded tuples compare bytewise in tuple order. Numbers precede
strings. Numbers sort by value and strings by byte. The values `5`,
`5.0` and `5e0` have identical encodings. Zero and negative zero also
encode identically. The codec rejects booleans, nulls, arrays and objects.

Native mapper v1 hashes the canonical tuple with xxHash64. The high
8–24 bits select a [virtual bucket](../../distribution/bucket.go).
The default width of 20 gives 1,048,576 buckets. Rebuild placement
artifacts after changing the tuple encoding or mapper parameters.

## TLS, build gate, and control protocols

Cluster services use mutual TLS 1.3. The negotiated ALPN selects a
traffic class. A critical 48-byte [peer certificate](../../internal/rafttransport/identity.go)
extension contains the cluster ID, cluster incarnation and node ID
in that order. Each field occupies 16 bytes. DNS names and common
names do not establish peer identity.

After TLS, peers exchange a fixed 104-byte [build preface](../../internal/buildgate/preface.go).
Use the same Git revision throughout the cluster. On negotiation failure,
compare identities, ALPN and the preface fields before diagnosing SQL.

| Byte range, inclusive | Value |
| --- | --- |
| 0–7 | ASCII `VDBGATE` followed by a zero byte |
| 8–23 | Wire grammar ID |
| 24–39 | Disk grammar ID |
| 40–71 | Provided capabilities, four big-endian u64 words |
| 72–103 | Required capabilities in the same layout |

Split control uses one stream per request. Requests start with
`VBSPLIT` and a zero byte. Responses start with `VBSDONE` and a zero
byte. A **little-endian** u32 body size follows either prefix.
Fixed fields occupy 168 bytes per request or 104 bytes per response.
These sizes include the length field for the canonical JSON payload.
The payload limit is 1 MiB.

`Accepted` confirms that a durable record exists for the step.
`Retry` leaves execution uncertain.

## Source map

- [Wire protocols, binary COPY, and transport negotiation](../formats/wire-protocols.md) — PGv3, `VDB1`, `VWF1`, `PGCOPY`, and `_vibedb_wire` handshake.
- [Distributed exchange and replication binary formats](../formats/distributed-and-replication.md) — `VCR1`, `VZT1`, and `XCB2`.

| Component | Implementation |
| --- | --- |
| JSON envelope and point reads | [Gateway dispatcher](../../internal/gatewayruntime/serve.go), [request decoder](../../internal/gatewayruntime/serve_request_wire.go), [key format](../../internal/gatewayruntime/data_wire.go) |
| Durable writes | [Open](../../internal/gatewayruntime/issuer_open_wire.go), [execute](../../internal/gatewayruntime/durable_exec_batch_wire.go), [acknowledge](../../internal/gatewayruntime/exec_batch_ack_wire.go) |
| Replica frames and placement | [SQL codec](../../shardservice/codec.go), [RF3 codec](../../shardservice/replicated_wire.go), [placement](../../distribution/) |
| Operator requests | [Cluster control](../../internal/clustercontrol/control.go), [split control](../../shardcontrol/protocol.go), [TLS profiles](../../internal/servicetls/) |
