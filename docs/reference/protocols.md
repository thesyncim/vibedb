# Protocols and wire formats

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Go applications that manage their own connections can speak the
[native SQL protocol](native-wire.md), while PostgreSQL tools and drivers
connect to the [PostgreSQL listener](../api/pgwire.md). Both the gateway
JSON listener and the binary replica service reject a native SQL `Hello`
frame.

## Protocol map

| Client or operation | Endpoint | First exchange |
| --- | --- | --- |
| In-process SQL | `vibedb` or `sql/driver` | Direct Go calls |
| Remote Go session | `ServeRemote` on an application-provided stream | Authenticate the stream, then send [Hello](native-wire.md#a-complete-exchange) |
| `psql`, JDBC, or Bun | Embedded or gateway pgwire | PostgreSQL v3 startup, optionally preceded by SSLRequest |
| Routed requests and cluster administration | Gateway client | Mutual TLS, ALPN `vibedb-gateway-client`, then canonical JSON lines |
| Replicated shard requests | RF3 service | Mutual TLS, ALPN `vibedb-shard-native`, then binary requests |
| Static shard SQL | `vibedb-shard serve` | Mutual TLS, ALPN `vibedb-shard-sql`, then binary SQL frames |
| Log replication and snapshot transfer | Raft peer | Separate `vibedb-raft-ordinary` and `vibedb-raft-snapshot` streams |
| Topology changes | Shard or gateway control | `vibedb-shard-control` or `vibedb-gateway-control` |
| Process health and metrics | HTTP monitoring listener | `GET /healthz`, `/readyz`, or `/metrics` (Prometheus 0.0.4) |

Note that a passing HTTP health probe leaves authentication, routing, and SQL
execution untested. To verify the complete path, execute a query through the
application listener using the application's real identity.

## PostgreSQL wire adapter

An embedded server binds clients directly to a local catalog; restrict
explicit `Trust` authentication to trusted loopback connections or Unix
sockets and enable TLS with SCRAM-SHA-256 over networks. A remote RF3
gateway requires both `PGTLSConfig` and `PGUsers`.

The RF3 gateway supports autocommit SQL writes and, when backed by a
replicated catalog, interactive transactions across shards. Because the
gateway validates target row versions before applying updates and deletes,
review [write forms and transaction limits](../api/pgwire.md#writes-on-the-cluster-endpoint)
before choosing a batch size.

## Gateway newline-delimited JSON

Requests are encoded as one canonical JSON object per line, capped at 1 MiB
including the trailing newline; cluster control responses have a separate
4 MiB limit. Always produce messages using the encoder for the operation,
because several decoders check exact field order and spelling and may reject
reformatted JSON.

### Row reads

Use `query` for routed SQL projections (including `SELECT *`) and `get` for
reading a single RF3 storage key, replacing `KEY` with the unpadded
URL-safe base64 encoding of the key:

```json
{"op":"get","table":"documents","key":"KEY","consistency":"linearizable"}
```

With `at_least_applied`, supply the exact `route_id` and `applied` floor;
note that a replica satisfying the floor may still lag the latest commit.

Use `read_batch` to fetch complete rows by primary key. Select `"$doc"` and
bind every primary-key column by equality (even on declared SQL tables);
`max_result_bytes` bounds the entire reply:

```json
{"op":"read_batch","class":"interactive","max_result_bytes":65536,"statements":[{"sql":"SELECT \"$doc\" FROM documents WHERE id = ?","params":[{"kind":"string","text":"doc-7"}]}]}
```

Entries `found[i]` and `documents[i]` correspond to statement `i`, with a
missing key yielding `false` and `null`. The `observations` array reports
one position per Raft group, and different groups may observe different
points in time.

### Writes and outcome recovery

`exec` executes a single-owner SQL write and rejects scatter writes on this
path; decoded `put` and `delete` requests are rejected before any storage
I/O.

**Preserve the identity and encoded bytes of each durable RF3 batch.**
Issuing a fresh request after a lost reply can apply the same write twice:

1. Open a lane with `issuer_open`, saving the returned installation ID,
   issuer epoch, lane ordinal, and grant digest.
2. Encode the first 16 hex digits of `request_id` as the Unix-nanosecond
   begin time at initial issue, and generate the remaining digits randomly.
   The gateway rejects a zero begin time or one more than 500 ms ahead of
   its clock.
3. Persist the encoded `exec_batch` message before transmitting it. Its
   identity fields are `request_id`, `installation_id`, `issuer_epoch`,
   `lane_ordinal`, `grant_digest`, and `issuer_sequence`.
4. On `outcome_unknown`, replay those exact bytes with the original identity;
   no reply may report both `committed` and `outcome_unknown`.
5. Persist the terminal result before sending `ack_exec_batch` with the
   acknowledgement capability. Follow the
   [recovery contract](../design/exactly-once-writes.md) when restarting an
   issuer.

### Cluster operations

| Operation | Request names |
| --- | --- |
| Measurements | `metrics` |
| Backup lifecycle | `backup`, `backup_status`, `backup_list`, `backup_release` |
| Cluster control envelope | `cluster_nodes`, `cluster_join`, `cluster_rebalance`, `cluster_decommission`, `cluster_status` |
| Forward schema changes to another gateway | `ddl_forward` |

## RF3 native service and static shard

Shard frames begin with a one-byte tag followed by a **big-endian** 32-bit
length that includes its own four bytes and excludes the tag—so a 20-byte
body carries a length field of `24` and occupies 25 bytes on the wire. The
first body byte identifies the wire version (currently `1`).

| Request | Reply | Purpose |
| --- | --- | --- |
| `Q` | `R` | Static single-owner SQL at the leader |
| `P` | `A` | RF3 discovery, proposals, and reads, including fenced SQL |
| `M` | `A` | Membership changes |
| `T`, `L` | `A` | Transaction and request-ledger recovery reads |
| `E`, `G` | `A` | Execution pin and route gate reads |
| `N`, `O` | `A` | Execution pin and open request scans |
| `X` | `Y` | Multiplexed full request with a stream ID |
| `C` | `Z` | Multiplexed compact request with a stream ID |

Compact requests reference a connection-scoped route handle; if the server
reports an unknown or evicted handle, retry using a full request. The
[multiplexer](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_mux_wire.go) defaults to 256
in-flight operations and 256 route handles, each configurable up to 4,096.

RF3 validates authorization and the expected serving state before executing
a request. Linearizable reads use a leader `ReadIndex` or quorum read
authority. Static SQL can also capture mutation candidates without applying
them: optional marker `0xdc` carries keys and old documents, while marker
`0xe4` carries before and after images.

### Live graph probes

RF3 SQL extensions carry optional markers, so the gateway and every shard
must run matching builds. Field ordinals are one-based, with `0` omitting
the field:

| Marker | Fields in wire order |
| --- | --- |
| `0xec` | Relation ID (u32), source and target ordinals (two u16s), schema hash (u64), packed IDs, and an inclusive resume key |
| `0xed` (optional) | Weight and filter ordinals (two u16s) and a length-prefixed text value |
| `0xee` (optional) | Edge projection flags and ordinal (u32), then a length-prefixed predicate |

When `0xed` is present, `0xee` follows the projection. In the `u32` of
`0xee`, bits 0–15 hold the edge key ordinal, bit 16 selects grouped weights,
and higher bits are reserved. A nonempty predicate stores the table alias,
one NUL byte, and the SQL expression.

The reply contains a single `bytea` cell whose numeric fields are encoded
**little-endian**:

- An ungrouped record begins with the destination (`u32`), followed by the
  optional weight (`u64`) and optional signed edge key (`i64`).
- A grouped block begins with weights for up to eight records, followed by
  the destinations and their optional keys; only the final block may contain
  fewer than eight records.
- The resume key and a `u32` trailer follow the records, with the low 16
  bits encoding the key length and the high 16 bits counting completed
  sources. See the [page decoder](https://github.com/thesyncim/vibegraph/blob/v0.4.0/graphprobe/probe.go).

## Placement tuple identity

Always use the tuple codec and bucket width matching the target catalog.
Tuple codec v1 accepts one to eight scalar fields, each prefixed with a tag
byte:

| Tag | Field | Encoding |
| --- | --- | --- |
| `0x30` | Exact JSON number | Order-preserving base-100 decimal |
| `0x40` | String | Raw bytes with each `00` written as `00 ff`, ended by `00 00` |

Because the codec never emits tag `0x00`, a zeroed buffer cannot represent
a field. Encoded tuples compare bytewise in tuple order: numbers precede
strings, numbers sort by value, and strings sort by raw byte. The values
`5`, `5.0`, and `5e0` share identical encodings, as do `0` and `-0`.
Booleans, nulls, arrays, and objects are rejected.

Native mapper v1 hashes the canonical tuple with xxHash64 and uses the high
8–24 bits to select a [virtual bucket](https://github.com/thesyncim/vibedb-cluster/blob/main/distribution/bucket.go) (the
default width of 20 yields 1,048,576 buckets). Rebuild placement artifacts
whenever tuple encoding or mapper parameters change.

## TLS, build gate, and control protocols

Cluster services negotiate mutual TLS 1.3 with ALPN selecting the traffic
class. A critical 48-byte
[peer certificate](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/identity.go) extension
encodes the cluster ID, cluster incarnation, and node ID in order (16 bytes
each); DNS names and common names do not establish peer identity.

After TLS negotiation, peers exchange a fixed 104-byte
build preface and must run the same
Git revision across the cluster. When negotiation fails, compare peer
identities, ALPN, and the preface fields before investigating SQL behavior:

| Byte range, inclusive | Value |
| --- | --- |
| 0–7 | ASCII `VDBGATE` followed by a zero byte |
| 8–23 | Wire grammar ID |
| 24–39 | Disk grammar ID |
| 40–71 | Provided capabilities, four big-endian u64 words |
| 72–103 | Required capabilities in the same layout |

Split control uses one stream per request: requests start with `VBSPLIT`
followed by a zero byte, and responses start with `VBSDONE` followed by a
zero byte. Either prefix is followed by a **little-endian** `u32` body size.
Fixed fields occupy 168 bytes per request and 104 bytes per response
(including the length field for the canonical JSON payload, which is capped
at 1 MiB).

An `Accepted` response confirms that a durable record exists for the step,
whereas `Retry` leaves execution uncertain.

## Source map

- [Wire protocols, binary COPY, and transport negotiation](../formats/wire-protocols.md) — PGv3, `VDB1`, `VWF1`, `PGCOPY`, and `_vibedb_wire` handshake.
- [Distributed exchange and replication binary formats](../formats/distributed-and-replication.md) — `VCR1`, `VZT1`, and `XCB2`.

| Component | Implementation |
| --- | --- |
| JSON envelope and point reads | [Gateway dispatcher](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/serve.go), [request decoder](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/serve_request_wire.go), [key format](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/data_wire.go) |
| Durable writes | [Open](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/issuer_open_wire.go), [execute](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/durable_exec_batch_wire.go), [acknowledge](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/exec_batch_ack_wire.go) |
| Replica frames and placement | [SQL codec](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/codec.go), [RF3 codec](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_wire.go), [placement](https://github.com/thesyncim/vibedb-cluster/blob/main/distribution) |
| Operator requests | [Cluster control](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clustercontrol/control.go), [split control](https://github.com/thesyncim/vibedb-cluster/blob/main/shardcontrol/protocol.go), [TLS profiles](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/servicetls) |
