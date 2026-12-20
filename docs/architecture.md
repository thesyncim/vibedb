# How a SQL statement reaches storage

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

Suppose a train changes destination. One SQL statement changes a row in
`services`. What that costs depends on where the session runs, which
indexes include the destination and who else has to agree before the
commit counts. This page follows the [rail example](../examples/rail/main.go)
through the engine, first embedded, then on a cluster.

| Session | Who must agree on a commit | Where the change lands |
| --- | --- | --- |
| `vibedb.OpenMemory()` | This session | Memory tables, gone at close |
| `vibedb.Open(path)` | This process, after a sync | A redo journal, then table pages |
| A cluster gateway | A majority of each Raft group the write touches | Each replica's log, then its durable tables |

## Words used on this page

| Term | Meaning |
| --- | --- |
| Session | One caller's connection to the engine. It owns prepared statements and transaction state. |
| Generation | A version number of one table. Readers pin a generation and keep reading it while writers publish the next. |
| Raft group | A set of replicas that agree on an ordered log of commands. A group holds a table range, the catalog or the request ledger. |
| RF3 | Replication factor three: each group has three voting replicas, and two of them make a majority |
| Gateway | The process that accepts client SQL, plans it and routes work to the groups that own the rows |
| Request ledger | A replicated record of write requests, so a retry can find out what an earlier attempt did |

## Embedded layers

`vibedb.OpenMemory()` creates a private database. `vibedb.Open(path)`
opens a local catalog. Both run inside the application process without a
server. A Go application can use the native session directly or let
`database/sql` manage connections through the adapter.

```mermaid
flowchart LR
    App[Go application] --> Native[Native session]
    App --> Adapter[database/sql]
    Native --> Local[Local SQL driver]
    Adapter --> Local
    Local --> Engine[Query engine]
    Engine --> Memory[Memory tables]
    Engine --> Durable[Durable tables]
    Durable --> Files[Pages and journals]
```

The session owns prepared statements and transaction state. The query
engine can reuse a compiled plan across executions. Each execution binds
arguments, selects an access path and uses its own working memory.
Closing a cursor lets the session release the view it was reading.
See [query execution](design/query-execution.md) for what an index can skip.

### Who owns a cascade

Suppose a child table uses `ON DELETE RESTRICT` and `ON UPDATE CASCADE`.
A delete needs one visible child to fail. A key change needs all the
children so it can rewrite them. The [mutation planner](../sql/driver/foreign_key.go)
makes that choice once per action. Memory tables can follow a reverse
index. Durable tables can probe an index or scan rows or column batches.

A row in the snapshot may already have changed. The planner checks
statement edits first, then pending transaction writes, then the
snapshot. A scan buffer can be reused on the next row, so the planner
copies any matching durable row it needs to keep.

For a local autocommit cascade, the [commit code](../sql/driver/foreign_key_commit.go)
validates the final edits and releases read snapshots before writing.
If the cascade changes multiple durable tables, they share one
[commit decision](transactions.md). A storage-specific scan never
publishes an edit on its own.

## Distributed physical node

A cluster splits ownership across independent Raft groups. Some groups
hold table ranges. Others hold the catalog or the ledger of write requests.
RF3 means each group has three voting replicas. Adding a host changes
where replicas can live. It does not automatically change the replication
factor or the number of ranges.

```mermaid
flowchart TB
    Client[PostgreSQL or native client] --> Gateway
    subgraph Host[One physical node]
        Gateway[SQL gateway] --> Dispatch[Check identity and route]
        Dispatch --> Lanes[Local execution lanes]
        Lanes --> Groups[Catalog, ledger and data replicas]
        Groups --> Log[Shared node log]
        Groups --> Apply[Apply committed changes]
        Apply --> Tables[Durable tables]
    end
    Dispatch --> Remote[Owner on another host]
    Groups <--> Peers[Peers in each Raft group]
```

Each execution lane serializes work for its assigned replicas. Groups
share a segmented node log, so one sync can cover a wave of writes across
groups. Each group still orders its own commands and tracks its own
quorum. [Replication](design/replication.md) explains how the node
recovers those independent logs.

Local dispatch skips the socket and wire encoding. Both routes check
identity, permission, request bounds and whether the replica can serve
the request. Inter-node connections use mutual TLS 1.3 with binary node
identities and policy-scoped capabilities. Plaintext requires an explicit
loopback configuration. See the [security model](design/security.md).

## Core data flows

### An embedded update

```sql
UPDATE services SET destination = 30 WHERE id = 1;
```

1. The session finds service 1, checks the new destination against the
   cities table and computes the affected index entries. An index on
   origin alone keeps the same lookup key.
2. On disk, the engine records recovery information before publishing a
   durable change. If a transaction changes several tables, [one commit
   decision](transactions.md) covers their journals.
3. Readers see the updated row and its corresponding index entries
   together. A [checkpoint](durability.md) later incorporates journaled
   changes into the main pages.

The durable store promises **logical failure-atomic publication**. If an
update fails, its row changes are absent. Generation may advance because
reserving space can publish a **content-equivalent topology generation**,
a new page layout containing the same rows.
Check the transaction outcome to learn whether the destination changed.

### A replicated update

The gateway resolves the row and its indexes against a catalog snapshot.
If all the work belongs to one eligible group, that group can commit it
directly. A global secondary index may bring a second group into the
transaction. The [request ledger](design/exactly-once-writes.md) records
the work so a retry can identify it. The [transaction coordinator](design/distributed-transactions.md)
records the decision. A [range move or split](design/topology-changes.md)
can invalidate the original route.

### A read

A local reader can keep using the generation it pinned before the edit.
A distributed query can read different groups at different points in time.
Choose a [read policy](design/reads-and-time.md) to control which replicas
may answer. Use an [as-of read](design/as-of-reads.md) when every target
must reconstruct one timestamp and the history is available.

A [live graph traversal](design/property-graphs.md#read-replicated-indexes-today)
validates that the observed versions overlap. A [corpus snapshot](api/corpus.md)
has its own publication boundary. Replacing a corpus can publish search
and graph data together while existing readers finish on the old version.

## Key tradeoffs and boundaries

| What you observe | Why it happens | What to check |
| --- | --- | --- |
| Space stays in use after a delete | A pinned generation can still reference old pages | Long-running readers and open snapshots |
| An indexed query still reads rows | Candidates must satisfy the exact predicate | Candidate count and rows returned |
| A small result exceeds a budget | Joins, sorting and aggregation can need large intermediate results | [Execution limits](reference/limits.md) and spill counters |
| Process memory exceeds a configured cache size | `ResidentBytes` and `ResourceGuard` account for specific resources | Operating system RSS and file descriptor usage |
| A catalog update needs extra memory | The catalog, plan cache and authorizer publish copies to allow lock-free reads | Update rate and retained versions |

## Source map

- Trace a session through the [local driver](../sql/driver/runtime.go) or [gateway](../gateway/sql_session.go).
- Inspect [query operators](../query/) and [distributed plan selection](../planner/).
- Follow [node startup](../cmd/vibedb-shard/serve_node.go) and [gateway wiring](../internal/gatewayruntime/).
- Trace a write through [Raft membership](../internal/raftmember/), [execution lanes](../internal/multiraft/), [log storage](../internal/raftstore/) and [durable tables](../store/durable/). The [memory store](../store/) also serves as a reference model.
