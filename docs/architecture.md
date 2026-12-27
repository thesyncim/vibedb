# How a SQL statement reaches storage

[VibeDB](../README.md) / [Documentation](README.md) / Architecture

How does changing one row turn a two-hop train journey into a direct
trip? Run the [rail example](../examples/rail/main.go) from the repository
root with Go 1.27. It creates `cities` and `services` in memory.

```sh
go run ./examples/rail
```

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

One prepared query reads the live tables after each edit. The
[test](../examples/rail/main_test.go) checks the three answers. What
must happen before the write can return success?

| Choose a path | Commit requires | Where the change lands |
| --- | --- | --- |
| [Memory](#embedded-layers) · `vibedb.OpenMemory()` | The session publishes the change. | Private tables, discarded at close |
| [File](#an-embedded-update) · `vibedb.Open(path)` | The writer syncs recovery data. | A redo journal and checkpoint pages |
| [RF3](#a-replicated-update) · SQL gateway | A majority in each Raft group involved in the commit. | Replicated logs, then durable tables on the replicas |

[What a reader sees](#a-read) · [Resource limits](#key-tradeoffs-and-boundaries) · [Source map](#source-map) · [Design notes](design/README.md) · [Internals Manual](formats/README.md)

## Embedded layers

A Go application calls a native session directly or uses the
`database/sql` adapter. Both run in the application process. A
[PostgreSQL v3 server](api/pgwire.md#start-a-server) can also serve
a local file catalog.

```mermaid
flowchart LR
    App[Go application] --> Native[Native session]
    App --> Adapter[database/sql]
    Client[PostgreSQL client] --> PG[pgwire]
    Native --> Local[Local SQL driver]
    Adapter --> Local
    PG --> Local
    Local --> Engine[Plan and execute]
    Engine --> Memory[Memory tables]
    Engine --> Durable[Durable tables]
    Durable --> Files[Pages and journals]
```

1. The session owns prepared statements and transaction state. The
   engine can reuse a compiled plan across executions.
2. Each execution binds arguments, pins a view and chooses an
   [access path](design/query-execution.md#access-paths). The route
   query uses a foreign-key lookup in memory. A file session needs a
   single-column exact index on `services.origin`.
3. The executor uses its own working memory. Close the cursor to
   release the view before the next request.

## Distributed physical node

Each physical node can host replicas of many independent Raft groups.
Some groups own table ranges. Others hold the catalog or request
ledger. Adding a host gives replicas another place to run. The replication
factor and number of ranges do not change automatically.

```mermaid
flowchart TB
    Client[PostgreSQL or gateway client] --> Gateway
    subgraph Host[One physical node]
        Gateway[SQL gateway and planner] --> Dispatch[Check identity and route]
        Dispatch --> Lanes[Local execution lanes]
        Lanes --> Groups[Catalog, ledger and data replicas]
        Groups --> Log[Shared node log]
        Groups --> Apply[Apply committed changes]
        Apply --> Tables[Durable tables]
    end
    Dispatch --> Remote[Owner on another host]
    Groups <--> Peers[Peers in each Raft group]
```

An execution lane serializes work for its replicas. The groups share
a segmented node log, so one sync can cover a wave of writes across
groups. Each group orders its own commands and tracks its own quorum.
[Replication](design/replication.md) explains how recovery reconstructs
those independent logs.

Local dispatch skips the socket and wire encoding. Both routes check
identity, permission, request bounds and the replica's authority to serve.
Inter-node connections use mutual TLS 1.3, binary node identities and
policy-scoped capabilities. Plaintext requires an explicit loopback
configuration. See the [security model](design/security.md).

## Core data flows

### An embedded update

In the [SQL walk-through](api/sql-graph.md#query-a-graph-over-tables),
create the cities, services, index and graph in a fresh local session.
After inserting both services, run the example's update.

```sql
UPDATE services SET destination = 30 WHERE id = 1;
```

On a file catalog, `psql` reports `UPDATE 1`. The next distance query
returns `1`. The engine takes three steps to make the new edge visible.

1. **Validate.** Find service 1 and check that city 30 (Lisbon) exists.
   Compute the affected index entries. An index on origin alone keeps
   the same lookup key.
2. **Persist.** On disk, record recovery information before publishing
   the durable change. If several tables change, [one commit decision](transactions.md#storage-guarantees)
   covers their journals.
3. **Publish.** Readers see the updated row and its index entries
   together. Porto to Lisbon now takes one hop. A [checkpoint](durability.md)
   folds journaled changes into the main pages.

**A new generation alone cannot prove the route changed.**
The durable store guarantees [logical failure-atomic publication](../store/durable/store_file_batch.go).
A rejected update leaves its row changes absent, even if reserving space
published a *content-equivalent topology generation* with a different
page layout. If a sync fails or the reply is lost, [check the outcome](durability.md#operator-rules)
before retrying. The [journal fault tests](../store/durable/store_file_journal_poison_test.go)
cover uncertain outcomes.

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

The [cascade tests](../sql/driver/foreign_key_test.go) exercise multi-level
updates and rollback.

### A replicated update

The gateway pins a catalog snapshot to locate the row and its indexes.

| Write path | How the decision survives |
| --- | --- |
| One eligible group | The group can commit directly and retain the result in its transaction state. |
| Several groups, for example a row and a global secondary index | The [request ledger](design/exactly-once-writes.md) records the coordinated request. The [transaction coordinator](design/distributed-transactions.md) records the decision. |

A [range move or split](design/topology-changes.md) can invalidate the
original route. Resolve the original attempt before issuing a new write.
For [PostgreSQL writes](design/exactly-once-writes.md#postgresql-autocommit-writes),
record a unique operation ID with the edit and look it up after a lost reply.

### A read

| Reader | What it sees |
| --- | --- |
| Local session | A reader can keep its pinned generation. A [local graph query](transactions.md#which-graph-does-a-transaction-see) also sees that transaction's pending edits. |
| Distributed query | Different groups can answer at different times. A [read policy](design/reads-and-time.md) selects eligible replicas. Use an [as-of read](design/as-of-reads.md) for a shared timestamp when every target retains the history. |
| [Live replicated graph](design/property-graphs.md#read-replicated-indexes-today) | A strong autocommit traversal verifies that the observed versions overlap. A failed traversal cannot establish that a route is missing. |
| [Corpus snapshot](api/corpus.md) | Search and graph data can publish together. Existing readers finish on the old version. |

## Key tradeoffs and boundaries

Check [known limitations](status.md#known-limitations) for the session
and query shape before raising a resource limit.

| What you observe | Why it happens | What to check |
| --- | --- | --- |
| Space stays in use after a delete | A pinned generation can still reference old pages | Long-running readers and open snapshots |
| An indexed query still reads rows | Candidates must satisfy the exact predicate | Candidate count and rows returned |
| A small result exceeds a budget | Joins, sorting and aggregation can need large intermediate results | [Execution limits](reference/limits.md) and spill counters |
| Process memory exceeds a configured cache size | `ResidentBytes` and `ResourceGuard` account for specific resources | Operating system RSS and file descriptor usage |
| A catalog update needs extra memory | The catalog, plan cache and authorizer publish copies to allow lock-free reads | Update rate and retained versions |

## Words used on this page

| Term | Meaning |
| --- | --- |
| Session | One caller's connection to the engine. It owns prepared statements and transaction state. |
| Generation | A version number of one table. Readers pin a generation and keep reading it while writers publish the next. |
| Raft group | A set of replicas that agree on an ordered log of commands. A group holds a table range, the catalog or the request ledger. |
| RF3 | Replication factor three. Two of the three voters make a majority. |
| Gateway | The process that accepts client SQL, plans it and routes work to the groups that own the rows. |
| Request ledger | A replicated record of coordinated write requests and their outcomes. |

## Source map

| Follow | Implementation and evidence |
| --- | --- |
| A session | [Local driver](../sql/driver/runtime.go) · [Gateway](../gateway/sql_session.go) · [Rail example](../examples/rail/main.go) |
| A plan | [Operators](../query/) · [Distributed planner](../planner/) · [Query tests](design/query-execution.md#tests-that-pin-this-design) |
| A node | [Startup](../cmd/vibedb-shard/serve_node.go) · [Gateway wiring](../internal/gatewayruntime/) · [Process test](../internal/gatewayruntime/pgwire_ddl_process_test.go) |
| A replicated write | [Raft membership](../internal/raftmember/) · [Execution lanes](../internal/multiraft/) · [Node log](../internal/raftstore/) · [Durable tables](../store/durable/) · [Memory reference model](../store/) |
| The bytes | [Format 0](format.md) · [Leaves](formats/storage-leaves.md) · [WAL](formats/wal-and-durability.md) · [Indexes](formats/indexes.md) · [Wire protocols](formats/wire-protocols.md) · [Replication](formats/distributed-and-replication.md) |
