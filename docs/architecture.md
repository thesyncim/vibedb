# Architecture

[VibeDB](../README.md) / [Documentation](README.md) / Architecture

VibeDB executes SQL in an embedded session or through a distributed
gateway. The session owns prepared statements and transaction state.
The deployment determines the commit protocol and recovery boundary.

| Deployment | Commit requirement | Recovery state |
| --- | --- | --- |
| [Memory](#embedded-layers) · `vibedb.OpenMemory()` | Publish the change to the private session. | Volatile tables discarded at close |
| [File](#an-embedded-update) · `vibedb.Open(path)` | Persist recovery data before acknowledging the write. | Checkpoint pages, redo journals and transaction decisions |
| [RF3](#a-replicated-update) · SQL gateway | Persist each replicated command on a majority of its group's voters. | Replicated logs and certified checkpoints |

[Read visibility](#a-read) · [Resource limits](#key-tradeoffs-and-boundaries) · [Source map](#source-map) · [Design notes](design/README.md) · [Internals Manual](formats/README.md)

## Embedded layers

The native Go API and `database/sql` adapter execute in the application
process. A [PostgreSQL v3 server](api/pgwire.md#start-a-server) can
expose a local file catalog through `pgwire`.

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

1. The driver compiles SQL into a plan. `Prepare` retains the plan for reuse.
2. Each execution binds parameters and pins a source view. The engine
   selects an [access path](design/query-execution.md#access-paths) from
   the indexes available on that generation.
3. The executor checks predicates and reads the columns required by
   subsequent operators. Joins, grouping, windows and sorting use
   execution workspace.
4. `QueryInto` fills a caller-owned `Cursor`. Copy borrowed values before
   advancing the cursor. Close it to release the view before the next
   request.

### Storage and access paths

| Data | Representation and execution |
| --- | --- |
| [Rows and columns](formats/storage-leaves.md) | `VCS1` stores compact document stripes. `VCSB` stores typed columnar batches. `VRS1` stores fixed-schema stripes. Eligible scans operate on packed values with [SIMD kernels](simd.md). |
| [Time ranges](../sql/driver/partition_test.go) | Range partitions route inserts by the partition key. Predicates on that key can exclude partitions from a scan. |
| [Full-text search](api/search.md) | `TIN` indexes map terms to postings. The reader combines the sealed base with updates and suppresses replaced rows. BM25 uses statistics for the visible corpus. |
| [Vector similarity](api/vectors.md) | Memory sessions scan `VECTOR` values exactly. File catalogs can use HNSW for approximate nearest neighbors. [Index formats](formats/indexes.md) also cover Vamana + RaBitQ, sparse vectors and ColBERT. |
| [Property graphs](api/sql-graph.md) | A live graph binds vertex and edge tables. Memory sessions use a foreign-key lookup for outgoing edges. File sessions require a single-column exact index on the source. A sealed `VGRAPH01` image has a fixed generation. |

## Distributed physical node

A physical node hosts replicas of multiple Raft groups. Data groups own
table ranges. Separate groups store the catalog and request ledger.
Adding a host leaves the replication factor and range count unchanged.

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

Each execution lane serializes work for its replicas. The shared
segmented node log can persist commands from several groups in one sync.
Each group maintains independent log order, leadership and quorum.
[Recovery](design/replication.md) reconstructs the groups from the
shared log and checkpoints.

Local dispatch bypasses socket I/O and wire encoding. Both local and
remote dispatch check identity, permissions, request bounds and replica
authority. Inter-node connections use mutual TLS 1.3, binary node
identities and policy-scoped capabilities. Plaintext requires an explicit
loopback configuration. [Security model](design/security.md)

## Write paths

<a id="an-embedded-update"></a>

### Embedded update

The local driver validates the write against the transaction's view.
For a file catalog, the storage engine persists recovery information
before publishing the change.

1. Locate the target rows. Validate constraints and compute index changes.
2. Record redo or persist a new checkpoint. A multi-table transaction
   uses a [shared decision](transactions.md#storage-guarantees) to commit
   conditional records across journals.
3. Publish the row and its index entries together. A subsequent
   [checkpoint](durability.md) incorporates journaled changes into the
   primary file.

The durable store guarantees [logical failure atomicity](../store/durable/store_file_batch.go).
A rejected batch leaves row contents unchanged. A preparatory split can
still publish a new page layout and advance the generation number.
A generation change alone cannot establish that a write committed.

After a sync failure or lost reply, [resolve the outcome](durability.md#operator-rules)
before retrying. [Journal fault tests](../store/durable/store_file_journal_poison_test.go)
cover uncertain outcomes.

### Foreign-key actions

The [mutation planner](../sql/driver/foreign_key.go) selects the child
lookup for each action. `RESTRICT` needs only the first visible match.
`CASCADE` requires all matching children. Memory tables can use a reverse
index. Durable tables can probe an index or scan rows or column batches.

The planner resolves row versions in this order.

1. Edits from the current statement
2. Pending writes from earlier statements in the transaction
3. The pinned snapshot

The planner copies retained matches before a durable scan reuses its
buffer. For an autocommit cascade, the [commit path](../sql/driver/foreign_key_commit.go)
validates the final edits and releases read snapshots before writing.
All affected durable tables share a [commit decision](transactions.md).
The [cascade tests](../sql/driver/foreign_key_test.go) cover multi-level
updates and rollback.

<a id="a-replicated-update"></a>

### Replicated update

The gateway pins a catalog snapshot to locate rows and indexes.
Each RF3 group has three voting replicas. A majority requires durable
copies of the command on at least two replicas.

| Write path | Decision and recovery |
| --- | --- |
| Eligible single-group write | The group commits directly and retains the result in its transaction state. |
| Coordinated autocommit or `exec_batch` | The [request ledger](design/exactly-once-writes.md) records the request and its progress. The coordinator persists the decision before participants publish changes. |
| Interactive transaction | The [distributed coordinator](design/distributed-transactions.md) collects prepare votes and records the outcome in the transaction decision store. |

A [range move or split](design/topology-changes.md) can invalidate the
original route. Resolve the original attempt before issuing a new write.
For [PostgreSQL writes](design/exactly-once-writes.md#postgresql-autocommit-writes),
record a unique operation ID in the same transaction. Look it up after
a lost reply.

<a id="a-read"></a>

## Read visibility

| Reader | Visible state |
| --- | --- |
| Local session | MVCC keeps a pinned generation readable while writers publish later generations. A [local graph query](transactions.md#graph-visibility) also sees the transaction's pending edits. |
| Distributed query | The [read policy](design/reads-and-time.md) selects eligible replicas. Groups can answer at different times. An [as-of read](design/as-of-reads.md) uses a shared timestamp if every target retains the required history. |
| [Live replicated graph](design/property-graphs.md#read-replicated-indexes-today) | Strong autocommit traversal verifies that the observed versions overlap. A failed traversal returns an error. Only a completed search can establish that no path exists. |
| [Corpus snapshot](api/corpus.md) | Search and graph data can publish together. Existing readers retain the previous generation. |

### Live graph example

Run the [prepared traversal](../examples/rail/main.go) from the
repository root with Go 1.27. It executes the same distance query
before an update, after the update and after a delete.

```sh
go run ./examples/rail
```

<details>
<summary>Expected output</summary>

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

</details>

To reproduce the update in SQL, run the [graph setup](api/sql-graph.md#query-a-graph-over-tables)
through both inserts in a fresh local session.

```sql
UPDATE services SET destination = 30 WHERE id = 1;
```

The foreign-key check requires vertex 30. The indexed source key stays
unchanged. On a file catalog, `psql` reports `UPDATE 1`. The next
distance query returns `1`. The [example test](../examples/rail/main_test.go)
pins the three traversal results.

<a id="key-tradeoffs-and-boundaries"></a>

## Resource limits

| Observation | Cause | Diagnostic |
| --- | --- | --- |
| Space retained after deletion | A pinned generation still references old pages. | Check open snapshots and long-running readers. |
| Row reads during an index lookup | Candidates require predicate checks. | Compare candidate count with returned rows. |
| A small result exceeds the memory budget | Joins, sorts and aggregates can produce large intermediate results. | Inspect [execution limits](reference/limits.md) and spill counters. |
| Process memory exceeds the cache size | `ResidentBytes` and `ResourceGuard` cover specific resources. | Measure process RSS and file descriptor usage. |
| Catalog updates require extra memory | The catalog, plan cache and authorizer publish copies for lock-free reads. | Check update rate and retained versions. |

Review [deployment limits](status.md#known-limitations) before increasing
a resource budget.

## Source map

| Component | Implementation and tests |
| --- | --- |
| Sessions | [Local driver](../sql/driver/runtime.go) · [Gateway](../gateway/sql_session.go) |
| Query execution | [Operators](../query/) · [Distributed planner](../planner/) · [Query tests](design/query-execution.md#tests-that-pin-this-design) |
| Physical node | [Startup](../cmd/vibedb-shard/serve_node.go) · [Gateway wiring](../internal/gatewayruntime/) · [Process test](../internal/gatewayruntime/pgwire_ddl_process_test.go) |
| Replicated writes | [Raft membership](../internal/raftmember/) · [Execution lanes](../internal/multiraft/) · [Node log](../internal/raftstore/) · [Durable tables](../store/durable/) · [Memory reference model](../store/) |
| Binary formats | [Format 0](format.md) · [Leaves](formats/storage-leaves.md) · [WAL](formats/wal-and-durability.md) · [Indexes](formats/indexes.md) · [Wire protocols](formats/wire-protocols.md) · [Replication](formats/distributed-and-replication.md) |
