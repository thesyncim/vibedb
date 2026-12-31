# Architecture

[VibeDB](../README.md) / [Documentation](README.md) / Architecture

VibeDB executes SQL either inside an embedded session or through a
distributed gateway. Each session owns its prepared statements and
transaction state, while the deployment mode determines the commit
protocol and recovery boundary.

| Deployment | Commit requirement | Recovery state |
| --- | --- | --- |
| [Memory](#embedded-layers) · `vibedb.OpenMemory()` | Publish the change to the private session. | Volatile tables discarded at close |
| [File](#an-embedded-update) · `vibedb.Open(path)` | Persist recovery data before acknowledging the write. | Checkpoint pages, redo journals, and transaction decisions |
| [RF3](#a-replicated-update) · SQL gateway | Persist each replicated command on a majority of its group's voters. | Replicated logs and certified checkpoints |

[Read visibility](#a-read) · [Resource limits](#key-tradeoffs-and-boundaries) · [Source map](#source-map) · [Design notes](design/README.md) · [Internals Manual](formats/README.md)

## Embedded layers

The native Go API and `database/sql` adapter execute directly inside
the application process. A [PostgreSQL v3 server](api/pgwire.md#start-a-server)
can also expose a local file catalog over `pgwire`.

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

1. The driver compiles SQL into a plan, and `Prepare` retains that
   plan for reuse across executions.
2. Each execution binds parameters and pins a source view, letting the
   engine select an [access path](design/query-execution.md#access-paths)
   from the indexes present on that generation.
3. The executor evaluates predicates and reads the columns needed by
   downstream operators, using execution workspace for joins, grouping,
   windows, and sorting.
4. `QueryInto` populates a caller-owned `Cursor`. Callers must copy
   borrowed values before advancing the cursor and close it to release
   the pinned view before issuing the next request.

### Storage and access paths

| Data | Representation and execution |
| --- | --- |
| [Rows and columns](formats/storage-leaves.md) | `VCS1` stores compact document stripes, `VCLF` leaves store typed batches in `VCSD` stripes, and `VRS1` stores fixed-schema stripes; eligible scans evaluate packed values with [SIMD kernels](simd.md). |
| [Time ranges](../sql/driver/partition_test.go) | Range partitions route inserts by partition key, allowing predicates on that key to prune unrelated partitions during scans. |
| [Full-text search](api/search.md) | `TIN` indexes map terms to postings; readers merge the sealed base with pending updates while suppressing replaced rows, computing BM25 over statistics for the visible corpus. |
| [Vector similarity](api/vectors.md) | Memory sessions scan `VECTOR` values exactly, whereas file catalogs can use HNSW for approximate nearest neighbors. [Index formats](formats/indexes.md) also document Vamana + RaBitQ, sparse vectors, and ColBERT. |
| [Property graphs](api/sql-graph.md) | A live graph binds vertex and edge tables: memory sessions use a foreign-key lookup for outgoing edges, while file sessions require a single-column exact index on the source column. A sealed `VGRAPH01` image fixes its generation at build time. |

## Distributed physical node

A physical node hosts replicas belonging to multiple Raft groups.
Data groups own table ranges, while separate groups maintain the
catalog and request ledger; adding a host leaves both the replication
factor and range count unchanged.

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

Each execution lane serializes work for the replicas assigned to it,
and the shared segmented node log can persist commands from multiple
groups in a single sync while each group preserves independent log
order, leadership, and quorum. [Recovery](design/replication.md)
reconstructs every group from the shared log and checkpoints.

Local dispatch avoids socket I/O and wire encoding, though both local
and remote dispatch enforce identity, permissions, request bounds, and
replica authority. Inter-node links use mutual TLS 1.3 with binary
node identities and policy-scoped capabilities; plaintext requires an
explicit loopback configuration. [Security model](design/security.md)

## Write paths

<a id="an-embedded-update"></a>

### Embedded update

The local driver validates each write against the transaction's view,
and on a file catalog the storage engine persists recovery state
before publishing the change.

1. Locate target rows, validate constraints, and compute index updates.
2. Append redo or persist a new checkpoint; multi-table transactions
   rely on a [shared decision](transactions.md#storage-guarantees) to
   commit conditional records across journals.
3. Publish row and index entries together. A subsequent
   [checkpoint](durability.md) folds journaled changes back into the
   primary file.

The durable store provides
[logical failure-atomic publication](../store/durable/store_file_batch.go):
a rejected batch leaves row contents unchanged, although a preparatory
split can still publish a content-equivalent topology generation, so
`Generation` may advance even when a batch fails. Consequently, a
generation increment alone does not prove that a write committed.

After a sync failure or lost reply,
[resolve the outcome](durability.md#operator-rules) before retrying;
[journal fault tests](../store/durable/store_file_journal_poison_test.go)
exercise these uncertain outcomes.

### Foreign-key actions

The [mutation planner](../sql/driver/foreign_key.go) chooses a child
lookup strategy per action: `RESTRICT` stops at the first visible
match, while `CASCADE` collects every matching child. Memory tables
can use a reverse index, and durable tables can probe an index or scan
rows or columnar batches.

Row versions are resolved in precedence order:

1. Edits from the current statement
2. Pending writes from earlier statements in the transaction
3. The pinned snapshot

Retained matches are copied before a durable scan reuses its buffer.
For an autocommit cascade, the
[commit path](../sql/driver/foreign_key_commit.go) validates the final
edits and releases read snapshots before writing, and all affected
durable tables share a single [commit decision](transactions.md). The
[cascade tests](../sql/driver/foreign_key_test.go) cover multi-level
updates and rollback.

<a id="a-replicated-update"></a>

### Replicated update

The gateway pins a catalog snapshot to locate target rows and indexes.
Each RF3 group has three voting replicas, so a majority requires
durable copies of the command on at least two replicas.

| Write path | Decision and recovery |
| --- | --- |
| Eligible single-group write | The group commits directly and retains the result in its transaction state. |
| Coordinated autocommit or `exec_batch` | The [request ledger](design/exactly-once-writes.md) records the request and its progress, and the coordinator persists the decision before participants publish changes. |
| Interactive transaction | The [distributed coordinator](design/distributed-transactions.md) collects prepare votes and persists the outcome in the transaction decision store. |

Because a [range move or split](design/topology-changes.md) can
invalidate the original route, resolve the original attempt before
issuing a new write. For
[PostgreSQL writes](design/exactly-once-writes.md#postgresql-autocommit-writes),
record a unique operation ID inside the same transaction and look it
up after a lost reply.

<a id="a-read"></a>

## Read visibility

| Reader | Visible state |
| --- | --- |
| Local session | MVCC keeps a pinned generation readable while writers publish later generations; a [local graph query](transactions.md#graph-visibility) also observes the transaction's pending edits. |
| Distributed query | The [read policy](design/reads-and-time.md) selects eligible replicas, so groups can answer at different times. An [as-of read](design/as-of-reads.md) uses a shared timestamp when every target retains sufficient history. |
| [Live replicated graph](design/property-graphs.md#read-replicated-indexes-today) | Strong autocommit traversal checks that observed versions overlap and returns an error if not; only a completed search can establish that no path exists. |
| [Corpus snapshot](api/corpus.md) | Search and graph data publish together while existing readers continue seeing the previous generation. |

### Live graph example

Run the [prepared traversal](../examples/rail/main.go) from the
repository root with Go 1.27 to execute the same distance query before
an update, after the update, and after a delete:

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

To reproduce the update directly in SQL, run the
[graph setup](api/sql-graph.md#query-a-graph-over-tables) through both
inserts in a fresh local session and then update the edge row:

```sql
UPDATE services SET destination = 30 WHERE id = 1;
```

The foreign-key check requires vertex `30`, and the indexed source
column remains unchanged. On a file catalog, `psql` reports `UPDATE 1`
and the next distance query returns `1`. The
[example test](../examples/rail/main_test.go) pins all three traversal
results.

<a id="key-tradeoffs-and-boundaries"></a>

## Resource limits

| Observation | Cause | Diagnostic |
| --- | --- | --- |
| Space retained after deletion | A pinned generation still references old pages. | Check open snapshots and long-running readers. |
| Row reads during an index lookup | Candidates require predicate rechecks. | Compare candidate count with returned rows. |
| Small result exceeds memory budget | Joins, sorts, and aggregates can produce large intermediate results. | Inspect [execution limits](reference/limits.md) and spill counters. |
| Process memory exceeds cache size | `ResidentBytes` and `ResourceGuard` cover specific subsystems only. | Measure process RSS and file descriptor usage. |
| Catalog updates allocate extra memory | The catalog, plan cache, and authorizer publish copies for lock-free reads. | Check update rate and retained versions. |

Review [deployment limits](status.md#known-limitations) before raising
a resource budget.

## Source map

| Component | Implementation and tests |
| --- | --- |
| Sessions | [Local driver](../sql/driver/runtime.go) · [Gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/sql_session.go) |
| Query execution | [Operators](../query/) · [Distributed planner](https://github.com/thesyncim/vibedb-ext/tree/v0.6.0/planner) · [Query tests](design/query-execution.md#tests-that-pin-this-design) |
| Physical node | [Startup](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/serve_node.go) · [Gateway wiring](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime) · [Process test](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/pgwire_ddl_process_test.go) |
| Replicated writes | [Raft membership](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmember) · [Execution lanes](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/multiraft) · [Node log](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore) · [Durable tables](../store/durable/) · [Memory reference model](../store/) |
| Binary formats | [Format 0](format.md) · [Leaves](formats/storage-leaves.md) · [WAL](formats/wal-and-durability.md) · [Indexes](formats/indexes.md) · [Wire protocols](formats/wire-protocols.md) · [Replication](formats/distributed-and-replication.md) |
