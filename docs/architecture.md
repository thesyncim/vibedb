# Architecture

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

A Go session executes SQL against a private in-memory database or a file
catalog. A file commit uses recovery journals to survive a crash. A cluster
also needs agreement among replicas and a way to recognize a retry.

## Embedded layers

```mermaid
flowchart TB
    App[Go application] --> Root[vibedb] --> Driver[SQL session]
    App --> Pool[database/sql adapter] --> Driver
    Client[PostgreSQL client] --> Frontend[pgwire frontend]
    Driver --> Query[Query engine]
    App --> Native[Keyed documents] --> Query
    Frontend --> Coordinator[SQL coordinator]
    Coordinator --> Query
    Native --> Storage[File storage]
    Query --> Storage
    Query --> Heap[In-memory tables]
    Storage --> Files[Pages & recovery journals]
```

- The root Go package exposes sessions, statements, transactions and typed
  cursors. The SQL driver manages schemas, isolation levels and savepoints.
- The optional `documents` package provides keyed JSON reads and writes,
  exact and `tin` indexes, and serializable transactions.
- **Query engine (`query`):** Compiles immutable plans, late-binds persistent
  exact and `tin` indexes, enforces bounded workspaces, and rechecks every
  index candidate against the document.
- **Storage (`store`, `store/durable`):** Immutable published generations for
  lock-free reads; heap `store` doubles as a reference model.

## Distributed physical node

In RF3 mode, each physical node embeds a frontend alongside replicas of many
independent Raft groups sharing one segmented node log and execution lanes:

```mermaid
flowchart LR
    Client[SQL / native client] --> Frontend
    subgraph Node["One physical node"]
        Frontend["Frontend<br/>COW catalog, plan cache, request ID"] --> Dispatch[Authenticated dispatch]
        Dispatch --> Local[Local replica owners]
        Local --> Lanes["Execution lanes (one owner/lane)"]
        Lanes --> Groups["Independent RF3 Raft groups<br/>catalog, request ledger, data"]
        Groups --> Log["Shared node log (one sync / wave)"]
        Groups --> Apply[Replicated apply]
        Apply --> Tables[Durable tables]
    end
    Dispatch --> Remote[Remote node over mTLS]
    Groups <--> Peers[Raft peers on other nodes]
```

Local dispatch skips sockets and wire encoding while preserving mTLS identity,
authorization, bounds, and serving checks. Physical-node count, Raft-group
count, and replication factor are independent.

## Core data flows

### An embedded update

1. Bind SQL arguments, check row constraints and compute index changes.
   The keyed document API also validates and canonicalizes JSON.
2. For durable writes, sync the recovery record before readers see the
   change. For multiple tables, [one transaction decision](transactions.md)
   covers all journals.
3. Publish the row and its index entries together. A later checkpoint
   folds durable changes into the primary pages.

This gives `Update` logical failure-atomic publication. Preparing space
can publish a content-equivalent topology generation first.
`Generation may advance` even when the row update fails.

### A replicated update

The gateway looks up the groups that own the row and indexes. An eligible
single-group write can commit directly. If several groups participate, the
[request ledger](design/exactly-once-writes.md) records work and the
[coordinator](design/distributed-transactions.md) records the decision.
[Topology changes](design/topology-changes.md) can delay or invalidate a route.

### A read

An embedded reader pins a generation. An ordinary distributed query can
observe a different point in each group. [Read policies](design/reads-and-time.md)
determine which replicas may answer. An [as-of query](design/as-of-reads.md)
asks each target to reconstruct the same time.

[Corpus snapshots](api/corpus.md) have a separate publication boundary.
An application can replace a search index and its graph together while
readers finish using the previous version.

## Key tradeoffs and boundaries

| Choice | Benefit | Constraint |
| --- | --- | --- |
| Immutable generations | Readers keep a stable view | Long-held snapshots pin extents and must be closed |
| Exact-index candidate rechecks | Exact JSON comparison semantics preserved | Recheck work scales with candidate count |
| Bounded workspaces & admission | Predictable memory and fail-closed errors | Queries fall back to scan or return budget errors |
| Shared node log | One sync per multi-group wave | Group ordering and fences remain strictly independent |
| Lock-free COW snapshots (catalog, plan cache, authorizer) | Hot-path reads take no lock | Writers pay small copy-on-update cost |

- Embedded packages open no sockets; distributed services require mTLS 1.3
  bound to binary NodeIDs and policy-generation capabilities (plaintext is
  opt-in loopback-only). See [security model](design/security.md).
- `ResidentBytes` and `ResourceGuard` watermarks bound named caches and
  admission, not hard OS RSS/FD limits.

## Source map

- Keyed documents & transactions: [vibedb.go](../documents/vibedb.go), [vibedb_txn.go](../documents/vibedb_txn.go)
- Query & planner: [query/](../query/), [planner/](../planner/), [query execution](design/query-execution.md)
- Physical node & gateway: [cmd/vibedb-shard/serve_node.go](../cmd/vibedb-shard/serve_node.go), [internal/gatewayruntime/](../internal/gatewayruntime/)
- Consensus & storage: [internal/raftmember/](../internal/raftmember/), [internal/multiraft/](../internal/multiraft/), [internal/raftstore/](../internal/raftstore/), [store/durable/](../store/durable/)
