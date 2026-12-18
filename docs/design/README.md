# Follow a read or write through VibeDB

[Documentation](../README.md) / Design · [Stability](../status.md)

Start with [how a SQL statement reaches storage](../architecture.md).
It follows a train service from a local edit to a replicated commit.
Use the questions below to follow one part of that journey in detail.

## Embedded and storage layers

| Question | Read |
| --- | --- |
| Which values belong in columns? | [Tables and keys](../data-model.md) and [JSON encoding](../document-model.md) |
| How does an updated edge change the shortest route? | [A graph over tables](property-graphs.md) |
| Why does a query read more rows than it returns? | [Query execution](query-execution.md), [distributed planning](../distributed-optimizer.md) and [SIMD](../simd.md) |
| Can a concurrent transaction change my result? | [Isolation and conflicts](../transactions.md) |
| Which changes survive a crash? | [Durability](../durability.md) and [disk format](../format.md) |
| Why are old pages still in use? | [Snapshot and handle ownership](../store.md) |

## Distributed RF3 design

For a write whose connection drops before the reply, follow four steps.

1. Find the group that owned the key when the gateway [routed the request](routing.md).
2. Check how replicas [agreed on the log entry](replication.md).
3. Identify the retry using the [request ledger](exactly-once-writes.md).
4. If the operation touched several groups, follow the [coordinator's
   decision and recovery](distributed-transactions.md).
   A transaction above 256 rows per table per group needs [paged
   targets](paged-transaction-targets.md), which are proposed but not built.

For a read, first ask which replica can answer and how fresh its result
must be. [Read authority and clocks](reads-and-time.md) covers that
choice. [As-of reads](as-of-reads.md) explains how far back a target can
reconstruct a row. The [history checker](snapshot-history-checker.md)
tests whether observations across groups fit one snapshot.

For a change of ownership, distinguish three operations.

- [Promotion](local-promotion.md) moves an embedded database to a new
  host or cluster. The same guide covers live copies and HTTPS mirrors.
- [Topology changes](topology-changes.md) move replicas and split
  ranges within an existing cluster.
- [Backup and restore](backup-restore.md) selects a recovery point and
  controls when a restored cluster can serve requests.

The [security model](security.md) describes how peers authenticate and
which actions can be delegated. Use [operator runbooks](../operations/README.md)
for commands and [qualification](../qualification/README.md) for what
the tests establish.

## Core glossary

| Term | Meaning |
| --- | --- |
| Generation | A published version of a table, layout, catalog or schema. Compare versions only within their own scope. |
| Shard | A range of keys routed to an owner. |
| Raft group | Replicas that agree on one ordered log. A group can hold a data range or system state such as the catalog. |
| Physical node | A process hosting a frontend and replicas of many groups. |
| Command fence | Routing, ownership, schema and policy versions checked before a command enters Raft. |
| Request identity | An authenticated key that lets a retry find the first committed outcome. |
