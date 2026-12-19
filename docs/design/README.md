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
   A group's share of a transaction that does not fit one replicated
   command is staged as [paged targets](paged-transaction-targets.md).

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

## What each page gives you

Each page below opens with the invariant it protects and names the tests
that pin it by file and function. Use the invariant to decide whether an
observation is a bug, and the tests to see the claim exercised.

| Page | Invariant, in one line |
| --- | --- |
| [Replication](replication.md) | A write is acknowledged only after a majority has it on durable storage. |
| [Routing](routing.md) | A replica admits a command only if its fence matches the replica's current one. |
| [Exactly-once writes](exactly-once-writes.md) | One request identity has at most one outcome, and a retry never applies it twice. |
| [Distributed transactions](distributed-transactions.md) | The groups a coordinated write touches all publish its rows or none do. |
| [Reads and time](reads-and-time.md) | A strong read returns every write acknowledged before it began, for each group it touches. |
| [Topology changes](topology-changes.md) | Each key range has exactly one serving group in any catalog generation. |
| [Online promotion](online-promotion.md) | At most one side accepts writes at any moment. |
| [Security](security.md) | An operation runs only for a proven identity whose policy grants its capability. |

## Every design page

| Page | What it answers |
| --- | --- |
| [As-of reads](as-of-reads.md) | How far back a read at a past timestamp can reconstruct a row. |
| [Backup and restore internals](backup-restore.md) | What makes a backup of several shards one point in time, and when a restored cluster may serve. |
| [Distributed transactions](distributed-transactions.md) | How a write across groups commits everywhere or nowhere, and how it recovers. |
| [Exactly-once writes](exactly-once-writes.md) | How a retry finds the first outcome of a request instead of applying it twice. |
| [Live snapshots](live-snapshots.md) | How `Save` copies a running database and how a journal follows its changes. |
| [Backups, mirrors and promotion](local-promotion.md) | Which of backup, mirror, handoff and promotion fits, and what to check before a move. |
| [Mirror snapshots](mirror-snapshots.md) | How saved versions are pulled over HTTPS and restored as an independent copy. |
| [Offline promotion](offline-promotion.md) | How a closed database becomes three replicas. |
| [Online index builds](online-index-builds.md) | How an index is added in F1-style schema steps without draining writes (proposed). |
| [Online promotion](online-promotion.md) | How a running database moves to three replicas with one writer at any moment. |
| [Paged transaction targets](paged-transaction-targets.md) | How a group commits a write set larger than one replicated command, page by page. |
| [Promotion costs](promotion-costs.md) | How to measure the interval a client sees during an online promotion. |
| [Property graphs](property-graphs.md) | How a table edit changes the next graph query. |
| [Query execution](query-execution.md) | How a query finds its rows and why it can read more than it returns. |
| [Reads and time](reads-and-time.md) | Which replica may answer a read and how fresh the answer is. |
| [Replication](replication.md) | What a majority acknowledges before a write is confirmed. |
| [Routing](routing.md) | How a replica refuses a request planned against an old catalog. |
| [Security](security.md) | How peers prove an identity and which capability each operation needs. |
| [History checker](snapshot-history-checker.md) | How observations across groups are tested against one snapshot. |
| [Topology changes](topology-changes.md) | How replicas move and ranges split while one group serves each key. |
| [Writer handoff](writer-handoff.md) | How write access moves from one standalone host to another. |

## Core glossary

| Term | Meaning |
| --- | --- |
| Generation | A published version of a table, layout, catalog or schema. Compare versions only within their own scope. |
| Shard | A range of keys routed to an owner. |
| Raft group | Replicas that agree on one ordered log. A group can hold a data range or system state such as the catalog. |
| Physical node | A process hosting a frontend and replicas of many groups. |
| Command fence | Routing, ownership, schema and policy versions checked before a command enters Raft. |
| Request identity | An authenticated key that lets a retry find the first committed outcome. |
