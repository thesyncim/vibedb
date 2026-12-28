# VibeDB design notes

[Documentation](../README.md) / Design · [Stability](../status.md)

These notes describe the invariants, protocols, storage layouts, and failure
boundaries of VibeDB's embedded and distributed subsystems. For an end-to-end
overview of how a SQL statement travels from a client connection to storage and
replication, see [architecture](../architecture.md). Planned engine changes
and their completion criteria are tracked in [engine restructuring](structural-work.md).

## Embedded and storage layers

| Topic | Documentation |
| --- | --- |
| Table layouts, primary keys, and JSON document encoding | [Tables and keys](../data-model.md), [JSON encoding](../document-model.md) |
| Live property graphs backed by SQL tables and indexes | [Property graphs](property-graphs.md) |
| Access paths, execution pipeline, distributed planning, and vectorized kernels | [Query execution](query-execution.md), [distributed optimizer](../distributed-optimizer.md), [SIMD](../simd.md), [expression JIT](exprjit.md) |
| MVCC isolation, conflict rules, and savepoints | [Isolation and conflicts](../transactions.md) |
| Crash durability and on-disk structures | [Durability](../durability.md), [disk format](../format.md) |
| Snapshot pins, handle lifetimes, and epoch reclamation | [Snapshot and handle ownership](../store.md) |

## Distributed RF3 architecture

When a client loses its connection before receiving a reply to a distributed
write, resolution follows four layers:

1. Identify the Raft group that owned the target keys when the gateway
   [routed the request](routing.md).
2. Confirm how that group's voters [replicated and persisted the log entry](replication.md).
3. Resolve the retry against the [request ledger](exactly-once-writes.md) using
   the original request identity.
4. For operations spanning multiple groups, follow the
   [coordinator decision and recovery protocol](distributed-transactions.md).
   Per-group write sets that exceed one replicated command are staged and
   released as [paged transaction targets](paged-transaction-targets.md).

Distributed reads depend on which replica may answer and what freshness bound
the caller requires. [Read authority and clocks](reads-and-time.md) specifies
leader `ReadIndex`, read authority grants, follower barriers, and bounded
staleness; [as-of reads](as-of-reads.md) covers historical reconstruction from
the before-image window; and the [history checker](snapshot-history-checker.md)
tests cross-group observations against a single-snapshot model.

Ownership changes fall into three distinct mechanisms:

- [Promotion](local-promotion.md) transfers an embedded database to a new host
  or a three-replica cluster and permanently fences the original writer. The
  same guide links to live snapshots, HTTPS mirrors, and multi-host voter
  placement.
- [Topology changes](topology-changes.md) move replicas and split key ranges
  within an existing cluster while preserving single ownership per range.
- [Backup and restore](backup-restore.md) cuts a consistent recovery point
  across groups and gates activation of the forked target cluster.

Peer authentication, capability enforcement, and delegation are documented in
the [security model](security.md). Operational commands live in the
[operator runbooks](../operations/README.md), and test coverage lives in
[qualification](../qualification/README.md).

## Index of design notes

Each design note appears once below. Where a note defines a core invariant,
the last column summarizes it, and the linked page names the source files and
tests behind it. An empty cell marks a note without a single governing
invariant, such as one that records measurements or a work plan.

| Page | Scope | Core invariant |
| --- | --- | --- |
| [As-of reads](as-of-reads.md) | Historical reads at a past timestamp via closed timestamps and the before-image window. | An `AS OF` query returns the rows committed at or below its timestamp in every group it reads, or it fails. |
| [Backup and restore internals](backup-restore.md) | Shared-timestamp cluster backups, certificate-last publication, and gated restore activation. | A published default backup holds each distributed transaction in every participating group's artifact or in none. |
| [Distributed transactions](distributed-transactions.md) | Cross-group two-phase commit, intent reservation, inline recovery, reclaim floors, and phantom protection. | The groups a coordinated write touches all publish its rows or none do. |
| [Exactly-once writes](exactly-once-writes.md) | Request identities, durable ledger lifecycle, direct-lane retries, ledger splits, and split receipts. | One request identity has at most one outcome, and a retry never applies it twice. |
| [Expression JIT](exprjit.md) | W^X expression compiler, SSA IR, ABI layout, static machine-code verification, and differential oracle. | Native code runs only after it passes verification; a program that fails any check runs in the interpreter. |
| [Live snapshots](live-snapshots.md) | Consistent `Save` snapshots, continuous journal cursors, publisher checkpoints, packed frames, and oversized cuts. | A restore point is one complete committed cut; a torn or corrupt frame is never applied. |
| [Backups, mirrors and promotion](local-promotion.md) | Decision matrix and schema preconditions across backups, mirrors, handoff, and RF3 promotion. | A destination that cannot keep every schema rule is refused before the source is fenced. |
| [Mirror snapshots](mirror-snapshots.md) | Offline versioned snapshots, HTTPS mirroring, delta transfers, and coordinated mirror workers. | `CURRENT` names only a version whose files have been verified and synced. |
| [Offline promotion](offline-promotion.md) | Promoting a closed standalone database to three local replicas and recovering interrupted runs. | The source is fenced only after every replica copy verifies, and nodes start only from an active job. |
| [Online index builds](online-index-builds.md) | Proposed F1-style asynchronous index DDL removing the shadow image and write drain. | Proposed: at most two adjacent schema versions are live at once. |
| [Online promotion](online-promotion.md) | Bootstrapping three replicas from a live database with incremental catch-up and fenced cutover. | At most one side accepts writes at any moment. |
| [Paged transaction targets](paged-transaction-targets.md) | Chain-rooted multi-command staging, release, and abort for write sets exceeding one Raft command. | A target votes yes only after its digest chain proves every page, and then every release page succeeds. |
| [Promotion costs](promotion-costs.md) | Measurements of cutover downtime, catch-up throughput, replay memory, and split retention overhead. |  |
| [Promotion voters](promotion-voters.md) | Three-host voter placement, launcher protocol, ledger recovery, and resumable seed transfer. |  |
| [Property graphs](property-graphs.md) | Live SQL-backed property graphs, replicated traversals, adjacency index selection, and cached route revalidation. |  |
| [Query execution](query-execution.md) | Access paths, `EXPLAIN` plans, distributed read paths, spilling merges, and shard cursors. |  |
| [Reads and time](reads-and-time.md) | Read policies, closed timestamps, replica selection, read authority leases, and HLC commit timestamps. | A strong read returns every write acknowledged before it began, for each group it touches. |
| [Replication](replication.md) | Raft configuration, execution lanes, shared node logs, WAL persistence, idle quiescence, and peer transport. | A write is acknowledged only after a majority has it on durable storage. |
| [Routing](routing.md) | Catalog generations, route seeds, command fences, route forwarding, and schema generation switches. | A replica admits a command only if its fence matches the replica's current one. |
| [Security](security.md) | Mutual TLS node identity, ALPN separation, capability delegation, WAL encryption, and multi-gateway role leases. | An operation runs only for a proven identity whose policy grants its capability. |
| [History checker](snapshot-history-checker.md) | Observation-based consistency checks, causal-reverse analysis, StrictOrder clock rounds, and mutation testing. |  |
| [Engine restructuring](structural-work.md) | Work plan for shared commit, epoch reclamation, journal rotation, execution, and performance budgets. |  |
| [Topology changes](topology-changes.md) | Replica moves, frontend drain, hot-shard split cursors, transaction barriers, and leader transfer. | Each key range has exactly one serving group in any catalog generation. |
| [Writer handoff](writer-handoff.md) | Fenced ownership transfer between standalone hosts coordinated by a quorum-backed ledger. | One transfer name and journal position has at most one owner. |

## Core glossary

| Term | Meaning |
| --- | --- |
| Generation | A published version of a table, layout, catalog, or schema. Versions are comparable only within their own scope. |
| Shard | A contiguous key range routed to an owning group. |
| Memory session, file session, file catalog | The two embedded database modes and the on-disk backing state of a file session. See [Go sessions](../api/sql.md#one-api-for-three-deployments). |
| RF3 | Replication factor three: every Raft group has three voting replicas. |
| Development cluster | The three local processes supervised by `vibedb cluster dev`. See [local cluster](../operations/local-cluster.md). |
| Raft group | A set of replicas agreeing on one ordered log, serving either a data range or system state such as the catalog or request ledger. |
| Physical node | A process hosting a frontend and replicas belonging to many Raft groups. |
| Command fence | Routing, ownership, schema, and policy versions checked before a command enters Raft. |
| Request identity | An authenticated key allowing a retry to locate and return the outcome of the original write. |
