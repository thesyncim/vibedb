# Reference

[VibeDB](../../README.md) / [Documentation](../README.md) / Reference

Which syntax, flag or limit applies to this request? Start with the
interface you use and the revision you run. Check [compatibility](../status.md)
before changing builds.

| Look up | Start here |
| --- | --- |
| A statement, parameter or type | [SQL dialect](sql.md) · [Procedures](procedures.md) · [Triggers](triggers.md) |
| The listener for a client | [Protocol map](protocols.md#protocol-map) · [Native SQL frames](native-wire.md) |
| A rejected request or a spill to disk | [Defaults and limits](limits.md) · [Operator settings](limits.md#limits-you-can-set) |
| A command, flag or exit status | [Command-line reference](cli.md) · [Import measurements](import-measurements.md) |
| A file, page or network message | [Format 0 on disk](../format.md) · [Internals Manual](../formats/README.md) |

## Applications

| Question | Go to |
| --- | --- |
| Which columns can hold a timetable? | [Column types](sql.md#column-types) · [Constraints](sql.md#constraints-and-generated-values) · [Index selection](sql.md#choose-an-index) |
| How do I return a seat count after a sale? | [Update a row](sql.md#update-delete-and-merge) · [Return changed rows](sql.md#return-changed-rows) |
| Can a procedure or trigger run this statement? | [Procedure limits](procedures.md#check-the-limits-first) · [Trigger limits](triggers.md#check-the-limits-first) |
| Will the client receive a large result? | [RF3 streaming](sql.md#distributed-result-streaming) · [PostgreSQL bounds](limits.md#query-sql-and-pgwire) · [Native frame size](native-wire.md#frame-layout) |
| Does the server understand my driver's SQL? | [PostgreSQL compatibility](../status.md#postgresql-compatibility) · [Workload checks](../compatibility/sql-workload.md) |

## Operations

| Task | Reference | Procedure |
| --- | --- | --- |
| Start three nodes | [`cluster dev` flags](cli.md#cluster-dev) | [Local cluster](../operations/local-cluster.md) |
| Investigate an unhealthy node | [`cluster doctor`](cli.md#cluster-doctor) | [Troubleshooting](../operations/troubleshooting.md) |
| Import a PostgreSQL dump | [Loader options](cli.md#import-pg_dump-streaming-loader) | [Measure ordinary and bulk imports](import-measurements.md#measure-your-own-dump) |
| Restore a cluster | [Backup and archive commands](cli.md#backup-and-archive-replay) | [Backup and restore](../operations/backup-restore.md) |
| Interpret a catalog copy | [Files needed for recovery](../format.md#recovery-unit) | [Inspect a checkpoint](../format.md#inspect-the-tutorial-database) |

**Keep the original dump.** Bulk import requires a fresh local catalog.
An interrupted `--bulk` load [blocks future opens](cli.md#choose-a-durability-boundary).

For exact layouts, use the [Internals Manual](../formats/README.md).
Start with [storage leaves](../formats/storage-leaves.md),
[WAL](../formats/wal-and-durability.md) or [indexes](../formats/indexes.md)
for files, and [wire protocols](../formats/wire-protocols.md) or
[replication](../formats/distributed-and-replication.md) for traffic between processes.
Match the decoder to the writer's revision.

## What the tests cover

Check the [embedded write matrix](../capabilities.md) for local commit
guarantees and the [distributed feature ledger](../distributed-feature-state.md)
for cluster cases. The [qualification guide](../qualification/README.md)
lists the process and fault tests behind those cases.
