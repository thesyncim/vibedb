# Reference

[VibeDB](../../README.md) / [Documentation](../README.md) / Reference

SQL support, wire formats, and resource limits vary by interface and build
revision. Review [compatibility status](../status.md) before upgrading or
changing builds.

| Interface | Specifications |
| --- | --- |
| SQL statements, parameters, and types | [SQL dialect](sql.md) · [Procedures](procedures.md) · [Triggers](triggers.md) |
| Client connections | [Protocol map](protocols.md#protocol-map) · [Native SQL frames](native-wire.md) |
| Request limits and disk spill | [Defaults and limits](limits.md) · [Operator settings](limits.md#limits-you-can-set) |
| Commands, flags, and exit status | [Command-line reference](cli.md) · [Import measurements](import-measurements.md) |
| Files, pages, and network messages | [Format 0 on disk](../format.md) · [Internals Manual](../formats/README.md) |

## Applications

| Operation | Reference |
| --- | --- |
| Define a table | [Column types](sql.md#column-types) · [Constraints](sql.md#constraints-and-generated-values) · [Index selection](sql.md#choose-an-index) |
| Partition a table or store it by column | [Range partitions](sql.md#range-partitioned-tables) · [Columnar tables](sql.md#columnar-tables) |
| Read modified values with `RETURNING` | [Update a row](sql.md#update-delete-and-merge) · [Return changed rows](sql.md#return-changed-rows) |
| Check statement restrictions | [Procedure limits](procedures.md#check-the-limits-first) · [Trigger limits](triggers.md#check-the-limits-first) |
| Stream large results | [RF3 streaming](sql.md#distributed-result-streaming) · [PostgreSQL bounds](limits.md#query-sql-and-pgwire) · [Native frame size](native-wire.md#frame-layout) |
| Validate driver SQL | [PostgreSQL compatibility](../status.md#postgresql-compatibility) · [Workload checks](../compatibility/sql-workload.md) |

## Operations

**Keep the original dump.** Bulk import requires a fresh local catalog, and
an interrupted `--bulk` load
[blocks future opens](cli.md#choose-a-durability-boundary).

| Task | Reference | Procedure |
| --- | --- | --- |
| Start three nodes | [`cluster dev` flags](cli.md#cluster-dev) | [Local cluster](../operations/local-cluster.md) |
| Investigate an unhealthy node | [`cluster doctor`](cli.md#cluster-doctor) | [Troubleshooting](../operations/troubleshooting.md) |
| Import a PostgreSQL dump | [Loader options](cli.md#import-pg_dump-streaming-loader) | [Measure ordinary and bulk imports](import-measurements.md#measure-your-own-dump) |
| Restore a cluster | [Backup and archive commands](cli.md#backup-and-archive-replay) | [Backup and restore](../operations/backup-restore.md) |
| Interpret a catalog copy | [Files needed for recovery](../format.md#recovery-unit) | [Inspect a checkpoint](../format.md#inspect-the-tutorial-database) |

## Binary formats

Decoders must match the writer's revision. The
[Internals Manual](../formats/README.md) documents the on-disk layouts for
[storage leaves](../formats/storage-leaves.md),
[WAL](../formats/wal-and-durability.md), and [indexes](../formats/indexes.md).
For interprocess messages, see [wire protocols](../formats/wire-protocols.md)
and [replication](../formats/distributed-and-replication.md).

## Test coverage

The [embedded write matrix](../capabilities.md) summarizes local commit
guarantees, while the [distributed feature ledger](../distributed-feature-state.md)
tracks cluster support. For the corresponding process and fault tests, see
the [qualification guide](../qualification/README.md).
