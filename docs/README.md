# VibeDB documentation

[Project home](../README.md) · [Compatibility](status.md)

## Try VibeDB

- [Store a document and check it after restart](getting-started.md) with Go.
- [Create a table on a local cluster](operations/local-cluster.md) with `psql`.
- [Choose an API](api/README.md) if you already have a workload in mind.

## Build an application

| Task | Guides |
| --- | --- |
| Model a record | [Keys and JSON](data-model.md) · [Collections and indexes](api/native.md) |
| Find records | [Typed queries](api/query.md) · [Text search](api/search.md) · [Corpus and graph](api/corpus.md) |
| Use SQL | [Go driver](api/sql.md) · [PostgreSQL clients](api/pgwire.md) · [SQL reference](reference/sql.md) · [Porting checks](compatibility/sql-workload.md) |
| Handle failures | [Transaction retries](transactions.md) · [Durability](durability.md) · [Distributed write retries](design/exactly-once-writes.md) |

## Run a database

The [operations guide](operations/README.md) covers deployment, monitoring,
scaling and recovery. Start with [embedded backups](operations/embedded-backup.md)
for local files or [deployment readiness](operations/production-readiness.md)
for a cluster. Look up [commands](reference/cli.md), [limits](reference/limits.md)
and [protocols](reference/protocols.md) in the [reference](reference/README.md).

## Understand or change the code

Follow a request through the [architecture](architecture.md), then use the
[design notes](design/README.md) to find the relevant protocol. The
[developer guide](development/README.md) covers building, testing and debugging.
Read [contributing](../CONTRIBUTING.md) before opening a change.

For evidence about a specific build, check the [embedded tests](capabilities.md),
[distributed feature tests](distributed-feature-state.md) and
[CI workflows](qualification/README.md). For performance questions, start with
[benchmark methods](benchmarks/README.md) and [interpreting results](performance.md).
