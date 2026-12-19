# VibeDB documentation

[Project overview](../README.md) · [First database](getting-started.md) · [Examples](../examples/README.md) · [Limitations](status.md) · [Troubleshooting](operations/troubleshooting.md)

New here? Run `go run ./examples/tour` from a checkout, then follow the
[tour in the overview](../README.md#take-the-tour). Each stop links to
the guide that explains it.

## Start with a task

| I want to… | Start here |
| --- | --- |
| Embed a database in a Go program | [Keep a reservation across restarts](getting-started.md), then [Go sessions](api/sql.md) |
| Group several writes | [Transactions](transactions.md) |
| Rank text or find similar vectors | [Full-text search](api/search.md) · [Vector search](api/vectors.md) |
| Find a route through my rows | [Graph queries from SQL](api/sql-graph.md) |
| Use a pool or an ORM | [database/sql and Bun](api/go-sql.md) |
| Connect `psql` or a PostgreSQL driver | [PostgreSQL endpoint](api/pgwire.md) |
| Check that my PostgreSQL application's SQL runs | [Test a PostgreSQL workload](compatibility/sql-workload.md) |
| Run three replicas on my laptop | [Local cluster](operations/local-cluster.md) |
| Know what is not supported | [Limitations](status.md) |

## Guides and reference

- **[API guides](api/README.md)** · [Sessions and cursors](api/sql.md) · [Native TCP](api/native-tcp.md) · [Jobs](api/jobs.md) · [Corpus and graph snapshots](api/corpus.md)
- **[SQL reference](reference/sql.md)** · [Tables, JSON and indexes](data-model.md) · [Procedures](reference/procedures.md) · [Triggers](reference/triggers.md)
- **[Operations](operations/README.md)** · [Embedded backup](operations/embedded-backup.md) · [Cluster backup and restore](operations/backup-restore.md) · [Node failure](operations/node-failure.md) · [Promotion](design/local-promotion.md)
- **[Reference](reference/README.md)** · [Commands](reference/cli.md) · [Limits](reference/limits.md) · [Protocols](reference/protocols.md) · [Disk format](format.md)

## Understand how it works

| Question | Read |
| --- | --- |
| Where does a write go? | [How a statement reaches storage](architecture.md) · [Design notes](design/README.md) |
| Did my write commit? | [What survives a crash](durability.md) · [Exactly-once retries on a cluster](design/exactly-once-writes.md) |
| Which engine holds my rows? | [Storage engines](store.md) · [Keys and JSON encoding](document-model.md) |
| What do these bytes mean? | [Disk format](format.md) · [Native wire format](reference/native-wire.md) |
| Why did the planner move data? | [Distributed queries](distributed-optimizer.md) · [Query execution](design/query-execution.md) |
| How fast is it, and how do I measure? | [Measure performance](performance.md) · [Benchmarks](benchmarks/README.md) · [SIMD](simd.md) |
| What has been tested? | [Embedded writes](capabilities.md) · [Distributed features](distributed-feature-state.md) · [Qualification](qualification/README.md) |

## Every page at this level

| Page | What it answers |
| --- | --- |
| [Getting started](getting-started.md) | How do I keep data in a file across restarts from a Go program? |
| [Limitations and compatibility](status.md) | What will surprise me before I build on it? |
| [Architecture](architecture.md) | Where does one SQL statement go in each deployment? |
| [Data model](data-model.md) | Which values get a typed column, a key or an index, and which stay in JSON? |
| [Document model](document-model.md) | What bytes are stored for a key and a row? |
| [Transactions](transactions.md) | What commits together, which isolation applies and how large can it get? |
| [Durability](durability.md) | Which acknowledged commits survive a crash? |
| [Storage engines](store.md) | When do I need the lower-level storage packages, and who owns their handles? |
| [Disk format](format.md) | What do the files in a database directory mean? |
| [Embedded write matrix](capabilities.md) | Which embedded writes commit together, case by case with their tests? |
| [Distributed feature ledger](distributed-feature-state.md) | Which cluster features have a command and which have fault or performance tests? |
| [Distributed queries](distributed-optimizer.md) | Why does a query move data between shards? |
| [Measure performance](performance.md) | How do I compare two builds and trust the number? |
| [SIMD](simd.md) | Is the vector code running, and does it match the scalar code? |
| [Provenance](provenance.md) | Where did a dependency or algorithm come from, and under what terms? |
| [Documentation style](STYLE.md) | How is a page here written and checked? |

## Work on VibeDB

[Contributing](../CONTRIBUTING.md) · [Developer guide](development/README.md) · [Repository map](development/repository-map.md) · [Build and test](development/build-and-test.md) · [Documentation style](STYLE.md) · [Provenance](provenance.md) · [Security](../SECURITY.md)
