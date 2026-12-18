# VibeDB documentation

[First database](getting-started.md) · [Limitations](status.md) · [SQL reference](reference/sql.md) · [Troubleshooting](operations/troubleshooting.md)

## Try it

| Goal | Start here |
| --- | --- |
| Embed VibeDB in Go | [Sell the last seat](../README.md#try-it-in-memory), then [restart with a file](getting-started.md). |
| Connect with PostgreSQL tools | [Start three nodes](operations/local-cluster.md) and verify a row after restart. |
| Query a graph | [Reroute a train](api/sql-graph.md) with an ordinary SQL update. |
| Try search | [Rank text](api/search.md) or [find similar vectors](api/vectors.md). |

## Build and operate

- **[Go API](api/README.md)** · [Prepared statements](api/sql.md#prepare-a-statement) · [TCP](api/native-tcp.md) · [database/sql and Bun](api/go-sql.md)
- **[SQL](reference/sql.md)** · [Tables and JSON](data-model.md) · [Transactions](transactions.md) · [Procedures](reference/procedures.md) · [Triggers](reference/triggers.md)
- **[Operations](operations/README.md)** · [Jobs](api/jobs.md) · [Backups and promotion](design/local-promotion.md) · [Node failure](operations/node-failure.md)
- **[Reference](reference/README.md)** · [Commands](reference/cli.md) · [Limits](reference/limits.md) · [Protocols](reference/protocols.md) · [Disk format](format.md)

## Go deeper

| Question | Read |
| --- | --- |
| Where does a write go? | [Follow a statement](architecture.md) · [Design notes](design/README.md) |
| Did the write commit? | [Local recovery](durability.md) · [Distributed retries](design/exactly-once-writes.md) |
| What do these bytes mean? | [Decode a TCP exchange](reference/native-wire.md) · [Inspect root headers](format.md#inspect-the-tutorial-database) |
| What has been tested? | [Embedded writes](capabilities.md) · [Distributed features](distributed-feature-state.md) · [Benchmarks](benchmarks/README.md) |
| Where can I change it? | [Repository map](development/repository-map.md) · [Build and test](development/build-and-test.md) · [Contributing](../CONTRIBUTING.md) |
