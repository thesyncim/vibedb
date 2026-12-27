# VibeDB documentation

[VibeDB](../README.md) / Documentation

Which stations have a lounge within reach of Harbor? From the repository
root with Go 1.27, run the in-memory [tour](../examples/tour/main.go).

```sh
go run ./examples/tour
```

Compare [the routes before and after rollback](../README.md#try-it-in-a-minute),
then [take the tour](../README.md#take-the-tour) or choose a task below.

## Start with a task

| I want to… | Start here | Then check |
| --- | --- | --- |
| Keep a booking across restarts | [First Go database](getting-started.md) | [Sessions and cursors](api/sql.md) |
| Move a passenger to another train | [Transaction example](../examples/transaction/main.go) | [Commit and retry](transactions.md#commit-and-retry) |
| Find a station and plan a route | [Text search](api/search.md) · [Vectors](api/vectors.md) | [Live graph queries](api/sql-graph.md) |
| Connect an application | [Choose an API](api/README.md) | [Go pools and Bun](api/go-sql.md) · [Native TCP](api/native-tcp.md) |
| Use PostgreSQL clients | [Connect with `psql`](api/pgwire.md) | [Test a workload](compatibility/sql-workload.md) |
| Run three replicas | [Local RF3 cluster](operations/local-cluster.md) | [Deployment checklist](operations/production-readiness.md) |
| Resolve a timeout or outage | [Troubleshooting](operations/troubleshooting.md) | [Uncertain writes](operations/troubleshooting.md#resolve-an-uncertain-write) · [Node failure](operations/node-failure.md) |

**Before relying on a build**, review [limitations and compatibility](status.md).
Pin the revision and keep its binaries with your backups.

<a id="every-page-at-this-level"></a>

## Guides and reference

| Section | Look up |
| --- | --- |
| [Runnable examples](../examples/README.md) | [Last seat](../README.md#1-sell-the-last-seat) · [Search and routing](../examples/tour/main.go) · [Restart](../examples/restart/main.go) |
| [API guides](api/README.md) | [Go sessions](api/sql.md) · [Result sets](api/result-sets.md) · [Jobs](api/jobs.md) · [Corpus snapshots](api/corpus.md) |
| [SQL](reference/sql.md) | [Tables, JSON and indexes](data-model.md) · [Procedures](reference/procedures.md) · [Triggers](reference/triggers.md) |
| [Operations](operations/README.md) | [Embedded backup](operations/embedded-backup.md) · [Cluster restore](operations/backup-restore.md) · [Promotion](design/local-promotion.md) |
| [Reference](reference/README.md) | [Commands](reference/cli.md) · [Limits](reference/limits.md) · [Protocols](reference/protocols.md) · [Native wire](reference/native-wire.md) |

## Understand how it works

| Question | Read |
| --- | --- |
| Where does a statement run? | [Architecture](architecture.md) · [Query execution](design/query-execution.md) · [Distributed plans](distributed-optimizer.md) |
| Which writes survive a crash? | [Transactions](transactions.md) · [Durability](durability.md) · [Replicated retries](design/exactly-once-writes.md) |
| How does the engine store a row? | [Storage engines](store.md) · [Keys and JSON](document-model.md) · [Format 0 on disk](format.md) |
| Which guarantees have tests? | [Embedded write matrix](capabilities.md) · [Distributed feature ledger](distributed-feature-state.md) · [Qualification](qualification/README.md) |
| How do I compare builds? | [Measurement guide](performance.md) · [Benchmarks](benchmarks/README.md) · [SIMD](simd.md) |

### Internals Manual

Use the [design notes](design/README.md) for invariants and the
[Internals and Binary Formats Manual](formats/README.md) for byte layouts.
Match the decoder to the writer's revision, even when version bytes agree.

| Chapter | Follow |
| --- | --- |
| [1. Storage leaves](formats/storage-leaves.md) | A row into a columnar leaf and its sidecars |
| [2. WAL and durability](formats/wal-and-durability.md) | A redo batch through journal framing and recovery |
| [3. Indexes](formats/indexes.md) | Posting lists, vector indexes and sealed graphs |
| [4. Wire protocols](formats/wire-protocols.md) | A PostgreSQL v3 message or native frame |
| [5. Distributed exchange and replication](formats/distributed-and-replication.md) | Shard results, replicated commands and Raft transport |

## Work on VibeDB

[Contributing](../CONTRIBUTING.md) · [Developer guide](development/README.md) · [Repository map](development/repository-map.md) · [Build and test](development/build-and-test.md) · [Documentation style](STYLE.md) · [Provenance](provenance.md) · [Security](../SECURITY.md)
