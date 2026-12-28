# VibeDB documentation

[VibeDB](../README.md) / Documentation

VibeDB runs embedded in Go, behind a PostgreSQL v3 server, or in an RF3
Multi-Raft cluster. The [compatibility guide](status.md) documents the
supported SQL subset and deployment limits; pin the revision you build
and keep matching binaries alongside backups.

## Getting started

| Deployment | Setup | Client interface |
| --- | --- | --- |
| Embedded memory | [In-memory example](../README.md#try-it-in-a-minute) | [Go sessions and cursors](api/sql.md) |
| Embedded file | [Create and reopen a catalog](getting-started.md) | [Native Go](api/sql.md#embedded-sessions) · [`database/sql` and Bun](api/go-sql.md) |
| PostgreSQL v3 | [Server configuration](api/pgwire.md) | [Client compatibility](status.md#postgresql-compatibility) · [Workload tests](compatibility/sql-workload.md) |
| Distributed SQL | [Local RF3 cluster](operations/local-cluster.md) | [PostgreSQL gateway](api/pgwire.md#writes-on-the-cluster-endpoint) · [Native TCP](api/native-tcp.md) |

Run the [multi-model example](../examples/tour/main.go) from the
repository root with Go 1.27 to execute SQL, full-text search, vector
search, and graph traversal in a single in-memory session.

```sh
go run ./examples/tour
```

[Expected output](../README.md#try-it-in-a-minute) · [Example programs](../README.md#take-the-tour) · [All examples](../examples/README.md)

<a id="every-page-at-this-level"></a>

## Guides and reference

| Area | Documentation |
| --- | --- |
| [Client APIs](api/README.md) | [Prepared updates](../README.md#1-sell-the-last-seat) · [Result sets](api/result-sets.md) · [Jobs](api/jobs.md) · [Corpus snapshots](api/corpus.md) |
| [SQL](reference/sql.md) | [Data model](data-model.md) · [Procedures](reference/procedures.md) · [Triggers](reference/triggers.md) · [Partitions](reference/sql.md#range-partitioned-tables) · [Columnar tables](reference/sql.md#columnar-tables) |
| Search and traversal | [BM25](api/search.md) · [Vectors](api/vectors.md) · [Property graphs](api/sql-graph.md) |
| [Transactions](transactions.md) | [Multi-row example](../examples/transaction/main.go) · [Commit and retry](transactions.md#commit-and-retry) · [Durability](durability.md) |
| [Operations](operations/README.md) | [Deployment checklist](operations/production-readiness.md) · [Embedded backup](operations/embedded-backup.md) · [Cluster restore](operations/backup-restore.md) · [Promotion](design/local-promotion.md) |
| [Troubleshooting](operations/troubleshooting.md) | [Uncertain writes](operations/troubleshooting.md#resolve-an-uncertain-write) · [Node failure](operations/node-failure.md) |
| [Reference](reference/README.md) | [CLI](reference/cli.md) · [Limits](reference/limits.md) · [Protocols](reference/protocols.md) · [Native wire](reference/native-wire.md) |

## Architecture and verification

| Area | Documentation |
| --- | --- |
| Execution | [Architecture](architecture.md) · [Query execution](design/query-execution.md) · [Distributed plans](distributed-optimizer.md) |
| Replication | [Raft groups](design/replication.md) · [Distributed transactions](design/distributed-transactions.md) · [Request identity and retries](design/exactly-once-writes.md) |
| Storage | [Storage engines](store.md) · [Keys and JSON](document-model.md) · [Format 0](format.md) |
| Test coverage | [Embedded write matrix](capabilities.md) · [Distributed feature ledger](distributed-feature-state.md) · [Qualification](qualification/README.md) |
| Performance | [Measurement procedures](performance.md) · [Benchmarks](benchmarks/README.md) · [SIMD](simd.md) |

### Internals Manual

While the [design notes](design/README.md) explain engine invariants,
the [Internals and Binary Formats Manual](formats/README.md) specifies
exact byte layouts. Always match the decoder to the writer's revision,
because incompatible builds can share a format number.

| Chapter | Contents |
| --- | --- |
| [1. Storage leaves](formats/storage-leaves.md) | Document stripes, columnar batches, and fixed-schema layouts |
| [2. WAL and durability](formats/wal-and-durability.md) | Redo records, journal framing, and recovery |
| [3. Indexes](formats/indexes.md) | Posting lists, vector indexes, and sealed graphs |
| [4. Wire protocols](formats/wire-protocols.md) | PostgreSQL v3, `COPY`, and native binary frames |
| [5. Distributed exchange and replication](formats/distributed-and-replication.md) | Shard results, replicated commands, and Raft transport |

## Development

[Contributing](../CONTRIBUTING.md) · [Developer guide](development/README.md) · [Repository map](development/repository-map.md) · [Build and test](development/build-and-test.md) · [Documentation style](STYLE.md) · [Provenance](provenance.md) · [Security](../SECURITY.md)
