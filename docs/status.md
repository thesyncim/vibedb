# Limitations and compatibility

[Documentation](README.md) · [Numeric limits](reference/limits.md) · [Deployment checklist](operations/production-readiness.md)

VibeDB is in development. Pin a revision, keep the matching binaries
with your backups and test upgrades on a copy.

## Known limitations

| If you need… | Plan for this |
| --- | --- |
| [In-memory SQL](api/sql.md#in-memory-limits) | Each database is private and volatile. Target the primary key for upserts. Declare foreign keys at table creation. Use a file for HNSW indexes. |
| [Concurrent callers](api/go-sql.md) | A native session serves one caller and one open result at a time. One process owns the local catalog. Use a pool within that process or connect through a server. |
| [Large transactions](transactions.md#large-transactions) | A file-backed transaction has no row or table count limit. Its pending rows stay in memory, up to 1 GiB per table. An autocommit statement still changes at most 64 rows per table, so wrap a larger one in a transaction. [Replicated transactions](design/distributed-transactions.md#limitations) allow 256 distinct row mutations per table per shard group. |
| [Large reads](reference/limits.md#query-sql-and-pgwire) | The default materialized result caps are 100,000 rows and 64 MiB. Only some plans stream. [Native TCP](reference/native-wire.md#frame-layout) caps each frame body at 16 MiB. |
| [Live SQL graphs](api/sql-graph.md) | One vertex table and one edge table per binding. Recreate it on each new session. Replicated queries require autocommit. Use row predicates on edges and nonnegative integer weights. Returning edge IDs requires an integer primary key. |
| [Online promotion](design/local-promotion.md#check-before-you-move) | Check the schema first. Foreign keys, views and unique secondary indexes can block promotion. Cutover stops source writes permanently and clients reconnect. The three initial voters share one host. |
| [High availability](operations/production-readiness.md) | Each three-voter group needs a majority. Separate hosts to tolerate host failure. Controller failover requires explicit configuration. |
| [Cluster backups](operations/backup-restore.md) | Default backups capture groups independently. A transaction can appear in only some groups. For a common recovery point, request a coordinated backup and check its timestamp. |

**Lost a write reply?** A timeout can follow a successful commit. Check the
[local outcome](durability.md) or [cluster retry identity](design/exactly-once-writes.md)
before sending the write again.

## PostgreSQL compatibility

Clients connect over PostgreSQL v3. The server [reports 16.0](../pgwire/server.go)
for client compatibility. The [comparison tests](../integration/pgcompat/README.md)
use PostgreSQL 18.6. None of these version numbers implies full SQL parity.

- [Client support](api/pgwire.md#limitations) includes selected catalog views. Logical replication, large objects and holdable cursors are unsupported.
- [Procedures](reference/procedures.md#check-the-limits-first) and [triggers](reference/triggers.md#check-the-limits-first) implement subsets of PL/pgSQL. Dynamic commands in procedures cannot run DDL. Trigger functions exclude dynamic SQL.
- [Test your workload](compatibility/sql-workload.md) with your client. The [required scripts](../integration/pgcompat/approved-tests.txt) cover specific cases. SQLite comparisons cover shared SELECT behavior.

## Build and data compatibility

The [version command](operations/upgrades.md) checks supplied versions.
Inventory peers separately. Keep matching [wire](reference/protocols.md)
and [disk](format.md) formats for restores. A format number can stay the
same across incompatible development builds.

For a legacy keyed JSON directory, export rows with the original build.
Load a fresh SQL catalog and compare keys, counts and values before
retiring the old directory.

## Platform support

[CI](../.github/workflows/ci.yml) runs unit, SQL, SIMD and storage race
tests on Linux amd64 and arm64. Linux amd64 also runs distributed fault
tests. macOS arm64 shares the portable replication suite. CI skips macOS
amd64 and only cross-compiles Linux 386 and Windows 386, amd64 and arm64.

Check [sync barriers](durability.md) and [read authority](design/reads-and-time.md)
on the target host. macOS uses ReadIndex.

## Interface maturity

Use the [embedded matrix](capabilities.md) to check which changes commit
together. The [distributed ledger](distributed-feature-state.md) lists the
commands and failure scenarios tested for each feature.

## Verification and compatibility

Match your environment to the [qualification workflows](qualification/README.md).
Measure [performance](performance.md) with your own data and concurrency.
