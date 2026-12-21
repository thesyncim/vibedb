# Limitations and compatibility

[Documentation](README.md) · [Numeric limits](reference/limits.md) · [Deployment checklist](operations/production-readiness.md)

VibeDB is in development and nothing is released. This page lists what
will surprise you, so you can decide before you build on it. Three habits
cover most of the risk.

1. Pin a revision and keep the matching binaries with your backups.
2. Test an upgrade on a copy. Disk and wire formats can change between builds.
3. Run your own workload against the interface you plan to use.

## Known limitations

Each row links to the page with the detail.

| If you need… | Plan for this |
| --- | --- |
| [In-memory SQL](api/sql.md#in-memory-limits) | Each database is private and volatile. A VALUES upsert can target the primary key or a declared unique key. Declare foreign keys at table creation. Use a file for HNSW indexes. |
| [Concurrent callers](api/go-sql.md) | A native session serves one caller and one open result at a time. One process owns a file catalog. Use a pool within that process or connect through a server. |
| [Large transactions](transactions.md#large-transactions) | A file-backed transaction has no row or table count limit. On Unix, a table's pending rows move to a spill file beside the catalog past about 64 MiB. Elsewhere they stay in memory, up to 1 GiB per table. A [replicated transaction](reference/limits.md#transaction-size) has no row, key or byte limit unless an operator [sets one](reference/limits.md#limits-you-can-set): the gateway spills its workspace past a bounded heap. There is no default 256-group admission limit. The durable decision must still fit its record format. Each 256-mutation page is one consensus round, so very large commits are slow. |
| [Large reads](reference/limits.md#query-sql-and-pgwire) | The default materialized result caps are 100,000 rows and 64 MiB. Only some plans stream. [Native TCP](reference/native-wire.md#frame-layout) caps each frame body at 16 MiB. On the cluster, a [streamed result](reference/sql.md#distributed-result-streaming) has no row or byte cap. **Known defect:** on the cluster, an autocommit `SELECT` with a duplicate-eliminating set operation, a predicate subquery or a recursive CTE still fails with `54000` once its result passes 4 MiB, because those shapes do not stream. Single-table scalar `DISTINCT` can spill and paginate when ordering by a projected output. Large read-write scans have previously returned `54000` beyond 65,536 keys. The coordinator can spill larger read sets, and a scan is one [read span](design/distributed-transactions.md#read-spans-and-phantoms) rather than one entry per key. RF3 validates read spans on the shard, so an insert into a range a serializable transaction scanned conflicts at commit, and writes outside the scanned ranges do not. |
| [Live SQL graphs](api/sql-graph.md) | One vertex table and one edge table per binding. Use `CREATE PROPERTY GRAPH` for a persistent definition. Session bindings are temporary. A file session needs an index on the edge source column. Replicated queries require autocommit. Use row predicates on edges and nonnegative integer weights. Returning edge IDs requires an integer primary key. |
| [Search](api/search.md) and [vectors](api/vectors.md) | A text index covers one string column. An HNSW index needs a file catalog. In memory, vector ordering scans every row. On the [cluster](operations/local-cluster.md), run `CREATE EXTENSION vector` once before using the distance operators. The cluster catalog records it for every SQL endpoint, across restarts. Inside `BEGIN`, cluster text search builds a temporary index over transaction-visible rows at the gateway. Use autocommit for large corpora. |
| [Online promotion](design/local-promotion.md#check-before-you-move) | Check the schema first. Views, sequences, roles, persistent property graphs and unique secondary indexes block promotion. Columnar writes stream incrementally. A live cursor provisions empty tables before the first insert. A [publisher checkpoint](design/live-snapshots.md#restart-a-local-publisher) can avoid reseeding on restart. Exhausting journal history or changing the catalog can force a new seed. Each table declaration must state the source table's CHECK, DEFAULT, generated-column and foreign-key rules exactly. Cutover stops source writes permanently and clients reconnect. Voters share one host by default. Online promotion can [place voters on separate hosts](design/promotion-voters.md). |
| [High availability](operations/production-readiness.md) | Each three-voter group needs a majority. Separate hosts to tolerate host failure. Controller failover requires explicit configuration. |
| [Cluster backups](operations/backup-restore.md) | A backup exports every group at one shared timestamp, so a transaction across groups is captured whole or not at all. Check for `consistent=true` in the response. `--allow-partial-transactions` opts out and can capture such a transaction in only some groups. Restore needs the original build and fresh identities. |

**Lost a write reply?** A timeout can follow a successful commit, so a
blind retry can apply the write twice. Check the
[local outcome](durability.md#operator-rules) or reuse the
[cluster retry identity](design/exactly-once-writes.md) before sending
the write again.

## PostgreSQL compatibility

`psql`, pgx, lib/pq, JDBC and Bun connect over the PostgreSQL v3
protocol. Connecting is not the same as compatibility. The server
[reports version 16.0](../pgwire/server.go) so clients accept it, and the
[comparison tests](../integration/pgcompat/README.md) use PostgreSQL 18.6.
Neither number implies full SQL parity.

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

## What has been tested

| Question | Evidence |
| --- | --- |
| Which embedded writes commit together? | The [embedded write matrix](capabilities.md), generated from executable cases |
| Which cluster features have a command and fault tests? | The [distributed feature ledger](distributed-feature-state.md). Partial means only the linked conditions were tested. |
| Which process and fault workflows run in CI? | The [qualification workflows](qualification/README.md) |
| How fast is it on my data? | [Measure it](performance.md) with your own rows and concurrency |
