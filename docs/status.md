# Limitations and compatibility

[VibeDB](../README.md) / [Documentation](README.md) / Status

**Pre-release.** VibeDB has no published release or backward compatibility
guarantee. Pin the revision, keep matching binaries with backups and
test upgrades on a copy. Run your own workload with the client and
storage mode you plan to use.

| What are you deciding? | Start here |
| --- | --- |
| Can I use my PostgreSQL driver and SQL? | [PostgreSQL compatibility](#postgresql-compatibility) · [Workload checks](compatibility/sql-workload.md) |
| Will my data and queries fit? | [Known limitations](#known-limitations) · [Numeric limits](reference/limits.md) |
| Can I move or restore a database? | [Promotion and recovery](#promotion-and-recovery) · [Build compatibility](#build-and-data-compatibility) |
| Which deployments have been tested? | [Platforms](#platform-support) · [Test evidence](#what-has-been-tested) · [Deployment checklist](operations/production-readiness.md) |

**Lost a write reply?** A timeout can follow a successful commit. A
blind retry can sell the same seat twice. [Resolve the original attempt](operations/troubleshooting.md#resolve-an-uncertain-write)
before sending another write.

- **Embedded file** — reopen and [inspect durable state](durability.md#operator-rules).
- **PostgreSQL** — look up a unique booking ID recorded with the sale.
  Reconnecting creates a new attempt.
- **Replicated `exec_batch`** — reuse the [request identity and canonical bytes](design/exactly-once-writes.md).

## Known limitations

### Sessions and indexes

| Feature | Boundary |
| --- | --- |
| [Memory](api/sql.md#in-memory-limits) | Each database is private and volatile. A `VALUES` upsert can target the primary key or a declared unique key. Declare foreign keys at table creation. |
| [Concurrent callers](api/go-sql.md) | One caller and one open result per native session. One process owns the file catalog. Use a pool in that process or connect through a server. |
| [Text search](api/search.md#search-inside-a-cluster-transaction) | A `tin` index covers one string column. Inside `BEGIN` the gateway builds temporary postings over transaction-visible rows. Use autocommit for large corpora. |
| [Vectors](api/vectors.md) | In-memory vector ordering scans every row. HNSW needs a file catalog. Run `CREATE EXTENSION vector` once before using distance operators. The [cluster catalog](operations/local-cluster.md) keeps it enabled across SQL endpoints and restarts. |
| [Live graphs](api/sql-graph.md) | One vertex table and one edge table per graph. `CREATE PROPERTY GRAPH` persists the definition. `TEMP` bindings last for the session. A file session needs an exact index on the edge source column. |
| [Route queries](api/sql-graph.md#read-live-replicated-edges) | Use row predicates on edges and nonnegative integer weights. Returning edge IDs requires an integer primary key. Replicated walks require strong autocommit. |

### Large transactions

| Deployment | What happens as the write grows |
| --- | --- |
| [File catalog](transactions.md#large-transactions) | No row or table count limit. On Unix a table's pending rows spill beside the catalog past about 64 MiB. Elsewhere they stay in memory, up to 1 GiB per table. |
| [RF3](reference/limits.md#transaction-size) | No default transaction row, key or byte cap. The gateway spills its workspace beyond a bounded heap. Operators can [set limits](reference/limits.md#limits-you-can-set). A full scratch disk returns `53100`. |

A [replicated transaction](transactions.md#large-rf3-transactions) can
involve more than 256 groups by default. Its durable decision must still
fit one control command. Each 256-mutation page costs a consensus round,
so a large commit can be slow.

### Large reads

[Materialized results](reference/limits.md#query-sql-and-pgwire) have no
default operator cap. The plan and protocol still matter.

| Path | What to expect |
| --- | --- |
| [Native TCP](reference/native-wire.md#frame-layout) | Each frame body is limited to 16 MiB. |
| [RF3 streaming](reference/sql.md#distributed-result-streaming) | Only eligible plans stream. A streamed result has no row or byte cap. Single-table scalar `DISTINCT` can spill and paginate when ordered by a projected output. |
| **Known defect in RF3 autocommit** | A `SELECT` with a duplicate-eliminating set operation, predicate subquery or recursive CTE does not stream and still fails with `54000` once the result exceeds 4 MiB. |

Large read-write scans have previously returned `54000` beyond 65,536
keys. The coordinator can spill larger read sets. A scan records one
[read span](design/distributed-transactions.md#read-spans-and-phantoms)
for the range. RF3 validates spans on the shard. In a serializable
transaction an insert into the scanned range conflicts at commit.
Writes outside that range do not conflict with the scan.

### Promotion and recovery

**Check the [promotion requirements](design/local-promotion.md#check-before-you-move)
before cutover.** Cutover permanently stops writes on the source.
Clients must reconnect.

| Check | What to plan for |
| --- | --- |
| Schema | Views, sequences, roles, persistent property graphs and unique secondary indexes block promotion. Match each table's `CHECK`, `DEFAULT`, generated columns, identities, types and foreign keys exactly. |
| [Online copy](design/online-promotion.md) | Columnar writes stream incrementally. Declare `USING columnar` for those tables. A live cursor provisions empty tables before the first insert. |
| [Publisher restart](design/live-snapshots.md#restart-a-local-publisher) | A checkpoint can avoid reseeding. A catalog change or exhausted journal history can force a new seed. |
| [High availability](operations/production-readiness.md) | Each RF3 group needs two voters. Promotion places voters on one host by default. [Separate the hosts](design/promotion-voters.md) during online promotion to tolerate host failure. [Controller failover](operations/production-readiness.md#plan-controller-failover) requires explicit configuration. |

A [cluster backup](operations/backup-restore.md) exports every group at
one shared timestamp by default. Check for `consistent=true` in the reply.
A consistent backup captures a cross-group transaction in full or leaves
it out entirely.
**`--allow-partial-transactions` can capture only part of a transaction.**
Restore with the original build and fresh identities.

## PostgreSQL compatibility

`psql`, pgx, lib/pq, JDBC and Bun can connect over PostgreSQL v3.
**SQL compatibility is partial.** The [server](../pgwire/server.go)
advertises `16.0` for client startup. The [comparison suite](../integration/pgcompat/README.md)
uses PostgreSQL 18.6. Neither version implies full SQL parity.

| Check | Boundary |
| --- | --- |
| [Client behavior](api/pgwire.md#limitations) | Selected catalog views work. Logical replication, large objects and holdable cursors are unsupported. |
| [Procedures](reference/procedures.md#check-the-limits-first) and [triggers](reference/triggers.md#check-the-limits-first) | Both implement subsets of PL/pgSQL. Dynamic commands in procedures cannot run DDL. Trigger functions exclude dynamic SQL. |
| [Workload](compatibility/sql-workload.md) | Compare a migration, a write, a read and a failed write with your client. The [required scripts](../integration/pgcompat/approved-tests.txt) cover specific cases. SQLite comparisons cover shared `SELECT` behavior. |

## Build and data compatibility

The [version command](operations/upgrades.md#1-check-the-builds) checks
supplied version windows. [Inventory running peers](operations/upgrades.md#2-check-the-running-cluster)
separately. Keep matching [wire](reference/protocols.md) and [disk](format.md)
formats for restores. Incompatible builds can reuse a format number.
The [Internals Manual](formats/README.md) names the revision that its
layouts describe.

For a legacy keyed JSON directory, export rows with the original build.
Load a fresh SQL catalog and compare keys, counts and values before
retiring the old directory.

## Platform support

| Platform | [CI coverage](../.github/workflows/ci.yml) |
| --- | --- |
| Linux amd64 and arm64 | Unit, SQL, SIMD and storage race tests. Linux amd64 also runs distributed fault tests. |
| macOS arm64 | Portable replication suite. Strong reads use `ReadIndex`. |
| Linux 386 and Windows 386, amd64 and arm64 | Cross-compilation only |
| macOS amd64 | Skipped |

Check [sync barriers](durability.md) and [read authority](design/reads-and-time.md)
on the target host.

## What has been tested

| Question | Evidence |
| --- | --- |
| Which embedded writes commit together? | The [embedded write matrix](capabilities.md), generated from executable cases |
| Which cluster features have a command and fault tests? | The [distributed feature ledger](distributed-feature-state.md). Partial means only the linked conditions were tested. |
| Which process and fault workflows run in CI? | The [qualification workflows](qualification/README.md) |
| How fast is it on my data? | [Measure it](performance.md) with your own rows and concurrency |
