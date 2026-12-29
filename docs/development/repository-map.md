# Repository map

[Documentation](../README.md) / [Developer guide](README.md)

This page maps VibeDB's packages, binaries, and nested modules to the
behavior they implement. When investigating a bug, start with the layer
where the observed result first diverges:

| Symptom | First files to inspect |
| --- | --- |
| Local and remote Go callers disagree | [Session API](../../vibedb.go), [client](../../remote.go), [server](../../remote_server.go), and [frame codec](../../remote_wire.go) |
| SQL is accepted but the client receives the wrong type | [SQL driver](../../sql/driver/) and [PostgreSQL wire server](../../pgwire/) |
| A crash changes the rows returned | [Durable tables](../../store/durable/) and [storage I/O](../../pkg/storeio/) |
| A routed request behaves differently on another node | [Gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway), [placement](https://github.com/thesyncim/vibedb-cluster/blob/main/distribution), and [Raft service](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice) |
| A search result and graph disagree about a generation | [Corpus snapshot publication](https://github.com/thesyncim/vibedb-corpus/blob/main/snapshot.go) |

## Layer dependencies

The diagram below shows the primary dependency paths from client sessions to
storage, grouping related packages and omitting minor helpers:

```mermaid
flowchart TD
  subgraph Embedded["Embedded engine"]
    vibedb --> driver
    driver[sql/driver] --> query & sql
    query --> store & durable[store/durable]
    durable --> planner & storeio[internal/storeio]
  end
  subgraph Distributed["Distributed RF3"]
    pgwire --> driver
    gw[gateway + gatewayruntime] --> pgwire & shardservice & raftservice
    raftservice --> multiraft --> raftmember --> raftstore
    raftmember --> driver
  end
```

## Binaries (`cmd/` & `bench/`)

| Binary | Commands |
| --- | --- |
| `cmd/vibedb` | `snapshot`, `import`, and `cluster` (`dev`, `promote`, `backup`, `pitr`, `doctor`, node, and upgrade administration). See the [command reference](../reference/cli.md). |
| `cmd/vibedb-shard` | Physical node (`serve-node`), RF3 member (`serve-rf3`), static shard server (`serve`), plus `init`, the `prepare-*` commands, `bootstrap-rf3`, and `adopt-restored-rf3` |
| `cmd/vibedb-gateway` | Standalone gateway, `schema-rollout`, and `restore-activate` |
| `cmd/vibedb-verify` | Offline `verify`, `salvage`, `repack`, `backup`, and `pitr` |
| `cmd/vibedb-operator`, `cmd/vibedb-kube-qualify` | Kubernetes reconciliation, manifest rendering, and Kind probes |
| `cmd/vibedb-sql-audit` | Inventory of SQL feature evidence in a source tree |
| `cmd/vibedb-columnar-bench` | Columnar load and query benchmark against ClickHouse |
| `bench/gate`, `bench/rf3chaos` | Allocation regression gate and external RF3 fault harness |

## Public library packages

| Package | Responsibility |
| --- | --- |
| `vibedb` (root) | Direct SQL sessions and transaction callbacks |
| [`gateway/sql_session.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/sql_session.go) | Native cluster sessions and cursor ownership |
| `store`, `store/durable` | Heap reference engine and file-backed durable table/database engine |
| [`corpus`](https://github.com/thesyncim/vibedb-corpus), [`graph`](../../graph/) | Hybrid search, snapshot publication, graph traversal, and analysis |
| `query`, `planner` | Typed query engine, SQL `SELECT` executor, and bounded memo optimizer |
| `sql`, `sql/driver`, `pgwire` | SQL parser, `database/sql` and typed runtime, and PostgreSQL v3 wire server |
| `distribution`, `autosplit` | Placement tuple codec, virtual buckets, manifests, and SABLE hot-shard sketches |
| `gateway`, `shardservice`, `shardcontrol` | Routing/coordination, shard RPC servers, and split control protocol |

## Internal package groups

The table below groups packages under [internal](../../internal/) by
subsystem so you can trace imports from an entry point into its
implementation:

| Area | Packages |
| --- | --- |
| Encoding keys, names, and batches | `storekey`, `orderedkey`, `tablename`, `columnbatch` |
| Storage and transaction time | `storemem`, `storeio`, `txnclock`, `hlc` |
| Search expression parsing and fixtures | `tin`, `benchcorpus` |
| Text, vector, and range indexing | `tin`, `pgfts`, `trgm`, `hnsw`, `sparsevec`, `colbert`, `hybrid`, `rangeidx` |
| Graph traversal and sealing | `graphprobe`, `vgraph` |
| Consensus and log simulation | `raftcore`, `raftmodel`, `raftsim`, `raftstore`, `raftstore/seglog` |
| Voting member hosting | `raftmember`, `multiraft`, `raftservice`, `raftserve`, `raftauthority`, `rafttransport` |
| Command application and result recovery | `replication`, `replicatedstate`, `requestledger`, `resultformat`, `systemkey`, `snapshottransfer` |
| Query and transaction coordination | `gatewayruntime`, `distributedtxn`, `distributedagg`, `exchange`, `executionpin` |
| Serving traffic and authority control | `routegate`, `frontenddrain`, `controllerlease`, `clusterversion`, `resourceguard` |
| Hot-range splitting | `hotshard`, `rangesplit`, `splitcapture`, `splitartifact`, `splitcontroller` |
| Placement moves and scheduling | `topologyscheduler`, `scaling`, `rebalance`, `rebalanceexec`, `migrationbudget` |
| Membership changes | `replicaaction`, `replicacontrol`, `membershipgrant`, `nodecontrol` |
| Schema installation and cluster coordination | `schemachange`, `schemainstall`, `clustercontrol`, `shardcontrol`, `kubeoperator` |
| Backup and restore | `clusterbackup`, `clusterbackupservice`, `clusterrestore`, `restoreservice`, `pitr` |
| Authentication, tracing, and diagnostics | `servicetls`, `serviceauthz`, `servicemetrics`, `serviceerrors`, `processprofile` |
| Build and feature contracts | `buildgate`, `conformance`, `featurestate` |
| Replicated workloads | `rf3bench`, `rf3testfixture` |

The `core` shard also exercises the SQL comparison packages `sqloracle`,
`sqllogictest`, and `tpch`, the `unsafeaudit` inventory, the snapshot
history checker `histcheck`, and its reference model `snapshotmodel`.

## Nested modules and directories

The first four directories below maintain separate Go modules;
[run their tests](../../CONTRIBUTING.md#nested-modules) from inside each
module directory.

| Path | Contents |
| --- | --- |
| `bench/competitive` | Competitive harness (bbolt, Badger, Pebble, SQLite) with generated `COVERAGE.md` |
| `integration/pgclient` | `pgx` v5, `lib/pq`, Bun, and `psql` 18.4 client tests |
| `integration/pgcompat` | Live PostgreSQL 18.6 differential oracle (`vibedb-pgdiff`) and pinned regression corpus runner |
| `x/vitessroute` | Optional Vitess `xxhash`/`multicol` differential oracle (run locally) |
| `integration/jdbc`, `deploy/kubernetes`, `scripts/` | Manual JDBC probes, Kind qualification, and CI/bench/docs scripts |
| `examples/` | [Runnable programs](../../examples/README.md) whose output the documentation quotes |
