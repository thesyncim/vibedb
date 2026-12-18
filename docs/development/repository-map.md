# Repository map

[Documentation](../README.md) / [Developer guide](README.md)

Which package owns the behavior you want to change? Start with the
first place the result diverges.

| Symptom | First files to inspect |
| --- | --- |
| Local and remote Go callers disagree | [Session API](../../vibedb.go), [client](../../remote.go), [server](../../remote_server.go) and [frame codec](../../remote_wire.go) |
| The SQL is accepted but the client sees the wrong type | [SQL driver](../../sql/driver/) and [PostgreSQL wire server](../../pgwire/) |
| A crash changes the rows returned | [Durable tables](../../store/durable/) and [storage I/O](../../internal/storeio/) |
| A routed request behaves differently on another node | [Gateway](../../gateway/), [placement](../../distribution/) and [Raft service](../../internal/raftservice/) |
| A search result and graph disagree about a generation | [Corpus snapshot publication](../../corpus/snapshot.go) |

## Layer dependencies

Follow the main paths from session to storage. The diagram groups related
packages and omits helpers.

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
| `cmd/vibedb` | `snapshot`, `import` and `cluster` (`dev`, `promote`, `backup`, `pitr`, `doctor`, node and upgrade administration). See the [command reference](../reference/cli.md). |
| `cmd/vibedb-shard` | Physical node (`serve-node`), RF3 member (`serve-rf3`), static shard server (`serve`), plus `init`, the `prepare-*` commands, `bootstrap-rf3` and `adopt-restored-rf3` |
| `cmd/vibedb-gateway` | Standalone gateway, `schema-rollout` and `restore-activate` |
| `cmd/vibedb-verify` | Offline `verify`, `salvage`, `repack`, `backup` and `pitr` |
| `cmd/vibedb-operator`, `cmd/vibedb-kube-qualify` | Kubernetes reconciliation, manifest rendering and Kind probes |
| `cmd/vibedb-sql-audit` | Inventory of SQL feature evidence in a source tree |
| `cmd/vibedb-columnar-bench` | Columnar load and query benchmark against ClickHouse |
| `bench/gate`, `bench/rf3chaos` | Allocation regression gate and external RF3 fault harness |

## Public library packages

| Package | Responsibility |
| --- | --- |
| `vibedb` (root) | Direct SQL sessions and transaction callbacks |
| [`gateway/sql_session.go`](../../gateway/sql_session.go) | Native cluster sessions and cursor ownership |
| `store`, `store/durable` | Heap reference engine and file-backed durable table/database engine |
| [`corpus`](../../corpus/), [`graph`](../../graph/) | Hybrid search, snapshot publication, graph traversal and analysis |
| `query`, `planner` | Typed query engine, SQL `SELECT` executor, and bounded memo optimizer |
| `sql`, `sql/driver`, `pgwire` | SQL parser, `database/sql` + typed runtime, PostgreSQL v3 wire server |
| `distribution`, `autosplit` | Placement tuple codec, virtual buckets, manifests, and SABLE hot-shard sketches |
| `gateway`, `shardservice`, `shardcontrol` | Routing/coordination, shard RPC servers, and split control protocol |

## Internal package groups

Use this table to choose a starting package under [internal](../../internal/).
Follow the imports to find the implementation behind each interface.

| Task | Packages to follow |
| --- | --- |
| Encode keys, names or batches | `storekey`, `orderedkey`, `tablename`, `columnbatch`, `pginput` |
| Manage storage and transaction time | `storemem`, `storeio`, `txnclock`, `hlc` |
| Parse search expressions or load fixtures | `tin`, `benchcorpus` |
| Index text, vectors or ranges | `tin`, `pgfts`, `trgm`, `hnsw`, `sparsevec`, `colbert`, `hybrid`, `rangeidx` |
| Walk or seal a graph | `graphwalk`, `vgraph` |
| Reproduce consensus or log behavior | `raftcore`, `raftmodel`, `raftsim`, `raftstore`, `raftstore/seglog` |
| Host a voting member | `raftmember`, `multiraft`, `raftservice`, `raftserve`, `raftauthority`, `rafttransport` |
| Apply a command or recover a result | `replication`, `replicatedstate`, `requestledger`, `resultformat`, `systemkey`, `snapshottransfer` |
| Coordinate a query or transaction | `gatewayruntime`, `distributedtxn`, `distributedagg`, `exchange`, `executionpin` |
| Change who can serve traffic | `routegate`, `frontenddrain`, `controllerlease`, `clusterversion`, `resourceguard` |
| Split a hot range | `hotshard`, `rangesplit`, `splitcapture`, `splitartifact`, `splitcontroller` |
| Choose and execute a move | `topologyscheduler`, `scaling`, `rebalance`, `rebalanceexec`, `migrationbudget` |
| Change membership | `replicaaction`, `replicacontrol`, `membershipgrant`, `nodecontrol` |
| Install a schema or coordinate a cluster | `schemachange`, `schemainstall`, `clustercontrol`, `shardcontrol`, `kubeoperator` |
| Save or restore data | `clusterbackup`, `clusterbackupservice`, `clusterrestore`, `restoreservice`, `pitr` |
| Authenticate, trace or diagnose a request | `servicetls`, `serviceauthz`, `servicemetrics`, `serviceerrors`, `processprofile` |
| Check build and feature contracts | `buildgate`, `conformance`, `featurestate` |
| Run a replicated workload | `rf3bench`, `rf3testfixture` |

The core shard also exercises the SQL comparison packages `sqloracle`,
`sqllogictest` and `tpch`, the `unsafeaudit` inventory, the snapshot
history checker `histcheck` and its reference model `snapshotmodel`.

## Nested modules and directories

The first four entries have their own Go modules. [Run their tests](../../CONTRIBUTING.md#nested-modules)
from the module directory.

| Path | Contents |
| --- | --- |
| `bench/competitive` | Competitive harness (bbolt, Badger, Pebble, SQLite) with generated `COVERAGE.md` |
| `integration/pgclient` | `pgx` v5, `lib/pq`, Bun and `psql` 18.4 client tests |
| `integration/pgcompat` | Live PostgreSQL 18.6 differential oracle (`vibedb-pgdiff`) and pinned regression corpus runner |
| `x/vitessroute` | Optional Vitess `xxhash`/`multicol` differential oracle (run locally) |
| `integration/jdbc`, `deploy/kubernetes`, `scripts/` | Manual JDBC probes, Kind qualification, CI/bench/docs scripts |
| `examples/` | [Runnable programs](../../examples/README.md) whose output the documentation quotes |
