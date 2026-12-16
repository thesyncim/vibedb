# Repository map

[Documentation](../README.md) / [Developer guide](README.md)

Follow the request from its entry point. Embedded SQL starts in
[the root package](../../vibedb.go), collections in [documents](../../documents/), PostgreSQL connections in
[pgwire](../../pgwire/) and replicated SQL in the [gateway](../../gateway/).
For an index and graph published together, start with
[corpus snapshots](../../corpus/snapshot.go).

## Layer dependencies

```mermaid
flowchart TD
  subgraph Embedded["Embedded engine"]
    facade[documents] --> query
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

- `cmd/vibedb` — Local launcher, dump import, diagnostics, backup, archive replay and cluster administration.
- `cmd/vibedb-shard` — Physical-node (`serve-node`), RF3 member (`serve-rf3`), and static shard server.
- `cmd/vibedb-gateway` — Standalone gateway, `schema-rollout`, and `restore-activate`.
- `cmd/vibedb-verify` — Offline `verify`, `salvage`, and `repack`.
- `cmd/vibedb-operator` / `cmd/vibedb-kube-qualify` — Kubernetes reconciliation, manifest rendering and Kind probes.
- `cmd/vibedb-sql-audit` — Static SQL dialect audit tool.
- `bench/gate` / `bench/rf3chaos` — Allocation regression gate and external RF3 fault harness.

## Public library packages

| Package | Responsibility |
| --- | --- |
| `vibedb` (root) | SQL pools, direct sessions and transaction callbacks |
| `documents` | Embedded JSON database facade, profiles, indexes, serializable transactions |
| `store`, `store/durable` | Heap reference engine and file-backed durable collection/database engine |
| [`corpus`](../../corpus/), [`graph`](../../graph/) | Hybrid search, snapshot publication, graph traversal and analysis |
| `query`, `planner` | Typed query engine, SQL `SELECT` executor, and bounded memo optimizer |
| `sql`, `sql/driver`, `pgwire` | SQL parser, `database/sql` + typed runtime, PostgreSQL v3 wire server |
| `distribution`, `autosplit` | Placement tuple codec, virtual buckets, manifests, and SABLE hot-shard sketches |
| `gateway`, `shardservice`, `shardcontrol` | Routing/coordination, shard RPC servers, and split control protocol |

## Internal package groups

- **Storage & encoding:** `storeio`, `storekey`, `storemem`, `columnbatch`,
  `orderedkey`, `collectionname`, `buildgate`, `tin` (full-text search),
  `txnclock`, `pginput`, `benchcorpus`.
- **Raft & replication:** `raftmodel`, `raftsim`, `raftstore` (+ `seglog`),
  `raftmember`, `multiraft`, `raftservice`, `raftserve`, `raftauthority`,
  `rafttransport`, `replication`, `replicatedstate`, `requestledger`,
  `resultformat`, `systemkey`, `snapshottransfer`.
- **Gateway, transactions & HA:** `gatewayruntime`, `distributedtxn`, `hlc`,
  `distributedagg`, `exchange`, `executionpin`, `routegate`, `frontenddrain`,
  `controllerlease`, `clusterversion`, `resourceguard`.
- **Topology & movement:** `rangesplit`, `splitcapture`, `splitartifact`,
  `splitcontroller`, `hotshard`, `topologyscheduler`, `scaling`, `rebalance`,
  `rebalanceexec`, `replicaaction`, `replicacontrol`, `membershipgrant`,
  `migrationbudget`, `nodecontrol`.
- **Schema, backup, observability, security & contracts:** `schemachange`,
  `schemainstall`, `clustercontrol`, `shardcontrol`, `clusterbackup`,
  `clusterbackupservice`, `clusterrestore`, `restoreservice`, `pitr`,
  `kubeoperator`, `servicetls`, `serviceauthz`, `servicemetrics`,
  `serviceerrors`, `processprofile`, `conformance`, `featurestate`, `rf3bench`,
  `rf3testfixture`.
- **Test-only harnesses** (no production importer; their tests run in the CI
  `unit (core)` shard): `sqloracle`, `sqllogictest`, `tpch`, `unsafeaudit`,
  `histcheck` (snapshot-read history checker), `snapshotmodel` (its executable
  reference model).

## Nested modules and directories

| Path | Contents |
| --- | --- |
| `bench/competitive` | Competitive harness (bbolt, Badger, Pebble, SQLite); generated `COVERAGE.md` |
| `integration/pgclient` | `pgx` v5, `lib/pq`, and `psql` 18.4 client tests |
| `integration/pgcompat` | Live PostgreSQL 18.6 differential oracle (`vibedb-pgdiff`) and pinned regression corpus runner |
| `x/vitessroute` | Optional Vitess `xxhash`/`multicol` differential oracle (run locally) |
| `integration/jdbc`, `deploy/kubernetes`, `scripts/` | Manual JDBC probes, Kind qualification, CI/bench/docs scripts |
