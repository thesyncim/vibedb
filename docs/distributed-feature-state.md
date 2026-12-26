# Distributed feature ledger

[Compatibility](status.md) · [Cluster operations](operations/distributed.md) · [Embedded writes](capabilities.md)

## How to read this ledger

**Command** tells you whether a checked-in command exposes the feature.
**Qualification** describes fault or performance testing. A partial result
covers only the conditions in the linked manifest. Check those conditions
against your deployment before relying on the feature.

## Features

| Feature | Command | Qualification | What to check | Evidence |
| --- | --- | --- | --- | --- |
| <a id="static-shard-routing-and-scatter-reads"></a>[Static shard routing and scatter reads](../internal/featurestate/manifest_routing_observability.go#L6) | Yes | Partial | The command lacks a process-kill or scaling benchmark. | [Test](../gateway/e2e_test.go) |
| <a id="authenticated-and-authorized-service-transport"></a>[Authenticated and authorized service transport](../internal/featurestate/manifest_routing_observability.go#L21) | Yes | Partial | Rotation and unauthorized forwarding have separate fault tests. | [Test](../internal/serviceauthz/sql_test.go) |
| <a id="coherent-multi-shard-reads"></a>[Coherent multi-shard reads](../internal/featurestate/manifest_routing_observability.go#L36) | Yes | Partial | The fault tests cover selected queries. General SQL remains unverified. | [Test](../shardservice/read_fence_test.go) |
| <a id="snapshot-reads-at-one-timestamp-across-groups"></a>[Snapshot reads at one timestamp across groups](../internal/featurestate/manifest_routing_observability.go#L51) | Partial | Partial | An ordinary read_batch can see different times across groups. | [Test](../gateway/as_of_test.go) |
| <a id="bounded-distributed-metrics"></a>[Bounded distributed metrics](../internal/featurestate/manifest_routing_observability.go#L70) | Yes | Partial | Group queries require GroupProvider. Commit counts omit quorum latency. | [Test](../internal/servicemetrics/service_test.go) |
| <a id="distributed-clock-model-and-skew-resilience"></a>[Distributed clock model and skew resilience](../internal/featurestate/manifest_routing_observability.go#L85) | Yes | Partial | The tests cover selected clock jumps and restarts. | [Test](../internal/rafttransport/clock_fault_matrix_test.go) |
| <a id="byte-bounded-distributed-transactions"></a>[Byte-bounded distributed transactions](../internal/featurestate/manifest_transactions.go#L6) | Partial | Partial | Static gateways cannot submit general multi-shard exec_batch requests. | [Test](../internal/distributedtxn/journal_test.go) |
| <a id="fused-multi-shard-rf3-transaction-orchestration"></a>[Fused multi-shard RF3 transaction orchestration](../internal/featurestate/manifest_transactions.go#L21) | Yes | Partial | The workload omits computed updates and total network traffic. | [Test](../gateway/replicated_sql_transaction_test.go) |
| <a id="rf3-transaction-recovery-reads"></a>[RF3 transaction recovery reads](../internal/featurestate/manifest_transactions.go#L36) | Yes | Partial | Byte counts cover client requests, responses and snapshot payloads. | [Test](../internal/raftservice/owner_rf3_transaction_test.go) |
| <a id="durable-rf3-request-ledger"></a>[Durable RF3 request ledger](../internal/featurestate/manifest_transactions.go#L51) | Yes | Partial | Tests include lost recovery replies and concurrent retries. | [Test](../gateway/replicated_request_ledger_catalog_test.go) |
| <a id="global-exact-index-routing-and-maintenance"></a>[Global exact index routing and maintenance](../internal/featurestate/manifest_transactions.go#L66) | Yes | Partial | Computed updates still need external fault tests. | [Test](../sql/driver/mutation_capture_images_test.go) |
| <a id="atomic-multi-relation-replicated-apply"></a>[Atomic multi-relation replicated apply](../internal/featurestate/manifest_transactions.go#L81) | Yes | Partial | The process test replaces entire documents. | [Test](../internal/replicatedstate/relation_bundle_test.go) |
| <a id="rf3-proposal-serving-and-exact-retry"></a>[RF3 proposal serving and exact retry](../internal/featurestate/manifest_rf3_storage.go#L6) | Yes | Partial | Live reload and 64-group scaling remain untested across processes. | [Test](../cmd/vibedb-shard/prepare_rf3_test.go) |
| <a id="development-cluster-and-kubernetes-test-tooling"></a>[Development cluster and Kubernetes test tooling](../internal/featurestate/manifest_rf3_storage.go#L21) | Yes | Partial | The Kubernetes tests omit gateway failover and cloud volumes. | [Test](../cmd/vibedb/cluster_dev_test.go) |
| <a id="automatic-raft-wal-retention"></a>[Automatic Raft WAL retention](../internal/featurestate/manifest_rf3_storage.go#L36) | Yes | Partial | Crash testing covers one three-voter configuration. | [Test](../internal/raftmember/generation_driver_test.go) |
| <a id="bounded-online-storage-compaction"></a>[Bounded online storage compaction](../internal/featurestate/manifest_rf3_storage.go#L53) | No | Partial | RF3 compaction under load lacks a required test. | [Test](../store/durable/store_file_online_compact_test.go) |
| <a id="live-rf3-backup-export"></a>[Live RF3 backup export](../internal/featurestate/manifest_backup_restore_reads.go#L6) | Yes | Partial | Backup during leader loss still needs a required process test. | [Test](../internal/gatewayruntime/serve_backup_test.go) |
| <a id="fresh-identity-rf3-restore-activation"></a>[Fresh-identity RF3 restore activation](../internal/featurestate/manifest_backup_restore_reads.go#L21) | Yes | Partial | Cross-build schema migration remains unsupported. | [Test](../internal/clusterrestore/controller_process_linux_test.go) |
| <a id="raft-linearizable-and-follower-point-reads"></a>[Raft linearizable and follower point reads](../internal/featurestate/manifest_backup_restore_reads.go#L36) | Yes | Partial | External tests do not measure follower staleness latency. | [Test](../internal/gatewayruntime/data_handler_test.go) |
| <a id="rf3-follower-sql-reads-and-closed-timestamps"></a>[RF3 follower SQL reads and closed timestamps](../internal/featurestate/manifest_backup_restore_reads.go#L51) | Yes | Partial | The tests do not measure staleness or follower offload. | [Test](../gateway/replicated_replica_hedge_test.go) |
| <a id="learner-promotion-removal-and-leader-transfer"></a>[Learner promotion, removal, and leader transfer](../internal/featurestate/manifest_rebalance_catalog.go#L6) | Yes | Partial | Failure recovery can keep the newly elected leader. | [Test](../internal/rebalanceexec/executor_test.go) |
| <a id="online-snapshot-artifact-transfer"></a>[Online snapshot artifact transfer](../internal/featurestate/manifest_rebalance_catalog.go#L21) | Yes | Partial | CI requires three runs without skips. | [Test](../internal/snapshottransfer/source_provider_test.go) |
| <a id="automatic-split-and-replica-move-execution"></a>[Automatic split and replica-move execution](../internal/featurestate/manifest_rebalance_catalog.go#L36) | Partial | Partial | Range-scan routing still needs verification. | [Test](../internal/splitcontroller/committed_preparation_test.go) |
| <a id="replicated-catalog-and-distributed-ddl"></a>[Replicated catalog and distributed DDL](../internal/featurestate/manifest_rebalance_catalog.go#L56) | Yes | Partial | Mixed-version upgrades and DDL rollback lack fault tests. | [Test](../internal/replicatedstate/schema_source_recovery_test.go) |
| <a id="hot-shard-detection-and-rebalancing"></a>[Hot-shard detection and rebalancing](../internal/featurestate/manifest_rebalance_catalog.go#L74) | Partial | Partial | Network counts omit traffic outside client and snapshot payloads. | [Test](../internal/hotshard/controller_test.go) |
| <a id="shared-node-log-persistence"></a>[Shared node log persistence](../internal/featurestate/manifest_node_scaling.go#L6) | Yes | Partial | Restart tests exclude torn WAL writes. | [Test](../internal/raftstore/node_group_bootstrap_test.go) |
| <a id="seamless-physical-node-scale-out-and-scale-in"></a>[Seamless physical-node scale-out and scale-in](../internal/featurestate/manifest_node_scaling.go#L21) | Partial | Partial | The benchmark covers one cluster layout. | [Test](../internal/gatewayruntime/seamless_scale_process_test.go) |
| <a id="frontend-drain-on-node-retirement"></a>[Frontend drain on node retirement](../internal/featurestate/manifest_node_scaling.go#L37) | Yes | Partial | A client that stays connected can hold up retirement. | [Test](../internal/gatewayruntime/frontend_drain_test.go) |
| <a id="node-migration-budget-and-pressure-feedback"></a>[Node migration budget and pressure feedback](../internal/featurestate/manifest_node_scaling.go#L52) | Partial | Partial | The default rates need tuning for the target device. | [Test](../internal/migrationbudget/pressure_test.go) |

## Evidence index

Follow a feature name to its implementation, integration, command and
qualification records. Each record lists files and symbols. The test
column links to one example where available.

## Regenerate

Update the [manifest](../internal/featurestate/manifest.go) and
[short descriptions](../internal/featurestate/render.go), then run

    go generate ./internal/featurestate
    go test ./internal/featurestate
