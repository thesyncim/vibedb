# Observe an RF3 cluster

[Documentation](../README.md) / [Operations](README.md) / Observability

On a local cluster started with [three metrics addresses](local-cluster.md#2-start-the-cluster), begin by checking every node together:

```sh
vibedb cluster doctor --endpoints http://127.0.0.1:9090,http://127.0.0.1:9091,http://127.0.0.1:9092 --json
```

`cluster doctor` exits with status `0` when all checks report `OK`, `1` when the worst finding is `WARN`, and `2` when any check reports `CRIT`; see [troubleshooting](troubleshooting.md) for text output from a live run. For each `WARN` or `CRIT` finding, inspect the affected process across two samples and compute per-process rates before aggregating across nodes, since cumulative counters reset on restart.

| Symptom | Start here |
| --- | --- |
| A process is running but clients cannot connect | [Compare liveness and readiness](#prometheus-metrics-healthz-readyz). Check whether the frontend is draining. |
| A statement is slow | [Inspect active SQL sessions](#live-sql-introspection-pgwire) and compare the slow-query log. |
| A write stopped progressing | [Find its stall reason](#durable-request-stall-reasons) and [check recovery](#transaction-recovery) before retrying. |
| A follower refuses reads | [Check replica progress and freshness](#replica-read-serving). |
| A node refuses new queries | Compare memory usage with [admission thresholds](capacity-planning.md). |

## Observation surfaces

| Surface | Endpoint / trigger | What it exposes |
| --- | --- | --- |
| **Prometheus & probes** | `-metrics-http-listen` (`/metrics`, `/healthz`, `/readyz`, `/debug/v1/stat_statements`, `/debug/v1/stat_activity`) on `vibedb-gateway serve`, `vibedb-shard serve-node` and `vibedb-shard serve-rf3` | Prometheus v0.0.4 metrics, cumulative read/write histograms, drain-aware readiness, and optional `?cluster=true` peer fan-out |
| **OpenTelemetry tracing** | `--otel-endpoint` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT`), `--otel-service-name`, `--otel-sample-ratio` | OTLP/HTTP distributed trace spans across gateway and shard runtime (falls back to a zero-allocation `NoopTracer` when unset) |
| **Cluster diagnostics CLI** | `vibedb cluster doctor` (`--gateways`, `--shards`, `--endpoints`, or `--cluster-root`) | Live health, Raft quorum, leader balance, version skew, memory/page-cache, DiskSpaceGuard, WAL/backup lag, TLS cert expiry, and query health checks (`--json` supported) |
| **SQL live introspection** | `pg_stat_activity`, `pg_stat_statements`, `pg_stat_statements_reset()` over `pgwire` | Active sessions, backend PIDs, and lock-free normalized SQL latency/call/row stats |
| **Slow-query observer** | `-slow-query-threshold <duration>` on `vibedb-gateway serve` and `vibedb-shard serve-node` | One stderr line per read or write over the threshold: `gateway slow_query op=<op> dur=<duration> route=<kind> shards=<n> rows=<n> sql="<text>"`, with `err=<error>` before `sql=` when it failed |
| **Native `metrics` RPC & `SIGUSR1`** | `{"op":"metrics"}` (mTLS, `topology` capability) / `kill -USR1 <serve-node-pid>` | JSON gateway/RF3/controller snapshot; detached `<node-dir>/rf3-diagnostics.json` |

## Prometheus `/metrics`, `/healthz`, `/readyz`

Start `vibedb-shard serve-node` or `vibedb-gateway serve` with
`-metrics-http-listen 127.0.0.1:9090` (loopback-only: no command flag supplies
metrics TLS; preserved across `SIGHUP` manifest reloads):

```sh
curl -iS http://127.0.0.1:9090/healthz
curl -iS http://127.0.0.1:9090/readyz   # returns non-200 once frontend drain begins
curl -s http://127.0.0.1:9090/metrics
```

| Probe | Healthy | Unhealthy |
| --- | --- | --- |
| `/healthz` | `200` and `{"status":"ok"}` | `503` and `{"status":"closing"}` |
| `/readyz` | `200` and `{"status":"ready"}` | `503` and `{"status":"not_ready","reason":"<reason>"}` |

A gateway or `serve-node` returns `closing`, `draining` (once frontend drain begins), or `no_catalog`, whereas `serve-rf3` reports `closing` or `starting` and does not expose drain state.

### Exported Prometheus metrics

| Family | Metric | Type | Description |
| --- | --- | --- | --- |
| Gateway routing | `vibedb_gateway_route_total`, `vibedb_gateway_scatter_reason_total` | counter | Routed operations by `kind` (`single`, `targeted`, `scatter`, `empty`); scatters by reason |
| Gateway volume | `vibedb_gateway_shards_fanned_total`, `vibedb_gateway_rows_returned_total`, `vibedb_gateway_bytes_returned_total`, `vibedb_gateway_retries_total` | counter | Shards fanned, rows/bytes returned, total retries |
| Gateway read retries | `vibedb_gateway_cursor_retries_total`, `vibedb_gateway_fence_retries_total` | counter | Lost shard cursors and changed serving fences. Both count toward the total. The remainder covers stale routes. |
| Replica reads | `vibedb_gateway_stale_reads_total{served="follower_closed"\|"leader_closed"\|"leader_fallback"}`, `vibedb_gateway_follower_reads_total{served="follower"\|"leader"}`, `vibedb_gateway_replica_probe_hedges_total{policy}`, `vibedb_gateway_replica_probe_hedge_wins_total{policy}` | counter | Successful [replica reads](#replica-read-serving), one per target group, and replica-selection and leader-request hedges |
| Gateway latency | `vibedb_gateway_read_duration_seconds`, `vibedb_gateway_write_duration_seconds` | histogram | Lock-free per-P read/write latency distributions |
| RF3 Raft | `vibedb_rf3_samples`, `vibedb_rf3_collection_reads_total`, `vibedb_rf3_collection_faults_total` | gauge / counter | Cached shard-control samples and refresh outcomes |
| RF3 progress | `vibedb_rf3_committed_entries_total`, `vibedb_rf3_applied_entries_total`, `vibedb_rf3_raft_faults_total` | counter | Summed Raft progress and faults across sampled groups |
| Controller & HA | `vibedb_controller_passes_total`, `vibedb_controller_faults_total`, `vibedb_split_barriers_total{reason}`, `vibedb_move_barriers_total{reason}`, `vibedb_controller_lease_leader`, `vibedb_controller_lease_epoch`, `vibedb_controller_lease_candidate` | counter / gauge | Reconcile loops and CAS-fenced active-standby lease state (`1`=leader; candidate `0` once frontend drain retired the frontend from the election) |
| Durable requests | `vibedb_durable_request_stalls_total{reason}` | counter | Coordinated-lane `Begin`, `ExecuteBegun`, and `Replay` calls that returned without a terminal outcome, by [reason](#durable-request-stall-reasons) |
| Transaction recovery | `vibedb_txn_recovery_passes_total`, `vibedb_txn_recovery_requests_scanned_total`, `vibedb_txn_recovery_attempts_total{trigger}`, `vibedb_txn_recovery_resolved_total{outcome}`, `vibedb_txn_recovery_advanced_total`, `vibedb_txn_recovery_live_total`, `vibedb_txn_recovery_waiting_total{reason}`, `vibedb_txn_recovery_stuck{reason}`, `vibedb_txn_recovery_skipped_local_total`, `vibedb_txn_recovery_open_requests` | counter / gauge | Abandoned-request [recovery driver](#transaction-recovery) |
| Hot keys | `vibedb_hot_shard_unsplittable_sources`, `vibedb_hot_shard_unsplittable_windows_total` | gauge / counter | Sources whose load is one unsplittable bucket, and pressure windows spent in that state |
| Cluster version | `vibedb_cluster_binary_version_info` | gauge | Running binary version window (`current`, `min_supported`, `max_supported` labels) |
| TLS expiry | `vibedb_tls_cert_not_after_seconds{profile="gateway"\|"node",certificate="leaf"\|"chain"}`, `vibedb_tls_cert_not_before_seconds{...}` | gauge | Unix time the loaded leaf (`leaf`) or the earliest-expiring certificate in the presented chain (`chain`) expires, and when that certificate became valid; current after every `SIGHUP` reload |
| `ResourceGuard` | `vibedb_resource_memory_bytes`, `vibedb_resource_memory_limit_bytes`, `vibedb_resource_disk_free_bytes`, `vibedb_resource_disk_min_free_bytes`, `vibedb_resource_watermark_tripped`, `vibedb_resource_admission_rejections_total` | gauge / counter | Hard process memory & free-disk admission watermarks and rejections |
| Node memory plan | `vibedb_memory_plan_bound_bytes`, `vibedb_memory_share_bytes{share,mode}`, `vibedb_memory_share_charged_bytes{share}`, `vibedb_memory_share_refusals_total{share}`, `vibedb_memory_page_cache_grants_over_share_bytes`, `vibedb_memory_shedding`, `vibedb_memory_shed_trips_total`, `vibedb_memory_shed_statements_total`, `vibedb_memory_shed_bytes_total` | gauge / counter | The bound the plan divides (`0`: no plan); each share (`page_cache`, `query`, `raft` and `connections`, all enforced, and the uncharged `headroom`) and its charge (`raft` is charged 512 KiB per open group plus proposals in flight, `connections` 256 KiB per PostgreSQL session plus retained statements); reservations refused by any share, and page-cache minimums granted past the share, with the granted capacity past it (arena capacity, not resident memory); whether statements are being shed and how many were |
| Host limits | `vibedb_resource_memory_sample_source{source="rss_anon"\|"runtime_mapped"}`, `vibedb_resource_offheap_mapped_bytes`, `vibedb_resource_cgroup_memory_limit_bytes`, `vibedb_process_fd_limit`, `vibedb_process_open_fds` | gauge | What `vibedb_resource_memory_bytes` measures, mapped off-heap arena bytes, the cgroup limit read at startup (if finite), and soft `RLIMIT_NOFILE` against open descriptors |
| Disk headroom guard | `vibedb_disk_guard_tier`, `vibedb_disk_guard_free_bytes`, `vibedb_disk_guard_used_ratio`, `vibedb_disk_guard_rejections_total{class="user"\|"bulk"}`, `vibedb_disk_guard_reclaim_triggers_total`, `vibedb_disk_guard_probe_errors_total` | gauge / counter | Tier `0` normal, `1` soft pressure, `2` hard reserve; free bytes and used ratio of the data volume; writes refused by class; reclamation runs; failed probes. `cluster doctor` reports a tier above 0 under `memory_pagecache` |
| Raft log archive (`serve-node` or `serve-rf3` with `-pitr-*`) | `vibedb_pitr_archive_lag_entries`, `vibedb_pitr_archive_lag_seconds`, `vibedb_pitr_archived_records_total`, `vibedb_pitr_flush_failures_total`, `vibedb_pitr_gaps_total`, `vibedb_pitr_gap_entries_total`, `vibedb_pitr_retained_log_bytes`, `vibedb_pitr_retention_ceiling_bytes`, `vibedb_pitr_retention_ceiling_exceeded`, `vibedb_pitr_retention_ceiling_releases_total`, `vibedb_pitr_held_checkpoint_attempts_total` | gauge / counter | Committed entries not yet archived (behind each group's commit index, measured at each flush) and seconds since the archiver was last caught up; failed flush rounds; gap records and the entries they cover; retained node-log bytes (measured after a failed flush) against `-pitr-retention-ceiling-bytes` and whether checkpoints currently bypass the [hold](backup-restore.md#raft-log-archiving-and-wal-export) |
| `pgwire` & SQL | `vibedb_pgwire_sessions`, `vibedb_pgwire_statements_tracked`, `vibedb_pgwire_statement_calls_total`, `vibedb_pgwire_statement_rows_total`, `vibedb_pgwire_statement_exec_seconds_total` | gauge / counter | Active sessions by state and cumulative `pg_stat_statements` totals |

### Durable request stall reasons

Each failed call is counted once, under the most specific reason in its error.
The direct single-shard lane is not counted.

| `reason` | Sentinel | Cause |
| --- | --- | --- |
| `identity_conflict` | `ErrDurableRequestConflict` | Retained identity, revision, or byte-CAS conflict (ledger result 13) |
| `ledger_capacity` | `ErrDurableRequestCapacity` | Request-ledger byte budget full (ledger result 14) |
| `ledger_not_found` | `ErrDurableRequestLedgerNotFound` | Non-creation CAS named an absent row (ledger result 15) |
| `ledger_wrong_range` | `ErrDurableRequestStaleHome` | Ledger group does not own the request's range (ledger result 16) |
| `descriptor_mismatch` | `ErrDurableRequestDescriptorMismatch` | Re-resolved targets no longer seal to the coordinator manifest descriptor |
| `payload_mismatch` | `ErrDurableRequestPayloadMismatch` | Retained staged payload or command epoch differs from the rebuilt wave |
| `route_mismatch` | `ErrDurableRequestRouteMismatch` | Logical target no longer resolves to the recorded route |
| `participant_refused` | `ErrDurableRequestParticipantRefused` | Coordinator or target settled a transaction command with a refusal (for example wrong shard) |
| `pin_session_unavailable` | `ErrDurableRequestPinSession` | Execution-pin proposal session could not be opened |
| `pin_held` | `ErrDurableRequestPinHeld` | Live execution pin owned by another controller |
| `payload_over_reservation` | `ErrDurableRequestPayloadOverReservation` | Wave command larger than the request's sealed `MaxActivePayloadBytes`; refused before staging |

### Transaction recovery

The gateway's recovery driver
([abandoned requests](../design/exactly-once-writes.md#abandoned-requests))
classifies each attempt exactly once. Label sets are fixed.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `vibedb_txn_recovery_passes_total` | none | Passes run (background and demanded) |
| `vibedb_txn_recovery_requests_scanned_total` | none | Open-request entries read |
| `vibedb_txn_recovery_attempts_total` | `trigger`: `background`, `capacity_demand`, `topology_barrier` | Attempts on requests that held still for two reads; `capacity_demand` passes follow a Create refused for ledger capacity; `topology_barrier` passes cover every ledger range and follow a split or move pass that waited on `source_transactions_active` |
| `vibedb_txn_recovery_resolved_total` | `outcome`: `committed`, `aborted`, `expired` | Attempts that reached a terminal; `expired` is a Planning request settled as not executed |
| `vibedb_txn_recovery_advanced_total` | none | Attempts that moved a request without reaching its terminal; the next pass continues |
| `vibedb_txn_recovery_live_total` | none | Requests left alone because another party moved them between reads or acknowledged them, or because a replay found their execution pin held. A sealed request whose pin the scan already sees as live is skipped without a count |
| `vibedb_txn_recovery_waiting_total` | `reason`: `pin_session_unavailable`, `ledger_capacity`, `deadline`, `unavailable`, `unresolved` | Attempts that stopped for a reason expected to clear |
| `vibedb_txn_recovery_stuck` | `reason`: the [stall reasons](#durable-request-stall-reasons) | Requests the driver cannot advance and no longer attempts until their head or the catalog generation changes; each is logged once with its key digest, phase and wave |
| `vibedb_txn_recovery_skipped_local_total` | none | Candidates not attempted because a call in the same gateway was driving them; such a request is live, not abandoned |
| `vibedb_txn_recovery_open_requests` | none | Open requests counted by the last completed sweep of every ledger range |

Before commit, the driver automatically aborts requests stalled for unrecoverable reasons (`route_mismatch` when a sealed target no longer resolves after a schema change or dropped table, `descriptor_mismatch` when a participant stepped between commands of a coordinator manifest exceeding 15 segments, `payload_mismatch` when unsealed multi-chunk staging was rebuilt differently, and `participant_refused`) and records them under `vibedb_txn_recovery_resolved_total`. Consequently, a non-zero `vibedb_txn_recovery_stuck` gauge indicates either a stall reason the driver does not automatically abort (`identity_conflict`, `ledger_not_found`, `ledger_wrong_range`, `payload_over_reservation`) or a failed abort attempt ([limitations](../design/exactly-once-writes.md#limitations)). Each stuck request is logged once as `gateway: durable request recovery: request <digest> stuck (phase=<n> wave=<n> revision=<n> reason=<reason>)`.

A wave overtaken by a split or replica move is not considered stuck: the next attempt resubmits it under the group's updated fences, and aborts if that step moved its keys away ([overtaken waves](../design/exactly-once-writes.md#request-identity-and-ledger-lifecycle)).

### Replica read serving

Each counter counts one successful read of one target group by this frontend
(a statement that reads two groups adds two). Failed reads and `strong` reads
are not counted. See [reads](../design/reads-and-time.md).

| Metric | `served` | Meaning |
| --- | --- | --- |
| `vibedb_gateway_stale_reads_total` | `follower_closed` | `stale` read served by a follower at its closed timestamp, with no leader contact |
| | `leader_closed` | `stale` read served by the leader replica at its closed timestamp, without a barrier, because no follower answered first |
| | `leader_fallback` | `stale` read whose cut no replica had closed, or whose replicas lagged, served through a leader barrier (by a follower at the barrier's floor or by the leader) |
| `vibedb_gateway_follower_reads_total` | `follower` | `follower` read served by a follower at the leader barrier's floor |
| | `leader` | `follower` read served by the leader because no follower could within its sub-deadline |

A `leader_fallback` share that stays high while writes run means prepared
transactions are holding the closed timestamp back or followers lag; on an
idle group it is the expected first read after its last clock tick, which
that fallback renews.

Replica selection for these reads hedges a slow probe
([reads](../design/reads-and-time.md#replica-selection)); its counters are
per policy (`policy` is `stale`, which includes the leader-barrier fallback's
follower leg, or `follower`):

| Metric | Meaning |
| --- | --- |
| `vibedb_gateway_replica_probe_hedges_total{policy}` | Hedges sent because the first candidate had not answered within its hedge delay |
| `vibedb_gateway_replica_probe_hedge_wins_total{policy}` | Hedge probes that answered first and selected the replica |

Hedges that rarely win mean the hedge delay is too tight for the network;
wins that keep rising name a member that is slow or unreachable.

Leader requests are watched per class (`class` is `barrier`, `read` or
`proposal`; [reads](../design/reads-and-time.md#replica-selection)):

| Metric | Meaning |
| --- | --- |
| `vibedb_gateway_leader_request_hedges_total{class}` | Requests whose hinted leader had not answered within the class's hedge delay, so the other members were probed |
| `vibedb_gateway_leader_request_hedge_wins_total{class}` | Hedges that found a member leading a newer term and moved the leader hint to it |
| `vibedb_gateway_leader_request_aborts_total{class}` | Requests the watch aborted to retry on the new leader; `proposal` is never aborted and stays zero |

Wins without a frozen or partitioned leader are expected during planned
leadership moves; a nonzero `proposal` abort count is a defect.

## Live SQL introspection (`pgwire`)

```sql
-- Active connections and running queries
SELECT pid, usename, application_name, state, query
FROM pg_stat_activity ORDER BY pid;

-- Slowest normalized SQL fingerprints
SELECT queryid, calls, total_exec_time, mean_exec_time, rows, query
FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 10;

-- Cancel a running query or terminate a stuck session
SELECT pg_cancel_backend(12345);
SELECT pg_terminate_backend(12345);
SELECT pg_stat_statements_reset();
```

## Native `metrics` and `SIGUSR1`

Send canonical JSON `{"op":"metrics"}` over the authenticated native listener
with a `topology`-capable principal to fetch `metrics`, `distributed_metrics`
(refreshed ≤1/sec via 80/408-byte authenticated shard-control RPCs), and
`controller_metrics`. Send `kill -USR1 <serve-node-pid>` to dump Ready waves,
node-log syncs, checkpoints, local/remote dispatch, read authority, and storage
folds into `<node-dir>/rf3-diagnostics.json`. For migration pacing counters,
run [`vibedb cluster status --profile <profile> --operation <id> --json`](migration.md#observability-and-timeouts).

## What doctor does not check

`vibedb cluster doctor` returns `OK` for any check whose backing metrics or `/status` fields are absent, so a clean exit code `0` does not verify every condition its check names suggest:

- **Per-group quorum and leadership balance**: the runtime exports aggregate `vibedb_rf3_committed_entries_total`, `vibedb_rf3_applied_entries_total`, `vibedb_rf3_raft_faults_total`, and `vibedb_txn_recovery_stuck` gauges, not the per-group `vibedb_raft_*` metrics (`vibedb_raft_groups_without_leader`, `vibedb_raft_quorum_lost_groups`, `vibedb_raft_under_replicated_groups`, `vibedb_raft_leader_groups`, `vibedb_raft_leaders`, `vibedb_raft_group_leader`). Those checks only evaluate if a target serves a `/status` JSON payload with `raft_groups` or `leader_count`.
- **Backup recency**: the runtime does not export `vibedb_backup_last_success_timestamp_seconds` or `vibedb_backup_faults_total`. `wal_backup` checks the exported `vibedb_pitr_*` archive lag, gap, flush-failure, and retention-ceiling metrics; backup freshness is only evaluated when a target serves `/status` with `last_backup_time`.

Verify quorum and backups directly with `vibedb cluster nodes` and `vibedb-gateway backup-repository list` / `verify`.

## Interpretation rules

- Metrics do **not** represent a simultaneous cluster-wide snapshot; each remote member sample carries its own collection timestamp and saturating `uint64` aggregate.
- Successful live backups report `backup_scan_bytes = 2 × backup_logical_bytes` due to the two-pass hash and stream. `wal_syncs` counts durability phases (two per Raft `Ready`) rather than raw device flushes.
- Pair VibeDB counters with host CPU, disk, and network telemetry alongside the exported memory, disk headroom (`vibedb_disk_guard_*`), and descriptor gauges. OpenTelemetry tracing (`vibekit/telemetry`) stays zero-allocation (`NoopTracer`) until `--otel-endpoint` or `OTEL_EXPORTER_OTLP_*` is configured.

## Source map

- HTTP `/metrics`, `/healthz`, `/readyz`, OTel & debug fan-out: [internal/gatewayruntime/http_observability.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/http_observability.go), [internal/gatewayruntime/live_observability.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/live_observability.go), [cmd/vibedb-shard/rf3_observability_http.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_observability_http.go)
- Cluster doctor CLI: cmd/vibedb/cluster_doctor.go
- Gateway & distributed counters: [gateway/metrics.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/metrics.go), [gateway/replicated_read_serving_metrics.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_read_serving_metrics.go), [gateway/replicated_request_stall.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_stall.go), [gateway/replicated_request_recovery.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery.go), [gateway/distributed_metrics.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_metrics.go), [internal/servicemetrics/service.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/servicemetrics/service.go)
- Node diagnostics & `pg_stat_*`: [cmd/vibedb-shard/rf3_diagnostics.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_diagnostics.go), [pgwire/catalog_virtual_tables.go](../../pgwire/catalog_virtual_tables.go)
- Raft log archive metrics: [cmd/vibedb-shard/pitr_archiver.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/pitr_archiver.go)
