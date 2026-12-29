# Capacity planning and resource bounds

[Documentation](../README.md) / [Operations](README.md) / Capacity planning

Consult this guide when sizing cluster nodes, tuning admission budgets, or diagnosing why a node has begun rejecting work. Always size for the single busiest node during a replica move or live backup, because cluster-wide averages conceal the host that will hit a limit first.

1. Inventory each node's hot tables, Raft groups, concurrent queries, and client connections.
2. Run the expected peak workload and capture per-node latency, process RSS, free disk space, open file descriptors, and admission refusals.
3. Repeat the measurement during both a backup and a replica transfer, comparing the worst sample for each resource against the [configured limits](../reference/limits.md).
4. Re-measure at the target concurrency after changing any budget, since raising the allowance per statement reduces how many statements can execute concurrently.

## Admission watermarks (`ResourceGuard`)

At startup, the gateway, `serve-node`, and `serve-rf3` validate listener caps against `RLIMIT_NOFILE`. They then refuse new work at a memory or disk threshold. Disk thresholds govern admission only; reads continue.

| Process | Threshold | Default | Refused work |
| --- | --- | --- | --- |
| All three | `-max-memory-bytes` | 90% of a finite cgroup limit | New requests |
| Gateway | `-min-free-disk-bytes` on `-disk-watermark-path` | `0` (disabled) | New requests |
| `serve-node`, `serve-rf3` | Soft tier: `-disk-soft-pressure-pct`, or free space below twice `-disk-min-free-bytes` | 85% used, or under 512 MiB free | Bulk and backup writes |
| `serve-node`, `serve-rf3` | Hard tier: `-disk-hard-reserve-pct`, or free space below `-disk-min-free-bytes` | 92% used, or under 256 MiB free | User writes and DDL that consumes space, with SQLSTATE `53100` |

At the hard tier, `DROP TABLE`, `DROP INDEX`, `TRUNCATE`, and `ALTER TABLE` statements that only drop columns or constraints stay admitted so that an operator can free space with DDL. On the shard commands, `-min-free-disk-bytes` is a legacy alias for `-disk-min-free-bytes`. See [before starting the process](../reference/limits.md#before-starting-the-process) for every flag.

A finite memory bound logs a plan at startup that divides the bound across these shares:

| Share | What happens under pressure |
| --- | --- |
| SQL reads, 35% | A failed reservation returns SQLSTATE `53200`. If sampled memory crosses the process bound, the node cancels running statements, largest first. |
| Page cache, 30% | Each table gets its minimum even when the share runs out. See the sizing example below. |
| Raft, 15% | Each open group holds 512 KiB, which always succeeds so that a restart can reopen every group. Proposals reserve while Raft buffers them, and a full share refuses the proposal. |
| Connections, 10% | Each PostgreSQL session holds 256 KiB plus its retained statements and portals. A full share refuses a new session with SQLSTATE `53200`. |

The remaining 10% is reserved as uncharged headroom; see [Where memory goes](../reference/limits.md#where-memory-goes) for the complete breakdown.

Budget **64 MiB per hot SQL table** under the default primary overlay; 20 hot tables alone can claim 1,280 MiB of cache capacity. When the page-cache share runs short, RF3 system and capture caches can shrink to roughly 17 MiB each; because tables opened earlier retain their grants, restart order influences which caches are trimmed.

Compare `vibedb_memory_page_cache_grants_over_share_bytes` against actual RSS: that metric reports granted arena capacity above the share, whereas physical pages become resident only as the cache fills. Check the startup log for the limiting bound and [Prometheus metrics](observability.md) for refusals and cancelled queries. See [process memory](../reference/limits.md#process-memory-and-file-descriptors) for how sampling and the Go soft memory limit interact.

## Key per-node bounds

| Resource | Default / limit | Scope |
| --- | ---: | --- |
| Group replicas per node | 64 (checked-in manifests) | Physical node (3 internal + tables + split children) |
| Shared node log | 24 MiB segments, 17 MiB + 16 B max wave | Physical node (segments reclaim after checkpoint) |
| Per-group WAL (standalone) | 256 MiB file, 80 MiB record, 128 MiB live (max 4 GiB / 96 MiB / 2 GiB) | Group replica |
| RF3 native in-flight frames | 112 MiB (40 MiB worst-case SQL reservation) | Shard process |
| Native read in-flight bytes | 256 MiB | Frontend |
| Durable table page cache | 64 MiB, less when the node's page-cache share is short | Table |
| Query result / intermediate / join / heap | Unlimited unless configured | Statement |
| Migration workspace & rates | 16 MiB workspace; 64 MiB/s CPU/disk, 32 MiB/s net, 2 active phases | Physical node |
| Schema artifact retention | 1 GiB | Shard process until drain |
| Request ledger | `request_ledger_capacity_bytes` minus `request_ledger_cleanup_reserve_bytes` (development cluster: 64 MiB − 8 MiB) | Ledger group |

## Request-ledger budget

To estimate how many writes of a given size can remain open concurrently, subtract the cleanup reserve from total ledger capacity, divide by the bytes held for one representative write, and round down.

| Two-target gateway test | Bytes |
| --- | ---: |
| Plan with all target mutations | 1,670 |
| Largest wave command for this request | 888 |
| Head, open-request record and fixed rows | 8,767 |
| Total held from Create to Terminal | 11,325 |

After subtracting the cleanup reserve, the development budget leaves 56 MiB, which fits 5,184 such requests as verified by `TestDurableRequestLedgerBudgetAdmitsExactlyItsArithmetic`. Real waves carry one target's mutations, intent scopes, and up to 15 manifest segments, so size using the request's largest wave command rather than assuming the full 16 MiB ceiling.

Repeat this calculation for the largest writes your workload runs concurrently. When the ledger fills, admission returns SQLSTATE `53000` and increments `vibedb_durable_request_stalls_total{reason="ledger_capacity"}`. Check [transaction recovery](observability.md#transaction-recovery) for stuck or unfinished requests before raising [the budget](../design/exactly-once-writes.md#ledger-byte-accounting).

## Primary leaf fill

Leaf fill directly governs how many leaves, bytes on disk, and split checkpoints a table requires. Time-ordered keys pack each compact leaf close to its cap: a batch whose new keys all sort after a full leaf's last row splits at a prefix that leaves the page within 1% of full. Other insert patterns split a full leaf into equal-weight ranges that subsequently refill, so random-key tables typically operate between half full and full ([format](../format.md#page-envelope-and-table-graph)).

`TestRandomKeyBatchIngestReport` in `store/durable` measures this. The test is
skipped unless `VIBEDB_RANDOM_INGEST_REPORT` sets the operation count:

```sh
VIBEDB_RANDOM_INGEST_REPORT=1000 go test -count=1 -v \
  -run '^TestRandomKeyBatchIngestReport$' ./store/durable
```

With 1,000 operations that each write three fresh 40-byte keys and one fixed key (3,001
rows of 96-byte constant values or overflow references; one leaf caps at
about 1,230 rows), random keys end in 4 leaves of 736 to 770 rows, about 60%
of that cap, after 3 splits. Ascending keys that sort after every existing
row fill leaves to 1,385 rows; ascending keys that sort below one fixed higher
row end in leaves of about 695 rows. The 256-slot leaves of indexed
tables and of non-opaque `OverlaySlotGeometry` group members keep
maximal-prefix cuts: 1,000 random four-row batches of 200-byte JSON rows into
such a group member split 449 times and leave a median of 3 rows per leaf.

## Listener connection limits

| Listener | Max connections | Concurrent TLS handshakes |
| --- | ---: | ---: |
| Frontend native client | 1,024 | 64 |
| RF3 native service | 512 | 64 |
| Replica control | 256 | 32 |
| Retired-source control | 32 | 8 |
| Frontend → shard pool (each) | 4,096 | 64 |
| Loopback dev `pgwire` | 16 | — |

Size host `ulimit -n` well above the sum across processes on the machine. Moving
a shard of size `S` takes at least `S / 32 MiB/s` on network alone (longer
under foreground pressure backoff, down to 12.5% rate). See
[defaults and limits](../reference/limits.md) for the complete table.

## Source map

- Listener defaults: [cmd/vibedb-shard/serve_rf3.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/serve_rf3.go)
- Group and WAL bounds: [cmd/vibedb-shard/rf3_manifest.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_manifest.go), [internal/raftstore/node_store.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store.go)
- Memory and disk admission: `github.com/thesyncim/vibekit/resourceguard`, [cmd/vibedb-shard/rf3_resource_guard.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_resource_guard.go)
- Migration budget: [internal/migrationbudget/budget.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/migrationbudget/budget.go)
