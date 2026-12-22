# Troubleshoot a cluster

[Documentation](../README.md) / [Operations](README.md) / Troubleshooting

Before restarting, save the first error, node identity, build, operation ID
and logs. Preserve the data directories. Start with the last thing the
client could confirm.

| Observation | Next check |
| --- | --- |
| No connection | [Readiness](observability.md) and the [listener protocol](../reference/protocols.md) |
| Connected, but commits fail | [Reachable voters](node-failure.md) and [resource limits](capacity-planning.md) |
| Write sent, no reply | [Resolve the outcome](#resolve-an-uncertain-write) before issuing another write |
| Topology command returned, process still draining | [Read the blockers](scaling.md#read-blockers) before stopping anything |

For a first pass over a running cluster, point the doctor at each node's
metrics listener. It checks endpoint health, quorum, replica agreement, leader balance,
version skew, query errors, memory, backups and certificate expiry:

```sh
vibedb cluster doctor --endpoints http://127.0.0.1:9461,http://127.0.0.1:9462,http://127.0.0.1:9463
```

On a [local cluster](local-cluster.md) started with
`--metrics-http-listens`, `--cluster-root` alone finds those endpoints:

```sh
vibedb cluster doctor --cluster-root /abs/vibedb-dev
```

```text
VibeDB Cluster Doctor — CRIT (targets=3 ok=20 warn=0 crit=3)
------------------------------------------------------------------------------
[OK  ] endpoint_health    http://127.0.0.1:19461       healthz and readyz OK
[CRIT] memory_pagecache   http://127.0.0.1:19461       critical memory or page-cache pressure
       detail: hard free-disk watermark tripped; disk guard hard_reserve (user writes rejected with SQLSTATE 53100) (used=92.5%, free=71203 MiB)
       fix:    increase node memory budget (--node-max-memory-bytes), scale out shards, or terminate heavy queries
[OK  ] tls_cert_expiry    http://127.0.0.1:19461       TLS certificate valid for 30.0 days
       detail: metric:gateway/leaf not_after=2027-01-18T19:01:48Z
```

This excerpt is from a new local cluster on a disk that was 92.5% full.
Its certificates last 30 days; the doctor warns about a certificate only
in the last third of its lifetime (or within `--tls-warn-days`, if
sooner). Each `WARN` or `CRIT` line carries a `detail`
and a `fix`. The exit status is 0 when every check is `OK`, 1 when the
worst is `WARN` and 2 when any is `CRIT`. A usage error also exits with 2,
so read the first line before you script on the status.

## Common failures

| Symptom / message | Cause | Action |
| --- | --- | --- |
| A message starting `cluster dev:`, such as `invalid local development cluster` or `development cluster readiness timeout` | The development supervisor refused its root or options, or a child did not start | See [if the start fails](local-cluster.md#if-the-start-fails), which lists each message and its fix |
| `psql` cannot connect | Node not ready, wrong port/user, or TLS mismatch | Check readiness line; loopback dev uses `user=local db=vibedb sslmode=disable` |
| `cluster control authorization denied` | Principal lacks `topology` (or `membership` for mutations) | Update `authorization-policy.vibejson` via `vibedb cluster policy grant`. |
| `cluster control is unavailable` | Frontend has no scaling backend or lost catalog quorum | Target active controller frontend; check catalog quorum |
| Scaling response has blockers | In-flight moves, sessions, or readiness pending | Check [blocker table](scaling.md#read-blockers) |
| `join` completes with `advisory=unplaced_failure_domain` (target got few or no replicas) | The new node's `--failure-domain` label is shared with nodes that already serve those groups | Expected; give the node a distinct label if it should take those replicas ([failure domains](scaling.md#failure-domains)) |
| Reads/writes stall after node loss | Group dropped below 2 reachable voters | Restore quorum ([node failure](node-failure.md)); never force membership |
| Stale fence refusal | Catalog/route changed under request | Re-observe catalog and rebuild from original request |
| `durable SQL request refused by request-ledger capacity` (SQLSTATE `53000`) | Open requests occupy the ledger budget | [Check recovery and reservations](#ledger-pressure). |
| `durable request wave payload exceeds its sealed reservation` | A wave command is larger than the bound sealed at Begin (a gateway sizing defect); nothing was staged | Report it; `vibedb_durable_request_stalls_total{reason="payload_over_reservation"}` counts it |
| `durable SQL request expired before execution; nothing was applied, retry` (`40001`) | The planning lease expired before sealing. Recovery confirmed no execution. | Retry the SQL statement. For native `exec_batch`, use the next issuer sequence. Replaying the expired identity returns the same error. |
| `gateway: replica group is draining writes for a schema or topology step` (`40001`) for an autocommit write | The table's replica group drained writes for a schema change (or a topology step) for longer than the write's 10-second pre-admission window, often because the drain waits for a prepared transaction to settle. Every attempt was refused before proposal, so nothing was applied. | Retry the statement once the schema change completes. |
| `vibedb_txn_recovery_stuck` non-zero | A request recovery cannot advance (often a sealed target a schema change or a dropped table made unresolvable); it holds its intents and reservation | Read the logged key digest, phase and wave; see [transaction recovery](observability.md#transaction-recovery) |
| `durable request has no terminal proof` | A coordinated request stopped; the joined sentinel names why | Read the `reason` in `vibedb_durable_request_stalls_total` ([reasons](observability.md#durable-request-stall-reasons)); re-drive the same identity |
| `gateway: replicated shard refused the request: vibedb: resource watermark exceeded: disk free-space floor breached` or `vibedb: disk hard reserve headroom reached; rejecting user write ...`, after `gateway: SQL request was not admitted by this invocation` (`53100`) for an autocommit write, or as `53100` at the `COMMIT` of an explicit transaction | A node's data volume is at its hard reserve: under 256 MiB free or 92% used by default. Row writes are refused and reads continue. In both cases nothing had been written. `CREATE TABLE` and `CREATE INDEX` still succeeded | Free space on the volume, then check the row before sending the write again. The [disk guard](../reference/limits.md#before-starting-the-process) lists the flags and the known defect |
| Admission / watermark errors | Frame, result, or `ResourceGuard` memory/disk cap hit | Check `/metrics`, [limits](../reference/limits.md), and release open handles |
| Slow replica moves | Migration budget or foreground pressure throttle | Check [the status command](migration.md#observability-and-timeouts) (`budget` object) |
| `source is at its snapshot admission bound` | Concurrent transfers exhausted source capacity | Check other moves from this source. Retry bootstrap to resume at the durable offset. |
| `source refused the snapshot descriptor` | Target identity, membership, schema, lineage or chunk size differs | Inspect the source’s `RF3 snapshot request failed` message before retrying. |
| `source stream failed` | Connection ended without a refusal | Record the phase and offset. Check source health and connection limits, then resume bootstrap. |

### Ledger pressure

A capacity refusal requests recovery on that range. Check
`vibedb_txn_recovery_attempts_total{trigger="capacity_demand"}` before
retrying. Recovery can settle abandoned sealed requests and planning
requests whose leases expired.

If pressure persists, check `vibedb_txn_recovery_stuck` and
`vibedb_txn_recovery_open_requests`. Each open request reserves its
head, plan and largest wave command until it reaches a terminal state.
Compare the [budget](capacity-planning.md#request-ledger-budget)
with the largest writes running together.

### Replicas hold different rows

`cluster doctor` reports `replica_digests` as critical, or
`vibedb_rf3_divergent_replicas` or `vibedb_rf3_undecided_digest_groups` is
above 0. Replicas that applied the same log hold different rows. That is a
defect in the database or corrupted memory, not an overload.

1. Find the line `RF3 replicas hold different rows` in the shard logs. It
   names the group, the members, the first and latest check index and every
   digest. `vibedb cluster dev` prints it too. `SIGUSR1` writes
   the same facts to the shard's diagnostics.
2. Keep every replica's data directory and log. They are the evidence.
3. With `divergent_members`, do not move, split or back up the group from
   those members, and do not transfer leadership to them. If the leader
   itself is named, transfer leadership to another member. Rows read from the
   leader may have been wrong since `first_index`.
4. With `undecided`, no majority agrees, often because a replica is down.
   Bring it back: the next check can then name the odd one out.
5. Report it with the log line. The database does not repair the replica.

[Comparing replicas](../design/replication.md#comparing-replicas) explains the
check and what it cannot see.

## Resolve an uncertain write

A timeout can arrive after commit. For example, retrying an increment
can charge a customer twice. Preserve the original request and distinguish
a definite refusal from a lost reply.

| Interface | Recovery |
| --- | --- |
| Embedded database | Close, reopen and inspect [durable state](../durability.md). |
| Native gateway `exec_batch` | Replay the same canonical bytes and request ID. Acknowledge only after learning the final outcome. |
| SQL over `pgwire` | Look up the application’s unique operation key. A reconnecting SQL client cannot supply the gateway’s internal replay ID. If the read is inconclusive, reconcile before retrying. |
| Backup | Check status with the saved `backup_id`. |
| Schema rollout | Resume using the byte-identical plan and catalog session. |
| Scaling | Inspect status. Reuse the original `--request-id` on resubmission. |

See the [gateway journal rules](../design/exactly-once-writes.md#postgresql-autocommit-writes)
for the difference between a refusal before admission and an uncertain
SQL result.

## Collect diagnostics

```sh
git rev-parse HEAD && git status --short && go version && go env GOOS GOARCH GOEXPERIMENT
kill -USR1 "${serve_node_pid:?}"   # writes <node-dir>/rf3-diagnostics.json
```

Strip private keys, certificates, and credential manifests before sharing
reports. Use the recovery procedure matching the failed layer:
[embedded backup](embedded-backup.md), [verification](verification.md),
[node failure](node-failure.md), [RF3 restore](backup-restore.md#restore-into-fresh-identities),
[schema rollouts](schema-rollouts.md#recover-an-interrupted-rollout), or
[scaling](scaling.md#retry-and-exit-rules).

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go) · [cmd/vibedb/cluster_control.go](../../cmd/vibedb/cluster_control.go) · [cmd/vibedb-shard/rf3_diagnostics.go](../../cmd/vibedb-shard/rf3_diagnostics.go)
