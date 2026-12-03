# Troubleshoot a cluster

[Documentation](../README.md) / [Operations](README.md) / Troubleshooting

Identify the failed phase before touching persistent files. Preserve the exact
build, original directories, operation/request IDs, and logs.

## Common failures

| Symptom / message | Cause | Action |
| --- | --- | --- |
| `invalid local development cluster` | Relative/unclean root, nonempty first start, or mismatched `--replicas`/`--physical-nodes`/build | Use a clean absolute path; match original flags or start a fresh root |
| `cluster root is too long for the PostgreSQL DDL Unix socket` | `<root>/node-1/pg-ddl.sock` does not fit the Unix socket path field (104 bytes on macOS, 108 on Linux, including the terminator) | Use a shorter root |
| `PostgreSQL endpoints must be distinct literal loopback addresses` | Non-loopback, `localhost`, `0.0.0.0`, or duplicate | Use distinct `127.0.0.1:<port>` addresses |
| `development cluster readiness timeout` / `physical node <n> exited` | Child failed to start or crashed | Rerun with `--diagnostics-on-exit` for last 64 KiB of each node's stderr |
| `psql` cannot connect | Node not ready, wrong port/user, or TLS mismatch | Check readiness line; loopback dev uses `user=local db=vibedb sslmode=disable` |
| `cluster control authorization denied` | Principal lacks `topology` (or `membership` for mutations) | Update `authorization-policy.vibejson` via `vibedb cluster policy grant` |
| `cluster control is unavailable` | Frontend has no scaling backend or lost catalog quorum | Target active controller frontend; check catalog quorum |
| Scaling response has blockers | In-flight moves, sessions, or readiness pending | Check [blocker table](scaling.md#read-blockers) |
| `join` completes with `advisory=unplaced_failure_domain` (target got few or no replicas) | The new node's `--failure-domain` label is shared with nodes that already serve those groups | Expected; give the node a distinct label if it should take those replicas ([failure domains](scaling.md#failure-domains)) |
| Reads/writes stall after node loss | Group dropped below 2 reachable voters | Restore quorum ([node failure](node-failure.md)); never force membership |
| Stale fence refusal | Catalog/route changed under request | Re-observe catalog and rebuild from original request |
| `durable SQL request refused by request-ledger capacity` (SQLSTATE `53000`) | Request-ledger byte budget full; each non-terminal request holds its head, plan, and own largest wave command until Terminal | Retry later: the refusal demands a recovery pass on that ledger range (`vibedb_txn_recovery_attempts_total{trigger="capacity_demand"}`), which can free abandoned sealed requests and Planning requests whose lease already passed; if capacity stays full, check `vibedb_txn_recovery_stuck` and `vibedb_txn_recovery_open_requests`; size the budget for concurrent large writes ([request-ledger budget](capacity-planning.md#request-ledger-budget)) |
| `durable request wave payload exceeds its sealed reservation` | A wave command is larger than the bound sealed at Begin (a gateway sizing defect); nothing was staged | Report it; `vibedb_durable_request_stalls_total{reason="payload_over_reservation"}` counts it |
| `durable SQL request expired before execution; nothing was applied, retry` (SQLSTATE `40001`) or `durable request expired before execution; nothing was applied` | The request's planning lease passed before its plan was sealed and recovery settled it as not executed | Definite: nothing was applied. Retry the statement; the PostgreSQL outbox already moved to the next issuer sequence. A native `exec_batch` request gets the same error, and retrying that identity returns it again: submit the work as a new request on the lane's next issuer sequence |
| `vibedb_txn_recovery_stuck` non-zero | A request recovery cannot advance (often a sealed target a schema change or a dropped table made unresolvable); it holds its intents and reservation | Read the logged key digest, phase and wave; see [transaction recovery](observability.md#transaction-recovery) |
| `durable request has no terminal proof` | A coordinated request stopped; the joined sentinel names why | Read the `reason` in `vibedb_durable_request_stalls_total` ([reasons](observability.md#durable-request-stall-reasons)); re-drive the same identity |
| Admission / watermark errors | Frame, result, or `ResourceGuard` memory/disk cap hit | Check `/metrics`, [limits](../reference/limits.md), and release open handles |
| Slow replica moves | Migration budget or foreground pressure throttle | Check `vibedb cluster status --json` (`budget` object) |
| `snapshottransfer: source is at its snapshot admission bound` in a target node's `RF3 control request failed` line | The snapshot source declined a chunk request at a group's connection ceiling or an inflight-byte ceiling (both sized by `replica_control.max_source_concurrent`); other transfers from that source hold it. A transfer's own finished chunks do not count against these ceilings | Nothing is lost: received chunks are durable and the transfer resumes at the next offset when the move's bootstrap step is retried. If it persists, look for concurrent moves reading from the same source |
| `snapshottransfer: source refused the snapshot descriptor` | The source does not currently serve that artifact to that target: a membership, incarnation, schema, replica-set, or lineage fence differs, or the chunk size exceeds the source's | Not a capacity problem: the same descriptor is refused until the source's fence matches it. The source node's `RF3 snapshot request failed` line names the cause |
| `snapshottransfer: source stream failed: <phase> at offset <n>: <cause>` | The stream to the source broke without a refusal header. `<phase>` is `request`, `response header`, `chunk body`, or `stream end`; a closed stream at `request` or `response header` means the source ended it before answering (node-wide stream ceiling, which sends no refusal header, shutdown, or crash) | Check the source node's liveness and its `RF3 snapshot request failed` line; the transfer resumes from the durable offset when the bootstrap step is retried |

## Resolve an uncertain write

A disconnect or timeout may occur after durable commit:

- **Embedded:** Close, reopen, and inspect state ([durability](../durability.md)).
- **Native `exec_batch`:** Replay the exact canonical bytes and request ID; ACK
  once settled.
- **SQL over `pgwire`:** Read back the row by application key before retrying
  (SQL connections carry no client replay ID).
- **Backup / schema rollout / scaling:** Resubmit with the exact same
  `backup_id`, rollout plan, or `--request-id`.

## Collect diagnostics

```sh
git rev-parse HEAD && git status --short && go version && go env GOOS GOARCH GOEXPERIMENT
kill -USR1 <serve-node-pid>   # writes <node-dir>/rf3-diagnostics.json
```

Strip private keys, certificates, and credential manifests before sharing
reports. Use the recovery procedure matching the failed layer:
[embedded backup](embedded-backup.md), [verification](verification.md),
[node failure](node-failure.md), [RF3 restore](backup-restore.md#restore-into-fresh-identities),
[schema rollouts](schema-rollouts.md#recover-an-interrupted-rollout), or
[scaling](scaling.md#retry-and-exit-rules).

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go) · [cmd/vibedb/cluster_control.go](../../cmd/vibedb/cluster_control.go) · [cmd/vibedb-shard/rf3_diagnostics.go](../../cmd/vibedb-shard/rf3_diagnostics.go)
