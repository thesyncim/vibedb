# Distributed internals

[Documentation](../README.md) / [Operations](README.md) · [Design](../design/README.md)

Trace a failed write from the frontend to the group that owns the key.
A healthy SQL connection only establishes that the frontend answered.
Check the catalog route, group leader and quorum before attempting recovery.

For a timeout, use the [uncertain write procedure](troubleshooting.md#resolve-an-uncertain-write).
For a stopped replica, use [node recovery](node-failure.md).

## Ownership chain

```mermaid
flowchart LR
    C[Client] --> F["Frontend (catalog pin)"]
    F -->|exact fence| O["Replica owner"]
    O --> H["Execution lane"]
    H --> R["Group runtime (Raft + apply)"]
    R --> W[(Node log / WAL)]
    R --> M[(Replicated state)]
```

One `serve-node` process hosts many independent Raft groups. Static
`vibedb-shard serve` endpoints lack the RF3 quorum and retry protocol.
Keep each node’s identity, catalog and journals intact. Membership changes
require a grant committed through the catalog.

## RF3 quorum and replica replacement

- **3 or 2 voters reachable:** Elects and commits (2 voters = zero remaining
  fault tolerance).
- **1 or 0 voters reachable:** Fails closed; restore quorum or restore from
  backup—never manufacture membership.
- **Replacement sequence:** Catalog grant → add learner → install certified
  snapshot → promote to RF4 → transfer leader if needed → remove source →
  observe final RF3 roster (no joint consensus; retired source is fenced).
  With read authority enabled, leader crash election waits up to 5 s for voter
  promises to expire.

## Retries and outcome-unknown

| Response | Meaning | Action |
| --- | --- | --- |
| Pre-admission refusal (stale fence, not leader) | Never entered Raft | Re-pin newer catalog and rebuild |
| Outcome unknown (disconnect, timeout) | May have committed | Re-drive **exact same** identity & bytes |
| Terminal committed / aborted | Retained final outcome | Use result; ACK coordinated requests |
| Deterministic abort (guard/intent conflict) | Durably rejected | Mint new identity for a new attempt |

Leader reads are linearizable per group (`ReadIndex` or quorum read authority);
native `at_least_applied` follower reads guarantee only the requested applied
floor, while the SQL `follower` and `stale` read policies serve linearizable or
bounded-staleness follower reads ([reads and time](../design/reads-and-time.md)); default
non-transactional multi-group reads combine independent cuts (interactive
multi-shard transactions in `internal/distributedtxn` coordinate an HLC global
MVCC `ReadCut` via `internal/hlc`). Active transaction intents fail reads
closed.

## Failure quick-reference

| Condition | Safe action |
| --- | --- |
| Leadership lost / stale fence | Refresh route/catalog and retry under same identity |
| Transport backpressure | Relieve load; Raft retransmits dropped ordinary packets |
| Apply failure | Stop runtime; restart to reconcile log and applied state |
| Torn-slot WAL quarantine | Keep non-serving; replace replica |
| Route-seed durability failure | Quiesce and restart frontend |

## Before a change

- Request-ledger ranges do not split online. Watch [ledger capacity](capacity-planning.md#request-ledger-budget)
  when increasing write concurrency.
- Check [split coverage](hot-shard-splits.md) for the indexes on your table.
- Review the [version window](upgrades.md) and certificate rotation procedure
  before replacing a process. The operator owns the external CA lifecycle.

The [distributed ledger](../distributed-feature-state.md) lists the evidence
for each workflow.

## Source map

- [gateway/catalog.go](../../gateway/catalog.go) · [internal/raftservice/owner.go](../../internal/raftservice/owner.go) · [internal/raftstore/node_store.go](../../internal/raftstore/node_store.go) · [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go)
