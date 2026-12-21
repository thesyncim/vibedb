# Distributed internals

[Documentation](../README.md) / [Operations](README.md) · [Design](../design/README.md)

Use this page when clients connect but a statement fails or hangs, and
you need to find which layer refused it. A client can reach SQL even when
a write cannot commit. Follow one key through the system and identify the
first step that failed.

1. Can the frontend read a current route from the catalog?
2. Does the destination own that range at the requested epoch?
3. Can the leader reach a majority and apply the write?
4. For a coordinated request, can the ledger prove its final outcome?

If the client lost the reply, [resolve the outcome](troubleshooting.md#resolve-an-uncertain-write)
before changing the request. If a node stopped, [count voters](node-failure.md).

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

Two reachable voters out of three can elect a leader and commit. At
two, the group cannot tolerate another failure. Below two, restore
quorum or restore a backup. Never manufacture membership. The
[quorum table](node-failure.md#quorum-impact) gives the action for each
count. With read authority enabled, the remaining voter promise can
delay election by up to 500 ms on fresh clusters or five seconds on
[policy 1 clusters](../design/reads-and-time.md). Restarting preserves the
recorded policy.

Every group runs with pre-vote and quorum checks on, so a partitioned
voter cannot force an election and a leader that loses its majority steps
down. Proposals are not forwarded: a follower refuses a write as not
leader instead of passing it on. The tick, election and
buffer settings are in [consensus configuration](../design/replication.md#consensus-configuration).

Follow a replacement through these stages.

1. The catalog grants membership and the group adds a learner.
2. The learner installs a certified snapshot. Promotion briefly gives
   the group four voters.
3. Leadership moves if necessary. The group removes the old replica and
   fences it. Verify that the final roster contains three voters.

This sequence changes membership one step at a time without joint consensus.

The gateway log names the step a move is waiting at. The steps are
`await-leader`, `add-learner`, `create-snapshot-base`, `await-snapshot-install`,
`await-catch-up`, `promote-voter`, `transfer-leader`, `advance-ownership`,
`publish-catalog`, `await-catalog-drain`, `remove-source`,
`refresh-catalog-fence` and `retire-source`. See
[scaling](scaling.md) for the log line and what each wait means.

## Retries and outcome-unknown

| Response | Meaning | Action |
| --- | --- | --- |
| Pre-admission refusal (stale fence, not leader) | Never entered Raft | Re-pin newer catalog and rebuild |
| Outcome unknown (disconnect, timeout) | May have committed | Re-drive **exact same** identity & bytes |
| Terminal committed / aborted | Retained final outcome | Use result; ACK coordinated requests |
| Deterministic abort (guard/intent conflict) | Durably rejected | Mint new identity for a new attempt |

A leader uses `ReadIndex` or quorum read authority for linearizable
reads within its group. Native `at_least_applied` requires only a minimum
applied index. SQL `follower` requests linearizable follower reads and
`stale` allows bounded staleness. See [read policies](../design/reads-and-time.md).

A default multi-group query can combine different points in time.
Interactive multi-shard transactions coordinate a global MVCC `ReadCut`
using a hybrid logical clock. Active intents can prevent a read.

## Failure quick-reference

| Condition | Safe action |
| --- | --- |
| Leadership lost / stale fence | Refresh route/catalog and retry under same identity |
| Transport backpressure | Relieve load; Raft retransmits dropped ordinary packets |
| Apply failure | Stop runtime; restart to reconcile log and applied state |
| Torn-slot WAL quarantine | Keep non-serving; replace replica |
| Route-seed durability failure | Quiesce and restart frontend |

## Before a change

- Check [ledger capacity](capacity-planning.md#request-ledger-budget)
  before increasing concurrency. Online transfers require
  [explicit controller enrollment](../design/exactly-once-writes.md#moving-a-request-ledger-range).
- Check [split coverage](hot-shard-splits.md) for the indexes on your table.
- Review the [version window](upgrades.md) and certificate rotation procedure
  before replacing a process. The operator owns the external CA lifecycle.

The [distributed ledger](../distributed-feature-state.md) lists the evidence
for each workflow.

## Source map

- [gateway/catalog.go](../../gateway/catalog.go) · [internal/raftservice/owner.go](../../internal/raftservice/owner.go) · [internal/raftstore/node_store.go](../../internal/raftstore/node_store.go) · [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go)
