# Distributed request processing

[Documentation](../README.md) / [Operations](README.md) · [Design](../design/README.md)

SQL reachability does not imply that a cluster can commit writes. After a lost reply, [resolve the original outcome](troubleshooting.md#resolve-an-uncertain-write) before issuing a new or modified request; after a node failure, [count reachable voters](node-failure.md) separately for each affected group.

## Ownership chain

When a statement fails or stalls, trace one affected key through the stages below to locate the first link that broke.

| Stage | Required condition |
| --- | --- |
| Routing | The frontend can pin a current route from the catalog. |
| Ownership | The destination owns the key range at the requested epoch. |
| Replication | The leader can reach a majority and apply the write. |
| Coordinated completion | The request ledger can establish the final outcome. |

```mermaid
flowchart LR
    C[Client] --> F["Frontend (catalog pin)"]
    F -->|exact fence| O["Replica owner"]
    O --> H["Execution lane"]
    H --> R["Group runtime (Raft + apply)"]
    R --> W[(Node log / WAL)]
    R --> M[(Replicated state)]
```

A single `serve-node` process hosts multiple independent Raft groups, whereas static `vibedb-shard serve` endpoints omit the RF3 quorum and retry protocol. Keep each node's identity, catalog, and journals intact; membership changes are permitted only through a grant committed in the catalog.

## RF3 quorum and replica replacement

Each three-voter group requires two reachable voters to elect a leader and commit writes. Operating with two voters leaves no tolerance for a second failure, and dropping below two stops commits and linearizable reads until quorum is restored or a backup is restored. **Never force membership.** See the [quorum table](node-failure.md#quorum-impact) for recovery actions by reachable voter count.

When read authority is enabled, an outstanding voter promise can delay an election by up to 500 ms on fresh clusters or up to five seconds on [policy 1 clusters](../design/reads-and-time.md). Restarts preserve whichever policy was recorded at cluster creation.

Every group enables pre-vote and quorum checks, which prevent a partitioned voter from forcing an election and cause a leader that loses its majority to step down. Followers reject writes with a "not leader" response and never forward proposals on a client's behalf. See [consensus configuration](../design/replication.md#consensus-configuration) for tick, election, and buffer settings.

### Replacement sequence

Membership changes proceed one step at a time without joint consensus. Promoting a learner temporarily raises the voter count to four, so confirm after completion that the final roster returns to three voters. The gateway log records each step as it executes, and the [scaling guide](scaling.md) describes those log entries along with the conditions that can block progression.

| Phase | Gateway steps in order |
| --- | --- |
| Obtain the catalog grant and add a learner | `await-leader`, `add-learner` |
| Install a certified snapshot and catch up | `create-snapshot-base`, `await-snapshot-install`, `await-catch-up` |
| Promote the learner and transfer leadership if necessary | `promote-voter`, `transfer-leader` |
| Advance ownership and publish the catalog | `advance-ownership`, `publish-catalog`, `await-catalog-drain` |
| Remove and fence the old replica | `remove-source`, `refresh-catalog-fence`, `retire-source` |

## Write outcomes and retries

| Response | State | Action |
| --- | --- | --- |
| Refusal before admission, such as a stale fence or follower refusal | The attempt never entered Raft. | Pin the current catalog and rebuild the request plan. |
| Unknown outcome after a disconnect or timeout | The write may have committed. | For a durable request, replay the **original identity and exact bytes**. |
| Terminal commit or abort | The final result is retained. | Record the result. Acknowledge coordinated requests. |
| Confirmed abort on a guard or intent conflict | The rejection is durable. | Recheck the condition. Assign a new identity to any new attempt. |

## Read consistency

| Read policy | Guarantee |
| --- | --- |
| Linearizable leader read | `ReadIndex` or quorum read authority within one group |
| Native `at_least_applied` | Minimum applied index only |
| SQL `follower` | Linearizable follower read |
| SQL `stale` | Bounded staleness |

By default, a multi-group query can observe different timestamps across groups. Interactive multi-shard transactions instead coordinate a global MVCC `ReadCut` using a hybrid logical clock, though active intents can block reads until resolved. See [read policies](../design/reads-and-time.md) for the exact semantics of each mode.

## Failure recovery

| Condition | Action |
| --- | --- |
| Lost leadership or stale fence | Refresh the catalog and route, then retry under the same identity. |
| Transport backpressure | Reduce offered load; Raft retransmits dropped ordinary packets. |
| Apply failure | Stop the runtime and restart it to reconcile the log with applied state. |
| Torn-slot WAL quarantine | Keep the replica out of service and replace it. |
| Route-seed durability failure | Quiesce and restart the frontend. |

## Before a change

- Check [ledger capacity](capacity-planning.md#request-ledger-budget) before raising concurrency; online transfers require [explicit controller enrollment](../design/exactly-once-writes.md#moving-a-request-ledger-range).
- Check [split coverage](hot-shard-splits.md) for every index defined on the table.
- Review the [version window](upgrades.md) and certificate rotation procedure before replacing a process. The operator owns the external CA lifecycle.

See the distributed feature ledger for the test evidence behind each workflow.

## Source map

- [Catalog routing](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/catalog.go)
- [Replica ownership](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner.go)
- [Raft storage](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store.go)
- [Node startup](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/serve_node.go)
