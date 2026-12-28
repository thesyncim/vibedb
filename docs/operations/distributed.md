# Distributed request processing

[Documentation](../README.md) / [Operations](README.md) · [Design](../design/README.md)

A client can reach SQL even when a write cannot commit. After a lost
reply, [resolve the original outcome](troubleshooting.md#resolve-an-uncertain-write)
before changing the request. After a node failure,
[count reachable voters](node-failure.md) for each affected group.

## Ownership chain

For a failed or stalled statement, trace one affected key to the first
stage that failed.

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

A `serve-node` process hosts multiple independent Raft groups. Static
`vibedb-shard serve` endpoints lack the RF3 quorum and retry protocol.
Preserve each node's identity, catalog and journals. Membership changes
require a grant committed through the catalog.

## RF3 quorum and replica replacement

Two of three voters must be reachable to elect a leader and commit.
With two reachable voters, the group cannot tolerate another failure.
With fewer than two, restore quorum or restore a backup. **Never force
membership.** See the [quorum table](node-failure.md#quorum-impact)
for recovery actions by voter count.

With read authority enabled, an outstanding voter promise can delay an
election by up to 500 ms on fresh clusters or five seconds on
[policy 1 clusters](../design/reads-and-time.md). Restarts preserve
the recorded policy.

Every group enables pre-vote and quorum checks. A partitioned voter
cannot force an election. A leader that loses its majority steps down.
Followers reject writes with a “not leader” response. They never forward
proposals. See [consensus configuration](../design/replication.md#consensus-configuration)
for tick, election and buffer settings.

### Replacement sequence

Membership changes one step at a time without joint consensus.
Promotion temporarily increases the voter count to four. Verify that
the final roster contains three voters.

The gateway log identifies the current step. The [scaling guide](scaling.md)
describes the log entry and the conditions that block each step.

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

A default multi-group query can combine different points in time.
Interactive multi-shard transactions coordinate a global MVCC `ReadCut`
using a hybrid logical clock. Active intents can prevent a read.
See [read policies](../design/reads-and-time.md).

## Failure recovery

| Condition | Action |
| --- | --- |
| Lost leadership or stale fence | Refresh the catalog and route. Retry under the same identity. |
| Transport backpressure | Reduce load. Raft retransmits dropped ordinary packets. |
| Apply failure | Stop the runtime. Restart it to reconcile the log with applied state. |
| Torn-slot WAL quarantine | Keep the replica out of service. Replace it. |
| Route-seed durability failure | Quiesce and restart the frontend. |

## Before a change

- Check [ledger capacity](capacity-planning.md#request-ledger-budget)
  before increasing concurrency. Online transfers require
  [explicit controller enrollment](../design/exactly-once-writes.md#moving-a-request-ledger-range).
- Check [split coverage](hot-shard-splits.md) for each index on the table.
- Review the [version window](upgrades.md) and certificate rotation procedure
  before replacing a process. The operator owns the external CA lifecycle.

The [distributed feature ledger](../distributed-feature-state.md) lists
the evidence for each workflow.

## Source map

- [Catalog routing](../../gateway/catalog.go)
- [Replica ownership](../../internal/raftservice/owner.go)
- [Raft storage](../../internal/raftstore/node_store.go)
- [Node startup](../../cmd/vibedb-shard/serve_node.go)
