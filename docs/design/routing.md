# Request routing and the catalog

[Documentation](../README.md) / [Design](README.md) / Request routing

Suppose a gateway looks up key 42 and sends an update to shard A. While the
request is in flight, a split gives that key to B. How does A know to turn
down the update? The gateway includes the versions it used to plan the
request. The replica checks those versions before admitting work to Raft.

**Invariant.** A replica admits a command to Raft only if the fence the
command carries matches the replica's current serving fence. A gateway
that planned against an older catalog is refused and no entry is written.

A refusal **before admission** lets the gateway refresh its routes. If the
write might already have run, follow the [retry protocol](exactly-once-writes.md).
Keep the original request ID.

## Frontend topologies

| Process | Where routes come from | Who handles changes |
| --- | --- | --- |
| `vibedb-shard serve-node` | A gateway on each node reads the three-replica catalog. | A controller holds a fenced lease. Standbys serve clients and forward DDL to the holder. |
| `vibedb-gateway serve` | The standalone gateway uses `internal/gatewayruntime` with a replicated catalog or a static development file. | Check the configured backend before relying on live catalog updates. |

The lease protects topology changes, backups, schema operations and
hot-shard decisions. Controllers compare and swap the lease record so a
previous holder cannot overwrite a successor's decision.

## Request flow

```mermaid
sequenceDiagram
    participant C as Client
    participant F as Frontend
    participant K as Catalog RF3
    participant L as Leader replica owner
    C->>F: SQL / native request
    F->>F: pin COW catalog generation N
    opt table missing in N
        F->>K: coalesced ReadIndex refresh
        K-->>F: generation > N
    end
    F->>L: command + exact fence (local dispatch or mTLS)
    L->>L: check fence, term, capability on owner lane
    alt mismatch
        L-->>F: typed pre-admission refusal
        F->>F: re-pin newer generation, rebuild from original request
    else admitted
        L-->>F: settled result or outcome-unknown
    end
```

On the same node, `ReplicatedServer.DispatchReplicated` skips the socket and
encoder. It still checks peer identity, permissions, quotas and serving
conditions. The control directory, plan cache and issuer grant cache publish
immutable snapshots so readers need no locks.

## Catalog generations and route seeds

1. **Find the catalog.** Every frontend saves the last certified location
   of the catalog group on disk. Moving this group updates the seed while
   the frontend runs.
2. **Verify the head.** The catalog has its own three replicas. The initial
   record can be installed repeatedly. A witness ties the current generation,
   length and digest to that initial record. Readers can verify the head
   without replaying every change.
3. **Plan against one version.** Every command in an attempt uses the same
   immutable snapshot. A missing table permits one `ReadIndex` refresh.
   Concurrent callers share the refresh.
4. **Publish in order.** A controller can replace only the exact predecessor
   it read. A competing update forces it to reconsider the change.

## Command fences and route forwarding

A `ReplicatedRoute` answers three questions.

| Question | Fields |
| --- | --- |
| Which group owns the request? | Cluster ID and incarnation, recovery epoch, shard incarnation and group ID |
| Is the plan still valid? | Allocation generation, replica-set version, policy and schema generations, protection and ownership epochs, relation manifest digest and routing versions |
| Where can the gateway send it? | Three serving endpoints and, during a move, at most one discovery endpoint |

A durable request also hashes `RangeIdentity`, `LineageDigest` and
`ForwardingRuleDigest` for each target. The catalog has no forwarding table.

For example, the ledger can refresh a home route to learn a newer replica
set. It must keep the original distribution, shard, group, allocation,
range, lineage, forwarding rule, schema and relation manifest. Policy,
protection, ownership and routing versions may advance but cannot go
backwards. See `validDurableRequestHomeRouteRefresh` in the
[ledger implementation](../../gateway/replicated_request_ledger.go).

## Schema generations

A schema change can be ready on one replica before another has finished
building it. Four steps prevent a query from mixing versions.

1. Replicas prepare immutable relation bundles separately from serving
   requests and return receipts.
2. The catalog authorizes a switch that binds every group's receipt.
3. Each replica requires that exact certificate to activate the new schema.
4. Route gates let work on the old version finish before cleanup.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A changed fence on a point read is a definite refusal, not an unknown outcome. | `TestReplicatedPointReadTreatsChangedStaleFenceAsDefinite` in [replicated_native_test.go](../../gateway/replicated_native_test.go) |
| The same holds for a write through the executor. | `TestReplicatedExecutorTreatsChangedStaleFenceAsDefinite` |
| A route seed refuses an unattested, foreign, stale or divergent catalog cut. | `TestReplicatedCatalogRouteSeedRejectsUnattestedForeignStaleAndDivergentCuts` in [replicated_catalog_authority_test.go](../../gateway/replicated_catalog_authority_test.go) |
| The seed survives a certified replacement of a catalog replica. | `TestReplicatedCatalogRouteSeedPersistsCertifiedReplicaReplacement` |
| A controller lease is acquired, renewed, taken over and fenced against its previous holder. | `TestElectorAcquireRenewFailoverAndFencing` in [lease_test.go](../../internal/controllerlease/lease_test.go) |

## Limitations

- Replicated tables support a single scalar string or number placement key.
- General RF3 SQL reads refuse global-index read plans and repartition-exchange
  plans.
- Online `CREATE TABLE` group provisioning is wired only in the `vibedb cluster dev`
  supervisor; repeated schema-rollout artifact recycling remains incomplete.

## Source map

- Catalog & refresh: [gateway/catalog.go](../../gateway/catalog.go), [replicated_catalog_authority.go](../../gateway/replicated_catalog_authority.go), [replicated_catalog_route_seed.go](../../gateway/replicated_catalog_route_seed.go)
- Routes, fences & local dispatch: [gateway/replicated_native.go](../../gateway/replicated_native.go), [internal/raftservice/owner.go](../../internal/raftservice/owner.go), [shardservice/replicated_dispatch.go](../../shardservice/replicated_dispatch.go)
- Forwarding, schema & controller lease: [gateway/replicated_request_ledger.go](../../gateway/replicated_request_ledger.go), [internal/schemainstall/types.go](../../internal/schemainstall/types.go), [internal/controllerlease/](../../internal/controllerlease/)
