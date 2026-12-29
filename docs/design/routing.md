# Request routing and the catalog

[Documentation](../README.md) / [Design](README.md) / Request routing

Every replicated request carries the catalog, ownership, schema, and policy
versions against which the gateway planned it. Before admitting a command to
Raft, the receiving replica compares that fence against its current serving
state so that a request planned against a stale catalog—such as one sent to a
shard that split while the request was in flight—is rejected without writing a
log entry.

**Invariant.** A replica admits a command to Raft only if the fence carried by
the command matches the replica's current serving fence. Commands planned
against an older catalog are refused before admission with no log entry
written.

A pre-admission refusal allows the gateway to refresh its routes and replan
safely. Whenever a write might already have been admitted, recovery must follow
the [retry protocol](exactly-once-writes.md) and preserve the original request
ID.

## Frontend topologies

| Process | Route source | Control plane |
| --- | --- | --- |
| `vibedb-shard serve-node` | Local gateway reading the three-replica catalog | A controller holds a fenced lease; standbys serve clients and forward DDL to the holder. |
| `vibedb-gateway serve` | Standalone gateway using `internal/gatewayruntime` with a replicated catalog or static development file | Depends on the configured backend; verify before relying on live catalog updates. |

The controller lease guards topology changes, backups, schema operations, and
hot-shard decisions. Controllers advance the lease via compare-and-swap so a
previous holder cannot overwrite a successor's decisions.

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

When frontend and leader share a process, `ReplicatedServer.DispatchReplicated`
bypasses the socket and encoder while keeping peer identity, permission, quota,
and serving checks intact. The control directory, plan cache, and issuer grant
cache publish immutable snapshots so readers require no locks.

## Catalog generations and route seeds

1. **Locate the catalog.** Every frontend persists the last certified location
   of the catalog group on disk and updates that route seed whenever the
   catalog group moves.
2. **Verify the head.** The catalog runs as its own three-replica Raft group.
   Its initial record can be installed idempotently, and a witness ties the
   current generation, length, and digest back to that genesis record so
   readers verify the head without replaying every intermediate change.
3. **Plan against one version.** Every command within an attempt reads the
   same immutable copy-on-write snapshot. A missing table triggers a single
   `ReadIndex` refresh shared by concurrent callers.
4. **Publish in order.** A controller may replace only the exact predecessor
   generation it read; competing updates force a replan against the new head.

## Command fences and route forwarding

A `ReplicatedRoute` encodes group ownership, plan validity, and target
endpoints:

| Concern | Fields |
| --- | --- |
| Owning group | Cluster ID and incarnation, recovery epoch, shard incarnation, and group ID |
| Plan validity | Allocation generation, replica-set version, policy and schema generations, protection and ownership epochs, relation manifest digest, and routing versions |
| Endpoints | Three serving endpoints and, during a move, at most one discovery endpoint |

Durable requests also hash `RangeIdentity`, `LineageDigest`, and
`ForwardingRuleDigest` for each target; the catalog maintains no separate
forwarding table.

When the request ledger refreshes a home route to discover a newer replica
set, it must preserve the original distribution, shard, group, allocation,
range, lineage, forwarding rule, schema, and relation manifest, while policy,
protection, ownership, and routing versions may advance monotonically but never
regress. See `validDurableRequestHomeRouteRefresh` in the
[ledger implementation](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_ledger.go).

## Schema generations

Schema changes advance across replicas through a four-step certificate protocol
so queries never mix incompatible versions:

1. Replicas build immutable relation bundles off the serving path and return
   receipts.
2. The catalog authorizes a switch binding every participating group's receipt.
3. Each replica requires that exact certificate before activating the new
   schema.
4. Route gates let in-flight work on the previous version finish before
   reclaiming old bundles.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A changed fence on a point read is a definite refusal, not an unknown outcome. | `TestReplicatedPointReadTreatsChangedStaleFenceAsDefinite` in [replicated_native_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_native_test.go) |
| The same holds for a write through the executor. | `TestReplicatedExecutorTreatsChangedStaleFenceAsDefinite` |
| A route seed refuses an unattested, foreign, stale or divergent catalog cut. | `TestReplicatedCatalogRouteSeedRejectsUnattestedForeignStaleAndDivergentCuts` in [replicated_catalog_authority_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_catalog_authority_test.go) |
| The seed survives a certified replacement of a catalog replica. | `TestReplicatedCatalogRouteSeedPersistsCertifiedReplicaReplacement` |
| A controller lease is acquired, renewed, taken over and fenced against its previous holder. | `TestElectorAcquireRenewFailoverAndFencing` in [lease_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/controllerlease/lease_test.go) |

## Limitations

- Replicated tables support a single scalar string or number placement key.
- General RF3 SQL reads refuse global-index read plans and repartition-exchange
  plans.
- Online `CREATE TABLE` group provisioning is wired only in the `vibedb cluster dev`
  supervisor; repeated schema-rollout artifact recycling remains incomplete.

## Source map

- Catalog & refresh: [gateway/catalog.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/catalog.go), [replicated_catalog_authority.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_catalog_authority.go), [replicated_catalog_route_seed.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_catalog_route_seed.go)
- Routes, fences & local dispatch: [gateway/replicated_native.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_native.go), [internal/raftservice/owner.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner.go), [shardservice/replicated_dispatch.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_dispatch.go)
- Forwarding, schema & controller lease: [gateway/replicated_request_ledger.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_ledger.go), [internal/schemainstall/types.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/schemainstall/types.go), [internal/controllerlease/](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/controllerlease)
