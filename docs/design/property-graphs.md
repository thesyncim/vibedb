# How a table edit changes a graph

[Documentation](../README.md) / [Design](README.md)

A train service from Porto to Coimbra is one directed edge. Change its
destination to Lisbon and a passenger can reach Lisbon in one hop.
VibeDB answers the next route query from the same tables your application
just edited. You can try this in memory, on disk or through a replicated
SQL gateway.

## Change a route

Run `go run ./examples/rail` from the repository root. The [example](../../examples/rail/main.go)
prints the hop count twice, then reports that the route is gone.

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

Run the [SQL walk-through](../api/sql-graph.md#query-a-graph-over-tables)
to create the tables, declare the graph and reroute a service. Distance
counts hops. Adding a `minutes` column does not change the answer.

## Prepare once

Prepare `SELECT graph_distance('rail', ?, ?)` and bind the two city IDs
each time. Native TCP sends a statement ID and arguments. Only the
distance needs to come back. Recreate the graph binding on reconnect.

## Why this model

A service has its own identity and two foreign keys. Morning and evening
trains can connect the same cities. Ordinary SQL controls which edits
commit. The next traversal reads the updated edges through an index.
For a fixed generation, use a [sealed graph](../api/corpus.md) or
[export shards](../api/sql-graph.md#export-a-graph-to-shards).

## Semantics to test

| Situation | Expected behavior |
| --- | --- |
| Insert a service with a missing city | The foreign key rejects the write, including a multi-row insert |
| Delete a referenced city | The default constraint restricts deletion. Explicit cascade rules govern dependent rows. |
| Change only the minutes | The number of hops stays the same |
| Reroute inside a local transaction, then roll back to a savepoint | The transaction sees the edit and then the original route |
| Ask for the distance from an isolated city to itself | Zero if the city exists |
| Ask about an absent or unreachable city | Distance is null and reachability is false. Null arguments propagate. |
| Lose an edge shard during the search | The query fails. An error is never evidence of a missing route. |

A live session graph uses one vertex table and one edge table. Both
have scalar primary keys. Vertex IDs and endpoints are integers from
0 through 4,294,967,295. A gap in the ID sequence wastes no queue slots.
Persistent graph names, string vertex IDs and multiple element tables
remain design work.

## Storage and execution

A breadth-first search visits cities in increasing hop count. The
[frontier](../../internal/graphwalk/frontier.go) keeps a queue of reached
IDs and a hash table with two offsets per queue slot. One allocation
holds both arrays. Budget 12 bytes per slot plus both arrays' old storage
during growth. In memory, the search uses the outgoing foreign-key lookup.
For a file, keep a single-column exact index on the source.

[`graph_path`, `graph_edges` and `graph_cost`](../api/sql-graph.md#find-the-fastest-route)
use a [sparse Dijkstra search](../../internal/graphwalk/routes.go).
Each reserved vertex slot costs 36 bytes including heap and hash offsets.
Requesting edge IDs adds eight bytes per slot for the incoming service key.
Growth temporarily retains the previous arrays. Reconstruct the path by
following predecessors, then reuse the heap buffer for the output IDs.
A matching cost projection can reuse that result until the next different
route query or the end of the statement.

### Reuse a short route safely

A gateway session can remember up to four route answers at the same
applied indexes. They share space for 32 stops, their edge IDs and
192 bytes of route arguments across at most eight groups. When a new
answer fits only by itself, it replaces the previous set. Larger routes
and graphs with a declared predicate run a fresh search.

Each statement checks the catalog and access rights, then contacts every
previously visited group in parallel. Each group must confirm the same
applied index with a fresh strong read. This proves the saved answers
were valid when the statement began. Once the gateway knows both metro
and ferry routes, switching between them takes three group barriers and
no edge reads.

### Search with a different filter

Suppose the previous route reached the airport by metro. A ferry search
between the same stops still needs a new walk. The gateway asks each
edge leader for its first page **during** the strong read. It checks the
vertex group at the same time. A direct ferry can finish in that one
round. For a longer trip, each settled stop needs another round of
parallel edge reads at the confirmed indexes.

The gateway waits for all replies and processes them in shard order.
A changed index discards the pages and saved answers. A failed read
stops the query. No read permit survives between statements.

This shortcut requires a previous successful path, a weighted search
and a confirmed index for every edge owner. Each owner gets a 2 KiB
first page. These buffers and their request state must fit in half the
page budget. The other half covers continuations. If the buffers would
exceed that allowance, the gateway reads one owner at a time.

### Read replicated indexes today

The [replicated gateway](../../gateway/live_graph.go) needs a strong
autocommit read, permission to read both tables, and a ready local index
on the edge table's source column alone. Without that index the walk
fails with `gateway: a replicated graph needs a ready local exact index
on the source column`, whether or not an adjacency index exists. Outside
a strong autocommit read it fails with `gateway: a live graph requires a
strong autocommit read`. Commit the route change before asking for the
next distance. The edge row and its local source index change in the same
replicated apply step.

1. Pin the catalog for this statement. Resolve endpoint checks by city ID.
   Shards check the schema hash and use the column ordinals to select
   compiled field accessors.
2. Send up to 64 source IDs for distance or one settled vertex for
   Dijkstra to each edge shard. Service ID determines
   ownership, so a busy origin can have departures on every shard.
   A [source-partitioned adjacency](../api/sql-graph.md#read-each-stops-services-from-one-owner)
   replaces this fan-out with one read of the origin's owner. It is a
   global covering index, `CREATE INDEX ... (origin) INCLUDE (destination,
   ...)`, built online and backfilled before walks use it. The walk uses
   it only when it can answer exactly: the graph has no edge predicate,
   the route has no filter, and a weighted route's cost column is among
   the `INCLUDE` columns. Otherwise the fan-out stays.
3. Read packed destinations within a 64 KiB page budget. If the
   reply is incomplete, its trailer identifies the completed sources and
   the first unread edge key. Copy that key before reusing the reply.
4. For unit costs, check for the destination before adding neighbors.
   Wide batches use NEON or AVX2 only in a binary built with
   `GOEXPERIMENT=simd` on Go 1.27, which the Makefile sets. A plain
   `go build` runs the [scalar loop](../simd.md).
   For weighted routes, skip blocks of eight
   weights only if every edge exceeds the remaining cost bound. A direct connection can still cost more than a detour.
5. Check the read point before returning. Every probe of a group,
   including continuations, must observe the same applied index.
   Without a revalidated cut, the first read of each group establishes
   its index by quorum. Later probes reject any change. If the walk
   needed a new group, recheck all groups except the last one added.
   Its initial quorum read supplies the shared point in time.

That last check establishes a point in time shared by all observations.
An unrelated commit in one group can invalidate the result. Retry the
whole statement on a serialization conflict. A missing index, failed
owner or exhausted budget also stops the search. The gateway drops
frontier buffers larger than 1 MiB after the statement.

### Tests that pin what ships

| Claim | Test |
| --- | --- |
| Distance, reachability and a reroute inside a savepoint on the embedded engine. | `TestRailGraph` in [property_graph_test.go](../../property_graph_test.go) |
| An invalid graph definition is refused, and a prepared distance stops working after its edge table or index is dropped. | `TestSessionGraphInvalidation` |
| A cluster walk finds distances over edges stored on two shards. | `TestLiveRF3Graph` in [live_graph_test.go](../../gateway/live_graph_test.go) |
| A repeated route costs three group barriers and no edge reads. | `TestLiveRF3Route` |
| An adjacency index is not used until its backfill finishes, and then returns what the fan-out returns. | `TestLiveRF3AdjacencyBackfillMatchesFanOut` in [live_graph_adjacency_ddl_test.go](../../gateway/live_graph_adjacency_ddl_test.go) |

## Performance contract

The remaining sections describe **proposals** for more compact storage
and distributed work. The byte bounds below are design targets. One part
already ships in a different form: the cluster's
[adjacency index](../api/sql-graph.md#read-each-stops-services-from-one-owner)
is keyed by the origin alone, with the edge's primary key and the
`INCLUDE` columns after it.

Keep lookups free of index construction, repair and background graph
compaction. Charge each edit for the entries it changes. Count pages,
bytes, edges and messages separately from scheduling, storage flushes
and quorum waits. A bound on pages cannot guarantee a wall-clock deadline.

### Store one ordered adjacency index per requested direction

For outgoing services, try a covering index ordered by `(origin,
destination, service_id)`. Reuse an equivalent index where possible.
Make the reverse direction an explicit choice and require bounded checks
for both foreign keys on deletes.

Split large neighbor lists into fixed-size leaves. Give each leaf a
restart key and groups that decode independently. Compare fixed-width
values and packed deltas with a deterministic choice at page creation.
Test the scalar and SIMD decoders on identical inputs and bounds.

### Bound foreground updates

Consider a tree of height `H` pages with page size `P`. Copy the
root-to-leaf path, allow one split per level and reserve one new root.
One insertion would then write at most `(2H + 1) × P` bytes of new tree
pages per index. At height three with 4 KiB pages that is 28 KiB.
Rows, key translation, allocation records, journals and replication
need separate reservations.

Check both endpoints at the same transaction cut. Reserve space,
participant work and log capacity before deciding to commit. Publish the
row and affected roots together. Reject an edit that would exceed the
height or reservation before publishing anything.

| Event | Proposed rule |
| --- | --- |
| Full leaf | Split along the reserved path. Leave other neighbors untouched. |
| Delete | Unlink empty pages and reuse gaps in partially occupied pages. |
| Long-running reader | Keep old pages pinned. Reclaim a bounded number of eligible pages per write from an epoch queue. |
| Insufficient capacity | Apply backpressure and expose free space, pinned bytes and the oldest pin. |
| Build or repack | Start on explicit request. Save progress in cancellable, page-limited steps. |
| Concurrent edit or crash | Check the source version before publishing. Report a conflict on change. Recover committed roots and leave unfinished work available to resume or discard. |

### Next steps for shard execution

Move the visited set to its owners. Batch each search level by shard and
deduplicate arrivals there. Choose sparse IDs or bitmaps by encoded size.
The gateway currently holds the predecessor map. Use `graph_edges` to
distinguish parallel services.
Multiple element tables would require qualified IDs.

A prepared plan would record directions and required indexes and
revalidate them on schema changes. Pin one routing epoch and read cut.
Apply backpressure and charge retries against the same edge, page,
message and frontier budgets. Pick memory or file scratch before starting,
including mapped resident pages in the working set. Fail explicitly on
exhaustion. PageRank and component queries would need similarly explicit
budgets for their result rows.

## A concrete space budget

For 100 million directed edges between 10 million vertices, compare
these projections before replication. Values use decimal units.

| Representation | Calculation | Size |
| --- | --- | ---: |
| Current two-direction temporary traversal files | 16 bytes per direction per edge plus 16 bytes per vertex and 8 bytes per shard | About 3.36 GB |
| Proposed outgoing-only arrays | 4 bytes per destination and 8 bytes per vertex offset | About 480 MB |
| Same arrays with an edge ordinal | Add 4 bytes per edge | About 880 MB |

Keeping both directions doubles the proposed arrays. Add source tables,
key maps, properties, history, block metadata and alignment before
comparing total disk use. A graph can exceed one host's RAM while all its
IDs still fit 32 bits. Wider IDs also require new routing support.
Check each block's range before narrowing an ordinal and widen or split
on overflow.

## What would justify shipping it?

Start with [endpoint tests](../../memory_fk_test.go), [prepared route
tests](../../property_graph_test.go), [replicated probes](../../gateway/live_graph_test.go)
and the [SQL benchmarks](../benchmarks/README.md#sql-graph-distance-and-typed-inserts).
Compare an ordinary covering index, packed leaves and the [existing
graph kernels](../api/corpus.md#work-with-graphs-larger-than-ram) on the
same committed snapshot.

- Test a chain, a star, a skewed multigraph and a graph larger than one
  host's RAM. Check cold and warm results against the reference.
- Record p50 and p99 latency, inserts per second, bytes per update,
  peak resident memory, scratch space, GC cycles, fractional allocations,
  frontier bytes and requests per level. Separate index growth from total
  disk use, including reverse indexes, journals and replicas.
- Compare local prepared reads with the direct kernel and ordinary SQL.
  Require zero steady-state allocations in bounded traversal loops.
- Force splits at every level, churn, pinned snapshots, exhausted budgets
  and stalled shards. Check p99.9 and maximum work against each bound.
  Measure page occupancy and temporary repack space. Verify that idle
  time performs no compaction and that an explicit repack can pause.
- Interrupt a backfill, partition a node, replace a leader and replay the
  log. Check that results preserve application keys across each change.
