# Property graphs over SQL tables

[Documentation](../README.md) / [Design](README.md)

A live property graph reads directed edges from SQL tables through
indexes. SQL transactions control edge visibility. Embedded sessions
read their pending changes. Replicated traversals require strong
autocommit reads.

For a fixed generation, use a [sealed graph](../api/corpus.md) or
[export shards](../api/sql-graph.md#export-a-graph-to-shards).

## Data model and visibility

One vertex table and one edge table define the graph. Both tables
require scalar primary keys. Two foreign keys identify the source
and destination vertices. Distinct edge keys allow parallel edges.

Vertex IDs and endpoints must be non-null integers from 0 through
4,294,967,295. Gaps in the ID sequence consume no queue slots. String
vertex IDs, labels and multiple element tables remain unsupported.

| Operation or condition | Result |
| --- | --- |
| Insert an edge with a missing endpoint | The foreign key rejects the statement, including a multi-row insert. |
| Delete a referenced vertex | The default constraint restricts deletion. Explicit cascade rules govern dependent rows. |
| Change an edge weight without changing edge visibility | The hop count is unchanged. |
| Update an endpoint in a local transaction and roll back to a savepoint | The transaction sees the edited edge before rollback and the original edge afterward. |
| Query the distance from an isolated vertex to itself | Zero if the vertex exists. |
| Query a missing or unreachable vertex | Distance is `NULL`. Reachability is false. |
| Supply a `NULL` argument | The result is `NULL`. |
| Lose an edge shard during traversal | The query fails. A failed traversal cannot establish that a path is absent. |

## Prepared distance queries

The [SQL example](../api/sql-graph.md#query-a-graph-over-tables)
defines a graph over `cities` and `services`. The [Go example](../../examples/rail/main.go)
prepares `SELECT graph_distance('rail', ?, ?)` once. It binds the same
two vertex IDs before and after an endpoint update and an edge deletion.
Adding a `minutes` column does not affect the hop count.

Run `go run ./examples/rail` from the repository root.

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

Native TCP sends the prepared statement ID and arguments. The result
contains only the distance. Recreate the session-local graph binding
after reconnecting.

## Storage and execution

Breadth-first search visits vertices in increasing hop count.
The [frontier](../../internal/graphwalk/frontier.go) stores reached
IDs in a queue. Its hash table uses two offsets per queue slot.
One allocation holds both arrays. Budget 12 bytes per slot plus the
old arrays during growth. Memory sessions use the outgoing foreign-key
lookup. File sessions require a single-column exact index on the source.

[`graph_path`, `graph_edges` and `graph_cost`](../api/sql-graph.md#find-the-fastest-route)
use a [sparse Dijkstra search](../../internal/graphwalk/routes.go).
Each reserved vertex slot costs 36 bytes including heap and hash offsets.
Returning edge IDs adds eight bytes per slot for the incoming edge key.
Growth temporarily retains the previous arrays.

The search reconstructs the path from predecessor links. It reuses
the heap buffer for output IDs. A matching cost projection can reuse
the result until the next different path query or the end of the statement.

<a id="read-replicated-indexes-today"></a>

### Replicated traversal

The [gateway](../../gateway/live_graph.go) checks read access to both
tables. Commit edge changes before the next traversal. Replicated apply
updates the edge row and its local source index in the same step.

| Requirement | Error on violation |
| --- | --- |
| Strong autocommit read | `gateway: a live graph requires a strong autocommit read` |
| Ready local exact index on the source column alone, even with a global adjacency index | `gateway: a replicated graph needs a ready local exact index on the source column` |

1. **Resolve the graph.** Pin the catalog for the statement. Route
   endpoint checks by vertex ID. Shards validate the schema hash and
   select compiled field accessors by column ordinal.
2. **Select owners.** Edge placement by primary key can distribute a
   vertex's outgoing edges across all edge shards. Send up to 64 sources
   per distance probe or one settled vertex per Dijkstra probe to each
   shard. A qualifying [source-partitioned adjacency index](../api/sql-graph.md#read-each-stops-services-from-one-owner)
   restricts each source to one owner.
3. **Read pages.** Packed destinations share a 64 KiB page budget.
   An incomplete reply ends with the completed source count and the
   first unread edge key. Copy the key before reusing the reply.
4. **Expand the frontier.** For unit costs, check for the destination
   before adding neighbors. Wide batches can use NEON or AVX2 with
   `GOEXPERIMENT=simd` on Go 1.27. The Makefile enables this experiment.
   Plain `go build` uses the [scalar loop](../simd.md). For weighted
   paths, skip a block of eight weights only if every weight exceeds
   the remaining cost bound. A direct edge can cost more than a
   multi-edge path.
5. **Validate the read.** Every probe of a group, including each
   continuation, must observe the same applied index. Without a
   revalidated read cut, the first quorum read of each group establishes
   its index. Later probes reject changes. If the traversal added a
   group, recheck all groups except the last one added before returning
   the result. Its initial quorum read supplies the common point in time.

An unrelated commit in any observed group can invalidate the result.
Retry the whole statement on a serialization conflict. A missing index,
an unavailable owner or an exhausted budget also fails the search. The
gateway releases frontier buffers larger than 1 MiB after the statement.

### Adjacency index selection

The [global covering index](../api/sql-graph.md#read-each-stops-services-from-one-owner)
uses `CREATE INDEX ... (origin) INCLUDE (destination, ...)`. The source
alone determines placement. The locator contains the edge primary key
followed by the `INCLUDE` columns.

Traversal can use the index only after online backfill completes.
The graph must have no declared edge predicate. The query must have
no text filter. A weighted path requires the cost column in the
`INCLUDE` list. Other queries retain the per-shard fan-out.

<a id="reuse-a-short-route-safely"></a>

### Revalidation of cached paths

A gateway session caches up to four path results at one set of applied
indexes. The results share space for 32 vertex IDs, their edge IDs and
192 bytes of path arguments across at most eight groups. A result that
fits only on its own replaces the previous set. Larger results and graphs
with a declared predicate require a fresh search.

Each statement checks the catalog and access rights. The gateway contacts
all previously visited groups in parallel. Each group must confirm the
same applied index with a fresh strong read. These checks establish
that the saved result was valid at statement start. No read permit
survives between statements.

### Filter changes

An uncached filter value requires a new search. A weighted query can
reuse the read cut for a previous path between the same two distinct
vertices. Each edge owner must have a confirmed index. The gateway can
fetch each edge leader's first page during the strong read. It checks
the vertex group concurrently.

Each owner gets a 2 KiB first page. All first pages and request state
must fit in half the page budget. The remaining half covers continuations.
If the buffers exceed the allowance, the gateway reads one owner at a time.

The gateway waits for all replies and processes them in shard order.
An index change invalidates the pages and saved results. A failed read
stops the query. A direct path can complete in one round. Each additional
settled vertex requires another round of parallel edge reads at the
confirmed indexes.

### Implementation tests

| Behavior | Test |
| --- | --- |
| Embedded distance, reachability and endpoint changes within a savepoint | `TestRailGraph` in [property_graph_test.go](../../property_graph_test.go) |
| Invalid definitions fail. Dropping the edge table or index invalidates a prepared distance query. | `TestSessionGraphInvalidation` |
| Distance over edges on two shards | `TestLiveRF3Graph` in [live_graph_test.go](../../gateway/live_graph_test.go) |
| Switching between cached filters in a three-group graph requires three group barriers and no edge reads. | `TestLiveRF3Route` |
| Traversals use the adjacency index only after backfill. Results match fan-out. | `TestLiveRF3AdjacencyBackfillMatchesFanOut` in [live_graph_adjacency_ddl_test.go](../../gateway/live_graph_adjacency_ddl_test.go) |

## Proposed storage and execution bounds

**The following bounds are design targets.** The current cluster index
uses the source key and locator described above. The proposal changes
the index layout and distributes more traversal work to shards.

Lookups must perform no index construction, repair or background graph
compaction. Charge each edit for the entries it changes. Count pages,
bytes, edges and messages separately from scheduling, storage flushes
and quorum waits. Page bounds cannot guarantee a wall-clock deadline.

### Ordered adjacency indexes

Use one covering index per requested direction. For outgoing edges,
evaluate the order `(origin, destination, service_id)`. Reuse an
equivalent index where possible. Require explicit selection of the
reverse direction. Bound checks for both foreign keys on deletes.

Split large neighbor lists into fixed-size leaves. Give each leaf a
restart key and independently decodable groups. Choose deterministically
between fixed-width values and packed deltas at page creation. Test
scalar and SIMD decoders with identical inputs and bounds.

### Foreground updates

For a tree of height `H` pages and page size `P`, copy the root-to-leaf
path. Allow one split per level and reserve one new root. This bounds
new tree pages per insertion per index at `(2H + 1) × P` bytes.
At height three with 4 KiB pages the bound is 28 KiB. Reserve space
separately for rows, key translation, allocation records, journals
and replication.

Check both endpoints at the same transaction cut. Reserve space,
participant work and log capacity before the commit decision. Publish
the row and affected roots together. Reject edits that would exceed
the height or reservation before publishing any change.

| Event | Proposed rule |
| --- | --- |
| Full leaf | Split along the reserved path. Leave other neighbors untouched. |
| Delete | Unlink empty pages and reuse gaps in partially occupied pages. |
| Long-running reader | Keep old pages pinned. Reclaim a bounded number of eligible pages per write from an epoch queue. |
| Insufficient capacity | Apply backpressure and expose free space, pinned bytes and the oldest pin. |
| Build or repack | Start on explicit request. Save progress in cancellable, page-limited steps. |
| Concurrent edit or crash | Check the source version before publishing. Report a conflict on change. Recover committed roots and leave unfinished work available to resume or discard. |

### Distributed execution

The gateway currently holds the predecessor map. `graph_edges`
distinguishes parallel edges. Multiple element tables would require
qualified IDs.

Move the visited set to its owners. Batch each search level by shard
and deduplicate arrivals there. Choose sparse IDs or bitmaps by encoded
size. Record directions and required indexes in the prepared plan.
Revalidate the plan on schema changes.

Pin one routing epoch and read cut. Apply backpressure and charge retries
against the original edge, page, message and frontier budgets. Select
memory or file scratch before execution. Include resident mapped pages
in the working set. Fail explicitly on exhaustion. PageRank and component
queries would also need explicit result-row budgets.

## Storage projections

The estimates assume 100 million directed edges between 10 million
vertices. Sizes use decimal units and exclude replication.

| Representation | Calculation | Size |
| --- | --- | ---: |
| Current two-direction temporary traversal files | 16 bytes per direction per edge plus 16 bytes per vertex and 8 bytes per shard | About 3.36 GB |
| Proposed outgoing-only arrays | 4 bytes per destination and 8 bytes per vertex offset | About 480 MB |
| Same arrays with an edge ordinal | Add 4 bytes per edge | About 880 MB |

Storing both directions doubles the proposed arrays. Total disk use
also includes source tables, key maps, properties, history, block
metadata and alignment.

A graph with 32-bit IDs can exceed one host's RAM. Wider IDs require
new routing support. Check each block's range before narrowing an
ordinal. Widen or split the block on overflow.

## Validation criteria for the proposal

Use the [endpoint tests](../../memory_fk_test.go), [prepared path tests](../../property_graph_test.go),
[replicated probes](../../gateway/live_graph_test.go) and
[SQL benchmarks](../benchmarks/README.md#sql-graph-distance-and-typed-inserts).
Compare an ordinary covering index, packed leaves and the
[existing graph kernels](../api/corpus.md#work-with-graphs-larger-than-ram)
on the same committed snapshot.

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
