# Property graphs over SQL tables

[Documentation](../README.md) / [Design](README.md)

A live property graph reads directed edges directly from SQL tables through
secondary indexes, governed by normal SQL transaction visibility. Embedded
sessions observe their uncommitted local edits, whereas replicated traversals
require strong autocommit reads. Fixed-generation workloads should use a
[sealed graph](../api/corpus.md) or
[export shards](../api/sql-graph.md#export-a-graph-to-shards).

## Data model and visibility

Each graph is defined over one vertex table and one edge table, both with
scalar primary keys, where two foreign keys identify the source and destination
vertices and distinct edge primary keys permit parallel edges. Vertex IDs and
endpoints must be non-null integers in `[0, 4,294,967,295]`; gaps in the ID
space allocate no queue slots. String vertex IDs, labels, and multiple element
tables are unsupported.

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

The [SQL example](../api/sql-graph.md#query-a-graph-over-tables) defines a
graph over `cities` and `services`, and the [Go example](../../examples/rail/main.go)
prepares `SELECT graph_distance('rail', ?, ?)` once and reuses it across an
endpoint update and an edge deletion (adding a `minutes` column leaves the hop
count unaffected). Running `go run ./examples/rail` from the repository root
prints:

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

Over native TCP, only the prepared statement ID and bound arguments cross the
wire, and the reply carries only the distance. Session-local graph bindings
must be recreated after reconnecting.

## Storage and execution

Unweighted breadth-first search visits vertices in increasing hop order using a
[frontier](https://github.com/thesyncim/vibegraph/blob/v0.3.0/graphwalk/frontier.go) queue backed by a hash table
with two offsets per queue slot in a single allocation (12 bytes per slot,
plus previous arrays briefly during growth). Memory sessions traverse the
outgoing foreign-key lookup directly, whereas file sessions require a
single-column exact index on the source column.

Weighted queries—[`graph_path`, `graph_edges`, and `graph_cost`](../api/sql-graph.md#find-the-fastest-route)—run
a [sparse Dijkstra search](https://github.com/thesyncim/vibegraph/blob/v0.3.0/graphwalk/routes.go) costing 36 bytes
per reserved vertex slot for heap and hash offsets (plus 8 bytes per slot for
the incoming edge key when returning edge IDs, and the prior arrays temporarily
during growth). Path reconstruction follows predecessor links and reuses the
heap buffer for output IDs, letting a matching cost projection reuse the result
until a different path query runs or the statement finishes.

<a id="read-replicated-indexes-today"></a>

### Replicated traversal

The [gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph.go) verifies read access to both tables
before traversing; edge changes must be committed before the next traversal,
and replicated apply updates each edge row and its local source index in one
step.

| Requirement | Error on violation |
| --- | --- |
| Strong autocommit read | `gateway: a live graph requires a strong autocommit read` |
| Ready local exact index on the source column alone, even with a global adjacency index | `gateway: a replicated graph needs a ready local exact index on the source column` |

1. **Resolve the graph.** Pin the catalog for the statement, route endpoint
   checks by vertex ID, and let shards validate the schema hash and pick
   compiled field accessors by column ordinal.
2. **Select owners.** When edges are placed by primary key, a vertex's outgoing
   edges can span all edge shards, so the gateway sends up to 64 sources per
   distance probe or one settled vertex per Dijkstra probe to each shard. A
   qualifying [source-partitioned adjacency index](../api/sql-graph.md#read-each-stops-services-from-one-owner)
   restricts each source to a single owner.
3. **Read pages.** Packed destinations share a 64 KiB page budget. An
   incomplete reply ends with the completed source count and the first unread
   edge key, which must be copied before reusing the reply buffer.
4. **Expand the frontier.** Unit-cost searches test for the destination before
   enqueueing neighbors. Wide batches can use NEON or AVX2 under
   `GOEXPERIMENT=simd` on Go 1.27 (enabled by the Makefile), while plain
   `go build` runs the [scalar loop](../simd.md). Weighted searches skip an
   eight-weight block only when every weight exceeds the remaining cost bound,
   since a direct edge can cost more than a multi-edge path.
5. **Validate the read.** Every probe to a group—including continuations—must
   observe the same applied index. Without a revalidated read cut, each group's
   first quorum read fixes its index and subsequent probes reject changes. If
   the traversal brings in another group, it rechecks every previously visited
   group before returning, letting the newly added group's initial quorum read
   define the common point in time.

An unrelated commit on any observed group can invalidate the traversal, which
should be retried on a serialization conflict; missing indexes, unavailable
owners, and exhausted budgets also fail the query. After the statement ends,
the gateway releases frontier buffers exceeding 1 MiB.

### Adjacency index selection

The [global covering index](../api/sql-graph.md#read-each-stops-services-from-one-owner)
uses `CREATE INDEX ... (origin) INCLUDE (destination, ...)`, placing entries
solely by source key and storing the edge primary key followed by the
`INCLUDE` columns in the locator. Traversal selects it only after online
backfill completes, provided the graph declares no edge predicate, the query
carries no text filter, and (for weighted paths) the cost column is included;
otherwise execution falls back to per-shard fan-out.

<a id="reuse-a-short-route-safely"></a>

### Revalidation of cached paths

Each gateway session caches up to four path results tied to a single vector of
applied indexes, sharing space for 32 vertex IDs, their edge IDs, and 192 bytes
of path arguments across at most eight groups. A result that fits only alone
evicts the prior set, while larger results and graphs with declared predicates
always execute fresh searches. On each subsequent statement, the gateway checks
the catalog and permissions, then issues parallel strong reads to every
previously visited group to confirm its applied index has not moved—verifying
that the cached result remained valid at statement start without retaining any
read permit across statements.

### Filter changes

An uncached filter value triggers a fresh search, though a weighted query can
reuse the read cut from an earlier path between the same two distinct vertices
when every edge owner has a confirmed index. In that case, the gateway fetches
each edge leader's first page alongside its strong read while checking the
vertex group concurrently. Each owner receives a 2 KiB first page; all first
pages and request state must fit inside half the page budget (leaving the other
half for continuations), falling back to sequential owner reads if they exceed
it. Replies are awaited together and processed in shard order. Any index change
invalidates both the pages and cached results, any failed read aborts the
query, and direct paths can finish in one round while each additional settled
vertex costs another parallel round of edge reads at the confirmed indexes.

### Implementation tests

| Behavior | Test |
| --- | --- |
| Embedded distance, reachability and endpoint changes within a savepoint | `TestRailGraph` in [property_graph_test.go](../../property_graph_test.go) |
| Invalid definitions fail. Dropping the edge table or index invalidates a prepared distance query. | `TestSessionGraphInvalidation` |
| Distance over edges on two shards | `TestLiveRF3Graph` in [live_graph_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph_test.go) |
| Switching between cached filters in a three-group graph requires three group barriers and no edge reads. | `TestLiveRF3Route` |
| Traversals use the adjacency index only after backfill. Results match fan-out. | `TestLiveRF3AdjacencyBackfillMatchesFanOut` in [live_graph_adjacency_ddl_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph_adjacency_ddl_test.go) |

## Proposed storage and execution bounds

**The bounds below are design targets.** Today's cluster index uses the source
key and locator described above; this proposal restructures the index layout
and pushes more traversal state onto shards.

Lookups must perform no index construction, repair, or background compaction,
and every edit is charged strictly for the entries it modifies. Page, byte,
edge, and message counts are tracked separately from scheduling, storage
flushes, and quorum waits, since page bounds alone cannot enforce wall-clock
deadlines.

### Ordered adjacency indexes

Maintain one covering index per requested direction (for outgoing edges,
`(origin, destination, service_id)`), reusing equivalent indexes where
possible, requiring explicit opt-in for reverse direction, and bounding checks
for both foreign keys on deletes. Large neighbor lists split into fixed-size
leaves with restart keys and independently decodable groups, choosing
deterministically at page creation between fixed-width values and packed
deltas; scalar and SIMD decoders must pass identical inputs and bounds tests.

### Foreground updates

For a tree of height `H` and page size `P`, copying the root-to-leaf path with
at most one split per level and one reserved new root bounds newly allocated
tree pages per insertion per index to `(2H + 1) × P` bytes (28 KiB at height 3
with 4 KiB pages), excluding separate reservations for rows, key translation,
allocation records, journals, and replication. Edits validate both endpoints
at the same transaction cut, reserve space, participant work, and log capacity
before committing, publish the row and modified roots atomically, and reject
overflows before publishing any change.

| Event | Proposed rule |
| --- | --- |
| Full leaf | Split along the reserved path. Leave other neighbors untouched. |
| Delete | Unlink empty pages and reuse gaps in partially occupied pages. |
| Long-running reader | Keep old pages pinned. Reclaim a bounded number of eligible pages per write from an epoch queue. |
| Insufficient capacity | Apply backpressure and expose free space, pinned bytes and the oldest pin. |
| Build or repack | Start on explicit request. Save progress in cancellable, page-limited steps. |
| Concurrent edit or crash | Check the source version before publishing. Report a conflict on change. Recover committed roots and leave unfinished work available to resume or discard. |

### Distributed execution

Because the gateway currently holds the predecessor map (and `graph_edges`
tracks parallel edges, while multiple element tables would require qualified
IDs), the proposal moves visited sets onto their owning shards, batching each
search level per shard for local deduplication and encoding sets as sparse IDs
or bitmaps by size. Prepared plans record required directions and indexes and
revalidate on schema changes. Each execution pins one routing epoch and read
cut, charges retries against the original edge, page, message, and frontier
budgets, selects memory or file scratch up front (counting resident mapped pages
against the working set), and fails explicitly on exhaustion. PageRank and
component queries would require explicit result-row budgets as well.

## Storage projections

The estimates below assume 100 million directed edges across 10 million
vertices in decimal units, excluding replication:

| Representation | Calculation | Size |
| --- | --- | ---: |
| Current two-direction temporary traversal files | 16 bytes per direction per edge plus 16 bytes per vertex and 8 bytes per shard | About 3.36 GB |
| Proposed outgoing-only arrays | 4 bytes per destination and 8 bytes per vertex offset | About 480 MB |
| Same arrays with an edge ordinal | Add 4 bytes per edge | About 880 MB |

Storing both directions doubles the proposed arrays, and total disk usage also
includes source tables, key maps, properties, history, block metadata, and
alignment. Graphs with 32-bit IDs can already exceed one host's RAM; wider IDs
require routing changes and block-range checks before narrowing ordinals.

## Validation criteria for the proposal

Validate against the [endpoint tests](../../memory_fk_test.go),
[prepared path tests](../../property_graph_test.go),
[replicated probes](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph_test.go), and
[SQL benchmarks](../benchmarks/README.md#sql-graph-distance-and-typed-inserts)
by comparing ordinary covering indexes, packed leaves, and the
[existing graph kernels](../api/corpus.md#work-with-graphs-larger-than-ram) on
the same committed snapshot:

- Exercise chains, stars, skewed multigraphs, and graphs exceeding one host's
  RAM, checking cold and warm results against the reference.
- Record p50 and p99 latency, inserts per second, bytes per update, peak RSS,
  scratch usage, GC cycles, fractional allocations, frontier bytes, and
  requests per level, separating index growth from total disk footprint
  (including reverse indexes, journals, and replicas).
- Compare local prepared reads with the direct kernel and ordinary SQL,
  requiring zero steady-state allocations in bounded traversal loops.
- Force splits at every level, churn, pinned snapshots, exhausted budgets, and
  stalled shards, measuring p99.9 and maximum work against each bound alongside
  page occupancy, temporary repack space, zero idle compaction, and pauseable
  explicit repacks.
- Interrupt backfill, partition a node, replace a leader, and replay the log,
  confirming that application keys remain consistent across each transition.
