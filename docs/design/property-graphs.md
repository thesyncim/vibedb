# A graph over ordinary tables

**Implementation status.** [Session graphs](../api/sql.md#query-a-graph-over-tables)
read indexed tables in memory, on disk and through a replicated gateway,
including over native TCP.
[Shard export](../api/sql.md#export-a-graph-to-shards) streams dense vertex
ranges to a new, immutable distributed generation. The [working example](../../examples/rail/main.go)
uses ordinary inserts, updates and deletes. The sections below propose the
remaining storage and replication work, including persistent graph names,
string keys and more compact adjacency storage.

## Performance contract

**No background graph compaction.** A lookup never builds, repairs or
rewrites an index. A write pays for the entries it changes within declared
limits. There is no periodic merge, growing delta chain or full-graph
rewrite behind a single row update. In-memory sessions run the same
algorithm without disk or network work.

Bound work by pages, bytes, edges and messages. CPU scheduling, cache
misses, storage flushes and quorum delays still affect elapsed time.
Expose those waits separately from work performed by the database.

## Why this model

[Neo4j](https://neo4j.com/docs/cypher-manual/current/clauses/) gives the
query language direct verbs for creating and changing relationships.
[Spanner Graph](https://docs.cloud.google.com/spanner/docs/graph/insert-update-delete-data)
maps nodes and edges onto tables and updates them through the underlying
rows. VibeDB already has a SQL planner, prepared statements and replicated
writes. Reusing them gives us one place to enforce permissions, manage
retries and decide whether a transaction committed.

The tradeoff is that a table-backed edge has a row key and index cost.
Keep the [sealed graph API](../api/corpus.md) for bulk analytical snapshots
that only need compact adjacency. The same traversal kernels should consume
both sources. A user who only runs table queries pays no graph maintenance
cost.

## Change a route

A city is a row. A train service is a row with two endpoints. Two services
can connect the same cities because each service has its own primary key.
Use a unique constraint on the endpoint pair if parallel edges are forbidden.

```sql
CREATE TABLE cities (id INTEGER PRIMARY KEY, name STRING NOT NULL);
CREATE TABLE services (
    id INTEGER PRIMARY KEY,
    origin INTEGER NOT NULL REFERENCES cities(id),
    destination INTEGER NOT NULL REFERENCES cities(id),
    minutes INTEGER NOT NULL
);

CREATE INDEX outgoing ON services(origin);
CREATE TEMP PROPERTY GRAPH rail
    VERTEX TABLES (cities KEY (id))
    EDGE TABLES (services KEY (id)
        SOURCE KEY (origin) REFERENCES cities (id)
        DESTINATION KEY (destination) REFERENCES cities (id));

INSERT INTO cities (id, name)
VALUES (10, 'Porto'), (20, 'Coimbra'), (30, 'Lisbon');
INSERT INTO services (id, origin, destination, minutes)
VALUES (1, 10, 20, 75), (2, 20, 30, 100);

SELECT graph_distance('rail', 10, 30);  -- 2 hops
UPDATE services SET destination = 30, minutes = 160 WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- 1 hop
DELETE FROM services WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- NULL
```

The graph is a named access path. SQL owns identity, types, permissions,
constraints, transactions and recovery. Dropping the graph leaves the rows
intact. Changing only a city's name does no adjacency work. Changing a
destination removes the old link and inserts the new link in the same commit.

## Prepare once

The Go API stays `vibedb.DB`. Prepare an insert with
`db.PrepareInsert(ctx, "services", "id", "origin", "destination", "minutes")`.
Use ordinary prepared SQL to change a service or ask for distance.

```go
change, err := db.Prepare(ctx, "UPDATE services SET destination = ? WHERE id = ?")
if err != nil {
    return err
}
defer change.Close()
distance, err := db.Prepare(ctx, "SELECT graph_distance('rail', ?, ?)")
if err != nil {
    return err
}
defer distance.Close()
```

Resolve the literal graph name and endpoint types at prepare time. Check
authorization and schema validity at execution. Pin the statement's read
snapshot then, so the same plan sees later commits under Read Committed.
A remote execution sends the plan ID and values. The client never downloads
adjacency lists to compute a scalar result.

## Semantics to test

| Operation | Required result |
| --- | --- |
| Insert a service with a missing city | Reject atomically, including a multi-row insert |
| Delete a referenced city | Restrict by default. Honor an explicit cascade in the same transaction |
| Update minutes alone | Keep connectivity unchanged. Refresh a covering weight index if present |
| Change an endpoint then roll back to a savepoint | See the new path inside the transaction, then the original path after rollback |
| Query a present city against itself | Zero, even when isolated |
| Query a missing or unreachable endpoint | NULL distance, false reachability. NULL inputs propagate |
| Lose a shard mid-search | Retry at the same read snapshot or return an error. Never report unreachable |
| Rebuild, split a shard or fail over | Preserve application keys. Never expose a reused internal ordinal |

Start with one directed graph over a single vertex table and a single edge
table. Accept scalar integer and string keys. Reject unsupported declarations
at creation. For multiple vertex tables, qualify endpoints by element table
and key so two tables can both contain key 10. Return paths as ordered rows
with step, vertex key and edge key. Let callers join properties by key.
Keep hop count separate from weighted cost. PageRank and components should
return rows with explicit memory and execution budgets.

## Storage and execution

### Store one ordered adjacency index per requested direction

For outgoing edges the order is `(origin, destination, service_id)`.
Reuse an equivalent covering index. Use an ordinary ordered implementation
as the correctness and performance baseline. Test compact leaf encoding
in the same access path. Avoid maintaining two complete copies to accelerate
different query shapes.

Split a high-degree vertex across fixed-size leaves. Each leaf has a restart
key and independently decodable target groups. Compare fixed-width lanes
and packed deltas on the same adjacency. Pick a format by a fixed rule at
page creation. SIMD decoding must have a scalar equivalent with identical
bounds and results. A reverse index is an explicit schema choice. Use an
existing destination index where possible. Require a bounded lookup for
each foreign key before enabling deletion checks.

### Bound foreground updates

Reserve page, log, memory and participant budgets before the commit
decision. A change to an indexed endpoint deletes one entry and adds one
per affected direction. Check both endpoints at the same transaction cut.
Publish rows and index roots under one decision. Retain prior pages for
readers that already pinned them.

For a concrete candidate, cap tree height at `H` pages and page size at
`P` bytes. Copy only the affected root-to-leaf path. Allow at most one split
per level plus a new root. A single-key insertion can write at most
`(2H + 1) × P` bytes of new tree pages per index under this rule. Reserve
separately for the row, key map, allocation metadata, journal and replicas.
Reject an operation before publication if its projected height or reservation
exceeds the limit. Test the bound by forcing a split at every level.

| Event | Bounded action |
| --- | --- |
| Insert into a full leaf | Split that leaf and propagate within the reserved path. Never repack all neighbors of the vertex |
| Delete an edge | Remove it from the affected leaf. Unlink empty pages. Leave partially filled pages reusable |
| A reader pins retired pages | Reclaim at most a fixed number of eligible pages per write from an epoch queue. Apply backpressure at the retention limit |
| Reclaimable space runs low | Return a capacity error before committing. Expose pinned bytes, oldest pin and free space |
| Create an index on a populated table or repack sparse leaves | Run only on explicit request, in resumable page-limited steps. Persist progress and allow cancellation |
| Crash during a build | Recover the last committed roots. Leave the unfinished build paused until explicitly resumed or discarded |

A maintenance step must reserve its own budget and validate the source
version before publishing a replacement range. A concurrent change
invalidates that step. Report the conflict instead of retrying indefinitely.
Empty or fragmented pages are a measurable space tradeoff. Report occupancy
after churn and the temporary space needed for an explicit repack.

### Read replicated indexes today

The [live RF3 path](../api/sql.md#read-live-replicated-edges) uses the local
source index maintained by the same replicated apply as the edge row.
The gateway pins the routing catalog for one statement. It sends canonical
column ordinals with a schema hash. Shards reject mismatches and reuse the
schema's compiled field accessors. No background job copies edges.

The last successful probe defines the common read point. Every probe of a
group must observe the same applied index. After that last probe, every
other group must confirm the same index with a quorum read barrier. This
conservative check can conflict on unrelated writes. A failed check
discards the entire scalar result.

The gateway owns the sparse BFS queue. A single allocation holds the
queue and a hash table with two offsets per queue slot. Growth charges
both the old and new storage to the traversal budget. At statement end,
the session releases queues larger than 1 MiB.

Edge placement by primary key requires probing each edge shard for every
batch of up to 64 source IDs. Each reply contains packed targets and a
trailer. If more edges remain, the trailer gives the number of completed
sources and the primary key of the first unread edge. The gateway copies
only that key before reusing the reply buffer. A resumed probe must pass
the same read-point checks as the first page.

Wide batches test the
destination using NEON or AVX2 when supported by the build and CPU. A hit
avoids inserting that batch into the visited set. Index lookup, row decoding
and quorum waits are separate costs.

### Next steps for shard execution

Group each BFS level by
owning shard and deduplicate candidates at the destination owner. Keep
visited sets and predecessors partitioned. A distance-only query needs no
predecessor map. Send bounded frontier batches with backpressure. Choose
sparse IDs or bitmaps by encoded size. Pin a consistent read cut and routing
epoch. Cap retries and charge repeated work to the original budget.

A prepared plan records the required indexes and directions. Revalidate it
on schema change. An unavailable index or incomplete shard response yields
an explicit error. Never silently substitute a full table scan or return
a partial distance. Break equal-length path ties by stable application keys
independently of RPC completion order.

Choose memory or file-backed scratch before traversal. Reserve the permitted
working set and cap retained buffers. Keep per-query limits on examined
edges, pages, frontier bytes and RPCs. Stop with a resource error on
exhaustion. Account for mapped resident pages as well as heap usage. Never
allocate a cluster-sized visited array per client.

## A concrete space budget

For 100 million directed edges between 10 million vertices, today's
bidirectional temporary shard format takes about 3.36 GB before replication.
A simple outgoing-only projection with 32-bit dense targets and 64-bit row
offsets needs about 480 MB for those arrays. Adding a 32-bit edge ordinal
costs another 400 MB. Keeping both directions doubles those arrays. This
estimate excludes key translation, properties, version history, block
metadata, alignment and the source tables. Measure the full on-disk
footprint before claiming a compression gain.

Use narrow ordinals within a block only when its range fits. Check for
overflow before encoding, and widen or split a block explicitly. Graphs
larger than a machine's RAM and graphs exceeding the current 32-bit vertex
space are different requirements. The latter needs new routing and ID
support. Measure narrow and wide variants separately.

## What would justify shipping it?

[Endpoint tests](../../memory_fk_test.go) cover orphan rows, restricted
deletes and rollback in memory, on disk and through TCP. [Route tests](../../property_graph_test.go)
check the prepared result after edits and savepoint rollback. Run the
[benchmarks](../benchmarks/README.md#sql-graph-distance-and-typed-inserts)
before extending the same guarantees to live distributed adjacency.

Compare the covering index, packed blocks and [existing graph kernels](../api/corpus.md#work-with-graphs-larger-than-ram)
on the same data. The current temporary traversal format stores 16 bytes
per directional record. Storing both directions costs 32 bytes per logical
edge plus 16 bytes per vertex and 8 bytes per shard. Report incremental
index bytes and total bytes separately, including key maps, reverse indexes,
retained versions, journals and replication.

- Run a chain, a star, a skewed multigraph and a graph larger than one
  host's RAM. Compare cold and warm runs with identical result checks.
- Measure p50 and p99 latency, inserts per second, bytes written per update,
  peak resident memory, scratch disk, GC cycles, allocations per call,
  frontier bytes and requests per level. Report fractional allocations.
- Compare local prepared reads with the direct kernel and ordinary SQL
  without a graph. Require zero steady-state heap allocations in bounded
  traversal loops. Measure storage growth separately from execution scratch.
- Report p99.9 and maximum work for forced splits, churn, long-lived
  snapshots, full budgets and stalled shards. Reject a release if any
  operation exceeds its configured work bound. Verify that idle time
  performs no graph compaction and that an explicit repack can be paused.
- Repeat under partition, leader loss, interrupted backfill and WAL replay.
  Compare results with the reference plan at the same committed snapshot.
