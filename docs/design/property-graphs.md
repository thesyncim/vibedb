# A graph over ordinary tables

**Design proposal.** Today you can [build and edit a graph in Go](../../examples/graph/main.go)
and [query a bound snapshot](../api/sql.md#graph-queries). VibeDB already
[parses property graph declarations](../../sql/property_graph_test.go).
[Execution rejects them](../../sql/driver/property_graph_ddl_test.go).
The named graph queries below describe the proposed API.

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

CREATE PROPERTY GRAPH rail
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

1. **Start with a reference plan.** Traverse a covering index ordered by
   origin, destination and service key. Reuse an equivalent existing index.
   Keep the edge key for parallel services and deterministic path selection.
   Use bounded batches of lookups. This plan is the correctness oracle for
   compact adjacency and remains usable during backfill.
2. **Compress hot adjacency.** Use immutable blocks ordered by target with
   small sorted changes per source. Translate application keys to local
   ordinals at the boundary. Keep labels and properties in their tables.
   Include only fields required by the plan. Split high-degree rows into
   independently readable blocks. Measure packed deltas against fixed-width
   targets before selecting a codec. Build reverse adjacency only for
   workloads that use it, or reuse a destination index when available.
3. **Keep one commit decision.** Stage the row and its derived index changes
   together. Retain the prior version for pinned readers. Rebuild derived
   blocks from a consistent cut plus subsequent committed changes. Publish
   only after catching up. If an index trails the requested snapshot, merge
   the missing changes or use the reference plan. A lagging index cannot
   establish absence. Recovery must tolerate a crash on either side of
   publication.
4. **Keep work near its owner.** Run the local adjacency loop directly.
   On a cluster, group each BFS level by owning shard and deduplicate
   candidates at the destination owner. Keep visited sets and predecessors
   partitioned. A distance-only query needs no predecessor map. Batch
   cross-shard frontiers with bounded in-flight bytes and backpressure.
   Choose sparse IDs or bitmaps by encoded size. Pin a consistent read cut
   and routing epoch across the traversal. Restart a level safely or fail
   if ownership changes.
5. **Bound memory.** Grow scratch on demand and cap retained buffers.
   Spill to disk or return a resource error when a budget is exhausted.
   Track mapped resident pages as well as heap usage. Never allocate a
   cluster-sized visited array per client. Prevent hot vertices from
   forcing a whole adjacency list into one message.

## A concrete space budget

For 100 million directed edges between 10 million vertices, today's
bidirectional temporary shard format takes about 3.36 GB before replication.
A simple outgoing-only projection with 32-bit dense targets and 64-bit row
offsets needs about 480 MB for those arrays. Adding a 32-bit edge ordinal
costs another 400 MB. Keeping both directions doubles those arrays. This
estimate excludes key translation, properties, version history, block
metadata, alignment and the source tables. Measure the full on-disk footprint before claiming a compression gain.

Use narrow ordinals within a block only when its range fits. Check for
overflow before encoding, and widen or split a block explicitly. Graphs
larger than a machine's RAM and graphs exceeding the current 32-bit vertex
space are different requirements. The latter needs new routing and ID
support. Measure narrow and wide variants separately.

## What would justify shipping it?

First enforce the same endpoint constraints in every mode. A local probe
against the native SQL branch found that memory sessions, including remote
sessions backed by memory, accepted both an orphan service and deletion of
a referenced city. File sessions rejected both. Test both endpoints,
updates, rollback and concurrent deletion before enabling graph DDL.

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
  traversal loops. Charge storage growth and compaction to writes.
- Repeat under partition, leader loss, interrupted backfill and WAL replay.
  Compare results with the reference plan at the same committed snapshot.
