# SQL graph queries

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

| Graph source | Visibility | Interface |
| --- | --- | --- |
| [Live tables](#query-a-graph-over-tables) | Edges visible to the statement | `CREATE PROPERTY GRAPH` or `CREATE TEMP PROPERTY GRAPH` |
| [Exported shards](#export-a-graph-to-shards) | One published generation across all ranges | `sqlgraph.NewFileShard` |
| [Sealed image](#query-a-sealed-graph) | One immutable generation per reader | `db.BindGraph` |

## Query a graph over tables

A live graph maps one vertex table and one edge table to a directed
graph. Each table requires a scalar primary key. Both endpoints must
reference the vertex key through foreign keys. Vertex IDs and endpoints
must be non-null integers from 0 to 4,294,967,295. Local IDs can have
gaps. Distinct edge keys allow parallel edges.

The [Go example](../../examples/rail/main.go) creates a temporary graph
with `cities` as vertices and `services` as edges. It reuses one prepared
distance query after inserts, an update and a delete.
Run `go run ./examples/rail` from the repository root.

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

The SQL example uses a persistent graph. Run each statement separately
in a fresh memory or file session. Both return the indicated results.

```sql
CREATE TABLE cities (id INTEGER PRIMARY KEY, name STRING NOT NULL);
CREATE TABLE services (
    id INTEGER PRIMARY KEY,
    origin INTEGER NOT NULL REFERENCES cities(id),
    destination INTEGER NOT NULL REFERENCES cities(id)
);
CREATE INDEX outgoing ON services(origin);
CREATE PROPERTY GRAPH rail
    VERTEX TABLES (cities)
    EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities
                          DESTINATION KEY (destination) REFERENCES cities);

INSERT INTO cities (id, name) VALUES (10, 'Porto'), (20, 'Coimbra'), (30, 'Lisbon');
INSERT INTO services (id, origin, destination) VALUES (1, 10, 20), (2, 20, 30);
SELECT graph_distance('rail', 10, 30);  -- 2
UPDATE services SET destination = 30 WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- 1
DELETE FROM services WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- NULL
DROP PROPERTY GRAPH rail;
```

`graph_distance` counts outgoing hops. The initial path is
`10 → 20 → 30`. Updating edge 1 reduces the distance to one hop.
Deleting that edge leaves vertex 10 with no outgoing edges.
A reverse traversal requires edges in the reverse direction.

The distance from an existing vertex to itself is zero. A missing
endpoint or an unreachable destination yields `NULL`.

### Graph definitions and lifetime

| Statement | Effect |
| --- | --- |
| `CREATE PROPERTY GRAPH` | Stores the definition in the embedded or replicated catalog. The graph appears in `pg_catalog.pg_class` with `relkind = 'g'`. |
| `CREATE TEMP PROPERTY GRAPH` | Binds the graph to the current session. A temporary binding shadows a persistent graph of the same name. |
| `DROP PROPERTY GRAPH` | Removes the temporary binding if present, otherwise the persistent definition. Rows and indexes remain intact. |

Create and drop temporary bindings outside transactions. Labels,
`PROPERTIES`, vertex filters, `VALID FROM`, `WITH` options, composite
vertex keys and multiple element tables are unsupported (SQLSTATE `0A000`).

### Local reads and limits

Use a standalone scalar `SELECT` over one session graph. Specify the
graph name as a string literal. Both vertex IDs can be parameters.
A prepared query reads the statement snapshot, including pending local
edits. Rolling back to a savepoint restores the prior edges.

Memory sessions use the outgoing foreign-key lookup. File sessions
require a single-column exact index on the edge source. Lookups fail
if the index disappears. Traversals never build indexes.

Breadth-first search stores reached IDs in a queue and lookup table.
Together they use 12 bytes per slot plus temporary space during growth.
File sessions also budget for exact-index lookups and output masks.
Each expansion checks pending edges in the current transaction.

Call `SetIntermediateLimit(bytes)` on `vibedb.Session` or
`gateway.SQLSession` before traversal. Zero and `-1` leave the workspace
unlimited. A positive `SetMemoryLimit` can further restrict an embedded
session. Exceeding the workspace limit returns `driver.ErrGraphLimit`.
An interrupted search cannot establish that a path is absent. Use a
context deadline to bound elapsed time.

### Graph errors

| Message | Cause |
| --- | --- |
| `query: scalar numeric range exceeded: graph node ID outside uint32` | An ID argument is negative or above 4,294,967,295. |
| `query: scalar expression type mismatch: unknown graph "nograph"` | The session has a graph, but the specified name is unknown. |
| `query: scalar expression type mismatch: graph_distance requires a bound graph` | The session has no graph, for example after `DROP PROPERTY GRAPH`. |
| `vibedb: create an exact index on services/origin for outgoing edges` | A file session ran `CREATE [TEMP] PROPERTY GRAPH` without an exact index on the source column. Memory sessions can use the foreign key. |

<a id="find-the-fastest-route"></a>

## Weighted paths and edge IDs

`graph_path`, `graph_edges` and `graph_cost` require a live table graph.
For hop counts alone, `graph_distance` uses less workspace and can batch
sources on replicated reads.

Run [`airport.sql`](../../examples/graph/airport.sql) one statement at
a time on one connection with autocommit enabled. It defines four
vertices in `stops` and four directed edges in `legs`. The following
results use the initial rows, which the script restores after its updates.

| Projection | SQL expression | Result |
| --- | --- | --- |
| Minimum-hop path | `graph_path('airport', 1, 4)` | `[1,4]` |
| Minimum-cost path | `graph_path('airport', 1, 4, 'minutes')` | `[1,2,3,4]` |
| Edge IDs in path order | `graph_edges('airport', 1, 4, 'minutes')` | `[10,20,30]` |
| Total weight | `graph_cost('airport', 1, 4, 'minutes')` | `12` |
| Filtered hop count | `graph_cost('airport', 1, 4, 'mode', 'metro')` | `3` |
| Filtered cost | `graph_cost('airport', 1, 4, 'minutes', 'mode', 'ferry')` | `25` |

Project the path and cost together to share the search. Use string
literals for graph and column names. Bind the same `mode` value to
both placeholders.

```sql
SELECT graph_path('airport', 1, 4, 'minutes', 'mode', ?) AS stops,
       graph_cost('airport', 1, 4, 'minutes', 'mode', ?) AS minutes;
```

Each edge costs one by default. A weight column must contain nonnegative
integers and disallow `NULL`. The optional filter tests a non-nullable
text column for exact equality before reading the cost.
The traversal rejects a negative weight when it reads that edge.
It fails if the minimum cost exceeds the signed 64-bit range.
Costs exclude transfer penalties and scheduling calculations.

`graph_path` returns a JSON array of vertex IDs. For equal costs, the
search prefers fewer edges. Remaining ties favor the smaller predecessor
ID working backward from the destination.

`graph_edges` returns a JSON array of edge IDs for the same arguments.
The edge table must have an integer primary key. Each ID identifies the
edge between two consecutive vertices. Equal-cost parallel edges resolve
to the smaller signed edge ID.

| Input | `graph_path` | `graph_edges` | `graph_cost` |
| --- | --- | --- | --- |
| Same existing vertex at both ends | Array containing the vertex ID | `[]` | `0` |
| Missing endpoint, unreachable destination or `NULL` argument | `NULL` | `NULL` | `NULL` |

### Edge predicates

Place a row predicate before `SOURCE KEY` to filter every traversal.
This declaration appears near the end of `airport.sql`, after the
script restores the initial rows.

```sql
CREATE TEMP PROPERTY GRAPH short_legs
    VERTEX TABLES (stops)
    EDGE TABLES (legs WHERE mode IN ('bus', 'metro') AND minutes <= 10
                      SOURCE KEY (origin) REFERENCES stops
                      DESTINATION KEY (destination) REFERENCES stops);
SELECT graph_edges('short_legs', 1, 4, 'minutes');  -- [10,20,30]
```

Only rows where the predicate evaluates to true participate.
The predicate accepts scalar SQL expressions over the edge row.
Parameters and subqueries are invalid in the declaration. A prepared
query can still bind the additional exact text filter. In a cluster,
each owner evaluates the predicate before sending neighbors to the gateway.

## Read live replicated edges

The same graph declaration and prepared query work through a gateway
with RF3 replicated SQL transport. Live traversals require **strong
autocommit reads**. Explicit transactions, follower reads and historical
reads cannot run a live traversal.

- Declare both tables, their keys and foreign keys in the catalog.
- Maintain a ready local exact index on the edge source column alone.
  A global adjacency index does not remove this requirement.
- Grant the session read access to both tables.
- Commit writes before querying the changed graph.
- With PostgreSQL's extended protocol, give each declaration, read or
  drop its own `Sync`. Named prepared statements survive `Sync` points.

The gateway routes endpoint checks by vertex ID. By default, the edge
primary key determines placement. Outgoing edges for one vertex can
span all edge shards. Hop-count queries batch up to 64 source IDs.
Path queries expand one settled vertex at a time. Owners apply filters
and return packed destination IDs with any requested weights or edge IDs.

Each page must match its group's confirmed applied index. Before returning
a row, the gateway verifies that the observed versions overlap in time.
A filter change can trigger [parallel revalidation](../design/property-graphs.md#reuse-a-short-route-safely)
and a new search. An unrelated commit in the same group can cause a
serialization conflict. **Retry the entire statement on conflict.**
An unavailable shard, a schema change or a limit error fails the query.

The gateway budgets for shard routes, visited IDs and a reusable reply
of up to 64 KiB. A high-degree vertex can require multiple pages. The
serial traversal keeps one page at a time. Each continuation starts at
the first unread edge key at the same applied index. Each shard's lookup
must fit its own work budget.

A full-range vertex count uses table metadata. A split range checks
ownership while scanning physical rows.

<a id="read-each-stops-services-from-one-owner"></a>

### Source-partitioned adjacency index

A global covering index on the edge source places all outgoing entries
for each vertex on one owner. Include the destination and any weight
columns used by path queries. The following cluster DDL assumes a
`services` table with a `minutes` column in addition to the columns
in the first example.

```sql
CREATE INDEX adjacency ON services (origin) INCLUDE (destination, minutes);
```

On a cluster table, non-unique `CREATE INDEX` with `INCLUDE` builds a
global index. The index key accepts one to four columns. The locator
stores the primary key (`id`) followed by the included columns, up to
eight columns in total. `WHERE`, `USING` and repeated columns return
SQLSTATE `0A000`. Unknown columns return `42703`.

1. The index starts in the building state. Inserts, updates and deletes
   maintain the index in the same distributed transaction as the row.
2. Online backfill processes existing rows in pages while writes continue.
   Traversals still query all edge shards.
3. The index becomes ready after every shard completes backfill. A
   failed backfill drops the index.

`DROP INDEX adjacency` restores the per-shard fan-out. Recreating the
index assigns a new identity. Online DDL places the index with the
edge groups. A manually built catalog can place the index with the
vertex groups to colocate each vertex with its outgoing entries.

Hop counts group each batch of up to 64 sources by owner. Path queries
read one owner per settled vertex. The owner decodes destinations,
weights and edge IDs from the entry key. A declared edge predicate, a
text filter or a weight outside the locator requires fan-out to all
edge shards. Both access paths return the same results.

### Replicated traversal tests and measurements

- [`TestLiveRF3AdjacencyMatchesFanOut`](../../gateway/live_graph_adjacency_test.go)
  compares both access paths on random graphs with parallel edges and
  equal costs. It covers placement on edge and vertex groups, autocommit
  writes, an explicit transaction, rollback and upsert.
- [`TestLiveRF3AdjacencyBackfillMatchesFanOut`](../../gateway/live_graph_adjacency_ddl_test.go)
  runs the DDL over existing edges. Another session inserts, moves and
  deletes edges during backfill. The test compares both access paths
  and drops the index.
- The [replicated graph test](../../gateway/live_graph_test.go) covers
  an edge update, deletion, continuation over TLS, a concurrent write
  and an unavailable owner.

[`BenchmarkLiveRF3Adjacency`](../../gateway/live_graph_adjacency_test.go)
measured weighted routing with two edge shards. The median times cover
five runs on a busy host.

| Access path | Edge reads | Median time |
| --- | ---: | ---: |
| Source-partitioned index | 31 | 3.3 ms |
| Per-shard fan-out | 62 | 7.3 ms |

Owner selection and the owner's page read allocate no memory after warmup.

## Export a graph to shards

Shard export requires dense vertex IDs starting at zero. File sessions
also require a destination index, `CREATE INDEX incoming ON services(destination)`.
Memory sessions already index both foreign keys.

Export every half-open ID range in one read-only repeatable-read
transaction. Assign the same generation to all ranges. Publish a
complete set of routes only after every range succeeds. A missing
vertex fails the export.

Import `github.com/thesyncim/vibedb/graph/sqlgraph`. The fragment
exports the first 1,000 vertices of a larger graph. It uses a context
`ctx`, a disk-backed directory `dir`, a `*driver.Session` named `db`
with the `rail` graph defined and an authenticated `stream`.

```go
owned := graph.TraversalRange{Generation: 7, Start: 0, End: 1000}
shard, err := sqlgraph.NewFileShard(ctx, dir, db, "rail", owned)
if err != nil {
    return err
}
defer shard.Close()
return shard.ServeTraversal(stream)
```

The export writes both directions to a temporary mapping. It preserves
parallel edges and exports unweighted topology. The writer receives at
most 4,096 neighbor IDs per call. Each row, including its index masks,
must fit the local traversal workspace. Closing the shard releases the
temporary files.

At the gateway, obtain `reader` from `traversal.DistanceReader()`.
For authorized identities, return `query.NamedGraph{Name: "rail", GraphReader: reader}`
from `GraphForSession`. Clients use the same named SQL functions.
The [gateway test](../../gateway/sql_session_test.go) runs a prepared
native query through three streams. Later SQL writes leave the published
generation unchanged. Export again to include them.

## Query a sealed graph

Run `go run ./examples/graph` from the repository root.
The [Go example](../../examples/graph/main.go) compares shortest paths
on a sealed image and an overlay. Edge type determines the weight in
minutes. The total excludes waiting time.

`ShortestPathInto` appends vertex IDs to the supplied path buffer.
Pass `nil` for the weight function to minimize hops. Pass a function
that returns the cost of each edge to minimize total weight.
SQL `graph_distance` counts hops only.

```go
var scratch graph.ShortestPathScratch
var path []graph.NodeID
path, cost, found := weekday.ShortestPathInto(
    harbor, airport, graph.DirOut, graph.EdgeFilter{}, minutes, &scratch, path[:0],
)
```

| View | Edges | Result |
| --- | --- | --- |
| Base | `0 → 3` costs 25. Each edge in `0 → 1 → 2 → 3` costs 4. | Minimum hop count 1. Minimum cost 12. |
| Overlay | Replace `0 → 1` with `0 → 2` at cost 10. | Minimum cost 14. |
| Filtered overlay | Restrict the search to the edge type with cost 4. | `found` is false. The direct edge has a different type. |
| Base after the edit | Original edges | Minimum cost 12. |

The example prints each path before reusing its buffer. Copy the path
before reuse to retain it. Give concurrent searches separate scratch
and output buffers.

### Editing a sealed image

| Task | Go operation |
| --- | --- |
| Add a node | `id, err := builder.AddNode(graph.NodeMeta{})` |
| Connect two nodes | `builder.AddEdge(src, graph.Edge{Target: dst, Span: graph.InvalidSpanID})` |
| Start an edit on a sealed image | `edit, err := graph.NewDeltaBuilder(base, nextGeneration)` |
| Change node metadata | Read `base.NodeMeta(id)`, change the fields, then call `edit.AmendNode(id, meta)` |
| Replace a base edge | Check the result of `edit.TombstoneBaseEdgeMatching(src, old)`, then call `edit.AddEdge(src, replacement)` |
| Remove an added edge | `edit.RemoveAddedEdgeMatching(src, edge)` |
| Finish or abandon the edit | `edit.Build()` or `edit.Discard()` |
| Continue from an edited snapshot | `graph.DeriveDeltaBuilder(previous, nextGeneration)` |

Keep the IDs returned by `AddNode`. Edges point from `src` to `dst`.
`InvalidSpanID` indicates no provenance. Zero identifies the first span.
Removal compares all edge fields and removes one matching edge.
Building an overlay preserves the original snapshot. It neither rewrites
the base file nor replicates changes to other machines.

### Binding a distance reader

Use `reader := graph.NewDistanceReader(view)` for a local graph. For
remote shards, call `reader := traversal.DistanceReader()` on a
`*graph.DistributedTraversal`. Both readers access one immutable
generation. The local reader traverses adjacency directly. The
distributed reader fetches pages from the owning shards.

**The session borrows the reader.** Detach it with `db.BindGraph(nil)`
or close the session before closing the reader and its underlying view
or streams. The following fragment binds `reader` to the open session
`db` and queries it with context `ctx`.

```go
if err := db.BindGraph(reader); err != nil {
    return err
}
var rows vibedb.Cursor
if err := db.QueryInto(ctx, "SELECT graph_distance(?, ?)", []any{0, 7}, &rows); err != nil {
    return err
}
if rows.Next() && !rows.Cell(0).IsNull() {
    hops, _ := rows.Cell(0).Int64()
    fmt.Println(hops)
}
return rows.Close()
```

| Expression | Result |
| --- | --- |
| `graph_node_count()` | Number of nodes in the generation |
| `graph_distance(src, dst)` | Minimum outgoing hops. Zero for an existing node to itself. `NULL` for absent or unreachable nodes. |
| `graph_reachable(src, dst)` | True when a directed path exists, false for absent nodes |

IDs are zero-based unsigned 32-bit ordinals. Out-of-range IDs raise an
error. `NULL` arguments yield `NULL`. Each call searches independently.
Embedded queries accept column arguments, as in
`SELECT graph_distance(src, dst) FROM routes`.

### Reader workspace and concurrency

The heap reader reserves a visited bitmap and space for up to 1,024
queued vertices. Its queue grows during traversal. Subsequent calls
reuse the queue.

Call `reader.UseFile(dir)` before the first traversal to reserve the
full queue and bitmap in a mapped file. Use a disk-backed directory.
Reserve four bytes per node for the queue and one bit per node for
the bitmap, rounded up to a multiple of 64 bits. Allow additional RAM
for page buffers and the OS page cache. A reader serializes searches
that share its workspace. Use separate readers for parallel searches.

### SQL adapters

| Client | Binding |
| --- | --- |
| Checked-out Go SQL connection | `driver.BindGraph(conn, reader)` |
| Embedded PostgreSQL server | `pgwire.Options.GraphForSession` |
| Cluster PostgreSQL gateway | `gateway.PostgreSQLBackend.GraphForSession` |

Return `nil` for identities without graph access. The gateway supports
standalone graph `SELECT` statements. It cannot distribute graph
expressions inside replicated SQL table scans. A reader installed through
`GraphForSession` retains its own generation independently of SQL
transactions. Use a [live session graph](#read-live-replicated-edges)
to read subsequent commits.
