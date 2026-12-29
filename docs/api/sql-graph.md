# SQL graph queries

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

VibeDB supports SQL graph queries over three backing representations, trading live visibility against snapshot isolation and sharded scale:

| Graph source | Visibility | Interface |
| --- | --- | --- |
| [Live tables](#query-a-graph-over-tables) | Edges visible to the statement | `CREATE PROPERTY GRAPH` or `CREATE TEMP PROPERTY GRAPH` |
| [Exported shards](#export-a-graph-to-shards) | One published generation across all ranges | `sqlgraph.NewFileShard` |
| [Sealed image](#query-a-sealed-graph) | One immutable generation per reader | `db.BindGraph` |

## Query a graph over tables

A live property graph maps one vertex table and one edge table onto a directed graph. Both tables require scalar primary keys, and both edge endpoints must reference the vertex key via foreign keys. Vertex IDs and edge endpoints must be non-null integers in the range `0` to `4,294,967,295`; IDs may be sparse, and distinct edge primary keys permit parallel edges.

The [Go example](../../examples/rail/main.go) declares a temporary graph over `cities` and `services` and executes a single prepared distance query across inserts, an update, and a delete. Run `go run ./examples/rail` from the repository root:

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

The equivalent SQL workflow below uses a persistent graph; execute each statement separately in a fresh memory or file session:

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

`graph_distance` counts minimum outgoing hops. Initially the only path is `10 → 20 → 30`; updating edge `1` creates a direct one-hop path, and deleting that edge removes all outgoing edges from vertex `10`. Traversing in the reverse direction requires corresponding reverse edges. The distance from an existing vertex to itself is `0`, while a missing endpoint or unreachable destination evaluates to `NULL`.

### Graph definitions and lifetime

| Statement | Effect |
| --- | --- |
| `CREATE PROPERTY GRAPH` | Stores the definition in the embedded or replicated catalog. The graph appears in `pg_catalog.pg_class` with `relkind = 'g'`. |
| `CREATE TEMP PROPERTY GRAPH` | Binds the graph to the current session. A temporary binding shadows a persistent graph of the same name. |
| `DROP PROPERTY GRAPH` | Removes the temporary binding if present, otherwise the persistent definition. Rows and indexes remain intact. |

Create and drop temporary bindings outside transactions. Labels, `PROPERTIES`, vertex filters, `VALID FROM`, `WITH` options, composite vertex keys, and multiple element tables are not supported (SQLSTATE `0A000`).

### Local reads and limits

Invoke graph functions from a standalone scalar `SELECT` referencing one session graph, passing the graph name as a string literal (vertex IDs may be bound parameters). Prepared queries observe the statement snapshot including pending local edits, and rolling back to a savepoint restores the prior edge state.

Memory sessions traverse via the outgoing foreign-key lookup, whereas file sessions require a single-column exact index on the edge source column; lookups fail if that index is dropped, and traversals never build indexes automatically.

Breadth-first search stores reached vertices in a queue and lookup table consuming 12 bytes per slot plus temporary growth overhead, and file sessions additionally budget for exact-index lookups and output masks. Each expansion checks pending edges from the current transaction. Call `SetIntermediateLimit(bytes)` on `vibedb.Session` or `gateway.SQLSession` before executing a traversal (`0` and `-1` disable the limit; positive `SetMemoryLimit` settings can further constrain embedded sessions). Exceeding the workspace budget returns `driver.ErrGraphLimit`. Because an interrupted search cannot prove unreachability, use a context deadline to bound elapsed time.

### Graph errors

| Message | Cause |
| --- | --- |
| `query: scalar numeric range exceeded: graph node ID outside uint32` | An ID argument is negative or above 4,294,967,295. |
| `query: scalar expression type mismatch: unknown graph "nograph"` | The session has a graph, but the specified name is unknown. |
| `query: scalar expression type mismatch: graph_distance requires a bound graph` | The session has no graph, for example after `DROP PROPERTY GRAPH`. |
| `vibedb: create an exact index on services/origin for outgoing edges` | A file session ran `CREATE [TEMP] PROPERTY GRAPH` without an exact index on the source column. Memory sessions can use the foreign key. |

<a id="find-the-fastest-route"></a>

## Weighted paths and edge IDs

`graph_path`, `graph_edges`, and `graph_cost` require a live table graph; when only hop counts are needed, `graph_distance` consumes less workspace and can batch source vertices on replicated reads.

Run [`airport.sql`](../../examples/graph/airport.sql) statement by statement on a single autocommit connection. The script populates four vertices in `stops` and four directed edges in `legs`; the table below lists the results against the initial dataset, which the script restores after running its updates:

| Projection | SQL expression | Result |
| --- | --- | --- |
| Minimum-hop path | `graph_path('airport', 1, 4)` | `[1,4]` |
| Minimum-cost path | `graph_path('airport', 1, 4, 'minutes')` | `[1,2,3,4]` |
| Edge IDs in path order | `graph_edges('airport', 1, 4, 'minutes')` | `[10,20,30]` |
| Total weight | `graph_cost('airport', 1, 4, 'minutes')` | `12` |
| Filtered hop count | `graph_cost('airport', 1, 4, 'mode', 'metro')` | `3` |
| Filtered cost | `graph_cost('airport', 1, 4, 'minutes', 'mode', 'ferry')` | `25` |

Project `graph_path` and `graph_cost` together in the same `SELECT` list so they share one search pass. Pass graph and column names as string literals and bind the same `mode` value to both placeholders:

```sql
SELECT graph_path('airport', 1, 4, 'minutes', 'mode', ?) AS stops,
       graph_cost('airport', 1, 4, 'minutes', 'mode', ?) AS minutes;
```

Edges carry a default cost of `1`. Weight columns must be non-nullable and hold nonnegative integers; negative weights fail when traversed, and total costs overflowing signed 64-bit integers fail the query. Optional filters test a non-nullable text column for exact equality prior to reading the weight. Costs do not model transfer penalties or schedules.

`graph_path` returns a JSON array of vertex IDs, preferring fewer edges on equal total cost and breaking remaining ties by smaller predecessor ID walking backward from the destination. `graph_edges` returns the corresponding JSON array of edge IDs for the same arguments (requiring an integer primary key on the edge table) and breaks equal-cost parallel-edge ties by smaller signed edge ID.

| Input | `graph_path` | `graph_edges` | `graph_cost` |
| --- | --- | --- | --- |
| Same existing vertex at both ends | Array containing the vertex ID | `[]` | `0` |
| Missing endpoint, unreachable destination or `NULL` argument | `NULL` | `NULL` | `NULL` |

### Edge predicates

Attach a row predicate before `SOURCE KEY` to restrict every traversal over the graph. The declaration below appears near the end of `airport.sql` after restoring the initial rows:

```sql
CREATE TEMP PROPERTY GRAPH short_legs
    VERTEX TABLES (stops)
    EDGE TABLES (legs WHERE mode IN ('bus', 'metro') AND minutes <= 10
                      SOURCE KEY (origin) REFERENCES stops
                      DESTINATION KEY (destination) REFERENCES stops);
SELECT graph_edges('short_legs', 1, 4, 'minutes');  -- [10,20,30]
```

Only rows where the predicate evaluates to `true` participate. Predicates accept scalar SQL expressions over edge columns but forbid parameters and subqueries, though prepared queries may still bind the optional exact text filter at execution time. On a cluster, each owning shard evaluates the predicate before returning neighbors to the gateway.

## Read live replicated edges

The same graph declarations and prepared queries run through a gateway backed by RF3 replicated SQL transport, provided the query executes as a **strong autocommit read**. Explicit transactions, follower reads, and historical reads cannot run live replicated traversals.

- Declare both tables, their primary keys, and foreign keys in the catalog.
- Maintain a ready local exact index on the edge source column alone (a global adjacency index does not waive this requirement).
- Grant the session read access to both tables.
- Commit writes before querying the updated graph.
- When using the PostgreSQL extended query protocol, place each declaration, query, and drop in its own `Sync` cycle; named prepared statements remain valid across `Sync` points.

The gateway routes endpoint checks by vertex ID. By default, edges are partitioned by edge primary key, so a vertex's outgoing edges may span all edge shards. Hop-count queries batch up to 64 source IDs, whereas path queries expand one settled vertex at a time. Each shard evaluates filters and returns packed destination IDs along with any requested weights or edge IDs.

Every returned page must match its Raft group's confirmed applied index, and before emitting a result the gateway checks that all observed versions overlap in time. A filter change can trigger [parallel revalidation](../design/property-graphs.md#reuse-a-short-route-safely) and a fresh search, while an unrelated commit in the same group can raise a serialization conflict. **Retry the entire statement on conflict.** Unavailable shards, schema changes, or limit violations fail the query directly.

The gateway budgets for shard routes, visited IDs, and a reusable reply buffer of up to 64 KiB. High-degree vertices may span multiple pages; serial traversal holds one page at a time, resuming at the first unread edge key at the same applied index, and each shard lookup must stay within its own work budget. Full-range vertex counts read table metadata, while split ranges verify ownership during physical scans.

<a id="read-each-stops-services-from-one-owner"></a>

### Source-partitioned adjacency index

A global covering index keyed on the edge source column colocates all outgoing entries for each vertex on a single owner. Include the destination column and any weight columns required by path queries; the cluster DDL example below assumes a `services` table carrying a `minutes` column alongside the columns from the first example:

```sql
CREATE INDEX adjacency ON services (origin) INCLUDE (destination, minutes);
```

On a cluster table, a non-unique `CREATE INDEX ... INCLUDE (...)` statement builds a global index supporting one to four key columns, with the locator storing the primary key (`id`) followed by the included columns (up to eight columns total). `WHERE`, `USING`, and duplicate columns return SQLSTATE `0A000`; unknown columns return `42703`.

1. The index starts in the building state, where inserts, updates, and deletes maintain it inside the same distributed transaction as the base row.
2. Online backfill scans existing rows in pages while concurrent writes proceed; traversals continue fanning out across all edge shards during backfill.
3. Once every shard completes backfill, the index transitions to ready (a failed backfill drops the index).

Running `DROP INDEX adjacency` reverts traversals to per-shard fan-out, and recreating the index assigns a fresh identity. Online DDL places the index alongside the edge groups, whereas a manually constructed catalog can colocate the index with the vertex groups to keep each vertex on the same owner as its outgoing adjacency entries.

With a ready adjacency index, hop-count queries group each batch of up to 64 sources by owner, and path queries read a single owner per settled vertex, decoding destinations, weights, and edge IDs directly from the entry key. Queries with a declared edge predicate, a text filter, or a weight column absent from the locator fall back to fanning out across all edge shards, producing identical results.

### Replicated traversal tests and measurements

- [`TestLiveRF3AdjacencyMatchesFanOut`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph_adjacency_test.go) compares both access paths over random graphs containing parallel edges and equal-cost routes across edge-group and vertex-group placement, autocommit writes, explicit transactions, rollbacks, and upserts.
- [`TestLiveRF3AdjacencyBackfillMatchesFanOut`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph_adjacency_ddl_test.go) executes the DDL against existing rows while another session inserts, moves, and deletes edges concurrently, comparing both access paths before dropping the index.
- The [replicated graph test](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph_test.go) covers edge updates, deletions, TLS continuations, concurrent writes, and unavailable owners.

[`BenchmarkLiveRF3Adjacency`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/live_graph_adjacency_test.go) measured weighted routing with two edge shards (median of five runs on a busy host):

| Access path | Edge reads | Median time |
| --- | ---: | ---: |
| Source-partitioned index | 31 | 3.3 ms |
| Per-shard fan-out | 62 | 7.3 ms |

Owner selection and the owner's page read perform zero allocations after warmup.

## Export a graph to shards

Exporting shards requires dense vertex IDs starting at zero. File sessions also require a destination index (`CREATE INDEX incoming ON services(destination)`); memory sessions index both foreign keys automatically.

Export all half-open ID ranges inside a single read-only repeatable-read transaction, assigning the same generation number to every range, and publish the route table only after all ranges succeed. Any missing vertex aborts the export.

Import `github.com/thesyncim/vibedb/graph/sqlgraph`. The fragment below exports the first 1,000 vertices of a larger graph using context `ctx`, disk-backed directory `dir`, a `*driver.Session` named `db` defining the `rail` graph, and an authenticated `stream`:

```go
owned := graph.TraversalRange{Generation: 7, Start: 0, End: 1000}
shard, err := sqlgraph.NewFileShard(ctx, dir, db, "rail", owned)
if err != nil {
    return err
}
defer shard.Close()
return shard.ServeTraversal(stream)
```

Export writes both edge directions to a temporary file mapping, preserving parallel edges and unweighted topology. The writer accepts at most 4,096 neighbor IDs per call, and each exported row (including its index masks) must fit inside the local traversal workspace. Closing the shard releases its temporary files.

In a gateway, obtain `reader` from `traversal.DistanceReader()` and return `query.NamedGraph{Name: "rail", GraphReader: reader}` from `GraphForSession` for authorized identities so clients can invoke the same named SQL functions. The [gateway test](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/sql_session_test.go) runs a prepared native query across three streams. Later SQL writes leave the published generation unchanged until the graph is exported again.

## Query a sealed graph

Run `go run ./examples/graph` from the repository root. The [Go example](../../examples/graph/main.go) compares shortest paths on a sealed base image and a delta overlay, using edge type to determine edge cost in minutes (excluding waiting time).

`ShortestPathInto` appends vertex IDs to the caller's path buffer. Pass a `nil` weight function to minimize hops, or pass a weight function returning per-edge cost to minimize total weight; SQL `graph_distance` counts hops only.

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

Copy the returned path before reusing the buffer, and assign separate scratch and output buffers to concurrent searches.

### Editing a sealed image

| Task | Go operation |
| --- | --- |
| Add a node | `id, err := builder.AddNode(graph.NodeMeta{})` |
| Connect two nodes | `builder.AddEdge(src, graph.Edge{Target: dst, Span: graph.InvalidSpanID})` |
| Start an edit on a sealed image | `edit, err := graph.NewDeltaBuilder(base, nextGeneration)` |
| Change node metadata | Read `base.NodeMeta(id)`, modify the fields, then call `edit.AmendNode(id, meta)` |
| Replace a base edge | Check the result of `edit.TombstoneBaseEdgeMatching(src, old)`, then call `edit.AddEdge(src, replacement)` |
| Remove an added edge | `edit.RemoveAddedEdgeMatching(src, edge)` |
| Finish or abandon the edit | `edit.Build()` or `edit.Discard()` |
| Continue from an edited snapshot | `graph.DeriveDeltaBuilder(previous, nextGeneration)` |

Retain the node IDs returned by `AddNode`. Edges are directed from `src` to `dst`; `InvalidSpanID` denotes missing provenance, whereas `0` identifies the first span. Edge removal compares every edge field and removes one matching entry. Building a delta overlay leaves the base snapshot untouched, neither rewriting the base file nor replicating edits to other nodes.

### Binding a distance reader

Call `reader := graph.NewDistanceReader(view)` for a local graph or `reader := traversal.DistanceReader()` on a `*graph.DistributedTraversal` for remote shards. Both readers expose a single immutable generation—locally by traversing adjacency directly, and remotely by fetching pages from owning shards.

**The session borrows the reader.** Detach it with `db.BindGraph(nil)` or close the session before closing the reader, its underlying view, or its streams. The fragment below binds `reader` to an open session `db` and queries it with context `ctx`:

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

IDs are zero-based unsigned 32-bit ordinals; out-of-range values raise an error and `NULL` arguments return `NULL`. Each call runs independently, and embedded queries accept column arguments such as `SELECT graph_distance(src, dst) FROM routes`.

### Reader workspace and concurrency

By default, the heap reader allocates a visited bitmap and room for up to 1,024 queued vertices, growing the queue as needed and reusing it on subsequent calls. Calling `reader.UseFile(dir)` prior to the first traversal backs the full queue and bitmap in a mapped file inside a disk-backed directory, reserving four bytes per node for the queue plus one bit per node for the bitmap (rounded up to a multiple of 64 bits), aside from RAM used for page buffers and OS page cache. Each reader serializes searches that share its workspace; use separate readers for parallel execution.

### SQL adapters

| Client | Binding |
| --- | --- |
| Checked-out Go SQL connection | `driver.BindGraph(conn, reader)` |
| Embedded PostgreSQL server | `pgwire.Options.GraphForSession` |
| Cluster PostgreSQL gateway | `gateway.PostgreSQLBackend.GraphForSession` |

Return `nil` for identities without graph access. The gateway supports standalone graph `SELECT` statements only and does not distribute graph expressions inside replicated SQL table scans. Readers supplied through `GraphForSession` keep their own generation independently of SQL transactions; use a [live session graph](#read-live-replicated-edges) to observe subsequent commits.
