# Query a graph from SQL

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

Choose a [live graph](#query-a-graph-over-tables) to follow edits
to rows. Choose [exported shards](#export-a-graph-to-shards) for
repeated analysis of a fixed generation or [bind a sealed image](#query-a-sealed-graph)
you already own.

## Query a graph over tables

Run `go run ./examples/rail`. The [Go program](../../examples/rail/main.go)
prepares one distance query and executes it after each change.

```text
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

Here is the same exercise in SQL. Use a fresh session and run each
statement separately. A memory session and a file session return the
same three answers.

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

The route starts with a change in Coimbra. Updating service 1 makes
the trip direct. Deleting that service leaves Porto with no outbound
route. The graph uses directed edges, so a return trip requires its
own services.

The distance from a city to itself is 0, and a city that is not in the
table gives NULL.

| Message | Cause |
| --- | --- |
| `query: scalar numeric range exceeded: graph node ID outside uint32` | An ID argument is negative or above 4,294,967,295. |
| `query: scalar expression type mismatch: unknown graph "nograph"` | No graph of that name exists in a session that has one. |
| `query: scalar expression type mismatch: graph_distance requires a bound graph` | The session has no graph, for example after `DROP PROPERTY GRAPH`. |
| `vibedb: create an exact index on services/origin for outgoing edges` | On a file session, `CREATE [TEMP] PROPERTY GRAPH` ran before the edge table had an index on its source column. A memory session does not need the index. |

Both tables need a scalar primary key. Vertex IDs and endpoints must
be non-null integers from 0 to 4,294,967,295. Local IDs may have gaps.
Both endpoints need foreign keys to the vertex key. Distinct service
IDs allow multiple edges between the same cities.

`CREATE PROPERTY GRAPH` stores the graph definition persistently in the
embedded catalog or replicated cluster catalog and exposes it in
`pg_catalog.pg_class` with `relkind = 'g'`. `CREATE TEMP PROPERTY GRAPH`
creates a session-scoped binding that shadows a persistent graph of the
same name and must be declared or dropped outside a transaction.
`DROP PROPERTY GRAPH` removes the temporary binding first if present,
otherwise the persistent graph, leaving rows and indexes intact.
Labels, `PROPERTIES`, vertex filters, `VALID FROM`, `WITH` options,
composite vertex keys and multiple element tables remain unsupported
(SQLSTATE `0A000`).

Use a literal graph name and a standalone scalar `SELECT` over one session
graph. Bind both vertex IDs as usual. In memory or on disk a prepared query
sees the statement snapshot, including the transaction's pending edits. A savepoint
rollback restores the old routes. Memory uses the outgoing foreign-key
lookup. File sessions require a single-column exact index on the source
and return an error if it disappears. No lookup builds an index.

Breadth-first search stores the IDs it has reached. The queue and lookup
table use 12 bytes per slot, with extra space during growth. File reads
also budget for the exact-index lookup and its output masks. A transaction
checks pending edges on each expansion.

Use `SetIntermediateLimit(bytes)` on a `vibedb.Session` or
`gateway.SQLSession` before a walk. Zero restores the 64 MiB default and
`-1` disables this limit. A positive `SetMemoryLimit` on an embedded session
can lower the traversal budget further. Exceeding the graph workspace
returns `driver.ErrGraphLimit`. An interrupted search never reports a
missing route. Use a context deadline to bound elapsed time.

## Find the fastest route

Run [airport.sql](../../examples/graph/airport.sql) one statement at a time
on the same connection. It creates four stops and four directed services.
The numbers in a path are the primary keys from `stops`, in travel order.

| Question | SQL expression | Weekday result |
| --- | --- | --- |
| Fewest legs | `graph_path('airport', 1, 4)` | `[1,4]` |
| Fastest route | `graph_path('airport', 1, 4, 'minutes')` | `[1,2,3,4]` |
| Services to board | `graph_edges('airport', 1, 4, 'minutes')` | `[10,20,30]` |
| Total travel time | `graph_cost('airport', 1, 4, 'minutes')` | `12` |
| Fewest metro legs | `graph_cost('airport', 1, 4, 'mode', 'metro')` | `3` |
| Fastest ferry trip | `graph_cost('airport', 1, 4, 'minutes', 'mode', 'ferry')` | `25` |

Prepare both projections together to share the search. Bind the same
mode in both positions. Graph and column names must be string literals.

```sql
SELECT graph_path('airport', 1, 4, 'minutes', 'mode', ?) AS stops,
       graph_cost('airport', 1, 4, 'minutes', 'mode', ?) AS minutes;
```

Each leg costs one unless you specify a required integer column. Use
nonnegative weights. The search rejects a negative weight when it reads
that edge and reports an error if the best cost exceeds signed 64-bit
range. The optional filter tests one required text column for exact
equality before reading the cost. There are no transfer penalties or
schedule calculations.

`graph_path` returns a JSON array of vertex IDs. Ties favor fewer legs,
then the smaller predecessor ID working back from the destination.
Use `graph_edges` with the same arguments to get the corresponding JSON
array of service IDs. This requires an integer primary key on the edge
table. Each entry connects two consecutive stops. Among equally good
parallel services the smaller signed edge ID wins. A trip from an existing
stop to itself has no legs, so `graph_edges` returns `[]`.
An existing stop to itself returns a one-element path and zero cost.
Missing endpoints, unreachable routes and NULL inputs return SQL NULL.

These functions require a live table graph. Use `graph_distance` for
a hop count alone. It uses a smaller workspace and can batch sources
on replicated reads.

### Filter services by more than one condition

To exclude ferries and long legs from every walk, put a row predicate
before `SOURCE KEY`. Run this after restoring weekday service.

```sql
CREATE TEMP PROPERTY GRAPH short_legs
    VERTEX TABLES (stops)
    EDGE TABLES (legs WHERE mode IN ('bus', 'metro') AND minutes <= 10
                      SOURCE KEY (origin) REFERENCES stops
                      DESTINATION KEY (destination) REFERENCES stops);
SELECT graph_edges('short_legs', 1, 4, 'minutes');  -- [10,20,30]
```

Only rows where the expression evaluates to true participate. Use scalar
SQL expressions over the edge row. The declaration cannot take parameters
or subqueries. You can still bind the additional exact text filter in a
prepared route query. In a cluster each owner evaluates the predicate
before sending neighbors to the gateway.

## Read live replicated edges

Use the same declaration and prepared statement through a gateway with RF3
replicated SQL transport. The catalog must declare both tables, their keys
and foreign keys, and a ready local exact index on the edge source. The
session needs read access to both tables. Use strong autocommit reads.
With PostgreSQL's extended protocol, give each graph declaration, read
or drop its own Sync. You can reuse the named prepared statement across
Sync points. Commit a write before querying the changed route. Explicit
transactions, follower reads and historical reads cannot run a live walk.

The gateway routes the endpoint checks by city ID. It sends up to 64 source
IDs at a time for hop counts. Routes expand one stop at a time across
all edge shards because a service is placed by service ID. Owners apply
the filter and return packed destination IDs and any requested weights or edge IDs.
When you change a filter, the gateway can [recheck the last read](../design/property-graphs.md#reuse-a-short-route-safely)
in parallel and search again. Every page must match its group's confirmed
index. The gateway checks that the versions overlap before returning a row.
A concurrent commit can cause a serialization
conflict, even if it touched an unrelated route in the same group. Retry the
whole statement. A lost shard, a changed schema or a limit error cannot
produce an unreachable result.

The gateway budgets for shard routes, a reusable reply of up to 64 KiB
and the visited IDs. A busy origin can span many replies. Each continuation
starts at the first unread edge key and must see the same applied index.
The gateway keeps one page at a time. Each shard's index lookup must fit
its own work budget. A full-range vertex count uses table metadata. A split
range checks ownership as it scans the physical rows.

### Read each stop's services from one owner

Without further help, a stop's departures can sit on every edge shard. A
covering index on the source column places each service by its origin
instead. Create it on the cluster endpoint and include the destination and
the weight columns your routes use:

```sql
CREATE INDEX adjacency ON services (origin) INCLUDE (destination, minutes);
```

On a cluster table, a non-unique `CREATE INDEX` with `INCLUDE` builds a
global index. Its entries carry the primary key (`id`) and then the
`INCLUDE` columns, at most 8 columns in all. The key takes 1 to 4 columns.
`WHERE`, `USING` and repeated columns return SQLSTATE 0A000. Unknown columns
return 42703. The index starts in a building state, and writes maintain it
from then on. An online backfill then fills in the existing rows in pages
while writes continue, and the index becomes ready once every shard is done.
Walks keep the fan-out until then. A failed backfill drops the index. Use
`DROP INDEX adjacency` to remove it, and walks return to the fan-out. A
recreated index gets a new identity.

Online DDL places the index with the edge groups. A catalog built by hand
can also place it with the vertex groups, which keeps a stop and its
departures in one group. Each insert, update and
delete changes the index entry in the same distributed transaction as the row.
Hop counts group each batch of 64 stops by owner. Routes read one owner per
settled stop. The owner decodes destinations, weights and service IDs from
the entry key. Graphs with an edge predicate, and routes with a text filter or
a weight outside the locator, keep the per-shard fan-out. Both lanes return
the same rows.

[`TestLiveRF3AdjacencyMatchesFanOut`](../../gateway/live_graph_adjacency_test.go)
compares both lanes on random graphs with parallel services and equal costs,
with the index on the edge groups and on the vertex group. Its writes include
autocommit statements, an explicit transaction, a rollback and an upsert.
[`TestLiveRF3AdjacencyBackfillMatchesFanOut`](../../gateway/live_graph_adjacency_ddl_test.go)
plans the index from the DDL above over existing edges. It backfills them
while another session inserts, moves and deletes services, then compares
both lanes and drops the index. With two edge shards,
[`BenchmarkLiveRF3Adjacency`](../../gateway/live_graph_adjacency_test.go)
routes make 31 edge reads instead of 62. Over five runs on a busy host the
median time was 3.3 ms instead of 7.3 ms. Owner selection and the owner's page
read allocate nothing once warm.

The [replicated test](../../gateway/live_graph_test.go) changes a route,
drops an edge, follows a continuation across TLS and exercises a concurrent
write and an unavailable owner.

## Export a graph to shards

For the distributed traversal format, number cities densely from zero and
also index the destination with `CREATE INDEX incoming ON services(destination)`.
Memory already indexes both foreign keys. Export each half-open ID range
in the same read-only repeatable-read transaction. Give all ranges a common
generation. This example exports the first 1,000 vertices of a larger graph.

```go
owned := graph.TraversalRange{Generation: 7, Start: 0, End: 1000}
shard, err := sqlgraph.NewFileShard(ctx, dir, db, "rail", owned)
if err != nil {
    return err
}
defer shard.Close()
return shard.ServeTraversal(stream)
```

Import `github.com/thesyncim/vibedb/graph/sqlgraph`. Choose a disk-backed
directory and an authenticated stream. The export writes a temporary mapping
with both directions, passing at most 4,096 neighbor IDs at a time to the
writer. Index masks still use traversal workspace. It preserves parallel
edges and supplies unweighted topology. The files live until the shard closes.
A range with a missing vertex fails. Each row uses the local traversal
workspace budget. Publish a complete set of routes for the new generation
only after every range succeeds. Later edits need another explicit export.

At the gateway, return `query.NamedGraph{Name: "rail", GraphReader: reader}`
from `GraphForSession` for authorized identities. Here `reader` comes from
`traversal.DistanceReader()`. Clients use the same named SQL functions.
The [gateway test](../../gateway/sql_session_test.go) runs a prepared native
query through three streams. Exported graphs keep their published generation
when the underlying SQL rows change.

## Query a sealed graph

Run the [airport trip planner](../../examples/graph/main.go) with
`go run ./examples/graph`. A ferry takes 25 minutes. The metro takes
four minutes per leg. Assume no waiting time.

```text
Harbor ──metro──▶ Market ──metro──▶ Central ──metro──▶ Airport
   └───────────────────────ferry─────────────────────────▲
```

Use Go’s `ShortestPathInto` when you need the stops along the way.
Pass `nil` for the weight to minimize hops, or supply a function that
returns the cost of one edge. The planner uses the service type to
look up minutes. SQL’s `graph_distance` counts hops only.

```go
var scratch graph.ShortestPathScratch
var path []graph.NodeID
path, cost, found := weekday.ShortestPathInto(
    harbor, airport, graph.DirOut, graph.EdgeFilter{}, minutes, &scratch, path[:0],
)
```

The fastest path goes through Market and Central in 12 minutes. For
the weekend, remove Harbor → Market and add a ten-minute bus from
Harbor to Central. The new path takes 14 minutes. Restrict the search
to metro edges and `found` becomes false, even though the ferry still runs.

The example prints each path before reusing its buffer. Copy the path
if you need to keep it. Give concurrent searches separate scratch and
output buffers.

| Task | Current Go operation |
| --- | --- |
| Add a node | `id, err := builder.AddNode(graph.NodeMeta{})` |
| Connect two nodes | `builder.AddEdge(src, graph.Edge{Target: dst, Span: graph.InvalidSpanID})` |
| Start an edit on a sealed image | `edit, err := graph.NewDeltaBuilder(base, nextGeneration)` |
| Change node metadata | Read `base.NodeMeta(id)`, change the fields, then call `edit.AmendNode(id, meta)` |
| Replace a base edge | Check the result of `edit.TombstoneBaseEdgeMatching(src, old)`, then call `edit.AddEdge(src, replacement)` |
| Remove an added edge | `edit.RemoveAddedEdgeMatching(src, edge)` |
| Finish or abandon the edit | `edit.Build()` or `edit.Discard()` |
| Continue from an edited snapshot | `graph.DeriveDeltaBuilder(previous, nextGeneration)` |

Keep the IDs returned by `AddNode`. An edge points from `src` to `dst`.
`InvalidSpanID` means the edge has no provenance. Zero refers to the first
span. Matching compares all edge fields and removes one matching edge.
An overlay keeps the old snapshot readable. Building an overlay does not
rewrite the base file or replicate changes to other machines.

Use `reader := graph.NewDistanceReader(view)` for a local graph. For remote
shards, use `reader := traversal.DistanceReader()` on a
`*graph.DistributedTraversal`. Both read one immutable generation. The
session borrows the reader. Detach it with `db.BindGraph(nil)` or close
the session before closing the reader and its underlying view or streams.

The heap reader reserves a visited bitmap and space for up to 1,024
queued vertices. Its queue grows with the traversal and is reused on the
next call. Call `UseFile` before the first traversal to reserve the full
queue and bitmap in a mapped file instead.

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
| `graph_distance(src, dst)` | Minimum outgoing hops, zero for an existing node to itself, NULL if absent or unreachable |
| `graph_reachable(src, dst)` | True when a directed path exists, false for absent nodes |

IDs are zero-based unsigned 32-bit ordinals. NULL inputs produce NULL.
An ID outside that range is an error, not NULL.
Each call searches independently. Embedded queries can use columns as
arguments, for example `SELECT graph_distance(src, dst) FROM routes`.

The local reader walks adjacency directly. The distributed reader fetches
pages from the owning shards. To put the queue and visited bitmap on disk,
call `reader.UseFile(dir)` before the first traversal. Choose a disk-backed
directory with four bytes per node plus one bit per node rounded to 64 bits.
Leave additional RAM for page buffers and the OS page cache. A reader
serializes searches sharing its workspace. Use separate readers for parallelism.

For a checked-out Go SQL connection use `driver.BindGraph(conn, reader)`.
For PostgreSQL clients, configure `pgwire.Options.GraphForSession` on an
embedded server or `gateway.PostgreSQLBackend.GraphForSession` on the
cluster gateway. Return nil for identities without graph access. The gateway
supports standalone graph SELECTs. It does not distribute graph expressions
inside scans of replicated SQL tables. A reader installed through
`GraphForSession` keeps its own generation outside SQL transactions.
Use a [live session graph](#read-live-replicated-edges) to follow commits.
