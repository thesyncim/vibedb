# Search a corpus and follow graph edges

[Documentation](../README.md) / [APIs](README.md)

Suppose a search returns a document and you want to show the documents it
cites. A refresh between those steps could change the meaning of a node
number. Use one `corpus.Snapshot` for both steps.

## Build and publish

1. Create a [builder](../../corpus/builder.go) with `corpus.NewBuilder`.
   Add documents with `Add` or `AddBatch`. Keep your application’s mapping
   between document IDs and graph nodes with the generation.
2. Attach a `graph.Reader` with `SetGraph` and call `Build`. If you abandon
   the build, call `Discard` to release resources.
3. Start with `corpus.NewEngine`. For a refresh, build the next snapshot
   separately and call `Engine.Publish`. Existing readers can finish on the
   previous snapshot.

## Keep the snapshot until traversal finishes

```go
func search(engine *corpus.Engine, q *corpus.Query,
	visit func([]corpus.SearchResult, graph.Analyzer) error) error {
	snapshot, err := engine.Acquire()
	if err != nil {
		return err
	}
	defer snapshot.Release()

	hits, err := snapshot.Search(q)
	if err != nil {
		return err
	}
	return visit(hits, snapshot.Graph())
}
```

Use the analyzer inside the callback. A `graph.NodeID` is a zero-based
ordinal within a generation. Rebuild filters from document IDs with
`NewFilterSetForDocIDs` when you switch generations.

- **No edges returned?** An empty edge mask matches nothing. Pass
  `graph.AllEdgeTypesMask()` to include every type.
- **Repeated queries?** `Search` returns an owned slice. `SearchInto` reuses
  scratch storage. Copy results you need before reusing the scratch.
  Give each concurrent worker its own search and traversal buffers.
- **Unexpected traversal order?** Incoming edges can change order when an
  overlay is compacted. See the [algorithm contracts](../../graph/analyzer.go)
  before relying on tie order.

## Traverse a graph split across machines

Use `graph.DistributedTraversal` for breadth-first search, shortest paths,
personalized PageRank, and weak or strong components. Shards filter and
page through adjacency rows. The coordinator runs the algorithm and
keeps up to 64 pages per analysis worker. It requests pages sequentially,
so network latency matters when the working set exceeds the cache.

1. Choose one immutable generation. Divide its global node IDs into contiguous
   ranges. On each owner, call `graph.NewTraversalShard(source, start, end)`.
   The source can expose only the owned rows. Include incoming and outgoing
   edges that cross the boundary, with global IDs in both directions.
2. Serve each shard with `shard.ServeTraversal(conn)` on a dedicated,
   authenticated stream. Close the connection when the method returns.
   The application supplies authentication, connection deadlines and routing.
3. Build a `graph.TraversalRoute` for each range in ascending order. Use
   `graph.NewTraversalClient(conn)` for a remote owner or the shard itself
   for a local owner. Publish all routes together when changing generations.

```go
walk, err := graph.NewDistributedTraversal(generation, nodes, routes)
if err != nil {
    return err
}
var scratch graph.DistributedScratch
var dst []graph.NodeID
for _, seeds := range queries {
    dst, err = walk.TraverseTypedInto(ctx, seeds, 3, graph.DirOut,
        graph.EdgeFilter{MinConfidence: 100}, &scratch, dst[:0])
    if err != nil {
        return err
    }
    visit(dst) // copy any IDs you need after the next walk
}
```

Reuse the traversal across queries and give each worker its own scratch.
The coordinator uses one visited bit per node and pages through high-degree
rows. Cancellation takes effect between pages. Set a deadline to interrupt
a blocked read. On a stream failure, discard the connection and client.
The walk returns the original output prefix and an error.

### Choose an algorithm

Pass a separate `graph.AnalysisScratch` per concurrent worker. Its zero value
grows to fit the largest operation. Reuse output slices across calls. The
table gives the size of the main working arrays per node, excluding outputs,
page buffers and transport storage.

| Method | Result | Bytes per node |
| --- | --- | ---: |
| `TraverseTypedInto` | BFS order, using `DistributedScratch` | 1 bit |
| `ShortestPathInto` | Fewest hops with a nil weight | 12 |
| `ShortestPathInto` | Minimum cost with a pure edge weight function | 24 |
| `PPRInto` | Fixed-point personalized scores in descending order | 20 |
| `WeaklyConnectedComponentsInto` | Components ordered by smallest member | 12 |
| `StronglyConnectedComponentsInto` | Components in reverse topological order | 28 |

Paths use the [local tie rules](../../graph/analyzer.go). The weighted path
requests edge metadata from each shard. Use the same protocol version on
both ends. Set a positive `PPRConfig.TopK` to limit the number of scores.
Use `scratch.LastStats()` to inspect PageRank pushes and residual mass.

### Work with graphs larger than RAM

Open an immutable image with `graph.OpenVGraph(path)`. Use
`graph.NewReaderTraversalShard(reader, start, end)` to serve an interval
directly from the mapping. Each owner needs access to the complete image.
Keep it open and immutable while serving. By contrast, `NewTraversalShard`
can read a partition alone and copies its rows into memory.

On supported Unix systems, opening a mapped graph with edges and more
than 1,048,576 nodes needs eight temporary disk bytes per node for mirror
validation. Set `TMPDIR` to a disk-backed directory with enough free space.
Byte-slice readers and systems without this mapping support use heap memory
for validation.

Use a file workspace to put the coordinator arrays and node outputs on disk.
The example uses a previously constructed traversal and consumes the result
before releasing the mapping.

```go
work, err := graph.NewFileWorkspace(dir, nodes)
if err != nil {
    return err
}
defer work.Close()
members, offsets, err := walk.StronglyConnectedComponentsInto(
    ctx, graph.EdgeFilter{}, &work.Analysis, work.Nodes, work.Offsets)
if err != nil {
    return err
}
for i := 1; i < len(offsets); i++ {
    visit(members[offsets[i-1]:offsets[i]])
}
```

Budget `36*n + 8*ceil(n/64) + 4` bytes of temporary disk space per worker
for `n` nodes. Creation writes the file before mapping it. Use a disk-backed
directory and a 64-bit process for large images. The OS controls resident
pages. Random walks can cause disk reads under pressure. The workspace is
temporary and holds no durable graph data. Do not copy it or retain slices
after closing it. Unsupported systems return `errors.ErrUnsupported`.

See the [multi-shard tests](../../graph/distributed_test.go) and
[TCP and mapped examples](../../graph/analysis_test.go).

## Check the implementation

The [end-to-end test](../../corpus/facade_test.go) builds a corpus and swaps
generations. See [snapshot lifetime](../../corpus/snapshot.go),
[search methods](../../corpus/search.go) and [graph types](../../graph/graph.go).
The Go graph API is separate from SQL. The SQL parser recognizes
`CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH`, but execution rejects them.
