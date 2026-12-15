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

Use `graph.DistributedTraversal` to run the same graph reads and algorithms
in process or across machines. Remote methods accept a context and return
errors so a failed read cannot look like an empty result. The coordinator
requests one page at a time and caches up to 64 pages per analysis worker.
Network latency matters when a query repeatedly evicts pages.

1. Choose one immutable generation and split its global node IDs into
   contiguous ranges. For all operations, give every owner a complete
   analyzer for that generation and call
   `graph.NewViewTraversalShard(view, start, end)`. Keep it open until
   serving stops. A sealed reader serves rows directly. Other views copy
   the owned adjacency rows and borrow metadata from the view.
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

### Read nodes, edges and provenance

Use `graph.ReadScratch` for `NodeMeta`, `OutEdgesInto`, `InEdgesInto`,
`HyperByContextInto`, `ColdRecordInto`, `ForEachOutWithPayload` and
`ForEachInWithPayload`. Payload bytes are borrowed only during the callback.
Use separate scratch for nested calls. An error on a later page cannot undo
callbacks that already ran.

`Generation()` and `NodeCount()` come from the routing table. The first
shard answers generation-wide `EdgeCount`, `LookupByHash`, `Span` and
`PayloadWidth` requests. Each complete view must agree on node ordinals,
provenance IDs, edge order and payload widths. Upgrade both ends of a
connection before using metadata operations.

If a partition only exposes adjacency, use `NewTraversalShard`. Supply both
incoming and outgoing edges with global target IDs. That constructor copies
the rows without retaining their source. It supports edge reads, BFS,
shortest paths, both PageRank variants, signed and unsigned components,
and typed walks without active span filters. Reads that require missing
metadata return `graph.ErrMissingView`. The stream remains usable.

### Choose an algorithm

Use `graph.AnalysisScratch` for paths, dense PageRank and unsigned components. Its zero value
grows to fit the largest operation. Reuse output slices across calls. The
table gives the size of the main working arrays per node, excluding outputs,
page buffers and transport storage.

| Method | Result | Bytes per node |
| --- | --- | ---: |
| `TraverseTypedInto` | BFS order, using `DistributedScratch` | 1 bit |
| `ShortestPathInto` | Fewest hops with a nil weight | 8 |
| `ShortestPathInto` | Minimum cost with a pure edge weight function | 24 |
| `PPRInto` | Fixed-point personalized scores in descending order | 20 |
| `WeaklyConnectedComponentsInto` | Components ordered by smallest member | 8 |
| `StronglyConnectedComponentsInto` | Components in reverse topological order | 24 |

Paths use the [local tie rules](../../graph/analyzer.go). The weighted path
requests edge metadata from each shard. Use the same protocol version on
both ends. Set a positive `PPRConfig.TopK` to limit the number of scores.
Use `scratch.LastStats()` to inspect PageRank pushes and residual mass.

The following operations accept the same per-worker scratch types as the
local analyzer. Reuse them to retain buffers between calls.

| Method | Scratch | Behavior |
| --- | --- | --- |
| `SubtreeContains` | `ReadScratch` | Ask the root owner, including overlay attachments |
| `SubtreeUnionIntersectInto` | `IntersectScratch` | Deduplicate neighbors, then test direct and optional one-hop membership |
| `PushPPRInto` | `PushPPRScratch` | Sparse PageRank with type weights, hub substitution and degree limits |
| `TypedWalkInto` | `WalkScratch` | Apply DFA transitions, provenance filters and visit limits in local order |
| `SignedComponentsInto` | `SignedScratch` | Classify conflicts and contradictions within a supplied node set |

Sparse PageRank makes two passes over a high-degree row to avoid storing
it in full. Both PageRank variants reuse cached pages between degree
counting and score distribution. A worker can retain more pages within
the same 64-page limit. Evicted pages are fetched again, and each new
query starts with an empty cache.

Walk storage grows with visited states. Signed decomposition
retains the supplied nodes and matching negative edges. Use fixed capacity
to reject an oversized signed query. See the [parity tests](../../graph/paged_test.go)
and [direct and TCP benchmarks](../../graph/paged_bench_test.go).

### Work with graphs larger than RAM

Open an immutable image with `graph.OpenVGraph(path)`. Use
`graph.NewReaderTraversalShard(reader, start, end)` to serve an interval
directly from the mapping. Each owner needs access to the complete image.
Keep it open and immutable while serving.

For adjacency-only queries, each owner can instead build its own partition
from a `TraversalSource` that supplies just its rows. Use
`graph.NewTraversalShard` to copy those rows into RAM or
`graph.NewFileTraversalShard(ctx, dir, source, start, end)` to stream them
to a temporary file and map it read-only. The latter needs space for the
largest row plus fixed write buffers in memory. Reserve 16 bytes on disk
per stored edge record, counting both directions, plus 16 bytes per owned
node and 8 bytes per shard. Keep global node IDs in both directions.

The source must stay immutable during construction and can close afterward.
Call `shard.Close()` when finished. The file is unlinked at creation and
cannot serve as a durable copy. Keep the original data for rebuilding.
Mapped shards require a supported Unix system and use the same TCP
protocol and metadata restrictions as the in-memory adjacency copy.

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

Budget `32*n + 8*ceil(n/64) + 4` bytes of temporary disk space per worker
for `n` nodes. Creation writes the file before mapping it. Use a disk-backed
directory and a 64-bit process for large images. The OS controls resident
pages. Random walks can cause disk reads under pressure. The workspace is
temporary and holds no durable graph data. Use `&work.Intersection` for
subtree intersection. It shares the BFS bitmap and analysis arrays, so run
one query at a time per workspace. Do not copy it or retain slices
after closing it. Unsupported systems return `errors.ErrUnsupported`.

See the [multi-shard tests](../../graph/distributed_test.go) and
[TCP and mapped examples](../../graph/analysis_test.go).

### Benchmark under a memory limit

Run [the Docker benchmark](../../scripts/bench/run-graph-memory.sh) from
the repository root with a local Linux Docker engine and disk-backed
container storage. Four shards and the coordinator share a single memory
limit with swap disabled. The default uses about 1 GiB of disk and a
128 MiB memory limit.

```sh
scripts/bench/run-graph-memory.sh
# Allow at least 67 GiB of free disk before this larger run.
GRAPH_MEMORY=1g VIBEDB_DISK_GRAPH_NODES=2162688 scripts/bench/run-graph-memory.sh
```

The [fixture](../../graph/shard_file_bench_test.go) connects each node to
its next 1,024 neighbors on a ring. The graph size includes both directions
and the index. The timed scan reads outgoing edges over loopback TCP,
computes weak components and verifies the returned membership. It primes
one page per connection before timing. Build time is reported separately.
Check `memory.max`, `memory.swap.max`, `memory.peak` and `memory.events` on
cgroup v2. A memory peak near the cap includes the kernel's file cache.
Use `BenchmarkFileShardBuild` for construction allocations and the
`tcpDiskShard` cases of `BenchmarkGraphAnalysis` for other algorithms.

## Check the implementation

The [end-to-end test](../../corpus/facade_test.go) builds a corpus and swaps
generations. See [snapshot lifetime](../../corpus/snapshot.go),
[search methods](../../corpus/search.go) and [graph types](../../graph/graph.go).
The Go graph API is separate from SQL. The SQL parser recognizes
`CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH`, but execution rejects them.
