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
shortest paths, all three PageRank variants, signed and unsigned components,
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
| `PageRank` | Global scores indexed by node ID, including the result vector | 16 |
| `PPRInto` | Fixed-point personalized scores in descending order | 20 |
| `WeaklyConnectedComponentsInto` | Components ordered by smallest member | 8 |
| `StronglyConnectedComponentsInto` | Components in reverse topological order | 24 |

Paths use the [local tie rules](../../graph/analyzer.go). The weighted path
requests edge metadata from each shard. Use the same protocol version on
both ends. Set a positive `PPRConfig.TopK` to limit the number of scores.
Use `scratch.LastStats()` to inspect PageRank pushes and residual mass.

For a whole-graph ranking, call `scores, stats, err := d.PageRank(ctx, graph.PageRankConfig{}, scratch)`.
The defaults are 0.85 damping, an L1 tolerance of 1e-10 and at most 100
iterations. Each iteration distributes mass across matching outgoing
edges. Parallel edges count separately. Teleportation and mass from
nodes with no matching edges are uniform. Check `stats.Converged` and
`stats.Delta` before using a result at the iteration limit. Copy the
scores if you need them after reusing scratch or closing its workspace.

Local analyzers support the same call on sealed readers, memory readers,
overlays and handles. They scan live edges directly under a single pin.
Distributed ranking uses one page and two score vectors. It counts and
replays rows that span multiple pages. On high-degree graphs, set
`scratch.BulkPages = true` **after upgrading every shard**. This raises
the payload budget from 1,024 to 16,384 words. Each connection retains
a larger frame after first use. Call `scratch.ReservePages()` before
timing random access if you want to provision all 64 slots up front
(about 4 MiB in bulk mode). Dense personalized ranking may also copy
one page during degree lookups. `scratch.ReleasePages()` releases these
scratch buffers while preserving node arrays and the global scores.

For dense scans across a network, set `scratch.ScanPages = true` only
after upgrading every peer to support `ReadScanEdges`. This takes precedence
over `BulkPages`. The coordinator can request 65,536 words at once. The
server uses LZ4 when compression shrinks a large response. Each worker
uses up to 16 scan slots, keeping the reserved page payload near 4 MiB.
A sequential PageRank pass needs only one slot. Each connection retains
a frame of about 258 KiB at each end, plus server-side response IDs and
a compressor. Call `ReleasePages` when switching page sizes to drop old
scratch buffers. For sparse or random queries, benchmark the smaller
frames first. Fewer slots can increase cache misses.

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
it in full. Both personalized variants reuse cached pages between degree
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

For workers dedicated to global PageRank, `graph.NewPageRankWorkspace(dir, nodes)`
reserves just `16*n` bytes on disk. Pass `&work.Analysis` to `PageRank`.
To keep only the highest scores after closing the mapping, call
`graph.TopPageRankInto(ctx, scores, k, dst)` first. It uses the appended
output as a heap of at most `k` entries. Scores sort highest first with
lower node IDs first on ties.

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

### Benchmark shortest paths and global PageRank across processes

[Run the cluster benchmark](../../scripts/bench/run-graph-cluster.sh) on
a Linux Docker engine with cgroup v2. Each of four shard containers and
one coordinator gets its own memory limit with swap disabled. The script
builds one disk partition at a time to limit write pressure, then serves
all four over an isolated TCP network on the same host.

```sh
# About 2 GiB of disk, 128 MiB per process container.
scripts/bench/run-graph-cluster.sh
# Compare with the previous 16,384-word bulk frames.
GRAPH_PAGE_MODE=bulk scripts/bench/run-graph-cluster.sh
# Allow at least 67 GiB of free disk in Docker.
GRAPH_MEMORY=1g VIBEDB_CLUSTER_NODES=2162688 scripts/bench/run-graph-cluster.sh
```

The [fixture](../../graph/cluster_bench_test.go) has 1,024 directed edges
per vertex, including higher-cost parallel edges to even targets. Disk
size includes both directions and the index. Each timed query checks
its result and contacts all four shards. The ring has a known shortest
path cost and two distinct PageRank scores that converge in two passes.
Use the reported request counts alongside timings, which depend on disk
cache and network speed. Allocation counts exclude setup and warmup.
Server counters cover the whole process after its first request.
The script defaults to scan pages. Compare `response-bytes/op` and
`requests/op` alongside elapsed time. The coordinator reports total
allocations, GC cycles, thread count changes and nonzero allocation size
classes over the measurement interval. Process counters include runtime
work. Use an allocation profile to attribute events to call sites.
`BenchmarkDenseTCP` compares both modes on the same four local files.

## Check the implementation

The [end-to-end test](../../corpus/facade_test.go) builds a corpus and swaps
generations. See [snapshot lifetime](../../corpus/snapshot.go),
[search methods](../../corpus/search.go) and [graph types](../../graph/graph.go).
The Go graph API is separate from SQL. The SQL parser recognizes
`CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH`, but execution rejects them.
