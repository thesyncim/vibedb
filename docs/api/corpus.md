# Search a corpus and follow graph edges

[Documentation](../README.md) / [APIs](README.md)

Imagine a search for a court ruling. The results page also lists the
decisions that each ruling cites. Between the search and the click, a
refresh could assign the same graph node number to a different ruling.

Keep one `corpus.Snapshot` open across search and traversal. If your
vertices and edges already live in SQL tables and you need the latest
commits, use a [temporary property graph](sql-graph.md#query-a-graph-over-tables)
instead.

| Task | Where to start |
| --- | --- |
| See search, traversal and a publish in one program | [A complete example](#a-complete-example) |
| Publish new data while readers use the old version | [Build and publish](#build-and-publish) |
| Route graph requests to several owners | [Distributed traversal](#traverse-a-graph-split-across-machines) |
| Estimate the working memory for a path or ranking | [Algorithm costs](#choose-an-algorithm) |
| Store edges and work arrays on disk | [Graphs larger than RAM](#work-with-graphs-larger-than-ram) |

## A complete example

This program indexes three rulings, searches them, and follows their
citations while a writer publishes a new generation. Save it as
`main.go` in an empty directory and run it from the root of a VibeDB
checkout with `GOEXPERIMENT=simd go run /path/to/main.go`.

```go
// Search three rulings, follow their citations, then publish a new
// generation while a reader still holds the old one.
package main

import (
	"fmt"
	"log"

	"github.com/thesyncim/vibedb/corpus"
	"github.com/thesyncim/vibedb/graph"
)

type ruling struct {
	id    uint64
	text  string
	cites []uint64
}

// build makes one generation: a text index over the rulings and a graph
// with one node per ruling and one edge per citation. It returns the
// snapshot and that generation's document-to-node mapping.
func build(generation uint64, rulings []ruling) (*corpus.Snapshot, map[uint64]graph.NodeID, error) {
	gb := graph.NewMemoryBuilder(generation)
	node := make(map[uint64]graph.NodeID, len(rulings))
	for _, r := range rulings {
		n, err := gb.AddNode(graph.NodeMeta{KeyHash: r.id, Kind: 1, ToDay: graph.UnknownDay})
		if err != nil {
			return nil, nil, err
		}
		node[r.id] = n
	}
	for _, r := range rulings {
		for _, cited := range r.cites {
			edge := graph.Edge{Target: node[cited], Span: graph.InvalidSpanID, Type: 1, Confidence: 255}
			if err := gb.AddEdge(node[r.id], edge); err != nil {
				return nil, nil, err
			}
		}
	}
	reader, err := gb.Build()
	if err != nil {
		return nil, nil, err
	}

	b, err := corpus.NewBuilder(corpus.BuildOptions{Generation: generation, Text: &corpus.TextOptions{}})
	if err != nil {
		return nil, nil, err
	}
	for _, r := range rulings {
		if err := b.Add(corpus.Document{ID: r.id, Text: r.text}); err != nil {
			return nil, nil, err
		}
	}
	if err := b.SetGraph(reader); err != nil {
		return nil, nil, err
	}
	snapshot, err := b.Build()
	return snapshot, node, err
}

func main() {
	rulings := []ruling{
		{id: 9001, text: "tenant eviction notice period", cites: []uint64{9002, 9003}},
		{id: 9002, text: "notice period for commercial leases"},
		{id: 9003, text: "eviction during winter months", cites: []uint64{9002}},
	}
	first, nodes5, err := build(5, rulings)
	if err != nil {
		log.Fatal(err)
	}
	engine, err := corpus.NewEngine(first, corpus.EngineOptions{})
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()

	// A reader pins generation 5 for its search and its traversal.
	s, err := engine.Acquire()
	if err != nil {
		log.Fatal(err)
	}
	hits, err := s.Search(&corpus.Query{Text: "eviction", TopK: 10})
	if err != nil {
		log.Fatal(err)
	}

	// Meanwhile a writer publishes generation 6 with one more ruling.
	// Its node numbers are a separate mapping.
	next, _, err := build(6, append([]ruling{{id: 9000, text: "eviction appeal"}}, rulings...))
	if err != nil {
		log.Fatal(err)
	}
	if err := engine.Publish(next); err != nil {
		log.Fatal(err)
	}
	live, _ := engine.Generation()
	fmt.Printf("engine serves generation %d, reader still holds generation %d\n", live, s.Generation())

	// The held snapshot still answers with generation 5's graph.
	docFor := make(map[graph.NodeID]uint64, len(nodes5))
	for doc, n := range nodes5 {
		docFor[n] = doc
	}
	view := s.Graph()
	var edges []graph.Edge
	for _, hit := range hits {
		edges = view.OutEdgesInto(nodes5[hit.DocID], graph.EdgeFilter{}, edges[:0])
		fmt.Printf("ruling %d cites", hit.DocID)
		for _, e := range edges {
			fmt.Printf(" %d", docFor[e.Target])
		}
		fmt.Println()
	}
	s.Release()

	// A stale generation is refused and stays owned by the caller.
	stale, _, err := build(6, rulings)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("publish generation 6 again:", engine.Publish(stale))
	if err := stale.Close(); err != nil {
		log.Fatal(err)
	}
}
```

```text
engine serves generation 6, reader still holds generation 5
ruling 9001 cites 9002 9003
ruling 9003 cites 9002
publish generation 6 again: corpus: generation must strictly advance: next generation 6 <= current 6
```

The reader took its snapshot before the publish, so its hits and its
node numbers both belong to generation 5. The last line is
`ErrStaleGeneration`: the engine did not take the candidate, so the
program closes it itself.

## Build and publish

A generation number connects the search data, the graph and your mapping
from document IDs to node numbers. For example, document 9001 might be
node 17 in generation 5 and node 23 in generation 6. Keep both mappings
until the last reader of generation 5 finishes.

1. Create a [builder](../../corpus/builder.go) with `corpus.NewBuilder`.
   Add documents with `Add` or `AddBatch`. Store the mapping for that
   generation before making the snapshot visible.
2. Attach a `graph.Reader` from the same generation with `SetGraph`.
   Call `Build`. If you abandon the builder, call `Discard`.
3. Give the first snapshot to `corpus.NewEngine`. Build subsequent
   snapshots separately and call `Engine.Publish` with a strictly higher
   generation. A stale number returns `ErrStaleGeneration`.

Successful publication transfers ownership to the engine. If it fails,
you still own the candidate snapshot and must close it or retry.
Previously acquired snapshots remain valid. The engine retires each one
after its final release. Use `EngineOptions.OnReleaseError` to observe
cleanup failures independently of publication.

## Keep the snapshot until traversal finishes

This function looks up each hit in your generation-specific mapping.
It follows outgoing edges and passes the cited node IDs to `visit`.
The example assumes every outgoing edge represents a citation.

```go
func citations(engine *corpus.Engine, q *corpus.Query,
	nodeFor func(uint64, uint64) (graph.NodeID, bool),
	visit func(uint64, graph.NodeID) error) error {
	s, err := engine.Acquire()
	if err != nil {
		return err
	}
	defer s.Release()

	hits, err := s.Search(q)
	if err != nil {
		return err
	}
	view := s.Graph()
	var edges []graph.Edge
	for _, hit := range hits {
		src, ok := nodeFor(s.Generation(), hit.DocID)
		if !ok {
			return fmt.Errorf("no node for document %d", hit.DocID)
		}
		edges = view.OutEdgesInto(src, graph.EdgeFilter{}, edges[:0])
		for _, edge := range edges {
			if err := visit(hit.DocID, edge.Target); err != nil {
				return err
			}
		}
	}
	return nil
}
```

A `graph.NodeID` is a zero-based ordinal. Save the generation alongside
any node IDs you keep. Rebuild filters from document IDs with
`NewFilterSetForDocIDs` when you move to another generation.

| Symptom | Check |
| --- | --- |
| No edges | Without an attached graph, `Graph()` returns an empty reader. A zero `graph.EdgeFilter{}` includes every edge. Methods taking a type mask require `graph.AllEdgeTypesMask()` to include all types. |
| Results change after another query | `Search` returns an owned slice. `SearchInto` reuses working memory. Copy its results before reuse and give each worker separate buffers. |
| Incoming edges change order | Compacting an overlay can reorder them. Check the [algorithm contracts](../../graph/analyzer.go) before relying on tie order. |

## Traverse a graph split across machines

Use `graph.DistributedTraversal` when the edges belong to several
machines. A route maps a contiguous interval of global node IDs to a
local shard or a client connection. A remote read returns an error on
failure so a missing owner cannot silently turn into an empty row.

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

Start with the per-node cost below. For example, global PageRank on
100 million nodes needs 1.6 billion bytes for its two score vectors.
Also budget for page buffers, transport and any output you copy.

Give each worker a zero-value `graph.AnalysisScratch` for shortest
paths, dense PageRank and unsigned components. It grows to fit the
largest request. Reuse output slices across calls. Only global PageRank
includes output storage in this table.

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
After `PPRInto`, call `scratch.LastStats()` to inspect that run's pushes
and residual mass. A whole-graph `PageRank` returns its own statistics.

For a whole-graph ranking, call `scores, stats, err := d.PageRank(ctx, graph.PageRankConfig{}, scratch)`.
The defaults are 0.85 damping, an L1 tolerance of 1e-10 and at most 100
iterations. Each iteration distributes mass across matching outgoing
edges. Parallel edges count separately. Teleportation and mass from
nodes with no matching edges are uniform. Check `stats.Converged` and
`stats.Delta` before using a result at the iteration limit. Copy the
scores if you need them after reusing scratch or closing its workspace.

### Choose a network page size

Upgrade every shard first. Larger pages can reduce round trips but
require more memory per connection.

| Access pattern | Setting | Words per page | Slots per worker |
| --- | --- | ---: | ---: |
| Random lookups or sparse walks | Default | 1,024 | 64 |
| High-degree rows | `scratch.BulkPages = true` | 16,384 | 64 |
| Sequential scans | `scratch.ScanPages = true` | 65,536 | 16 |

Scan mode takes precedence and requires `ReadScanEdges` support. It
uses LZ4 when compression saves space. Allow about 258 KiB at each
end of each connection plus server IDs and a compressor.

A sequential PageRank pass can use one slot. `scratch.ReservePages()`
allocates the entire cache, about 4 MiB in bulk or scan mode.
`scratch.ReleasePages()` drops the cache but keeps node arrays and
scores. Connections retain their frames.

### Reuse workspaces across queries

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

There are two separate decisions. Choose where the shards read their
edges, then choose where the coordinator keeps its work arrays.

| Data available at each owner | Constructor | Storage |
| --- | --- | --- |
| Complete immutable image | `graph.OpenVGraph(path)` then `graph.NewReaderTraversalShard(reader, start, end)` | Map the image and keep it open while serving |
| Only this owner’s rows | `graph.NewTraversalShard` | Copy adjacency into RAM |
| Only this owner’s rows, too large for RAM | `graph.NewFileTraversalShard(ctx, dir, source, start, end)` | Stream adjacency to a temporary file and map it read-only |

For either adjacency-only option, supply a `TraversalSource` with both
directions in global node IDs. The file builder needs room in RAM for
the largest row and fixed write buffers. On disk, reserve 16 bytes per
edge record, 16 bytes per owned node and 8 bytes per shard. Count each
directed edge twice across the cluster, once in each direction.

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

Run from the repository root with Linux Docker, cgroup v2 and
disk-backed storage. The [single-container test](../../scripts/bench/run-graph-memory.sh)
puts four shards and a coordinator under one 128 MiB memory limit with
swap disabled. Reserve about 1 GiB of disk.

```sh
scripts/bench/run-graph-memory.sh
```

The [fixture](../../graph/shard_file_bench_test.go) connects each node to
its next 1,024 neighbors. The test scans outgoing edges over TCP and
verifies weak components. Check `memory.max`, `memory.swap.max`,
`memory.peak` and `memory.events`. Peak memory includes the file cache.

### Benchmark shortest paths and global PageRank across processes

The [cluster script](../../scripts/bench/run-graph-cluster.sh) gives each
of five containers its own 128 MiB limit on one host. Reserve about 2 GiB
of disk. Each run checks the [known shortest path and two PageRank scores](../../graph/cluster_bench_test.go)
and contacts all four shards.

```sh
scripts/bench/run-graph-cluster.sh
GRAPH_PAGE_MODE=bulk scripts/bench/run-graph-cluster.sh
```

Compare `requests/op`, `response-bytes/op` and elapsed time. The default
uses scan pages. Allocation counts exclude setup and warmup. Server
counters include runtime work after the first request.

For a larger run, reserve **at least 67 GiB of free disk** in Docker
before running either command.

```sh
GRAPH_MEMORY=1g VIBEDB_DISK_GRAPH_NODES=2162688 scripts/bench/run-graph-memory.sh
GRAPH_MEMORY=1g VIBEDB_CLUSTER_NODES=2162688 scripts/bench/run-graph-cluster.sh
```

## Check the implementation

The [end-to-end test](../../corpus/facade_test.go) builds a corpus and swaps
generations. See [snapshot lifetime](../../corpus/snapshot.go),
[search methods](../../corpus/search.go) and [graph types](../../graph/graph.go).
For mutable tables use [`CREATE PROPERTY GRAPH`](sql-graph.md#query-a-graph-over-tables) (or `CREATE TEMP PROPERTY GRAPH` for a session-local binding).
For a fixed generation, [bind a distance reader](sql-graph.md#query-a-sealed-graph)
to run SQL over the same graph. Labels, multiple element tables, vertex filters, `VALID FROM` and `WITH` options remain unsupported.
