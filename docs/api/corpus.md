# Search a corpus and follow graph edges

[Documentation](../README.md) / [APIs](README.md)

A `corpus.Snapshot` pins a single immutable generation across both full-text search and graph traversal, ensuring that document-to-node ID mappings stay consistent even while a writer publishes newer generations concurrently. When vertices and edges already reside in SQL tables and queries must observe the latest commits, use a [temporary property graph](sql-graph.md#query-a-graph-over-tables) instead.

| Task | Where to start |
| --- | --- |
| See search, traversal and a publish in one program | [A complete example](#a-complete-example) |
| Publish new data while readers use the old version | [Build and publish](#build-and-publish) |
| Route graph requests to several owners | [Distributed traversal](#traverse-a-graph-split-across-machines) |
| Estimate the working memory for a path or ranking | [Algorithm costs](#choose-an-algorithm) |
| Store edges and work arrays on disk | [Graphs larger than RAM](#work-with-graphs-larger-than-ram) |

## A complete example

The program below builds generation 5 with three documents and directed edges between them, acquires a reader snapshot, searches the text index, and traverses outgoing edges while a writer concurrently publishes generation 6. It also attempts to republish generation 6 to demonstrate `ErrStaleGeneration` ownership rules. Save it as `main.go` in an empty directory and run it from the root of a VibeDB checkout with `GOEXPERIMENT=simd go run /path/to/main.go`.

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

Because the reader acquired its snapshot prior to publication, both its search hits and its node ordinals belong to generation 5. On the final line, `Engine.Publish` rejects the duplicate generation with `ErrStaleGeneration`; ownership stays with the caller, which closes `stale` directly.

## Build and publish

A generation number binds the text index, the graph view, and the application's mapping from document IDs to node ordinals. Because the same document ID can map to a different node ordinal in a subsequent generation, keep each generation's mapping alive until the last reader holding that generation calls `Release`.

1. Create a [builder](https://github.com/thesyncim/vibedb-corpus/blob/main/builder.go) with `corpus.NewBuilder`, insert documents via `Add` or `AddBatch`, and persist the generation's document-to-node mapping before exposing the snapshot.
2. Attach a `graph.Reader` built for the same generation using `SetGraph`, then call `Build` (or `Discard` if abandoning construction).
3. Pass the initial snapshot to `corpus.NewEngine`. For updates, build each successor snapshot independently and publish it with `Engine.Publish` using a strictly higher generation number; non-increasing generations return `ErrStaleGeneration`.

When `Publish` succeeds, ownership transfers to the engine; when it fails, the caller retains ownership of the candidate snapshot and must close it or retry. Previously acquired snapshots remain valid until their final `Release`, at which point the engine retires them. Set `EngineOptions.OnReleaseError` to observe asynchronous cleanup errors independently of publication.

## Keep the snapshot until traversal finishes

The helper below resolves each search hit through the caller's generation-specific mapping, iterates outgoing edges, and passes each target node ID to `visit`:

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

Because `graph.NodeID` is a zero-based ordinal, always store the generation alongside any retained node IDs and rebuild filter sets from document IDs via `NewFilterSetForDocIDs` when advancing to a newer generation.

| Symptom | Check |
| --- | --- |
| No edges | Without an attached graph, `Graph()` returns an empty reader. A zero `graph.EdgeFilter{}` includes every edge. Methods taking a type mask require `graph.AllEdgeTypesMask()` to include all types. |
| Results change after another query | `Search` returns an owned slice. `SearchInto` reuses working memory. Copy its results before reuse and give each worker separate buffers. |
| Incoming edges change order | Compacting an overlay can reorder them. Check the [algorithm contracts](https://github.com/thesyncim/vibegraph/blob/main/graph/analyzer.go) before relying on tie order. |

## Traverse a graph split across machines

Use `graph.DistributedTraversal` when a graph's edges are partitioned across multiple processes or hosts. Each route maps a contiguous interval of global node IDs to either a local shard or a remote client connection. Remote read failures propagate as errors rather than silently turning missing partitions into empty adjacency lists.

1. Pick a single immutable generation and partition its global node IDs into contiguous intervals. For full operation support, give every owner a complete analyzer view for that generation via `graph.NewViewTraversalShard(view, start, end)` and keep the view open while serving. Sealed readers serve rows directly; other views copy owned adjacency rows and borrow metadata from the view.
2. Serve each shard with `shard.ServeTraversal(conn)` over a dedicated, authenticated stream, closing the connection when `ServeTraversal` returns. Authentication, deadlines, and route discovery are supplied by the application.
3. Construct one `graph.TraversalRoute` per range in ascending order—wrapping remote owners with `graph.NewTraversalClient(conn)` and passing local shards directly—and publish the complete route table together whenever switching generations.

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

A single `DistributedTraversal` can be shared across queries as long as each worker uses its own scratch buffer. The coordinator tracks visited state with one bit per node and fetches high-degree rows in pages. Context cancellation takes effect between pages; set connection deadlines to interrupt blocked reads. If a stream fails, discard the connection and client—the call returns the original output prefix alongside the error.

### Read nodes, edges and provenance

Pass a `graph.ReadScratch` to `NodeMeta`, `OutEdgesInto`, `InEdgesInto`, `HyperByContextInto`, `ColdRecordInto`, `ForEachOutWithPayload`, and `ForEachInWithPayload`. Payload slices are borrowed only for the duration of the callback, and nested calls require separate scratch buffers. An error on a later page cannot undo callbacks that have already executed.

`Generation()` and `NodeCount()` are answered from the routing table, while the first shard answers generation-wide `EdgeCount`, `LookupByHash`, `Span`, and `PayloadWidth` calls. Every complete view must agree on node ordinals, provenance IDs, edge order, and payload widths. Run the same build at both ends of each connection.

When a partition exposes only adjacency data, construct it with `NewTraversalShard` using both incoming and outgoing edges expressed in global node IDs. That constructor copies the adjacency rows without retaining their source and supports edge reads, BFS, shortest paths, all three PageRank variants, signed and unsigned components, and typed walks without active span filters. Requests requiring unavailable metadata return `graph.ErrMissingView` while leaving the stream usable.

### Choose an algorithm

Use the table below as a baseline for per-node coordinator memory; for example, global PageRank over 100 million nodes requires 1.6 billion bytes for its two score vectors alone, before accounting for page buffers, transport frames, or copied outputs.

Assign each worker a zero-value `graph.AnalysisScratch` for shortest paths, dense PageRank, and unsigned components. It grows to match the largest request and reuses caller-supplied output slices across calls. Among the entries below, only global `PageRank` includes output vector storage in its per-node figure.

| Method | Result | Bytes per node |
| --- | --- | ---: |
| `TraverseTypedInto` | BFS order, using `DistributedScratch` | 1 bit |
| `ShortestPathInto` | Fewest hops with a nil weight | 8 |
| `ShortestPathInto` | Minimum cost with a pure edge weight function | 24 |
| `PageRank` | Global scores indexed by node ID, including the result vector | 16 |
| `PPRInto` | Fixed-point personalized scores in descending order | 20 |
| `WeaklyConnectedComponentsInto` | Components ordered by smallest member | 8 |
| `StronglyConnectedComponentsInto` | Components in reverse topological order | 24 |

Shortest paths follow the [local tie-breaking rules](https://github.com/thesyncim/vibegraph/blob/main/graph/analyzer.go), and weighted paths fetch edge metadata from each shard (requiring matching protocol versions on both ends). Set a positive `PPRConfig.TopK` to cap returned scores, and inspect `scratch.LastStats()` after `PPRInto` for push counts and residual mass; global `PageRank` returns its statistics directly.

Calling `scores, stats, err := d.PageRank(ctx, graph.PageRankConfig{}, scratch)` defaults to damping factor `0.85`, L1 tolerance `1e-10`, and a cap of 100 iterations. Each iteration distributes mass across matching outgoing edges (counting parallel edges individually), with teleportation and dangling-node mass distributed uniformly. Check `stats.Converged` and `stats.Delta` whenever the iteration cap is reached, and copy `scores` before reusing `scratch` or closing its workspace.

### Choose a network page size

Larger pages trade higher per-connection memory for fewer round trips. Every shard must run a build that supports the chosen page size:

| Access pattern | Setting | Words per page | Slots per worker |
| --- | --- | ---: | ---: |
| Random lookups or sparse walks | Default | 1,024 | 64 |
| High-degree rows | `scratch.BulkPages = true` | 16,384 | 64 |
| Sequential scans | `scratch.ScanPages = true` | 65,536 | 16 |

Scan mode takes precedence over bulk mode, requires `ReadScanEdges` support, and compresses pages with LZ4 whenever compression reduces size; budget roughly 258 KiB at each end of a connection plus server IDs and a compressor instance.

A sequential PageRank pass can operate with a single slot. Call `scratch.ReservePages()` to preallocate the full page cache (roughly 4 MiB in bulk or scan mode), or `scratch.ReleasePages()` to free cached pages while retaining node arrays and score vectors; connections retain their framing buffers.

### Reuse workspaces across queries

The operations below accept the same per-worker scratch types as the local analyzer so buffers can be reused across calls:

| Method | Scratch | Behavior |
| --- | --- | --- |
| `SubtreeContains` | `ReadScratch` | Ask the root owner, including overlay attachments |
| `SubtreeUnionIntersectInto` | `IntersectScratch` | Deduplicate neighbors, then test direct and optional one-hop membership |
| `PushPPRInto` | `PushPPRScratch` | Sparse PageRank with type weights, hub substitution and degree limits |
| `TypedWalkInto` | `WalkScratch` | Apply DFA transitions, provenance filters and visit limits in local order |
| `SignedComponentsInto` | `SignedScratch` | Classify conflicts and contradictions within a supplied node set |

Sparse PageRank scans high-degree rows in two passes to avoid buffering them in full, and both personalized variants reuse cached pages between degree counting and score distribution within the 64-page limit. Evicted pages are refetched as needed, and each new query starts from an empty cache.

Walk storage grows with visited states, while signed decomposition retains the supplied nodes and matching negative edges; use a fixed capacity to reject oversized signed queries. See the [parity tests](https://github.com/thesyncim/vibegraph/blob/main/graph/paged_test.go) and [direct and TCP benchmarks](https://github.com/thesyncim/vibegraph/blob/main/graph/paged_bench_test.go).

### Work with graphs larger than RAM

Graphs exceeding available memory involve two independent choices: where shards store their adjacency lists, and where the coordinator allocates its working arrays.

| Data available at each owner | Constructor | Storage |
| --- | --- | --- |
| Complete immutable image | `graph.OpenVGraph(path)` then `graph.NewReaderTraversalShard(reader, start, end)` | Map the image and keep it open while serving |
| Only this owner’s rows | `graph.NewTraversalShard` | Copy adjacency into RAM |
| Only this owner’s rows, too large for RAM | `graph.NewFileTraversalShard(ctx, dir, source, start, end)` | Stream adjacency to a temporary file and map it read-only |

Both adjacency-only constructors take a `TraversalSource` supplying both directions in global node IDs. The file builder holds only the largest single row plus fixed write buffers in RAM, reserving 16 bytes per edge record, 16 bytes per owned node, and 8 bytes per shard on disk (counting each directed edge twice across the cluster, once per direction).

The source must remain immutable during construction and may be closed afterward. Call `shard.Close()` when finished; because the backing file is unlinked upon creation, it is not durable and the original source must be retained for rebuilds. Mapped shards require a supported Unix platform and share the same TCP protocol and metadata limitations as in-memory adjacency shards.

On supported Unix systems, opening a mapped graph that contains edges and more than 1,048,576 nodes requires 8 bytes of temporary disk space per node for mirror validation, so point `TMPDIR` at a disk-backed directory with sufficient free space. Byte-slice readers and platforms without mapping support validate in heap memory instead.

To place coordinator working arrays and output buffers on disk, open a file workspace and consume its outputs before releasing the mapping:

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

Reserve `32*n + 8*ceil(n/64) + 4` bytes of temporary disk space per worker for `n` nodes; creation writes the full file before mapping it, so use a disk-backed directory and a 64-bit process for large graphs. Resident memory is managed by the OS page cache, and random walks may incur disk reads under memory pressure. Because `&work.Intersection` shares the BFS bitmap and analysis arrays, run at most one query at a time per workspace, do not copy the workspace, and do not retain slices after `Close`. Unsupported platforms return `errors.ErrUnsupported`.

Workers dedicated solely to global PageRank can use `graph.NewPageRankWorkspace(dir, nodes)`, which reserves only `16*n` bytes on disk; pass `&work.Analysis` to `PageRank`. To retain only the highest-ranked entries after closing the mapping, call `graph.TopPageRankInto(ctx, scores, k, dst)` beforehand, which maintains a heap of at most `k` entries in the appended output sorted by descending score and ascending node ID on ties.

See the [multi-shard tests](https://github.com/thesyncim/vibegraph/blob/main/graph/distributed_test.go) and [TCP and mapped examples](https://github.com/thesyncim/vibegraph/blob/main/graph/analysis_test.go).

### Benchmark under a memory limit

With Linux Docker, cgroup v2, and roughly 1 GiB of disk-backed storage, run the [single-container script](../../scripts/bench/run-graph-memory.sh) from the repository root to place four shards and a coordinator under a shared 128 MiB memory limit with swap disabled:

```sh
scripts/bench/run-graph-memory.sh
```

The [fixture](https://github.com/thesyncim/vibegraph/blob/main/graph/shard_file_bench_test.go) links each node to its next 1,024 neighbors, scans outgoing edges over TCP, and verifies weakly connected components. Inspect `memory.max`, `memory.swap.max`, `memory.peak` (which includes page cache), and `memory.events`.

### Benchmark shortest paths and global PageRank across processes

The [cluster script](../../scripts/bench/run-graph-cluster.sh) assigns each of five containers its own 128 MiB memory limit on one host (requiring roughly 2 GiB of disk). Each run contacts all four shards and verifies the [known shortest path and two PageRank scores]`graph/cluster_bench_test.go`:

```sh
scripts/bench/run-graph-cluster.sh
GRAPH_PAGE_MODE=bulk scripts/bench/run-graph-cluster.sh
```

Compare `requests/op`, `response-bytes/op`, and elapsed time across scan mode (the default) and bulk mode. Allocation counts exclude setup and warmup, while server counters include runtime work after the first request.

For the larger 2.16M-node run, reserve **at least 67 GiB of free disk** in Docker before invoking either script:

```sh
GRAPH_MEMORY=1g VIBEDB_DISK_GRAPH_NODES=2162688 scripts/bench/run-graph-memory.sh
GRAPH_MEMORY=1g VIBEDB_CLUSTER_NODES=2162688 scripts/bench/run-graph-cluster.sh
```

## Check the implementation

The [end-to-end test](https://github.com/thesyncim/vibedb-corpus/blob/main/facade_test.go) exercises corpus construction and generation swaps; see [snapshot lifetime](https://github.com/thesyncim/vibedb-corpus/blob/main/snapshot.go), [search methods](https://github.com/thesyncim/vibedb-corpus/blob/main/search.go), and [graph types](https://github.com/thesyncim/vibegraph/blob/main/graph/graph.go). For mutable SQL tables, use [`CREATE PROPERTY GRAPH`](sql-graph.md#query-a-graph-over-tables) (or `CREATE TEMP PROPERTY GRAPH` for a session-local binding). For a fixed generation exposed to SQL, [bind a distance reader](sql-graph.md#query-a-sealed-graph). Labels, multiple element tables, vertex filters, `VALID FROM`, and `WITH` options remain unsupported.
