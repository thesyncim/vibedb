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

## Check the implementation

The [end-to-end test](../../corpus/facade_test.go) builds a corpus and swaps
generations. See [snapshot lifetime](../../corpus/snapshot.go),
[search methods](../../corpus/search.go) and [graph types](../../graph/graph.go).
The Go graph API is separate from SQL. The SQL parser recognizes
`CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH`, but execution rejects them.
