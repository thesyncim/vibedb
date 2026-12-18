# Find similar rows with a vector index

[API guides](README.md) · [Choosing an index](../reference/sql.md#choose-an-index) · [Full-text search](search.md)

A vector search asks which stored points are closest to a query point.
For example, an application can turn product descriptions into embeddings
and use the nearest products as suggestions. The application supplies the
vectors. Use the same model and dimension for every stored vector and
each query.

This example uses three coordinates you can check by hand. It runs in a
fresh local file catalog with the native Go API.

For a complete program, run `go run ./examples/vectors` from the
repository root. [It](../../examples/vectors/main.go) builds an index in
a temporary directory, filters, inserts and reopens the catalog.

## Store the vectors

Run these statements in order. The extension adds the vector type.
`VECTOR(3)` fixes the number of coordinates in each row.

```sql
CREATE EXTENSION vector;
CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(3));
INSERT INTO items (id, embedding) VALUES
    (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]');
CREATE INDEX similar_items ON items (embedding) USING hnsw
    WITH (metric = 'cosine', quantization = 'f32');
```

HNSW builds a graph of nearby vectors. With cosine distance, two nonzero
vectors pointing in the same direction have distance zero. Smaller values
rank first. The first stored vector points along the first axis.

## Ask for the closest match

Use a query almost parallel to that axis. In this example `db` is the
session that created the table, and `ctx` is a Go context.

```go
const nearest = "SELECT id FROM items ORDER BY embedding <=> ? LIMIT 1"
var rows vibedb.Cursor
if err := db.QueryInto(ctx, nearest, []any{"[1,0.1,0]"}, &rows); err != nil {
	return err
}
if rows.Next() {
	id, ok := rows.Cell(0).Int64()
	fmt.Println(id, ok)
}
return rows.Close()
```

Expect `1 true`. Change the query to `[0,0,1]` and expect `3 true`.
For repeated requests, prepare `nearest` once and use the same cursor
after each successful close. The parameter is the bracketed vector
encoded as text.

## Check the tradeoff on your data

The tiny example checks the direction of the sort. It cannot establish
search quality or show whether an index pays for itself.

1. Choose representative query vectors and compute the exact top ten
   by comparing each query with every eligible row.
2. Run the indexed query with `LIMIT 10` and the same filters. If eight
   of ten exact neighbors appear, recall at ten is 80% for that query.
3. Compare recall, latency, build time and file sizes as you change
   quantization. Start with `f32` and compare `sq8` for smaller vectors.
   Approximate search can miss neighbors even with full precision.
4. Repeat after changing rows and reopening the catalog. Keep the
   vector index files with the rest of the [database backup](../operations/embedded-backup.md).

The [SQL integration test](../../sql/driver/hnsw_index_test.go) checks
128-dimensional vectors against an exhaustive search, including filtered
queries. For ranking text and vector results together in a fixed
generation, see the [corpus guide](corpus.md).
