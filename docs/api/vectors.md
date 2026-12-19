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
a temporary directory, filters, inserts and reopens the catalog. Each
station has three coordinates for sea air, food and quiet, and the query
`[1, 1, 0]` asks for food by the sea. The numbers are cosine distances.

```text
Food by the sea:  Harbor (0.07), Market (0.22)
Not Harbor again: Market (0.22), Central (0.39)
After Pier opens: Pier (0.00), Harbor (0.07)
After a restart:  Pier (0.00), Harbor (0.07)
```

## Store the vectors

Run these statements in order on a file catalog. `VECTOR(3)` declares
three coordinates. An in-memory session stores vectors and compares them
exactly, but it cannot build the index.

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

Select the distance to see how close each row is. An ordinary `WHERE`
clause narrows the candidates.

```sql
SELECT id, embedding <=> '[1,0.1,0]' FROM items
ORDER BY embedding <=> '[1,0.1,0]' LIMIT 3;
```

Through psql in unaligned mode the result is:

```text
1|0.00496280993681486
2|0.9004962795109606
3|1
```

## Choose a distance and index options

| Operator | Distance | Example above, row 1 |
| --- | --- | --- |
| `<=>` | Cosine distance | `0.00496280993681486` |
| `<->` | Euclidean (L2) distance | `0.10000000149011612` |
| `<#>` | Negative inner product | `-1` |

Smaller values rank first with every operator. A zero vector or a
missing vector has no cosine distance. Its distance is null and it
sorts before the other rows, so filter such rows out.

| `WITH` option | Values | Default |
| --- | --- | --- |
| `metric` | `'cosine'`, `'l2'`, `'ip'` | `'cosine'` |
| `quantization` | `'f32'`, `'sq8'`, `'sq4'` | `'sq8'` |
| `m` | 2 to 256 graph links per node | 16 |
| `ef_construction` | Candidates kept while building | 100 |
| `ef_search` | Candidates kept while searching | 64 |

Raise the search width for one session with `SET hnsw.ef_search = 200`.
It accepts 1 to 65,536.

## When a statement fails

| Message | Cause |
| --- | --- |
| `vibedb: index method "hnsw" requires a file catalog` | The session is in memory. Open a file with `vibedb.Open`. |
| `different vector dimensions 3 and 2` | The query vector, or a stored row, has a different length from the vector it is compared with. |
| `vibedb: HNSW index "similar_items" dimension mismatch: expected 3, got 2` | `CREATE INDEX` found a stored row with a different length. |
| `vibedb: unsupported HNSW metric "manhattan" (expected 'cosine', 'l2', or 'ip')` | The metric name is not one of the three. |
| `vibedb: unsupported HNSW quantization "pq" (expected 'sq8', 'sq4', or 'f32')` | The quantization name is not one of the three. |
| `vibedb: unsupported HNSW index option "nonsense"` | The `WITH` list names an unknown option. |

**Known defect:** a write does not compare a vector's length with the
declared dimension. `INSERT ... VALUES (4, '[1,0]')` into the `VECTOR(3)`
column succeeds, and a file catalog also stores text that is not a vector.
A later exact comparison against that row fails with the second message
above. Check the length before you insert, and delete a bad row to recover.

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
