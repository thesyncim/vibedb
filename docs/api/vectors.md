# Vector search and HNSW indexes

[Documentation](../README.md) / [API guides](README.md) · [Choosing an index](../reference/sql.md#choose-an-index) · [Full-text search](search.md)

Vector search ranks rows by the distance between a `VECTOR` column and
a query vector. The application generates the vectors. Use the same
model and dimension for stored vectors and queries.

**HNSW requires a file catalog.** Memory sessions support vector storage
and exact comparisons. HNSW builds a graph of nearby vectors for
approximate nearest-neighbor search.

## Create a vector index

Run these statements in order on a fresh file catalog. `VECTOR(3)`
requires three coordinates per vector. Each coordinate uses `float4`.

```sql
CREATE EXTENSION vector;
CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(3));
INSERT INTO items (id, embedding) VALUES
    (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]');
CREATE INDEX similar_items ON items (embedding) USING hnsw
    WITH (metric = 'cosine', quantization = 'f32');
```

## Nearest-neighbor queries

The `<=>` operator computes cosine distance. Nonzero vectors pointing
in the same direction have distance zero. Sort in ascending order to
return the nearest neighbors first.

**Filter out zero and missing vectors for cosine queries.** Their
distance is `NULL`, which sorts before numeric distances.

The following Go fragment uses the session `db` that created `items`
and a `context.Context` named `ctx`. Bind the vector as bracketed text.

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

The query prints `1 true`. The parameter `[0,0,1]` yields `3 true`.
For repeated queries, prepare `nearest` once. Reuse the cursor only
after a successful close.

Project the distance to inspect the ranking. A `WHERE` clause restricts
the candidate rows.

```sql
SELECT id, embedding <=> '[1,0.1,0]' FROM items
ORDER BY embedding <=> '[1,0.1,0]' LIMIT 3;
```

`psql` returns these rows in unaligned mode.

```text
1|0.00496280993681486
2|0.9004962795109606
3|1
```

## Distance operators and index options

All three operators rank smaller values first.

| Operator | Distance | Row 1 against `[1,0.1,0]` |
| --- | --- | --- |
| `<=>` | Cosine distance | `0.00496280993681486` |
| `<->` | Euclidean (L2) distance | `0.10000000149011612` |
| `<#>` | Negative inner product | `-1` |

| `WITH` option | Values | Default |
| --- | --- | --- |
| `metric` | `'cosine'`, `'l2'`, `'ip'` | `'cosine'` |
| `quantization` | `'f32'`, `'sq8'`, `'sq4'` | `'sq8'` |
| `m` | 2 to 256 graph links per node | 16 |
| `ef_construction` | Candidates kept while building | 100 |
| `ef_search` | Candidates kept while searching | 64 |

`SET hnsw.ef_search = 200` increases the search width for the current
session. The valid range is 1 to 65,536.

## Statement errors

| Message | Cause |
| --- | --- |
| `vibedb: index method "hnsw" requires a file catalog` | The session is in memory. Open a file with `vibedb.Open`. |
| `different vector dimensions 3 and 2` | Check the dimensions of both the query vector and the stored row. |
| `vibedb: HNSW index "similar_items" dimension mismatch: expected 3, got 2` | `CREATE INDEX` found a stored row with a different length. |
| `vibedb: unsupported HNSW metric "manhattan" (expected 'cosine', 'l2', or 'ip')` | Invalid `metric` option. |
| `vibedb: unsupported HNSW quantization "pq" (expected 'sq8', 'sq4', or 'f32')` | Invalid `quantization` option. |
| `vibedb: unsupported HNSW index option "nonsense"` | The `WITH` list names an unknown option. |

Writes validate each vector against the column type.

| Failure | SQLSTATE | Example or message |
| --- | --- | --- |
| Wrong dimension | `22000` | `INSERT ... VALUES (4, '[1,0]')` into a `VECTOR(3)` column fails with `expected 3 dimensions, not 2`. |
| Malformed text | `22P02` | `invalid input syntax for type vector` |
| Coordinate out of range | `22003` | An element exceeds the `float4` range. |

## Index updates and persistence

Run `go run ./examples/vectors` from the repository root.
The [Go example](../../examples/vectors/main.go) builds an HNSW index
on `stations.vibe` in a temporary file catalog. It queries with
`[1, 1, 0]` and prints the two lowest cosine distances for each result
set. The second query applies a filter. The final two queries show the
same ranking after an insert and after reopening the catalog.

```text
Food by the sea:  Harbor (0.07), Market (0.22)
Not Harbor again: Market (0.22), Central (0.39)
After Pier opens: Pier (0.00), Harbor (0.07)
After a restart:  Pier (0.00), Harbor (0.07)
```

## Recall and performance

The three-row example verifies only sort order. Measure recall and
index cost on a representative workload.

1. For each query vector, compute the exact top ten by comparing it
   with every eligible row.
2. Run the indexed query with `LIMIT 10` and the same filters. Recall
   at ten is the fraction of exact neighbors in the indexed result.
   Eight matches out of ten give 80% recall for that query.
3. Compare recall, latency, build time and file sizes across quantization
   settings. Start with `f32` and compare `sq8` for smaller vectors.
   Approximate search can miss neighbors even at full precision.
4. Repeat after changing rows and reopening the catalog. Keep vector
   index files with the rest of the [database backup](../operations/embedded-backup.md).

The [SQL integration test](../../sql/driver/hnsw_index_test.go) checks
128-dimensional vectors against exhaustive search, including filtered
queries. The [corpus guide](corpus.md) covers combined text and vector
ranking within a fixed generation.
