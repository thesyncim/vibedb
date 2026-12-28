# Vector search and HNSW indexes

[Documentation](../README.md) / [API guides](README.md) · [Choosing an index](../reference/sql.md#choose-an-index) · [Full-text search](search.md)

Vector search ranks rows by distance between a `VECTOR` column and a query vector. The application produces the embeddings and must use the same model and dimensionality for stored rows and queries.

**HNSW requires a file catalog.** Memory sessions support `VECTOR` storage and exact distance comparisons, but building an HNSW approximate nearest-neighbor index requires an on-disk catalog.

## Create a vector index

Run the following statements in order on a fresh file catalog. `VECTOR(3)` requires three `float4` coordinates per vector.

```sql
CREATE EXTENSION vector;
CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(3));
INSERT INTO items (id, embedding) VALUES
    (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]');
CREATE INDEX similar_items ON items (embedding) USING hnsw
    WITH (metric = 'cosine', quantization = 'f32');
```

## Nearest-neighbor queries

The `<=>` operator computes cosine distance, where nonzero vectors pointing in the same direction have distance zero. Sort in ascending order to return the nearest neighbors first.

**Filter out zero and missing vectors for cosine queries.** Their distance evaluates to `NULL`, which sorts before numeric distances.

The Go fragment below uses the open session `db` that created `items` and a `context.Context` named `ctx`, binding the query vector as bracketed text:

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

This prints `1 true`, while binding `[0,0,1]` prints `3 true`. For repeated lookups, prepare `nearest` once and reuse the cursor only after closing the previous result cleanly.

Project the distance expression alongside the row ID to inspect ranking, and add a `WHERE` clause to filter eligible candidates:

```sql
SELECT id, embedding <=> '[1,0.1,0]' FROM items
ORDER BY embedding <=> '[1,0.1,0]' LIMIT 3;
```

In unaligned mode, `psql` returns:

```text
1|0.00496280993681486
2|0.9004962795109606
3|1
```

## Distance operators and index options

All three distance operators rank smaller values first:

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

To widen the search beam for the current session, run `SET hnsw.ef_search = 200`; valid values range from 1 to 65,536.

## Statement errors

| Message | Cause |
| --- | --- |
| `vibedb: index method "hnsw" requires a file catalog` | The session is in memory. Open a file with `vibedb.Open`. |
| `different vector dimensions 3 and 2` | Check the dimensions of both the query vector and the stored row. |
| `vibedb: HNSW index "similar_items" dimension mismatch: expected 3, got 2` | `CREATE INDEX` found a stored row with a different length. |
| `vibedb: unsupported HNSW metric "manhattan" (expected 'cosine', 'l2', or 'ip')` | Invalid `metric` option. |
| `vibedb: unsupported HNSW quantization "pq" (expected 'sq8', 'sq4', or 'f32')` | Invalid `quantization` option. |
| `vibedb: unsupported HNSW index option "nonsense"` | The `WITH` list names an unknown option. |

Writes validate each vector against the column definition:

| Failure | SQLSTATE | Example or message |
| --- | --- | --- |
| Wrong dimension | `22000` | `INSERT ... VALUES (4, '[1,0]')` into a `VECTOR(3)` column fails with `expected 3 dimensions, not 2`. |
| Malformed text | `22P02` | `invalid input syntax for type vector` |
| Coordinate out of range | `22003` | An element exceeds the `float4` range. |

## Index updates and persistence

Run `go run ./examples/vectors` from the repository root. The [Go example](../../examples/vectors/main.go) builds an HNSW index on `stations.vibe` in a temporary file catalog, queries with `[1, 1, 0]`, and prints the two lowest cosine distances for each step: an unfiltered lookup, a filtered lookup, a lookup after inserting a closer row, and the same lookup after reopening the catalog.

```text
Food by the sea:  Harbor (0.07), Market (0.22)
Not Harbor again: Market (0.22), Central (0.39)
After Pier opens: Pier (0.00), Harbor (0.07)
After a restart:  Pier (0.00), Harbor (0.07)
```

## Recall and performance

A three-row dataset confirms only sort ordering; evaluate recall and index cost against a representative workload:

1. For each query vector, compute the exact top ten by scoring every eligible row.
2. Execute the indexed query with `LIMIT 10` and the same filters. Recall@10 is the fraction of exact neighbors returned by the index (for example, eight matches out of ten yields 80% recall).
3. Compare recall, latency, build time, and on-disk size across quantization modes. Start with `f32` and evaluate `sq8` for compact storage; note that approximate search can miss neighbors even at full precision.
4. Repeat the check after mutating rows and reopening the catalog, and include the vector index files in every [database backup](../operations/embedded-backup.md).

The [SQL integration test](../../sql/driver/hnsw_index_test.go) verifies 128-dimensional vectors against exhaustive search, including filtered queries. For combined text and vector ranking over a fixed generation, see the [corpus guide](corpus.md).
