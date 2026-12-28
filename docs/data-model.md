# Data model

[VibeDB](../README.md) / [Documentation](README.md) / Data model

Use a primary key for stable row identity. Declare typed columns for
values used in constraints, joins, filters and ordering. Use `JSON` or
`JSONB` for attributes that vary by row. Store independently updated
entities in separate tables linked by foreign keys.

## Typed columns and JSON paths

Run these statements in order on a fresh [memory or file session](api/sql.md).
The table stores a required integer and an optional JSON object.

```sql
CREATE TABLE scores (
    id INTEGER PRIMARY KEY,
    score INTEGER NOT NULL,
    profile JSON
);

INSERT INTO scores (id, score, profile)
VALUES (1, 42, json_build_object('team', 'blue'));

UPDATE scores SET score = score + 1 WHERE id = 1;

SELECT score, profile.team FROM scores WHERE id = 1;
```

The query returns one row with the values `43` and `blue`. The update
changes only `score`. The dotted path `profile.team` selects a field
inside the JSON value.

Both `JSON` and `JSONB` accept any JSON value. VibeDB sorts object
keys and removes insignificant whitespace. `JSONB` retains the last
value for a duplicate key and normalizes numeric spelling. See the
[SQL type rules](reference/sql.md) for PostgreSQL compatibility limits.

## Missing fields and nulls

`IS MISSING` tests path absence. `IS NULL` matches both an absent path
and an explicit null. Run this query against the row above.

```sql
SELECT id FROM scores WHERE profile.team IS MISSING;
```

The query returns no rows because `profile.team` exists.

| Stored `profile` | `profile.team IS MISSING` | `profile.team IS NULL` |
| --- | --- | --- |
| `{}` | true | true |
| `{"team":null}` | false | true |
| `{"team":"blue"}` | false | false |
| SQL `NULL` | true | true |

Use `IS NOT NULL` to require a present, non-null value.

JSON numbers compare by exact decimal value. The predicate
`profile.level = 1` matches `{"level":1}`, `{"level":1.0}` and
`{"level":1e0}`. [Storage keys and JSON encoding](document-model.md)
describes the representation used for comparisons and indexes.

## Indexes and access paths

Select indexes by predicate and ordering requirements. Each additional
index consumes space and adds work to writes that change indexed values.

| Operation | Access path |
| --- | --- |
| Lookup by `id` | Use the primary key. For repeated reads, prepare the query and reuse a [caller-owned cursor](api/sql.md#embedded-sessions). Copy borrowed values before advancing or closing it. |
| Equality filter on `score` | Create an exact index with `CREATE INDEX by_score ON scores(score)`. Inspect the [execution plan](design/query-execution.md). |
| Text matching and ranking | Use a [`tin` index](api/search.md#search-from-sql) on a string path. Match with `==>` and rank with `SCORE()`. |
| Nearest neighbors | Store a fixed dimension in a [`VECTOR` column](api/vectors.md). Use an exact scan or a file-backed HNSW index. |
| Graph traversal | Define a [property graph](design/property-graphs.md) over vertex and edge tables. Use a [sealed snapshot](api/sql-graph.md#query-a-sealed-graph) for a fixed generation. |
| Time-range scans | [Partition by range](../sql/driver/partition_test.go) on the time key. Predicates on that key can exclude unrelated partitions. |

An [exact index](reference/sql.md#choose-an-index) covers one to eight
scalar paths. It includes JSON nulls and skips missing fields, objects
and arrays. On a file catalog, [inspect the executed plan](design/query-execution.md#relational-operators-and-explain)
to compare the actual access path, rows scanned and rows returned.
