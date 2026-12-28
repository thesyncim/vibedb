# Data model

[VibeDB](../README.md) / [Documentation](README.md) / Data model

Model entities with a primary key for stable row identity and typed
columns for values used in constraints, joins, filters, and ordering.
Reserve `JSON` or `JSONB` for attributes that vary across rows, and
place independently updated entities in separate tables linked by
foreign keys.

## Typed columns and JSON paths

Run the following statements in order on a fresh
[memory or file session](api/sql.md). The table stores a required
integer alongside an optional JSON object:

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

The query returns a single row with values `43` and `blue`. The update
modifies only `score`, and the dotted path `profile.team` extracts a
field from the JSON document.

Both `JSON` and `JSONB` accept any JSON value, sorting object keys and
stripping insignificant whitespace. `JSONB` additionally keeps only
the last value for duplicate object keys and normalizes numeric
spelling. See the [SQL type rules](reference/sql.md) for PostgreSQL
compatibility limits.

## Missing fields and nulls

`IS MISSING` tests whether a JSON path is absent, whereas `IS NULL`
matches both absent paths and explicit JSON nulls. Against the row
inserted above, the following query returns no rows because
`profile.team` is present:

```sql
SELECT id FROM scores WHERE profile.team IS MISSING;
```

| Stored `profile` | `profile.team IS MISSING` | `profile.team IS NULL` |
| --- | --- | --- |
| `{}` | true | true |
| `{"team":null}` | false | true |
| `{"team":"blue"}` | false | false |
| SQL `NULL` | true | true |

Use `IS NOT NULL` when a predicate must require a present, non-null
value. JSON numbers compare by exact decimal value, so
`profile.level = 1` matches `{"level":1}`, `{"level":1.0}`, and
`{"level":1e0}`. See [storage keys and JSON encoding](document-model.md)
for the underlying comparison and indexing representation.

## Indexes and access paths

Choose indexes to match query predicates and ordering requirements,
bearing in mind that each additional index consumes space and adds
maintenance work when indexed values change.

| Operation | Access path |
| --- | --- |
| Lookup by `id` | Use the primary key. For repeated reads, prepare the query and reuse a [caller-owned cursor](api/sql.md#embedded-sessions), copying borrowed values before advancing or closing it. |
| Equality filter on `score` | Create an exact index with `CREATE INDEX by_score ON scores(score)` and inspect the [execution plan](design/query-execution.md). |
| Text matching and ranking | Use a [`tin` index](api/search.md#search-from-sql) on a string path, matching with `==>` and ranking with `SCORE()`. |
| Nearest neighbors | Store a fixed dimension in a [`VECTOR` column](api/vectors.md) and query with an exact scan or a file-backed HNSW index. |
| Graph traversal | Define a [property graph](design/property-graphs.md) over vertex and edge tables, or use a [sealed snapshot](api/sql-graph.md#query-a-sealed-graph) for a fixed generation. |
| Time-range scans | [Partition by range](reference/sql.md#range-partitioned-tables) on the time key so predicates on that key can prune unrelated partitions. Check [where partitions work](reference/sql.md#where-partitions-work) before loading data. |
| Analytical scans | Store the table with [`USING columnar`](reference/sql.md#columnar-tables) when queries read a few columns of many rows. |

An [exact index](reference/sql.md#choose-an-index) covers one to eight
scalar paths, indexing JSON nulls while skipping missing fields,
objects, and arrays. On a file catalog,
[inspect the executed plan](design/query-execution.md#relational-operators-and-explain)
to compare the chosen access path against the rows scanned and
returned.
