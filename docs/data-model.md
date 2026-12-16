# Tables, indexes and JSON

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

Start with a table. Use a primary key to identify a row and ordinary
columns for values you compare, sort or join. Use JSON for nested data
whose shape varies across rows.

```sql
CREATE TABLE scores (
    id INTEGER PRIMARY KEY,
    score INTEGER NOT NULL,
    profile JSON
);
INSERT INTO scores (id, score, profile) VALUES (1, 42, json_build_object('team', 'blue'));
SELECT score, profile.team FROM scores WHERE id = 1;
UPDATE scores SET score = score + 1 WHERE id = 1;
```

The [Go example](../examples/embedded/main.go) uses a plain string column
for the team. In the example above, SQL constructs the optional profile
from typed fields. Both allow the score to change independently.

## Missing fields and nulls

| Value of `profile` | `profile.team IS MISSING` | `profile.team IS NULL` |
| --- | --- | --- |
| `{}` | true | true |
| `{"team":null}` | false | true |
| `{"team":"blue"}` | false | false |

Use `IS NOT NULL` to require a present, non-null value. Numeric comparisons
use decimal value, so `1`, `1.0` and `1e0` compare equal.

## Pick an access path

- Look up one player by primary key. Use a [reusable cursor](api/sql.md#embedded-sessions)
  for repeated reads. Copy borrowed values before closing the cursor.
- Use [SQL indexes](reference/sql.md) for repeated filters. For ranked text
  searches, build a [tin index](api/search.md#search-from-sql) on a string.
- Use [graph traversal](api/corpus.md) to follow relationships in a corpus snapshot.

If your application supplies its own keys and replaces entire JSON values,
see [keyed documents](api/native.md) and their [encoding and limits](document-model.md).
