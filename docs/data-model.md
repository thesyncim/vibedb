# Choose columns, keys and indexes

[Documentation](README.md) / [Design](design/README.md)

Which parts of a row deserve a typed column, and which can live in JSON?
A leaderboard needs a stable player ID and a score you can sort, so make
those required columns. The rest of a profile varies from player to
player, so keep it together in one JSON column.

Run these statements in order on one [SQL session](api/sql.md). They work
in memory and in a file.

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

You get one row, `43` and `blue`. The update changed only the score, and
`profile.team` reached into the JSON value with a dotted path.

| When… | Use |
| --- | --- |
| Every row has the value and you filter or sort by it | A typed column, as in the [embedded example](../examples/embedded/main.go) |
| The fields vary from row to row | A JSON column and dotted paths |
| The thing has properties of its own, such as a team's name and city | Another table, referenced by its primary key |

## Missing fields and nulls

Suppose a player can explicitly opt out of joining a team. You want to
invite players who have never answered. Use a missing-field test.

```sql
SELECT id FROM scores WHERE profile.team IS MISSING;
```

The example player has answered, so this query returns no rows.
A null test would also return players who explicitly opted out.

| Stored profile | `profile.team IS MISSING` | `profile.team IS NULL` |
| --- | --- | --- |
| `{}` | true | true |
| `{"team":null}` | false | true |
| `{"team":"blue"}` | false | false |
| No profile at all (SQL NULL) | true | true |

Use `IS NOT NULL` for players with a team value.

Numbers in JSON compare by decimal value. With profiles `{"level":1}`,
`{"level":1.0}` and `{"level":1e0}`, the filter `profile.level = 1`
returns all three rows. See [storage keys and JSON encoding](document-model.md)
for how this affects indexes.

## Pick an access path

Choose indexes by the questions your application repeats. Every extra
index needs space and adds work when its indexed values change.

| Question | Where to start |
| --- | --- |
| What is player 1's score? | Use the primary key. For repeated lookups, prepare the query and reuse a [cursor](api/sql.md#embedded-sessions). Copy borrowed values before closing it. |
| Who has exactly 42 points? | Try `CREATE INDEX by_score ON scores(score)` and inspect the [query plan](design/query-execution.md). |
| Whose biography mentions cycling? | Put the biography in a string column and add a [full-text index](api/search.md#search-from-sql). |
| Can one player reach another through teammates? | Model directed connections as [edge rows](design/property-graphs.md). For a fixed analytical snapshot, consider a [corpus graph](api/corpus.md). |
