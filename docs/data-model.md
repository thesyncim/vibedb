# Choose columns, keys and indexes

[Documentation](README.md) / [Design](design/README.md)

A leaderboard needs a stable player ID and a score you can sort. Some
players also belong to a team. Store the ID and score in required columns.
If the rest of the profile varies from player to player, a JSON column lets
you keep those details together.

Run these statements in order on one [SQL session](api/sql.md).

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

You should get one row with `43` and `blue`. The update changes only the
score. If team membership becomes a required part of every row, use a
typed column like the [embedded Go example](../examples/embedded/main.go).
If teams have their own properties, give them a table and reference its
primary key from each player.

## Missing fields and nulls

Suppose a player can explicitly opt out of joining a team. You want to
invite players who have never answered. Use a missing-field test.

```sql
SELECT id FROM scores WHERE profile.team IS MISSING;
```

The example player has answered, so this query returns no rows.
A null test would include players who explicitly opted out.

| Stored profile | `profile.team IS MISSING` | `profile.team IS NULL` |
| --- | --- | --- |
| `{}` | true | true |
| `{"team":null}` | false | true |
| `{"team":"blue"}` | false | false |

Use `IS NOT NULL` for players with a team value. For numeric JSON fields,
comparisons use the decimal value. The spellings `1`, `1.0` and `1e0`
compare equal. See [storage keys and JSON encoding](document-model.md)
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
