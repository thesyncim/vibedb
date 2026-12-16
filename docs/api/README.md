# Choose an API

[Documentation](../README.md) · [Stability](../status.md)

Use `vibedb.OpenMemory()` or `vibedb.Open(path)` for a typed SQL session.
A table can combine ordinary columns and JSON. Use `database/sql` when an
existing library needs a pool. Use a corpus snapshot to publish a searchable
dataset together with its graph.

| Interface | Choose it when | Primary boundary |
| --- | --- | --- |
| [`vibedb`](sql.md) | Embedded SQL in memory or on disk | One caller per session |
| [`documents`](native.md) | Embedded JSON CRUD, exact indexes, typed queries, serializable transactions | Builder queries over keyed documents |
| [Corpus and graph](corpus.md) | Search and traverse one generation | Release every acquired snapshot |
| [Full-text search](search.md) | BM25-ranked TINQL search over one string path (`==>`, `SCORE()`) | One string path per index |
| [`query`](query.md) | Reusable compiled plans, SQL `SELECT` over custom sources, explicit snapshot control | Caller manages snapshots, `Exec`, and result lifetimes |
| [`database/sql`](sql.md) | Embedded SQL tables, DDL, savepoints, Go connection pooling | VibeDB SQL dialect; fixed synchronous durability profile |
| [`pgwire`](pgwire.md) | Connecting `psql`, `pgx`, `lib/pq`, or JDBC | PostgreSQL v3 protocol adapter, not full PostgreSQL compatibility |
| `store` / `store/durable` | Explicit page geometry, I/O modes, or recovery primitives | Expert API; read [storage engines](../store.md) first |

## Moving between interfaces

A missing field and a field containing JSON `null` can both display as SQL
NULL. Test existence with `query.Exists` or `IS MISSING` when the distinction
matters. The [data model](../data-model.md) also explains numeric comparison.

Use the [capability matrix](../capabilities.md) to check a particular
operation. For network clients, check the [protocol](../reference/protocols.md)
and [retry rules](../design/exactly-once-writes.md) separately.
