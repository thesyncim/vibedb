# Choose an API

[Documentation](../README.md) · [Stability](../status.md)

Start with the root Go package for SQL. Use a collection directory for keyed documents. To publish a searchable dataset together with
its graph, use a corpus snapshot.

| Interface | Choose it when | Primary boundary |
| --- | --- | --- |
| [`vibedb`](sql.md) | Embedded SQL in memory or on disk | Standard pools or single-consumer sessions |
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
