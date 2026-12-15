# SQL workload compatibility tracker

[Documentation](../README.md) / [SQL reference](../reference/sql.md)

Run migrations and application queries against the endpoint you plan to use.
A successful parse leaves several questions open. Can the engine bind the
columns, maintain constraints and return the types your client expects?

## Check conflict targets

The embedded driver accepts a declared unique email as an upsert target.
List the columns when supplying separate values. Without a column list,
the driver expects a whole JSON document.

```sql
CREATE TABLE contacts (id BIGINT PRIMARY KEY, email TEXT NOT NULL UNIQUE, name TEXT);
INSERT INTO contacts (id, email, name) VALUES (1, 'ada@example.org', 'Ada');
INSERT INTO contacts (id, email, name) VALUES (2, 'ada@example.org', 'Ada Lovelace')
ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name
RETURNING id, name;
```

The existing row keeps ID `1`. The [driver regression test](../../sql/driver/lexsimplex_sql_gaps_test.go)
also covers compound unique keys. The older case named
`non_primary_key_conflict_target` uses an ordinary integer column `n` with
**no unique constraint**. That is why its rejection can coexist with the
working example. See the [fixture](../../sql/driver/sql_workload_compatibility_test.go)
and [statements](../../internal/conformance/sql_workload.go).

## Check the connection

| Workload | What to verify |
| --- | --- |
| Bulk load | Use [wire COPY](../api/pgwire.md) for `FROM STDIN` or `TO STDOUT`. The Go driver has no COPY stream. |
| PostgreSQL dumps | Test the [import command](../reference/cli.md) on a fresh catalog and compare counts and constraints. |
| Cluster migrations | Run the DDL through the [local cluster](../operations/local-cluster.md). The startup schema loader has separate rules. |
| ORM discovery | Check catalog queries, parameter types and returned metadata with your actual driver. |

See the [SQL reference](../reference/sql.md) for supported statements and
[PostgreSQL comparison tests](../../integration/pgcompat/README.md) for the
upstream test selection.

## Validation

```sh
go test ./sql ./query ./sql/driver ./pgwire ./gateway ./shardservice ./cmd/vibedb-sql-audit
go test ./sql/driver -run TestSQLWorkloadCompatibilityTrackedGapsRemainExplicit
```

To audit a Go/SQL codebase against VibeDB's dialect, run:

```sh
go run ./cmd/vibedb-sql-audit -repo /path/to/repo -roots .
```
