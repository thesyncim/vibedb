# Test a PostgreSQL workload on VibeDB

[Documentation](../README.md) / [SQL reference](../reference/sql.md)

When evaluating a PostgreSQL application against VibeDB, start with a single
migration, write, and read against a disposable catalog using the exact
driver, role, and deployment mode you intend to run in production. Compare
the returned rows, column types, and error codes against your application's
expectations, then repeat with a failing write to confirm which rows survive
rollback.

## Check conflict targets

Run the following example in a memory or file-backed session. The second
`INSERT` supplies a different `id` with the same `email`, so the unique
constraint resolves the conflict to the existing row and updates only its
`name`:

```sql
CREATE TABLE contacts (
    id BIGINT PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    name TEXT
);

INSERT INTO contacts (id, email, name)
VALUES (1, 'ada@example.org', 'Ada');

INSERT INTO contacts (id, email, name)
VALUES (2, 'ada@example.org', 'Ada Lovelace')
ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name
RETURNING id, name;
```

```text
1 | "Ada Lovelace"
```

Running `SELECT id, name FROM contacts ORDER BY id` afterward returns that
same single row with the updated name. Always list column names explicitly so
inserts remain portable across modes, because a single placeholder without a
column list can be interpreted as a
[whole document](../reference/sql.md#insert-and-upsert).

To verify negative handling, run an insert with `ON CONFLICT (name)`: since
no unique constraint covers `name`, the statement is rejected before
execution. Both memory and file-backed sessions accept `ON CONFLICT (email)`
and reject `ON CONFLICT (name)`, though in memory each insert reads the
table's rows once to index a secondary unique key.

`ON CONFLICT (id)` works in both modes. The tracked case
`non_primary_key_conflict_target` in
[`internal/conformance/sql_workload.go`](../../internal/conformance/sql_workload.go)
checks this behavior with a non-primary-key integer column, while the
[positive tests](../../sql/driver/lexsimplex_sql_gaps_test.go) cover single-
and multi-column unique keys.

## Check the connection

| Application feature | What to verify on the target connection |
| --- | --- |
| Bulk loading | Test [COPY FROM STDIN or TO STDOUT](../api/pgwire.md) over the PostgreSQL wire protocol; the Go driver does not provide a COPY stream. |
| PostgreSQL dumps | Run the [import command](../reference/cli.md) into a fresh catalog, then compare row counts and verify constraints. |
| Cluster migrations | Execute DDL against a [local cluster](../operations/local-cluster.md), because the startup schema loader enforces separate validation rules. |
| ORM discovery | Capture the catalog queries, parameter types, and returned metadata with your driver, and verify the first query the ORM emits from that metadata. |

## Validation

From the repository root, you can inventory SQL patterns in any local
application codebase:

```sh
go run ./cmd/vibedb-sql-audit -repo /path/to/repo -roots .
```

The [audit command](../../cmd/vibedb-sql-audit/main.go) inspects source files
statically and emits a JSON report without connecting to a database. Use the
reported file locations to pick representative queries for execution tests:

```sh
go test ./sql/driver -run TestSQLWorkloadCompatibilityTrackedGapsRemainExplicit
go test ./sql ./query ./sql/driver ./pgwire ./gateway ./shardservice ./cmd/vibedb-sql-audit
```

The [first test](../../sql/driver/sql_workload_compatibility_test.go)
verifies that known compatibility gaps still fail explicitly. If a gap
starts passing, add assertions covering its returned values and rollback
behavior before removing it from the tracked list. For upstream PostgreSQL
suite selection, see
[PostgreSQL comparison tests](../../integration/pgcompat/README.md).
