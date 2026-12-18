# Test a PostgreSQL workload on VibeDB

[Documentation](../README.md) / [SQL reference](../reference/sql.md)

Start with one migration, one write and one read from your application.
Use a disposable catalog and the same driver, role and deployment mode
you plan to ship. Compare the returned rows, types and errors with what
your application expects. Then repeat with a failed write and check
which rows survived.

## Check conflict targets

Use a file-backed session for this example. In memory, target the
primary key. Here, a second signup uses the same email with a different
ID. The unique constraint lets VibeDB find the first contact by email
and change only the name.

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

The upsert returns the first contact with its new name. Check the stored
state with `SELECT id, name FROM contacts ORDER BY id`. It returns the
same single row. Name the columns explicitly to keep the insert
portable. A lone placeholder without a column list can mean a
[whole document](../reference/sql.md#insert-and-upsert).

For a negative test, try `ON CONFLICT (name)`. No key makes `name`
unique, and the statement is rejected before it runs.

| Session | Message |
| --- | --- |
| File, `ON CONFLICT (name)` | `ON CONFLICT target must match the table's declared primary key or a declared UNIQUE constraint/index` |
| Memory, `ON CONFLICT (email)` or `(name)` | `ON CONFLICT target must match the table's declared primary key; secondary unique-index conflict arbitration is not supported` |

`ON CONFLICT (id)` works in both. The [tracked case](../../internal/conformance/sql_workload.go)
called `non_primary_key_conflict_target` checks this situation with an
ordinary integer column. The [positive tests](../../sql/driver/lexsimplex_sql_gaps_test.go)
cover unique keys on one or several columns.

## Check the connection

| If your application uses… | Verify this on the intended connection |
| --- | --- |
| Bulk loading | Run [COPY FROM STDIN or TO STDOUT](../api/pgwire.md) through PostgreSQL wire. The Go driver has no COPY stream. |
| PostgreSQL dumps | Run the [import command](../reference/cli.md) on a fresh catalog. Compare row counts and test the constraints. |
| Cluster migrations | Apply DDL on a [local cluster](../operations/local-cluster.md). The startup schema loader has separate rules. |
| ORM discovery | Capture the catalog queries, parameter types and returned metadata with your driver. Check the first query the ORM generates from that metadata. |

## Validation

From the VibeDB checkout, inventory SQL patterns in a local codebase.

```sh
go run ./cmd/vibedb-sql-audit -repo /path/to/repo -roots .
```

The [audit command](../../cmd/vibedb-sql-audit/main.go) reads source files
and prints a JSON report. It never connects to a database. Use the
reported locations to select queries for execution tests.

```sh
go test ./sql/driver -run TestSQLWorkloadCompatibilityTrackedGapsRemainExplicit
go test ./sql ./query ./sql/driver ./pgwire ./gateway ./shardservice ./cmd/vibedb-sql-audit
```

The [first test](../../sql/driver/sql_workload_compatibility_test.go)
expects known gaps to fail. If a case starts succeeding, add assertions
for its results and rollback behavior before removing the gap. For the
upstream SQL test selection, see [PostgreSQL comparison tests](../../integration/pgcompat/README.md).
