# SQL workload compatibility tracker

[Documentation](../README.md) / [SQL reference](../reference/sql.md)

Tracks PostgreSQL-style application SQL capabilities against VibeDB's bounded
dialect. The [gap corpus](../../internal/conformance/sql_workload.go) defines
the remaining reduced statements (currently 2: `non_primary_key_conflict_target`
and `database_sql_copy`) that `sql/driver` verifies remain explicitly refused
until implemented with full semantics, metadata, and atomicity tests. The
capabilities below are the embedded `sql/driver` engine's; the cluster
endpoint's narrower surface is in [PostgreSQL wire](../api/pgwire.md).

## Implemented capabilities

- **DDL, types & constraints:** Composite primary keys (up to 4 columns),
  `TIMESTAMP`/`INTERVAL` type names (string-valued; see
  [types](../reference/sql.md)), `SMALLSERIAL`/`SERIAL`/`BIGSERIAL`,
  `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`, `GENERATED ALWAYS AS (...)
  STORED`, `DEFAULT`, `CHECK` (`23514`), `FOREIGN KEY ... REFERENCES` (all 5
  `ON DELETE`/`ON UPDATE` actions, `SAVEPOINT` atomicity, `DROP TABLE
  CASCADE|RESTRICT`, `23503`), durable sequences (`CREATE`/`ALTER`/`DROP
  SEQUENCE`, `nextval`/`currval`/`setval`/`lastval`), full `ALTER TABLE`
  column/constraint mutations, `CREATE [OR REPLACE] VIEW`, materialized views,
  `ANALYZE`, extended indexes (`WHERE`, expression, `INCLUDE`, `DESC`/`NULLS`),
  and durable SQL roles/table-level RBAC.
- **Conditional & null-safe expressions:** `COALESCE`, `GREATEST`, `LEAST`,
  `NULLIF`, `IS [NOT] TRUE/FALSE`, `IS [NOT] DISTINCT FROM` (up to 1,024
  variadic args; exact numeric, text, and Boolean domains).
- **Ordering, projection & relational DML:** `NULLS FIRST/LAST`, computed
  `ORDER BY`, scalar `WHERE` before grouping, relation wildcards with computed
  outputs, hidden `HAVING` aggregates, `DISTINCT ON`, extended aggregates
  (`FILTER`, `STRING_AGG`, `ARRAY_AGG`, `JSON_AGG`/`JSONB_AGG`), `UPDATE ...
  FROM`, `DELETE ... USING`, modifying CTEs, `INSERT ... SELECT`, and
  `MERGE INTO`.
- **Upserts (`ON CONFLICT`):** `DO NOTHING` and `DO UPDATE` on the declared
  primary key, single or composite (including `WHERE` predicates and
  branch-aware global-index maintenance in embedded and RF3 SQL).
- **Row locking:** `SELECT ... FOR UPDATE / NO KEY UPDATE / SHARE / KEY SHARE`
  with `NOWAIT` and `SKIP LOCKED` in the embedded engine.
- **Distributed reads, DML & `pgwire` parity:** Coordinator-side evaluation
  over bounded shard source relations for non-colocated joins, CTEs, windows,
  `UNION`, `HAVING`, and global aggregates, plus RF3 distributed DML (non-PK
  `UPDATE`/`DELETE`, `INSERT ... SELECT` with CAS fencing) and `pgwire`
  `COPY ... FROM STDIN / TO STDOUT`, `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`,
  and ORM/`psql` catalog introspection (`pg_sequences`, `information_schema.*`).

## Remaining tracked gaps

| Gap ID / Area | Missing capability | Scope required |
| --- | --- | --- |
| `non_primary_key_conflict_target` | `ON CONFLICT` on columns other than the declared primary key (a secondary unique key) | Unique-index conflict arbitration in embedded and RF3 upsert paths |
| `database_sql_copy` | `COPY` through `database/sql` | `database/sql` has no copy channel; `pgwire` implements `COPY ... FROM STDIN / TO STDOUT`, and file-path `COPY` is refused everywhere |
| Cluster row locking | `FOR UPDATE` takes no lock on the cluster endpoint | Admitted only in a SERIALIZABLE block, whose commit validates the rows read; `NOWAIT` and `SKIP LOCKED` are refused there |
| Procedural & collations | Stored procedures, triggers, collations | Procedural runtime, trigger execution, locale collations |
| Excluded | PostgreSQL FTS (`tsvector`/`tsquery`) | VibeDB uses its own `USING tin` / `==>` / `SCORE()` surface ([search](../api/search.md)) |

## Validation

```sh
go test ./sql ./query ./sql/driver ./pgwire ./gateway ./shardservice ./cmd/vibedb-sql-audit
go test ./sql/driver -run TestSQLWorkloadCompatibilityTrackedGapsRemainExplicit
```

To audit a Go/SQL codebase against VibeDB's dialect, run:

```sh
go run ./cmd/vibedb-sql-audit -repo /path/to/repo -roots .
```
