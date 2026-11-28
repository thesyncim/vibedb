# SQL workload compatibility tracker

[Documentation](../README.md) / [SQL reference](../reference/sql.md)

Tracks PostgreSQL-style application SQL capabilities against VibeDB's bounded
dialect. The [gap corpus](../../internal/conformance/sql_workload.go) defines
the remaining reduced statements (currently 2: `composite_conflict_target` and
file-path/SQL `copy`) that `sql/driver` verifies remain explicitly refused until
implemented with full semantics, metadata, and atomicity tests.

## Implemented capabilities

- **DDL, types & constraints:** Composite primary keys (up to 4 columns),
  `TIMESTAMP`/`INTERVAL`, `SMALLSERIAL`/`SERIAL`/`BIGSERIAL`,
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
- **Upserts (`ON CONFLICT`):** Primary-key `DO NOTHING` and `DO UPDATE`
  (including `WHERE` predicates and branch-aware global-index maintenance in
  embedded and RF3 SQL).
- **Distributed reads, DML & `pgwire` parity:** Coordinator-side evaluation
  over bounded shard source relations for non-colocated joins, CTEs, windows,
  `UNION`, `HAVING`, and global aggregates, plus RF3 distributed DML (non-PK
  `UPDATE`/`DELETE`, `INSERT ... SELECT` with CAS fencing) and `pgwire`
  `COPY ... FROM STDIN / TO STDOUT`, `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`,
  and ORM/`psql` catalog introspection (`pg_sequences`, `information_schema.*`).

## Remaining tracked gaps

| Gap ID / Area | Missing capability | Scope required |
| --- | --- | --- |
| `composite_conflict_target` | Multi-column `ON CONFLICT (a, b)` targets | Composite conflict-target resolution in embedded & RF3 upsert paths |
| `copy` | Embedded SQL `COPY` (`database/sql`) | Wire `COPY ... FROM STDIN / TO STDOUT` is supported in `pgwire`; file-path and embedded SQL `COPY` remain refused |
| Row locking | `FOR UPDATE`, `SKIP LOCKED` | Row-level locking with real concurrency semantics |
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
