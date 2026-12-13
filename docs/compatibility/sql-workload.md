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

- **DDL, types & constraints:** Composite primary keys and exact indexes (up to
  8 columns), transactional DDL (`BEGIN ... COMMIT`/`ROLLBACK`/`SAVEPOINT`),
  `TIMESTAMP`/`INTERVAL` type names (string-valued; see
  [types](../reference/sql.md)), `SMALLSERIAL`/`SERIAL`/`BIGSERIAL`,
  `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`, `GENERATED ALWAYS AS (...)
  STORED`, `DEFAULT`, `CHECK` (`23514`), `FOREIGN KEY ... REFERENCES` (all 5
  `ON DELETE`/`ON UPDATE` actions, `SAVEPOINT` atomicity, `DROP TABLE
  CASCADE|RESTRICT`, `23503`), bi-temporal `DATERANGE` `EXCLUDE USING gist`
  (`.vrng`, SQLSTATE `23P01`), durable sequences (`CREATE`/`ALTER`/`DROP
  SEQUENCE`, `nextval`/`currval`/`setval`/`lastval`), full `ALTER TABLE`
  column/constraint mutations, `CREATE [OR REPLACE] VIEW`, materialized views,
  session temp tables (`ON COMMIT`), `ANALYZE`, extended indexes (`WHERE`,
  expression, `INCLUDE`, `DESC`/`NULLS`), built-in `ext/` extensions,
  `LANGUAGE sql`/`plpgsql` (`internal/sqlfunc`) and TinyGo WASM UDFs
  (`internal/wasmext`), PG16 `pg_dump` + `vibedb import` (`internal/pgdump`),
  and durable SQL roles/RBAC (embedded and cluster-wide CAS RBAC).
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
  (with `OF <tables>`, `NOWAIT`, and `SKIP LOCKED`) in both the embedded engine
  and the RF3 cluster gateway (Op-18 linearizable shard-leader locks, Wait-Die
  `40P01`, `lock_timeout` `55P03`, savepoint release, and failover digest-CAS).
- **Search, vector, hybrid & PG FTS:** `USING tin` / `==>` / `SCORE()` (with
  Top-K Block-Max WAND and JOIN pushdown), PostgreSQL FTS (`to_tsvector` /
  `ts_rank_cd` / `@@`, `.vfts` Portuguese `TIN`), SIMD HNSW (`.vhnsw`
  `F32`/`SQ8`/`SQ4` + distributed scatter-gather), BGE-M3 `SPARSEVEC` (`.vspv`)
  + ColBERT `MaxSim` (`.vcolb`) + 4-signal `RRF`, and `pg_trgm` BP128 (`.vtrgm`).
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
| Triggers & collations | `CREATE TRIGGER`, locale collations | Trigger execution engine and ICU/locale collation sorting |

## Validation

```sh
go test ./sql ./query ./sql/driver ./pgwire ./gateway ./shardservice ./cmd/vibedb-sql-audit
go test ./sql/driver -run TestSQLWorkloadCompatibilityTrackedGapsRemainExplicit
```

To audit a Go/SQL codebase against VibeDB's dialect, run:

```sh
go run ./cmd/vibedb-sql-audit -repo /path/to/repo -roots .
```
