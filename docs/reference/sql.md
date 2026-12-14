# SQL reference

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Executable SQL dialect shared by `sql/driver` and `pgwire`. Syntax not listed
here is unsupported.

## Lexical rules and statements

- Keywords are case-insensitive; identifiers are case-sensitive (`"..."`
  preserves reserved text); strings are single-quoted; comments use `--` and
  `/* ... */`.
- Native placeholder is `?`; `pgwire` rewrites `$1`…`$32767` to `?`.
- Operators: `= != <> < <= > >= @> ==> + - * / % || :: -> ->>` plus regex
  (`~`, `~*`, `!~`, `!~*`, `SIMILAR TO`) and JSONB (`?`, `?|`, `?&`).

| Family | Statements |
| --- | --- |
| Query | `SELECT`, `VALUES`, `TABLE`, `UNION`, `INTERSECT`, `EXCEPT`, `EXPLAIN [ANALYZE]` |
| DML | `INSERT` (`OVERRIDING {SYSTEM\|USER} VALUE`, `ON CONFLICT`), `UPDATE` (`UPDATE ... FROM`), `DELETE` (`DELETE ... USING`), `MERGE INTO`, `RETURNING`, modifying CTEs |
| DDL & Maintenance | `CREATE [TEMP] TABLE [AS SELECT]`, `ALTER TABLE`, `DROP TABLE [CASCADE\|RESTRICT]`, `TRUNCATE`, `CREATE [UNIQUE] INDEX [... USING tin\|hnsw\|gin\|gist]`, `DROP INDEX`, `CREATE [OR REPLACE] VIEW`, `DROP VIEW`, `CREATE`/`REFRESH`/`DROP MATERIALIZED VIEW`, `CREATE`/`ALTER`/`DROP SEQUENCE`, `CREATE`/`DROP EXTENSION`, `CREATE [OR REPLACE]`/`DROP FUNCTION` (`LANGUAGE sql`/`plpgsql`/`wasm`), `ANALYZE` |
| Roles & RBAC | `CREATE`/`ALTER`/`DROP ROLE` (`USER`), `GRANT`, `REVOKE`, `SET ROLE`, `RESET ROLE` |
| Wire & Tx | `BEGIN`/`START TRANSACTION`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `ROLLBACK TO`, transactional DDL, `pgwire` `COPY ... FROM STDIN / TO STDOUT`, `pgwire` `LISTEN`/`UNLISTEN`/`NOTIFY` & `pg_notify()` |

Transactional DDL (`CREATE`/`ALTER`/`DROP TABLE`/`INDEX`/`VIEW`/`SEQUENCE`,
`TRUNCATE`) is supported inside explicit transaction blocks (with `SAVEPOINT` /
`ROLLBACK TO` and `READ ONLY` `25006` refusal) on both embedded `sql/driver` and
the RF3 cluster gateway.

## DDL: tables, indexes, and views

```sql
CREATE TABLE accounts (
    id STRING PRIMARY KEY,
    profile.name STRING NOT NULL,
    balance NUMERIC DEFAULT 0 CHECK (balance >= 0),
    active BOOLEAN NULL,
    tags ARRAY,
    metadata OBJECT
);
ALTER TABLE accounts ADD COLUMN IF NOT EXISTS profile.tier STRING NULL;
CREATE UNIQUE INDEX IF NOT EXISTS accounts_email ON accounts(profile.email);
CREATE INDEX accounts_bio_tin ON accounts(profile.bio) USING tin;
```

- **Types:** `NULL`, `BOOL`/`BOOLEAN`, `NUMBER`/`DECIMAL`/`NUMERIC`/`MONEY`/
  `FLOAT`/`REAL`/`DOUBLE`, `INTEGER`/`INT`/`INT2`/`INT4`/`INT8`/`BIGINT`/
  `SMALLINT`/`TINYINT`/`OID`, `SMALLSERIAL`/`SERIAL`/`BIGSERIAL`,
  `STRING`/`TEXT`/`VARCHAR`/`CLOB`/`CHAR`/`NAME`, `ARRAY` (and `type[]`),
  `OBJECT`, `ANY`/`JSON`/`JSONB`.
- **Type names with string semantics:** `DATE`, `TIME`, `DATETIME`,
  `TIMESTAMP`, `TIMESTAMPTZ`, `INTERVAL`, `UUID`, `BYTEA`, `INET`, `CIDR`,
  `MACADDR`, and `XML` are accepted and declare a `STRING` column: the value is
  a JSON string, compared and ordered as text, and never validated as a date,
  time, UUID, byte, or address value on write. Scalar functions such as
  `now()`, `current_date`, `to_timestamp(seconds)`, and timestamp-interval
  arithmetic produce and parse such strings when they are evaluated.
  `to_timestamp` takes seconds since 1970-01-01 00:00:00 UTC, rounds to the
  microsecond as PostgreSQL does, and covers years 1 through 9999; the
  `to_timestamp(text, text)` form is not supported. `JSONB` declares `ANY` and keeps
  the JSON text as written. `BLOB`/`BINARY`/`VARBINARY`, `ENUM`, `NVARCHAR`,
  `RECORD`/`STRUCT`, and `GEOMETRY`/`GEOGRAPHY`/`POINT` are refused by name.
- **Table constraints & DDL:** Composite primary keys (up to 8 columns),
  `UNIQUE`, `DEFAULT`, `CHECK` (`23514`), `FOREIGN KEY ... REFERENCES` (all 5
  `ON DELETE`/`ON UPDATE` actions: `NO ACTION`, `RESTRICT`, `CASCADE`,
  `SET NULL`, `SET DEFAULT`, atomic multi-table and `SAVEPOINT` enforcement,
  `DROP TABLE CASCADE|RESTRICT`, `pgwire` SQLSTATE `23503`), bi-temporal
  `DATERANGE` `EXCLUDE USING gist` (`.vrng`, SQLSTATE `23P01`),
  `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`, `GENERATED ALWAYS AS (...)
  STORED` columns, session-scoped `CREATE TEMP TABLE ... ON COMMIT PRESERVE ROWS
  | DELETE ROWS | DROP`, `ALTER TABLE` (`ADD`/`DROP`/`RENAME`/`SET TYPE`/
  `SET NOT NULL`/`DROP NOT NULL`/`SET DEFAULT`/`DROP DEFAULT`/
  `ADD CONSTRAINT CHECK`/`RENAME TO`), and `CREATE TABLE ... AS SELECT`.
  These are the embedded engine's; the cluster endpoint accepts a narrower
  set and refuses the rest by name
  ([cluster DDL](../api/pgwire.md#protocol-timeouts-and-live-introspection)).
  `CREATE INDEX` parses `WHERE`, expression keys, `INCLUDE`, and
  `DESC`/`NULLS` and wires specialized SIMD index engines (`USING tin`, HNSW
  `.vhnsw`, BGE-M3 `SPARSEVEC` `.vspv`, PG FTS `.vfts`, `pg_trgm` `.vtrgm`,
  and `DATERANGE` `.vrng`). Locale collations are unsupported.
- **Extensions & functions:** Compile-time zero-alloc `CREATE`/`DROP EXTENSION`
  (`ext/`: `uuid-ossp`, `pgcrypto`, `citext`, `pg_trgm`, `pg_stat_statements`,
  `vector`, `unaccent`, `fuzzystrmatch`, `btree_gist`, `plpgsql`), zero-alloc
  `LANGUAGE sql` / `LANGUAGE plpgsql` stored functions (`internal/sqlfunc`), and
  zero-alloc batched columnar TinyGo WASM 2.0 + SIMD JIT UDFs
  (`internal/wasmext`, `sdk/wasmext`).
- **Sequences:** Durable `CREATE`/`ALTER`/`DROP SEQUENCE` with `nextval()`,
  `currval()`, `setval()`, and `lastval()`, backing `SMALLSERIAL`/`SERIAL`/
  `BIGSERIAL` and `GENERATED ... AS IDENTITY` columns.
- **Exact indexes:** 1–8 scalar paths (`store.MaxIndexColumns = 8`), supporting
  composite leftmost-prefix scans, multi-probe `IN` index scans, and zero-alloc
  INLJ streaming joins (indexes null; omits missing paths and containers; unique
  rejects duplicate tuples that contain no null).
- **Full-text (`USING tin` & PG FTS):** Single string path for `==>` and
  `SCORE()` (max 64 per collection; `UNIQUE` refused; incremental `.tin`
  sidecar; SIMD AVX2/NEON, Block-Max WAND Top-K & JOIN pushdown; distributed
  `==>`/`SCORE()` with exact global BM25 in RF3 gateway), plus PostgreSQL FTS
  (`to_tsvector`, `ts_rank_cd`, `tsvector_to_array`, `@@`, `.vfts` Portuguese
  `TIN`). See [search](../api/search.md).
- **Views, materialized views, and `ANALYZE`:** Durable read-only
  `CREATE [OR REPLACE] VIEW` (no params; expansion cap: depth 32, 1,024 refs,
  16 MiB), durable `CREATE`/`REFRESH`/`DROP MATERIALIZED VIEW`, and `ANALYZE`
  (O(1)-memory HyperLogLog table/column statistics).
- **Roles & RBAC:** Durable `CREATE`/`ALTER`/`DROP ROLE`, `GRANT`/`REVOKE`
  table/view/sequence/schema/database privileges and role membership, and
  `SET ROLE`/`RESET ROLE` backed by lock-free COW snapshots (embedded) and
  cluster-wide durable CAS RBAC with SCRAM login, `pg_roles`, and `\du` (RF3
  gateway).

## INSERT and upsert

```sql
INSERT INTO accounts VALUES (?); -- whole JSON document
INSERT INTO accounts AS t (id, balance, active) VALUES (?, ?, TRUE)
ON CONFLICT (id) DO UPDATE SET balance = t.balance + EXCLUDED.balance
RETURNING id, balance;
```

- Supports `ON CONFLICT DO NOTHING` and `DO UPDATE` (including `WHERE`
  predicates and composite PK targets in embedded SQL; branch-aware
  `ON CONFLICT DO NOTHING/UPDATE` with global indexes in RF3 SQL).
- Qualify current-row fields with the table name/alias and incoming fields with
  `EXCLUDED`. `INSERT ... SELECT`, `INSERT ... DEFAULT VALUES`, and
  `OVERRIDING {SYSTEM | USER} VALUE` (for identity columns) are supported in
  embedded SQL.

## UPDATE, DELETE, and MERGE

```sql
UPDATE accounts AS a SET balance = a.balance + ? WHERE a.id = ? RETURNING id, balance;
DELETE FROM accounts WHERE active = FALSE ORDER BY id LIMIT 100 RETURNING id;
MERGE INTO accounts AS t USING staging AS s ON t.id = s.id
WHEN MATCHED AND s.closed THEN DELETE
WHEN MATCHED THEN UPDATE SET balance = t.balance + s.delta
WHEN NOT MATCHED THEN INSERT (id, balance) VALUES (s.id, s.delta)
RETURNING t.id, t.balance;
```

- Embedded SQL supports `UPDATE ... FROM`, `DELETE ... USING`, SQL:2003 /
  PostgreSQL 15+ `MERGE INTO` (`WHEN [NOT] MATCHED [AND ...] THEN UPDATE |
  DELETE | INSERT | DO NOTHING`), data-modifying CTEs, `ORDER BY ... LIMIT`,
  and `RETURNING`. Primary keys cannot be modified in place.
- **RF3 gateway boundary:** Standalone SQL writes support `INSERT VALUES`
  (including branch-aware `ON CONFLICT`), `INSERT ... SELECT`, and exact-PK or
  non-PK `UPDATE`/`DELETE` guarded by old-length + SHA-256 CAS fencing;
  `ORDER BY`/`LIMIT` and nested targets remain fenced on RF3 mutations.
  `RETURNING` and `BEGIN`…`COMMIT` blocks follow
  [PostgreSQL wire](../api/pgwire.md).
  Interactive multi-shard transactions with HLC global MVCC live in
  `internal/distributedtxn`.

## SELECT, expressions, and predicates

```sql
WITH [RECURSIVE] ...
SELECT [ALL | DISTINCT [ON (...)]] projection [, ...]
[FROM relation] [WHERE predicate] [GROUP BY ...] [HAVING predicate]
[WINDOW name AS (...)] [ORDER BY key [ASC|DESC] [NULLS FIRST|LAST]]
[LIMIT n] [OFFSET n] [FOR {UPDATE | NO KEY UPDATE | SHARE | KEY SHARE} [OF table, ...] [NOWAIT | SKIP LOCKED]];
```

- **Paths & JSON:** Dotted/bracket paths (`profile.name`, `items[0]`,
  `"$doc"`), `->`/`->>`, JSONB `?`/`?|`/`?&`/`jsonb_set`, `ARRAY[...]`/`ANY`/
  `ALL` (over a placeholder, a literal, a path, or a computed array such as
  `string_to_array(...)` or `tsvector_to_array(...)`), row-value comparisons.
- **`unnest`:** `unnest(array_expr [, ...]) [WITH ORDINALITY] [AS a [(c, ...)]]`
  as a FROM item reads earlier FROM items (implicitly `LATERAL`; also
  `CROSS JOIN LATERAL` and `LEFT JOIN LATERAL ... ON true`), placeholders such
  as `?::text[]`, and outer columns inside a correlated scalar subquery.
  Several arguments are zipped and NULL-padded. A single-argument `unnest(...)`
  as a whole SELECT item expands each row like the equivalent lateral FROM
  item; it must be a `GROUP BY` key in an aggregated SELECT. NULL and empty
  arrays produce no rows.
- **Expressions:** Exact decimal arithmetic (`+ - * / %`), `||`, `CAST`/
  `::` (`TEXT`, `BOOL`, `NUMERIC`, `JSON`), `CASE` (≤1,024 arms per statement;
  searched `WHEN` conditions accept comparisons, `IN`, `LIKE`/`ILIKE`, regex
  `~`/`~*`/`!~`/`!~*`, and `AND`/`OR`/`NOT`), `COALESCE`,
  `GREATEST`, `LEAST`, `NULLIF`, `TIMESTAMP`/`NOW() + INTERVAL`.
- **Aggregates:** `COUNT(*)`, `COUNT(path)`, `SUM`, `AVG`, `MIN`, `MAX` (with
  `DISTINCT` and `FILTER (WHERE ...)`), `STRING_AGG`, `ARRAY_AGG`, `JSON_AGG`/
  `JSONB_AGG`, `BOOL_AND`/`EVERY`, `BOOL_OR`. Exact decimal math (no `float64`
  rounding).
- **Predicates & 3VL:** Comparisons, `IS [NOT] NULL`, `IS [NOT] MISSING`
  (absence only), `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE/FALSE`, `IN`,
  `BETWEEN`, `@>`, `LIKE`/`ILIKE`, `==>`, `SCORE()`, `EXISTS`, scalar
  subqueries. Authored `x = NULL` is rejected. `EXISTS (subquery)` is also a
  boolean value (never NULL) in the select list, `CASE`, and under
  `NOT`/`AND`/`OR`. A correlated `EXISTS` that is not a plain equality
  semi-join (under `OR`, a non-equality correlation, a join or `unnest` in
  either query) runs once per outer row. Correlated scalar or `EXISTS`
  subqueries over `UNION`/`INTERSECT`/`EXCEPT`, and outer references more
  than one level up, are refused.
- **`DISTINCT`:** `SELECT DISTINCT` deduplicates computed outputs too, and
  with `GROUP BY`/`HAVING` it deduplicates the grouped output rows; its
  `ORDER BY` terms must appear in the select list. `DISTINCT ON (...)`
  keys are expressions, output aliases, or output ordinals; they must match
  the leftmost `ORDER BY` terms, and keys missing from `ORDER BY` extend the
  sort. Placeholders are not accepted as `DISTINCT ON` keys.
- **Joins, CTEs, sets, windows:** `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`,
  `USING`, `LATERAL`; `WITH RECURSIVE` (cap: 1,000 iters, 100,000 rows, 64 MiB);
  `UNION`/`INTERSECT`/`EXCEPT [ALL|DISTINCT]`; window functions
  (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `NTILE`, `PERCENT_RANK`,
  `CUME_DIST`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, aggregate `OVER` with
  `ROWS`/`GROUPS`/`RANGE` frames and `EXCLUDE`).
- **Virtual tables & pub/sub (`pgwire`):** `pg_stat_activity`,
  `pg_stat_statements`, `pg_stat_statements_reset()`, `pg_cancel_backend(pid)`,
  `pg_terminate_backend(pid)`, `pg_tables`, `pg_views`, `pg_indexes`,
  `pg_sequences`, and `information_schema.{tables,columns,views,sequences,
  table_constraints,key_column_usage,referential_constraints}`; asynchronous
  `LISTEN`, `UNLISTEN`, `NOTIFY`, and `pg_notify(channel, payload)` (wired in
  `pgwire` only).

## Limits and unsupported families

- **Limits:** SQL ≤16 MiB; ≤65,536 params (32,767 in `pgwire`); depth 64
  (subqueries 32); ≤1,024 items/list; savepoints ≤64; Tx ≤64 docs/table, ≤16
  tables / 256 docs / ~64 MiB; default result 100,000 rows / 64 MiB.
- **Unsupported:** `REPLACE`, file-path `COPY`, `VACUUM`, `REINDEX`, `CLUSTER`,
  `LOCK`, `CALL`, `DO`, `COMMENT`, SQL-level `PREPARE`/`EXECUTE`/`DEALLOCATE`,
  SQL cursors (`DECLARE`/`FETCH`/`MOVE`), stored procedures, triggers, and
  collations (`LISTEN`/`UNLISTEN`/`NOTIFY` are `pgwire`-only and refused in
  embedded `database/sql`).
- **Property graphs:** `CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH` parse
  (SQL:2023 SQL/PGQ element tables with `KEY`, `SOURCE`/`DESTINATION KEY ...
  REFERENCES`, `LABEL`, `DEFAULT LABEL` and `PROPERTIES`, plus a per-element
  `WHERE` filter, `LABEL COLUMN`, edge `VALID FROM`, and a trailing
  `WITH (...)`), and execution is refused with `0A000` in embedded
  `database/sql`, `pgwire`, and the cluster endpoint.

## Source map

- Parser: [sql/parser.go](../../sql/parser.go), [sql/lexer.go](../../sql/lexer.go), [sql/parse_dml.go](../../sql/parse_dml.go), [sql/parse_ddl.go](../../sql/parse_ddl.go), [sql/merge.go](../../sql/merge.go), [sql/parse_sequence.go](../../sql/parse_sequence.go), [sql/parse_rbac.go](../../sql/parse_rbac.go), [sql/property_graph.go](../../sql/property_graph.go)
- Execution & RF3: [sql/driver/write.go](../../sql/driver/write.go), [sql/driver/tx.go](../../sql/driver/tx.go), [sql/driver/foreign_key.go](../../sql/driver/foreign_key.go), [sql/driver/matview.go](../../sql/driver/matview.go), [sql/driver/analyze.go](../../sql/driver/analyze.go), [sql/driver/rbac.go](../../sql/driver/rbac.go), [gateway/replicated_sql_dml.go](../../gateway/replicated_sql_dml.go), [gateway/replicated_sql_transaction.go](../../gateway/replicated_sql_transaction.go)
