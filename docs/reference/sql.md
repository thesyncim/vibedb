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
| DDL & Maintenance | `CREATE TABLE [AS SELECT]`, `ALTER TABLE`, `DROP TABLE [CASCADE\|RESTRICT]`, `TRUNCATE`, `CREATE [UNIQUE] INDEX [... USING tin]`, `DROP INDEX`, `CREATE [OR REPLACE] VIEW`, `DROP VIEW`, `CREATE`/`REFRESH`/`DROP MATERIALIZED VIEW`, `CREATE`/`ALTER`/`DROP SEQUENCE`, `ANALYZE` |
| Roles & RBAC | `CREATE`/`ALTER`/`DROP ROLE` (`USER`), `GRANT`, `REVOKE`, `SET ROLE`, `RESET ROLE` |
| Wire & Tx | `BEGIN`/`START TRANSACTION`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `ROLLBACK TO`, `pgwire` `COPY ... FROM STDIN / TO STDOUT`, `pgwire` `LISTEN`/`UNLISTEN`/`NOTIFY` & `pg_notify()` |

DDL cannot run inside a transaction and operates on one object per statement.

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
  `now()`, `current_date`, and timestamp-interval arithmetic produce and parse
  such strings when they are evaluated. `JSONB` declares `ANY` and keeps
  the JSON text as written. `BLOB`/`BINARY`/`VARBINARY`, `ENUM`, `NVARCHAR`,
  `RECORD`/`STRUCT`, and `GEOMETRY`/`GEOGRAPHY`/`POINT` are refused by name.
- **Table constraints & DDL:** Composite primary keys (up to 4 columns),
  `UNIQUE`, `DEFAULT`, `CHECK` (`23514`), `FOREIGN KEY ... REFERENCES` (all 5
  `ON DELETE`/`ON UPDATE` actions: `NO ACTION`, `RESTRICT`, `CASCADE`,
  `SET NULL`, `SET DEFAULT`, atomic multi-table and `SAVEPOINT` enforcement,
  `DROP TABLE CASCADE|RESTRICT`, `pgwire` SQLSTATE `23503`),
  `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`, `GENERATED ALWAYS AS (...)
  STORED` columns, `ALTER TABLE` (`ADD`/`DROP`/`RENAME`/`SET TYPE`/
  `SET NOT NULL`/`DROP NOT NULL`/`SET DEFAULT`/`DROP DEFAULT`/
  `ADD CONSTRAINT CHECK`/`RENAME TO`), and `CREATE TABLE ... AS SELECT`.
  These are the embedded engine's; the cluster endpoint accepts a narrower
  set and refuses the rest by name
  ([cluster DDL](../api/pgwire.md#protocol-timeouts-and-live-introspection)).
  `CREATE INDEX` parses `WHERE`, expression keys, `INCLUDE`, and
  `DESC`/`NULLS` but builds an ordinary exact index: an expression key indexes
  its first referenced path, and the predicate, covering list, and ordering are
  not stored. Collations are unsupported.
- **Sequences:** Durable `CREATE`/`ALTER`/`DROP SEQUENCE` with `nextval()`,
  `currval()`, `setval()`, and `lastval()`, backing `SMALLSERIAL`/`SERIAL`/
  `BIGSERIAL` and `GENERATED ... AS IDENTITY` columns.
- **Exact indexes:** 1–4 scalar paths (indexes null; omits missing paths and
  containers; unique rejects duplicate tuples that contain no null).
- **Full-text (`USING tin`):** Single string path for `==>` and `SCORE()` (max
  64 per collection; `UNIQUE` refused; incremental `.tin` sidecar; SIMD AVX2/NEON
  and Block-Max WAND; distributed `==>`/`SCORE()` with exact global BM25 in
  RF3 gateway). See [search](../api/search.md).
- **Views, materialized views, and `ANALYZE`:** Durable read-only
  `CREATE [OR REPLACE] VIEW` (no params; expansion cap: depth 32, 1,024 refs,
  16 MiB), durable `CREATE`/`REFRESH`/`DROP MATERIALIZED VIEW`, and `ANALYZE`
  (O(1)-memory HyperLogLog table/column statistics).
- **Roles & RBAC:** Durable `CREATE`/`ALTER`/`DROP ROLE`, `GRANT`/`REVOKE`
  table-level privileges (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`,
  `ALL`) and role membership, and `SET ROLE`/`RESET ROLE` backed by lock-free
  COW snapshots.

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
  `BEGIN`…`COMMIT` on the cluster's PostgreSQL endpoint commits as one
  request-ledger write program
  ([interactive transactions](../design/distributed-transactions.md#interactive-transactions)).

## SELECT, expressions, and predicates

```sql
WITH [RECURSIVE] ...
SELECT [ALL | DISTINCT [ON (...)]] projection [, ...]
[FROM relation] [WHERE predicate] [GROUP BY ...] [HAVING predicate]
[WINDOW name AS (...)] [ORDER BY key [ASC|DESC] [NULLS FIRST|LAST]]
[LIMIT n] [OFFSET n] [FOR UPDATE | FOR SHARE];
```

- **Paths & JSON:** Dotted/bracket paths (`profile.name`, `items[0]`,
  `"$doc"`), `->`/`->>`, JSONB `?`/`?|`/`?&`/`jsonb_set`, `ARRAY[...]`/`ANY`/
  `ALL`/`UNNEST`, row-value comparisons.
- **Expressions:** Exact decimal arithmetic (`+ - * / %`), `||`, `CAST`/
  `::` (`TEXT`, `BOOL`, `NUMERIC`, `JSON`), `CASE` (≤1,024 arms per statement), `COALESCE`,
  `GREATEST`, `LEAST`, `NULLIF`, `TIMESTAMP`/`NOW() + INTERVAL`.
- **Aggregates:** `COUNT(*)`, `COUNT(path)`, `SUM`, `AVG`, `MIN`, `MAX` (with
  `DISTINCT` and `FILTER (WHERE ...)`), `STRING_AGG`, `ARRAY_AGG`, `JSON_AGG`/
  `JSONB_AGG`, `BOOL_AND`/`EVERY`, `BOOL_OR`. Exact decimal math (no `float64`
  rounding).
- **Predicates & 3VL:** Comparisons, `IS [NOT] NULL`, `IS [NOT] MISSING`
  (absence only), `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE/FALSE`, `IN`,
  `BETWEEN`, `@>`, `LIKE`/`ILIKE`, `==>`, `SCORE()`, `EXISTS`, scalar
  subqueries. Authored `x = NULL` is rejected.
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

## Source map

- Parser: [sql/parser.go](../../sql/parser.go), [sql/lexer.go](../../sql/lexer.go), [sql/parse_dml.go](../../sql/parse_dml.go), [sql/parse_ddl.go](../../sql/parse_ddl.go), [sql/merge.go](../../sql/merge.go), [sql/parse_sequence.go](../../sql/parse_sequence.go), [sql/parse_rbac.go](../../sql/parse_rbac.go)
- Execution & RF3: [sql/driver/write.go](../../sql/driver/write.go), [sql/driver/tx.go](../../sql/driver/tx.go), [sql/driver/foreign_key.go](../../sql/driver/foreign_key.go), [sql/driver/matview.go](../../sql/driver/matview.go), [sql/driver/analyze.go](../../sql/driver/analyze.go), [sql/driver/rbac.go](../../sql/driver/rbac.go), [gateway/replicated_sql_dml.go](../../gateway/replicated_sql_dml.go), [gateway/replicated_sql_transaction.go](../../gateway/replicated_sql_transaction.go)
