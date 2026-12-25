# SQL reference

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

VibeDB accepts a subset of PostgreSQL syntax. Choose the [Go API](../api/sql.md)
or a [PostgreSQL client](../api/pgwire.md) before testing your queries.
Results on this page were read with psql from an embedded
[PostgreSQL endpoint](../api/pgwire.md#start-a-server) over a file
catalog. In its default mode a string column prints with JSON quotes,
as in `"a1"`.

**Check these differences first.**

| Difference | What happens |
| --- | --- |
| Unique keys in memory | An insert into a memory or temporary table with a `UNIQUE` key reads the table's rows once per statement to index that key. A one-row insert still costs time in proportion to the table. |
| Dates and UUIDs | [`DATE`, `TIME`, `INTERVAL`, `UUID` and `BYTEA` columns](#column-types) check input as PostgreSQL does but store the output text: `'January 5, 2024'` in a `DATE` column reads back as `2024-01-05`. Comparisons and ordering use text rules. |
| Memory sessions | Role DDL, `CREATE FUNCTION` other than a trigger function, and `USING gin` and `USING gist` indexes need a file catalog. |
| RF3 cluster | Accepts fewer schema changes than embedded sessions. |

Check the [limits](#limits-and-unsupported-families) before migrating.

| Task | Start here |
| --- | --- |
| Define a schema | [Column types, constraints and indexes](#ddl-tables-indexes-and-views) |
| Write rows | [Insert or upsert](#insert-and-upsert) · [Update, delete or merge](#update-delete-and-merge) |
| Read rows | [SELECT](#select-expressions-and-predicates) · [Graph queries](#property-graphs) · [Streaming](#distributed-result-streaming) |
| Run several statements | [Procedures and cursors](procedures.md) |
| Enforce rules on writes | [Triggers and transition tables](triggers.md) |
| Port an application | [Limits](#limits-and-unsupported-families) · [Test a workload](../compatibility/sql-workload.md) |

## Lexical rules and statements

Bind values with `?` in Go. A PostgreSQL client sends `$1`, `$2` and so
on through `$32767`. The wire server rewrites these to native parameters.
Inside a procedure, `$1` refers to an argument of the routine or dynamic
command.

Keywords ignore case. Identifiers are case-sensitive. Double quotes
let you use reserved words as names. Single quotes delimit strings.
Use `--` for line comments and `/* ... */` for block comments.

### Transactions and schema changes

In a PostgreSQL client, open a transaction with `BEGIN` or
`START TRANSACTION`. Finish with `COMMIT` or `ROLLBACK`. In Go, use
`vibedb.WithTx` or the transaction methods on your connection. A native
Go session does not accept `BEGIN` or `ROLLBACK` as SQL text.
`ROLLBACK` with no open transaction returns `25P01`.

Embedded sessions and RF3 both support transactional
table, index, view and sequence DDL, including `TRUNCATE`. In a read-only
transaction a schema write fails with `25006`. Procedure and trigger
definitions have separate rules below.

```sql
BEGIN;
CREATE TABLE scores (player INTEGER PRIMARY KEY, points INTEGER);
SAVEPOINT trial;
INSERT INTO scores (player, points) VALUES (7, 25);
ROLLBACK TO trial;
RELEASE trial;
COMMIT;
SELECT COUNT(*) FROM scores;
```

The table survives with zero rows. The savepoint came after table creation
and before the insert. See [transactions](../transactions.md) for Go error
handling and multi-shard writes.

## DDL: tables, indexes, and views

The examples in this section and the next share one table. Its primary
key identifies an account. The default supplies a starting balance and
the check prevents an overdraft.

```sql
CREATE TABLE accounts (
    id STRING PRIMARY KEY,
    balance NUMERIC DEFAULT 0 CHECK (balance >= 0),
    active BOOLEAN NULL,
    email TEXT,
    bio TEXT,
    tags ARRAY,
    metadata OBJECT
);
ALTER TABLE accounts ADD COLUMN IF NOT EXISTS tier STRING NULL;
CREATE UNIQUE INDEX IF NOT EXISTS accounts_email ON accounts(email);
CREATE INDEX accounts_bio_tin ON accounts(bio) USING tin;
```

`ADD COLUMN` with a `DEFAULT` gives every existing row the value, as in
PostgreSQL. The default runs once per row, so `nextval()` and
`gen_random_uuid()` differ between rows and `now()` does not. `SERIAL` and
identity columns number the existing rows. A row that breaks the column's
type, `NOT NULL`, `CHECK` or foreign key refuses the `ALTER`. A crash leaves
the table with the whole change or without it. On a cluster table the
default is evaluated once for all existing rows, and `SERIAL`, identity,
`nextval()` and a column `CHECK` are refused.

### Column types

| Stored value | Accepted declarations |
| --- | --- |
| Null | `NULL` |
| Boolean | `BOOL`, `BOOLEAN` |
| Number | `NUMBER`, `DECIMAL`, `NUMERIC`, `MONEY`, `FLOAT`, `REAL`, `DOUBLE` |
| `smallint` (int2) | `SMALLINT`, `INT2`, `TINYINT`* |
| `integer` (int4) | `INTEGER`, `INT`, `INT4` |
| `bigint` (int8) | `BIGINT`, `INT8`, `OID`* |
| Sequence-backed integer | `SMALLSERIAL`, `SERIAL`, `BIGSERIAL` |
| Text | `STRING`, `TEXT`, `VARCHAR`, `CLOB`, `CHAR`, `NAME` |
| Structured data | `ARRAY`, `type[]`, `OBJECT` |
| Any JSON value | `ANY`, `JSON`, `JSONB` |

Any other type name fails with PostgreSQL's `42704` (`type "widget" does
not exist`). `NUMBER`, `STRING`, `CLOB`, `DATETIME`, `ARRAY`, `OBJECT`,
`ANY`, `TINYINT` and `OID` are vibedb aliases that PostgreSQL does not
accept. `TINYINT` is `smallint`; `OID` is `bigint`, not PostgreSQL's
unsigned `oid`. `BLOB`, `ENUM`, `NVARCHAR`, `RECORD`, `STRUCT`, `GEOMETRY`
and `GEOGRAPHY` also report `42704`, with the reason in the hint. `POINT`
reports `0A000`.

#### Lengths and precisions

`VARCHAR(n)`, `CHAR(n)` and `NUMERIC(p,s)` columns follow PostgreSQL's
assignment rules on every write path, and the catalogs report the modifier.

- Text with more than `n` characters fails with `22001`. Trailing spaces past
  `n` are cut instead. Bare `CHAR` is `CHAR(1)`.
- `CHAR(n)` stores no trailing spaces. Comparisons and `length()` give
  PostgreSQL's results; a result shows the value without PostgreSQL's padding.
- `NUMERIC(p,s)` rounds to `s` decimals, ties away from zero, and shows all of
  them: `1.005` in a `NUMERIC(5,2)` is `1.01`, and `7` is `7.00`. A value that
  does not fit fails with `22003`. The scale can be negative.
- `NUMERIC` also takes numbers written as text. `NaN` and infinity are refused.

#### Integer widths

`SMALLINT`, `INTEGER` and `BIGINT` columns are PostgreSQL's int2, int4 and
int8. The wire, `pg_attribute` and `format_type` report the declared width.
`SERIAL` is int4, `SMALLSERIAL` is int2 and `BIGSERIAL` is int8. Every
write path assigns values with PostgreSQL's rules: INSERT, UPDATE, COPY,
streamed `INSERT ... SELECT`, defaults and `ALTER COLUMN ... TYPE`, on
local, temporary, columnar and cluster tables.

- A number with a fraction rounds to the nearest integer, ties away from
  zero: `1.5` stores 2, `-2.5` stores −3.
- Text goes through the integer input function: `' 7 '` stores 7, `'0x10'`
  stores 16, and `'1.5'` reports `22P02`.
- A value outside the width reports `22003` (`smallint out of range`).
  This includes narrowing an existing column with `ALTER COLUMN ... TYPE`.
- Integer arithmetic keeps the wider operand's width and is range checked:
  `int2 + int2` is int2, `int4 * int4` is int4. `abs` keeps its argument's
  type, so `abs(-32768::int2)` reports `22003`.
- `SUM` over int2 or int4 is int8. `SUM` over int8 is numeric and never
  overflows. `AVG` over any integer is numeric.

An integer column declared in a table-schema file has no SQL width and is
int8.

On a cluster table, `SERIAL`, `SMALLSERIAL` and `IDENTITY` integer columns
are int8. Their values come from a 63-bit cluster ID generator rather than
a per-table sequence. CockroachDB makes the same choice with
`serial_normalization = rowid`.

**Check text semantics before migrating.** The declarations `DATE`,
`TIME`, `TIME WITH TIME ZONE`, `DATETIME`, `TIMESTAMP`, `TIMESTAMPTZ`,
`INTERVAL`, `UUID`, `BYTEA`, `INET`, `CIDR`, `MACADDR` and `XML` all store
JSON strings. Comparisons and ordering use text rules.

Date, time, interval, `UUID` and `BYTEA` columns check every write with
PostgreSQL's input rules and store PostgreSQL's output form:

| Type | Written | Stored |
| --- | --- | --- |
| `DATE` | `'January 5, 2024'`, `'1/5/2024'`, `'20240105'` | `2024-01-05` |
| `TIME` | `'1:02 pm'`, `'10:11:12.1234567'` | `13:02:00`, `10:11:12.123457` |
| `TIME WITH TIME ZONE` | `'10:11+02'` | `10:11:00+02` |
| `INTERVAL` | `'1 day 2 hours'`, `'P1Y2M'`, `'@ 1 day ago'` | `1 day 02:00:00`, `1 year 2 mons`, `-1 days` |
| `UUID` | `'{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}'` | `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11` |
| `BYTEA` | `'abc'`, `'\x0A0B'` | `\x616263`, `\x0a0b` |
| `TIMESTAMP`, `TIMESTAMPTZ` | `'2026-01-02 03:04:05+02'` | `2026-01-02T01:04:05.000000Z` (UTC, microseconds) |

Dates read with `DateStyle` `ISO, MDY`. Dates and timestamps cover years 1 to
9999 plus `infinity` and `-infinity`, so text order stays time order. Rejected text
fails with PostgreSQL's SQLSTATE: `22007` for text that is not the type,
`22008` for a field out of range such as `2024-02-30`, `22009` for a zone
offset beyond 15:59, `22015` for an interval field overflow, `22P02` for a
bad `UUID`, and `22023` for bad `BYTEA` hex. The message names the column
but leaves out the rejected value. A `[]byte` argument for a `BYTEA` column
is read as bytea text input, as PostgreSQL reads a text-format parameter.
A `JSON` or `JSONB` column accepts any JSON value; text that starts an
object or array and is malformed fails with `22P02`. In a `JSONB` column,
objects and arrays keep the last of duplicate keys and store numbers in
`NUMERIC` spelling (`1e2` becomes `100`). This differs from PostgreSQL in
four ways: keys are ordered by their bytes instead of shorter keys first,
output has no space after `:` and `,`, scalar text such as `5` or `nope` is
stored as a string, and a `JSON` column sorts keys and drops whitespace
instead of keeping the written text.

The current-time functions follow PostgreSQL. `now()`,
`transaction_timestamp()`, `current_timestamp`, `localtimestamp`,
`current_time`, `localtime` and `current_date` return the start of the
current transaction, the same value in every statement of a transaction
block and wherever the statement evaluates them: a column `DEFAULT`, a
`CHECK`, a trigger's statements, `INSERT ... SELECT`, `UPDATE`, `MERGE`,
`RETURNING` and subqueries. Outside a block each statement is its own
transaction. `statement_timestamp()` is the start of the current
statement. Over the PostgreSQL wire protocol that is the arrival of the
`Query` or `Execute` message, so the statements of one simple-query message
share it, and an extended-protocol transaction starts at its first `Parse`.
`clock_timestamp()` reads the clock each time it is called. The same
holds for embedded, server and RF3 cluster databases: the gateway sends
each statement's clock to the shards that evaluate it.

Timestamp arithmetic with `INTERVAL` and `to_timestamp(seconds)` work on
these values. `to_timestamp(seconds)` takes seconds since midnight UTC on
January 1, 1970, rounds to microseconds and covers years 1–9999. The
two-argument `to_timestamp(text, text)` form returns `42804`.

| Expression | Result |
| --- | --- |
| `now()` | `2026-12-18T19:58:31.634307Z` |
| `current_date` | `2026-12-18` |
| `to_timestamp(0)` | `1970-01-01T00:00:00.000000Z` |
| `now() + INTERVAL '1 day' > now()` | true |

The SQL-standard value functions are keywords, as in PostgreSQL:
`current_date`, `current_time`, `current_timestamp`, `localtime`,
`localtimestamp`, `current_user`, `current_role`, `session_user`,
`current_catalog` and `current_schema`. Write them without parentheses:
`current_date()` is a syntax error (`42601`).
`current_time`, `current_timestamp`, `localtime` and `localtimestamp`
take an optional precision, as in `current_timestamp(0)`. To read a column
with one of these names, double-quote it: `"current_date"`.

The parser rejects `BLOB`, `BINARY`, `VARBINARY`, `ENUM`, `NVARCHAR`,
`RECORD`, `STRUCT`, `GEOMETRY`, `GEOGRAPHY` and `POINT` as column types
with `42601` and a message that names the closest supported type.
A PL/pgSQL [record variable](#cursors-records-and-output-parameters) is
a separate feature.

### Constraints and generated values

| Requirement | Embedded SQL behavior |
| --- | --- |
| Identify a row | A primary key can span up to eight columns. A ninth returns `42601`. Use `UNIQUE` for additional keys. |
| Validate a value | Use `NOT NULL`, `DEFAULT` and `CHECK`. A missing required value reports `23502` and a failed check reports `23514`. A `CHECK` cannot use a word such as `'today'` as a date; write the date out. |
| Reference a parent | `FOREIGN KEY ... REFERENCES` supports `NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL` and `SET DEFAULT` for both updates and deletes. Violations report `23503` on PostgreSQL wire. Multi-table effects roll back together, including at a savepoint. |
| Exclude overlapping date ranges | A bitemporal `DATERANGE` exclusion with `EXCLUDE USING gist` reports `23P01` on conflict. |
| Generate a key | Use `GENERATED ALWAYS AS IDENTITY` or `GENERATED BY DEFAULT AS IDENTITY`. Serial and identity columns use sequences. Supplying a value for a `GENERATED ALWAYS` column reports `428C9` unless you add `OVERRIDING SYSTEM VALUE`. |
| Derive a stored value | Use `GENERATED ALWAYS AS (...) STORED`. |

Manage durable sequences with `CREATE SEQUENCE`, `ALTER SEQUENCE` and
`DROP SEQUENCE`. Sequence functions include `nextval()`, `currval()`,
`setval()` and `lastval()`.
Memory, file and cluster sessions share [one engine](../../internal/sequence/sequence.go).
It stores a reservation before it hands out the values, so a crash can
leave a gap and never repeats a value.
A database file reserves 32 values per write, as PostgreSQL does.
On an RF3 cluster each sequence is its own record in the replicated
catalog, and a reservation is one catalog write. `nextval()` reserves one
value, or `CACHE n` values, and an `INSERT ... VALUES` reserves the values
of all its rows at once. A gateway without a replicated catalog refuses
`CREATE SEQUENCE` with `0A000`.
A gateway hands out the `CACHE` values it holds even after another gateway
alters or drops the sequence.

`nextval()` and `setval()` don't wait for another session's open `ALTER
SEQUENCE` or `TRUNCATE ... RESTART IDENTITY`, unlike in PostgreSQL. Their
values count as drawn before the change: without `RESTART` the altered
sequence continues after them. If the altering transaction drew values too,
without `RESTART`, its `COMMIT` fails with `40001` rather than repeat one.

### Change a table

Use `CREATE TABLE ... AS SELECT` to populate a new table from a query.
A `CREATE TEMP TABLE` belongs to the session. Choose `ON COMMIT PRESERVE ROWS`,
`ON COMMIT DELETE ROWS` or `ON COMMIT DROP` to control its lifetime.
In a file session a temporary table cannot declare a foreign key; in a
memory session every table, temporary or not, can.

With `ALTER TABLE` you can add, drop or rename a column, change its type,
set or drop a default or `NOT NULL` constraint, add a named `CHECK`, a
`UNIQUE` constraint or a foreign key, and rename the table with
`RENAME TO`. Existing rows must already satisfy the change: `SET NOT NULL`
on a column with an absent value returns `23502`, a type change that
stored values do not fit returns `23514`, a duplicate under a new `UNIQUE`
constraint returns `23505` and an orphan row under a new foreign key
returns `23503`. Adding a primary key or an `EXCLUDE` constraint inside a
transaction, or to a temporary or memory table, returns `0A000`; memory
and temporary tables also refuse `EXCLUDE` in `CREATE TABLE`.
On a cluster, `ADD COLUMN` takes only a constant `DEFAULT`, and
`ALTER COLUMN ... TYPE ... USING` cannot read the clock, the session, a
sequence or random values; both report `0A000`. Add the column without a
default, `UPDATE` the rows, then use `ALTER COLUMN ... SET DEFAULT`.
For removal, choose `DROP TABLE ... RESTRICT` or `DROP TABLE ... CASCADE`.
`RESTRICT` returns `2BP01` while a foreign key still references the table. Check [cluster DDL](../api/pgwire.md#protocol-timeouts-and-live-introspection)
before running an embedded migration through RF3.

### Choose an index

An exact index covers one to eight scalar paths, including nested paths
such as `profile.email`. It includes JSON nulls and skips missing fields
and containers. A unique index rejects duplicate tuples when every
component is non-null.

| Lookup | Index |
| --- | --- |
| Rank text on one string path | `USING tin` with `==>` and `SCORE()` |
| PostgreSQL text search | `to_tsvector` with `@@` (`.vfts`) |
| Trigrams | `pg_trgm` (`.vtrgm`) |
| Vector neighbors | HNSW (`.vhnsw`) or BGE-M3 sparse vectors (`SPARSEVEC`, `.vspv`) |
| Date ranges | `DATERANGE` (`.vrng`) |

A unique index covers plain columns of every row. `CREATE UNIQUE INDEX` with
an expression, a `WHERE` clause or an access method fails with `0A000`. To
keep an expression unique, index a stored generated column:

```sql
CREATE TABLE users (
  id INTEGER PRIMARY KEY,
  email TEXT,
  email_key TEXT GENERATED ALWAYS AS (lower(email)) STORED
);
CREATE UNIQUE INDEX users_email ON users(email_key);
```

A lookup index accepts an expression and `WHERE`, but stores the first column
of the expression for every row. Queries stay exact; a condition on the
expression itself reads the table. `DESC`, `NULLS FIRST` and `NULLS LAST` do
not change the stored order.

The index grammar recognizes `USING tin`, `hnsw`, `gin` and `gist`,
expression keys, `WHERE`, `INCLUDE`, `DESC` and null placement. Check the
plan with `EXPLAIN` for the specific query. See [search](../api/search.md)
and [SIMD](../simd.md) for execution details. Remove an index with
`DROP INDEX`.

### Views, statistics and access

- A durable view created with `CREATE [OR REPLACE] VIEW` is read-only
  and takes no parameters. Expansion stops at depth 32, 1,024 references
  or 16 MiB. Use `DROP VIEW` to remove it.
- A materialized view stores results. Use `CREATE MATERIALIZED VIEW`,
  `REFRESH MATERIALIZED VIEW` and `DROP MATERIALIZED VIEW` to manage it.
  Rows are stored in batches as the query returns them. In an explicit
  transaction they stay in memory until the commit.
- `ANALYZE` uses fixed-memory HyperLogLog estimates for tables and columns.
  A memory session keeps exact row counts, so there `ANALYZE` only checks its
  target.
- Use `CREATE EXTENSION` with a name in the [registry](../../ext/registry.go).
  See [extending SQL](../api/sql.md#extending-sql) for SQL, PL/pgSQL and
  Wasm functions, replacement and removal.
- Create, alter or drop roles with `ROLE` or `USER`. `GRANT` and `REVOKE`
  control membership and privileges on tables, views, sequences, schemas
  and databases. Use `SET ROLE` and `RESET ROLE` to switch identities.
  A write also needs `SELECT` on its table once it reads one of the table's
  columns, in `WHERE`, `SET` or `RETURNING` for example, or names a conflict
  target. That is PostgreSQL's rule, except that vibedb also asks for it when
  a `MERGE` holds a subquery or an unqualified source column in `ON`,
  `WHEN MATCHED` or `RETURNING`, and when a subquery holds another one that
  refers to it.
  Embedded authorization reads durable role state through lock-free
  copy-on-write snapshots. RF3 uses cluster-wide durable compare-and-swap
  updates and supports SCRAM login, `pg_roles` and `\du`.

## INSERT and upsert

Name the columns for SQL shared with RF3. Here, a deposit creates the
account or adds to its current balance. Run the statement twice and
expect balances of 25 and 50.

```sql
INSERT INTO accounts AS t (id, balance, active) VALUES ('a1', 25, TRUE)
ON CONFLICT (id) DO UPDATE SET balance = t.balance + EXCLUDED.balance
RETURNING id, balance;
```

```text
"a1"|25
"a1"|50
```

The target alias `t` names the existing row. `EXCLUDED` names the proposed
row. Use `DO NOTHING` to skip a conflict. The conflict target must match
a suitable key. From `VALUES` or a query, memory and file sessions can
both target a [unique email](../compatibility/sql-workload.md#check-conflict-targets),
in a durable, memory or temporary table.

Embedded inserts also accept `DEFAULT VALUES`, `INSERT ... SELECT` and
identity overrides with `OVERRIDING SYSTEM VALUE` or `OVERRIDING USER VALUE`.
On flat declared tables, several positional values follow declaration
order. For the earlier `scores` table, `INSERT INTO scores VALUES (7, 25)`
sets `player` to 7 and `points` to 25. A row may stop early: the remaining
columns take their defaults, and every row must have the same length. The
same order applies to `INSERT INTO scores SELECT player, points FROM staging`,
which must supply every column.

**Name the column for a single scalar.** With no column list, a single
placeholder, quoted string or JSON literal supplies a whole document.

## UPDATE, DELETE, and MERGE

The first two statements use the `accounts` table from the schema
example. For the merge, supply a staging table with columns `id`,
`closed` and `delta`. A closed matching account is deleted. Other
matches receive a balance adjustment. A new ID creates a row.

```sql
UPDATE accounts AS a SET balance = a.balance + ? WHERE a.id = ? RETURNING id, balance;
DELETE FROM accounts WHERE active = FALSE ORDER BY id LIMIT 100 RETURNING id;
MERGE INTO accounts AS t USING staging AS s ON t.id = s.id
WHEN MATCHED AND s.closed THEN DELETE
WHEN MATCHED THEN UPDATE SET balance = t.balance + s.delta
WHEN NOT MATCHED THEN INSERT (id, balance) VALUES (s.id, s.delta)
RETURNING t.id, t.balance;
```

`UPDATE` changes rows in primary-key order and checks unique values row by
row, as PostgreSQL does. A row may take a value that an earlier row of the
statement gave up, but not one that a later row still holds. Swapping two
unique values in one statement therefore fails with `23505` and changes
nothing. Use a spare value and three statements in one transaction instead.

### Assign several columns at once

Use a row constructor to update several columns from the same original row.
For example, this swaps two values and resets a third to its declared default.

```sql
UPDATE inventory SET (reserved, available) = (available, reserved),
                     note = DEFAULT
WHERE id = 7
RETURNING *;
```

`ROW(available, reserved)` also works. Each target must occur once, and
the number of expressions must match the target list. A row assignment
can also read the current row through a `SELECT` without `FROM`.

```sql
UPDATE inventory SET (reserved, available) =
    (SELECT available, reserved WHERE available IS NOT NULL)
WHERE id = 7;
```

All expressions see the original row. If the inner predicate filters
it out, both assignments receive SQL NULL. Use a simple comparison in
the inner predicate. Reading another table in this subquery is unsupported.

To apply different changes by key in one statement, join a small set of values.

```sql
UPDATE inventory AS t
SET available = t.available + v.delta
FROM (VALUES (7, 2), (9, -1)) AS v(id, delta)
WHERE t.id = v.id
RETURNING t.id, t.available;
```

### Return changed rows

On one flat declared table in an embedded session, `INSERT`, `UPDATE` and
`DELETE` with `RETURNING *` return the target columns in declaration order.
`RETURNING t.*` does the same for target alias `t`. Use `RETURNING "$doc"`
to get one document. For `MERGE`, name the columns you need. Its
`RETURNING *` still yields only the target document.

In an embedded joined update, qualify source columns by alias to return
the values used by the update.

```sql
UPDATE inventory AS t SET available = t.available + d.delta
FROM deliveries AS d WHERE t.id = d.item_id
RETURNING t.id, t.available, d.delta AS received;
```

Use `RETURNING t.*` for the target. Joined source stars and a bare
`RETURNING *` on joins are unsupported. For joined deletes, name target
columns or use the target alias with `.*`. Row-store
tables without a declared primary key keep separate identities for duplicate
rows. Each target changes at most once per statement. Ensure at most one
source matches each target if the source values differ.

On a cluster, `INSERT`, `UPDATE` or `DELETE` inside `WITH` and a `RETURNING`
that reads a `FROM` table's column return `0A000` before anything is written.
In every mode, a data-modifying CTE below the top level of a statement or in
a view returns `0A000`, as in PostgreSQL.

Embedded SQL accepts `UPDATE ... FROM`, `DELETE ... USING`, data-modifying
CTEs, `ORDER BY ... LIMIT` and `RETURNING`. In a `MERGE INTO`, combine
`WHEN MATCHED` and `WHEN NOT MATCHED` with optional `AND` conditions.
Actions include updates, deletes, inserts and `DO NOTHING`. The target
can be a file table, a temporary table or a memory-session table, with or
without a primary key: each action writes the target row it matched. An
`UPDATE` that assigns a primary key column stores the row under its new key;
one that replaces the whole document (`"$doc"`) must keep the key, or it
returns `0A000`. On every engine (memory, file, and cluster), `MERGE`
finishes each source row in order — action expressions, cardinality check
(`21000`), `BEFORE ROW` triggers, generated columns, types, `NOT NULL`,
`CHECK`, primary key, and unique indexes — before the next source row starts,
matching PostgreSQL 16. A later row can reuse a key or unique value that an
earlier row gave up, and an error on an earlier row wins over one on a later
row.

The gateway also supports ordered and limited updates and deletes on
non-primary-key predicates. See the [RF3 tests](../../gateway/replicated_sql_dml_test.go)
and [cluster transaction limits](../api/pgwire.md#writes-on-the-cluster-endpoint).

## SELECT, expressions, and predicates

For a historical read on RF3, see [`AS OF SYSTEM TIME`](../design/as-of-reads.md).
The timestamp must fall inside the history retained by each target.

```sql
WITH [RECURSIVE] ...
SELECT [ALL | DISTINCT [ON (...)]] projection [, ...]
[FROM relation] [WHERE predicate] [GROUP BY ...] [HAVING predicate]
[WINDOW name AS (...)] [ORDER BY key [ASC|DESC] [NULLS FIRST|LAST]]
[LIMIT {n | ALL}] [OFFSET n [ROW | ROWS]]
[FOR {UPDATE | NO KEY UPDATE | SHARE | KEY SHARE} [OF table, ...] [NOWAIT | SKIP LOCKED]];
```

`ORDER BY` puts NULL, and a field that a document doesn't have, last in
`ASC` and first in `DESC`, as PostgreSQL does. `NULLS FIRST` and `NULLS
LAST` override that for one key. The same rule applies inside `OVER`, in
aggregates and in `DISTINCT ON`.

### Choose the result columns

On a flat table with a declared schema, `SELECT * FROM scores` and
`SELECT s.* FROM scores AS s` return columns in catalog order. Older
catalogs retain the order stored before declaration order was recorded.
Use `SELECT "$doc" FROM scores` to include undeclared fields in one
document. Schemaless tables and nested field declarations keep the
document projection for `*`. The standalone `TABLE scores` form also
returns one document per row, such as `{"player":7,"points":25}`.

A declared table, one created with a list of top-level columns such as
`CREATE TABLE scores (player INTEGER PRIMARY KEY, points INTEGER)`, binds
names as PostgreSQL does. Naming a column it does not declare returns
`42703` in every clause: the select list, `WHERE`, `ORDER BY`,
`RETURNING`, an `INSERT` column list, a `SET` target, an `ON CONFLICT`
target or action, and a `MERGE` condition or action. A qualifier that is
neither a range variable nor a column, as in `SELECT x.points FROM scores`,
returns `42P01`. A document table accepts any field name. That is a table
created without a column list, with only a key constraint such as
`CREATE TABLE events (PRIMARY KEY (id))`, or with nested field
declarations. A whole document written to a declared table may still
carry undeclared fields; read them through `"$doc"`, as in
`SELECT "$doc".source FROM scores`. The rule is the same in embedded,
file, memory and cluster sessions, inside and outside a transaction.

For joins, use aliases to make the source of each column explicit.
Embedded sessions also resolve an unqualified name if all inputs are
declared tables and only one declares that column. Given
`tickets(ticket, seat)` and `fares(fare, price)`, this works locally.

```sql
SELECT seat, price FROM tickets, fares WHERE ticket = fare;
```

Qualify shared names, derived columns and paths in schemaless joins.
Use `INNER`, `LEFT`, `RIGHT`, `FULL` or `CROSS JOIN`. `USING` and
`LATERAL` are available where applicable.

### Sort, deduplicate and page

`SELECT DISTINCT` removes duplicates after computing output expressions,
including grouped results after `HAVING`. Include each `ORDER BY` term
in the select list. To choose a row per key, put the `DISTINCT ON`
expressions first in the ordering, then add tie breakers.

```sql
SELECT DISTINCT ON (active) active, id, balance
FROM accounts
ORDER BY active, balance DESC, id;
```

Keys can be expressions, output aliases or ordinals.
After `UNION`, `INTERSECT` or `EXCEPT` only output names and ordinals work. Missing keys extend
the sort. Placeholders cannot serve as keys.

Combine results with `UNION`, `INTERSECT` or `EXCEPT`, each with `ALL`
or `DISTINCT`. Page a single or combined result with
`OFFSET n ROWS FETCH NEXT m ROWS ONLY`. `FETCH FIRST ROW ONLY` returns
at most one row. Choose either `LIMIT` or `FETCH` for one result.
`WITH TIES` and a `LIMIT` combined with `FETCH` both return `42601`.

For recursive queries, `WITH RECURSIVE` defaults to 1,000 iterations,
100,000 rows and 64 MiB. The anchor must read a relation. An anchor of
`SELECT 1` alone returns `0A000`.

```sql
WITH RECURSIVE n(i) AS (
    SELECT player FROM scores
    UNION ALL
    SELECT i + 1 FROM n WHERE i < 10
)
SELECT COUNT(*) FROM n;
```

With one score for player 7, the count is 4. Without the `WHERE`, the
query stops with `recursive term needs iteration 1001, exceeding the
limit of 1000`.

### Integers and input width

`INT2 '-0x8000'` evaluates to −32768 and `INT4 '1_000'` to 1000.
Signed strings accept `0b`, `0o` and `0x` prefixes. A leading zero by
itself keeps the input decimal. Width checks apply when parsing constants.

| Constant | Signed width |
| --- | ---: |
| `SMALLINT`, `INT2` | 16 bits |
| `INTEGER`, `INT`, `INT4` | 32 bits |
| `BIGINT`, `INT8` | 64 bits |

Invalid syntax reports `22P02` and overflow reports `22003`. A cast to
an integer type rounds as PostgreSQL does: `2.7::int` is 3 and
`(-2.5)::int` is −3. Text must be an integer spelling, so `'2.7'::int`
reports `22P02`.

### Validate text before conversion

`pg_input_is_valid(value, type_name)` returns a boolean, or null if either
argument is null. It checks a built-in list of types without executing SQL
from the name. An unsupported target such as a user-defined domain raises
`0A000`. The check leaves the original value untouched.

```sql
SELECT pg_input_is_valid('50000', 'int2');        -- false
SELECT pg_input_is_valid('99.994', 'numeric(4,2)'); -- true
SELECT pg_input_is_valid('99.995', 'numeric(4,2)'); -- false
```

The last value rounds to 100.00 before the precision check, leaving
too many digits to the left of the decimal point.

| Type name | Input rules |
| --- | --- |
| `bool`, integer types above, `int2vector` | Validate a boolean, a signed integer or a vector of small integers. |
| `text`, `name`, `varchar`, `char(n)`, `varchar(n)` | Limits count Unicode characters. Extra trailing spaces are allowed. Bare `char` means `char(1)`. |
| `numeric`, `decimal`, `numeric(p,s)` | Precision ranges from 1 to 1,000 and scale from −1,000 to 1,000. |
| `float4`, `real`, `float8`, `double precision`, `float(p)` | Check a floating-point input. |
| `uuid`, `oid`, `oidvector` | Use a UUID, an object ID or a list like `20 23 25`. OIDs interpret a leading zero as octal and `0x` as hexadecimal. |
| `tid`, `pg_lsn` | A tuple ID pairs a block number with an offset, as in `(24,7)`. A WAL location has one to eight hex digits per side, as in `16/B374D848`. |
| `inet`, `cidr` | Both accept IPv4 and IPv6. `192.0.2.5/24` fits `inet`. For `cidr`, zero the host bits as in `192.0.2.0/24`. Short and hexadecimal networks like `10/8` and `0xc00002/24` also work. |
| `macaddr`, `macaddr8` | Both accept `08:00:2b:01:02:03` and `0800.2b01.0203`. Use `macaddr8` for `08:00:2b:ff:fe:01:02:03` and `macaddr` for unpadded `8:0:2b:1:2:3`. |
| `bytea` | Use hex pairs or octal escapes. |
| `date`, `time`, `timetz`, `time with time zone`, `interval` | Use the rules of the matching column types above. |
| `bit`, `bit(n)`, `bit varying(n)`, `varbit(n)` | Bare `bit` requires one bit. Fixed width requires exactly n bits and varying width accepts up to n. Each hex digit after `X` counts as four bits. `pg_catalog.bit` has no default length limit. |
| `json`, `jsonb` | Both check JSON syntax. For `jsonb`, numbers must fit `numeric`. Strings and keys must have paired Unicode surrogates and no `\u0000` escapes. |

### Paths and arrays

Use `profile.name` for a nested field, `items[0]` for the first array
element and `"$doc"` for the row document. JSON operators include
`->`, `->>`, `?`, `?|`, `?&` and `jsonb_set`. Compare values with
`ANY` or `ALL` over a bound array, `ARRAY[...]`, a path or a computed array
such as `string_to_array(...)` or `tsvector_to_array(...)`.

```sql
SELECT a.id, t.tag, t.position
FROM accounts AS a
CROSS JOIN LATERAL unnest(a.tags) WITH ORDINALITY AS t(tag, position);
```

An `unnest` in `FROM` can read earlier inputs even if you omit `LATERAL`.
A null or empty array produces no rows. To keep the account in that
case, use `LEFT JOIN LATERAL ... ON true`. Multiple array arguments run
side by side, padding shorter arrays with nulls. Bound arrays such as
`?::text[]` and outer columns in a correlated scalar subquery also work.

A single-argument `unnest` occupying an entire SELECT item expands rows
in the same way. In an aggregate query include it in `GROUP BY`.

### Expressions and filters

- Arithmetic with `+`, `-`, `*`, `/` and `%` follows the operands' SQL
  types, as in PostgreSQL. Two integer operands use integer arithmetic:
  `7 / 2` returns `3` and `-7 / 2` returns `-3`, truncating toward zero,
  and `%` takes the sign of the dividend. A `NUMERIC` operand makes the
  operation numeric. Numeric results keep PostgreSQL's display scale:
  `+`, `-` and `%` keep the larger operand scale and `*` adds them, so
  `1.5 * 100` returns `150.0` and `1.50 - 1.50` returns `0.00`. Numeric
  division keeps at least 16 significant digits and never fewer fraction
  digits than either operand, rounding half away from zero: `7 / 2.0`
  returns `3.5000000000000000` and `5::numeric / 6` returns
  `0.83333333333333333333`. An operand with no declared type, such as a
  JSON path or an untyped parameter, is numeric.
  An integer constant is `integer` when it fits 32 bits and `bigint`
  otherwise, and constant arithmetic that overflows its type reports
  `22003`, as `2147483647 + 1` does. A declared integer column holds
  whole numbers of any width: its arithmetic is integer arithmetic that
  never overflows. Integer results are published as `integer`, `bigint`
  or `smallint`. Division by zero reports `22012`.
  Concatenate with `||`. Convert with `CAST` or `::` to `TEXT`, `BOOL`,
  `NUMERIC` or `JSON`. Cast a JSON literal before storing it in an
  `OBJECT` column, as in `'{"a":1}'::JSON`.
- Compare scalars or rows with `=`, `!=`, `<>`, `<`, `<=`, `>` and `>=`.
  Filters include `IN`, `BETWEEN`, containment with `@>` and ranked text
  matching with `==>` and `SCORE()`.
- A quoted literal takes the type of the declared column or typed
  expression it is compared with, as in PostgreSQL: on an `INTEGER`
  column, `n < '5'` compares numbers, and on a `DATE` column
  `d < '2024-1-5'` compares dates. An untyped parameter does the same.
  Invalid input fails before any row changes, with `22P02`, `22007`,
  `22008` or `22003`. Text with an explicit type stays text, so
  `n < '5'::text` reports `42883`. Undeclared JSON paths have no type and
  keep the literal as written.
- Comparing `INTERVAL` or `JSONB` values, and ordering `TIMETZ` values
  with `<`, `<=`, `>` or `>=`, reports `0A000`: their stored spellings do
  not compare as PostgreSQL's values do, since `'1 day'` equals
  `'24:00:00'`. This covers `IN`, `BETWEEN`, `IS DISTINCT FROM`, `CASE`,
  `NULLIF`, `GREATEST`, `LEAST` and join conditions, in reads and writes,
  and also a value read from a `JSONB` column with `->` or `[ ]`.
  `JSON` columns have no comparison operators and report `42883`, as in
  PostgreSQL. Compare one `JSONB` field with `->>`, or use `@>`.
- Use `IS NULL` for nulls. VibeDB rejects a literal `x = NULL` comparison
  with `42601`.
  `IS MISSING` checks absence only. Other tests include `IS DISTINCT FROM`,
  `IS TRUE`, `IS FALSE` and their `IS NOT` forms.
- Match text with `LIKE`, `ILIKE`, `SIMILAR TO` or regular expressions
  (`~`, `~*`, `!~`, `!~*`), in `WHERE` and as select-list values.
  `SIMILAR TO` takes any text expression as its pattern and follows
  PostgreSQL's `similar_to_escape`: without `ESCAPE` the escape
  character is a backslash, and `ESCAPE ''` turns escaping off. The
  regular expressions run on Go's RE2 engine, so backreferences and
  lookaround are not available. A searched `CASE` accepts comparisons,
  `IN`, `LIKE`, `ILIKE`, regex and boolean combinations with `AND`, `OR`
  and `NOT`. A statement may contain up to 1,024 arms. Other choices
  include `COALESCE`, `GREATEST`, `LEAST` and `NULLIF`.

Use a scalar subquery for a value and `EXISTS` for a presence test.
`EXISTS` always returns true or false, including in the select list,
`CASE` and boolean expressions. A correlated `EXISTS` runs once per
outer row unless it reduces to a simple equality semi-join. Expect
per-row execution under `OR`, with non-equality correlation, or with
a join or `unnest` on either side. Correlation across set operations
and references more than one query level up are unsupported for scalar
and `EXISTS` subqueries.

### Aggregates and windows

`COUNT(*)` counts rows. `COUNT(path)` counts non-null values. Use
`DISTINCT` or `FILTER (WHERE ...)` with counts, `SUM`, `AVG`, `MIN` and
`MAX`. Result types follow PostgreSQL: `COUNT` is `bigint`, `SUM` of a
`smallint` or `integer` is `bigint`, and `SUM` and `AVG` of a `double
precision` are `double precision`. Other `SUM` and `AVG` results are
`numeric` and exact. `SUM` keeps the largest input scale, so 1.50 and 2.250 sum to
`3.750`. `AVG` divides the sum by the count as numeric division does:
`AVG` of 1, 2 and 3 is `2.0000000000000000`. `SUM` and `AVG` of a
`double precision` add in double precision in input order, as
PostgreSQL's `float8pl` does, so 0.1 and 0.2 sum to `0.30000000000000004`.
A cluster combines shard partial sums the same way, as a parallel
PostgreSQL plan does. A finite sum past the double range is an error
(22003).

An aggregate's argument can be an expression, as in `SUM(balance * 2)`,
`AVG(a - 1)` or `COUNT(DISTINCT a % 2)`. `FILTER`, `DISTINCT` and an
ordered input apply to the computed value. An argument under `FILTER` is
evaluated only for rows the filter keeps, so `COUNT(12 / b) FILTER (WHERE
b <> 0)` never divides by zero. An expression can also read any aggregate's
result, as in `COUNT(DISTINCT a) + 1`, `STRING_AGG(s, ',' ORDER BY id) ||
'!'` or `HAVING SUM(v) FILTER (WHERE v > 0) * 2 > 10`, and a correlated
scalar or `EXISTS` subquery in the select list can read the group's keys
beside them. Two shapes in a statement with such an aggregate still return
`0A000`: a correlated subquery inside a condition, such as `CASE WHEN
EXISTS (...)`, and a subquery that reads the grouped rows from two levels
down.

```sql
SELECT SUM(doubled) FROM (SELECT balance * 2 AS doubled FROM accounts) AS q;
```

[Trigger summaries](#transition-tables) have separate numeric rules.

| Result | Functions |
| --- | --- |
| Combine values | `STRING_AGG`, `ARRAY_AGG`, `JSON_AGG`, `JSONB_AGG` |
| Combine booleans | `BOOL_AND`, `EVERY`, `BOOL_OR` |
| Rank within a window | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `PERCENT_RANK`, `CUME_DIST` |
| Read another row | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` |

Aggregate windows use `OVER` with `ROWS`, `GROUPS` or `RANGE` frames
and support `EXCLUDE`. See [distributed streaming](#distributed-result-streaming)
for which plans can return pages.

### PostgreSQL client tools

Inspect activity with `pg_stat_activity` and `pg_stat_statements`.
Administration functions include `pg_stat_statements_reset()`,
`pg_cancel_backend(pid)` and `pg_terminate_backend(pid)`. The wire
adapter answers these views itself. Select their columns, as in the
[slow request example](../api/pgwire.md#inspect-a-slow-request). An
aggregate such as `SELECT COUNT(*) FROM pg_stat_activity` returns `42P01`.

Inspect schemas through `pg_tables`, `pg_views`, `pg_indexes`,
`pg_sequences` and the `information_schema` views `tables`, `columns`,
`views`, `sequences`, `table_constraints`, `key_column_usage` and
`referential_constraints`. For asynchronous messages, PostgreSQL wire
supports `LISTEN`, `UNLISTEN`, `NOTIFY` and `pg_notify(channel, payload)`.
Embedded `database/sql` rejects those statements. Use PostgreSQL wire
for `COPY FROM STDIN` and `COPY TO STDOUT`.

### Distributed result streaming

For a quick first row, choose a projection that can apply its filter as
the gateway reads. A result can arrive in pages even when the query must
first examine every input row.

| Query shape | Work before the first result |
| --- | --- |
| Simple projection | Read until a row passes the filter and offset. |
| Aggregate or grouped query | Read the entire input and merge any partial groups. |
| Ordered result or sorted window | Select the best candidates or sort the input, spilling if necessary. |
| Join | Read combinations of input pages. Outer joins must establish which rows have no match. |

#### Read a consistent page

Inside a transaction, eligible reads stream. An autocommit `SELECT`
first runs as a plan pushed down to the shards. If that plan's reply or
result would exceed its fixed bound (`54000`), the statement continues
as a stream before any row reaches the client. The stream is a read-only
transaction at one read cut across every shard. A streamed result has
no row or byte cap: the gateway retains only the current page. A
read-only transaction does not record the keys it reads, so its scans
are not limited by the transaction key bound.

For eligible reads the gateway requests up to 1,024 candidate keys at
a time, starting with pages of 32 for each join input that is read more
than once, then resolves the visible rows at the transaction's
original read timestamp. Staged writes shadow the stored values.
The gateway stops requesting pages when the consumer closes the result.
In a read-write serializable transaction over a participant that
validates [read spans](../design/distributed-transactions.md#read-spans-and-phantoms),
a scan adds one span to the read set, not one entry per key. On RF3 the
gateway's participant still keeps a digest of each row the scan read,
which it spills to disk past 32,768 rows, to build the span's range
checks.

- Simple projections apply filters, `OFFSET` and `LIMIT` across pages.
- `UNION ALL` streams simple table projections and filters in branch
  order. All branches use the same read timestamp. Set operations that
  remove duplicates and set-wide ordering still require materialization.
- A derived table or a single-use CTE can stream when each level only
  selects columns and filters rows from one input. Explicitly materialized
  CTEs and recursive queries stay on the ordinary executor.
- Ungrouped `COUNT`, `SUM`, `AVG`, `MIN` and `MAX` keep running totals.
- `SELECT DISTINCT a, b FROM t` uses the same spillable groups as
  `SELECT a, b FROM t GROUP BY a, b`. Duplicates across input pages
  collapse before output. The reducer stores keys and their first input
  positions, skipping aggregate counters both in RAM and in spill files.
  [Local procedure cursors](procedures.md) and
  partial replica scans also support this plan. For one table, projections
  can include scalar expressions such as `n % 257 AS bucket`. A second
  merge orders the distinct groups before applying `OFFSET` and `LIMIT`.
  Order by a projected column, alias or ordinal. `DISTINCT ON`, subqueries
  and aggregate expressions are outside this streaming path.
- Simple `GROUP BY` and `HAVING` queries read all input before returning
  pages. When a batch fills, the gateway spills partial groups and merges
  them by key. A second merge restores first-seen order.
- Ordered column projections read all input before returning rows. Small
  ordered windows keep the best candidates. Larger sorts can spill runs
  to disk and merge them as the caller requests rows.

#### Hash two-table equi-joins

A two-table inner, left, right or full join whose `ON` clause contains an
equality between the two tables streams as a Grace hash join. The build
side is a side whose unmatched rows the join does not keep, if there is
one. While the build side fits half of `work_mem`, it stays in memory as
one batch, and the other side passes it in large pages. A larger build
side spills: both sides are routed by the hash of their join key into 32
partitions of one scratch file. Each partition pair is then joined
separately, and a pair whose build side still does not fit is split again
with a new seed, up to four levels. Rows that share one key value cannot
be split, so such a partition is joined in several build chunks, each of
which reads the partition's other side again. The work grows with the
inputs and the matches rather than with the product of the inputs.

The scratch file counts toward `temp_file_limit`. It is unlinked when it
is created and closed with the result.
[Local procedure cursors](procedures.md) use the same join. Joins without
an equality key use the page replay below.

#### Replay join inputs

Joins with simple column projections can mix inner, cross, left,
right and full joins. Each table reference supplies pages once. When
a join needs a page again, it reads a local copy. Each replay buffer
spills to a temporary file after 256 KiB and needs scratch space for
its largest page. The file counts toward `temp_file_limit`. The gateway still compares page combinations.
When a join needs only one pass over its input, it can skip the replay
log. A mixed self-join can share one complete page across aliases
while each stage stays within 1,024 candidate pairs. Denser stages
use smaller pages with at most 1,024 input combinations.
Each outer join records matches before applying `WHERE`, so filtering
a matched row cannot produce an extra null-extended row.

#### Read ahead in a window

Windows that share one compatible ordering can stream `ROW_NUMBER`,
`RANK`, `DENSE_RANK` and single-row `LAG`. For `COUNT`, `SUM`, `AVG`,
`FIRST_VALUE` and `LAST_VALUE`, start the `ROWS` frame at
`UNBOUNDED PRECEDING`. With a partition or ordering key, the executor
handles `LEAD`, `n FOLLOWING` and `UNBOUNDED FOLLOWING`. Use a
nonnegative integer literal for a finite offset. Offsets through 64
use overlapping pages. Larger offsets use a separate forward position
per distinct distance in the shared sorted input. Memory use depends
on the number of distances and row widths, independently of how far
ahead each reads. Sorting can spill to disk and reads the input before
emitting rows.

#### Plans that materialize the result

The session result budget applies only to a materialized result.
Ordered groups, multiway joins
with a final sort, incompatible window orders,
locking reads and suspended PostgreSQL portals still use the materialized
executor.

#### History and intent lookup

RF3 keeps an ordered index of keys with intents or retained history.
Each page seeks past the last key and merges its candidates with live
shard rows. Inserts and removals maintain the index synchronously.
On 64-bit systems the extra links and shared key reference add 16 bytes
per tracked key slot.

### Property graphs

Use `CREATE PROPERTY GRAPH` to declare a persistent graph stored in the
embedded catalog or replicated cluster catalog (exposed in
`pg_catalog.pg_class` with `relkind = 'g'`), or `CREATE TEMP PROPERTY GRAPH`
to bind a graph to tables for one session. The [rail example](../../examples/rail/main.go) runs a prepared
distance query as edges change. [Graph queries](../api/sql-graph.md)
support directed distance, reachability and node counts. On live table
graphs, [`graph_path`, `graph_edges` and `graph_cost`](../api/sql-graph.md#find-the-fastest-route)
return stops, services and cost. Declare a row predicate on the edge table
and optionally pass an exact text filter to the route function. Use `DROP PROPERTY GRAPH` to remove a temporary binding or persistent graph.
For traversal from Go, see the [graph API](../api/corpus.md).

The parser recognizes additional SQL/PGQ syntax: multiple element tables,
`LABEL`, `DEFAULT LABEL`, `PROPERTIES`, vertex `WHERE`, `LABEL COLUMN`,
edge `VALID FROM` and trailing `WITH (...)`. Those unsupported clauses
return `0A000` in the embedded driver, PostgreSQL wire and RF3.

## Procedures and anonymous blocks

Use a [stored procedure](procedures.md) for a sequence of writes that
must succeed together. Each name accepts one signature with up to eight
parameters. A local `DO` block can evaluate expressions but cannot write
tables. The caller controls the transaction.

### Dynamic SQL in procedures

[Bind values with USING](procedures.md#dynamic-sql-in-procedures).
Each command can run one `SELECT`, `INSERT`, `UPDATE` or `DELETE`.
DDL and statement batches are unsupported.

### Cursors, records and output parameters

[PL/pgSQL output parameters](procedures.md#cursors-records-and-output-parameters)
return one row. A cursor fixes its snapshot during `OPEN`. Even memory
sessions need temporary storage when large snapshots spill.

### Returning multiple result sets

Return one [exported cursor](procedures.md#returning-multiple-result-sets)
per result. Keep the transaction open and fetch on the same connection.
A commit or rollback closes every cursor.

## Row validation triggers

Use a [row trigger](triggers.md) to reject a write, rewrite a non-key
field or insert an audit record. Trigger programs accept a subset of
PL/pgSQL. An unhandled error rolls back the entire statement.

### Statement triggers and cascades

[Statement triggers](triggers.md#statement-triggers-and-cascades) fire
once even for a zero-row command. A nonempty foreign-key cascade also
fires triggers on the affected child tables.

### Transition tables

An `AFTER` statement trigger can [compare old and new rows](triggers.md#transition-tables)
from one event. Buffered joins and grouped summaries each have a 64 MiB
limit.

### Trigger function loops

[Integer loops](triggers.md#trigger-function-loops) stop at 100,000
iterations. Keep rewrites and audit inserts in separate functions.

### Recovering from a trigger error

A [protected block](triggers.md#recovering-from-a-trigger-error) can
catch an audit error after its own changes roll back.

## Limits and unsupported families

| Resource | Limit |
| --- | --- |
| Statement text and parameters | 16 MiB. 65,536 `?` placeholders, `$n` up to `$65535` through `database/sql`, and 32,767 bound parameters per PostgreSQL wire statement |
| Nesting | Depth 64, subqueries 32 |
| Clause lists and savepoints | 1,024 items per list and 64 savepoints |
| File-backed SQL writes | No row or table count limit per statement or transaction. On Unix, a table's pending rows spill to a file past about 64 MiB. Elsewhere they stay in memory, up to 1 GiB per table. [Large transactions](../transactions.md#large-transactions) lists the commits that keep a smaller bound. |
| Materialized result | Unlimited over `pgwire` unless `vibedb.max_result_rows` or `vibedb.max_result_bytes` is set; 100,000 rows or 64 MiB by default through the embedded API |

See the [limits reference](limits.md#query-sql-and-pgwire) for other
budgets. To inspect a query, use `EXPLAIN` or `EXPLAIN ANALYZE`. The
query grammar also includes standalone `VALUES` and `TABLE`.

| Unsupported operation | Alternative |
| --- | --- |
| `REPLACE` | Specify the key and action with [ON CONFLICT](#insert-and-upsert). |
| Server file-path `COPY` (`0A000`) | Send a stream through the PostgreSQL connection with `COPY ... FROM STDIN` or `TO STDOUT`. |
| SQL-level `PREPARE` and `EXECUTE` (`0A000`) | Prepare through the client. PL/pgSQL dynamic SQL uses its own `EXECUTE`. A Go session also rejects `DEALLOCATE`. |
| Standalone `DECLARE ... CURSOR` (`0A000`) | Open a [procedure cursor](#returning-multiple-result-sets) and fetch on its transaction. |
| `SET search_path` to another schema, or a `client_encoding` other than UTF8 (`22023`) | Keep the public namespace and UTF-8. |
| General trigger programs | Check [supported trigger actions](#row-validation-triggers). |

Omit `VACUUM`, `REINDEX`, `CLUSTER`, `LOCK` and locale collations when
porting migrations. Over PostgreSQL wire the first four return `0A000`. The embedded driver accepts [dump comments](../../sql/driver/pgdump_compat_test.go)
such as `COMMENT ON TABLE` and `COMMENT ON COLUMN` but discards the text.

The [per-batch write limit](../../store/durable/store_file_options.go)
and [staged commits](../../sql/driver/staged_commit.go) above describe
the default file catalog. RF3 has separate [replication limits](limits.md).

## Source map

| Question | Implementation |
| --- | --- |
| How does SQL become a statement? | [Lexer](../../sql/lexer.go), [parser](../../sql/parser.go), [writes](../../sql/parse_dml.go), [MERGE](../../sql/merge.go) |
| What schema syntax parses? | [DDL](../../sql/parse_ddl.go), [sequences](../../sql/parse_sequence.go), [roles](../../sql/parse_rbac.go), [property graphs](../../sql/property_graph.go) |
| Which changes commit together? | [Inserts](../../sql/driver/write_insert.go), [updates](../../sql/driver/write_update.go), [transactions](../../sql/driver/tx.go), [foreign keys](../../sql/driver/foreign_key.go) |
| How do catalog operations run? | [Materialized views](../../sql/driver/matview.go), [statistics](../../sql/driver/analyze.go), [roles](../../sql/driver/rbac.go) |
| What changes on RF3? | [Replicated writes](../../gateway/replicated_sql_dml.go), [distributed transactions](../../gateway/replicated_sql_transaction.go) |
