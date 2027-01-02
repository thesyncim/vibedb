# SQL reference

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

VibeDB implements a subset of PostgreSQL syntax. Select either the
[Go API](../api/sql.md) or a [PostgreSQL client](../api/pgwire.md) when
running queries against it. Outputs shown on this page were captured with
`psql` against an embedded
[PostgreSQL endpoint](../api/pgwire.md#start-a-server) backed by a file
catalog, which formats string columns with JSON quotes by default (for
example, `"a1"`).

**Key differences from PostgreSQL:**

| Difference | Behavior |
| --- | --- |
| Unique keys in memory | Inserting into a memory or temporary table with a `UNIQUE` key reads the table's rows once per statement to index that key, so even a single-row insert scales with table size. |
| Dates and UUIDs | [`DATE`, `TIME`, `INTERVAL`, `UUID`, and `BYTEA` columns](#column-types) validate input using PostgreSQL rules but store the formatted output text (`'January 5, 2024'` in a `DATE` column reads back as `2024-01-05`). Comparisons and ordering use text rules. |
| Memory sessions | Role DDL, `CREATE FUNCTION` other than trigger functions, and `USING gin` / `USING gist` indexes require a file-backed catalog. |
| RF3 cluster | Accepts a smaller subset of schema changes than embedded sessions. |

Review [limits and unsupported families](#limits-and-unsupported-families)
before migrating an existing workload.

| Task | Section |
| --- | --- |
| Define a schema | [Column types, constraints, and indexes](#ddl-tables-indexes-and-views) |
| Store time-ordered or analytical data | [Range partitions](#range-partitioned-tables) · [Columnar tables](#columnar-tables) |
| Write rows | [Insert or upsert](#insert-and-upsert) · [Update, delete, or merge](#update-delete-and-merge) |
| Read rows | [SELECT](#select-expressions-and-predicates) · [Graph queries](#property-graphs) · [Streaming](#distributed-result-streaming) |
| Run multi-statement logic | [Procedures and cursors](procedures.md) |
| Enforce rules on writes | [Triggers and transition tables](triggers.md) |
| Port an application | [Limits](#limits-and-unsupported-families) · [Test a workload](../compatibility/sql-workload.md) |

## Lexical rules and statements

In Go, bind parameters with `?`. PostgreSQL clients send `$1`, `$2`, and so
on through `$32767`, which the wire server translates to native parameters.
Inside stored procedures, `$1` refers to a parameter of the routine or
dynamic `EXECUTE` command.

Keywords are case-insensitive while identifiers are case-sensitive; wrap
reserved words in double quotes when using them as identifiers. Single quotes
delimit string literals, `--` introduces line comments, and `/* ... */`
delimits block comments.

### Transactions and schema changes

PostgreSQL clients open transactions with `BEGIN` or `START TRANSACTION` and
close them with `COMMIT` or `ROLLBACK`. Go callers use `vibedb.WithTx` or
the connection's transaction methods; native Go sessions do not accept
`BEGIN` or `ROLLBACK` as SQL text. Issuing `ROLLBACK` without an active
transaction returns `25P01`.

Both embedded sessions and RF3 clusters support transactional table, index,
view, and sequence DDL (including `TRUNCATE`); inside a read-only
transaction, schema writes fail with `25006`. Procedure and trigger DDL
follow separate rules noted below.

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

Because the savepoint was placed after `CREATE TABLE` and before `INSERT`,
the table commits with zero rows. See [transactions](../transactions.md) for
Go error handling and multi-shard writes.

## DDL: tables, indexes, and views

The examples in this section and the next share the `accounts` table below,
keyed by `id`, with a default balance of `0` and a non-negative `CHECK`
constraint:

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

As in PostgreSQL, `ADD COLUMN` with a `DEFAULT` populates every existing
row, evaluating the expression once per row so `nextval()` and
`gen_random_uuid()` produce distinct values while `now()` stays constant
across the statement. `SERIAL` and identity columns number existing rows.
If any existing row violates the new column's type, `NOT NULL`, `CHECK`, or
foreign-key constraint, the `ALTER` is rejected; a crash leaves either the
entire change or none of it. On cluster tables, the default expression is
evaluated once for all existing rows, and `SERIAL`, identity, `nextval()`,
and column-level `CHECK` constraints are refused.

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

Any unrecognized type name fails with PostgreSQL's `42704`
(`type "widget" does not exist`). `NUMBER`, `STRING`, `CLOB`, `DATETIME`,
`ARRAY`, `OBJECT`, `ANY`, `TINYINT`, and `OID` are VibeDB aliases that
PostgreSQL does not accept; `TINYINT` maps to `smallint`, and `OID` maps to
signed `bigint` rather than PostgreSQL's unsigned `oid`. `BLOB`, `BINARY`,
`VARBINARY`, `ENUM`, `NVARCHAR`, `RECORD`, `STRUCT`, `GEOMETRY`, and
`GEOGRAPHY` also report `42704` with the reason in the hint, while `POINT`
reports `0A000`. PL/pgSQL
[record variables](#cursors-records-and-output-parameters) are a separate
feature.

#### Lengths and precisions

`VARCHAR(n)`, `CHAR(n)`, and `NUMERIC(p,s)` enforce PostgreSQL assignment
rules on every write path and expose their modifiers through the system
catalogs:

- Strings longer than `n` characters fail with `22001`, except that trailing
  spaces beyond `n` are truncated. Bare `CHAR` denotes `CHAR(1)`.
- `CHAR(n)` stores values without trailing spaces; comparisons and
  `length()` match PostgreSQL, while returned values omit PostgreSQL's
  blank padding.
- `NUMERIC(p,s)` rounds to `s` fractional digits (ties away from zero) and
  displays all `s` digits—so `1.005` stored in `NUMERIC(5,2)` becomes `1.01`,
  and `7` becomes `7.00`. Values that exceed precision fail with `22003`;
  negative scales are permitted.
- `NUMERIC` accepts numeric strings as input, while `NaN` and infinity are
  rejected.

#### Integer widths

`SMALLINT`, `INTEGER`, and `BIGINT` correspond to PostgreSQL's `int2`,
`int4`, and `int8`, and the wire protocol, `pg_attribute`, and `format_type`
report the declared width. `SERIAL` is `int4`, `SMALLSERIAL` is `int2`, and
`BIGSERIAL` is `int8`. Every write path—`INSERT`, `UPDATE`, `COPY`,
streamed `INSERT ... SELECT`, defaults, and `ALTER COLUMN ... TYPE`—applies
PostgreSQL assignment rules across local, temporary, columnar, and cluster
tables:

- Fractional numbers round to the nearest integer, ties away from zero
  (`1.5` stores `2`, `-2.5` stores `-3`).
- Text values pass through the integer input function (`' 7 '` stores `7`,
  `'0x10'` stores `16`, and `'1.5'` fails with `22P02`).
- Out-of-range values fail with `22003` (`smallint out of range`), including
  when narrowing an existing column with `ALTER COLUMN ... TYPE`.
- Integer arithmetic preserves the wider operand's width and checks range:
  `int2 + int2` yields `int2`, `int4 * int4` yields `int4`, and `abs`
  preserves its argument's type (so `abs(-32768::int2)` fails with `22003`).
- `SUM` over `int2` or `int4` yields `int8`; `SUM` over `int8` yields
  `numeric` without overflowing. `AVG` over any integer type yields
  `numeric`.

Integer columns declared in a startup table-schema file carry no SQL width
and map to `int8`. On cluster tables, `SERIAL`, `SMALLSERIAL`, and
`IDENTITY` integer columns are `int8` backed by a 63-bit cluster ID
generator rather than a per-table sequence—matching CockroachDB's
`serial_normalization = rowid`.

**Text-backed temporal, UUID, and binary types.** The declarations `DATE`,
`TIME`, `TIME WITH TIME ZONE`, `DATETIME`, `TIMESTAMP`, `TIMESTAMPTZ`,
`INTERVAL`, `UUID`, `BYTEA`, `INET`, `CIDR`, `MACADDR`, and `XML` are all
stored as JSON strings, so comparisons and ordering follow text rules. Date,
time, interval, `UUID`, and `BYTEA` columns validate every write using
PostgreSQL input rules and store PostgreSQL's canonical output text:

| Type | Written | Stored |
| --- | --- | --- |
| `DATE` | `'January 5, 2024'`, `'1/5/2024'`, `'20240105'` | `2024-01-05` |
| `TIME` | `'1:02 pm'`, `'10:11:12.1234567'` | `13:02:00`, `10:11:12.123457` |
| `TIME WITH TIME ZONE` | `'10:11+02'` | `10:11:00+02` |
| `INTERVAL` | `'1 day 2 hours'`, `'P1Y2M'`, `'@ 1 day ago'` | `1 day 02:00:00`, `1 year 2 mons`, `-1 days` |
| `UUID` | `'{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}'` | `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11` |
| `BYTEA` | `'abc'`, `'\x0A0B'` | `\x616263`, `\x0a0b` |
| `TIMESTAMP`, `TIMESTAMPTZ` | `'2026-01-02 03:04:05+02'` | `2026-01-02T01:04:05.000000Z` (UTC, microseconds) |

Dates are parsed under `DateStyle` `ISO, MDY`. Dates and timestamps span
years 1 through 9999 plus `infinity` and `-infinity` so lexicographical
order aligns with chronological order. Invalid input raises PostgreSQL's
SQLSTATE (`22007` for invalid syntax, `22008` for out-of-range fields such
as `2024-02-30`, `22009` for timezone offsets beyond 15:59, `22015` for
interval overflow, `22P02` for invalid `UUID`, and `22023` for malformed
`BYTEA` hex); the error message names the column while omitting the rejected
value. A `[]byte` parameter bound to a `BYTEA` column is parsed as bytea
text input, matching PostgreSQL text-format parameters.

`JSON` and `JSONB` columns accept any JSON value, rejecting malformed text
that opens an object or array with `22P02`. In `JSONB`, objects retain the
last occurrence of duplicate keys and store numbers in `NUMERIC` spelling
(`1e2` becomes `100`). Behavior differs from PostgreSQL in four respects:
keys sort by raw bytes rather than shortest-first, output omits spaces after
`:` and `,`, scalar text such as `5` or `nope` is stored as a JSON string,
and `JSON` columns sort keys and strip whitespace instead of preserving the
raw input text.

Current-time functions follow PostgreSQL semantics. `now()`,
`transaction_timestamp()`, `current_timestamp`, `localtimestamp`,
`current_time`, `localtime`, and `current_date` return the start timestamp
of the current transaction—remaining identical across statements inside a
transaction block and across every evaluation site (column `DEFAULT`,
`CHECK`, triggers, `INSERT ... SELECT`, `UPDATE`, `MERGE`, `RETURNING`, and
subqueries). Outside a transaction block, each statement runs as its own
transaction. `statement_timestamp()` returns the start of the current
statement: over the PostgreSQL wire protocol that is the arrival of the
`Query` or `Execute` message (so statements within a single simple-query
message share it, while an extended-protocol transaction begins at its first
`Parse`). `clock_timestamp()` reads the wall clock on every invocation. The
same rules hold across embedded, server, and RF3 cluster databases, with the
gateway propagating each statement's clock to participating shards.

Timestamp arithmetic with `INTERVAL` and `to_timestamp(seconds)` are
supported. `to_timestamp(seconds)` takes Unix epoch seconds, rounds to
microseconds, and covers years 1–9999; the two-argument
`to_timestamp(text, text)` form fails with `42804`.

| Expression | Result |
| --- | --- |
| `now()` | `2026-12-18T19:58:31.634307Z` |
| `current_date` | `2026-12-18` |
| `to_timestamp(0)` | `1970-01-01T00:00:00.000000Z` |
| `now() + INTERVAL '1 day' > now()` | true |

SQL-standard value functions—`current_date`, `current_time`,
`current_timestamp`, `localtime`, `localtimestamp`, `current_user`,
`current_role`, `session_user`, `current_catalog`, and `current_schema`—are
keywords and must be written without parentheses (`current_date()` fails
with `42601`). `current_time`, `current_timestamp`, `localtime`, and
`localtimestamp` accept an optional precision argument such as
`current_timestamp(0)`. Double-quote these names (for example,
`"current_date"`) when referencing a column.

### Constraints and generated values

| Requirement | Embedded SQL behavior |
| --- | --- |
| Identify a row | Primary keys may span up to eight columns (a ninth returns `42601`). An RF3 cluster table must declare a key of one to four columns, because the key also decides which shard stores the row; other declarations return `0A000`. Use `UNIQUE` constraints for additional keys. |
| Validate a value | `NOT NULL`, `DEFAULT`, and `CHECK` report `23502` on missing required values and `23514` on failed checks. `CHECK` expressions reject mutable date keywords like `'today'` (requiring explicit dates). |
| Reference a parent | `FOREIGN KEY ... REFERENCES` supports `NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`, and `SET DEFAULT` for both updates and deletes, reporting `23503` over PostgreSQL wire. Multi-table actions roll back together, including to a savepoint. |
| Exclude overlapping date ranges | Bitemporal `DATERANGE` exclusion using `EXCLUDE USING gist` reports `23P01` on conflict. |
| Generate a key | `GENERATED { ALWAYS \| BY DEFAULT } AS IDENTITY` and serial columns draw from sequences. Supplying a value to a `GENERATED ALWAYS` column returns `428C9` unless `OVERRIDING SYSTEM VALUE` is specified. |
| Derive a stored value | `GENERATED ALWAYS AS (...) STORED`. |

Durable sequences are managed with `CREATE SEQUENCE`, `ALTER SEQUENCE`, and
`DROP SEQUENCE`, and accessed through `nextval()`, `currval()`, `setval()`,
and `lastval()`. Memory, file, and cluster sessions share
one sequence engine (`github.com/thesyncim/vibekit/sequence`), which persists
each reservation before issuing values so crashes can introduce gaps but
never duplicate values. File-backed databases reserve 32 values per write,
matching PostgreSQL. On an RF3 cluster, each sequence is stored as a
separate record in the replicated catalog and each reservation is one
catalog write: `nextval()` reserves one value (or `CACHE n`), and
`INSERT ... VALUES` reserves values for all rows in a single batch.
Gateways without a replicated catalog reject `CREATE SEQUENCE` with `0A000`.
A gateway continues serving values from its held `CACHE` even after another
gateway alters or drops the sequence.

Unlike PostgreSQL, `nextval()` and `setval()` do not block on another
session's open `ALTER SEQUENCE` or `TRUNCATE ... RESTART IDENTITY`. Their
drawn values count as occurring before the change: without `RESTART`, the
altered sequence resumes after them, and if the altering transaction also
drew values without `RESTART`, its `COMMIT` fails with `40001` rather than
reusing a value.

### Change a table

`CREATE TABLE ... AS SELECT` populates a new table from a query result.
`CREATE TEMP TABLE` creates a session-scoped table whose lifetime is
controlled by `ON COMMIT PRESERVE ROWS`, `ON COMMIT DELETE ROWS`, or
`ON COMMIT DROP`. In file-backed sessions, temporary tables cannot declare
foreign keys; in memory sessions, all tables (temporary or permanent) can.

`ALTER TABLE` supports adding, dropping, or renaming columns, changing
column types, setting or dropping defaults or `NOT NULL` constraints, adding
named `CHECK`, `UNIQUE`, or foreign-key constraints, and renaming the table
with `RENAME TO`. Existing rows must satisfy the altered definition:
`SET NOT NULL` with a missing value returns `23502`, a type conversion that
existing values cannot satisfy returns `23514`, duplicate values under a new
`UNIQUE` constraint return `23505`, and orphaned rows under a new foreign
key return `23503`. Adding a primary key or `EXCLUDE` constraint inside a
transaction, or to a memory or temporary table, returns `0A000`; memory and
temporary tables also reject `EXCLUDE` in `CREATE TABLE`. On cluster tables,
`ADD COLUMN` accepts only constant `DEFAULT` expressions, and
`ALTER COLUMN ... TYPE ... USING` cannot read the clock, session state,
sequences, or random functions (both return `0A000`); add the column
without a default, populate rows with `UPDATE`, and then run
`ALTER COLUMN ... SET DEFAULT`.

Use `DROP TABLE ... RESTRICT` or `DROP TABLE ... CASCADE`; `RESTRICT`
returns `2BP01` if a foreign key still references the table. Check
[cluster DDL](../api/pgwire.md#protocol-timeouts-and-live-introspection)
before running embedded migrations against RF3.

### Range-partitioned tables

A partitioned table divides its rows among child tables by ranges of one
column. Predicates on that column let the planner skip children, and
expiring old data drops whole child tables instead of deleting rows. File
catalogs route rows to partitions only for some statements, so read
[where partitions work](#where-partitions-work) before loading data.

**`EXPIRE PARTITIONS` permanently deletes data, and there is no undo.**
Omitting `BEFORE` (or specifying `BEFORE 'NOW()'`, `'NOW()-...'`, or
`'NOW()+...'`) requires a temporal partition key (`TIMESTAMP`,
`TIMESTAMPTZ`, or `DATE`) and is rejected on integer or text keys instead
of comparing bounds against Unix nanoseconds. On an integer partition key,
always pass an explicit integer cutoff in the key's own unit.

The following statements run in autocommit mode on a file catalog. The
[partition tests](../../sql/driver/partition_test.go) check the results
noted in the comments:

```sql
CREATE TABLE logs (
    id BIGINT PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL,
    msg TEXT
) PARTITION BY RANGE (ts) WITH (retention = '7d', partition_interval = '1d');

INSERT INTO logs (id, ts, msg) VALUES
    (1, '2026-01-10T01:00:00Z', 'a'),
    (2, '2026-01-11T12:30:00Z', 'b'),
    (3, '2026-01-12T23:59:59Z', 'c');  -- creates three daily partitions

SELECT id, msg FROM logs
WHERE ts >= '2026-01-11T00:00:00Z' AND ts < '2026-01-12T00:00:00Z';
-- returns (2, b); EXPLAIN reports Partitions Pruned: 2/3

ALTER TABLE logs EXPIRE PARTITIONS BEFORE '2026-01-12T00:00:00Z';
-- drops two partitions and leaves one row
```

The parent's `WITH` clause accepts four options, all of which require
`PARTITION BY RANGE`:

| Option | Effect |
| --- | --- |
| `partition_interval` | A routed write creates the missing partition for its key, aligned to a multiple of this interval. The new table is named `<parent>_p_<start>`, with the start in key units (nanoseconds for time keys) and an `m` prefix when it is negative. |
| `retention` | Default age for `EXPIRE PARTITIONS` without `BEFORE`. Nothing expires until that statement runs. |
| `cluster_by` | Comma-separated columns that `SEAL` sorts by in a columnar table. |
| `skip_columns` | Comma-separated text columns that `SEAL` indexes for block skipping. Without it, `SEAL` uses every text column. |

With `cluster_by`, a [sealed leaf](../formats/storage-leaves.md#14-typed-columnar-primary-leaves-vclf)
stores its first physical key and derives subsequent keys from row positions.
The SQL primary key remains a column. Duplicate and conflict checks still use
the SQL key. Physical positions can change when a partition is resealed.

Durations take the forms `'500ms'`, `'60s'`, `'1h30m'`, `'1d'`, and `'2w'`.
A bare positive integer such as `'100'` counts key units for an integer key
and nanoseconds for a `DATE`, `TIMESTAMP`, or `TIMESTAMPTZ` key. Use the
bare form for integer keys, because a unit suffix always converts to
nanoseconds.

#### Create and manage partitions

| Statement | Effect |
| --- | --- |
| `CREATE TABLE c PARTITION OF p FOR VALUES FROM (x) TO (y)` | Creates a child for keys from `x` up to but not including `y`. `MINVALUE` and `MAXVALUE` leave a side open. An overlap with an existing child is refused. |
| `CREATE TABLE c PARTITION OF p FOR VALUES DEFAULT` | Creates the one child that receives keys no other child covers. |
| `ALTER TABLE p ATTACH PARTITION c FOR VALUES ...` | Adopts an existing table with the same primary key. **It does not check the table's rows or columns.** Rows outside the bound stay in `c`, and pruned queries miss them. |
| `ALTER TABLE p DETACH PARTITION c` | Turns `c` back into an ordinary table and keeps its rows. |
| `ALTER TABLE p EXPIRE PARTITIONS [BEFORE cutoff]` | Drops each child whose upper bound is at or below the cutoff and returns the number dropped. The default partition is never dropped. |
| `ALTER TABLE p SEAL` | Rewrites every [columnar](#columnar-tables) child. Row-format children are unchanged. |
| `DROP TABLE c` | Detaches and deletes one child. |
| `DROP TABLE p` | Fails while children are attached. `DROP TABLE p CASCADE` deletes the children too. |

A time cutoff can be a timestamp, `'NOW()'`, or an offset such as
`'NOW()-7d'`. `EXPIRE` and `CASCADE` commit in batches when many children are
involved, so an error can leave some of them dropped. Run the statement
again to finish.

#### Partitioned writes and keys

The [partition write path](../../sql/driver/partition_dml.go) differs from
PostgreSQL in ways that affect correctness:

- **Multi-partition DML is atomic.** Autocommit statements on a
  partitioned parent execute inside an implicit transaction, and
  in-transaction multi-partition writes run under an internal savepoint, so
  a mid-statement failure rolls back every partition touched by the
  statement. Multi-partition commits—including columnar children—publish
  atomically through the transaction log while preserving native `VCLF`
  layout.
- **Keys are unique only within a partition.** Primary-key, `UNIQUE`, and
  `ON CONFLICT` checks look at the target child alone. Include the partition
  column in the primary key when the same key could arrive in two ranges.
- **`UPDATE` does not move rows.** Changing the partition column leaves the
  row in its original child, where queries on the new value can miss it.
  Delete the row and insert it again instead.
- **`LIMIT` applies to one partition at a time.** An `UPDATE` or `DELETE`
  with `LIMIT 100` can change 100 rows in every matching child. Restrict
  such statements to a single partition. `RETURNING` merges rows across all
  processed partitions.
- **The partition column must have a value.** `INSERT` rejects a missing or
  `NULL` key, and also a key that no child covers when the parent has neither
  a default child nor `partition_interval`.

An equality, range, `BETWEEN`, or `IN` predicate on the partition column
prunes children for reads, updates, and deletes. `EXPLAIN` reports the
outcome as `Partitions Pruned: 2/3 (scanned: 1)`.

#### Where partitions work

File catalogs route writes and reads on a partitioned parent across its
child partitions both in autocommit mode and inside explicit `BEGIN`
transactions:

| Operation on the parent in a file catalog | Behavior |
| --- | --- |
| Autocommit `SELECT`, `UPDATE`, `DELETE`, `INSERT ... VALUES`, and `INSERT ... SELECT` | Routed, pruned, and atomic across partitions for both row and columnar parents (provided the parent has no triggers). |
| `COPY ... FROM STDIN` (autocommit and inside `BEGIN`) | Routed into child partitions for both row and columnar parents, and atomic across partitions. |
| Statements inside `BEGIN` | `INSERT` (`VALUES` and `SELECT`), `UPDATE`, `DELETE`, `RETURNING`, and `SELECT` route across child partitions and observe uncommitted writes. Direct child `INSERT` validates partition bounds inside `BEGIN`. Auto-creating missing `partition_interval` children requires autocommit or `READ COMMITTED`. |

Other deployments treat the clause differently:

| Deployment | Behavior |
| --- | --- |
| Memory session or temporary table | The clause is accepted and ignored, which produces an ordinary table. |
| RF3 cluster | The table is stored as one relation per shard, placed by primary key, with no child tables. `EXPIRE PARTITIONS` rewrites each shard without the rows below the cutoff, and `SEAL` rewrites its columnar storage. `ATTACH` and `DETACH` are not implemented. |

### Columnar tables

`USING columnar` stores a table's columns in separate typed vectors, which
suits scans and aggregates that read a few columns of many rows. The
default is the row format, also spelled `USING row`, `heap`, or `document`;
any other method is refused.

```sql
CREATE TABLE metrics (
    id BIGINT PRIMARY KEY,
    ts BIGINT NOT NULL,
    latency_ms DOUBLE PRECISION
) USING columnar;
```

Every column must be declared, typed, and top-level. Integer, floating
point, boolean, and text columns use fixed vector types. `NUMERIC`,
`DECIMAL`, `MONEY`, and JSON columns use a dynamic encoding that preserves
exact values. One `INSERT ... VALUES` statement accepts at most 65,536 rows
or 64 MiB, so load larger inputs with `COPY`. `ALTER TABLE t SEAL` rewrites
the stored blocks after a load; it has no effect on an empty or row-format
table. See [storage leaves](../formats/storage-leaves.md) for the layout and
[query execution](../design/query-execution.md) for the scan paths.

### Choose an index

Exact indexes cover one to eight scalar paths (including nested paths such
as `profile.email`), indexing JSON nulls while skipping missing fields and
containers. Unique indexes reject duplicate tuples whenever every component
is non-null.

| Lookup | Index |
| --- | --- |
| Rank text on one string path | `USING tin` with `==>` and `SCORE()` |
| PostgreSQL text search | `to_tsvector` with `@@` (`.vfts`) |
| Trigrams | `pg_trgm` (`.vtrgm`) |
| Vector neighbors | HNSW (`.vhnsw`) or BGE-M3 sparse vectors (`SPARSEVEC`, `.vspv`) |
| Date ranges | `DATERANGE` (`.vrng`) |

Unique indexes cover plain columns across every row; `CREATE UNIQUE INDEX`
with an expression, a `WHERE` clause, or an access method fails with
`0A000`. To enforce uniqueness on an expression, index a stored generated
column instead:

```sql
CREATE TABLE users (
  id INTEGER PRIMARY KEY,
  email TEXT,
  email_key TEXT GENERATED ALWAYS AS (lower(email)) STORED
);
CREATE UNIQUE INDEX users_email ON users(email_key);
```

Lookup indexes accept expressions and `WHERE` clauses, but store the first
column of the expression for every row; queries remain exact because a
predicate on the expression itself scans the table. `DESC`, `NULLS FIRST`,
and `NULLS LAST` do not alter the stored index order.

The index grammar accepts `USING tin`, `hnsw`, `gin`, and `gist`,
expression keys, `WHERE`, `INCLUDE`, `DESC`, and null ordering clauses;
inspect `EXPLAIN` output to verify how a given query executes. See
[search](../api/search.md) and [SIMD](../simd.md) for execution details, and
remove indexes with `DROP INDEX`.

### Views, statistics and access

- Durable views created with `CREATE [OR REPLACE] VIEW` are read-only and
  parameterless; expansion stops at depth 32, 1,024 references, or 16 MiB.
  Remove views with `DROP VIEW`.
- Materialized views persist query results and are managed with
  `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW`, and
  `DROP MATERIALIZED VIEW`. Rows are written in batches as produced, or held
  in memory until commit inside an explicit transaction.
- `ANALYZE` computes fixed-memory HyperLogLog estimates for tables and
  columns. Because memory sessions maintain exact row counts, `ANALYZE`
  there only validates its target.
- `CREATE EXTENSION` installs registered extensions from
  [vibedb-ext/registry.go](https://github.com/thesyncim/vibedb-ext/blob/main/registry.go). See
  [extending SQL](../api/sql.md#extending-sql) for SQL, PL/pgSQL, and native plan
  functions, replacement, and removal.
- Role DDL accepts `ROLE` or `USER`; `GRANT` and `REVOKE` manage memberships
  and privileges on tables, views, sequences, schemas, and databases, and
  `SET ROLE` / `RESET ROLE` switch active roles. As in PostgreSQL, a write
  statement also requires `SELECT` on its target table whenever it reads a
  column (in `WHERE`, `SET`, or `RETURNING`, for example) or specifies a
  conflict target; VibeDB additionally requires `SELECT` when a `MERGE`
  contains a subquery or an unqualified source column in `ON`,
  `WHEN MATCHED`, or `RETURNING`, or when a subquery nests a correlated
  subquery. Embedded authorization reads durable role state through
  lock-free copy-on-write snapshots, whereas RF3 uses cluster-wide durable
  compare-and-swap updates with SCRAM login, `pg_roles`, and `\du`.

## INSERT and upsert

Explicitly list column names for SQL shared with RF3. In the example below,
running the upsert twice creates the account with balance `25` and then
increments it to `50`:

```sql
INSERT INTO accounts AS t (id, balance, active) VALUES ('a1', 25, TRUE)
ON CONFLICT (id) DO UPDATE SET balance = t.balance + EXCLUDED.balance
RETURNING id, balance;
```

```text
"a1"|25
"a1"|50
```

The target alias `t` references the existing row while `EXCLUDED` references
the proposed row; use `DO NOTHING` to ignore conflicts. Conflict targets must
match a suitable unique key: from either `VALUES` or a query, memory and
file sessions can both target a
[unique email](../compatibility/sql-workload.md#check-conflict-targets) on
durable, memory, or temporary tables.

Embedded inserts also support `DEFAULT VALUES`, `INSERT ... SELECT`, and
identity overrides via `OVERRIDING SYSTEM VALUE` or
`OVERRIDING USER VALUE`. On flat declared tables, positional value lists
follow column declaration order: for `scores`, `INSERT INTO scores VALUES
(7, 25)` assigns `player = 7` and `points = 25`. Rows may omit trailing
columns to receive defaults provided every row in the `VALUES` list has the
same length; `INSERT INTO scores SELECT player, points FROM staging` must
supply every column.

**Name the column for a single scalar.** Without a column list, a lone
placeholder, quoted string, or JSON literal is interpreted as a whole row
document.

## UPDATE, DELETE, and MERGE

The first two statements operate on `accounts`; the `MERGE` expects a
`staging` table with columns `id`, `closed`, and `delta`, deleting closed
matching accounts, adjusting balances for open matches, and inserting new IDs:

```sql
UPDATE accounts AS a SET balance = a.balance + ? WHERE a.id = ? RETURNING id, balance;
DELETE FROM accounts WHERE active = FALSE ORDER BY id LIMIT 100 RETURNING id;
MERGE INTO accounts AS t USING staging AS s ON t.id = s.id
WHEN MATCHED AND s.closed THEN DELETE
WHEN MATCHED THEN UPDATE SET balance = t.balance + s.delta
WHEN NOT MATCHED THEN INSERT (id, balance) VALUES (s.id, s.delta)
RETURNING t.id, t.balance;
```

`UPDATE` processes rows in primary-key order and enforces unique constraints
row by row, as in PostgreSQL. A row may claim a value vacated by an earlier
row in the same statement, but not one still occupied by a later row—so
swapping two unique values in one statement fails with `23505` and rolls
back all changes. Use a temporary spare value across three statements in a
single transaction instead.

### Assign several columns at once

Row-constructor assignment updates multiple columns from the same original
row snapshot; the statement below swaps two columns and resets a third to
its declared default:

```sql
UPDATE inventory SET (reserved, available) = (available, reserved),
                     note = DEFAULT
WHERE id = 7
RETURNING *;
```

`ROW(available, reserved)` is equivalent. Each target column may appear only
once, and the expression count must match the target list. A row assignment
may also evaluate a `SELECT` without `FROM` against the current row:

```sql
UPDATE inventory SET (reserved, available) =
    (SELECT available, reserved WHERE available IS NOT NULL)
WHERE id = 7;
```

All expressions read the pre-update row; if the inner predicate filters it
out, both targets receive SQL `NULL`. Restrict the inner predicate to a
simple comparison—reading another table inside this subquery is unsupported.

To apply distinct per-key updates in one statement, join a `VALUES` list:

```sql
UPDATE inventory AS t
SET available = t.available + v.delta
FROM (VALUES (7, 2), (9, -1)) AS v(id, delta)
WHERE t.id = v.id
RETURNING t.id, t.available;
```

### Return changed rows

On a single flat declared table in an embedded session, `INSERT`, `UPDATE`,
and `DELETE` with `RETURNING *` emit target columns in declaration order
(`RETURNING t.*` does the same for alias `t`), while `RETURNING "$doc"`
emits a single document. For `MERGE`, list output columns explicitly, since
`MERGE ... RETURNING *` still returns only the target document.

In an embedded joined update, qualify source columns by alias to project
values read from the joined table:

```sql
UPDATE inventory AS t SET available = t.available + d.delta
FROM deliveries AS d WHERE t.id = d.item_id
RETURNING t.id, t.available, d.delta AS received;
```

Use `RETURNING t.*` for target columns or `FROM`/`USING` wildcards for
joined sources. Row-store tables without primary keys retain distinct
identities for duplicate rows, modifying each target row at most once per
statement (when source values differ, ensure at most one source matches each
target).

On a cluster, `INSERT`, `UPDATE`, or `DELETE` inside `WITH` fails with
`0A000` before writing anything, while joined DML `RETURNING` may project
columns from `FROM`/`USING` sources. In all modes, data-modifying CTEs nested
below the top level or placed inside a view return `0A000`, matching
PostgreSQL.

Embedded SQL supports `UPDATE ... FROM`, `DELETE ... USING`, data-modifying
CTEs, `ORDER BY ... LIMIT`, and `RETURNING`. `MERGE INTO` accepts
`WHEN MATCHED` and `WHEN NOT MATCHED` branches with optional `AND` guards
and update, delete, insert, or `DO NOTHING` actions across file, temporary,
and memory-session tables (with or without primary keys). Assigning a
primary-key column via `UPDATE` moves the row to its new key, whereas
replacing the whole `"$doc"` document must preserve the key or fails with
`0A000`. Across memory, file, and cluster engines, `MERGE` completes each
source row sequentially—action expressions, cardinality check (`21000`),
`BEFORE ROW` triggers, generated columns, types, `NOT NULL`, `CHECK`,
primary key, and unique indexes—before advancing to the next source row,
matching PostgreSQL 16. A later source row may therefore reuse a key or
unique value released by an earlier row, and errors from earlier rows take
precedence over later ones.

The gateway also supports ordered and limited updates and deletes over
non-primary-key predicates. See the
[RF3 tests](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_sql_dml_test.go) and
[cluster transaction limits](../api/pgwire.md#writes-on-the-cluster-endpoint).

## SELECT, expressions, and predicates

For historical reads on RF3, see [`AS OF SYSTEM TIME`](../design/as-of-reads.md);
the requested timestamp must lie within the history window retained by each
target.

```sql
WITH [RECURSIVE] ...
SELECT [ALL | DISTINCT [ON (...)]] projection [, ...]
[FROM relation] [WHERE predicate] [GROUP BY ...] [HAVING predicate]
[WINDOW name AS (...)] [ORDER BY key [ASC|DESC] [NULLS FIRST|LAST]]
[LIMIT {n | ALL}] [OFFSET n [ROW | ROWS]]
[FOR {UPDATE | NO KEY UPDATE | SHARE | KEY SHARE} [OF table, ...] [NOWAIT | SKIP LOCKED]];
```

Following PostgreSQL, `ORDER BY` sorts `NULL` values and missing document
fields last for `ASC` and first for `DESC`, unless overridden per key with
`NULLS FIRST` or `NULLS LAST`. The same rule applies inside `OVER`, ordered
aggregates, and `DISTINCT ON`.

### Choose the result columns

On flat declared tables, `SELECT * FROM scores` and `SELECT s.* FROM scores
AS s` return columns in declaration order, while `SELECT "$doc" FROM scores`
returns one document including any undeclared fields. Schemaless tables,
nested field declarations, and standalone `TABLE scores` return one document
per row (such as `{"player":7,"points":25}`).

Declared tables—those defined with a top-level column list such as
`CREATE TABLE scores (player INTEGER PRIMARY KEY, points INTEGER)`—bind
column names using PostgreSQL rules: referencing an undeclared column raises
`42703` across every clause (select list, `WHERE`, `ORDER BY`, `RETURNING`,
`INSERT` column list, `SET` target, `ON CONFLICT` target or action, and
`MERGE` condition or action), and an unknown table qualifier such as
`SELECT x.points FROM scores` raises `42P01`. Document tables (created
without a column list, with only a key constraint such as
`CREATE TABLE events (PRIMARY KEY (id))`, or with nested field declarations)
accept arbitrary field names. Whole-document writes into a declared table
may still carry undeclared fields, readable via `"$doc"` (for example,
`SELECT "$doc".source FROM scores`). These rules apply uniformly across
embedded, file, memory, and cluster sessions, inside or outside
transactions.

In joins, qualify columns with table aliases for clarity. Embedded sessions
also resolve unqualified names when every input is a declared table and
exactly one declares that column; given `tickets(ticket, seat)` and
`fares(fare, price)`, the following query runs locally:

```sql
SELECT seat, price FROM tickets, fares WHERE ticket = fare;
```

Always qualify shared names, derived columns, and JSON paths in schemaless
joins. `INNER`, `LEFT`, `RIGHT`, `FULL`, and `CROSS JOIN` are supported,
along with `USING` and `LATERAL` where applicable.

### Sort, deduplicate and page

`SELECT DISTINCT` deduplicates after evaluating output expressions (and
after `HAVING` for grouped queries); every `ORDER BY` term must appear in
the select list. For `DISTINCT ON`, place the `DISTINCT ON` expressions
first in `ORDER BY`, followed by tie-breakers:

```sql
SELECT DISTINCT ON (active) active, id, balance
FROM accounts
ORDER BY active, balance DESC, id;
```

Sort keys may be expressions, output aliases, or ordinals—except after
`UNION`, `INTERSECT`, or `EXCEPT`, where only output names and ordinals are
accepted. Missing keys extend the sort, and placeholders cannot be used as
sort keys.

Combine queries with `UNION`, `INTERSECT`, or `EXCEPT` (each with `ALL` or
`DISTINCT`), and paginate single or combined results using
`OFFSET n ROWS FETCH NEXT m ROWS ONLY` or `FETCH FIRST n ROWS WITH TIES`
(`FETCH FIRST ROW ONLY` returns at most one row; `WITH TIES` requires
`ORDER BY`, and on RF3 multi-shard plans it falls back to coordinator
evaluation). Use either `LIMIT` or `FETCH` on a given query; combining both
fails with `42601`.

`WITH RECURSIVE` stops at 1 GiB of rows and supports both relation-backed
and tableless anchors (such as `SELECT 1`):

```sql
WITH RECURSIVE n(i) AS (
    SELECT 1
    UNION ALL
    SELECT i + 1 FROM n WHERE i < 10
)
SELECT COUNT(*) FROM n;
```

This query returns `10`. Chained CTEs (including CTE bodies that reference
earlier CTEs across joins) expose their output column names to later CTEs
and the outer query. Without the `WHERE` predicate, recursive execution
aborts with `recursive term needs iteration 1001, exceeding the limit of 1000`.

### Integers and input width

Typed integer constants such as `INT2 '-0x8000'` (`-32768`) and
`INT4 '1_000'` (`1000`) accept `0b`, `0o`, and `0x` prefixes while treating
a bare leading zero as decimal, enforcing signed width bounds at parse time:

| Constant | Signed width |
| --- | ---: |
| `SMALLINT`, `INT2` | 16 bits |
| `INTEGER`, `INT`, `INT4` | 32 bits |
| `BIGINT`, `INT8` | 64 bits |

Invalid syntax reports `22P02` and overflow reports `22003`. Casts to
integer types round like PostgreSQL (`2.7::int` is `3`, `(-2.5)::int` is
`-3`), whereas text inputs must already be formatted as integers
(`'2.7'::int` fails with `22P02`).

### Validate text before conversion

`pg_input_is_valid(value, type_name)` returns a boolean (or `NULL` if
either argument is `NULL`), validating against the built-in types below
without executing SQL derived from the type name and leaving the input
unchanged. Unsupported targets such as user-defined domains fail with
`0A000`.

```sql
SELECT pg_input_is_valid('50000', 'int2');        -- false
SELECT pg_input_is_valid('99.994', 'numeric(4,2)'); -- true
SELECT pg_input_is_valid('99.995', 'numeric(4,2)'); -- false
```

In the last call, `'99.995'` rounds to `100.00` before the precision check,
exceeding the two digits allowed to the left of the decimal point.

| Type name | Input rules |
| --- | --- |
| `bool`, integer types above, `int2vector` | Validate a boolean, a signed integer, or a vector of small integers. |
| `text`, `name`, `varchar`, `char(n)`, `varchar(n)` | Limits count Unicode characters; extra trailing spaces are allowed. Bare `char` means `char(1)`. |
| `numeric`, `decimal`, `numeric(p,s)` | Precision ranges from 1 to 1,000 and scale from −1,000 to 1,000. |
| `float4`, `real`, `float8`, `double precision`, `float(p)` | Check a floating-point input. |
| `uuid`, `oid`, `oidvector` | Validate a UUID, an object ID, or a list such as `20 23 25`. OIDs interpret a leading zero as octal and `0x` as hexadecimal. |
| `tid`, `pg_lsn` | A tuple ID pairs a block number with an offset, as in `(24,7)`. A WAL location has one to eight hex digits per side, as in `16/B374D848`. |
| `inet`, `cidr` | Both accept IPv4 and IPv6. `192.0.2.5/24` fits `inet`, while `cidr` requires zeroed host bits (as in `192.0.2.0/24`). Short and hexadecimal networks like `10/8` and `0xc00002/24` are accepted. |
| `macaddr`, `macaddr8` | Both accept `08:00:2b:01:02:03` and `0800.2b01.0203`; `macaddr8` accepts `08:00:2b:ff:fe:01:02:03`, and `macaddr` accepts unpadded `8:0:2b:1:2:3`. |
| `bytea` | Accepts hex pairs or octal escapes. |
| `date`, `time`, `timetz`, `time with time zone`, `interval` | Follow the rules of the matching column types above. |
| `bit`, `bit(n)`, `bit varying(n)`, `varbit(n)` | Bare `bit` requires one bit, fixed width requires exactly `n` bits, and varying width accepts up to `n`. Each hex digit after `X` counts as four bits; `pg_catalog.bit` has no default length limit. |
| `json`, `jsonb` | Both check JSON syntax. For `jsonb`, numbers must fit `numeric`, and strings and keys must contain paired Unicode surrogates and no `\u0000` escapes. |

### Paths and arrays

Access nested fields with `profile.name`, declared array elements using
PostgreSQL 1-based bracket subscripting (`tags[1]`), and the full row
document with `"$doc"`. JSON operators include `->`, `->>`, `?`, `?|`,
`?&`, and `jsonb_set`, including `->` and `->>` immediately after
`json`/`jsonb` casts and JSON-returning functions. On declared array
columns, `tags->>0` remains 0-based JSON text extraction.
`json_extract_path` and `jsonb_extract_path` return JSON `null` (distinct
from SQL `NULL`) when a present key holds JSON null, while the `_text`
variants and missing keys return SQL `NULL`. Quantified comparisons with
`ANY` or `ALL` work over bound arrays, `ARRAY[...]`, paths, and computed
arrays such as `string_to_array(...)` or `tsvector_to_array(...)`.

```sql
SELECT a.id, t.tag, t.position
FROM accounts AS a
CROSS JOIN LATERAL unnest(a.tags) WITH ORDINALITY AS t(tag, position);
```

`unnest` inside `FROM` can reference preceding inputs even when `LATERAL` is
omitted. Null or empty arrays yield zero rows unless preserved with
`LEFT JOIN LATERAL ... ON true`; multiple array arguments iterate in
parallel, padding shorter arrays with `NULL`. Bound arrays such as
`?::text[]` and outer columns in correlated scalar subqueries are also
supported. A single-argument `unnest` forming an entire select-list item
expands rows in the same manner (include it in `GROUP BY` for aggregate
queries).

### Expressions and filters

- Arithmetic (`+`, `-`, `*`, `/`, `%`) follows operand SQL types, matching
  PostgreSQL. Integer division truncates toward zero (`7 / 2` is `3`,
  `-7 / 2` is `-3`), and `%` takes the dividend's sign. Introducing a
  `NUMERIC` operand promotes the expression to numeric, preserving
  PostgreSQL's display scale (`+`, `-`, and `%` take the larger scale; `*`
  sums them, so `1.5 * 100` is `150.0` and `1.50 - 1.50` is `0.00`).
  Numeric division retains at least 16 significant digits and never fewer
  fractional digits than either operand, rounding half away from zero
  (`7 / 2.0` is `3.5000000000000000` and `5::numeric / 6` is
  `0.83333333333333333333`). Untyped operands such as JSON paths or untyped
  parameters default to numeric. Integer literals are `integer` when they
  fit in 32 bits and `bigint` otherwise, and overflowing constant arithmetic
  raises `22003` (for example, `2147483647 + 1`), whereas declared integer
  columns evaluate integer arithmetic of arbitrary width without
  overflowing and publish results as `integer`, `bigint`, or `smallint`.
  Division by zero raises `22012`. Concatenate text with `||`, extract
  substrings with `SUBSTRING(str FROM start [FOR len])` or
  `SUBSTRING(str FOR len)`, locate substrings with `POSITION(sub IN str)`,
  convert types with `CAST` or `::` (`TEXT`, `BOOL`, `NUMERIC`, or `JSON`,
  including `CAST(int AS BOOLEAN)` where `0` is `false` and nonzero is
  `true`), and cast JSON literals before inserting into `OBJECT` columns
  (for example, `'{"a":1}'::JSON`).
- Scalar and row comparisons support `=`, `!=`, `<>`, `<`, `<=`, `>`, and
  `>=`, alongside `IN`, `BETWEEN`, containment (`@>`), and ranked full-text
  matching (`==>` with `SCORE()`).
- Quoted literals and untyped parameters adopt the type of the declared
  column or typed expression they are compared against, as in PostgreSQL
  (`n < '5'` compares integers and `d < '2024-1-5'` compares dates); invalid
  values fail before any row changes with `22P02`, `22007`, `22008`, or
  `22003`. Explicitly typed text stays text (`n < '5'::text` raises
  `42883`), while untyped JSON paths leave literals unchanged.
- `INTERVAL`, `JSONB`, and `TIMETZ` use PostgreSQL-exact semantic equality
  and ordering (for instance, `'1 day'` equals `'24:00:00'`), and
  `INTERVAL +/- INTERVAL` arithmetic is supported. On RF3 clusters,
  pushdown shortcuts decline these types so coordinator evaluation preserves
  semantic parity. `JSON` columns have no comparison operators and report
  `42883`, as in PostgreSQL; extract a field with `->>` or test containment
  with `@>`.
- Test nulls with `IS NULL` (and `x = NULL` follows PostgreSQL three-valued
  logic, evaluating to unknown rather than failing with `42601`) and
  absence with `IS MISSING`. `IS DISTINCT FROM`, `IS TRUE`, `IS FALSE`,
  `IS UNKNOWN`, and their `IS NOT` counterparts are also supported,
  including after parenthesized boolean expressions (for example,
  `(a = b) IS NOT TRUE`) and on the right-hand side of `IS [NOT] DISTINCT
  FROM`.
- Pattern matching supports `LIKE`, `ILIKE`, `SIMILAR TO`, and regular
  expressions (`~`, `~*`, `!~`, `!~*`) in both `WHERE` and select lists.
  `SIMILAR TO` accepts arbitrary text patterns under PostgreSQL's
  `similar_to_escape` rules (backslash escapes by default; `ESCAPE ''`
  disables escaping). Regular expressions use Go's RE2 engine, so
  backreferences and lookaround are unsupported. Searched `CASE` expressions
  (up to 1,024 arms per statement) accept comparisons, `IN`, `LIKE`, `ILIKE`,
  regexes, and boolean combinations of `AND`, `OR`, and `NOT`; `COALESCE`,
  `GREATEST`, `LEAST`, and `NULLIF` are also available.

Scalar subqueries produce a single value (including comparisons such as
`CASE WHEN (SELECT ...) = ...`), and `EXISTS` always evaluates to true or
false (including in select lists, `CASE`, and boolean expressions).
Correlated `EXISTS` and aggregate subqueries in `WHERE` execute as
per-row checks when they cannot be rewritten as a simple equality
semi-join; expect per-row execution under `OR`, non-equality correlations,
or joins / `unnest` on either side. Multi-level correlated scalar and
`EXISTS` subqueries are supported; correlations across set operations remain
unsupported.

### Aggregates and windows

`GROUP BY` supports `GROUPING SETS`, `ROLLUP`, and `CUBE` (including empty
`()`, composite tuples, and Cartesian combinations) alongside
`GROUPING(...)` bitmask expressions. `COUNT(*)` counts rows and
`COUNT(path)` counts non-null values. `COUNT`,
`SUM`, `AVG`, `MIN`, and `MAX` all support `DISTINCT` and
`FILTER (WHERE ...)` with PostgreSQL result types: `COUNT` yields `bigint`,
`SUM` over `smallint` or `integer` yields `bigint`, and `SUM` / `AVG` over
`double precision` yield `double precision`. All other `SUM` and `AVG`
results are exact `numeric`: `SUM` retains the largest input scale (`1.50`
and `2.250` sum to `3.750`), and `AVG` divides using numeric division (`AVG`
of `1`, `2`, and `3` is `2.0000000000000000`). Double-precision `SUM` and
`AVG` accumulate in input order like PostgreSQL's `float8pl` (so `0.1` and
`0.2` sum to `0.30000000000000004`), and clusters combine partial sums in
the same manner as parallel PostgreSQL plans; finite sums exceeding double
range fail with `22003`.

Aggregate arguments may be arbitrary expressions—such as `SUM(balance * 2)`,
`AVG(a - 1)`, or `COUNT(DISTINCT a % 2)`—with `FILTER`, `DISTINCT`, and
ordered inputs applied to the computed value. Expressions guarded by
`FILTER` evaluate only for matching rows, so
`COUNT(12 / b) FILTER (WHERE b <> 0)` never divides by zero. Outer
expressions may reference any aggregate result (for example,
`COUNT(DISTINCT a) + 1`, `STRING_AGG(s, ',' ORDER BY id) || '!'`, or
`HAVING SUM(v) FILTER (WHERE v > 0) * 2 > 10`), and correlated scalar or
`EXISTS` subqueries in the select list may reference the grouping keys
alongside them. Two forms still return `0A000` in statements with such
aggregates: correlated subqueries inside conditions (such as
`CASE WHEN EXISTS (...)`) and subqueries referencing grouped rows from two
levels down.

```sql
SELECT SUM(doubled) FROM (SELECT balance * 2 AS doubled FROM accounts) AS q;
```

[Trigger summaries](#transition-tables) follow separate numeric rules.

| Result | Functions |
| --- | --- |
| Combine values | `STRING_AGG`, `ARRAY_AGG`, `JSON_AGG`, `JSONB_AGG` |
| Combine booleans | `BOOL_AND`, `EVERY`, `BOOL_OR` |
| Rank within a window | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `PERCENT_RANK`, `CUME_DIST` |
| Read another row | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` |

Aggregate windows support `OVER` with `ROWS`, `GROUPS`, and `RANGE` frames
plus `EXCLUDE`. See [distributed streaming](#distributed-result-streaming)
for which plans stream incrementally.

### PostgreSQL client tools

Runtime activity is exposed through `pg_stat_activity` and
`pg_stat_statements`, alongside `pg_stat_statements_reset()`,
`pg_cancel_backend(pid)`, and `pg_terminate_backend(pid)`. Because the wire
adapter serves these views directly, select their columns as shown in the
[slow request example](../api/pgwire.md#inspect-a-slow-request); running an
aggregate such as `SELECT COUNT(*) FROM pg_stat_activity` returns `42P01`.

Schema metadata is available via `pg_tables`, `pg_views`, `pg_indexes`,
`pg_sequences`, and the `information_schema` views `tables`, `columns`,
`views`, `sequences`, `table_constraints`, `key_column_usage`, and
`referential_constraints`. PostgreSQL wire sessions also support `LISTEN`,
`UNLISTEN`, `NOTIFY`, `pg_notify(channel, payload)`, `COPY FROM STDIN`, and
`COPY TO STDOUT`; embedded `database/sql` rejects the notification
statements.

### Distributed result streaming

Queries achieve the lowest time-to-first-row when filters can be applied as
the gateway scans pages, though even blocking operators can emit their
final output in pages once input processing completes:

| Query shape | Work before the first result |
| --- | --- |
| Simple projection | Read until a row passes the filter and offset. |
| Aggregate or grouped query | Read the entire input and merge any partial groups. |
| Ordered result or sorted window | Select the best candidates or sort the input, spilling if necessary. |
| Join | Read combinations of input pages; outer joins must determine which rows have no match. |

#### Read a consistent page

Eligible reads always stream inside an explicit transaction. An autocommit
`SELECT` initially executes as a pushed-down shard plan; if its reply or
result would exceed the fixed bound (`54000`), it transparently re-executes
as a stream before any row is sent to the client. Streams run as read-only
transactions at a single consistent read cut across all shards with no row
or byte cap, since the gateway retains only the current page, and because
read-only transactions do not record read keys, scans are unaffected by the
transaction key bound.

The gateway requests up to 1,024 candidate keys per page (starting with
32-row pages for join inputs read more than once) and resolves visible rows
at the transaction's original read timestamp, with staged writes shadowing
stored values. Closing the result stops further page requests immediately.
In read-write serializable transactions over participants enforcing
[read spans](../design/distributed-transactions.md#read-spans-and-phantoms),
a scan records a single span rather than one entry per key, though on RF3
the gateway's participant still retains a per-row digest (spilling to disk
past 32,768 rows) to construct the span's range checks.

- Simple projections evaluate filters, `OFFSET`, and `LIMIT` across pages.
- `UNION ALL` streams simple table projections and filters in branch order
  at a shared read timestamp; deduplicating set operations and set-wide
  ordering still require materialization.
- Derived tables and single-use CTEs stream when every level only projects
  columns and filters a single input; materialized CTEs and recursive
  queries remain on the ordinary executor.
- Ungrouped `COUNT`, `SUM`, `AVG`, `MIN`, and `MAX` maintain running
  accumulators.
- `SELECT DISTINCT a, b FROM t` shares the spillable grouping path used by
  `SELECT a, b FROM t GROUP BY a, b`, collapsing cross-page duplicates while
  storing only keys and first-seen input positions (omitting aggregate
  counters in both RAM and spill files).
  [Local procedure cursors](procedures.md) and partial replica scans also
  use this plan. Single-table queries may include scalar expressions such as
  `n % 257 AS bucket` and perform a second merge to order distinct groups
  by projected column, alias, or ordinal before applying `OFFSET` and
  `LIMIT`. `DISTINCT ON`, subqueries, and aggregate expressions fall outside
  this streaming path.
- Simple `GROUP BY` and `HAVING` queries consume all input before emitting
  pages, spilling partial groups when a batch fills, merging by key, and
  running a second merge to restore first-seen order.
- Ordered column projections consume all input before emitting rows; small
  ordered windows retain only the top candidates, while larger sorts spill
  runs to disk and merge them on demand.

#### Hash two-table equi-joins

A two-table inner, left, right, or full join whose `ON` clause includes an
equality predicate between the two tables streams via a Grace hash join.
Whenever one side's unmatched rows are not preserved by the join, that side
serves as the build side. As long as the build side fits within half of
`work_mem`, it stays in memory as a single batch while the probe side streams
past it in large pages. Larger build sides spill: both inputs are hashed
into 32 partitions inside one unlinked scratch file, each partition pair is
joined independently, and any pair whose build side still exceeds the budget
re-partitions with a fresh seed up to four levels deep. Partitions whose
rows share a single key cannot split further and are joined in multiple
build chunks, rescanning the probe partition for each chunk. Total work
therefore scales with input and output sizes rather than the Cartesian
product.

The scratch file is unlinked at creation, closed with the result, and
counted toward `temp_file_limit`.
[Local procedure cursors](procedures.md) use the same join algorithm;
joins without an equality key fall back to page replay below.

#### Replay join inputs

Multiway and non-equi joins projecting plain columns can combine inner,
cross, left, right, and full joins. Each table reference supplies pages
once, reading from a local replay copy whenever a page must be revisited;
each replay buffer spills to a temporary file past 256 KiB (counted toward
`temp_file_limit`) and requires scratch space for its largest page.
Single-pass inputs skip the replay log, while mixed self-joins may share a
single page across aliases whenever each stage stays within 1,024 candidate
pairs (denser stages shrink pages to at most 1,024 input combinations).
Outer joins record match status before evaluating `WHERE`, preventing a
filter on a matched row from fabricating a null-extended row.

#### Read ahead in a window

Windows sharing one compatible ordering can stream `ROW_NUMBER`, `RANK`,
`DENSE_RANK`, and single-row `LAG`, as well as `COUNT`, `SUM`, `AVG`,
`FIRST_VALUE`, and `LAST_VALUE` whose `ROWS` frame starts at
`UNBOUNDED PRECEDING`. When a partition or ordering key is present, the
executor also streams `LEAD`, `n FOLLOWING`, and `UNBOUNDED FOLLOWING`
(using nonnegative integer literals for finite offsets). Offsets up to 64
reuse overlapping pages, while larger offsets maintain a separate forward
cursor per distinct distance over the shared sorted input so memory scales
with the number of distances and row width rather than the lookahead
distance. Sorting consumes the input before emitting rows and can spill to
disk.

#### Plans that materialize the result

The session result budget governs only materialized results. Ordered
groups, multiway joins with a final sort, incompatible window orderings,
locking reads, and suspended PostgreSQL portals continue to use the
materialized executor.

#### History and intent lookup

RF3 maintains an ordered index of keys carrying intents or retained history;
each scan page seeks past the last key and merges those candidates with live
shard rows. Inserts and removals update the index synchronously, adding 16
bytes per tracked key slot on 64-bit hosts for links and the shared key
reference.

### Property graphs

`CREATE PROPERTY GRAPH` defines a persistent graph stored in the embedded
or replicated cluster catalog (exposed in `pg_catalog.pg_class` with
`relkind = 'g'`), while `CREATE TEMP PROPERTY GRAPH` binds a graph to tables
for the current session. The [rail example](../../examples/rail/main.go)
executes a prepared distance query as edges mutate.
[Graph queries](../api/sql-graph.md) compute directed distances,
reachability, and node counts; on live table graphs,
[`graph_path`, `graph_edges`, and `graph_cost`](../api/sql-graph.md#find-the-fastest-route)
return stops, services, and cost, with an optional exact text filter over
the edge table's declared row predicate. Remove persistent graphs or
temporary bindings with `DROP PROPERTY GRAPH`. For traversal from Go, see
the [graph API](../api/corpus.md).

The parser accepts additional SQL/PGQ clauses—multiple element tables,
`LABEL`, `DEFAULT LABEL`, `PROPERTIES`, vertex `WHERE`, `LABEL COLUMN`,
edge `VALID FROM`, and trailing `WITH (...)`—which return `0A000` in the
embedded driver, PostgreSQL wire, and RF3.

## Procedures and anonymous blocks

[Stored procedures](procedures.md) group writes that must succeed or fail
atomically. Each name supports overloading and up to 100 parameters (matching
`CREATE FUNCTION`); `DO` blocks can write tables (including on RF3), and
transaction control stays with the caller.

### Dynamic SQL in procedures

Pass values via [`USING`](procedures.md#dynamic-sql-in-procedures). Each
dynamic command runs a single `SELECT`, `INSERT`, `UPDATE`, `DELETE`, or DDL
statement; multi-statement batches are unsupported.

### Cursors, records and output parameters

[PL/pgSQL output parameters](procedures.md#cursors-records-and-output-parameters)
return one row. Cursors fix their snapshot during `OPEN`, and even memory
sessions require a writable temporary directory when large snapshots spill.

### Returning multiple result sets

Return one [exported cursor](procedures.md#returning-multiple-result-sets)
per result set, fetching on the same connection while the transaction
remains open; `COMMIT` or `ROLLBACK` closes all open cursors.

## Row validation triggers

[Row triggers](triggers.md) can reject writes, rewrite non-key fields, or
insert audit rows using a subset of PL/pgSQL; any unhandled error rolls
back the entire triggering statement.

### Statement triggers and cascades

[Statement triggers](triggers.md#statement-triggers-and-cascades) fire once
per command even when zero rows match. Nonempty foreign-key cascades also
invoke triggers on affected child tables.

### Transition tables

`AFTER` statement triggers can
[compare old and new rows](triggers.md#transition-tables) from a single
event; buffered joins and grouped summaries are each capped at 64 MiB.

### Trigger function loops

[Integer loops](triggers.md#trigger-function-loops) are capped at 100,000
iterations; keep rewrites and audit inserts in separate trigger functions.

### Recovering from a trigger error

A [protected block](triggers.md#recovering-from-a-trigger-error) can catch
an audit failure after rolling back its own writes.

## Limits and unsupported families

| Resource | Limit |
| --- | --- |
| Statement text and parameters | 16 MiB; 65,536 `?` placeholders, `$n` up to `$65535` through `database/sql`, and 32,767 bound parameters per PostgreSQL wire statement |
| Nesting | Depth 64, subqueries 32 |
| Clause lists and savepoints | 1,024 items per list and 64 savepoints |
| File-backed SQL writes | No row or table count limit per statement or transaction. On Unix, a table's pending rows spill to a file past about 64 MiB; elsewhere they stay in memory up to 1 GiB per table. [Large transactions](../transactions.md#large-transactions) lists commits that keep a smaller bound. |
| Materialized result | Unlimited over `pgwire` unless `vibedb.max_result_rows` or `vibedb.max_result_bytes` is set, or via `ResultRows` / `ResultBytes` in the embedded API |

See the [limits reference](limits.md#query-sql-and-pgwire) for additional
budgets. Query plans can be inspected with `EXPLAIN` or `EXPLAIN ANALYZE`,
and the grammar also accepts standalone `VALUES` and `TABLE`.

| Unsupported operation | Alternative |
| --- | --- |
| `REPLACE` | Specify the key and action using [ON CONFLICT](#insert-and-upsert). |
| Server file-path `COPY` (`0A000`) | Stream over the PostgreSQL connection with `COPY ... FROM STDIN` or `TO STDOUT`. |
| `SET search_path` to another schema, or `client_encoding` other than UTF8 (`22023`) | Use the `public` schema and UTF-8 encoding. |
| General trigger programs | Review [supported trigger actions](#row-validation-triggers). |

Omit `VACUUM`, `REINDEX`, `CLUSTER`, `LOCK`, and locale collations when
porting migrations (over PostgreSQL wire, the first four return `0A000`).
The embedded driver accepts [dump comments](../../sql/driver/pgdump_compat_test.go)
such as `COMMENT ON TABLE` and `COMMENT ON COLUMN`, discarding their text.

The [per-batch write limit](../../store/durable/store_file_options.go) and
[staged commits](../../sql/driver/staged_commit.go) above describe the
default file catalog; RF3 enforces separate
[replication limits](limits.md).

## Source map

| Area | Implementation |
| --- | --- |
| SQL lexing, parsing, and DML | [Lexer](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/lexer.go), [parser](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/parser.go), [writes](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/parse_dml.go), [MERGE](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/merge.go) |
| DDL, sequences, roles, and property graphs | [DDL](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/parse_ddl.go), [sequences](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/parse_sequence.go), [roles](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/parse_rbac.go), [property graphs](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/property_graph.go) |
| Transactions, writes, and foreign keys | [Inserts](../../sql/driver/write_insert.go), [updates](../../sql/driver/write_update.go), [transactions](../../sql/driver/tx.go), [foreign keys](../../sql/driver/foreign_key.go) |
| Partitions and columnar tables | [Partition metadata](../../sql/driver/partition.go), [partition DDL](../../sql/driver/partition_ddl.go), [pruning](../../sql/driver/partition_prune.go), [columnar layout](../../sql/driver/columnar.go) |
| Materialized views, statistics, and roles | [Materialized views](../../sql/driver/matview.go), [statistics](../../sql/driver/analyze.go), [roles](../../sql/driver/rbac.go) |
| Replicated RF3 operations | [Replicated writes](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_sql_dml.go), [distributed transactions](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_sql_transaction.go) |
