# SQL reference

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Examples use the Go driver's `?` parameters. With a PostgreSQL client use
`$1`, `$2` and so on. Check [cluster restrictions](../api/pgwire.md) before
running embedded migrations on RF3.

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
| DDL & Maintenance | `CREATE [TEMP] TABLE [AS SELECT]`, `ALTER TABLE`, `DROP TABLE [CASCADE\|RESTRICT]`, `TRUNCATE`, `CREATE [UNIQUE] INDEX [... USING tin\|hnsw\|gin\|gist]`, `DROP INDEX`, `CREATE [OR REPLACE] VIEW`, `DROP VIEW`, `CREATE`/`REFRESH`/`DROP MATERIALIZED VIEW`, `CREATE`/`ALTER`/`DROP SEQUENCE`, `CREATE`/`DROP EXTENSION`, `CREATE [OR REPLACE]`/`DROP FUNCTION` (`LANGUAGE sql`/`plpgsql`/`wasm`), [procedures and anonymous blocks](#procedures-and-anonymous-blocks), `ANALYZE` |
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
- Use `CREATE EXTENSION` for a name in the [registry](../../ext/registry.go).
  For functions, see [embedded SQL](../api/sql.md#extending-sql).

- **Sequences:** Durable `CREATE`/`ALTER`/`DROP SEQUENCE` with `nextval()`,
  `currval()`, `setval()`, and `lastval()`, backing `SMALLSERIAL`/`SERIAL`/
  `BIGSERIAL` and `GENERATED ... AS IDENTITY` columns.
- Exact indexes cover one to eight scalar paths. They include JSON null
  and omit missing fields and containers. A unique index rejects duplicate
  tuples when every component is non-null.
- Use `USING tin` for a single string path with `==>` and `SCORE()`.
  PostgreSQL-style queries use `to_tsvector` and `@@`. See the
  [search guide](../api/search.md).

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
INSERT INTO accounts AS t (id, balance, active) VALUES (?, ?, TRUE)
ON CONFLICT (id) DO UPDATE SET balance = t.balance + EXCLUDED.balance
RETURNING id, balance;
```

In memory and file sessions, you can omit the column list for a positional
row on a flat declared table. For example, after
`CREATE TABLE scores (player INTEGER PRIMARY KEY, points INTEGER)`,
`INSERT INTO scores VALUES (7, 25)` assigns 7 to `player` and 25 to `points`.
A multi-column `INSERT INTO scores SELECT player, points FROM staging`
uses the same order. A single placeholder, quoted string or JSON literal
without a column list still supplies a whole document. Name the column for a single scalar value.
Use explicit column lists for SQL shared with RF3.

Use `DO NOTHING` to skip a conflict or `DO UPDATE` to change the existing
row. The target must identify a suitable key. See the
[unique email example](../compatibility/sql-workload.md#check-conflict-targets).

- Qualify current-row fields with the table name/alias and incoming fields with
  `EXCLUDED`. `INSERT ... SELECT`, `INSERT ... DEFAULT VALUES`, and
  `OVERRIDING {SYSTEM | USER} VALUE` (for identity columns) are supported in
  embedded SQL.

## Procedures and anonymous blocks

Use `CALL` to run a stored procedure in memory, on a file-backed database,
or through the distributed PostgreSQL gateway.

```sql
CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);
CREATE PROCEDURE add_item(IN k INTEGER, label TEXT)
LANGUAGE SQL AS $$
  INSERT INTO items (id, label) VALUES ($1, $2);
$$;
CALL add_item(7, 'blue');
SELECT label FROM items WHERE id = 7;
DROP PROCEDURE add_item(INTEGER, TEXT);
```

SQL bodies accept `INSERT`, `UPDATE` and `DELETE`. Use positional parameters
inside the body. Statements run in one implicit transaction or under a
savepoint in the caller's transaction. On failure, earlier changes from
the same call roll back. Prepare a repeated `CALL` on the same connection
to reuse its plans. `CREATE OR REPLACE` replaces a matching definition.

PL/pgSQL procedures can branch or loop over static `INSERT`, `UPDATE` and
`DELETE` statements. The entire call shares the same transaction. An
exception after a write rolls it back, even when the procedure contains
only one write statement. This example adds three rows to `items`.

```sql
CREATE PROCEDURE add_range(first_id INTEGER, last_id INTEGER, color TEXT)
LANGUAGE plpgsql AS $$
BEGIN
  FOR k IN first_id..last_id LOOP
    INSERT INTO items (id, label) VALUES (k, color);
  END LOOP;
END;
$$;
CALL add_range(8, 10, 'green');
```

In `INSERT ... VALUES`, unquoted names can refer to inputs, local variables
and loop counters. Use positional inputs in row expressions, for example
`UPDATE items SET label = $3 WHERE id = $1`. Qualify columns whose names
overlap local variables. Each static statement is prepared once per call plan.

Use `SELECT ... INTO` to read table columns into scalar variables.
A write can assign its result with `RETURNING ... INTO`. Use `STRICT`
when exactly one row must match. A static write with multiple returned
rows raises `P0003` even without `STRICT`.

```sql
CREATE PROCEDURE rename_if_changed(k INTEGER, v TEXT)
LANGUAGE plpgsql AS $$
DECLARE prior TEXT; updated_id INTEGER;
BEGIN
  SELECT label INTO STRICT prior FROM items WHERE id = $1;
  IF prior IS DISTINCT FROM v THEN
    UPDATE items SET label = $2 WHERE id = $1 RETURNING id INTO updated_id;
  END IF;
END;
$$;
```

On an RF3 cluster, gateways share procedure definitions through the
replicated catalog. Each prepared `CALL` checks for replacement or removal
before it runs. The following restrictions apply to distributed procedures.

- Run `CREATE [OR REPLACE] PROCEDURE` and `DROP PROCEDURE` outside a
  transaction. They require schema permissions and, with RBAC enabled, a
  superuser role.
- `CALL` requires write permission and runs statements as the caller.
  Use a session without temporary tables or uncommitted schema changes.
  SQL procedures cannot return rows.
- A custom gateway needs a shared procedure store. For table writes it also
  needs a distributed transaction coordinator or an atomic write batch
  backend.

On an in-memory or file-backed connection, `DO` runs an anonymous block
without registering a routine. It accepts a single-quoted or dollar-quoted
body and defaults to `LANGUAGE plpgsql`, the only supported language for
`DO`. Place the language clause before or after
the body. A block takes no arguments and returns no rows.

PL/pgSQL procedures and blocks support local variables, scalar expressions,
`PERFORM`, scalar `SELECT ... INTO`, conditions, loops, `ASSERT`,
`RAISE EXCEPTION` and bare `RETURN`. Prepare a repeated `DO` to compile the
body once. Each execution starts with fresh local values.

```sql
DO $$
BEGIN
  IF 2 + 2 <> 4 THEN
    RAISE EXCEPTION 'unexpected sum';
  END IF;
  RETURN;
END;
$$;
```

A protected block can recover from a database error. Its writes roll back
before the handler runs. Local variables keep their values and earlier
writes outside the block survive. Match a common named condition such as
`unique_violation`, a five-character `SQLSTATE`, or `OTHERS`. Combine
conditions with `OR`. Handlers can read `SQLSTATE` and `SQLERRM`. A bare `RAISE;` rethrows
the original error. An `EXIT` or `CONTINUE` that leaves a protected
block releases its savepoint without discarding successful writes.

Use `RAISE EXCEPTION 'message' USING ERRCODE = 'Z9001'` to assign a
literal error code. Inside a handler, `GET STACKED DIAGNOSTICS`
copies the caught error into local variables, even when a nested
declaration shadows `SQLSTATE` or `SQLERRM`.

```sql
GET STACKED DIAGNOSTICS code = RETURNED_SQLSTATE, msg = MESSAGE_TEXT;
```

```sql
CREATE PROCEDURE put_item(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$
BEGIN
  BEGIN
    EXECUTE 'INSERT INTO items(id,label) VALUES ($1,$2)' USING k,v;
  EXCEPTION WHEN unique_violation THEN
    UPDATE items SET label = $2 WHERE id = $1;
  END;
END;
$$;
```

### Dynamic SQL in procedures

`EXECUTE` accepts a text variable or an expression that constructs one
`SELECT`, `INSERT`, `UPDATE` or `DELETE`. Use trusted SQL fragments and pass data
through `USING`. Parameter numbers inside the command refer to the
`USING` list. Never concatenate untrusted input into a command.

```sql
CREATE PROCEDURE relabel(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$
DECLARE command TEXT := 'UPDATE items SET label=$1';
BEGIN
  EXECUTE command || ' WHERE id=$2' USING v,k;
END;
$$;
```

Use `INTO` with a query or a write that has a `RETURNING` clause.
Put the target variables outside the command string.

```sql
CREATE PROCEDURE rename_item(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$
DECLARE updated_id INTEGER;
BEGIN
  EXECUTE 'UPDATE items SET label=$1 WHERE id=$2 RETURNING id'
    INTO STRICT updated_id USING v,k;
END;
$$;
```

Without `STRICT`, the first row supplies the values. An empty result sets
the targets to null. Use `ORDER BY` when the choice of row matters.
`STRICT` requires exactly one row. Zero rows raise `P0002` and multiple
rows raise `P0003`. An unhandled failure rolls back the call, including
the write that produced the rows.

Literal commands and `CASE` expressions with literal alternatives can
be prepared ahead of time. A prepared call caches at most one runtime
command. Gateways with role checks prepare runtime commands under the
current caller on each execution. Dynamic commands cannot contain multiple
statements or DDL.

### Cursors, records and output parameters

A PL/pgSQL procedure with `OUT` or `INOUT` parameters returns one row.
Pass `NULL` for each output-only argument. The result columns follow
declaration order and exclude input-only parameters. Read the row with
`QueryInto` on a native statement or `QueryRowContext` with `database/sql`.

```sql
CREATE TABLE invoice (id INTEGER PRIMARY KEY, qty INTEGER);
INSERT INTO invoice VALUES (1, 5), (2, 8);
CREATE PROCEDURE summarize(INOUT total INTEGER, OUT first_id INTEGER,
                           OUT last_id INTEGER)
LANGUAGE plpgsql AS $$
DECLARE c REFCURSOR; r RECORD;
BEGIN
  OPEN c FOR SELECT id, qty FROM invoice ORDER BY id;
  LOOP
    FETCH NEXT FROM c INTO r;
    EXIT WHEN NOT FOUND;
    IF first_id IS NULL THEN first_id := r.id; END IF;
    last_id := r.id;
    total := total + r.qty;
  END LOOP;
  CLOSE c;
END;
$$;
CALL summarize(10, NULL, NULL);
-- total = 23, first_id = 1, last_id = 2
```

A `RECORD` takes its field names from the latest query. Use aliases for
computed columns. `SELECT INTO`, `RETURNING INTO`, `EXECUTE INTO` and
`FETCH INTO` can assign a record. Read fields as `r.qty`. A missing field
raises `42703` and an unassigned record raises `55000`. Assign the whole
query result to the record. Individual field writes are unsupported.

Declare a query with `c CURSOR FOR SELECT ...` and use `OPEN c`, or supply
the query at `OPEN` as above. Dynamic queries use
`OPEN c FOR EXECUTE command USING value`. A fetch sets `FOUND` and
clears its targets on exhaustion. Fetch directions include `NEXT`,
`PRIOR`, `FIRST`, `LAST`, `ABSOLUTE n` and `RELATIVE n`. Use
`MOVE FORWARD 3 FROM c` to reposition a cursor without assigning a row.
A bound cursor can declare typed arguments and accept positional values
at `OPEN`.

`OPEN` finishes the snapshot before returning, so subsequent writes cannot
change its rows. Paging limits the input held during `OPEN`. It does
not defer the query until `FETCH`.

- Eligible local projections, aggregates and windows read pages of up to
  64 rows. A page also flushes when its input reaches 64 KiB. Ordering
  can spill sorted runs. For simple `GROUP BY` queries, VibeDB combines
  partial counts, sums, averages and extrema by key, applies `HAVING`
  and writes the result in pages. The [group spill threshold](limits.md#query-sql-and-pgwire)
  limits the estimated size of each batch. Merging needs extra space for
  input buffers, keys and numeric state. Each merge level packs up to 32 sorted
  runs into a file. When the file fills, VibeDB merges it into one run at
  the next level and releases the input file. This applies to both sort
  orders and to custom spill directories. Static and dynamic queries can
  both use this path.
- Narrow projections over in-memory integer-key columns can read values
  directly in primary-key order. Durable columnar scans decode one leaf
  at a time. On a partially owned table, the scan checks keys against
  the transaction's ownership range before applying filters and limits.
- Local joins can mix inner, cross, left, right and full joins across
  multiple tables when projecting plain columns without global ordering,
  grouping, limits or offsets. A durable input is read once and saved for
  replay, spilling above a 256 KiB estimate per input. Right and full joins
  track matches before `WHERE` and spill large match sets. The number of
  page combinations can grow rapidly with each input. Queries that need
  a final sort or grouped join use the ordinary executor.

Tiny snapshots store cells directly. Longer snapshots use blocks of
encoded rows. If a projection pushes shared cursor storage past 1 MiB,
VibeDB moves that projection to temporary storage. An integer-only prefix
uses a fixed stride at any projection width, with one checksum per row.
If a later row needs a wider integer or a different representation, that
row and its successors use an offset index for scrolling. The threshold
counts logical bytes across the call and earlier exports in the transaction.
It does not cap total RAM. Allow space for metadata, file buffers, the
widest row and the source query. Even in-memory sessions need a writable
temporary directory for large cursors. Procedure-local cursors close when
the call ends. On systems that support unlinking open files, the process
can reuse up to 16 truncated, unlinked handles in the default temporary
directory across queries. Explicit spill directories always get fresh
handles. VibeDB closes and removes named files on other systems.

### Returning multiple result sets

Use an explicit transaction and declare one `OUT REFCURSOR` or
`INOUT REFCURSOR` per result. The first row contains the cursor names.
Use `INOUT` to supply a name, or pass `NULL` to request a generated name.
This example uses the `invoice` table above.

```sql
CREATE PROCEDURE invoice_report(INOUT ids REFCURSOR, INOUT amounts REFCURSOR)
LANGUAGE plpgsql AS $$
BEGIN
  OPEN ids FOR SELECT id FROM invoice ORDER BY id;
  OPEN amounts FOR SELECT qty FROM invoice ORDER BY id;
END;
$$;

BEGIN;
CALL invoice_report('invoice_ids', 'invoice_amounts');
FETCH NEXT FROM invoice_ids;
FETCH ALL FROM invoice_amounts;
FETCH ALL FROM invoice_ids;
CLOSE invoice_ids;
COMMIT;
```

Fetch on the same connection. Use double quotes around generated names.
A fetch starts at the cursor's current position. Closing one result leaves
other cursors available. `CLOSE ALL`, commit and rollback release all open
cursors. Rolling back to a savepoint removes cursors opened since the mark
and preserves the position of older cursors. The cursor store has no fixed
projection size limit. Paged local scans honor explicit query limits.
Materialized source queries and individual fetches still have their own
result budgets. Use repeated `FETCH FORWARD 100 FROM invoice_ids`
to keep each response within the result and transport limits.

Native clients and the Go SQL adapter can also use
[`NextResultSet`](../api/sql.md#reading-multiple-result-sets) to fetch
each result in declaration order. PostgreSQL clients use explicit
`FETCH` commands as shown above.

Use the public schema and at most eight parameters. The procedure
catalog supports one signature per name. Transaction control inside
a routine and table writes in anonymous blocks are unsupported.
File-backed definitions live in `procedures.json` in the database
data directory. Keep that file with the database when moving files.

### Distributed result streaming

For eligible interactive reads the gateway requests up to 32 candidate
keys at a time, then resolves the visible rows at the transaction's
original read timestamp. Staged writes shadow the stored values.
The gateway stops requesting pages when the consumer closes the result.
Conflict tracking still grows with the transaction's read set.

- Simple projections apply filters, `OFFSET` and `LIMIT` across pages.
- Ungrouped `COUNT`, `SUM`, `AVG`, `MIN` and `MAX` keep running totals.
- Simple `GROUP BY` and `HAVING` queries read all input before returning
  pages. When a batch fills, the gateway spills partial groups and merges
  them by key. A second merge restores first-seen order. The result
  budget covers all pages, including when a caller reads only a few
  groups at a time.
- Ordered column projections read all input before returning rows. Small
  ordered windows keep the best candidates. Larger sorts can spill runs
  to disk and merge them as the caller requests rows.
- Joins with simple column projections can mix inner, cross, left,
  right and full joins. Each table reference supplies pages once. When
  a join needs a page again, it reads a local copy. Each replay buffer
  spills to a temporary file after 32 KiB and needs scratch space for
  its largest page. The gateway still compares page combinations.
  When a join needs only one pass over its input, it can skip the replay
  log. A mixed self-join can share one complete page across aliases
  while each stage stays within 1,024 candidate pairs. Denser stages
  use smaller pages with at most 1,024 input combinations.
  Each outer join records matches before applying `WHERE`, so filtering
  a matched row cannot produce an extra null-extended row.
- Windows that share one compatible ordering can stream `ROW_NUMBER`,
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

A result budget applies across pages. Ordered groups, multiway joins
with a final sort, incompatible window orders,
locking reads and suspended PostgreSQL portals still use the materialized
executor.

RF3 keeps an ordered index of keys with intents or retained history.
Each page seeks past the last key and merges its candidates with live
shard rows. Inserts and removals maintain the index synchronously.
On 64-bit systems the extra links and shared key reference add 16 bytes
per tracked key slot.

## Row validation triggers

Define triggers in autocommit mode on an in-memory or file-backed
connection, or through an RF3 SQL gateway with coordinated DDL enabled.
Choose `INSERT`, `UPDATE`, `DELETE` or an event list joined by `OR`.
Use `FOR EACH ROW` to run once per matching row. Use `NEW` for the proposed insert,
`OLD` and `NEW` for an update, and `OLD` for the row being deleted.
Existing rows stay unchanged. A raised exception rejects the statement
with SQLSTATE `P0001`.

```sql
CREATE TABLE payment (id INTEGER PRIMARY KEY, amount INTEGER);
CREATE FUNCTION check_amount() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.amount < 0 THEN
    RAISE EXCEPTION 'negative amount';
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER amount_guard BEFORE INSERT OR UPDATE ON payment
  FOR EACH ROW EXECUTE FUNCTION check_amount();
INSERT INTO payment (id, amount) VALUES (1, 50);
DROP TRIGGER amount_guard ON payment;
DROP FUNCTION check_amount();
```

The validator raises a literal error message when its condition on `NEW`
is true. A comparison with NULL does not raise an exception. Use `IS NULL`
to reject a missing value.

A `BEFORE` trigger can also rewrite fields in order. An `AFTER` trigger sees the
resulting row and can insert into another table in the same transaction.
For example, the following insert stores 101 in both tables. A duplicate
key in `payment_log` would roll back the payment insert too.

```sql
CREATE TABLE payment_log (id INTEGER PRIMARY KEY, amount INTEGER);
CREATE FUNCTION add_fee() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.amount := NEW.amount + 1;
  RETURN NEW;
END;
$$;
CREATE TRIGGER charge_fee BEFORE INSERT ON payment
  FOR EACH ROW EXECUTE FUNCTION add_fee();

CREATE FUNCTION log_payment() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO payment_log (id, amount) VALUES (NEW.id, NEW.amount);
  RETURN NULL;
END;
$$;
CREATE TRIGGER record_payment AFTER INSERT ON payment
  FOR EACH ROW EXECUTE FUNCTION log_payment();

INSERT INTO payment (id, amount) VALUES (2, 100);
SELECT amount FROM payment_log WHERE id = 2;
```

An `AFTER` insert can fire another table's triggers. A failure at any
level rolls back all writes from the statement. In this example a payment
and its log have the same ID. Removing a payment archives its last amount.
The `IF` block checks the previous value before allowing the delete.

```sql
CREATE TABLE removed_payment (id INTEGER PRIMARY KEY, amount INTEGER);
CREATE FUNCTION guard_remove() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.amount < 0 THEN
    RAISE EXCEPTION 'resolve negative balance first';
  END IF;
  RETURN OLD;
END;
$$;
CREATE TRIGGER check_remove BEFORE DELETE ON payment
  FOR EACH ROW EXECUTE FUNCTION guard_remove();

CREATE FUNCTION archive_payment() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO removed_payment (id, amount) VALUES (OLD.id, OLD.amount);
  RETURN NULL;
END;
$$;
CREATE TRIGGER archive AFTER DELETE ON payment
  FOR EACH ROW EXECUTE FUNCTION archive_payment();
DELETE FROM payment WHERE id = 2 RETURNING amount;
```

Use a separate `BEFORE DELETE` binding with `RETURN OLD`. Functions can
branch with nested `IF`, `ELSIF` and `ELSE`, raise literal exceptions,
and execute several assignments or several static inserts. Each assignment
sees earlier changes to `NEW`. `OLD` keeps the original values throughout.
A rewrite accepts literals, field references,
arithmetic, concatenation, `ABS`, `LOWER`, `UPPER`, `TRIM` and `COALESCE`.
Return `NEW` after the assignment. The target must be a non-key column
on a table without generated columns. An audit insert requires an explicit
column list and one `VALUES` tuple of literals or `NEW` fields. Its function
can return `NEW`, `OLD` or `NULL`. An audit insert must target another table.

Use a declared row table with up to 128 triggers. Drop its triggers before
changing the table definition. Drop dependent triggers before replacing
or dropping their function.

File-backed definitions live in `trigger_functions.json`. RF3 stores functions
in the replicated catalog. Each shard receives the resolved trigger binding
with its table schema, so writes need no function lookup.
With gateway role checks enabled, trigger and function DDL require a superuser.
The caller needs `INSERT` permission on the audit table, including when a
procedure performs the original write. A permission failure rolls back the
statement. Triggers for the same event and timing run in name order.
To change an RF3 trigger's binding, drop the trigger and create it again.
Writes between those two statements run without that trigger.

Use plain `INSERT`, `UPDATE` and `DELETE` statements for trigger actions.
RF3 uses interactive transactions. Nested triggers have a depth limit of
32. Exceeding it aborts the statement.

### Statement triggers and cascades

Use `FOR EACH STATEMENT` (the default when you omit `FOR EACH`) to run
once even when a write matches zero rows. A statement trigger has no
`OLD` or `NEW` row. End its function with `RETURN NULL`. This example
records one entry per command, including a multi-row insert.

```sql
CREATE TABLE payment_events (operation TEXT, source TEXT, scope TEXT);
CREATE FUNCTION record_command() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO payment_events(operation, source, scope)
    VALUES (TG_OP, TG_TABLE_NAME, TG_LEVEL);
  RETURN NULL;
END;
$$;
CREATE TRIGGER payment_commands AFTER INSERT OR UPDATE OR DELETE ON payment
  FOR EACH STATEMENT EXECUTE FUNCTION record_command();
```

Static audit inserts accept `TG_OP`, `TG_TABLE_NAME`, `TG_LEVEL`, `TG_NAME`
and `TG_WHEN` as standalone values. The binding supplies the trigger name,
table, scope and timing. The event selects the operation at execution.

Foreign-key actions such as `ON UPDATE CASCADE` and `ON DELETE CASCADE`
run child row triggers and dispatch statement triggers once per affected
child table and event in a nonempty cascade batch. An audit failure rolls
back the parent write and child changes together.

### Transition tables

An `AFTER` statement trigger can project the rows affected by a single
event into a second table. For example, archive the previous amounts
before a batch update replaces them.

```sql
CREATE TABLE previous_payment (id INTEGER, amount INTEGER);
CREATE FUNCTION record_previous() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO previous_payment(id, amount) SELECT id, amount FROM prior_rows;
  RETURN NULL;
END;
$$;
CREATE TRIGGER payment_history AFTER UPDATE ON payment
  REFERENCING OLD TABLE AS prior_rows
  FOR EACH STATEMENT EXECUTE FUNCTION record_previous();
```

Use `OLD TABLE` for updates or deletes and `NEW TABLE` for inserts or
updates. Each function writes to one explicit list of destination
columns. If the destination has an `INSERT` statement trigger, it fires
once per action, including when the action produces no rows. An insert
failure rolls back the source write.

Join the old and new aliases to compare values across an update. When
the join uses an unchanged single-column primary key, the executor
can pair images as each row changes.

```sql
CREATE TABLE payment_delta (id INTEGER, prior INTEGER, current_amount INTEGER);
CREATE FUNCTION capture_delta() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO payment_delta(id, prior, current_amount)
    SELECT o.id, o.amount, n.amount FROM prior_rows o JOIN updated_rows n ON o.id=n.id;
  RETURN NULL;
END;
$$;
CREATE TRIGGER payment_delta_log AFTER UPDATE ON payment
  REFERENCING OLD TABLE AS prior_rows NEW TABLE AS updated_rows
  FOR EACH STATEMENT EXECUTE FUNCTION capture_delta();
```

`JOIN ... USING (id)` also works. The join columns can have different
names, as in `ON o.amount=n.previous_amount`. A non-key equality join
uses a hash index over the changed rows. Duplicate keys produce every
matching pair. Inequalities (`<`, `<=`, `>`, `>=`, `<>`, `!=`) use a sorted
index of new rows. Null keys never match. A projection or join emits no
rows for an empty input. Use `LEFT`, `RIGHT` or `FULL JOIN` to keep
unmatched rows. The missing side contributes nulls. A `CROSS JOIN`
emits every pair. A trigger can join the two transition relations
of its own update. It cannot read unrelated tables.

For example, find old rows with no matching new row in the same group.
Put the match conditions in `ON` so unmatched rows survive until `HAVING`.

```sql
INSERT INTO missing_matches(id, matches)
  SELECT o.id, COUNT(n.id)
  FROM prior_rows o LEFT JOIN updated_rows n
    ON o.bucket = n.bucket AND o.id <> n.id
  GROUP BY o.id
  HAVING COUNT(n.id) = 0;
```

For a batch summary, use an aggregate projection from one transition
alias. The executor keeps one accumulator per expression. For example,
the following statement can run in a trigger function bound with
`REFERENCING NEW TABLE AS updated_rows`.

```sql
INSERT INTO payment_summary(n, total, smallest, largest)
  SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM updated_rows;
```

`COUNT(column)` skips nulls. `SUM`, `MIN`, `MAX` and `AVG` accept numeric
columns. Integer sums check for 64-bit overflow. Fractional sums use
compensated floating-point arithmetic and averages use double precision.
A summary emits one row even for an empty batch, with counts
of zero and nulls for the other aggregates.

Use `GROUP BY` on one or more columns to emit one row per distinct
group. Nulls in a grouping column belong to the same group. An empty
batch produces no groups. Memory grows with the number of groups.

```sql
INSERT INTO payment_counts(amount, n)
  SELECT amount, COUNT(*) FROM updated_rows GROUP BY amount;
```

Buffered joins and grouped summaries each have a 64 MiB limit on
logical intermediate data. Exceeding the limit raises `54000` and
aborts the statement. A join can still produce many more rows than
it buffers. Outer joins, complex predicates and joined aggregates
share a pair of buffered transition relations per statement. Group
by column names. Use `WHERE` to filter rows before grouping and
`HAVING` to filter groups.

### Trigger function loops

A function that starts with scalar declarations or a leading integer
`FOR` loop can use the procedure interpreter. For example, this body adds
six to the proposed amount in a `BEFORE` row trigger.

```sql
DECLARE total INTEGER := NEW.amount;
BEGIN
  FOR i IN 1..3 LOOP
    total := total + i;
  END LOOP;
  NEW.amount := total;
  RETURN NEW;
END;
```

This path supports one distinct rewrite target or static audit inserts.
Keep rewrites and inserts in separate functions. The interpreter limits
loops to 100,000 iterations. Trigger context constants in loops and
dynamic SQL inside triggers remain unsupported.

### Recovering from a trigger error

A nested `BEGIN ... EXCEPTION` block in a trigger can recover from a
failed audit write. For example, this body tolerates an existing audit key.

```sql
BEGIN
  BEGIN
    INSERT INTO payment_log(id, amount) VALUES (NEW.id, NEW.amount);
  EXCEPTION WHEN unique_violation THEN
    NULL;
  END;
  RETURN NULL;
END;
```

The handler runs after the protected writes have rolled back. Use
`SQLSTATE` to identify the error and `SQLERRM` to record its message.
An error that escapes the handler aborts the triggering statement.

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

- Embedded SQL supports `UPDATE ... FROM`, `DELETE ... USING`, SQL:2003 /
  PostgreSQL 15+ `MERGE INTO` (`WHEN [NOT] MATCHED [AND ...] THEN UPDATE |
  DELETE | INSERT | DO NOTHING`), data-modifying CTEs, `ORDER BY ... LIMIT`,
  and `RETURNING`. Primary keys cannot be modified in place.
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

- On one flat declared table, `SELECT * FROM scores` and
  `SELECT s.* FROM scores AS s` return the declared columns in catalog order.
  Use `SELECT "$doc" FROM scores` for one document including undeclared fields.
  Schemaless tables and tables with nested field declarations keep their document projection.
  Catalogs created before column order was recorded retain their stored order.
- In memory and file sessions, a join can use an unqualified column if
  every source is a declared table and exactly one declares that column.
  Given `tickets(ticket, seat)` and `fares(fare, price)`, use
  `SELECT seat, price FROM tickets, fares WHERE ticket = fare`.
  Qualify shared names, derived columns and paths in schemaless joins.
  For portable SQL across embedded and RF3 sessions, use table aliases.
- For both `SELECT` and the combined result of `UNION`, `INTERSECT` or
  `EXCEPT`, you can use `OFFSET n ROWS FETCH NEXT m ROWS ONLY`.
  `FETCH FIRST ROW ONLY` returns at most one row. Use either `LIMIT` or
  `FETCH` for the same result. `WITH TIES` is unsupported.
- Integer constants accept a signed string after `INT2` (`SMALLINT`), `INT4`
  (`INTEGER`, `INT`) or `INT8` (`BIGINT`). For example, `INT2 '-0x8000'`
  gives −32768 and `INT4 '1_000'` gives 1000. Use `0b`, `0o` or `0x` for
  binary, octal or hex. A leading zero alone keeps the number decimal.
  Parsing checks the signed 16-, 32- or 64-bit range. Invalid syntax reports
  `22P02` and overflow reports `22003`. Subsequent arithmetic and result
  metadata use VibeDB's exact numeric type. The width applies only to input.
- Use `pg_input_is_valid(value, type_name)` to check text before conversion.
  For example, `SELECT pg_input_is_valid('50000', 'int2')` returns false.
  A SQL null in either argument returns null. Supported targets include
  `bool`, the integer types above, `int2vector`, `text`, `name`, `varchar`,
  `char(n)`, `varchar(n)`, `json` and `uuid`. Bare `char` means `char(1)`.
  Character limits count Unicode characters and allow extra trailing spaces.
  Numeric targets include `numeric`, `decimal`, `numeric(p,s)`, `float4`
  (`real`), `float8` (`double precision`) and `float(p)`. For `numeric(p,s)`,
  PostgreSQL rounds to the declared scale before checking the precision.
  For example, `99.994` fits `numeric(4,2)` and `99.995` rounds to 100 and
  fails. Precision ranges from 1 to 1000 and scale from −1000 to 1000.
  Use `oid` for an object ID and `oidvector` for a list such as `20 23 25`.
  OIDs use octal for a leading zero and hexadecimal for a `0x` prefix.
  The `tid` target checks a block number and tuple offset such as `(24,7)`.
  For a WAL location, use `pg_lsn` with one to eight hexadecimal digits on
  each side of the slash, as in `16/B374D848`.
  Network targets `inet` and `cidr` accept IPv4 and IPv6. For example,
  `192.0.2.5/24` is valid for `inet`. For `cidr`, the host bits must be
  zero, as in `192.0.2.0/24`. The `cidr` validator also accepts short and
  hexadecimal IPv4 networks such as `10/8` and `0xc00002/24`.
  Both `macaddr` and `macaddr8` accept six-byte addresses such as
  `08:00:2b:01:02:03` and `0800.2b01.0203`. Use `macaddr8` for eight-byte
  addresses such as `08:00:2b:ff:fe:01:02:03`. Only `macaddr` accepts
  unpadded fields such as `8:0:2b:1:2:3`.
  Binary inputs include `bytea` with hex pairs or octal escapes. Bare `bit`
  requires one bit. Use `bit(n)` for exactly n bits and `bit varying(n)`
  or `varbit(n)` for up to n bits. Each hex digit in an `X`-prefixed value
  counts as four bits. The catalog type `pg_catalog.bit` has no default
  length limit.
  Both `json` and `jsonb` check JSON syntax. For `jsonb`, numbers must
  also fit `numeric`, and strings and keys must have paired Unicode
  surrogates and no `\u0000` escapes.
  These checks validate input only. Unsupported targets such as
  user-defined domains raise `0A000`. The function uses a
  built-in list and never executes SQL supplied in `type_name`.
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
  `LOCK`, `COMMENT`, SQL-level `PREPARE`/`EXECUTE`/`DEALLOCATE`,
  SQL cursors (`DECLARE`/`FETCH`/`MOVE`), triggers beyond [supported trigger actions](#row-validation-triggers), and
  collations (`LISTEN`/`UNLISTEN`/`NOTIFY` are `pgwire`-only and refused in
  embedded `database/sql`).
- [Graph queries](../api/sql.md#graph-queries) support directed distance, reachability and node counts over a bound local or distributed graph.
- **Property graphs:** `CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH` parse
  (SQL:2023 SQL/PGQ element tables with `KEY`, `SOURCE`/`DESTINATION KEY ...
  REFERENCES`, `LABEL`, `DEFAULT LABEL` and `PROPERTIES`, plus a per-element
  `WHERE` filter, `LABEL COLUMN`, edge `VALID FROM`, and a trailing
  `WITH (...)`), and execution is refused with `0A000` in embedded
  `database/sql`, `pgwire`, and the cluster endpoint. Use the
  [Go graph API](../api/corpus.md) for traversal.

## Source map

- Parser: [sql/parser.go](../../sql/parser.go), [sql/lexer.go](../../sql/lexer.go), [sql/parse_dml.go](../../sql/parse_dml.go), [sql/parse_ddl.go](../../sql/parse_ddl.go), [sql/merge.go](../../sql/merge.go), [sql/parse_sequence.go](../../sql/parse_sequence.go), [sql/parse_rbac.go](../../sql/parse_rbac.go), [sql/property_graph.go](../../sql/property_graph.go)
- Execution & RF3: [sql/driver/write.go](../../sql/driver/write.go), [sql/driver/tx.go](../../sql/driver/tx.go), [sql/driver/foreign_key.go](../../sql/driver/foreign_key.go), [sql/driver/matview.go](../../sql/driver/matview.go), [sql/driver/analyze.go](../../sql/driver/analyze.go), [sql/driver/rbac.go](../../sql/driver/rbac.go), [gateway/replicated_sql_dml.go](../../gateway/replicated_sql_dml.go), [gateway/replicated_sql_transaction.go](../../gateway/replicated_sql_transaction.go)
