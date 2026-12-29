# Procedures, blocks and cursors

[Documentation](../README.md) / [Reference](README.md) · [SQL reference](sql.md) · [Triggers](triggers.md)

Stored routines are invoked with `CALL` in memory, on disk, or through the
RF3 PostgreSQL gateway. Unless an exception handler catches the error, any
failed statement inside the body rolls back the entire call.

Outputs on this page were captured with `psql` against an embedded
PostgreSQL endpoint backed by a file catalog, which formats text values with
JSON quotes.

## Check the limits first

- Procedures live in the `public` schema. Each name supports overloading by
  argument signature and up to 100 parameters (matching PostgreSQL; a 101st
  fails with `42601`), and transaction control remains with the caller.
- SQL-language procedures can write rows, while PL/pgSQL procedures add
  output parameters, cursors, record field assignment, and exception
  handlers. Dynamic `EXECUTE` commands accept a single query, DML statement,
  or DDL statement.
- Anonymous `DO` blocks can write tables (including on RF3, rolling back all
  writes on error), but cannot accept arguments or return rows.
- [RF3 deployments](#deploy-a-procedure-to-rf3) require autocommit for
  procedure DDL. When copying a file-backed database directory, include
  `procedures.json`.

## Choose a routine

| Goal | Example |
| --- | --- |
| Insert a row | [SQL procedure](#call-a-procedure) |
| Write several rows | [Loop over a range](#branch-and-loop-over-writes) |
| Execute a local expression once | [Anonymous block](#run-an-anonymous-block) |
| Keep earlier writes after an error | [Exception handler](#handle-a-failed-statement) |
| Choose a statement at runtime | [Dynamic SQL](#dynamic-sql-in-procedures) |
| Return a summary | [Output parameters](#cursors-records-and-output-parameters) |
| Return several result sets | [Exported cursors](#returning-multiple-result-sets) |

All examples through the cursor section operate on the same `items` table.

## Call a procedure

The procedure below inserts a row into `items`; dropping the procedure
afterward leaves the inserted row intact:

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

```text
CREATE TABLE
CREATE PROCEDURE
CALL
"blue"
DROP PROCEDURE
```

A second `CALL add_item(7, ...)` fails with `23505` without modifying the
table, and invoking `add_item` after `DROP PROCEDURE` returns `42883`.

SQL procedure bodies support `INSERT`, `UPDATE`, and `DELETE` using
positional parameters (`$1`, `$2`, and so on). Statements execute within one
implicit transaction—or under a savepoint when inside a caller's
transaction. Preparing a repeated `CALL` on the same connection reuses its
plans, and `CREATE OR REPLACE` replaces a matching definition.

## Branch and loop over writes

PL/pgSQL procedures can branch and loop across static `INSERT`, `UPDATE`,
and `DELETE` statements within a single transaction. An unhandled exception
raised after a write rolls back all writes performed by the procedure, even
if the body contains only a single write statement. The loop below inserts
three rows into `items`:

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
SELECT id, label FROM items ORDER BY id;
```

```text
7|"blue"
8|"green"
9|"green"
10|"green"
```

Inside `INSERT ... VALUES`, unquoted identifiers can reference input
parameters, local variables, and loop counters; in row expressions such as
`UPDATE items SET label = $3 WHERE id = $1`, use positional inputs and
qualify column names that collide with local variables. Each static
statement is prepared once per call plan.

Use `SELECT ... INTO` to copy column values into scalar variables, or
`RETURNING ... INTO` on a write statement. Add `STRICT` when exactly one row
must match; a static write that returns multiple rows raises `P0003` even
without `STRICT`.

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
CALL rename_if_changed(7, 'navy');
CALL rename_if_changed(99, 'none');
```

The first call renames item `7`, while the second finds no matching row for
`STRICT` and fails with `P0002: query returned no rows`.

## Deploy a procedure to RF3

On an RF3 cluster, gateways share procedure definitions through the
replicated catalog, and each prepared `CALL` checks for replacement or
removal before running. The following constraints apply:

- Execute `CREATE [OR REPLACE] PROCEDURE` and `DROP PROCEDURE` outside an
  explicit transaction; both require schema permissions and, when RBAC is
  enabled, a superuser role.
- `CALL` requires write permission, executes statements as the caller, and
  requires a session without temporary tables or uncommitted schema changes.
- A custom gateway must be wired to a shared procedure store and, for table
  writes, a distributed transaction coordinator or an atomic write-batch
  backend.

## Run an anonymous block

In memory, file-backed, and RF3 gateway sessions, `DO` executes an anonymous
block without registering a procedure. It accepts either a single-quoted or
dollar-quoted body and defaults to `LANGUAGE plpgsql` (the only language
supported for `DO`), placed either before or after the body. `DO` blocks can
execute DML and dynamic DDL statements; an unhandled error rolls back all
writes performed by the block.

PL/pgSQL procedures and `DO` blocks support local variables, scalar
expressions, `PERFORM`, scalar `SELECT ... INTO`, conditionals, loops,
`ASSERT`, `RAISE EXCEPTION`, and bare `RETURN`. Preparing a repeated `DO`
compiles the body once, while each execution initializes fresh local state.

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

## Handle a failed statement

A protected `BEGIN ... EXCEPTION` block rolls back its own writes before
running the handler, leaving local variables intact and preserving earlier
writes made outside the block. Handlers can match a common named condition
such as `unique_violation`, a five-character `SQLSTATE`, or `OTHERS`, and
may combine conditions with `OR`. Within a handler, `SQLSTATE` and `SQLERRM`
expose the caught error, and a bare `RAISE;` rethrows it. Leaving a
protected block with `EXIT` or `CONTINUE` releases its savepoint while
keeping all successful writes.

Attach `USING ERRCODE = 'Z9001'` to `RAISE EXCEPTION 'message'` to set a
literal error code. Inside a handler, `GET STACKED DIAGNOSTICS` copies the
caught error into local variables even if a nested declaration shadows
`SQLSTATE` or `SQLERRM`:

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
CALL put_item(7, 'teal');
CALL put_item(11, 'red');
```

Because row `7` already exists, the handler catches `unique_violation` and
updates its label to `teal`; row `11` is new, so its insert succeeds.

## Dynamic SQL in procedures

`EXECUTE` runs a text variable or expression that builds a single `SELECT`,
`INSERT`, `UPDATE`, `DELETE`, or DDL statement. Construct statements from
trusted SQL fragments and pass user data through `USING`—positional
parameters inside the command string refer to the `USING` list—rather than
concatenating untrusted input into the SQL text.

```sql
CREATE PROCEDURE relabel(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$
DECLARE command TEXT := 'UPDATE items SET label=$1';
BEGIN
  EXECUTE command || ' WHERE id=$2' USING v,k;
END;
$$;
```

Attach `INTO` to capture rows from a query or a write with `RETURNING`,
placing the target variables outside the command string:

```sql
CREATE PROCEDURE rename_item(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$
DECLARE updated_id INTEGER;
BEGIN
  EXECUTE 'UPDATE items SET label=$1 WHERE id=$2 RETURNING id'
    INTO STRICT updated_id USING v,k;
END;
$$;
```

Without `STRICT`, the first returned row populates the target variables and
an empty result assigns `NULL` (add `ORDER BY` when row order matters).
With `STRICT`, zero rows raise `P0002` and multiple rows raise `P0003`. Any
unhandled error rolls back the entire call, including the write that
produced the rows.

Literal command strings and `CASE` expressions with literal branches can be
prepared ahead of time, and a prepared call caches at most one runtime
command. On gateways with role checks enabled, runtime commands are
prepared under the current caller on every invocation. Dynamic commands
cannot execute multiple statements in one call.

## Cursors, records and output parameters

A PL/pgSQL procedure declaring `OUT` or `INOUT` parameters returns a single
row containing only those output parameters in declaration order (pass
`NULL` for output-only arguments). Read the row using `QueryInto` on a
native statement or `QueryRowContext` through `database/sql`:

```sql
CREATE TABLE invoice (id INTEGER PRIMARY KEY, qty INTEGER);
INSERT INTO invoice (id, qty) VALUES (1, 5), (2, 8);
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
```

```text
23|1|2
```

The returned row holds `total`, `first_id`, and `last_id`.

### Read a record

A `RECORD` variable adopts its field names from the most recent query (alias
computed columns when referencing them by name) and can be assigned by
`SELECT INTO`, `RETURNING INTO`, `EXECUTE INTO`, or `FETCH INTO`. Access
fields as `r.qty`; referencing a missing field raises `42703`, and reading
an unassigned record raises `55000`. Individual fields on an assigned record
can be updated with `r.field := expr`.

### Move through a cursor

Cursors can be declared with `c CURSOR FOR SELECT ...` and opened with
`OPEN c`, or assigned at `OPEN` time as shown above; dynamic queries use
`OPEN c FOR EXECUTE command USING value`. Every fetch updates `FOUND` and
clears its target variables upon exhaustion. Supported directions are
`NEXT`, `PRIOR`, `FIRST`, `LAST`, `ABSOLUTE n`, and `RELATIVE n`, and
`MOVE FORWARD 3 FROM c` repositions without assigning output. Bound cursors
can declare typed arguments and receive positional values at `OPEN`.

`OPEN` materializes the snapshot before returning so subsequent writes
cannot alter its rows; paging limits only the working input held during
`OPEN`, not when the query executes.

- Eligible local projections, aggregates, and windows read pages of up to
  64 rows (also flushing when input reaches 64 KiB). A projection such as
  `SELECT n + 2 FROM t WHERE n % 3 = 1` evaluates each page independently,
  and ordering can spill sorted runs. Simple `GROUP BY` queries combine
  partial counts, sums, averages, and extrema by key, apply `HAVING`, and
  emit rows in pages. Plain `SELECT DISTINCT a, b FROM t` groups by the
  projected columns to deduplicate across pages and supports ordering by
  projected columns (computed keys, `LIMIT`, and `OFFSET` disable this
  optimization). The
  [group spill threshold](limits.md#query-sql-and-pgwire) limits the
  estimated size of each batch, while merging requires additional space for
  input buffers, keys, and numeric state. Each merge level packs up to 32
  sorted runs per file; once full, VibeDB merges them into a single run at
  the next level and releases the input file, for both sort orders and
  custom spill directories. Both static and dynamic queries can use this
  path.
- Narrow projections over in-memory integer-key columns read directly in
  primary-key order, while durable columnar scans decode one leaf at a time.
  On a partially owned table, the scan verifies keys against the
  transaction's ownership range before applying filters and limits.
- Local joins can mix inner, cross, left, right, and full joins across
  multiple tables when projecting plain columns without global ordering,
  grouping, limits, or offsets. Two-table joins with an equality predicate
  in `ON` use the [spilling hash join](sql.md#hash-two-table-equi-joins).
  For other joins, each durable input is read once and buffered for replay,
  spilling past a 256 KiB estimate per input, while right and full joins
  track matches before `WHERE` and spill large match sets. Without the hash
  join, page-combination work can grow rapidly with input size. Queries
  requiring a final sort or grouped join fall back to the ordinary executor.

### Plan for temporary storage

Small snapshots hold cells directly, while longer ones store blocks of
encoded rows. Once a projection pushes shared cursor storage past 1 MiB,
VibeDB spills that projection to temporary storage: an integer-only prefix
uses a fixed stride at any width with one checksum per row, and if a later
row requires a wider integer or a different representation, that row and
all subsequent rows switch to an offset index to support scrolling. The
1 MiB threshold tracks logical bytes across the call and any earlier exports
in the same transaction rather than capping total RSS; budget space for
metadata, file buffers, the widest row, and the source query. Even memory
sessions require a writable temporary directory for large cursors.

Procedure-local cursors close when the call returns. On platforms that
support unlinking open files, the process caches up to 16 truncated,
unlinked handles in the default temporary directory for reuse across
queries (explicit spill directories always open fresh handles). On other
platforms, VibeDB closes and deletes named files.

## Returning multiple result sets

To return multiple result sets, open an explicit transaction and declare one
`OUT REFCURSOR` or `INOUT REFCURSOR` per result. The `CALL` returns a single
row containing the cursor names; `INOUT` lets the caller supply a name,
while passing `NULL` requests a generated name. The example below uses the
`invoice` table from earlier:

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

```text
BEGIN
invoice_ids|invoice_amounts
1
5
8
2
CLOSE CURSOR
COMMIT
```

`CALL` returns the two cursor names; `FETCH NEXT` reads row `1`,
`FETCH ALL FROM invoice_amounts` reads `5` and `8`, and the final fetch
resumes `invoice_ids` to read `2`.

Always fetch on the same connection, double-quoting generated cursor names.
Each fetch advances from the cursor's current position, and closing one
cursor leaves the others open until `CLOSE ALL`, `COMMIT`, or `ROLLBACK`
releases them all. Rolling back to a savepoint drops cursors opened after
the savepoint while preserving the positions of older cursors. Although the
cursor store imposes no fixed projection-size ceiling and paged local scans
honor explicit query limits, materialized source queries and individual
fetches remain bounded by their respective result budgets; use repeated
`FETCH FORWARD 100 FROM invoice_ids` calls to stay within response and
transport limits.

Native clients and the Go SQL adapter can also call
[`NextResultSet`](../api/result-sets.md) to consume each result in
declaration order, whereas PostgreSQL clients issue explicit `FETCH`
commands as shown above.

## Check the behavior

See the [exception tests](../../sql/driver/procedure_exception_flow_test.go),
[exported cursor tests](../../sql/driver/procedure_results_test.go), and
[RF3 output tests](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/pgwire_procedure_output_test.go).
