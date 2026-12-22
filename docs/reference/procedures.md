# Procedures, blocks and cursors

[Documentation](../README.md) / [Reference](README.md) · [SQL reference](sql.md) · [Triggers](triggers.md)

Use `CALL` to execute a stored routine in memory, on disk or through
the RF3 PostgreSQL gateway. If a statement fails and no handler catches
the error, the entire call rolls back.

Results on this page were read with psql from an embedded PostgreSQL
endpoint over a file catalog, which prints a text value with JSON quotes.

## Check the limits first

- Use the public schema. Each name has one signature with up to eight
  parameters. A ninth returns `42601`. The caller controls the
  transaction.
- A SQL procedure writes rows. Choose PL/pgSQL for output parameters,
  cursors and error handlers. Dynamic commands accept one query or
  write, excluding DDL.
- Anonymous `DO` blocks run locally. They cannot write tables, take
  arguments or return rows. A write inside one returns `0A000`.
- [RF3](#deploy-a-procedure-to-rf3) requires autocommit for procedure
  definitions. For file-backed databases, keep `procedures.json` in
  the data directory when moving the database.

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

The examples share the `items` table until the section on cursors.

## Call a procedure

This example stores and retrieves `blue`. Dropping the routine leaves
the row in place.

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

A second `CALL add_item(7, ...)` fails with `23505` and writes nothing.
After the drop, `CALL add_item` returns `42883`.

SQL bodies accept `INSERT`, `UPDATE` and `DELETE`. Use positional parameters
inside the body. Statements run in one implicit transaction or under a
savepoint in the caller's transaction. Prepare a repeated `CALL` on the same connection
to reuse its plans. `CREATE OR REPLACE` replaces a matching definition.

## Branch and loop over writes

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
SELECT id, label FROM items ORDER BY id;
```

```text
7|"blue"
8|"green"
9|"green"
10|"green"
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
CALL rename_if_changed(7, 'navy');
CALL rename_if_changed(99, 'none');
```

The first call renames item 7. The second finds no row for `STRICT` and
returns `P0002: query returned no rows`.

## Deploy a procedure to RF3

On an RF3 cluster, gateways share procedure definitions through the
replicated catalog. Each prepared `CALL` checks for replacement or removal
before it runs. The following restrictions apply to distributed procedures.

- Run `CREATE [OR REPLACE] PROCEDURE` and `DROP PROCEDURE` outside a
  transaction. They require schema permissions and, with RBAC enabled, a
  superuser role.
- `CALL` requires write permission and runs statements as the caller.
  Use a session without temporary tables or uncommitted schema changes.
- A custom gateway needs a shared procedure store. For table writes it also
  needs a distributed transaction coordinator or an atomic write batch
  backend.

## Run an anonymous block

On an in-memory or file-backed connection, `DO` runs an anonymous block
without registering a routine. It accepts a single-quoted or dollar-quoted
body and defaults to `LANGUAGE plpgsql`, the only supported language for
`DO`. Place the language clause before or after
the body.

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

## Handle a failed statement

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
CALL put_item(7, 'teal');
CALL put_item(11, 'red');
```

Item 7 exists, so the handler updates it to `teal`. Item 11 is new and
the insert stands.

## Dynamic SQL in procedures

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

## Cursors, records and output parameters

A PL/pgSQL procedure with `OUT` or `INOUT` parameters returns one row.
Pass `NULL` for each output-only argument. The result columns follow
declaration order and exclude input-only parameters. Read the row with
`QueryInto` on a native statement or `QueryRowContext` with `database/sql`.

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

The row holds `total`, `first_id` and `last_id`.

### Read a record

A `RECORD` takes its field names from the latest query. Use aliases for
computed columns. `SELECT INTO`, `RETURNING INTO`, `EXECUTE INTO` and
`FETCH INTO` can assign a record. Read fields as `r.qty`. A missing field
raises `42703` and an unassigned record raises `55000`. Assign the whole
query result to the record. Individual field writes are unsupported.

### Move through a cursor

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
  64 rows. A page also flushes when its input reaches 64 KiB.
  A projection such as `SELECT n + 2 FROM t WHERE n % 3 = 1` can
  evaluate each page independently. Ordering
  can spill sorted runs. For simple `GROUP BY` queries, VibeDB combines
  partial counts, sums, averages and extrema by key, applies `HAVING`
  and writes the result in pages. A plain `SELECT DISTINCT a, b FROM t`
  groups by the projected columns and removes duplicates across pages.
  You can order the distinct rows by projected columns. Computed keys,
  `LIMIT` and `OFFSET` prevent this optimization.
  The [group spill threshold](limits.md#query-sql-and-pgwire)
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
  grouping, limits or offsets. Two tables with an equality in `ON` use the
  [spilling hash join](sql.md#hash-two-table-equi-joins). For other joins, a
  durable input is read once and saved for replay, spilling above a 256 KiB
  estimate per input. Right and full joins
  track matches before `WHERE` and spill large match sets. Without the hash
  join, the number of page combinations can grow rapidly with each input. Queries that need
  a final sort or grouped join use the ordinary executor.

### Plan for temporary storage

Tiny snapshots store cells directly. Longer snapshots use blocks of
encoded rows. If a projection pushes shared cursor storage past 1 MiB,
VibeDB moves that projection to temporary storage. An integer-only prefix
uses a fixed stride at any projection width, with one checksum per row.
If a later row needs a wider integer or a different representation, that
row and its successors use an offset index for scrolling. The threshold
counts logical bytes across the call and earlier exports in the transaction.
It does not cap total RAM. Allow space for metadata, file buffers, the
widest row and the source query. Even memory sessions need a writable
temporary directory for large cursors. Procedure-local cursors close when
the call ends. On systems that support unlinking open files, the process
can reuse up to 16 truncated, unlinked handles in the default temporary
directory across queries. Explicit spill directories always get fresh
handles. VibeDB closes and removes named files on other systems.

## Returning multiple result sets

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

The `CALL` returns the two cursor names. `FETCH NEXT` reads invoice 1,
`FETCH ALL FROM invoice_amounts` reads 5 and 8, and the last fetch
continues `invoice_ids` from its position and reads 2.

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
[`NextResultSet`](../api/result-sets.md) to fetch
each result in declaration order. PostgreSQL clients use explicit
`FETCH` commands as shown above.

## Check the behavior

See the [exception tests](../../sql/driver/procedure_exception_flow_test.go),
[exported cursor tests](../../sql/driver/procedure_results_test.go) and
[RF3 output tests](../../gateway/pgwire_procedure_output_test.go).
