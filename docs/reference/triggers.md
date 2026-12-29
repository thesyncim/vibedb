# Triggers

[Documentation](../README.md) / [Reference](README.md) · [SQL reference](sql.md) · [Procedures](procedures.md)

Triggers execute inside the transaction that modified the target table. Any
unhandled error rolls back the entire statement, including writes performed
by other triggers and cascading foreign-key actions.

Outputs on this page were captured with `psql` against an embedded
PostgreSQL endpoint backed by a file catalog, which formats text values with
JSON quotes.

## Check the limits first

- Create triggers on declared row tables in autocommit mode or inside an
  explicit transaction (trigger DDL participates in transaction commit and
  rollback). On RF3, trigger creation requires coordinated DDL and, when
  role checks are enabled, a superuser role.
- Temporary tables accept both row and statement triggers scoped to their
  session, and their actions may write to durable or temporary tables.
  `DROP FUNCTION` returns `2BP01` while a trigger depends on the function,
  including across concurrent sessions.
- Each table supports up to 128 triggers, executed in trigger-name order
  within the same timing and event. Nesting deeper than 664 levels aborts
  the statement with `54001` (matching PostgreSQL 16's default limit).
- Trigger rewrites may modify non-key columns on tables without generated
  columns, while audit writes must target a different table. Trigger
  functions support a subset of PL/pgSQL, including dynamic `EXECUTE`.
- [Transition tables](#transition-tables) capture a single event, and
  buffered joins and grouped summaries remain in memory until the statement
  completes.

## Choose when to fire

| Goal | Binding |
| --- | --- |
| Reject or correct a proposed row | [BEFORE INSERT OR UPDATE](#row-validation-triggers) |
| Log the final values | [AFTER INSERT](#rewrite-a-row-and-record-the-result) |
| Save the previous values | [AFTER DELETE](#archive-a-deleted-row) |
| Record a command even if no rows change | [FOR EACH STATEMENT](#statement-triggers-and-cascades) |
| Compare an entire batch | [AFTER UPDATE with transition tables](#compare-old-and-new-rows) |

The examples below share a single `payment` table and should be run in
sequence.

## Row validation triggers

Bind a trigger to `INSERT`, `UPDATE`, `DELETE`, or an event list joined by
`OR`. With `FOR EACH ROW`, the function fires once per affected row,
exposing `NEW` for inserts, `OLD` and `NEW` for updates, and `OLD` for
deletes while leaving existing rows unchanged. Raising an exception aborts
the statement with SQLSTATE `P0001`:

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
INSERT INTO payment (id, amount) VALUES (9, -5);
UPDATE payment SET amount = -1 WHERE id = 1;
DROP TRIGGER amount_guard ON payment;
DROP FUNCTION check_amount();
```

```text
INSERT 0 1
ERROR:  P0001: negative amount
ERROR:  P0001: negative amount
DROP TRIGGER
DROP FUNCTION
```

Because comparing `NULL` with `<` evaluates to unknown rather than true,
`INSERT INTO payment (id) VALUES (8)` passes this guard; test `IS NULL`
explicitly to reject missing values. Dropping a function while a trigger
still references it returns `2BP01`.

## Rewrite a row and record the result

`BEFORE` triggers can rewrite fields sequentially before the row is stored,
so a subsequent `AFTER` trigger observes the modified values and can write
an audit entry in the same transaction. Below, the insert stores `101` in
both tables; a duplicate key in `payment_log` would roll back the insert
into `payment` as well:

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

```text
INSERT 0 1
101
```

## Archive a deleted row

An `AFTER` insert can trigger writes on additional tables, and a failure at
any nesting level rolls back the entire statement. In the example below, a
`BEFORE DELETE` trigger inspects `OLD.amount` before allowing removal, and
an `AFTER DELETE` trigger archives the deleted row into `removed_payment`:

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
SELECT id, amount FROM removed_payment;
```

```text
101
DELETE 1
2|101
```

Use a separate `BEFORE DELETE` binding ending with `RETURN OLD`. Trigger
functions support nested `IF`, `ELSIF`, and `ELSE` branches, literal
exceptions, multiple sequential assignments (each observing prior changes to
`NEW` while `OLD` remains immutable), and multiple static inserts. Rewrite
expressions accept literals, field references, arithmetic, concatenation,
`ABS`, `LOWER`, `UPPER`, `TRIM`, and `COALESCE`; finish rewrite functions
with `RETURN NEW`. Audit inserts require an explicit column list and a
single `VALUES` tuple composed of literals or fields from the available row
images, and may return `NEW`, `OLD`, or `NULL`.

## Change a trigger safely

Drop a table's triggers before altering the table definition, and drop
dependent triggers before replacing or dropping their underlying function.

On file-backed databases, function definitions are stored in
`trigger_functions.json`. On RF3, functions live in the replicated catalog
and each shard receives the resolved trigger binding alongside its table
schema, avoiding any function lookup on the write path. The caller still
requires `INSERT` permission on the audit table—including when a procedure
initiated the write—and a permission failure rolls back the statement.
Changing an RF3 trigger's binding requires dropping and recreating it, so
writes executed between those two statements run without the trigger.

Trigger actions should use plain `INSERT`, `UPDATE`, and `DELETE`
statements; RF3 executes them inside interactive transactions.

## Statement triggers and cascades

`FOR EACH STATEMENT` (the default when `FOR EACH` is omitted) fires once
per command even if zero rows match, exposes no `OLD` or `NEW` row, and
returns `NULL`. The trigger below logs every command against `payment`,
including a multi-row insert and a zero-row update:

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
INSERT INTO payment (id, amount) VALUES (20, 1), (21, 2);
UPDATE payment SET amount = 5 WHERE id = 999;
SELECT operation, source, scope FROM payment_events;
```

```text
INSERT 0 2
UPDATE 0
"INSERT"|"payment"|"STATEMENT"
"UPDATE"|"payment"|"STATEMENT"
```

The two-row insert records a single entry, and the zero-row update still
records one. Both inserted payments store `2` and `3` because `charge_fee`
from the earlier section remains active.

All write forms invoke the target table's triggers: `INSERT ... SELECT`,
`UPDATE ... FROM`, `DELETE ... USING`, and `WHERE` clauses containing
subqueries or computed expressions such as `id % 7 = 1`. A row matched by
multiple join rows is modified once and fires its row triggers once.

In `INSERT ... SELECT`, `BEFORE` statement triggers run before the query
executes, so any error they raise takes precedence. Queries reading memory
or temporary tables observe those tables as they existed before the
statement began, excluding rows written by those triggers, matching
PostgreSQL. **Known defect:** queries reading a durable table also see rows
inserted by the `BEFORE` statement triggers.

Because `INSERT ... ON CONFLICT DO UPDATE` performs both an insert and an
update, it fires triggers in PostgreSQL's order:

1. `BEFORE` statement triggers for `INSERT`, then for `UPDATE`.
2. `BEFORE INSERT` on every proposed row, followed on conflicting rows by
   `BEFORE UPDATE` (with the existing row as `OLD`).
3. Each row's `AFTER` trigger for the event that wrote it.
4. `AFTER` statement triggers for `UPDATE`, then for `INSERT`.

Inserted and updated rows populate separate transition tables.
`ON CONFLICT DO NOTHING` fires only the `INSERT` triggers.

Static audit inserts accept `TG_OP`, `TG_TABLE_NAME`, `TG_LEVEL`, `TG_NAME`,
and `TG_WHEN` as standalone values. The binding supplies the trigger name,
table, scope, and timing, while the event determines `TG_OP` at runtime.

Foreign-key actions such as `ON UPDATE CASCADE` and `ON DELETE CASCADE`
execute child row triggers and fire statement triggers once per affected
child table and event in any nonempty cascade batch; an audit failure rolls
back both the parent write and all child changes. Like PostgreSQL, clusters
run child `AFTER` triggers last, after the parent's `AFTER` statement
triggers. **Known defect:** in the embedded engine, child `AFTER` triggers
run before the parent's.

## Transition tables

An `AFTER` statement trigger can project the rows modified by a single
event into another table. The trigger below archives prior amounts after a
batch update:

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
updates. Each function writes to an explicit list of destination columns.
If the destination table has an `INSERT` statement trigger, it fires once
per action—even when zero rows are produced—and any insert failure rolls
back the source write.

### Compare old and new rows

Join the `OLD TABLE` and `NEW TABLE` aliases to compare row images across an
update. When the join key is an unchanged single-column primary key, the
executor pairs images directly as each row changes:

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
UPDATE payment SET amount = amount + 10 WHERE id >= 20;
SELECT id, prior, current_amount FROM payment_delta ORDER BY id;
```

```text
UPDATE 2
20|2|12
21|3|13
```

The same update also populates `previous_payment` with `20|2` and `21|3`
via the trigger defined in the preceding section.

`JOIN ... USING (id)` is supported as well, and join columns may have
different names (for example, `ON o.amount=n.previous_amount`). Non-key
equality joins build a hash index over the changed rows, emitting every
matching pair for duplicate keys; inequalities (`<`, `<=`, `>`, `>=`, `<>`,
`!=`) use a sorted index of new rows, and `NULL` keys never match.
Projections and joins emit no rows for empty inputs. Use `LEFT`, `RIGHT`,
or `FULL JOIN` to retain unmatched rows with `NULL`s on the missing side, or
`CROSS JOIN` for every pair. A trigger may join the two transition relations
of its own update, but cannot query unrelated tables.

Inside a trigger function, the fragment below finds old rows that have no
matching new row in the same `bucket`. Placing the match condition in `ON`
keeps unmatched rows alive until `HAVING`:

```sql
INSERT INTO missing_matches(id, matches)
  SELECT o.id, COUNT(n.id)
  FROM prior_rows o LEFT JOIN updated_rows n
    ON o.bucket = n.bucket AND o.id <> n.id
  GROUP BY o.id
  HAVING COUNT(n.id) = 0;
```

### Summarize a batch

An aggregate projection over a single transition alias maintains one
accumulator per expression. The statement below runs inside a trigger
function declared with `REFERENCING NEW TABLE AS updated_rows`:

```sql
INSERT INTO payment_summary(n, total, smallest, largest)
  SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM updated_rows;
```

`COUNT(column)` skips `NULL`s, while `SUM`, `MIN`, `MAX`, and `AVG` accept
numeric columns. Integer sums check for 64-bit overflow; fractional sums use
compensated floating-point arithmetic, and averages use double precision.
Even on an empty batch, an ungrouped summary emits a single row with zero
counts and `NULL` for the remaining aggregates.

`GROUP BY` on one or more columns emits one row per distinct group, placing
`NULL` values into a shared group and emitting no rows for an empty batch.
Memory consumption scales with the number of distinct groups:

```sql
INSERT INTO payment_counts(amount, n)
  SELECT amount, COUNT(*) FROM updated_rows GROUP BY amount;
```

Buffered joins and grouped summaries each enforce a 64 MiB limit on logical
intermediate data; exceeding that limit aborts the statement with `54000`.
Note that a join may still emit far more rows than it buffers. Outer joins,
complex predicates, and joined aggregates share one pair of buffered
transition relations per statement. Grouping requires column names, with
`WHERE` filtering rows prior to grouping and `HAVING` filtering groups
afterward.

## Trigger function loops

A function beginning with scalar declarations or a leading integer `FOR`
loop can run on the procedure interpreter. The `BEFORE` row trigger below
adds six to the proposed `amount`:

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

Bound as a `BEFORE INSERT` row trigger in place of `charge_fee`, it stores
`106` for an inserted amount of `100`.

This path supports a single distinct rewrite target or static audit inserts;
keep rewrites and audit inserts in separate functions. The interpreter caps
loops at 100,000 iterations. Trigger functions can execute dynamic SQL via
`EXECUTE`, while trigger context constants inside loops remain unsupported.

## Recovering from a trigger error

A nested `BEGIN ... EXCEPTION` block inside a trigger can catch and recover
from a failed audit write. Below, the handler ignores a duplicate audit key:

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

When bound in place of `log_payment`, inserting a payment whose `id` already
exists in `payment_log` succeeds and leaves the existing audit row intact,
whereas the original `log_payment` fails with `23505` and stores no row.

The handler executes after the protected block's writes have rolled back,
exposing `SQLSTATE` and `SQLERRM` for inspection or logging. Any error
that escapes the handler aborts the triggering statement.

## Source map

- [cascade tests](../../sql/driver/foreign_key_trigger_test.go) · [RF3 audit writes](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/pgwire_trigger_action_test.go) · [RF3 transition tables](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/pgwire_transition_trigger_test.go)
