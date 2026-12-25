# Triggers

[Documentation](../README.md) / [Reference](README.md) · [SQL reference](sql.md) · [Procedures](procedures.md)

A trigger runs in the transaction that changed the table. An unhandled
error rolls back the statement, including writes made by other triggers
and foreign-key actions.

Results on this page were read with psql from an embedded PostgreSQL
endpoint over a file catalog, which prints a text value with JSON quotes.

## Check the limits first

- Create triggers in autocommit on a declared row table. Inside a
  transaction, `CREATE TRIGGER` returns `25001`. RF3 requires
  coordinated DDL and, when role checks are enabled, a superuser.
- A temporary table takes row and statement triggers. They belong to
  its session, and their actions can write durable or temporary
  tables. While a trigger uses a function, `DROP FUNCTION` returns
  `2BP01`. **Known defect:** another session can still drop or replace
  that function; the trigger keeps the body it was created with.
- A table accepts up to 128 triggers. Nesting beyond 664 levels aborts
  the statement with `54001`, the depth PostgreSQL 16 reaches by default. Triggers with the same event and timing run in name order.
- A rewrite can change non-key fields on a table without generated
  columns. Audit writes target a different table. Trigger functions
  support a subset of PL/pgSQL and exclude dynamic SQL.
- [Transition tables](#transition-tables) belong to one event. Buffered
  joins and grouped summaries stay in memory until the statement ends.

## Choose when to fire

| Goal | Binding |
| --- | --- |
| Reject or correct a proposed row | [BEFORE INSERT OR UPDATE](#row-validation-triggers) |
| Log the final values | [AFTER INSERT](#rewrite-a-row-and-record-the-result) |
| Save the previous values | [AFTER DELETE](#archive-a-deleted-row) |
| Record a command even if no rows change | [FOR EACH STATEMENT](#statement-triggers-and-cascades) |
| Compare an entire batch | [AFTER UPDATE with transition tables](#compare-old-and-new-rows) |

The examples build on one `payment` table. Run them in order.

## Row validation triggers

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

The validator raises a literal error message when its condition on `NEW`
is true. A comparison with NULL does not raise an exception, so
`INSERT INTO payment (id) VALUES (8)` passes this guard. Use `IS NULL`
to reject a missing value. Dropping the function while the trigger
still uses it returns `2BP01`.

## Rewrite a row and record the result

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

```text
INSERT 0 1
101
```

## Archive a deleted row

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
SELECT id, amount FROM removed_payment;
```

```text
101
DELETE 1
2|101
```

Use a separate `BEFORE DELETE` binding with `RETURN OLD`. Functions can
branch with nested `IF`, `ELSIF` and `ELSE`, raise literal exceptions,
and execute several assignments or several static inserts. Each assignment
sees earlier changes to `NEW`. `OLD` keeps the original values throughout.
A rewrite accepts literals, field references,
arithmetic, concatenation, `ABS`, `LOWER`, `UPPER`, `TRIM` and `COALESCE`.
Return `NEW` after the assignment. An audit insert requires an explicit
column list and one `VALUES` tuple of literals or fields from the available row
images. Its function can return `NEW`, `OLD` or `NULL`.

## Change a trigger safely

Drop a table’s triggers before
changing the table definition. Drop dependent triggers before replacing
or dropping their function.

File-backed definitions live in `trigger_functions.json`. RF3 stores functions
in the replicated catalog. Each shard receives the resolved trigger binding
with its table schema, so writes need no function lookup.
The caller needs `INSERT` permission on the audit table, including when a
procedure performs the original write. A permission failure rolls back the
statement.
To change an RF3 trigger's binding, drop the trigger and create it again.
Writes between those two statements run without that trigger.

Use plain `INSERT`, `UPDATE` and `DELETE` statements for trigger actions.
RF3 uses interactive transactions.

## Statement triggers and cascades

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

The two-row insert records one entry. The update matches no row and
still records one. Both payments are stored as 2 and 3 because
`charge_fee` from the earlier section is still bound.

Every write form fires the target's triggers: `INSERT ... SELECT`,
`UPDATE ... FROM`, `DELETE ... USING`, and a `WHERE` with a subquery or
a computed expression such as `id % 7 = 1`. A row that several join rows
select is written once and fires its row triggers once.

In `INSERT ... SELECT`, the `BEFORE` statement triggers run before the
query, so an error they raise comes first. A query over memory or
temporary tables reads them as the statement found them, without the
rows those triggers wrote, as in PostgreSQL. **Known defect:** a query
over a durable table also sees the rows the `BEFORE` statement triggers
wrote to it.

`INSERT ... ON CONFLICT DO UPDATE` performs an insert and an update, and
fires triggers in the same order as PostgreSQL:

1. The `BEFORE` statement triggers for `INSERT`, then for `UPDATE`.
2. `BEFORE INSERT` on every proposed row. On a conflicting row,
   `BEFORE UPDATE` follows, with the existing row as `OLD`.
3. Each row's `AFTER` trigger for the event that wrote it.
4. The `AFTER` statement triggers for `UPDATE`, then for `INSERT`.

Inserted and updated rows fill separate transition tables. `ON CONFLICT
DO NOTHING` fires only the `INSERT` triggers.

Static audit inserts accept `TG_OP`, `TG_TABLE_NAME`, `TG_LEVEL`, `TG_NAME`
and `TG_WHEN` as standalone values. The binding supplies the trigger name,
table, scope and timing. The event selects the operation at execution.

Foreign-key actions such as `ON UPDATE CASCADE` and `ON DELETE CASCADE`
run child row triggers and dispatch statement triggers once per affected
child table and event in a nonempty cascade batch. An audit failure rolls
back the parent write and child changes together.

PostgreSQL runs the child's `AFTER` triggers last, after the parent's
`AFTER` statement triggers. So does a cluster. **Known defect:** in the
embedded engine they run before the parent's.

## Transition tables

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

### Compare old and new rows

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
UPDATE payment SET amount = amount + 10 WHERE id >= 20;
SELECT id, prior, current_amount FROM payment_delta ORDER BY id;
```

```text
UPDATE 2
20|2|12
21|3|13
```

The same update also fills `previous_payment` with `20|2` and `21|3`
through the trigger from the previous section.

`JOIN ... USING (id)` also works. The join columns can have different
names, as in `ON o.amount=n.previous_amount`. A non-key equality join
uses a hash index over the changed rows. Duplicate keys produce every
matching pair. Inequalities (`<`, `<=`, `>`, `>=`, `<>`, `!=`) use a sorted
index of new rows. Null keys never match. A projection or join emits no
rows for an empty input. Use `LEFT`, `RIGHT` or `FULL JOIN` to keep
unmatched rows. The missing side contributes nulls. A `CROSS JOIN`
emits every pair. A trigger can join the two transition relations
of its own update. It cannot read unrelated tables.

For a table with a `bucket` column, find old rows with no matching new row
in the same group. This fragment belongs inside a trigger function.
Put the match conditions in `ON` so unmatched rows survive until `HAVING`.

```sql
INSERT INTO missing_matches(id, matches)
  SELECT o.id, COUNT(n.id)
  FROM prior_rows o LEFT JOIN updated_rows n
    ON o.bucket = n.bucket AND o.id <> n.id
  GROUP BY o.id
  HAVING COUNT(n.id) = 0;
```

### Summarize a batch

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

## Trigger function loops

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

Bound as a `BEFORE INSERT` row trigger in place of `charge_fee`, it
stores 106 for an inserted amount of 100.

This path supports one distinct rewrite target or static audit inserts.
Keep rewrites and inserts in separate functions. The interpreter limits
loops to 100,000 iterations. Trigger context constants in loops and
dynamic SQL inside triggers remain unsupported.

## Recovering from a trigger error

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

With this body bound in place of `log_payment`, inserting a payment
whose ID is already in `payment_log` succeeds and leaves the existing
log row unchanged. With `log_payment` the same insert fails with `23505`
and stores no payment.

The handler runs after the protected writes have rolled back. Use
`SQLSTATE` to identify the error and `SQLERRM` to record its message.
An error that escapes the handler aborts the triggering statement.

## Check the behavior

See the [cascade tests](../../sql/driver/foreign_key_trigger_test.go),
[RF3 audit writes](../../gateway/pgwire_trigger_action_test.go) and
[RF3 transition tables](../../gateway/pgwire_transition_trigger_test.go).
