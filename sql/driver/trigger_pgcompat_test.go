package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func triggerSQLState(err error) string {
	var coded interface{ SQLState() string }
	if errors.As(err, &coded) {
		return coded.SQLState()
	}
	return ""
}

func TestTriggerCrossSessionFunctionDependency(t *testing.T) {
	ctx := context.Background()
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "xsession.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	s1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	must := func(c *stdsql.Conn, q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	const fnDef = `CREATE FUNCTION guard_tmp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.val < 0 THEN RAISE EXCEPTION 'neg'; END IF; RETURN NEW; END; $$`
	const fnReplace = `CREATE OR REPLACE FUNCTION guard_tmp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.val < 10 THEN RAISE EXCEPTION 'low'; END IF; RETURN NEW; END; $$`

	must(s1, "CREATE TABLE durable_t (id INT PRIMARY KEY, val INT)")
	must(s1, fnDef)
	must(s1, "CREATE TEMP TABLE tmp_t (id INT PRIMARY KEY, val INT)")
	must(s1, "CREATE TRIGGER tr_tmp BEFORE INSERT ON tmp_t FOR EACH ROW EXECUTE FUNCTION guard_tmp()")

	// Another session cannot drop or replace a function used by s1's temp trigger.
	if _, err := s2.ExecContext(ctx, "DROP FUNCTION guard_tmp()"); triggerSQLState(err) != "2BP01" {
		t.Fatalf("cross-session DROP FUNCTION = %v, want 2BP01", err)
	}
	if _, err := s2.ExecContext(ctx, fnReplace); triggerSQLState(err) != "2BP01" {
		t.Fatalf("cross-session REPLACE FUNCTION = %v, want 2BP01", err)
	}

	// s1's trigger continues working.
	if _, err := s1.ExecContext(ctx, "INSERT INTO tmp_t VALUES (1, -5)"); triggerSQLState(err) != "P0001" {
		t.Fatalf("temp trigger insert = %v, want P0001", err)
	}

	// Dropping the temp trigger inside a transaction still protects the function
	// until COMMIT because ROLLBACK could restore the trigger.
	tx1, err := s1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.ExecContext(ctx, "DROP TRIGGER tr_tmp ON tmp_t"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.ExecContext(ctx, "DROP FUNCTION guard_tmp()"); triggerSQLState(err) != "2BP01" {
		t.Fatalf("DROP FUNCTION during uncommitted DROP TRIGGER = %v, want 2BP01", err)
	}
	if err := tx1.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.ExecContext(ctx, "DROP FUNCTION guard_tmp()"); triggerSQLState(err) != "2BP01" {
		t.Fatalf("DROP FUNCTION after rolled back DROP TRIGGER = %v, want 2BP01", err)
	}

	// Dropping the temp table releases the cross-session dependency.
	must(s1, "DROP TABLE tmp_t")
	must(s2, "DROP FUNCTION guard_tmp()")

	// Re-create function and bind inside an uncommitted tx on durable table.
	must(s1, fnDef)
	tx2, err := s1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.ExecContext(ctx, "CREATE TRIGGER tr_dur BEFORE INSERT ON durable_t FOR EACH ROW EXECUTE FUNCTION guard_tmp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.ExecContext(ctx, "DROP FUNCTION guard_tmp()"); triggerSQLState(err) != "2BP01" {
		t.Fatalf("DROP FUNCTION during uncommitted durable CREATE TRIGGER = %v, want 2BP01", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatal(err)
	}
	must(s2, "DROP FUNCTION guard_tmp()")

	// Closing a native session holding a temp trigger releases its dependency.
	must(s2, fnDef)
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	ndb, err := Open(filepath.Join(t.TempDir(), "xsession-close.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer ndb.Close()
	ns1, err := ndb.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ns2, err := ndb.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer ns2.Close()
	for _, q := range []string{
		fnDef,
		"CREATE TEMP TABLE tmp_close (id INT PRIMARY KEY, val INT)",
		"CREATE TRIGGER tr_close BEFORE INSERT ON tmp_close FOR EACH ROW EXECUTE FUNCTION guard_tmp()",
	} {
		if _, err := ns1.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := ns2.Exec(ctx, "DROP FUNCTION guard_tmp()"); triggerSQLState(err) != "2BP01" {
		t.Fatalf("DROP FUNCTION while ns1 alive = %v, want 2BP01", err)
	}
	if err := ns1.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := ns2.Exec(ctx, "DROP FUNCTION guard_tmp()"); err != nil {
		t.Fatalf("DROP FUNCTION after ns1 closed: %v", err)
	}
}

func TestTriggerTransactionalDDL(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "txtrig.vdb")
			open := func() *stdsql.DB {
				if mode == "memory" {
					return OpenMemory()
				}
				db, err := stdsql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			db := open()
			defer func() { _ = db.Close() }()
			must := func(q string) {
				t.Helper()
				if _, err := db.ExecContext(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			must("CREATE TABLE items (id INT PRIMARY KEY, qty INT)")
			must("CREATE TABLE audit (id INT PRIMARY KEY, qty INT)")
			must(`CREATE FUNCTION check_pos() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.qty < 0 THEN RAISE EXCEPTION 'neg'; END IF; RETURN NEW; END; $$`)
			must(`CREATE FUNCTION log_item() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(id, qty) VALUES (NEW.id, NEW.qty); RETURN NULL; END; $$`)

			// 1. CREATE TRIGGER rolled back leaves table unguarded.
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "CREATE TRIGGER g1 BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION check_pos()"); err != nil {
				t.Fatalf("CREATE TRIGGER in tx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO items VALUES (1, -1)"); triggerSQLState(err) != "P0001" {
				t.Fatalf("in-tx trigger did not fire: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			must("INSERT INTO items VALUES (1, -1)")

			// 2. SAVEPOINT before CREATE TRIGGER, ROLLBACK TO restores clean state.
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "SAVEPOINT sp0"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "CREATE TRIGGER g1 BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION check_pos()"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT sp0"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO items VALUES (2, -2)"); err != nil {
				t.Fatalf("rolled back trigger still active: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}

			// 3. CREATE TRIGGER g1, SAVEPOINT sp1, CREATE TRIGGER g2, ROLLBACK TO sp1, COMMIT.
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "CREATE TRIGGER g1 BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION check_pos()"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "SAVEPOINT sp1"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "CREATE TRIGGER g2 AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION log_item()"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT sp1"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO items VALUES (3, 10)"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if mode == "file" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = open()
			}
			if _, err := db.ExecContext(ctx, "INSERT INTO items VALUES (4, -4)"); triggerSQLState(err) != "P0001" {
				t.Fatalf("committed g1 not active: %v", err)
			}
			var auditCount int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM audit").Scan(&auditCount); err != nil || auditCount != 0 {
				t.Fatalf("audit count = %d, err = %v, want 0", auditCount, err)
			}

			// 4. Read-only transaction refuses CREATE/DROP TRIGGER.
			ro, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ro.ExecContext(ctx, "DROP TRIGGER g1 ON items"); !errors.Is(err, ErrReadOnlyTransaction) {
				t.Fatalf("DROP TRIGGER in read-only tx = %v, want ErrReadOnlyTransaction", err)
			}
			_ = ro.Rollback()

			// 5. DROP TRIGGER rolled back keeps trigger active.
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "DROP TRIGGER g1 ON items"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO items VALUES (5, -5)"); err != nil {
				t.Fatalf("dropped trigger still fired in tx: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, "INSERT INTO items VALUES (5, -5)"); triggerSQLState(err) != "P0001" {
				t.Fatalf("trigger not restored after DROP TRIGGER rollback: %v", err)
			}

			// 6. DROP TRIGGER committed removes trigger persistently.
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "DROP TRIGGER g1 ON items"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if mode == "file" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = open()
			}
			must("INSERT INTO items VALUES (6, -6)")
			must("DROP FUNCTION check_pos()")
		})
	}
}

func TestTriggerDynamicExecute(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			var db *stdsql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = stdsql.Open("vibedb", filepath.Join(t.TempDir(), "dyn.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			must := func(q string) {
				t.Helper()
				if _, err := db.ExecContext(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			must("CREATE TABLE orders (id INT PRIMARY KEY, amount INT, tag TEXT)")
			must("CREATE TABLE audit (id INT PRIMARY KEY, amount INT)")
			must("CREATE TABLE rates (id INT PRIMARY KEY, mult INT)")
			must("CREATE TABLE stats (id INT PRIMARY KEY, cnt INT)")
			must("INSERT INTO rates VALUES (1, 3), (2, 5)")
			must("INSERT INTO stats VALUES (1, 0)")

			// 1. Dynamic EXECUTE with string concatenation + USING NEW fields.
			must(`CREATE FUNCTION dyn_audit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE tbl TEXT := 'audit';
BEGIN
  EXECUTE 'INSERT INTO ' || tbl || '(id, amount) VALUES ($1, $2)' USING NEW.id, NEW.amount;
  RETURN NULL;
END;
$$`)
			must("CREATE TRIGGER tr_dyn_audit AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION dyn_audit()")

			// 2. Dynamic EXECUTE ... INTO in a BEFORE INSERT rewrite trigger.
			must(`CREATE FUNCTION dyn_price() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE m INT := 1;
BEGIN
  EXECUTE 'SELECT mult FROM rates WHERE id = $1' INTO m USING NEW.id;
  NEW.amount := NEW.amount * m;
  RETURN NEW;
END;
$$`)
			must("CREATE TRIGGER tr_dyn_price BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION dyn_price()")

			// 3. Dynamic EXECUTE UPDATE using OLD/NEW on AFTER UPDATE.
			must(`CREATE FUNCTION dyn_upd() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE tbl TEXT := 'audit';
BEGIN
  EXECUTE 'UPDATE ' || tbl || ' SET amount = $1 WHERE id = $2' USING NEW.amount, OLD.id;
  RETURN NULL;
END;
$$`)
			must("CREATE TRIGGER tr_dyn_upd AFTER UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION dyn_upd()")

			// 4. Dynamic EXECUTE in a statement trigger.
			must(`CREATE FUNCTION dyn_stmt() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE tbl TEXT := 'stats';
BEGIN
  EXECUTE 'UPDATE ' || tbl || ' SET cnt = cnt + 1 WHERE id = 1';
  RETURN NULL;
END;
$$`)
			must("CREATE TRIGGER tr_dyn_stmt AFTER INSERT ON orders FOR EACH STATEMENT EXECUTE FUNCTION dyn_stmt()")

			must("INSERT INTO orders VALUES (1, 10, 'a'), (2, 4, 'b')")
			var a1, a2 int
			if err := db.QueryRowContext(ctx, "SELECT amount FROM audit WHERE id = 1").Scan(&a1); err != nil || a1 != 30 {
				t.Fatalf("audit[1] = %d, err = %v, want 30", a1, err)
			}
			if err := db.QueryRowContext(ctx, "SELECT amount FROM audit WHERE id = 2").Scan(&a2); err != nil || a2 != 20 {
				t.Fatalf("audit[2] = %d, err = %v, want 20", a2, err)
			}
			var cnt int
			if err := db.QueryRowContext(ctx, "SELECT cnt FROM stats WHERE id = 1").Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("stats.cnt = %d, err = %v, want 1", cnt, err)
			}

			must("UPDATE orders SET amount = 99 WHERE id = 1")
			if err := db.QueryRowContext(ctx, "SELECT amount FROM audit WHERE id = 1").Scan(&a1); err != nil || a1 != 99 {
				t.Fatalf("audit[1] after update = %d, err = %v, want 99", a1, err)
			}

			// 5. Dynamic EXECUTE failure rolls back triggering insert.
			must("INSERT INTO audit VALUES (7, 777)")
			if _, err := db.ExecContext(ctx, "INSERT INTO orders VALUES (7, 1, 'dup')"); !errors.Is(err, ErrDuplicatePrimaryKey) {
				t.Fatalf("duplicate dynamic audit = %v, want ErrDuplicatePrimaryKey", err)
			}
			var ordCount int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM orders WHERE id = 7").Scan(&ordCount); err != nil || ordCount != 0 {
				t.Fatalf("rolled back order count = %d, err = %v, want 0", ordCount, err)
			}

			// 6. Dynamic EXECUTE inside BEGIN ... EXCEPTION block recovers cleanly.
			must("DROP TRIGGER tr_dyn_audit ON orders")
			must("DROP FUNCTION dyn_audit()")
			must(`CREATE FUNCTION dyn_try_audit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE tbl TEXT := 'audit';
BEGIN
  BEGIN
    EXECUTE 'INSERT INTO ' || tbl || '(id, amount) VALUES ($1, $2)' USING NEW.id, NEW.amount;
  EXCEPTION WHEN unique_violation THEN
    NULL;
  END;
  RETURN NULL;
END;
$$`)
			must("CREATE TRIGGER tr_dyn_try AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION dyn_try_audit()")
			must("INSERT INTO orders VALUES (7, 50, 'ok')")
			if err := db.QueryRowContext(ctx, "SELECT amount FROM audit WHERE id = 7").Scan(&a1); err != nil || a1 != 777 {
				t.Fatalf("audit[7] after caught dup = %d, err = %v, want 777", a1, err)
			}

			// 7. Dynamic EXECUTE with NULL command raises 22004 and rolls back.
			must(`CREATE FUNCTION dyn_null() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cmd TEXT := NULL;
BEGIN
  EXECUTE cmd;
  RETURN NULL;
END;
$$`)
			must("CREATE TRIGGER tr_dyn_null AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION dyn_null()")
			if _, err := db.ExecContext(ctx, "INSERT INTO orders VALUES (9, 1, 'nullcmd')"); triggerSQLState(err) != "22004" {
				t.Fatalf("NULL dynamic EXECUTE = %v, want 22004", err)
			}
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM orders WHERE id = 9").Scan(&ordCount); err != nil || ordCount != 0 {
				t.Fatalf("rolled back order 9 count = %d, err = %v, want 0", ordCount, err)
			}
		})
	}
}
