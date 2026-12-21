package gateway

import (
	"testing"
	"time"
)

// Cluster MERGE fires its target's triggers as PostgreSQL 16 does: BEFORE
// row triggers rewrite inserted and updated rows, AFTER row triggers see
// each written row, every action type's statement triggers fire once and
// read their own transition rows, even when no source row reaches them.
func TestLiveRF3ClusterMergeFiresTriggers(t *testing.T) {
	c := newLiveRF3AlterCluster(t,
		"CREATE TABLE items(id TEXT PRIMARY KEY, qty INTEGER)",
		"CREATE TABLE orders(id TEXT PRIMARY KEY, qty INTEGER)",
	)
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	// The harness returns text columns as JSON strings.
	rows := func(text, want string) {
		t.Helper()
		frames := q(text)
		wireRequireOK(t, frames, 'I')
		got := ""
		for i, row := range wireRows(t, frames) {
			if i > 0 {
				got += ","
			}
			for j, v := range row {
				if j > 0 {
					got += " "
				}
				got += v
			}
		}
		if got != want {
			t.Fatalf("%s got %q want %q", text, got, want)
		}
	}
	ok("INSERT INTO items(id,qty) VALUES ('a',1),('b',2),('c',3)")
	for _, fn := range []string{
		`CREATE FUNCTION adjust() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.qty := NEW.qty + 1; RETURN NEW; END; $$`,
		`CREATE FUNCTION ins_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO orders(id,qty) VALUES (NEW.id,NEW.qty); RETURN NULL; END; $$`,
		`CREATE FUNCTION upd_batch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO orders(id,qty) SELECT id,qty FROM changed; RETURN NULL; END; $$`,
		`CREATE FUNCTION del_batch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO orders(id,qty) SELECT id,qty FROM changed; RETURN NULL; END; $$`,
		`CREATE FUNCTION bi() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO orders(id,qty) VALUES ('before_insert',1); RETURN NULL; END; $$`,
		`CREATE FUNCTION ai() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO orders(id,qty) VALUES ('after_insert',2); RETURN NULL; END; $$`,
		"CREATE TRIGGER adjust_qty BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION adjust()",
		"CREATE TRIGGER ins_row AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION ins_row()",
		"CREATE TRIGGER upd_batch AFTER UPDATE ON items REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION upd_batch()",
		"CREATE TRIGGER del_batch AFTER DELETE ON items REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION del_batch()",
		"CREATE TRIGGER bi BEFORE INSERT ON items FOR EACH STATEMENT EXECUTE FUNCTION bi()",
		"CREATE TRIGGER ai AFTER INSERT ON items FOR EACH STATEMENT EXECUTE FUNCTION ai()",
	} {
		ok(fn)
	}
	merge := "MERGE INTO items USING (VALUES ('a',10),('b',20),('d',40)) AS s(id,qty) ON items.id = s.id WHEN MATCHED AND s.id = 'a' THEN DELETE WHEN MATCHED THEN UPDATE SET qty = s.qty WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.qty)"
	ok(merge)
	rows("SELECT id, qty FROM items ORDER BY id", "\"b\" 21,\"c\" 3,\"d\" 41")
	// Each written row lands in orders once: d from the AFTER INSERT row
	// trigger, b and a from the UPDATE and DELETE transition tables, and one
	// row from each INSERT statement trigger.
	rows("SELECT id, qty FROM orders ORDER BY id", "\"a\" 1,\"after_insert\" 2,\"b\" 21,\"before_insert\" 1,\"d\" 41")
	// A failing trigger undoes the whole MERGE; statement triggers of a
	// MERGE that reaches no row still fire once.
	ok("DELETE FROM orders WHERE id <> 'before_insert'")
	if fields := sqlDiagnosticErrorFields(t, q(merge)); fields['C'] != "23505" {
		t.Fatalf("repeated MERGE got %q, want 23505 from the BEFORE statement trigger", fields)
	}
	rows("SELECT id, qty FROM items ORDER BY id", "\"b\" 21,\"c\" 3,\"d\" 41")
	ok("DELETE FROM orders")
	ok("MERGE INTO items USING (SELECT 'x' AS id, 0 AS qty WHERE FALSE) AS s ON items.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.qty)")
	rows("SELECT id, qty FROM orders ORDER BY id", "\"after_insert\" 2,\"before_insert\" 1")
	inTx := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'T') }
	inTx("BEGIN")
	inTx("DELETE FROM orders")
	inTx("MERGE INTO items USING (VALUES ('c',30)) AS s(id,qty) ON items.id = s.id WHEN MATCHED THEN UPDATE SET qty = s.qty")
	ok("COMMIT")
	rows("SELECT id, qty FROM items ORDER BY id", "\"b\" 21,\"c\" 31,\"d\" 41")
	rows("SELECT id, qty FROM orders ORDER BY id", "\"c\" 31")
}
