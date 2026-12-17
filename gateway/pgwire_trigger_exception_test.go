package gateway

import (
	"testing"
	"time"
)

func TestLiveRF3PGWireTriggerException(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	ok(`CREATE FUNCTION audit_change() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 BEGIN
  INSERT INTO orders(id,qty) VALUES (NEW.id,1);
  INSERT INTO orders(id,qty) VALUES ('zero',2);
 EXCEPTION WHEN unique_violation THEN
  INSERT INTO orders(id,qty) VALUES (NEW.id,3);
 END;
 RETURN NULL;
 END; $$`)
	ok("CREATE TRIGGER record_change AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit_change()")
	ok("INSERT INTO orders(id,qty) VALUES ('zero',0)")
	ok("INSERT INTO items(id,qty) VALUES ('a',1),('b',2)")
	if fields := sqlDiagnosticErrorFields(t, q("INSERT INTO items(id,qty) VALUES ('c',3),('zero',0)")); fields['C'] != "23505" {
		t.Fatalf("expected duplicate key: %v", fields)
	}
	for text, want := range map[string]string{"SELECT count(*) FROM items": "2", "SELECT count(*) FROM orders": "3", "SELECT qty FROM orders WHERE id='a'": "3", "SELECT qty FROM orders WHERE id='b'": "3"} {
		frames := q(text)
		wireRequireOK(t, frames, 'I')
		if rows := wireRows(t, frames); len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != want {
			t.Fatalf("%s rows=%v want %s", text, rows, want)
		}
	}
}
