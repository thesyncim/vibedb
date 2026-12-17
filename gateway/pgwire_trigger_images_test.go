package gateway

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// An item update writes an audit row, which inserts a marker back into items.
// A failure in the innermost action must unwind both preceding writes.
func TestLiveRF3PGWireTriggerImages(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY, qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY, previous INTEGER, qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	query := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) {
		t.Helper()
		wireRequireOK(t, query(text), 'I')
	}
	row := func(text, want string) {
		t.Helper()
		frames := query(text)
		wireRequireOK(t, frames, 'I')
		rows := wireRows(t, frames)
		if want == "" && len(rows) == 0 {
			return
		}
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != want {
			t.Fatalf("%s got %v want %q", text, rows, want)
		}
	}
	fail := func(text, state string) {
		t.Helper()
		if fields := sqlDiagnosticErrorFields(t, query(text)); fields['C'] != state {
			t.Fatalf("%s got %q want %s", text, fields, state)
		}
	}
	ok("INSERT INTO items(id,qty) VALUES ('a',2),('b',4),('locked',-1)")
	ok(`CREATE FUNCTION audit_change() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.qty > OLD.qty THEN
  INSERT INTO orders(id,previous,qty) VALUES (OLD.id,OLD.qty,NEW.qty);
 ELSIF NEW.qty < OLD.qty THEN
  RAISE EXCEPTION 'quantity decreased';
 END IF;
 RETURN NULL;
 END; $$`)
	ok(`CREATE TRIGGER log_update AFTER UPDATE ON items FOR EACH ROW EXECUTE FUNCTION audit_change()`)
	ok(`CREATE FUNCTION mark_change() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO items(id,qty) VALUES ('marker',NEW.previous); RETURN NULL; END; $$`)
	ok(`CREATE TRIGGER mark_update AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION mark_change()`)
	fail("UPDATE items SET qty=1 WHERE id='a'", "P0001")
	row("SELECT qty FROM items WHERE id='a'", "2")
	ok("UPDATE items SET qty=7 WHERE id='a'")
	row("SELECT previous FROM orders WHERE id='a'", "2")
	row("SELECT qty FROM orders WHERE id='a'", "7")
	row("SELECT qty FROM items WHERE id='marker'", "2")
	fail("UPDATE items SET qty=8 WHERE id='b'", "23505")
	row("SELECT qty FROM items WHERE id='b'", "4")
	row("SELECT qty FROM orders WHERE id='b'", "")
	ok("DROP TRIGGER mark_update ON orders")
	ok(`CREATE FUNCTION prevent_delete() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF OLD.qty < 0 THEN RAISE EXCEPTION 'locked'; END IF; RETURN OLD; END; $$`)
	ok(`CREATE TRIGGER guard_delete BEFORE DELETE ON items FOR EACH ROW EXECUTE FUNCTION prevent_delete()`)
	ok(`CREATE FUNCTION archive_item() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO orders(id,previous,qty) VALUES (OLD.id,OLD.qty,0); RETURN NULL; END; $$`)
	ok(`CREATE TRIGGER archive_delete AFTER DELETE ON items FOR EACH ROW EXECUTE FUNCTION archive_item()`)
	c.restartFromDisk()
	sess = openSQLDiagnosticWireSession(t, c.server)
	fail("DELETE FROM items WHERE id='locked'", "P0001")
	row("SELECT qty FROM items WHERE id='locked'", "-1")
	fail("DELETE FROM items WHERE id='a'", "23505")
	row("SELECT qty FROM items WHERE id='a'", "7")
	row("DELETE FROM items WHERE id='b' RETURNING qty", "4")
	row("SELECT qty FROM items WHERE id='b'", "")
	row("SELECT previous FROM orders WHERE id='b'", "4")
}

// Stage the audit INSERT from a deleted row on a reusable transaction.
// This excludes the source DELETE, storage I/O and network traffic.
func BenchmarkGatewayDeleteTriggerAuditRollback(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	name, predicate, err := driver.ReplicatedTriggerCheck(driver.TriggerInfo{Name: "archive", Function: "archive_fn", After: true, Events: uint8(sqlast.TriggerDelete), Body: "BEGIN INSERT INTO messages(id,n) VALUES (OLD.id,OLD.qty); RETURN NULL; END;"})
	if err != nil {
		b.Fatal(err)
	}
	c, err := driver.CompileClusterTableConstraints("CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER, CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + predicate + "))")
	if err != nil {
		b.Fatal(err)
	}
	snap := executor.catalog.Current()
	old := []byte(`{"id":"key","qty":42}`)
	var workspace DistributedTxWorkspace
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		session, err := executor.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &workspace)
		if err != nil {
			b.Fatal(err)
		}
		if err := session.afterTriggerImages(ctx, snap, c, nil, old, sqlast.TriggerDelete); err != nil {
			b.Fatal(err)
		}
		if session.IsClean() {
			b.Fatal("no audit staged")
		}
		if err = session.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
