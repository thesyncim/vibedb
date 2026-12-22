package gateway

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Each hook writes a fixed key. Duplicate firing on a multi-row operation
// fails, while missing a zero-row operation leaves a detectable gap.
func TestLiveRF3PGWireStatementTriggers(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	count := func(table, want string) {
		t.Helper()
		frames := q("SELECT count(*) FROM " + table)
		wireRequireOK(t, frames, 'I')
		rows := wireRows(t, frames)
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != want {
			t.Fatalf("%s count=%v want %s", table, rows, want)
		}
	}
	fail := func(text, state string) {
		t.Helper()
		if fields := sqlDiagnosticErrorFields(t, q(text)); fields['C'] != state {
			t.Fatalf("%s got %q want %s", text, fields, state)
		}
	}
	ok(`CREATE FUNCTION audit_start() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO orders(id,qty) VALUES ('start',1); RETURN NULL; END; $$`)
	ok(`CREATE FUNCTION audit_end() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO orders(id,qty) VALUES ('end',2); RETURN NULL; END; $$`)
	ok(`CREATE TRIGGER mark_start BEFORE INSERT OR UPDATE OR DELETE ON items FOR EACH STATEMENT EXECUTE FUNCTION audit_start()`)
	ok(`CREATE TRIGGER mark_end AFTER INSERT OR UPDATE OR DELETE ON items FOR EACH STATEMENT EXECUTE FUNCTION audit_end()`)
	ok("INSERT INTO items(id,qty) VALUES ('a',1),('b',2)")
	count("items", "2")
	count("orders", "2")
	ok("DELETE FROM orders WHERE id='start'")
	// A failed AFTER must undo the BEFORE insert and both source deletes.
	fail("DELETE FROM items WHERE qty > 0", "23505")
	count("items", "2")
	count("orders", "1")
	ok("DELETE FROM orders WHERE id='end'")
	ok("UPDATE items SET qty=3 WHERE id='missing'")
	count("orders", "2")
	ok("DELETE FROM orders WHERE qty > 0")
	c.restartFromDisk()
	sess = openSQLDiagnosticWireSession(t, c.server)
	ok("DELETE FROM items WHERE id='missing'")
	count("orders", "2")
	ok("DELETE FROM orders WHERE qty > 0")
	ok("CREATE ROLE item_writer")
	ok("GRANT INSERT ON items TO item_writer")
	ok("SET ROLE item_writer")
	fail("INSERT INTO items(id,qty) VALUES ('c',3)", "42501")
	ok("RESET ROLE")
	count("items", "2")
	count("orders", "0")
}

// Measure a constant AFTER statement insert in the same interactive
// transaction and rollback fixture as the row audit benchmark.
func BenchmarkGatewayStatementTriggerAuditRollback(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	name, predicate, err := driver.ReplicatedTriggerCheck(driver.TriggerInfo{Name: "audit", Function: "audit_fn", After: true, Statement: true, Events: uint8(sqlast.TriggerInsert), Body: "BEGIN INSERT INTO messages(id,n) VALUES ('key',42); RETURN NULL; END;"})
	if err != nil {
		b.Fatal(err)
	}
	c, err := driver.CompileClusterTableConstraints("CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER, CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + predicate + "))")
	if err != nil {
		b.Fatal(err)
	}
	snap := executor.catalog.Current()
	var workspace DistributedTxWorkspace
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		session, err := executor.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &workspace)
		if err != nil {
			b.Fatal(err)
		}
		if err := session.runStatementTriggers(ctx, snap, c, sqlast.TriggerInsert, true, nil); err != nil {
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
