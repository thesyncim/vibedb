package gateway

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// The source and audit tables use disjoint replica groups. Only successful
// mutations belong to the transition table, including their BEFORE rewrites.
func TestLiveRF3PGWireTransitionTriggers(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY, qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY, qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	fail := func(text, state string) {
		t.Helper()
		if f := sqlDiagnosticErrorFields(t, q(text)); f['C'] != state {
			t.Fatalf("%s got %q want %s", text, f, state)
		}
	}
	scalar := func(text, want string) {
		t.Helper()
		frames := q(text)
		wireRequireOK(t, frames, 'I')
		rows := wireRows(t, frames)
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != want {
			t.Fatalf("%s got %v want %s", text, rows, want)
		}
	}
	ok(`CREATE FUNCTION audit_batch() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO orders(id,qty) SELECT id,qty FROM changed; RETURN NULL; END; $$`)
	ok(`CREATE FUNCTION adjust() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN NEW.qty := NEW.qty + 1; RETURN NEW; END; $$`)
	ok("CREATE TRIGGER adjust_qty BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION adjust()")
	ok("CREATE TRIGGER audit_added AFTER INSERT ON items REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION audit_batch()")
	ok("CREATE TRIGGER audit_updated AFTER UPDATE ON items REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION audit_batch()")
	ok("CREATE TRIGGER audit_removed AFTER DELETE ON items REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION audit_batch()")
	ok("INSERT INTO items(id,qty) VALUES ('a',2),('b',3)")
	scalar("SELECT count(*) FROM orders", "2")
	scalar("SELECT qty FROM orders WHERE id='a'", "3")
	ok("DELETE FROM orders WHERE id='a'")
	fail("DELETE FROM items WHERE qty > 0", "23505")
	scalar("SELECT count(*) FROM items", "2")
	scalar("SELECT count(*) FROM orders", "1")
	ok("DELETE FROM orders WHERE id='b'")
	ok("UPDATE items SET qty=7 WHERE id='b'")
	scalar("SELECT qty FROM orders WHERE id='b'", "4")
	ok("DELETE FROM orders WHERE id='b'")
	ok("CREATE ROLE source_writer")
	ok("GRANT DELETE, SELECT ON items TO source_writer")
	ok("SET ROLE source_writer")
	fail("DELETE FROM items WHERE id='missing'", "42501")
	fail("DELETE FROM items WHERE id='a'", "42501")
	ok("RESET ROLE")
	scalar("SELECT count(*) FROM items", "2")
	c.restartFromDisk()
	sess = openSQLDiagnosticWireSession(t, c.server)
	ok("DELETE FROM items WHERE id='missing'")
	scalar("SELECT count(*) FROM orders", "0")
	ok("DELETE FROM items WHERE qty > 0")
	scalar("SELECT count(*) FROM orders", "2")
	scalar("SELECT qty FROM orders WHERE id='b'", "7")
}

// Two streamed images into an in-memory participant, excluding the source
// DML, privilege preflight, network and WAL.
func BenchmarkGatewayTransitionTriggerProjection(b *testing.B) {
	benchmarkGatewayTransition(b, "INSERT ON items REFERENCING NEW TABLE AS changed", "INSERT INTO messages(id,n) SELECT id,qty FROM changed")
}
func BenchmarkGatewayTransitionTriggerAggregate(b *testing.B) {
	benchmarkGatewayTransition(b, "INSERT ON items REFERENCING NEW TABLE AS changed", "INSERT INTO messages(id,n) SELECT count(*),sum(qty) FROM changed")
}
func BenchmarkGatewayTransitionTriggerJoin(b *testing.B) {
	benchmarkGatewayTransition(b, "UPDATE ON items REFERENCING OLD TABLE AS gone NEW TABLE AS added", "INSERT INTO messages(id,n) SELECT o.id,a.qty FROM gone o JOIN added a ON o.id=a.id")
}
func benchmarkGatewayTransition(b *testing.B, binding, body string) {
	executor, _ := newSQLRF3TestExecutor(b)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	stmt, err := sqlast.ParseStatement("CREATE TRIGGER audit_added AFTER " + binding + " FOR EACH STATEMENT EXECUTE FUNCTION audit_batch()")
	if err != nil {
		b.Fatal(err)
	}
	fn, err := sqlfunc.CompileTrigger("BEGIN " + body + "; RETURN NULL; END;")
	if err != nil {
		b.Fatal(err)
	}
	tr, err := driver.BindRowTrigger(stmt.CreateTrigger, fn, "/id", []string{"/id"}, false)
	if err != nil {
		b.Fatal(err)
	}
	name, predicate, err := driver.ReplicatedTriggerCheck(tr)
	if err != nil {
		b.Fatal(err)
	}
	constraints, err := driver.CompileClusterTableConstraints("CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER, CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + predicate + "))")
	if err != nil {
		b.Fatal(err)
	}
	docs := [...][]byte{[]byte(`{"id":"a","qty":42}`), []byte(`{"id":"b","qty":43}`)}
	oldDocs := [...][]byte{[]byte(`{"id":"a","qty":1}`), []byte(`{"id":"b","qty":2}`)}
	event := stmt.CreateTrigger.Events
	aggregate := constraints.HasTransitionAggregates(event)
	snap := executor.catalog.Current()
	var workspace DistributedTxWorkspace
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		session, err := executor.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &workspace)
		if err != nil {
			b.Fatal(err)
		}
		var state *driver.TransitionAggregates
		if aggregate {
			state = borrowTransitionAggregates()
		}
		for i, doc := range docs {
			var old []byte
			if event == sqlast.TriggerUpdate {
				old = oldDocs[i]
			}
			if err := session.observeAfterTriggerImages(ctx, snap, constraints, doc, old, event, state); err != nil {
				b.Fatal(err)
			}
		}
		if err := session.runStatementTriggers(ctx, snap, constraints, event, true, state); err != nil {
			b.Fatal(err)
		}
		if state != nil {
			releaseTransitionAggregates(state)
		}
		if session.IsClean() {
			b.Fatal("no audit staged")
		}
		if err = session.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func TestLiveRF3PGWireTransitionAggregateJoin(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)", "CREATE TABLE orders(id INTEGER PRIMARY KEY, previous INTEGER, qty INTEGER, min_qty INTEGER, max_qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	scalar := func(text, want string) {
		t.Helper()
		frames := q(text)
		wireRequireOK(t, frames, 'I')
		rows := wireRows(t, frames)
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != want {
			t.Fatalf("%s got %v want %s", text, rows, want)
		}
	}
	ok(`CREATE FUNCTION audit_totals() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO orders(id,qty,min_qty,max_qty) SELECT count(*),sum(qty),min(qty),max(qty) FROM changed; RETURN NULL; END; $$`)
	ok("CREATE TRIGGER audit_added AFTER INSERT ON items REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION audit_totals()")
	ok(`CREATE FUNCTION audit_join() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO orders(id,previous,qty) SELECT o.id,o.qty,a.qty FROM gone o JOIN added a ON o.id=a.id; RETURN NULL; END; $$`)
	ok("CREATE TRIGGER audit_updated AFTER UPDATE ON items REFERENCING OLD TABLE AS gone NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION audit_join()")
	ok("INSERT INTO items(id,qty) VALUES (10,2),(11,5)")
	scalar("SELECT qty FROM orders WHERE id=2", "7")
	scalar("SELECT min_qty FROM orders WHERE id=2", "2")
	scalar("SELECT max_qty FROM orders WHERE id=2", "5")
	if f := sqlDiagnosticErrorFields(t, q("INSERT INTO items(id,qty) VALUES (12,3),(13,9)")); f['C'] != "23505" {
		t.Fatalf("expected duplicate on aggregate insert, got %q", f)
	}
	scalar("SELECT count(*) FROM items", "2")
	c.restartFromDisk()
	sess = openSQLDiagnosticWireSession(t, c.server)
	ok("UPDATE items SET qty=8 WHERE qty>0")
	scalar("SELECT previous FROM orders WHERE id=10", "2")
	scalar("SELECT previous FROM orders WHERE id=11", "5")
	scalar("SELECT qty FROM orders WHERE id=11", "8")
	ok("CREATE TRIGGER audit_deleted AFTER DELETE ON items REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION audit_totals()")
	ok("DELETE FROM items WHERE id=99")
	scalar("SELECT count(*) FROM orders WHERE id=0 AND qty IS NULL", "1")
}
