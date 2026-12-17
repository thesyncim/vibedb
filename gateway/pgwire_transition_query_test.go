package gateway

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

const (
	transitionQuerySource = "CREATE TABLE items(id INTEGER PRIMARY KEY, bucket INTEGER, qty INTEGER"
	transitionQueryTarget = "CREATE TABLE orders(id INTEGER PRIMARY KEY, n INTEGER, total INTEGER)"
	transitionQueryInsert = "INSERT ON items REFERENCING NEW TABLE AS added"
	transitionQueryUpdate = "UPDATE ON items REFERENCING OLD TABLE AS gone NEW TABLE AS added"
)

var transitionQueryActions = [...]struct{ name, binding, body string }{
	{"bucket_totals", transitionQueryInsert, `BEGIN
	INSERT INTO orders(id,n,total)
	SELECT bucket, COUNT(*), SUM(qty) FROM added GROUP BY bucket HAVING COUNT(*) > 1;
	RETURN NULL; END;`},
	{"full_totals", transitionQueryUpdate, `BEGIN
	INSERT INTO orders(id,n,total)
	SELECT COUNT(*), COUNT(o.id), COUNT(a.id) FROM gone o FULL JOIN added a
	ON o.id=a.id AND o.qty<a.qty;
	RETURN NULL; END;`},
	{"right_totals", transitionQueryUpdate, `BEGIN
	INSERT INTO orders(id,n,total)
	SELECT SUM(a.qty), COUNT(o.id), COUNT(*) FROM gone o RIGHT JOIN added a
	ON o.id=a.id AND o.qty<a.qty;
	RETURN NULL; END;`},
	{"z_joined_totals", transitionQueryUpdate, `BEGIN
	INSERT INTO orders(id,n,total)
	SELECT o.id, COUNT(a.qty), SUM(a.qty) FROM gone o LEFT JOIN added a
	ON o.bucket=a.bucket AND o.qty<a.qty GROUP BY o.id HAVING COUNT(a.qty)<3;
	RETURN NULL; END;`},
}

func transitionQueryDDL(name, binding string) string {
	return "CREATE TRIGGER " + name + " AFTER " + binding + " FOR EACH STATEMENT EXECUTE FUNCTION " + name + "()"
}

// Run the physical constraint codec and transaction coordinator against
// in-memory participants so the checks also run without a Raft fixture.
func TestGatewayTransitionQuery(t *testing.T) {
	source := transitionQuerySource
	for _, action := range transitionQueryActions {
		stmt, err := sqlast.ParseStatement(transitionQueryDDL(action.name, action.binding))
		if err != nil {
			t.Fatal(err)
		}
		fn, err := sqlfunc.CompileTrigger(action.body)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := driver.BindRowTrigger(stmt.CreateTrigger, fn, "/id", []string{"/id"}, false)
		if err != nil {
			t.Fatal(err)
		}
		name, check, err := driver.ReplicatedTriggerCheck(tr)
		if err != nil {
			t.Fatal(err)
		}
		source += ", CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + check + ")"
	}
	exec, _ := buildFKTestSnapshot(t, []struct{ name, ddl string }{
		{"items", source + ")"},
		{"orders", transitionQueryTarget},
	}, false)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	auth := serviceauthz.Authority{Generation: 1}
	auth.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: exec, DistributedTxn: coord, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return auth, nil },
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	sess := openSQLDiagnosticWireSession(t, server)
	checkTransitionQuery(t, func(text string) map[byte][][]byte { return sess.query(t, text) }, nil)
}

func TestLiveRF3PGWireTransitionQuery(t *testing.T) {
	c := newLiveRF3AlterCluster(t, transitionQuerySource+")", transitionQueryTarget)
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	for _, action := range transitionQueryActions {
		wireRequireOK(t, q("CREATE FUNCTION "+action.name+"() RETURNS trigger LANGUAGE plpgsql AS $$ "+action.body+" $$"), 'I')
		wireRequireOK(t, q(transitionQueryDDL(action.name, action.binding)), 'I')
	}
	checkTransitionQuery(t, q, func() {
		c.restartFromDisk()
		sess = openSQLDiagnosticWireSession(t, c.server)
	})
}

func checkTransitionQuery(t *testing.T, q func(string) map[byte][][]byte, restart func()) {
	t.Helper()
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	want := func(text, value string) {
		t.Helper()
		frames := q(text)
		wireRequireOK(t, frames, 'I')
		rows := wireRows(t, frames)
		if value == "" && len(rows) == 0 {
			return
		}
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != value {
			t.Fatalf("%s got %v want %q", text, rows, value)
		}
	}
	ok("INSERT INTO items(id,bucket,qty) VALUES (1,10,3),(2,10,9),(3,10,2),(4,20,4),(5,NULL,2)")
	want("SELECT n FROM orders WHERE id=10", "3")
	want("SELECT total FROM orders WHERE id=10", "14")
	want("SELECT n FROM orders WHERE id=20", "")
	if restart != nil {
		restart()
	}
	// A conflict in the aggregate destination must undo all source updates
	// and any groups that the coordinator already staged.
	ok("INSERT INTO orders(id,n,total) VALUES(4,99,42)")
	const update = "UPDATE items SET qty=8 WHERE id>0"
	if f := sqlDiagnosticErrorFields(t, q(update)); f['C'] != "23505" {
		t.Fatalf("expected duplicate key on joined aggregate, got %q", f)
	}
	want("SELECT qty FROM items WHERE id=2", "9")
	want("SELECT n FROM orders WHERE id=2", "")
	want("SELECT n FROM orders WHERE id=4", "99")
	want("SELECT n FROM orders WHERE id=6", "")
	want("SELECT n FROM orders WHERE id=40", "")
	ok("DELETE FROM orders WHERE id=4")
	ok(update)
	// IDs 1 and 3 matched three NEW rows each and HAVING filtered them.
	// ID 2 failed the inequality and ID 5 has a NULL join key. LEFT JOIN
	// retains both, with no non-null matches and a NULL sum.
	want("SELECT n FROM orders WHERE id=1", "")
	want("SELECT n FROM orders WHERE id=3", "")
	want("SELECT n FROM orders WHERE id=2", "0")
	want("SELECT n FROM orders WHERE id=5", "0")
	want("SELECT total FROM orders WHERE id=2", "<NULL>")
	want("SELECT n FROM orders WHERE id=4", "1")
	want("SELECT total FROM orders WHERE id=4", "8")
	// Four matching IDs plus the two unmatched images of ID 2 make
	// six rows for FULL JOIN. RIGHT JOIN retains just one of the two.
	want("SELECT n FROM orders WHERE id=6", "5")
	want("SELECT total FROM orders WHERE id=6", "5")
	want("SELECT n FROM orders WHERE id=40", "4")
	want("SELECT total FROM orders WHERE id=40", "5")
}

func BenchmarkGatewayTransitionTriggerOuterJoin(b *testing.B) {
	benchmarkGatewayTransition(b, transitionQueryUpdate, "INSERT INTO messages(id,n) SELECT o.id,a.qty FROM gone o LEFT JOIN added a ON o.id=a.id AND o.qty<a.qty")
}
func BenchmarkGatewayTransitionTriggerJoinedAggregate(b *testing.B) {
	benchmarkGatewayTransition(b, transitionQueryUpdate, "INSERT INTO messages(id,n) SELECT o.id,SUM(a.qty) FROM gone o LEFT JOIN added a ON o.id=a.id AND o.qty<a.qty GROUP BY o.id HAVING COUNT(a.qty)>0")
}
func BenchmarkGatewayTransitionTriggerHaving(b *testing.B) {
	benchmarkGatewayTransition(b, transitionQueryInsert, "INSERT INTO messages(id,n) SELECT id,SUM(qty) FROM added GROUP BY id HAVING SUM(qty)>42")
}
