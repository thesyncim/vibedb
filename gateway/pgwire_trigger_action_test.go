package gateway

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// The two tables live on disjoint Raft groups. A duplicate in the audit
// table must roll back both the source row and any earlier audit insert.
func TestLiveRF3PGWireTriggerActions(t *testing.T) {
	c := newLiveRF3AlterCluster(t, `CREATE TABLE items (id TEXT PRIMARY KEY, qty INTEGER)`, `CREATE TABLE orders (id TEXT PRIMARY KEY, qty INTEGER)`)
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
			t.Fatalf("%s: got %v, want %q", text, rows, want)
		}
	}
	ok(`CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN NEW.qty := NEW.qty + 1; RETURN NEW; END; $$`)
	ok(`CREATE FUNCTION audit_qty() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO orders (id,qty) VALUES (NEW.id,NEW.qty); RETURN NULL; END; $$`)
	ok(`CREATE TRIGGER increase BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION bump()`)
	ok(`CREATE TRIGGER copy_qty AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit_qty()`)
	row("INSERT INTO items (id,qty) VALUES ('a',2) RETURNING qty", "3")
	row("SELECT qty FROM orders WHERE id='a'", "3")
	row("UPDATE items SET qty=8 WHERE id='a' RETURNING qty", "9")
	row("SELECT qty FROM orders WHERE id='a'", "3")
	ok("INSERT INTO orders (id,qty) VALUES ('dupe',5)")
	if f := sqlDiagnosticErrorFields(t, query("INSERT INTO items (id,qty) VALUES ('b',3),('dupe',4)")); f['C'] != "23505" {
		t.Fatalf("expected audit duplicate, got %q", f)
	}
	row("SELECT qty FROM items WHERE id='b'", "")
	row("SELECT qty FROM items WHERE id='dupe'", "")
	row("SELECT qty FROM orders WHERE id='b'", "")
	row("SELECT qty FROM orders WHERE id='dupe'", "5")
	c.restartFromDisk()
	sess = openSQLDiagnosticWireSession(t, c.server)
	row("INSERT INTO items (id,qty) VALUES ('c',11) RETURNING qty", "12")
	row("SELECT qty FROM orders WHERE id='c'", "12")
	ok("CREATE PROCEDURE post_row(k TEXT) LANGUAGE SQL AS $$ INSERT INTO items(id,qty) VALUES ($1,1) $$")
	ok("CREATE ROLE source_writer")
	ok("GRANT INSERT ON items TO source_writer")
	ok("SET ROLE source_writer")
	for _, q := range []string{"INSERT INTO items (id,qty) VALUES ('denied',1)", "CALL post_row('denied')"} {
		if f := sqlDiagnosticErrorFields(t, query(q)); f['C'] != "42501" || !strings.Contains(f['M'], "orders") {
			t.Fatalf("%s: expected orders privilege rejection, got %q", q, f)
		}
	}
	ok("RESET ROLE")
	row("SELECT qty FROM items WHERE id='denied'", "")
	row("SELECT qty FROM orders WHERE id='denied'", "")
	ok("GRANT INSERT ON orders TO source_writer")
	ok("SET ROLE source_writer")
	ok("CALL post_row('allowed')")
	ok("RESET ROLE")
	row("SELECT qty FROM orders WHERE id='allowed'", "2")
}

// Compare an already parsed write with an AFTER action that stages the
// same write. Both use an in-memory participant, begin and roll back.
// Neither case includes the originating row or a network round trip.
func BenchmarkGatewayTriggerAuditRollback(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	c := auditTriggerConstraints(b)
	const sql = "INSERT INTO messages (id,n) VALUES (?,?)"
	stmt, err := sqlast.ParseStatement(sql)
	if err != nil {
		b.Fatal(err)
	}
	snap := executor.catalog.Current()
	doc := []byte(`{"id":"key","qty":42}`)
	args := []any{"key", int64(42)}
	for _, test := range []string{"direct", "trigger", "direct_reused", "trigger_reused"} {
		b.Run(test, func(b *testing.B) {
			ctx := b.Context()
			var workspace DistributedTxWorkspace
			b.ReportAllocs()
			for b.Loop() {
				var session *DistributedTxSession
				var tx DistributedTx
				var err error
				if strings.HasSuffix(test, "_reused") {
					session, err = executor.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &workspace)
				} else {
					tx, err = executor.BeginDistributedTx(ctx, coord, driver.TxOptions{})
					if err == nil {
						session = tx.lock()
					}
				}
				if err != nil {
					b.Fatal(err)
				}
				if strings.HasPrefix(test, "trigger") {
					err = session.afterTriggerRow(ctx, snap, c, doc, sqlast.TriggerInsert)
				} else {
					_, _, err = session.execTriggeredDML(ctx, snap, stmt, sql, args)
				}
				if err != nil {
					b.Fatal(err)
				}
				if session.IsClean() {
					b.Fatal("no write staged")
				}
				if tx.slot != nil {
					tx.slot.mu.Unlock()
					err = tx.Rollback(ctx)
				} else {
					err = session.Rollback(ctx)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func auditTriggerConstraints(t testing.TB) *driver.ClusterTableConstraints {
	t.Helper()
	name, check, err := driver.ReplicatedTriggerCheck(driver.TriggerInfo{Name: "copy_row", Function: "audit_qty", After: true, Body: "BEGIN INSERT INTO messages (id,n) VALUES (NEW.id,NEW.qty); RETURN NULL; END;"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := driver.CompileClusterTableConstraints("CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER, CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + check + "))")
	if err != nil {
		t.Fatal(err)
	}

	return c
}

func TestGatewayTriggerAuditInvokerPrivilege(t *testing.T) {
	invoker := &postgresSession{backend: &PostgreSQLBackend{}, activeRole: "writer"}
	tx := DistributedTxSession{triggerInvoker: invoker}
	err := tx.afterTriggerRow(t.Context(), nil, auditTriggerConstraints(t), []byte(`{"id":"key","qty":42}`), sqlast.TriggerInsert)
	var denied *driver.PermissionDeniedError
	if !errors.As(err, &denied) || !strings.Contains(denied.Detail, "messages") {
		t.Fatalf("expected destination INSERT permission check, got %v", err)
	}
}

func TestTriggerWorkspaceReuse(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	var dst DistributedTxWorkspace
	ctx := t.Context()
	snap := executor.catalog.Current()
	c := auditTriggerConstraints(t)
	begin := func() *DistributedTxSession {
		s, err := executor.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &dst)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := begin()
	if _, err := executor.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &dst); err == nil {
		t.Fatal("overwrote live transaction")
	}
	for _, doc := range []string{`{"id":"one","qty":42}`, `{"id":"two","qty":43}`} {
		if err := s.afterTriggerRow(ctx, snap, c, []byte(doc), sqlast.TriggerInsert); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.afterTriggerRow(ctx, snap, c, []byte(`{"id":"one","qty":44}`), sqlast.TriggerInsert); !errors.Is(err, driver.ErrDuplicatePrimaryKey) {
		t.Fatal("staged key lost", err)
	}
	id := s.Txn().ID()
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	s = begin()
	if !s.IsClean() || s.Txn().ID() == id {
		t.Fatal("stale transaction")
	}
	if err := s.afterTriggerRow(ctx, snap, c, []byte(`{"id":"one","qty":44}`), sqlast.TriggerInsert); err != nil {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}
