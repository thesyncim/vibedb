package gateway

import (
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Read our staged write on another statement, then roll everything back if a
// STRICT query sees two rows. A successful retry must see neither prior write.
func TestDistributedProcedureInto(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE copy_message(a TEXT,b TEXT,cmd TEXT) LANGUAGE plpgsql AS $$
 DECLARE v INTEGER;
 BEGIN
 EXECUTE 'INSERT INTO messages(id,n) VALUES($1,$2) RETURNING n' INTO STRICT v USING a,22;
 EXECUTE 'SELECT n FROM messages WHERE id=$1' INTO STRICT v USING a;
 INSERT INTO messages(id,n) VALUES (b,v);
 EXECUTE cmd INTO STRICT v;
 END; $$`, "CREATE PROCEDURE", 'I')
	call := func(cmd string) string {
		return fmt.Sprintf("CALL copy_message('%s','%s','%s')", h.leftKey, h.rightKey, cmd)
	}
	for _, test := range []struct{ q, state string }{{"SELECT n FROM messages", "P0003"}, {"SELECT n FROM messages WHERE n=777", "P0002"}} {
		failed := caller.query(t, call(test.q))
		if code := wireErrorSQLState(t, failed); code != test.state {
			t.Fatalf("expected %s got %s: %q", test.state, code, failed['E'])
		}
		if got := wireRows(t, owner.query(t, "SELECT id FROM messages")); len(got) != 0 || h.coord.ActiveTxnCount() != 0 {
			t.Fatalf("rollback: %v", got)
		}
	}
	procedureTestExec(t, caller, call("SELECT n FROM messages LIMIT 1"), "CALL", 'I')
	if got := wireRows(t, owner.query(t, "SELECT n FROM messages ORDER BY id")); len(got) != 2 || got[0][0] != "22" || got[1][0] != "22" {
		t.Fatalf("commit: %v", got)
	}
}
func TestLiveRF3ProcedureInto(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	ok(`CREATE PROCEDURE copy_item(cmd TEXT) LANGUAGE plpgsql AS $$
 DECLARE k TEXT; v INTEGER;
 BEGIN
 EXECUTE cmd INTO STRICT k,v USING 'a';
 INSERT INTO orders(id,qty) VALUES (k,v);
 END; $$`)
	ok(`CREATE PROCEDURE copy_static_item(k TEXT) LANGUAGE plpgsql AS $$
 DECLARE v INTEGER;
 BEGIN
 INSERT INTO items(id,qty) VALUES(k,9) RETURNING qty INTO STRICT v;
 END; $$`)
	ok("CREATE ROLE item_writer")
	ok("GRANT INSERT ON items TO item_writer")
	ok("GRANT INSERT ON orders TO item_writer")
	ok("SET ROLE item_writer")
	const insert = "CALL copy_item('INSERT INTO items(id,qty) VALUES($1,9) RETURNING id,qty')"
	const read = "CALL copy_item('SELECT id,qty FROM items WHERE id=$1')"
	for _, text := range []string{insert, read, "CALL copy_static_item('denied')"} {
		if fields := sqlDiagnosticErrorFields(t, q(text)); fields['C'] != "42501" {
			t.Fatalf("%s expected permission denied, got %v", text, fields)
		}
	}
	ok("RESET ROLE")
	ok("GRANT SELECT ON items TO item_writer")
	ok("SET ROLE item_writer")
	ok(insert)
	ok("RESET ROLE")
	ok("DELETE FROM orders WHERE id='a'")
	ok("SET ROLE item_writer")
	ok(read)
	ok("RESET ROLE")
	if rows := wireRows(t, q("SELECT id,qty FROM orders")); len(rows) != 1 || rows[0][0] != `"a"` || rows[0][1] != "9" {
		t.Fatalf("orders: %v", rows)
	}
}
func BenchmarkDistributedProcedureIntoRollback(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	s, err := procedureTestBackend(executor, coord, &procedureTestStore{}).NewSession(ctx, pgwire.SessionIdentity{User: "alice", Database: "app"})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	for _, ddl := range []string{
		`CREATE PROCEDURE fetch_item(k TEXT,v INTEGER) LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; got INTEGER;
 BEGIN INSERT INTO messages(id,n) VALUES(k,v); OPEN c FOR SELECT n FROM messages WHERE id=$1; FETCH c INTO got; CLOSE c; ASSERT got=v; END; $$`,
		`CREATE PROCEDURE post_item(k TEXT,v INTEGER) LANGUAGE plpgsql AS $$
 DECLARE got INTEGER;
 BEGIN EXECUTE 'INSERT INTO messages(id,n) VALUES($1,$2) RETURNING n' INTO STRICT got USING k,v; END; $$`,
		`CREATE PROCEDURE read_item(k TEXT,v INTEGER) LANGUAGE plpgsql AS $$
 DECLARE got INTEGER;
 BEGIN INSERT INTO messages(id,n) VALUES(k,v); EXECUTE 'SELECT n FROM messages WHERE id=$1' INTO STRICT got USING k; END; $$`,
	} {
		create, err := s.Prepare(ctx, ddl)
		if err != nil {
			b.Fatal(err)
		}
		if _, err = create.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
		if err = create.Close(); err != nil {
			b.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, sql string }{{"returning", "CALL post_item(?,?)"}, {"select", "CALL read_item(?,?)"}, {"cursor", "CALL fetch_item(?,?)"}} {
		b.Run(tc.name, func(b *testing.B) {
			st, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer st.Close()
			args := []any{"key", int64(42)}
			b.ReportAllocs()
			for b.Loop() {
				if err = s.Begin(ctx, driver.TxOptions{}); err != nil {
					b.Fatal(err)
				}
				if _, err = st.Exec(ctx, args); err != nil {
					b.Fatal(err)
				}
				if err = s.Rollback(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
