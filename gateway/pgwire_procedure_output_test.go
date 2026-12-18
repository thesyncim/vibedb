package gateway

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestDistributedProcedureOutput(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE post_output(k TEXT, INOUT amount INTEGER, OUT copied INTEGER, OUT missing INTEGER) LANGUAGE plpgsql AS $$
 BEGIN
 amount := amount + 1;
 INSERT INTO messages(id,n) VALUES(k,amount) RETURNING n INTO STRICT copied;
 END; $$`, "CREATE PROCEDURE", 'I')
	call := fmt.Sprintf("CALL post_output('%s',41,NULL,NULL)", h.leftKey)
	reply := caller.query(t, call)
	wireRequireOK(t, reply, 'I')
	if rows := wireRows(t, reply); len(rows) != 1 || !slices.Equal(rows[0], []string{"42", "42", "<NULL>"}) || len(reply['T']) != 1 || len(reply['C']) != 1 || string(reply['C'][0]) != "CALL\x00" {
		t.Fatalf("invalid CALL output: %v %q", rows, reply)
	}
	if rows := wireRows(t, owner.query(t, "SELECT n FROM messages")); len(rows) != 1 || rows[0][0] != "42" {
		t.Fatalf("committed rows: %v", rows)
	}
	if failed := caller.query(t, call); len(failed['E']) != 1 || len(failed['D']) != 0 || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("failed CALL leaked result or transaction: %q", failed)
	}
}

func TestLiveRF3ProcedureOutput(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	wireRequireOK(t, q(`CREATE PROCEDURE store_item(k TEXT, INOUT amount INTEGER, OUT copied INTEGER) LANGUAGE plpgsql AS $$
 BEGIN
 amount := amount + 1;
 INSERT INTO items(id,qty) VALUES(k,amount) RETURNING qty INTO STRICT copied;
 END; $$`), 'I')
	if rows := wireRows(t, q("CALL store_item('a',41,NULL)")); len(rows) != 1 || !slices.Equal(rows[0], []string{"42", "42"}) {
		t.Fatalf("CALL rows: %v", rows)
	}
	wireRequireOK(t, q("INSERT INTO items(id,qty) VALUES ('b',6),('c',1)"), 'I')
	wireRequireOK(t, q(`CREATE PROCEDURE total_items(INOUT n INTEGER, OUT first_qty INTEGER) LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; item RECORD;
 BEGIN
 OPEN c FOR SELECT qty FROM items ORDER BY qty DESC;
 LOOP
   FETCH c INTO item;
   EXIT WHEN NOT FOUND;
   IF first_qty IS NULL THEN first_qty := item.qty; END IF;
   n := n + item.qty;
 END LOOP;
 CLOSE c;
 END; $$`), 'I')
	reply := q("CALL total_items(1,NULL)")
	wireRequireOK(t, reply, 'I')
	if rows := wireRows(t, reply); len(rows) != 1 || !slices.Equal(rows[0], []string{"50", "42"}) {
		t.Fatalf("cursor summary %v", rows)
	}

}

func prepareOutputSession(t testing.TB) pgwire.BackendSession {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := procedureTestBackend(executor, coord, &procedureTestStore{}).NewSession(t.Context(), pgwire.SessionIdentity{User: "alice", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func outputStatement(t testing.TB, s pgwire.BackendSession, ddl, call string) pgwire.BackendStatement {
	t.Helper()
	create, err := s.Prepare(t.Context(), ddl)
	if err != nil {
		t.Fatal(err)
	}
	defer create.Close()
	if _, err = create.Exec(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	st, err := s.Prepare(t.Context(), call)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

const outputEchoDDL = `CREATE PROCEDURE echo_result(INOUT payload TEXT, OUT next_value INTEGER) LANGUAGE plpgsql AS $$
 BEGIN next_value := 42; END; $$`

func TestDistributedProcedureOutputLifetime(t *testing.T) {
	s := prepareOutputSession(t)
	st := outputStatement(t, s, outputEchoDDL, "CALL echo_result(?,NULL)")
	if !st.ReturnsRows() || !slices.Equal(st.Columns(), []string{"payload", "next_value"}) || len(st.AppendSchema(nil)) != 2 {
		t.Fatalf("CALL metadata: %v", st.Columns())
	}
	ctx := t.Context()
	var a, b pgwire.BackendRows
	defer a.Close()
	defer b.Close()
	if err := st.QueryInto(ctx, []any{"first"}, &a); err != nil {
		t.Fatal(err)
	}
	if err := st.QueryInto(ctx, []any{"second"}, &a); !errors.Is(err, driver.ErrCursorOpen) {
		t.Fatalf("expected cursor open: %v", err)
	}
	if err := st.QueryInto(ctx, []any{"second"}, &b); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if !a.Next() || !b.Next() || string(a.Cell(0).JSON()) != `"first"` || string(b.Cell(0).JSON()) != `"second"` {
		t.Fatalf("overlapping results: %q %q", a.Cell(0).JSON(), b.Cell(0).JSON())
	}
}

func TestDistributedProcedureOutputBudgetRollback(t *testing.T) {
	s := prepareOutputSession(t)
	st := outputStatement(t, s, `CREATE PROCEDURE put_value(k TEXT, OUT saved INTEGER) LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO messages(id,n) VALUES(k,42); saved:=42; END; $$`, "CALL put_value(?,NULL)")
	ctx := t.Context()
	var rows pgwire.BackendRows
	defer rows.Close()
	if err := s.SetResultLimits(1, 1); err != nil {
		t.Fatal(err)
	}
	if err := st.QueryInto(ctx, []any{"key"}, &rows); !errors.Is(err, query.ErrResultBudget) {
		t.Fatalf("expected result budget: %v", err)
	}
	if err := s.SetResultLimits(1, 4096); err != nil {
		t.Fatal(err)
	}
	if err := st.QueryInto(ctx, []any{"key"}, &rows); err != nil {
		t.Fatalf("retry after failed output: %v", err)
	}
}

func BenchmarkDistributedProcedureOutput(b *testing.B) {
	s := prepareOutputSession(b)
	st := outputStatement(b, s, outputEchoDDL, "CALL echo_result(?,NULL)")
	args := []any{"payload"}
	var rows pgwire.BackendRows
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := st.QueryInto(ctx, args, &rows); err != nil {
			b.Fatal(err)
		}
		if !rows.Next() || string(rows.Cell(1).JSON()) != "42" {
			b.Fatal("bad output")
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestDistributedProcedureOutputReplaced(t *testing.T) {
	s := prepareOutputSession(t)
	st := outputStatement(t, s, outputEchoDDL, "CALL echo_result(?,NULL)")
	ctx := t.Context()
	drop, err := s.Prepare(ctx, "DROP PROCEDURE echo_result")
	if err != nil {
		t.Fatal(err)
	}
	defer drop.Close()
	if _, err = drop.Exec(ctx, nil); err != nil {
		t.Fatal(err)
	}
	outputStatement(t, s, `CREATE PROCEDURE echo_result(INOUT payload TEXT, OUT next_value TEXT) LANGUAGE plpgsql AS $$
 BEGIN next_value := 'changed'; END; $$`, "CALL echo_result(?,NULL)")
	var rows pgwire.BackendRows
	defer rows.Close()
	var state sqlStateError
	if err := st.QueryInto(ctx, []any{"key"}, &rows); !errors.As(err, &state) || state.SQLState() != "0A000" {
		t.Fatalf("expected result type change: %v", err)
	}
}

func TestDistributedProcedureOutputTypes(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	caller := procedureTestClient(t, h, &procedureTestStore{})
	procedureTestExec(t, caller, `CREATE PROCEDURE mixed_result(INOUT payload TEXT, OUT accepted BOOLEAN, OUT metric DOUBLE PRECISION) LANGUAGE plpgsql AS $$
 BEGIN accepted := TRUE; metric := 3.5; END; $$`, "CREATE PROCEDURE", 'I')
	got := caller.query(t, "CALL mixed_result('hello',NULL,NULL)")
	if rows := wireRows(t, got); len(rows) != 1 || !slices.Equal(rows[0], []string{"hello", "t", "3.5"}) {
		t.Fatalf("mixed CALL rows: %v", rows)
	}
}
