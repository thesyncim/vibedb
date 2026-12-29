package gateway

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// Two independent gateways share the catalog but never a decoded plan.
type procedureTestStore struct {
	mu      sync.Mutex
	entries map[string][]byte
}

func (s *procedureTestStore) LoadProcedure(ctx context.Context, name string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// SwapProcedure clones on publication and never mutates prior versions.
	// Readers can retain the immutable slice across replacement and drop.
	return s.entries[name], ctx.Err()
}
func (s *procedureTestStore) SwapProcedure(ctx context.Context, name string, old, next []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !bytes.Equal(old, s.entries[name]) {
		return false, nil
	}
	if next == nil {
		delete(s.entries, name)
	} else {
		if s.entries == nil {
			s.entries = make(map[string][]byte)
		}
		s.entries[name] = bytes.Clone(next)
	}
	return true, nil
}

func procedureTestBackend(executor *Executor, coord *distributedtxn.InteractiveCoordinator, store *procedureTestStore) *PostgreSQLBackend {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	return &PostgreSQLBackend{
		Executor: executor, DistributedTxn: coord, ProcedureStore: store,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
	}
}

func procedureTestClient(t *testing.T, h *distributedPGWireTestHarness, store *procedureTestStore) sqlDiagnosticWireSession {
	t.Helper()
	server, err := pgwire.NewServerWithBackend(procedureTestBackend(h.executor, h.coord, store), pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return openSQLDiagnosticWireSession(t, server)
}

func procedureTestExec(t *testing.T, client sqlDiagnosticWireSession, src, tag string, status byte) {
	t.Helper()
	m := client.query(t, src)
	wireRequireOK(t, m, status)
	if len(m['C']) != 1 || string(m['C'][0]) != tag+"\x00" || len(m['T']) != 0 || len(m['D']) != 0 {
		t.Fatalf("%s: expected one %s completion, got %q", src, tag, m)
	}
}

const postOneSQL = `CREATE PROCEDURE post_one(k TEXT, v INTEGER) LANGUAGE SQL AS $$
 INSERT INTO messages(id,n) VALUES($1,$2);
$$`
const postPairSQL = `CREATE PROCEDURE post_pair(a TEXT,b TEXT) LANGUAGE SQL AS $$
 INSERT INTO messages(id,n) VALUES($1,1);
 INSERT INTO messages(id,n) VALUES($2,2);
$$`

func TestDistributedProcedureSharedCatalog(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	other := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, postOneSQL, "CREATE PROCEDURE", 'I')
	call := fmt.Sprintf("CALL public.post_one('%s',42)", h.leftKey)
	procedureTestExec(t, other, call, "CALL", 'I')
	got := wireRows(t, owner.query(t, "SELECT id,n FROM messages ORDER BY id"))
	if len(got) != 1 || got[0][0] != strconv.Quote(h.leftKey) || got[0][1] != "42" {
		t.Fatalf("cross-gateway insert: %v", got)
	}
	procedureTestExec(t, owner, "DROP PROCEDURE post_one(TEXT, INTEGER)", "DROP PROCEDURE", 'I')
	missing := other.query(t, fmt.Sprintf("CALL public.post_one('%s',43)", h.rightKey))
	if state := wireErrorSQLState(t, missing); state != "42883" {
		t.Fatalf("CALL after DROP: %s %q", state, missing['E'])
	}
}

func TestDistributedProcedureAtomicity(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	caller := procedureTestClient(t, h, &store)
	reader := procedureTestClient(t, h, &store)
	procedureTestExec(t, caller, postPairSQL, "CREATE PROCEDURE", 'I')
	pair := fmt.Sprintf("CALL post_pair('%s','%s')", h.leftKey, h.rightKey)
	query := "SELECT id,n FROM messages ORDER BY id"
	checkPair := func(client sqlDiagnosticWireSession) {
		t.Helper()
		rows := wireRows(t, client.query(t, query))
		want := map[string]string{strconv.Quote(h.leftKey): "1", strconv.Quote(h.rightKey): "2"}
		for _, row := range rows {
			if len(row) != 2 || want[row[0]] != row[1] {
				t.Fatalf("unexpected rows %v", rows)
			}
			delete(want, row[0])
		}
		if len(want) != 0 {
			t.Fatalf("missing rows: %v", want)
		}
	}
	wireRequireOK(t, caller.query(t, "BEGIN"), 'T')
	// An internal CALL savepoint must only shadow a same-named user mark.
	wireRequireOK(t, caller.query(t, "SAVEPOINT vibedb_procedure"), 'T')
	procedureTestExec(t, caller, pair, "CALL", 'T')
	wireRequireOK(t, caller.query(t, "RELEASE SAVEPOINT vibedb_procedure"), 'T')
	checkPair(caller)
	if rows := wireRows(t, reader.query(t, query)); len(rows) != 0 {
		t.Fatalf("uncommitted rows: %v", rows)
	}
	wireRequireOK(t, caller.query(t, "ROLLBACK"), 'I')
	if rows := wireRows(t, reader.query(t, query)); len(rows) != 0 {
		t.Fatalf("rolled-back rows: %v", rows)
	}
	h.resetCounters()
	procedureTestExec(t, caller, pair, "CALL", 'I')
	checkPair(reader)
	if h.stageCalls.Load() < 2 || h.resolveHits.Load() < 2 || h.singleHits.Load() != 0 {
		t.Fatalf("expected a two-shard commit, got stage=%d resolve=%d single=%d", h.stageCalls.Load(), h.resolveHits.Load(), h.singleHits.Load())
	}
	// The second INSERT conflicts with an existing key on the other shard.
	fail := caller.query(t, fmt.Sprintf("CALL post_pair('%s','%s')", h.leftKey2, h.rightKey))
	if state := wireErrorSQLState(t, fail); state != "23505" {
		t.Fatalf("expected unique violation, got %s %q", state, fail['E'])
	}
	if status := wireReadyStatus(t, fail); status != 'I' {
		t.Fatalf("failed call left status %q", status)
	}
	checkPair(reader)
	if n := h.coord.ActiveTxnCount(); n != 0 {
		t.Fatalf("leaked %d transactions", n)
	}
}

func TestDistributedProcedureBlockMutations(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE post_checked(a TEXT,b TEXT,fail BOOLEAN) LANGUAGE plpgsql AS $$
	BEGIN
	  FOR i IN 1..2 LOOP
	    IF i = 1 THEN
	      INSERT INTO messages(id,n) VALUES(a,i);
	    ELSE
	      INSERT INTO messages(id,n) VALUES(b,i);
	    END IF;
	  END LOOP;
	  IF fail THEN RAISE EXCEPTION 'undo both'; END IF;
	END; $$`, "CREATE PROCEDURE", 'I')
	prefix := fmt.Sprintf("CALL post_checked('%s','%s',", h.leftKey, h.rightKey)
	failed := caller.query(t, prefix+"true)")
	if state := wireErrorSQLState(t, failed); state != "P0001" {
		t.Fatalf("expected exception after both writes, got %s %q", state, failed['E'])
	}
	query := "SELECT id,n FROM messages ORDER BY id"
	if got := wireRows(t, owner.query(t, query)); len(got) != 0 || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("exception leaked writes or active transaction: %v", got)
	}
	h.resetCounters()
	procedureTestExec(t, caller, prefix+"false)", "CALL", 'I')
	if got := wireRows(t, owner.query(t, query)); len(got) != 2 || h.resolveHits.Load() < 2 || h.singleHits.Load() != 0 {
		t.Fatalf("expected two-shard commit: %v", got)
	}
}

func BenchmarkDistributedProcedureRollback(b *testing.B) {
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
	for _, ddl := range []string{postOneSQL, `CREATE PROCEDURE post_pl(k TEXT,v INTEGER) LANGUAGE plpgsql AS $$
	BEGIN INSERT INTO messages(id,n) VALUES(k,v); END; $$`, `CREATE PROCEDURE post_dynamic(k TEXT,v INTEGER) LANGUAGE plpgsql AS $$
 DECLARE q TEXT := 'INSERT INTO messages(id,n) VALUES($1,$2)';
 BEGIN EXECUTE q USING k,v; END; $$`} {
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
	for _, tc := range []struct{ name, sql string }{{"insert", "INSERT INTO messages(id,n) VALUES(?,?)"}, {"call", "CALL post_one(?,?)"}, {"plpgsql", "CALL post_pl(?,?)"}, {"dynamic", "CALL post_dynamic(?,?)"}} {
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

func TestDistributedProcedurePreparedRefresh(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	const create = `CREATE PROCEDURE guard(k INTEGER) LANGUAGE plpgsql AS $$
 BEGIN IF k < 0 THEN RAISE EXCEPTION 'negative'; END IF; RETURN; END; $$`
	procedureTestExec(t, owner, create, "CREATE PROCEDURE", 'I')
	other := procedureTestClient(t, h, &store)
	wireRequireOK(t, other.extendedQuery(t, "CALL guard($1)", "1"), 'I')
	if state := wireErrorSQLState(t, other.extendedQuery(t, "CALL guard($1)", "-1")); state != "P0001" {
		t.Fatalf("RAISE SQLSTATE %s", state)
	}
	// Hold an already prepared plan across a definition change on a peer.
	ctx := t.Context()
	s, err := procedureTestBackend(h.executor, h.coord, &store).NewSession(ctx, pgwire.SessionIdentity{User: "alice", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	st, err := s.Prepare(ctx, "CALL guard(?)")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	args := []any{int64(1)}
	if _, err := st.Exec(ctx, args); err != nil {
		t.Fatal(err)
	}
	procedureTestExec(t, owner, `CREATE OR REPLACE PROCEDURE guard(k INTEGER) LANGUAGE plpgsql AS $$
 BEGIN IF k > 0 THEN RAISE EXCEPTION 'positive'; END IF; RETURN; END; $$`, "CREATE PROCEDURE", 'I')
	if _, err := st.Exec(ctx, args); err == nil {
		t.Fatal("prepared CALL ignored a replacement on a peer")
	}
	args[0] = int64(-1)
	if _, err := st.Exec(ctx, args); err != nil {
		t.Fatal(err)
	}
	procedureTestExec(t, owner, "DROP PROCEDURE guard(INTEGER)", "DROP PROCEDURE", 'I')
	if _, err := st.Exec(ctx, args); err == nil {
		t.Fatal("prepared CALL executed a dropped definition")
	}
}

func TestDistributedProcedureOverloadsAnd100Params(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)

	procedureTestExec(t, owner, `CREATE PROCEDURE ov_log(v INTEGER) LANGUAGE plpgsql AS $$
	BEGIN IF v = 7 THEN INSERT INTO messages(id,n) VALUES('int_7', v); ELSE INSERT INTO messages(id,n) VALUES('int_42', v); END IF; END; $$`, "CREATE PROCEDURE", 'I')
	procedureTestExec(t, owner, `CREATE PROCEDURE ov_log(v TEXT) LANGUAGE plpgsql AS $$
	BEGIN INSERT INTO messages(id,n) VALUES(v, 99); END; $$`, "CREATE PROCEDURE", 'I')

	procedureTestExec(t, caller, "CALL ov_log(7)", "CALL", 'I')
	procedureTestExec(t, caller, fmt.Sprintf("CALL ov_log('%s')", h.leftKey), "CALL", 'I')
	rows := wireRows(t, owner.query(t, "SELECT id, n FROM messages ORDER BY id"))
	if len(rows) != 2 {
		t.Fatalf("expected 2 overloaded CALL rows, got %v", rows)
	}

	// Prepared CALL with placeholder disambiguated by bound parameter type.
	ctx := t.Context()
	s, err := procedureTestBackend(h.executor, h.coord, &store).NewSession(ctx, pgwire.SessionIdentity{User: "alice", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	st, err := s.Prepare(ctx, "CALL ov_log(?)")
	if err != nil {
		t.Fatalf("prepare overloaded CALL: %v", err)
	}
	defer st.Close()
	if _, err := st.Exec(ctx, []any{int64(42)}); err != nil {
		t.Fatalf("exec int overload: %v", err)
	}
	if _, err := st.Exec(ctx, []any{h.rightKey}); err != nil {
		t.Fatalf("exec text overload: %v", err)
	}

	// 100-param procedure across gateways.
	params := make([]string, 100)
	vals := make([]string, 100)
	for i := range 100 {
		params[i] = fmt.Sprintf("p%d INTEGER", i)
		vals[i] = fmt.Sprintf("%d", i+1)
	}
	var create100, call100 string
	for i, p := range params {
		if i > 0 {
			create100 += ", "
			call100 += ", "
		}
		create100 += p
		call100 += vals[i]
	}
	procedureTestExec(t, owner, "CREATE PROCEDURE wide100("+create100+") LANGUAGE plpgsql AS $$ BEGIN INSERT INTO messages(id,n) VALUES('wide', p0 + p49 + p99); END; $$", "CREATE PROCEDURE", 'I')
	procedureTestExec(t, caller, "CALL wide100("+call100+")", "CALL", 'I')
	got := wireRows(t, owner.query(t, "SELECT n FROM messages WHERE id = 'wide'"))
	if len(got) != 1 || got[0][0] != "151" {
		t.Fatalf("wide100 result = %v, want [[151]]", got)
	}
}
