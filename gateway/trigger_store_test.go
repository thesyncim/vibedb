package gateway

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

const distributedGuard = "CREATE FUNCTION public.guard_n() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.n < 0 THEN RAISE EXCEPTION 'negative'; END IF; RETURN NEW; END; $$"

func changeGuard(ctx context.Context, b *PostgreSQLBackend, text string) error {
	tree, err := sqlast.ParseStatement(text)
	if err != nil {
		return err
	}
	table, err := routineJobTarget(tree)
	if err != nil {
		return err
	}
	jc, j, err := b.jobs.Begin(ctx, "admin", table, tree.Kind.String())
	if err != nil {
		return err
	}
	return j.Complete(jc, b.changeTriggerFunction(jc, tree))
}

func TestReplicatedTriggerFunctionCatalog(t *testing.T) {
	authority, _, snap := newCatalogAuthorityFixture(t)
	peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(snap), 0x72)
	var a, b PostgreSQLBackend
	a.UseSchemaJobs(authority, nil)
	b.UseSchemaJobs(peer, nil)
	ctx := t.Context()
	const key = triggerStorePrefix + "guard_n"
	if err := changeGuard(ctx, &a, distributedGuard); err != nil {
		t.Fatal(err)
	}
	tr, err := b.resolveTriggerFunction(ctx, "guard_n")
	if err != nil || tr.Predicate != `"n" < 0` || tr.Message != "negative" {
		t.Fatal(tr, err)
	}
	first, err := peer.LoadProcedure(ctx, key)
	if err != nil || len(first) == 0 {
		t.Fatal(err)
	}
	if _, err := b.resolveTriggerFunction(ctx, "guard_n"); err != nil {
		t.Fatal(err)
	}
	if r, err := peer.LoadProcedure(ctx, "guard_n"); err != nil || r != nil {
		t.Fatalf("procedure key collision: %v %v", r, err)
	}
	if err := changeGuard(ctx, &b, "DROP FUNCTION public.guard_n()"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.resolveTriggerFunction(ctx, "guard_n"); err == nil {
		t.Fatal("dropped definition visible")
	}
	if err := changeGuard(ctx, &b, distributedGuard); err != nil {
		t.Fatal(err)
	}
	fresh, err := authority.LoadProcedure(ctx, key)
	if err != nil || bytes.Equal(first, fresh) {
		t.Fatal("reused old identity", err)
	}
	if ok, err := authority.SwapProcedure(ctx, key, first, first); err != nil || ok {
		t.Fatal("stale CAS", ok, err)
	}
	if ok, err := authority.SwapProcedure(ctx, triggerStorePrefix+"other", nil, first); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err := b.resolveTriggerFunction(ctx, "other"); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatal(err)
	}
}

func TestDistributedTriggerFunctionDDL(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	a, b := procedureTestClient(t, h, &store), procedureTestClient(t, h, &store)
	procedureTestExec(t, a, distributedGuard, "CREATE FUNCTION", 'I')
	for _, tc := range []struct{ text, state string }{
		{distributedGuard, "42723"},
		{"DROP FUNCTION guard_n(integer)", "42883"},
		{strings.Replace(strings.Replace(distributedGuard, "CREATE", "CREATE OR REPLACE", 1), "NEW.", "OTHER.", 1), "0A000"},
		{"CREATE FUNCTION scalar() RETURNS INTEGER LANGUAGE SQL AS $$ SELECT 1 $$", "0A000"},
		{"DROP FUNCTION guard_n() CASCADE", "0A000"},
	} {
		if m := b.query(t, tc.text); wireErrorSQLState(t, m) != tc.state {
			t.Fatalf("%s: %q", tc.text, m['E'])
		}
	}
	procedureTestExec(t, b, strings.Replace(distributedGuard, "CREATE", "CREATE OR REPLACE", 1), "CREATE FUNCTION", 'I')
	procedureTestExec(t, b, "DROP FUNCTION guard_n()", "DROP FUNCTION", 'I')
	procedureTestExec(t, a, "DROP FUNCTION IF EXISTS guard_n()", "DROP FUNCTION", 'I')
}

type triggerDependencyStore struct {
	procedureTestStore
	snap *Snapshot
}

func (s *triggerDependencyStore) Read(context.Context) (*Snapshot, error) { return s.snap, nil }

func TestReplicatedTriggerFunctionDependency(t *testing.T) {
	store := &triggerDependencyStore{snap: &Snapshot{replicatedTableDeclarations: []replicatedTableDeclaration{{info: driver.TableInfo{Triggers: []driver.TriggerInfo{{Name: "validate", Function: "guard_n"}}}}}}}
	b := &PostgreSQLBackend{ProcedureStore: store}
	ctx := t.Context()
	if err := changeGuard(ctx, b, distributedGuard); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"DROP FUNCTION guard_n()", strings.Replace(distributedGuard, "CREATE", "CREATE OR REPLACE", 1)} {
		var state interface{ SQLState() string }
		if err := changeGuard(ctx, b, q); !errors.As(err, &state) || state.SQLState() != "2BP01" {
			t.Fatal(q, err)
		}
	}
}

func BenchmarkTriggerFunctionCatalogLookup(b *testing.B) {
	backend := &PostgreSQLBackend{ProcedureStore: new(procedureTestStore)}
	ctx := b.Context()
	if err := changeGuard(ctx, backend, distributedGuard); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := backend.resolveTriggerFunction(ctx, "guard_n"); err != nil {
			b.Fatal(err)
		}
	}
}

func TestReplicatedTriggerFunctionQueue(t *testing.T) {
	authority, _, snap := newCatalogAuthorityFixture(t)
	peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(snap), 0x72)
	var a, b PostgreSQLBackend
	a.UseSchemaJobs(authority, nil)
	b.UseSchemaJobs(peer, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := changeGuard(ctx, &a, distributedGuard); err != nil {
		t.Fatal(err)
	}
	s := postgresSession{backend: &a, sessionUser: "admin"}
	release, err := s.holdTriggerFunction(ctx, "guard_n")
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- changeGuard(ctx, &b, "DROP FUNCTION guard_n()") }()
wait:
	for {
		jobs, err := a.jobs.Inspect(ctx, "admin")
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range jobs {
			if j.Table == triggerJobPrefix+"guard_n" && j.State == "queued" {
				break wait
			}
		}
		select {
		case err := <-result:
			t.Fatalf("DROP escaped in-flight binding: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if _, err = a.resolveTriggerFunction(ctx, "guard_n"); err != nil {
		t.Fatal(err)
	}
	if err = release(nil); err != nil {
		t.Fatal(err)
	}
	if err = <-result; err != nil {
		t.Fatal(err)
	}
	if _, err = b.resolveTriggerFunction(ctx, "guard_n"); err == nil {
		t.Fatal("DROP did not complete")
	}
}

func TestLiveRF3CrossSessionTriggerDependency2BP01(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY, qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY, qty INTEGER)")
	sessA := openSQLDiagnosticWireSession(t, c.server)
	sessB := openSQLDiagnosticWireSession(t, c.server)
	q := func(s sqlDiagnosticWireSession, text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, s, text, 30*time.Second)
	}
	wireRequireOK(t, q(sessA, `CREATE FUNCTION fn_dep() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN IF NEW.qty < 0 THEN RAISE EXCEPTION 'neg'; END IF; RETURN NEW; END; $$`), 'I')
	wireRequireOK(t, q(sessA, `CREATE TRIGGER trg_dep BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION fn_dep()`), 'I')

	for _, ddl := range []string{
		"DROP FUNCTION fn_dep()",
		"CREATE OR REPLACE FUNCTION fn_dep() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.qty < 1 THEN RAISE EXCEPTION 'pos'; END IF; RETURN NEW; END; $$",
		"ALTER TABLE items DROP COLUMN qty",
	} {
		if fields := sqlDiagnosticErrorFields(t, q(sessB, ddl)); fields['C'] != "2BP01" {
			t.Fatalf("cross-session %q: got %v, want 2BP01", ddl, fields)
		}
	}
	wireRequireOK(t, q(sessA, "DROP TRIGGER trg_dep ON items"), 'I')
	wireRequireOK(t, q(sessB, "DROP FUNCTION fn_dep()"), 'I')
}
