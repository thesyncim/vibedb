package gateway

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestReplicatedProcedureCatalog(t *testing.T) {
	authority, client, snap := newCatalogAuthorityFixture(t)
	peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(snap), 0x72)
	var a, b PostgreSQLBackend
	a.UseSchemaJobs(authority, nil)
	b.UseSchemaJobs(peer, nil)
	ctx := t.Context()
	change := func(backend *PostgreSQLBackend, text string) {
		t.Helper()
		tree, err := sqlast.ParseStatement(text)
		if err != nil {
			t.Fatal(err)
		}
		jobCtx, job, err := backend.jobs.Begin(ctx, "admin", "procedure/p", tree.Kind.String())
		if err != nil {
			t.Fatal(err)
		}
		if err = job.Complete(jobCtx, backend.changeProcedure(jobCtx, "p", tree)); err != nil {
			t.Fatal(err)
		}
	}
	load := func() []byte {
		t.Helper()
		raw, err := peer.LoadProcedure(ctx, "p")
		if err != nil || len(raw) == 0 {
			t.Fatalf("load procedure len=%d err=%v", len(raw), err)
		}
		return raw
	}
	const create = "CREATE PROCEDURE p(v INTEGER) LANGUAGE SQL AS $$ DELETE FROM t WHERE k=$1; $$"
	change(&a, create)
	_, spec, err := b.resolveProcedure(ctx, "public", "P", nil)
	if err != nil || spec == nil || spec.Name != "p" || strings.TrimSpace(spec.Body) != "DELETE FROM t WHERE k=$1;" {
		t.Fatalf("spec=%+v err=%v", spec, err)
	}
	initial := load()
	change(&b, "DROP PROCEDURE p(INTEGER)")
	tombstone := load()
	if _, _, err = a.resolveProcedure(ctx, "", "p", initial); !errors.Is(err, sqlStateError{"42883", "procedure p does not exist"}) {
		t.Fatalf("dropped procedure: %v", err)
	}
	if ok, err := authority.SwapProcedure(ctx, "p", nil, initial); err != nil || ok {
		t.Fatalf("stale create applied=%v, err=%v", ok, err)
	}
	change(&a, create)
	if bytes.Equal(initial, load()) {
		t.Fatal("recreation reused the original identity")
	}
	if ok, err := peer.SwapProcedure(ctx, "p", initial, tombstone); err != nil || ok {
		t.Fatalf("stale drop applied=%v, err=%v", ok, err)
	}
	// A correctly framed definition under a different key must fail closed.
	id := procedureID("alien")
	client.mu.Lock()
	client.rows[string(fixedControlPlaneKey(id))] = append(append(appendControlPlaneDocumentPrefix(nil, id), initial...), '}')
	client.mu.Unlock()
	if _, _, err = b.resolveProcedure(ctx, "", "alien", nil); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("misdirected definition: %v", err)
	}
}

// Isolate definition decoding from transport and the invocation's DML.
func BenchmarkProcedureCatalogLookup(b *testing.B) {
	store := new(procedureTestStore)
	backend := &PostgreSQLBackend{ProcedureStore: store}
	tree, err := sqlast.ParseStatement("CREATE PROCEDURE p(v INTEGER) LANGUAGE SQL AS $$ DELETE FROM t WHERE k=$1; $$")
	if err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	jobCtx, job, err := backend.jobs.Begin(ctx, "admin", "procedure/p", tree.Kind.String())
	if err != nil {
		b.Fatal(err)
	}
	if err = job.Complete(jobCtx, backend.changeProcedure(jobCtx, "p", tree)); err != nil {
		b.Fatal(err)
	}
	raw, _, err := backend.resolveProcedure(ctx, "", "p", nil)
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		cached []byte
	}{{"Decode", nil}, {"Prepared", raw}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, spec, err := backend.resolveProcedure(ctx, "", "p", tc.cached)
				if err != nil || (spec == nil) != (tc.cached != nil) {
					b.Fatal(spec, err)
				}
			}
		})
	}
}
