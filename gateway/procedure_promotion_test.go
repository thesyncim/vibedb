package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestProcedurePromotionCrashAndRetry(t *testing.T) {
	ctx := t.Context()
	auth, _, snap := newCatalogAuthorityFixture(t)
	peer := newCatalogAuthorityPeer(t, auth, NewCatalogHolder(snap), 0x73)
	defs := driver.ImageProcedures{
		"a": {Name: "a", Language: "sql", ReturnType: "void", Body: "DELETE FROM items WHERE id=1"},
		"b": {Name: "b", Language: "sql", ReturnType: "void", Body: "DELETE FROM items WHERE id=2"},
	}
	triggers := map[string]string{"guard": "BEGIN IF NEW.id < 0 THEN RAISE EXCEPTION 'negative'; END IF; RETURN NEW; END;"}
	image, err := EncodePromotionRoutines(strings.Repeat("a", 64), defs, triggers)
	if err != nil {
		t.Fatal(err)
	}
	var rows map[string]json.RawMessage
	if err = json.Unmarshal(image, &rows); err != nil {
		t.Fatal(err)
	}
	// Simulate exit between the first successful proposal and the next.
	if ok, err := auth.SwapProcedure(ctx, "a", nil, rows["a"]); !ok || err != nil {
		t.Fatalf("first proposal=%v err=%v", ok, err)
	}
	if err = peer.RegisterPromotionRoutines(ctx, image); err != nil {
		t.Fatal(err)
	}
	for name, want := range rows {
		got, err := auth.LoadProcedure(ctx, name)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("definition %q mismatch: %v", name, err)
		}
	}
	// A late gateway must never overwrite post-cutover changes.
	backend := PostgreSQLBackend{ProcedureStore: peer}
	for name, query := range map[string]string{
		"a": "DROP PROCEDURE a()",
		"b": "CREATE OR REPLACE PROCEDURE b() LANGUAGE SQL AS $$ DELETE FROM items WHERE id=3 $$",
	} {
		tree, err := sqlast.ParseStatement(query)
		if err != nil {
			t.Fatal(err)
		}
		if err = backend.changeProcedure(ctx, name, tree); err != nil {
			t.Fatal(err)
		}
	}
	if err = auth.RegisterPromotionRoutines(ctx, image); err != nil {
		t.Fatal(err)
	}
	if _, _, err = backend.resolveProcedure(ctx, "", "a", nil); !errors.Is(err, sqlStateError{"42883", "procedure a does not exist"}) {
		t.Fatalf("resurrected dropped procedure: %v", err)
	}
	_, spec, err := backend.resolveProcedure(ctx, "", "b", nil)
	if err != nil || !strings.Contains(spec.Body, "id=3") {
		t.Fatalf("replacement lost: %+v %v", spec, err)
	}
	other, err := EncodePromotionRoutines(strings.Repeat("b", 64), defs, triggers)
	if err != nil {
		t.Fatal(err)
	}
	if err = auth.RegisterPromotionRoutines(ctx, other); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("accepted unrelated job: %v", err)
	}
}

func BenchmarkProcedurePromotionEncode(b *testing.B) {
	job := strings.Repeat("a", 64)
	definitions := driver.ImageProcedures{"pay": sqlfunc.FuncSpec{Name: "pay", Language: "sql", ReturnType: "void", Body: "DELETE FROM payment WHERE id=1"}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := EncodePromotionRoutines(job, definitions, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTriggerPromotionEncode(b *testing.B) {
	job := strings.Repeat("a", 64)
	definitions := map[string]string{"guard": "BEGIN IF NEW.id < 0 THEN RAISE EXCEPTION 'negative'; END IF; RETURN NEW; END;"}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := EncodePromotionRoutines(job, nil, definitions); err != nil {
			b.Fatal(err)
		}
	}
}
