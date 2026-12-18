package gateway

import (
	"bytes"
	"crypto/sha256"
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
	// The witness covers exact bytes. A retry across a codec upgrade
	// must produce the same image, including escaped keys and SQL text.
	legacy := make(map[string]any)
	for name, spec := range defs {
		digest := sha256.Sum256([]byte(strings.Repeat("a", 64) + name))
		legacy[name] = procedureRecord{Version: 1, Name: name, Mutation: [16]byte(digest[:16]), Spec: &spec}
	}
	for name, body := range triggers {
		key := triggerStorePrefix + name
		digest := sha256.Sum256([]byte(strings.Repeat("a", 64) + key))
		legacy[key] = triggerFunctionRecord{Version: 1, Name: name, Mutation: [16]byte(digest[:16]), Body: body}
	}
	if want, err := json.Marshal(legacy); err != nil || !bytes.Equal(image, want) {
		t.Fatalf("changed promotion bytes: %s vs %s (%v)", image, want, err)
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
