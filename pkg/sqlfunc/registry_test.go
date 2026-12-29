package sqlfunc

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestRegistryOverloadsAndPersistence(t *testing.T) {
	reg := NewRegistry()

	if _, err := reg.RegisterDDL(ddlImmutableUnaccent); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlImmutableJoinArr); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlComplexPTDiplomaRef); err != nil {
		t.Fatal(err)
	}

	// Same name, different arity + default parameter overload.
	if _, err := reg.Register(FuncSpec{
		Name:       "fmt_code",
		Params:     []ParamSpec{{Name: "a", Type: "TEXT"}},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT upper(a)`,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Register(FuncSpec{
		Name: "fmt_code",
		Params: []ParamSpec{
			{Name: "a", Type: "TEXT"},
			{Name: "b", Type: "TEXT"},
			{Name: "sep", Type: "TEXT", Default: "'-'", HasDefault: true},
		},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT upper(a) || sep || upper(b)`,
	}); err != nil {
		t.Fatal(err)
	}

	// Duplicate without OrReplace must fail.
	if _, err := reg.Register(FuncSpec{
		Name:     "fmt_code",
		Params:   []ParamSpec{{Name: "a", Type: "TEXT"}},
		Language: "sql",
		Body:     `SELECT lower(a)`,
	}); !errors.Is(err, ErrFunctionExists) {
		t.Fatalf("duplicate register err = %v, want ErrFunctionExists", err)
	}

	// Custom schema isolation.
	if _, err := reg.Register(FuncSpec{
		Schema:   "legal",
		Name:     "fmt_code",
		Params:   []ParamSpec{{Name: "a", Type: "TEXT"}},
		Language: "sql",
		Body:     `SELECT 'LEGAL:' || upper(a)`,
	}); err != nil {
		t.Fatal(err)
	}

	scratch := NewEvalScratch()
	v, err := reg.EvalInto("fmt_code", []Value{TextStringValue("dl")}, scratch)
	if err != nil || v.Text() != "DL" {
		t.Fatalf("fmt_code(1) = %q err=%v", v.Text(), err)
	}
	v, err = reg.EvalInto("fmt_code", []Value{TextStringValue("dl"), TextStringValue("42")}, scratch)
	if err != nil || v.Text() != "DL-42" {
		t.Fatalf("fmt_code(2 with default) = %q err=%v", v.Text(), err)
	}
	v, err = reg.EvalInto("fmt_code", []Value{TextStringValue("dl"), TextStringValue("42"), TextStringValue(":")}, scratch)
	if err != nil || v.Text() != "DL:42" {
		t.Fatalf("fmt_code(3) = %q err=%v", v.Text(), err)
	}
	v, err = reg.EvalInto("legal.fmt_code", []Value{TextStringValue("dl")}, scratch)
	if err != nil || v.Text() != "LEGAL:DL" {
		t.Fatalf("legal.fmt_code(1) = %q err=%v", v.Text(), err)
	}

	// Atomic Save & Load persistence roundtrip.
	dir := t.TempDir()
	snapPath := filepath.Join(dir, "pg_proc_functions.json")
	if err := reg.Save(snapPath); err != nil {
		t.Fatalf("Save: %v", err)
	}

	// Verify no leftover temp files in directory.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "pg_proc_functions.json" {
		t.Fatalf("unexpected files after atomic Save: %v", entries)
	}

	loaded := NewRegistry()
	if err := loaded.Load(snapPath); err != nil {
		t.Fatalf("Load: %v", err)
	}

	wantSpecs := reg.List()
	gotSpecs := loaded.List()
	if len(gotSpecs) != len(wantSpecs) {
		t.Fatalf("loaded List len = %d, want %d", len(gotSpecs), len(wantSpecs))
	}
	for i := range wantSpecs {
		if gotSpecs[i].QualifiedName() != wantSpecs[i].QualifiedName() ||
			len(gotSpecs[i].Params) != len(wantSpecs[i].Params) ||
			gotSpecs[i].Language != wantSpecs[i].Language ||
			gotSpecs[i].Strict != wantSpecs[i].Strict ||
			gotSpecs[i].Volatility != wantSpecs[i].Volatility ||
			gotSpecs[i].Parallel != wantSpecs[i].Parallel {
			t.Fatalf("spec[%d] mismatch after Load:\n got=%+v\nwant=%+v", i, gotSpecs[i], wantSpecs[i])
		}
	}

	// Evaluate reloaded functions.
	v, err = loaded.EvalInto("public.immutable_unaccent", []Value{TextStringValue("Contratação Pública")}, scratch)
	if err != nil || v.Text() != "Contratacao Publica" {
		t.Fatalf("loaded immutable_unaccent = %q err=%v", v.Text(), err)
	}
	v, err = loaded.EvalInto("normalize_pt_diploma_ref", []Value{TextStringValue("Acórdão"), TextStringValue("n.º 12/2025")}, scratch)
	if err != nil || v.Text() != "acordao:12/2025" {
		t.Fatalf("loaded normalize_pt_diploma_ref = %q err=%v", v.Text(), err)
	}

	// Corrupt snapshot must NOT corrupt live registry.
	badPath := filepath.Join(dir, "corrupt.json")
	if err := os.WriteFile(badPath, []byte(`{"version": 1, "functions": [{"name":"bad","language":"sql","body":"SELECT ("}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := loaded.Load(badPath); err == nil {
		t.Fatalf("expected error loading corrupt snapshot")
	}
	if loaded.Count() != len(wantSpecs) {
		t.Fatalf("live registry corrupted after failed Load: count=%d want=%d", loaded.Count(), len(wantSpecs))
	}

	// Drop exact overload vs Drop all overloads.
	if err := loaded.Drop("fmt_code", 1); err != nil {
		t.Fatalf("Drop(fmt_code, 1): %v", err)
	}
	if _, ok := loaded.Lookup("fmt_code", 1); ok {
		t.Fatalf("fmt_code(1) still present after Drop")
	}
	if _, ok := loaded.Lookup("fmt_code", 2); !ok {
		t.Fatalf("fmt_code(2) should remain after dropping arity 1")
	}
	if err := loaded.Drop("fmt_code", 1); !errors.Is(err, ErrFunctionNotFound) {
		t.Fatalf("second Drop err = %v, want ErrFunctionNotFound", err)
	}
}

func TestRegistryConcurrencyRace(t *testing.T) {
	reg := NewRegistry()
	if _, err := reg.RegisterDDL(ddlImmutableUnaccent); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlImmutableJoinArr); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlComplexPTDiplomaRef); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	const workers = 12
	const iters = 300

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s := NewEvalScratch()
			argU := []Value{TextValue([]byte("Acórdão n.º 42/2024 — Contratação Pública"))}
			argJ := []Value{ArrayValue([]byte(`["lei","decreto","portaria"]`))}
			argC := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte(" n.º 42/2024 "))}

			for i := 0; i < iters; i++ {
				v, err := reg.EvalInto("immutable_unaccent", argU, s)
				if err != nil || !bytes.Equal(v.Bytes, []byte("Acordao n.º 42/2024 — Contratacao Publica")) {
					t.Errorf("worker %d unaccent: %q err=%v", id, v.Text(), err)
					return
				}
				v, err = reg.EvalInto("immutable_join_arr", argJ, s)
				if err != nil || !bytes.Equal(v.Bytes, []byte("lei decreto portaria")) {
					t.Errorf("worker %d join_arr: %q err=%v", id, v.Text(), err)
					return
				}
				v, err = reg.EvalInto("normalize_pt_diploma_ref", argC, s)
				if err != nil || !bytes.Equal(v.Bytes, []byte("decreto-lei:42/2024")) {
					t.Errorf("worker %d complex: %q err=%v", id, v.Text(), err)
					return
				}
				if i%50 == 0 {
					_ = reg.List()
				}
				if id == 0 && i%75 == 0 {
					if _, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef); err != nil {
						t.Errorf("concurrent OR REPLACE failed: %v", err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
}
