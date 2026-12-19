package settings

import (
	"errors"
	"testing"
)

func TestDefaultsParse(t *testing.T) {
	for _, s := range All() {
		v := s.MustDefault()
		if v.Text != s.Default && s.Kind != KindString {
			// The default must already be canonical.
			if s.Kind == KindInt && s.FormatInt(v.Int) != s.Default {
				t.Errorf("%s: default %q is not canonical (%q)", s.Name, s.Default, v.Text)
			}
		}
		if s.Limit() && s.Default != "0" && s.Default != "-1" {
			t.Errorf("%s: a limit must default to unlimited, got %q", s.Name, s.Default)
		}
	}
}

func TestParseUnits(t *testing.T) {
	st, _ := Lookup("STATEMENT_TIMEOUT")
	for raw, want := range map[string]int64{
		"0": 0, "250": 250, "250ms": 250, "2s": 2000, "'1min'": 60000, "1.5s": 1500, "1h": 3600000, "1500us": 2,
	} {
		v, err := st.Parse(raw)
		if err != nil || v.Int != want {
			t.Errorf("Parse(%q) = %d, %v; want %d", raw, v.Int, err, want)
		}
	}
	for raw, want := range map[int64]string{0: "0", 250: "250ms", 2000: "2s", 60000: "1min", 90000: "90s", 86400000: "1d"} {
		if got := st.FormatInt(raw); got != want {
			t.Errorf("FormatInt(%d) = %q, want %q", raw, got, want)
		}
	}
	for _, bad := range []string{"", "x", "5 parsecs", "-1", "3000000000"} {
		_, err := st.Parse(bad)
		var se *Error
		if !errors.As(err, &se) || se.Code != SQLStateInvalidParameterValue {
			t.Errorf("Parse(%q) error = %v, want 22023", bad, err)
		}
	}
	wm, _ := Lookup("work_mem")
	for raw, want := range map[string]int64{"4096": 4096, "4MB": 4096, "1GB": 1 << 20, "64kB": 64, "2mb": 2048} {
		v, err := wm.Parse(raw)
		if err != nil || v.Int != want {
			t.Errorf("work_mem Parse(%q) = %d, %v; want %d", raw, v.Int, err, want)
		}
	}
	if got := wm.FormatInt(65536); got != "64MB" {
		t.Errorf("work_mem FormatInt = %q", got)
	}
	if got := wm.Bytes(64); got != 65536 {
		t.Errorf("work_mem Bytes = %d", got)
	}
}

func TestParseKinds(t *testing.T) {
	b, _ := Lookup("default_transaction_read_only")
	if v, err := b.Parse("TRUE"); err != nil || !v.Bool() || v.Text != "on" {
		t.Fatalf("bool parse = %+v %v", v, err)
	}
	e, _ := Lookup("default_transaction_isolation")
	if v, err := e.Parse("'Serializable'"); err != nil || v.Text != "serializable" {
		t.Fatalf("enum parse = %+v %v", v, err)
	}
	if _, err := e.Parse("chaos"); err == nil {
		t.Fatal("bad enum accepted")
	}
	r, _ := Lookup("pg_trgm.similarity_threshold")
	if _, err := r.Parse("1.5"); err == nil {
		t.Fatal("out-of-range real accepted")
	}
}

func TestCatalogPrecedence(t *testing.T) {
	var c Catalog
	sys := Target{Kind: TargetSystem}
	all := Target{Kind: TargetDBRole}
	db := Target{Kind: TargetDBRole, Database: "app"}
	role := Target{Kind: TargetDBRole, Role: "alice"}
	both := Target{Kind: TargetDBRole, Database: "app", Role: "alice"}
	for _, tc := range []struct {
		t Target
		v string
	}{{both, "5s"}, {role, "4s"}, {db, "3s"}, {all, "2s"}, {sys, "1s"}} {
		name, value, err := CheckAlter(tc.t, "Statement_Timeout", tc.v, false, true)
		if err != nil {
			t.Fatal(err)
		}
		if !c.Set(tc.t, name, value) {
			t.Fatalf("Set %v did not change", tc.t)
		}
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	last := func(db, role string) (string, Source) {
		var v string
		var src Source
		for _, a := range c.Resolve(db, role, nil) {
			if a.Name == "statement_timeout" {
				v, src = a.Value, a.Source
			}
		}
		return v, src
	}
	for _, tc := range []struct {
		db, role, want string
		src            Source
	}{
		{"app", "alice", "5s", SourceDatabaseUser},
		{"other", "alice", "4s", SourceUser},
		{"app", "bob", "3s", SourceDatabase},
		{"other", "bob", "2s", SourceGlobal},
	} {
		if v, src := last(tc.db, tc.role); v != tc.want || src != tc.src {
			t.Errorf("Resolve(%s,%s) = %s/%s, want %s/%s", tc.db, tc.role, v, src, tc.want, tc.src)
		}
	}
	if !c.Reset(both, "") || !c.DropRole("alice") {
		t.Fatal("reset/drop did not change")
	}
	if v, src := last("app", "alice"); v != "3s" || src != SourceDatabase {
		t.Fatalf("after drop = %s/%s", v, src)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckAlterContexts(t *testing.T) {
	role := Target{Kind: TargetDBRole, Role: "alice"}
	if _, _, err := CheckAlter(role, "server_encoding", "UTF8", false, true); code(err) != SQLStateCantChangeRuntimeParam {
		t.Fatalf("internal: %v", err)
	}
	if _, _, err := CheckAlter(Target{Kind: TargetSystem}, "statement_timeout", "1s", false, false); code(err) != SQLStateInsufficientPrivilege {
		t.Fatalf("ALTER SYSTEM by non-superuser: %v", err)
	}
	if _, _, err := CheckAlter(role, "no_such_thing", "1", false, true); code(err) != SQLStateUndefinedObject {
		t.Fatalf("unknown: %v", err)
	}
	if _, _, err := CheckAlter(role, "vibedb.nope", "1", false, true); code(err) != SQLStateInvalidName {
		t.Fatalf("reserved prefix: %v", err)
	}
	if n, v, err := CheckAlter(role, "MyApp.Tenant", "'acme'", false, true); err != nil || n != "myapp.tenant" || v != "acme" {
		t.Fatalf("custom: %s %s %v", n, v, err)
	}
	if _, _, err := CheckAlter(role, "statement_timeout", "soon", false, true); code(err) != SQLStateInvalidParameterValue {
		t.Fatalf("bad value: %v", err)
	}
}

func code(err error) string {
	var se *Error
	if errors.As(err, &se) {
		return se.Code
	}
	return ""
}
