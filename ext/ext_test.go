package ext

import (
	"errors"
	"slices"
	"sync"
	"testing"
)

func requireSQLState(t *testing.T, err error, wantCode string, wantSentinel error) {
	t.Helper()
	if err == nil {
		t.Fatalf("got nil error, want SQLSTATE %s (%v)", wantCode, wantSentinel)
	}
	var diag interface{ SQLState() string }
	if !errors.As(err, &diag) {
		t.Fatalf("error %T (%v) does not implement SQLState()", err, err)
	}
	if got := diag.SQLState(); got != wantCode {
		t.Fatalf("SQLState = %q (%v), want %q", got, err, wantCode)
	}
	if wantSentinel != nil && !errors.Is(err, wantSentinel) {
		t.Fatalf("error %v does not wrap %v", err, wantSentinel)
	}
}

func TestManagerLifecycleDependenciesAndCascade(t *testing.T) {
	reg := DefaultRegistry().Clone()

	var events []string
	var mu sync.Mutex
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	if err := reg.Register(&Extension{
		Name:        "base_ext",
		Version:     "1.0",
		Comment:     "base dependency",
		Relocatable: true,
		OnEnable:    func(_ *Manager, _ string) error { record("enable:base_ext"); return nil },
		OnDisable:   func(_ *Manager) error { record("disable:base_ext"); return nil },
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(&Extension{
		Name:        "mid_ext",
		Version:     "1.0",
		Requires:    []string{"base_ext"},
		Relocatable: true,
		OnEnable:    func(_ *Manager, _ string) error { record("enable:mid_ext"); return nil },
		OnDisable:   func(_ *Manager) error { record("disable:mid_ext"); return nil },
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(&Extension{
		Name:        "top_ext",
		Version:     "2.0",
		Requires:    []string{"mid_ext"},
		Relocatable: true,
		OnEnable:    func(_ *Manager, _ string) error { record("enable:top_ext"); return nil },
		OnDisable:   func(_ *Manager) error { record("disable:top_ext"); return nil },
	}); err != nil {
		t.Fatal(err)
	}

	m := NewManagerFromRegistry(reg)

	// Unknown extension -> 0A000, as in PostgreSQL 15 and later.
	requireSQLState(t, m.CreateExtension("no_such_ext", CreateOptions{}), SQLStateFeatureNotSupported, ErrExtensionNotAvailable)

	// Wrong version -> 22023.
	requireSQLState(t, m.CreateExtension("base_ext", CreateOptions{Version: "9.9"}), SQLStateInvalidParamValue, ErrInvalidExtensionVersion)

	// Missing prerequisite without CASCADE -> 42704.
	requireSQLState(t, m.CreateExtension("top_ext", CreateOptions{}), SQLStateUndefinedObject, ErrExtensionNotFound)
	if m.IsEnabled("top_ext") || m.IsEnabled("mid_ext") || m.IsEnabled("base_ext") {
		t.Fatal("failed non-cascade create left partial state")
	}

	// CREATE EXTENSION top_ext CASCADE installs base_ext -> mid_ext -> top_ext in topological order.
	if err := m.CreateExtension("top_ext", CreateOptions{Cascade: true, Schema: "analytics"}); err != nil {
		t.Fatalf("CreateExtension CASCADE: %v", err)
	}
	wantEnable := []string{"enable:base_ext", "enable:mid_ext", "enable:top_ext"}
	if !slices.Equal(events, wantEnable) {
		t.Fatalf("enable order = %v, want %v", events, wantEnable)
	}
	if !m.IsEnabled("base_ext") || !m.IsEnabled("mid_ext") || !m.IsEnabled("top_ext") {
		t.Fatal("expected all transitive dependencies enabled")
	}

	// Duplicate without IF NOT EXISTS -> 42710; with IF NOT EXISTS -> no-op.
	requireSQLState(t, m.CreateExtension("top_ext", CreateOptions{}), SQLStateDuplicateObject, ErrExtensionExists)
	if err := m.CreateExtension("top_ext", CreateOptions{IfNotExists: true}); err != nil {
		t.Fatalf("IF NOT EXISTS duplicate failed: %v", err)
	}

	// Verify schema assignment and PG catalog rows.
	pgRows := m.PGExtensionRows()
	if len(pgRows) != 3 {
		t.Fatalf("PGExtensionRows count = %d, want 3", len(pgRows))
	}
	foundTop := false
	for _, r := range pgRows {
		if r.ExtName == "top_ext" {
			foundTop = true
			if r.SchemaName != "analytics" || r.ExtVersion != "2.0" || r.OID < 16384 {
				t.Fatalf("unexpected top_ext catalog row: %+v", r)
			}
		}
	}
	if !foundTop {
		t.Fatal("top_ext missing from PGExtensionRows")
	}

	// DROP without CASCADE refuses when dependents exist -> 2BP01.
	requireSQLState(t, m.DropExtension("base_ext", false), SQLStateDependentObjects, ErrDependentExtensions)
	requireSQLState(t, m.DropExtension("mid_ext", false), SQLStateDependentObjects, ErrDependentExtensions)
	if !m.IsEnabled("base_ext") || !m.IsEnabled("mid_ext") || !m.IsEnabled("top_ext") {
		t.Fatal("refused drop mutated installed state")
	}

	// DROP missing without IF EXISTS -> 42704; with IF EXISTS -> no-op.
	requireSQLState(t, m.DropExtension("missing_ext", false), SQLStateUndefinedObject, ErrExtensionNotFound)
	if err := m.DropExtensionIfExists("missing_ext", false); err != nil {
		t.Fatalf("DropExtensionIfExists missing failed: %v", err)
	}

	// DROP base_ext CASCADE drops top_ext -> mid_ext -> base_ext in reverse order.
	events = events[:0]
	if err := m.DropExtension("base_ext", true); err != nil {
		t.Fatalf("DropExtension CASCADE: %v", err)
	}
	wantDisable := []string{"disable:top_ext", "disable:mid_ext", "disable:base_ext"}
	if !slices.Equal(events, wantDisable) {
		t.Fatalf("disable order = %v, want %v", events, wantDisable)
	}
	if m.IsEnabled("base_ext") || m.IsEnabled("mid_ext") || m.IsEnabled("top_ext") {
		t.Fatal("cascade drop left extensions enabled")
	}
}

func TestManagerDependencyCycleAndAtomicRollback(t *testing.T) {
	reg := NewRegistry()
	_ = reg.Register(&Extension{Name: "cyc_a", Version: "1.0", Requires: []string{"cyc_b"}})
	_ = reg.Register(&Extension{Name: "cyc_b", Version: "1.0", Requires: []string{"cyc_a"}})

	var rolledBack bool
	_ = reg.Register(&Extension{
		Name:      "ok_dep",
		Version:   "1.0",
		OnDisable: func(_ *Manager) error { rolledBack = true; return nil },
	})
	_ = reg.Register(&Extension{
		Name:     "fail_top",
		Version:  "1.0",
		Requires: []string{"ok_dep"},
		OnEnable: func(_ *Manager, _ string) error { return errors.New("boom") },
	})

	m := NewManagerFromRegistry(reg)
	if err := m.CreateExtension("cyc_a", CreateOptions{Cascade: true}); !errors.Is(err, ErrDependencyCycle) {
		t.Fatalf("cycle err = %v, want ErrDependencyCycle", err)
	}

	if err := m.CreateExtension("fail_top", CreateOptions{Cascade: true}); err == nil {
		t.Fatal("expected fail_top OnEnable error")
	}
	if !rolledBack {
		t.Fatal("expected ok_dep OnDisable rollback on fail_top failure")
	}
	if m.IsEnabled("ok_dep") || m.IsEnabled("fail_top") {
		t.Fatal("failed OnEnable left extensions enabled")
	}
}

func TestManagerSnapshotRestoreDurability(t *testing.T) {
	m1 := NewManager()
	for _, name := range []string{"uuid-ossp", "pgcrypto", "citext", "pg_trgm", "vector", "pg_stat_statements"} {
		if err := m1.CreateExtension(name, CreateOptions{Schema: "public"}); err != nil {
			t.Fatalf("CreateExtension(%q): %v", name, err)
		}
	}
	data, err := m1.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	m2 := NewManager()
	if err := m2.Restore(data); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if len(m2.Installed()) != 6 {
		t.Fatalf("restored count = %d, want 6", len(m2.Installed()))
	}
	for _, fn := range []string{"uuid_generate_v4", "digest", "citext_cmp", "similarity", "cosine_distance", "pg_stat_statements_reset"} {
		if _, ok := m2.LookupScalar(fn); !ok {
			t.Fatalf("restored manager missing function %q", fn)
		}
	}

	// Restoring invalid JSON must not corrupt current state.
	if err := m2.Restore([]byte(`{"version":1,"extensions":[{"name":"nonexistent"}]}`)); err == nil {
		t.Fatal("expected invalid snapshot restore to fail")
	}
	if len(m2.Installed()) != 6 {
		t.Fatalf("failed restore corrupted state: len = %d", len(m2.Installed()))
	}

	// Verify PGAvailableExtensionRows reflects installed versions.
	avail := m2.PGAvailableExtensionRows()
	if len(avail) < 6 {
		t.Fatalf("PGAvailableExtensionRows = %d, want >= 6", len(avail))
	}
	installedCount := 0
	for _, row := range avail {
		if row.Installed && row.InstalledVersion != "" {
			installedCount++
		}
	}
	if installedCount != 6 {
		t.Fatalf("installed count in pg_available_extensions = %d, want 6", installedCount)
	}
}

func TestManagerConcurrentCreateDropLookupRace(t *testing.T) {
	m := NewManager()
	if err := m.CreateExtension("uuid-ossp", CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateExtension("vector", CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	// Concurrent readers exercising LookupScalar, IsEnabled, EvalScalar, Snapshot.
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 0, 128)
			args := []Arg{Vector32Arg([]float32{1, 2, 3, 4}), Vector32Arg([]float32{4, 3, 2, 1})}
			for i := 0; i < 400; i++ {
				_ = m.IsEnabled("citext")
				if def, ok := m.LookupScalar("uuid_generate_v4"); ok {
					buf, _, _, _ = def.Func.EvalInto(buf[:0], nil)
				}
				buf, _, _, _ = m.EvalScalar("cosine_distance", buf[:0], args)
				if i%50 == 0 {
					_, _ = m.Snapshot()
					_ = m.Installed()
					_ = m.Available()
				}
			}
		}()
	}

	// Concurrent DDL writers toggling citext and pg_trgm.
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			extName := "citext"
			if id == 1 {
				extName = "pg_trgm"
			}
			for i := 0; i < 100; i++ {
				_ = m.CreateExtension(extName, CreateOptions{IfNotExists: true})
				_ = m.DropExtensionIfExists(extName, false)
			}
		}(g)
	}
	wg.Wait()
}
