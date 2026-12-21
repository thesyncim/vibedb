package driver

import "testing"

func TestFKSnapshotOwnership(t *testing.T) {
	s := pagedProcedureSession(t, true, 1)
	db := s.conn.db
	db.mu.Lock()
	defer db.mu.Unlock()
	p := newFKMutationPlan(db, nil, ExprEnv{})
	defer p.close()
	first, err := p.getSnapshot("cursor_input")
	if err != nil || first == nil || first.Len() != 1 {
		t.Fatal(first, err)
	}
	p.closeSnapshots()
	if first.Len() != 0 {
		t.Fatal("plan retained a live snapshot")
	}
	allocs := testing.AllocsPerRun(100, func() {
		view, err := p.getSnapshot("cursor_input")
		if err != nil || view != first || view.Len() != 1 {
			t.Fatal("failed to rebind the plan snapshot", err)
		}
		again, err := p.getSnapshot("cursor_input")
		if err != nil || again != view {
			t.Fatal("duplicate snapshot", err)
		}
		p.closeSnapshots()
	})
	if allocs != 0 {
		t.Fatalf("warmed snapshot acquisition allocated %g times", allocs)
	}
}

func TestFKWriteOrder(t *testing.T) {
	p := newFKMutationPlan(nil, nil, ExprEnv{})
	defer p.close()
	p.recordEdit("a", "cancelled", nil, []byte("temp"), false, false)
	p.recordEdit("a", "cancelled", nil, nil, true, false)
	p.recordEdit("a", "removed", []byte("old"), nil, true, true)
	p.recordEdit("b", "created", nil, []byte("new"), false, false)
	w := fkWrites{plan: p}
	for _, table := range []string{"a", "b"} {
		key, doc, remove, ok := w.next(table)
		if !ok || (table == "a" && (!remove || string(key) != "removed")) ||
			(table == "b" && (remove || string(key) != "created" || string(doc) != "new")) {
			t.Fatal(table, string(key), string(doc), remove, ok)
		}
		if _, _, _, ok = w.next(table); ok {
			t.Fatal("unexpected extra mutation", table)
		}
	}
}
