package driver

import (
	"fmt"
	"testing"
)

func TestSota6SnapCacheAndSeenHelpers(t *testing.T) {
	var cache fkSnapshotCache
	for i := range 12 {
		name := fmt.Sprintf("p%d", i)
		if _, ok := cache.lookup(name); ok {
			t.Fatalf("unexpected hit for %s", name)
		}
		cache.set(name, nil)
		if _, ok := cache.lookup(name); !ok {
			t.Fatalf("missing entry for %s", name)
		}
	}
	cache.close()

	var seen fkTableQueue
	for i := range 24 {
		k := fmt.Sprintf("k%d", i)
		if !seen.add(k) {
			t.Fatalf("dup on first add %s", k)
		}
		if seen.add(k) {
			t.Fatalf("missed dup %s", k)
		}
	}

	for i, name := range seen.names {
		if name != fmt.Sprintf("k%d", i) || seen.add(name) {
			t.Fatalf("duplicate or unordered closure entry %d: %s", i, name)
		}
	}
	if len(seen.names) != 24 {
		t.Fatalf("visited %d tables, want 24", len(seen.names))
	}

	var tuples fkTupleSet
	for i := range 24 {
		tk := fmt.Appendf(nil, "tuple-%02d", i)
		if !tuples.add(tk) {
			t.Fatalf("dup on first add %s", tk)
		}
		if tuples.add(tk) {
			t.Fatalf("missed dup %s", tk)
		}
	}
	// Oversized tuple past 512B arena must fall back to overflow cleanly.
	big := make([]byte, 600)
	for i := range big {
		big[i] = 'x'
	}
	if !tuples.add(big) || tuples.add(big) {
		t.Fatal("oversized tuple dedup failed")
	}
}

func TestSota6ZeroAllocs(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() {
		if !mutationPrefix("  Update foo set a = 1") || mutationPrefix("SELECT 1") {
			t.Fatal("bad mutationPrefix")
		}
	})
	if allocs != 0 {
		t.Fatalf("mutationPrefix allocs = %v, want 0", allocs)
	}

	p := newFKMutationPlan(nil, nil, ExprEnv{})
	defer p.close()
	tbl := &tempTable{
		name: "u",
		meta: &tableMeta{
			Indexes: []indexMeta{{Name: "u_code", Paths: []string{"/code"}, Unique: true}},
		},
	}
	p.recordEdit("u", "1", nil, []byte(`{"id":1,"code":"a"}`), false, false)
	p.recordEdit("u", "2", nil, []byte(`{"id":2,"code":"b"}`), false, false)
	p.recordEdit("u", "3", nil, []byte(`{"id":3,"code":"c"}`), false, false)
	p.recordEdit("u", "4", nil, []byte(`{"id":4,"code":"d"}`), false, false)
	allocs = testing.AllocsPerRun(100, func() {
		if err := p.validateUniqueOverlay(tbl); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("validateUniqueOverlay(4 rows) allocs = %v, want 0", allocs)
	}
}

func TestSota6MutationPrefixParity(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"", false},
		{"UPDATE", false},
		{"UPDATE t SET a=1", true},
		{"  dElEtE FROM t", true},
		{"\tInSeRt INTO t VALUES (1)", true},
		{"SELECT * FROM t", false},
		{"UPDATES t", true},
	}
	for _, tc := range cases {
		if got := mutationPrefix(tc.in); got != tc.want {
			t.Fatalf("mutationPrefix(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestFKTablePlanThresholdsAndReuse(t *testing.T) {
	p := newFKMutationPlan(nil, nil, ExprEnv{})
	// Cross the 4-table index threshold (6 tables) and the 8-edit bytemap threshold (12 edits on t0).
	tables := []string{"t0", "t1", "t2", "t3", "t4", "t5"}
	for _, name := range tables {
		p.recordEdit(name, "k0", nil, []byte(`{"v":0}`), false, false)
	}
	if p.tableIdx == nil || p.tableIdx.Len() != len(tables) {
		t.Fatalf("expected tableIdx with %d entries, got %v", len(tables), p.tableIdx)
	}
	for i := 1; i < 12; i++ {
		key := "k" + string(rune('a'+i))
		p.recordEdit("t0", key, nil, []byte(`{"v":1}`), false, false)
	}
	// Update an existing edit after indexing is active.
	p.recordEdit("t0", "k0", nil, []byte(`{"v":99}`), false, false)
	tp0 := p.tablePlan("t0")
	if tp0 == nil || tp0.Len() != 12 {
		t.Fatalf("t0 Len = %v, want 12", tp0)
	}
	if tp0.editIdx == nil || tp0.editIdx.Len() != 12 {
		t.Fatalf("expected t0 editIdx with 12 entries")
	}
	if got := string(tp0.Key(0)); got != "k0" {
		t.Fatalf("t0 Key(0) = %q, want k0", got)
	}
	if idx := tp0.findEditString("k0"); idx != 0 || string(tp0.edits[idx].newDoc) != `{"v":99}` {
		t.Fatalf("updated k0 mismatch: idx=%d doc=%q", idx, tp0.edits[idx].newDoc)
	}
	// Ensure reset clears all state cleanly for pool reuse.
	p.close()

	p2 := newFKMutationPlan(nil, nil, ExprEnv{})
	defer p2.close()
	indexLen := 0
	if p2.tableIdx != nil {
		indexLen = p2.tableIdx.Len()
	}
	if p2.hasDirtyTables() || len(p2.tables) != 0 || indexLen != 0 {
		t.Fatalf("reused plan not clean: tables=%d tableIdx=%d", len(p2.tables), indexLen)
	}
}

func TestFKCommitTableLookup(t *testing.T) {
	var dirty [17]commitDirtyTable
	for i := range dirty {
		name := fmt.Sprintf("table_%02d", i)
		dirty[i] = commitDirtyTable{name: name, state: &txTable{name: name}}
	}
	for _, count := range []int{0, 1, 4, 5, 8, 9, len(dirty)} {
		plan := newFKMutationPlan(nil, nil, ExprEnv{})
		plan.bindCommitTables(dirty[:count])
		for i, table := range dirty {
			var want *txWriteSet
			if i < count {
				want = &table.state.writes
			}
			if got := plan.txPending(table.name); got != want {
				t.Fatalf("commit of %d tables: lookup %s = %p, want %p", count, table.name, got, want)
			}
		}
		if got := plan.txPending("table_00a"); got != nil {
			t.Fatalf("commit of %d tables included an unrelated write set", count)
		}
		plan.close()
	}
	plan := newFKMutationPlan(nil, nil, ExprEnv{})
	defer plan.close()
	if n := testing.AllocsPerRun(100, func() {
		plan.bindCommitTables(dirty[:8])
		if plan.txPending("table_06") != &dirty[6].state.writes {
			t.Fatal("missing write set")
		}
	}); n != 0 {
		t.Fatalf("small commit lookup allocated %.2f times", n)
	}
}
