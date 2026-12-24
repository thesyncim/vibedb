package driver

import (
	"fmt"
	"testing"
)

func TestSota6SnapCacheAndSeenHelpers(t *testing.T) {
	var cache sota6SnapCache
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

	var seen sota6SeenStrings
	for i := range 24 {
		k := fmt.Sprintf("k%d", i)
		if !seen.add(k) {
			t.Fatalf("dup on first add %s", k)
		}
		if seen.add(k) {
			t.Fatalf("missed dup %s", k)
		}
	}

	var tuples sota6SeenTuples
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
	p.edits["u"] = map[string]*fkPlannedEdit{
		"1": {newDoc: []byte(`{"id":1,"code":"a"}`)},
		"2": {newDoc: []byte(`{"id":2,"code":"b"}`)},
		"3": {newDoc: []byte(`{"id":3,"code":"c"}`)},
		"4": {newDoc: []byte(`{"id":4,"code":"d"}`)},
	}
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
