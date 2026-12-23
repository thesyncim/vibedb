package planner

import (
	"bytes"
	"context"
	"testing"
)

func TestAppendCanonicalStatisticNumberZeroAllocsAndParity(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"0", "0"},
		{"-0.000", "0"},
		{"100", "1e2"},
		{"500", "5e2"},
		{"123.4500", "1.2345e2"},
		{"0.0042", "4.2e-3"},
		{"-1.5e+10", "-1.5e10"},
		{"1e-17", "1e-17"},
		{"9.99e17", "9.99e17"},
		// Exceeds int64 fast path (>17 exponent digits); must match big.Int path.
		{"1.25e100000000000000000000", "1.25e100000000000000000000"},
		{"12.5e-100000000000000000000", "1.25e-99999999999999999999"},
	}
	var dst [128]byte
	for _, tc := range cases {
		out, err := AppendCanonicalStatisticNumber(dst[:0], []byte(tc.in))
		if err != nil {
			t.Fatalf("AppendCanonicalStatisticNumber(%q) error: %v", tc.in, err)
		}
		if string(out) != tc.want {
			t.Fatalf("AppendCanonicalStatisticNumber(%q) = %q, want %q", tc.in, out, tc.want)
		}
	}
	sample := []byte("123.4500e-3")
	if allocs := testing.AllocsPerRun(500, func() {
		out, err := AppendCanonicalStatisticNumber(dst[:0], sample)
		if err != nil || len(out) == 0 {
			panic("AppendCanonicalStatisticNumber failed")
		}
	}); allocs != 0 {
		t.Fatalf("AppendCanonicalStatisticNumber allocs/run = %v, want 0", allocs)
	}
}

func TestMemoFlatIndexAndOptimizerCacheActiveZeroAllocs(t *testing.T) {
	memo := NewMemo(Limits{})
	root, err := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(100), RowBytes: ExactEstimate(64)})
	if err != nil {
		t.Fatal(err)
	}
	id1, added, err := memo.Add(root, Expression{Op: OpLogicalScan, Private: 1})
	if err != nil || !added {
		t.Fatalf("Add 1: id=%d added=%v err=%v", id1, added, err)
	}
	// Exact duplicate must be rejected.
	id2, added, err := memo.Add(root, Expression{Op: OpLogicalScan, Private: 1})
	if err != nil || added || id2 != id1 {
		t.Fatalf("dup Add: id=%d added=%v err=%v", id2, added, err)
	}
	// Intern identical expression+logical must reuse group and expr.
	ig, ie, err := memo.Intern(Expression{Op: OpLogicalScan, Private: 1}, LogicalProperties{Rows: ExactEstimate(100), RowBytes: ExactEstimate(64)})
	if err != nil || ig != root || ie != id1 {
		t.Fatalf("Intern dup: g=%d e=%d err=%v", ig, ie, err)
	}
	// Verify rollbackExploration rebuilds the flat index accurately.
	memo.rollbackExploration(1, 1, memo.payloadBytes, 0)
	if id3, added, err := memo.Add(root, Expression{Op: OpLogicalScan, Private: 1}); err != nil || added || id3 != id1 {
		t.Fatalf("post-rollback dup Add: id=%d added=%v err=%v", id3, added, err)
	}
	// Force flat index growth across multiple doublings.
	for i := range 200 {
		g, err := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(float64(i + 200))})
		if err != nil {
			t.Fatal(err)
		}
		if _, added, err := memo.Add(g, Expression{Op: OpLogicalScan, Private: PrivateID(i + 10)}); err != nil || !added {
			t.Fatalf("Add %d: added=%v err=%v", i, added, err)
		}
	}
	// Verify warm lookupCache/setCacheHead and pushActive/popActive do 0 allocs.
	var opt Optimizer
	opt.Memo = memo
	opt.cacheGen = 1
	opt.growCache(64)
	key := bestKey{group: root, hash: 0xdeadbeef}
	opt.setCacheHead(key, 7)
	req := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}}
	if allocs := testing.AllocsPerRun(500, func() {
		idx, ok := opt.lookupCache(key)
		if !ok || idx != 7 {
			panic("lookupCache miss")
		}
	}); allocs != 0 {
		t.Fatalf("lookupCache allocs/run = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		idx := opt.pushActive(key, req)
		opt.popActive(idx, key)
	}); allocs != 0 {
		t.Fatalf("pushActive/popActive allocs/run = %v, want 0", allocs)
	}

	// Verify activeStack -> active map overflow transition past depth 16 and unwind.
	var keys [24]bestKey
	var indices [24]uint32
	for i := range keys {
		keys[i] = bestKey{group: GroupID(i + 1), hash: uint64(i + 100)}
		indices[i] = opt.pushActive(keys[i], req)
	}
	if !opt.activeInMap || len(opt.active) != 24 {
		t.Fatalf("expected activeInMap=true len=24, got %v %d", opt.activeInMap, len(opt.active))
	}
	for i := len(keys) - 1; i >= 0; i-- {
		opt.popActive(indices[i], keys[i])
	}
	if opt.activeInMap || len(opt.active) != 0 || len(opt.activeEntries) != 0 {
		t.Fatalf("expected clean unwind, got inMap=%v mapLen=%d stackLen=%d", opt.activeInMap, len(opt.active), len(opt.activeEntries))
	}

	// Sanity check cache generation wraparound reset.
	opt.cacheGen = ^uint32(0)
	opt.Memo = NewMemo(Limits{})
	g, _ := opt.Memo.NewGroup(LogicalProperties{Rows: ExactEstimate(1)})
	_, _, _ = opt.Memo.Add(g, Expression{Op: OpTableScan, Private: 1})
	opt.Model = testModel{physical: map[PrivateID]testPhysical{
		1: {properties: req, cost: Cost{CPU: 1}},
	}}
	plan, err := opt.Optimize(context.Background(), g, req)
	if err != nil || plan == nil || !bytes.Equal([]byte(plan.Fingerprint()), []byte(plan.Fingerprint())) {
		t.Fatalf("Optimize after cacheGen wrap: plan=%v err=%v", plan, err)
	}
	if opt.cacheGen != 1 {
		t.Fatalf("expected cacheGen wrapped to 1, got %d", opt.cacheGen)
	}
}
