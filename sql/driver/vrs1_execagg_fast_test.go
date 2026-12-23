package driver

import (
	"math"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func makeBenchVRS1Rows(keys, vals []int64) *vrs1Rows {
	r := &vrs1Rows{
		workCols: []vrs1ColBuf{
			{kind: durable.TypedColInt64, ints: keys},
			{kind: durable.TypedColInt64, ints: vals},
		},
		aggWorkIdx:  []int{-1, 1, 1, -1},
		aggGroupCol: 0,
		plan: vrs1QueryPlan{
			hasGroupBy: true,
			groupCol:   0,
			groupKind:  durable.TypedColInt64,
			aggOutputs: []vrs1AggOutput{
				{agg: sqlast.AggNone, col: 0, colKind: durable.TypedColInt64},
				{agg: sqlast.AggSum, col: 1, colKind: durable.TypedColInt64},
				{agg: sqlast.AggAvg, col: 1, colKind: durable.TypedColInt64},
				{agg: sqlast.AggCount, col: -1},
			},
		},
	}
	r.numAggOutputs = len(r.plan.aggOutputs)
	return r
}

func TestVRS1ExecAggInt64GroupFastParityAndBackfill(t *testing.T) {
	const n = 4096
	keys := make([]int64, n)
	vals := make([]int64, n)
	for i := range n {
		switch {
		case i == 2500:
			keys[i] = -7 // forces backfill from direct array to hash table
		case i == 2501:
			keys[i] = 5000 // stays on hash table
		default:
			keys[i] = int64((i * 13) % 200)
		}
		vals[i] = int64((i*37)%1000) - 250
	}

	// Reference brute-force aggregation.
	wantSum := make(map[int64]int64)
	wantCnt := make(map[int64]int64)
	for i := range n {
		wantSum[keys[i]] += vals[i]
		wantCnt[keys[i]]++
	}

	r := makeBenchVRS1Rows(keys, vals)
	r.resetGroupTable(true)
	nextRow, handled, err := r.execAggInt64GroupFast(r.plan, 0, n)
	if err != nil {
		t.Fatalf("execAggInt64GroupFast err: %v", err)
	}
	if handled || nextRow != 2500 {
		t.Fatalf("expected backfill handoff at row 2500, got handled=%v nextRow=%d", handled, nextRow)
	}
	// Finish remaining rows using generic ensureGroup path.
	for row := nextRow; row < n; row++ {
		gi := r.ensureGroup(vrs1GroupKey{i64: keys[row]}, durable.TypedColInt64, nil)
		base := gi * r.numAggOutputs
		r.groupAggs[base+1].count++
		r.groupAggs[base+1].sumI64 += vals[row]
		r.groupAggs[base+1].hasVal = true
		r.groupAggs[base+2].count++
		r.groupAggs[base+2].sumI64 += vals[row]
		r.groupAggs[base+2].hasVal = true
		r.groupAggs[base+3].count++
	}
	if r.numGroups != len(wantSum) {
		t.Fatalf("groups=%d want=%d", r.numGroups, len(wantSum))
	}
	for gi := range r.numGroups {
		k := r.groupKeys[gi].i64
		base := gi * r.numAggOutputs
		if r.groupAggs[base+1].sumI64 != wantSum[k] || r.groupAggs[base+3].count != wantCnt[k] {
			t.Fatalf("group %d mismatch: got=(sum=%d,cnt=%d) want=(sum=%d,cnt=%d)",
				k, r.groupAggs[base+1].sumI64, r.groupAggs[base+3].count, wantSum[k], wantCnt[k])
		}
	}

	// Direct-only path (keys strictly in [0, 200)) + warm 0.00 allocs/run.
	for i := range n {
		keys[i] = int64((i * 13) % 200)
	}
	r.resetGroupTable(true)
	if _, handled, err := r.execAggInt64GroupFast(r.plan, 0, n); err != nil || !handled {
		t.Fatalf("direct fast path failed: handled=%v err=%v", handled, err)
	}
	if a := testing.AllocsPerRun(50, func() {
		r.resetGroupTable(true)
		_, _, _ = r.execAggInt64GroupFast(r.plan, 0, n)
	}); a != 0 {
		t.Fatalf("execAggInt64GroupFast warm allocs = %v, want 0", a)
	}

	// Overflow guard parity.
	ovKeys := []int64{1, 1}
	ovVals := []int64{math.MaxInt64, 1}
	ro := makeBenchVRS1Rows(ovKeys, ovVals)
	ro.resetGroupTable(true)
	if _, _, err := ro.execAggInt64GroupFast(ro.plan, 0, 2); err != durable.ErrTableVRS1Schema {
		t.Fatalf("expected ErrTableVRS1Schema on int64 overflow, got %v", err)
	}
}

func BenchmarkVRS1ExecAggGroupBy10k(b *testing.B) {
	const n = 10_000
	keys := make([]int64, n)
	vals := make([]int64, n)
	for i := range n {
		keys[i] = int64((i*13)%200 + 1)
		vals[i] = int64((i * 37) % 1000)
	}
	r := makeBenchVRS1Rows(keys, vals)
	r.resetGroupTable(true)
	_, _, _ = r.execAggInt64GroupFast(r.plan, 0, n)

	b.Run("DirectFast", func(b *testing.B) {
		for range b.N {
			r.resetGroupTable(true)
			_, _, _ = r.execAggInt64GroupFast(r.plan, 0, n)
		}
	})
	b.Run("GenericHash", func(b *testing.B) {
		for range b.N {
			r.resetGroupTable(true)
			for row := range n {
				gi := r.ensureGroup(vrs1GroupKey{i64: keys[row]}, durable.TypedColInt64, nil)
				base := gi * r.numAggOutputs
				a1 := &r.groupAggs[base+1]
				a1.count++
				a1.sumI64 += vals[row]
				a1.hasVal = true
				a2 := &r.groupAggs[base+2]
				a2.count++
				a2.sumI64 += vals[row]
				a2.hasVal = true
				r.groupAggs[base+3].count++
			}
		}
	})
}
