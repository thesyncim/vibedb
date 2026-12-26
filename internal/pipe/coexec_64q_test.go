package pipe

import (
	"errors"
	"math"
	"math/rand"
	"testing"
)

func independentOracle(queries []CoExecQuery, batch *CoExecBatch) ([]CoExecScalarResult, [][]uint64, [][]int64, int64) {
	scalars := make([]CoExecScalarResult, len(queries))
	gCounts := make([][]uint64, len(queries))
	gSums := make([][]int64, len(queries))
	var bytesRead int64
	n := batch.Rows
	for qi, q := range queries {
		res := CoExecScalarResult{Min: math.MaxInt64, Max: math.MinInt64}
		var gc []uint64
		var gs []int64
		if q.Sink == CoExecSinkGroupSum {
			sz := batch.CodeCols[q.GroupCol].Card + 1
			gc = make([]uint64, sz)
			gs = make([]int64, sz)
			bytesRead += int64(n) * 2
		}
		for _, pr := range q.Preds {
			if pr.Kind == CoExecColCode {
				bytesRead += int64(n) * 2
			} else {
				bytesRead += int64(n) * 8
			}
		}
		bytesRead += int64(n) * 8
		for row := range n {
			ok := true
			for _, pr := range q.Preds {
				if pr.Op == CoExecPredTrue {
					continue
				}
				if pr.Kind == CoExecColCode {
					c := &batch.CodeCols[pr.Col]
					if c.Valid != nil && (c.Valid[row>>6]&(uint64(1)<<uint(row&63))) == 0 {
						ok = false
						break
					}
					if !evalCoExecPred(pr, int64(c.Codes[row])) {
						ok = false
						break
					}
				} else {
					c := &batch.IntCols[pr.Col]
					if c.Valid != nil && (c.Valid[row>>6]&(uint64(1)<<uint(row&63))) == 0 {
						ok = false
						break
					}
					if !evalCoExecPred(pr, c.Vals[row]) {
						ok = false
						break
					}
				}
			}
			if !ok {
				continue
			}
			vc := &batch.IntCols[q.ValCol]
			valOK := vc.Valid == nil || (vc.Valid[row>>6]&(uint64(1)<<uint(row&63))) != 0
			if q.Sink == CoExecSinkScalarAgg {
				res.CountAll++
				if valOK {
					v := vc.Vals[row]
					res.CountVal++
					res.Sum += v
					res.HasVal = true
					res.Min = min(res.Min, v)
					res.Max = max(res.Max, v)
				}
			} else if valOK {
				gCol := &batch.CodeCols[q.GroupCol]
				slot := gCol.Card
				if gCol.Valid == nil || (gCol.Valid[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
					slot = int(gCol.Codes[row])
				}
				gc[slot]++
				gs[slot] += vc.Vals[row]
			}
		}
		if !res.HasVal {
			res.Min, res.Max = 0, 0
		}
		scalars[qi] = res
		gCounts[qi] = gc
		gSums[qi] = gs
	}
	return scalars, gCounts, gSums, bytesRead
}

func make64MixedQueries() []CoExecQuery {
	qs := make([]CoExecQuery, 64)
	for q := range 64 {
		sink := CoExecSinkScalarAgg
		if q >= 48 {
			sink = CoExecSinkGroupSum
		}
		switch q % 8 {
		case 0: // Eq selective code
			qs[q] = CoExecQuery{Preds: []CoExecPred{{Kind: CoExecColCode, Col: 0, Op: CoExecPredEq, Lo: int64(q % 64)}}, Sink: sink, ValCol: 0, GroupCol: 1}
		case 1: // Between on int col (zone-map friendly)
			lo := int64((q * 17) % 1000)
			qs[q] = CoExecQuery{Preds: []CoExecPred{{Kind: CoExecColInt, Col: 1, Op: CoExecPredBetween, Lo: lo, Hi: lo + 40}}, Sink: sink, ValCol: 0, GroupCol: 1}
		case 2: // Gt on int col
			qs[q] = CoExecQuery{Preds: []CoExecPred{{Kind: CoExecColInt, Col: 1, Op: CoExecPredGt, Lo: int64(900 + q)}}, Sink: sink, ValCol: 0, GroupCol: 1}
		case 3: // Lt on int col
			qs[q] = CoExecQuery{Preds: []CoExecPred{{Kind: CoExecColInt, Col: 1, Op: CoExecPredLt, Lo: int64(10 + q)}}, Sink: sink, ValCol: 0, GroupCol: 1}
		case 4: // InMask on code col 0
			qs[q] = CoExecQuery{Preds: []CoExecPred{{Kind: CoExecColCode, Col: 0, Op: CoExecPredInMask, Mask: uint64(0x7) << uint(q%50)}}, Sink: sink, ValCol: 0, GroupCol: 1}
		case 5: // Combined code Eq AND int Between
			qs[q] = CoExecQuery{Preds: []CoExecPred{
				{Kind: CoExecColCode, Col: 0, Op: CoExecPredEq, Lo: int64(q % 32)},
				{Kind: CoExecColInt, Col: 1, Op: CoExecPredBetween, Lo: 100, Hi: 250},
			}, Sink: sink, ValCol: 0, GroupCol: 1}
		case 6: // Empty match (impossible predicate)
			qs[q] = CoExecQuery{Preds: []CoExecPred{{Kind: CoExecColInt, Col: 1, Op: CoExecPredEq, Lo: 999999}}, Sink: sink, ValCol: 0, GroupCol: 1}
		case 7: // Unfiltered (100% selectivity)
			qs[q] = CoExecQuery{Preds: []CoExecPred{{Kind: CoExecColCode, Col: 0, Op: CoExecPredTrue}}, Sink: sink, ValCol: 0, GroupCol: 1}
		}
	}
	return qs
}

func makeCoExecFixture(n int, withNulls bool) CoExecBatch {
	rng := rand.New(rand.NewSource(20261223))
	c0 := make([]uint16, n)
	c1 := make([]uint16, n)
	v0 := make([]int64, n)
	v1 := make([]int64, n)
	words := (n + 63) >> 6
	var vc0, vc1, vv0, vv1 []uint64
	if withNulls {
		vc0, vc1, vv0, vv1 = make([]uint64, words), make([]uint64, words), make([]uint64, words), make([]uint64, words)
	}
	for i := range n {
		c0[i] = uint16(rng.Intn(64))
		c1[i] = uint16(rng.Intn(16))
		v0[i] = int64(rng.Intn(2000) - 500)
		// Clustered by block so zone maps prune cleanly.
		v1[i] = int64((i/CoExecBlockRows)*10%1000 + rng.Intn(10))
		if withNulls {
			if rng.Intn(10) != 0 {
				vc0[i>>6] |= 1 << uint(i&63)
			}
			if rng.Intn(12) != 0 {
				vc1[i>>6] |= 1 << uint(i&63)
			}
			if rng.Intn(9) != 0 {
				vv0[i>>6] |= 1 << uint(i&63)
			}
			if rng.Intn(8) != 0 {
				vv1[i>>6] |= 1 << uint(i&63)
			}
		}
	}
	int1 := CoExecIntCol{Vals: v1, Valid: vv1}
	BuildIntZoneMaps(&int1)
	return CoExecBatch{
		Rows: n,
		CodeCols: []CoExecCodeCol{
			{Card: 64, Codes: c0, Valid: vc0},
			{Card: 16, Codes: c1, Valid: vc1},
		},
		IntCols: []CoExecIntCol{
			{Vals: v0, Valid: vv0},
			int1,
		},
	}
}

func TestCoExec64QExactParity(t *testing.T) {
	queries := make64MixedQueries()
	plan, err := CompileCoExec64Q(queries, []int{64, 16}, 2)
	if err != nil {
		t.Fatal(err)
	}
	var sc CoExec64QScratch
	for _, tc := range []struct {
		name      string
		n         int
		withNulls bool
	}{
		{"empty", 0, false},
		{"small_nonull", 137, false},
		{"small_nulls", 137, true},
		{"multiblock_nonull", 20000, false},
		{"multiblock_nulls", 20000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch := makeCoExecFixture(tc.n, tc.withNulls)
			if _, err := plan.Execute(&batch, &sc); err != nil {
				t.Fatal(err)
			}
			wantScalars, wantGC, wantGS, _ := independentOracle(queries, &batch)
			for q := range 64 {
				if queries[q].Sink == CoExecSinkScalarAgg {
					if sc.Scalars[q] != wantScalars[q] {
						t.Fatalf("q=%d scalar got=%+v want=%+v", q, sc.Scalars[q], wantScalars[q])
					}
				} else {
					base := q * sc.GroupStride
					for g := range len(wantGC[q]) {
						if sc.GroupCounts[base+g] != wantGC[q][g] || sc.GroupSums[base+g] != wantGS[q][g] {
							t.Fatalf("q=%d g=%d got=(%d,%d) want=(%d,%d)", q, g, sc.GroupCounts[base+g], sc.GroupSums[base+g], wantGC[q][g], wantGS[q][g])
						}
					}
				}
			}
		})
	}
}

func TestCoExec64QFailClosed(t *testing.T) {
	if _, err := CompileCoExec64Q(nil, []int{4}, 1); !errors.Is(err, ErrCoExecInvalid) {
		t.Fatalf("expected ErrCoExecInvalid for 0 queries, got %v", err)
	}
	tooMany := make([]CoExecQuery, CoExecMaxQueries+1)
	if _, err := CompileCoExec64Q(tooMany, []int{4}, 1); !errors.Is(err, ErrCoExecInvalid) {
		t.Fatalf("expected ErrCoExecInvalid for 65 queries, got %v", err)
	}
	plan, err := CompileCoExec64Q([]CoExecQuery{{Preds: []CoExecPred{{Kind: CoExecColCode, Col: 0, Op: CoExecPredEq, Lo: 1}}, ValCol: 0}}, []int{4}, 1)
	if err != nil {
		t.Fatal(err)
	}
	bad := CoExecBatch{
		Rows:     4,
		CodeCols: []CoExecCodeCol{{Card: 4, Codes: []uint16{0, 4, 1, 2}}},
		IntCols:  []CoExecIntCol{{Vals: []int64{1, 2, 3, 4}}},
	}
	var sc CoExec64QScratch
	if _, err := plan.Execute(&bad, &sc); !errors.Is(err, ErrCoExecInvalid) {
		t.Fatalf("expected out-of-range code error, got %v", err)
	}
}

func TestCoExec64QZoneMapBlockSkipping(t *testing.T) {
	batch := makeCoExecFixture(32768, false)
	// Query only hits values in [20, 30], which appear in very few clustered blocks.
	qs := make([]CoExecQuery, 64)
	for q := range 64 {
		qs[q] = CoExecQuery{
			Preds:  []CoExecPred{{Kind: CoExecColInt, Col: 1, Op: CoExecPredBetween, Lo: int64(20 + (q % 5)), Hi: int64(25 + (q % 5))}},
			Sink:   CoExecSinkScalarAgg,
			ValCol: 0,
		}
	}
	plan, err := CompileCoExec64Q(qs, []int{64, 16}, 2)
	if err != nil {
		t.Fatal(err)
	}
	var sc CoExec64QScratch
	st, err := plan.Execute(&batch, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if st.BlocksSkipped == 0 || st.BlocksSkipped >= st.BlocksTotal {
		t.Fatalf("expected partial block skipping, got skipped=%d total=%d", st.BlocksSkipped, st.BlocksTotal)
	}
	t.Logf("zone maps skipped %d / %d blocks", st.BlocksSkipped, st.BlocksTotal)
}

func TestCoExec64QZeroAllocsWarm(t *testing.T) {
	queries := make64MixedQueries()
	plan, err := CompileCoExec64Q(queries, []int{64, 16}, 2)
	if err != nil {
		t.Fatal(err)
	}
	batch := makeCoExecFixture(8192, false)
	var sc CoExec64QScratch
	if _, err := plan.Execute(&batch, &sc); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, err := plan.Execute(&batch, &sc); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("got %.2f allocs/run, want 0.00", allocs)
	}
}

func BenchmarkCoExec64QVsIndependent(b *testing.B) {
	const n = 1 << 20 // 1,048,576 rows
	batch := makeCoExecFixture(n, false)
	// Build 64 distinct code-column predicate queries across 1M rows (classic shared-scan workload).
	queries := make([]CoExecQuery, 64)
	for q := range 64 {
		queries[q] = CoExecQuery{
			Preds:  []CoExecPred{{Kind: CoExecColCode, Col: 0, Op: CoExecPredEq, Lo: int64(q)}},
			Sink:   CoExecSinkScalarAgg,
			ValCol: 0,
		}
	}
	plan, err := CompileCoExec64Q(queries, []int{64, 16}, 2)
	if err != nil {
		b.Fatal(err)
	}
	var sc CoExec64QScratch
	st, err := plan.Execute(&batch, &sc)
	if err != nil {
		b.Fatal(err)
	}
	_, _, _, oracleBytes := independentOracle(queries, &batch)

	b.Run("coexec_64q_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(st.BytesRead), "bytes_read/op")
		for range b.N {
			_, _ = plan.Execute(&batch, &sc)
		}
	})
	b.Run("independent_64x_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(oracleBytes), "bytes_read/op")
		for range b.N {
			_, _, _, _ = independentOracle(queries, &batch)
		}
	})
}

func TestCoExec64QDuplicateIntPredRejected(t *testing.T) {
	queries := []CoExecQuery{{
		Sink:   CoExecSinkScalarAgg,
		ValCol: 0,
		Preds: []CoExecPred{
			{Kind: CoExecColInt, Col: 0, Op: CoExecPredGt, Lo: 10},
			{Kind: CoExecColInt, Col: 0, Op: CoExecPredLt, Lo: 20},
		},
	}}
	if _, err := CompileCoExec64Q(queries, nil, 1); !errors.Is(err, ErrCoExecInvalid) {
		t.Fatalf("duplicate int predicate err = %v, want ErrCoExecInvalid", err)
	}
}
