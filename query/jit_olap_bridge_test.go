package query

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pipe"
)

type starJITFixture struct {
	factRows    int
	factRegion  []uint32
	factCat     []uint32
	factChan    []uint32
	factProd    []uint32
	dimRegion   []uint32
	dimCat      []uint32
	dimChan     []uint32
	dimProd     []uint32
	regBase     []uint64
	catBase     []uint64
	chanBase    []uint64
	prodBase    []uint64
	cols        [exprjit.MaxCols][]int64
	nulls       [exprjit.MaxCols][]uint64
	survMask    []uint64
	survCount   int
	tree        *pipe.JoinTree
	allSurvTree *pipe.JoinTree
}

func buildStarJITFixture(factRows int, withNulls bool, allSurvive bool) *starJITFixture {
	rng := rand.New(rand.NewPCG(20261223, 505))
	const (
		nRegion = 32
		nCat    = 64
		nChan   = 16
		nProd   = 256
	)
	f := &starJITFixture{
		factRows:   factRows,
		factRegion: make([]uint32, factRows),
		factCat:    make([]uint32, factRows),
		factChan:   make([]uint32, factRows),
		factProd:   make([]uint32, factRows),
		dimRegion:  make([]uint32, nRegion),
		dimCat:     make([]uint32, nCat),
		dimChan:    make([]uint32, nChan),
		dimProd:    make([]uint32, nProd),
		regBase:    make([]uint64, (nRegion+63)>>6),
		catBase:    make([]uint64, (nCat+63)>>6),
		chanBase:   make([]uint64, (nChan+63)>>6),
		prodBase:   make([]uint64, (nProd+63)>>6),
		survMask:   make([]uint64, (factRows+63)>>6),
	}
	for i := range nRegion {
		f.dimRegion[i] = uint32(i)
		if allSurvive || i%2 == 0 {
			f.regBase[i>>6] |= 1 << uint(i&63)
		}
	}
	for i := range nCat {
		f.dimCat[i] = uint32(i)
		if allSurvive || i < 32 {
			f.catBase[i>>6] |= 1 << uint(i&63)
		}
	}
	for i := range nChan {
		f.dimChan[i] = uint32(i)
		if allSurvive || i < 12 {
			f.chanBase[i>>6] |= 1 << uint(i&63)
		}
	}
	for i := range nProd {
		f.dimProd[i] = uint32(i)
		if allSurvive || i%4 != 3 {
			f.prodBase[i>>6] |= 1 << uint(i&63)
		}
	}
	for c := range 3 {
		f.cols[c] = make([]int64, factRows)
		if withNulls {
			f.nulls[c] = make([]uint64, (factRows+63)>>6)
		}
	}
	for r := range factRows {
		reg := uint32((r*5 + rng.IntN(3)) % nRegion)
		cat := uint32((r*7 + rng.IntN(5)) % nCat)
		ch := uint32((r*3 + rng.IntN(2)) % nChan)
		pr := uint32((r*11 + rng.IntN(7)) % nProd)
		f.factRegion[r] = reg
		f.factCat[r] = cat
		f.factChan[r] = ch
		f.factProd[r] = pr
		// c0 = qty/price, c1 = delta/flag, c2 = group code [0..63]
		f.cols[0][r] = int64((r*37 + 1) % 600)
		f.cols[1][r] = int64((r*37 + 13) % 600)
		f.cols[2][r] = int64(cat) // aligned to category code 0..63
		if withNulls && rng.IntN(16) == 0 {
			f.nulls[0][r>>6] |= 1 << uint(r&63)
		}
		if withNulls && rng.IntN(20) == 0 {
			f.nulls[1][r>>6] |= 1 << uint(r&63)
		}
		if withNulls && rng.IntN(32) == 0 {
			f.nulls[2][r>>6] |= 1 << uint(r&63)
		}
		if (f.regBase[reg>>6]&(1<<uint(reg&63))) != 0 &&
			(f.catBase[cat>>6]&(1<<uint(cat&63))) != 0 &&
			(f.chanBase[ch>>6]&(1<<uint(ch&63))) != 0 &&
			(f.prodBase[pr>>6]&(1<<uint(pr&63))) != 0 {
			f.survMask[r>>6] |= 1 << uint(r&63)
			f.survCount++
		}
	}

	factRel := pipe.NewJoinRelation("facts", 64, [][]uint32{f.factRegion, f.factCat, f.factChan, f.factProd}, nil)
	rRel := pipe.NewJoinRelation("dim_region", 64, [][]uint32{f.dimRegion}, f.regBase)
	cRel := pipe.NewJoinRelation("dim_category", 64, [][]uint32{f.dimCat}, f.catBase)
	chRel := pipe.NewJoinRelation("dim_channel", 64, [][]uint32{f.dimChan}, f.chanBase)
	pRel := pipe.NewJoinRelation("dim_product", 64, [][]uint32{f.dimProd}, f.prodBase)
	f.tree = &pipe.JoinTree{
		Relations: []*pipe.JoinRelation{factRel, rRel, cRel, chRel, pRel},
		Edges: []pipe.JoinEdge{
			{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0},
			{Parent: 0, ParentCol: 1, Child: 2, ChildCol: 0},
			{Parent: 0, ParentCol: 2, Child: 3, ChildCol: 0},
			{Parent: 0, ParentCol: 3, Child: 4, ChildCol: 0},
		},
		Root: 0,
	}
	return f
}

func makeStarCompoundProgram() *exprjit.Program {
	// WHERE (c0*3 + c1 > 100) AND (c2 BETWEEN 4 AND 48)
	// AGG: MIN/MAX/SUM/COUNT(CASE WHEN c1 >= 0 THEN c0 + c1 ELSE c0 - c1 END)
	return &exprjit.Program{
		NumCols: 3,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(3),
			exprjit.Binary(exprjit.OpMul, 0, 1),
			exprjit.ColRef(1),
			exprjit.Binary(exprjit.OpAdd, 2, 3),
			exprjit.ConstI64(100),
			exprjit.Binary(exprjit.OpGt, 4, 5),
			exprjit.ColRef(2),
			exprjit.ConstI64(4),
			exprjit.ConstI64(48),
			exprjit.Ternary(exprjit.OpBetween, 7, 8, 9),
			exprjit.Binary(exprjit.OpAnd, 6, 10),
			exprjit.ConstI64(0),
			exprjit.Binary(exprjit.OpGe, 3, 12),
			exprjit.Binary(exprjit.OpAdd, 0, 3),
			exprjit.Binary(exprjit.OpSub, 0, 3),
			exprjit.Ternary(exprjit.OpSelect, 13, 14, 15),
		},
		FilterNode: 11,
		ValueNode:  16,
		Sink:       exprjit.SinkMinMaxSumCount,
	}
}

func makeStarGroupSumProgram() *exprjit.Program {
	return &exprjit.Program{
		NumCols: 3,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ColRef(1),
			exprjit.ConstI64(0),
			exprjit.Binary(exprjit.OpGt, 1, 2),
		},
		FilterNode: 3,
		ValueNode:  0,
		GroupCol:   2,
		MaxGroups:  64,
		Sink:       exprjit.SinkGroupCodeSum,
	}
}

func makeStarFilterIdxProgram() *exprjit.Program {
	return &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(50),
			exprjit.Binary(exprjit.OpGt, 0, 1),
			exprjit.ColRef(1),
			exprjit.ConstI64(10),
			exprjit.ConstI64(200),
			exprjit.Ternary(exprjit.OpBetween, 3, 4, 5),
			exprjit.Binary(exprjit.OpAnd, 2, 6),
		},
		FilterNode: 7,
		ValueNode:  -1,
		Sink:       exprjit.SinkFilterIndices,
	}
}

func TestStarOLAPJITParityAndZeroAllocs(t *testing.T) {
	pAgg := makeStarCompoundProgram()
	pGrp := makeStarGroupSumProgram()
	pIdx := makeStarFilterIdxProgram()

	for _, tc := range []struct {
		name       string
		withNulls  bool
		allSurvive bool
	}{
		{"NoNull_Selective", false, false},
		{"Nullable_Selective", true, false},
		{"NoNull_ZeroCopyAllSurvive", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildStarJITFixture(4096, tc.withNulls, tc.allSurvive)
			eng, err := NewStarJITEngine(fx.tree, 0, 3, fx.cols, fx.nulls, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = eng.Close() }()

			var scJIT, scRef StarJITScratch

			// 1. Compound FilterAgg vs brute-force SQL oracle (plus interpreted).
			rAgg, err := ExecuteStarFilterAggJIT(eng, pAgg, &scJIT)
			if err != nil {
				t.Fatal(err)
			}
			rAggRef, err := ExecuteStarJITInterpreted(eng, pAgg, &scRef)
			if err != nil {
				t.Fatal(err)
			}
			if rAgg.SurvivingFactRows != fx.survCount || rAgg.Eval != rAggRef.Eval {
				t.Fatalf("FilterAgg mismatch: got=%+v (surv=%d) want=%+v (surv=%d)", rAgg.Eval, rAgg.SurvivingFactRows, rAggRef.Eval, fx.survCount)
			}
			if exprjit.NativeJITSupported() && !rAgg.UsedNativeJIT && rAgg.SurvivingFactRows > 0 {
				// Promote on repeated calls if selective surviving < JITPromoteRows.
				for range JITPromoteHits {
					rAgg, err = ExecuteStarFilterAggJIT(eng, pAgg, &scJIT)
					if err != nil {
						t.Fatal(err)
					}
				}
				if !rAgg.UsedNativeJIT {
					t.Fatalf("expected native JIT promotion on FilterAgg")
				}
			}

			// Brute-force oracle for FilterAgg.
			var bf exprjit.EvalResult
			isNull := func(c, r int) bool {
				return len(fx.nulls[c]) > 0 && (fx.nulls[c][r>>6]&(1<<uint(r&63))) != 0
			}
			for r := range fx.factRows {
				if fx.survMask[r>>6]&(1<<uint(r&63)) == 0 {
					continue
				}
				if isNull(0, r) || isNull(1, r) || isNull(2, r) {
					continue
				}
				c0, c1, c2 := fx.cols[0][r], fx.cols[1][r], fx.cols[2][r]
				if !(c0*3+c1 > 100 && c2 >= 4 && c2 <= 48) {
					continue
				}
				v := c0 - c1
				if c1 >= 0 {
					v = c0 + c1
				}
				bf.Sum += v
				if !bf.HasMin {
					bf.Min, bf.Max, bf.HasMin = v, v, true
				} else {
					if v < bf.Min {
						bf.Min = v
					}
					if v > bf.Max {
						bf.Max = v
					}
				}
				bf.Count++
			}
			if rAgg.Eval != bf {
				t.Fatalf("FilterAgg brute-force mismatch: got=%+v want=%+v", rAgg.Eval, bf)
			}

			// 2. GroupSum parity vs interpreted & brute-force.
			var rGrp StarJITResult
			for range JITPromoteHits {
				rGrp, err = ExecuteStarGroupSumJIT(eng, pGrp, &scJIT)
				if err != nil {
					t.Fatal(err)
				}
			}
			rGrpRef, err := ExecuteStarJITInterpreted(eng, pGrp, &scRef)
			if err != nil {
				t.Fatal(err)
			}
			if rGrp.Eval != rGrpRef.Eval ||
				!slices.Equal(scJIT.GroupSums[:64], scRef.GroupSums[:64]) ||
				!slices.Equal(scJIT.GroupCounts[:64], scRef.GroupCounts[:64]) {
				t.Fatalf("GroupSum mismatch: jit=%+v ref=%+v", rGrp.Eval, rGrpRef.Eval)
			}

			// 3. FilterIdx parity (including original fact RowID remapping).
			var rIdx StarJITResult
			for range JITPromoteHits {
				rIdx, err = ExecuteStarFilterIdxJIT(eng, pIdx, &scJIT)
				if err != nil {
					t.Fatal(err)
				}
			}
			rIdxRef, err := ExecuteStarJITInterpreted(eng, pIdx, &scRef)
			if err != nil {
				t.Fatal(err)
			}
			if rIdx.Eval != rIdxRef.Eval ||
				!slices.Equal(scJIT.OutIndices[:rIdx.Eval.Count], scRef.OutIndices[:rIdxRef.Eval.Count]) {
				t.Fatalf("FilterIdx mismatch: jit=%d ref=%d", rIdx.Eval.Count, rIdxRef.Eval.Count)
			}
			var wantIDs []uint32
			for r := range fx.factRows {
				if fx.survMask[r>>6]&(1<<uint(r&63)) == 0 {
					continue
				}
				if isNull(0, r) || isNull(1, r) {
					continue
				}
				if fx.cols[0][r] > 50 && fx.cols[1][r] >= 10 && fx.cols[1][r] <= 200 {
					wantIDs = append(wantIDs, uint32(r))
				}
			}
			if !slices.Equal(scJIT.OutIndices[:rIdx.Eval.Count], wantIDs) {
				t.Fatalf("FilterIdx brute-force IDs mismatch: got len=%d want len=%d", rIdx.Eval.Count, len(wantIDs))
			}

			// Strict warm 0.00 allocs/run gates across all 3 entrypoints.
			if a := alloctest.PerRun(20, func() {
				_, _ = ExecuteStarFilterAggJIT(eng, pAgg, &scJIT)
			}); a != 0 {
				t.Fatalf("ExecuteStarFilterAggJIT warm allocs = %v, want 0", a)
			}
			if a := alloctest.PerRun(20, func() {
				_, _ = ExecuteStarGroupSumJIT(eng, pGrp, &scJIT)
			}); a != 0 {
				t.Fatalf("ExecuteStarGroupSumJIT warm allocs = %v, want 0", a)
			}
			if a := alloctest.PerRun(20, func() {
				_, _ = ExecuteStarFilterIdxJIT(eng, pIdx, &scJIT)
			}); a != 0 {
				t.Fatalf("ExecuteStarFilterIdxJIT warm allocs = %v, want 0", a)
			}
		})
	}
}

func BenchmarkStarOLAPJIT131k(b *testing.B) {
	const factRows = 131072
	fx := buildStarJITFixture(factRows, false, true)
	eng, err := NewStarJITEngine(fx.tree, 0, 3, fx.cols, fx.nulls, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	pAgg := makeStarCompoundProgram()
	pGrp := makeStarGroupSumProgram()
	pIdx := makeStarFilterIdxProgram()
	var sc StarJITScratch
	// Warm up JIT promotion and scratch buffers.
	for range JITPromoteHits {
		_, _ = ExecuteStarFilterAggJIT(eng, pAgg, &sc)
		_, _ = ExecuteStarGroupSumJIT(eng, pGrp, &sc)
		_, _ = ExecuteStarFilterIdxJIT(eng, pIdx, &sc)
	}
	c0, c1, c2 := fx.cols[0], fx.cols[1], fx.cols[2]
	gSum := make([]int64, 64)
	gCnt := make([]uint64, 64)
	outIdx := make([]uint32, factRows)

	b.Run("FilterAgg_Interpreted", func(b *testing.B) {
		for range b.N {
			_, _ = ExecuteStarJITInterpreted(eng, pAgg, &sc)
		}
	})
	b.Run("FilterAgg_GoClosure", func(b *testing.B) {
		for range b.N {
			_, _ = pipe.ReduceInto(fx.tree, &sc.Pipe)
			mask := sc.Pipe.LiveRows[0]
			var sum, mn, mx int64
			var cnt uint64
			var hasMin bool
			for wi, w := range mask {
				base := wi * 64
				for i := range 64 {
					if w&(1<<uint(i)) == 0 {
						continue
					}
					r := base + i
					if r >= factRows {
						break
					}
					a, b1, c := c0[r], c1[r], c2[r]
					if a*3+b1 > 100 && c >= 4 && c <= 48 {
						v := a - b1
						if b1 >= 0 {
							v = a + b1
						}
						sum += v
						if !hasMin {
							mn, mx, hasMin = v, v, true
						} else {
							if v < mn {
								mn = v
							}
							if v > mx {
								mx = v
							}
						}
						cnt++
					}
				}
			}
			_ = sum + mn + mx + int64(cnt)
		}
	})
	b.Run("FilterAgg_StarJIT", func(b *testing.B) {
		for range b.N {
			_, _ = ExecuteStarFilterAggJIT(eng, pAgg, &sc)
		}
	})

	b.Run("GroupSum_Interpreted", func(b *testing.B) {
		for range b.N {
			_, _ = ExecuteStarJITInterpreted(eng, pGrp, &sc)
		}
	})
	b.Run("GroupSum_GoClosure", func(b *testing.B) {
		for range b.N {
			_, _ = pipe.ReduceInto(fx.tree, &sc.Pipe)
			mask := sc.Pipe.LiveRows[0]
			clear(gSum)
			clear(gCnt)
			for wi, w := range mask {
				base := wi * 64
				for i := range 64 {
					if w&(1<<uint(i)) == 0 {
						continue
					}
					r := base + i
					if r >= factRows {
						break
					}
					if c1[r] > 0 {
						g := uint64(c2[r])
						if g < 64 {
							gSum[g] += c0[r]
							gCnt[g]++
						}
					}
				}
			}
		}
	})
	b.Run("GroupSum_StarJIT", func(b *testing.B) {
		for range b.N {
			_, _ = ExecuteStarGroupSumJIT(eng, pGrp, &sc)
		}
	})

	b.Run("FilterIdx_Interpreted", func(b *testing.B) {
		for range b.N {
			_, _ = ExecuteStarJITInterpreted(eng, pIdx, &sc)
		}
	})
	b.Run("FilterIdx_GoClosure", func(b *testing.B) {
		for range b.N {
			_, _ = pipe.ReduceInto(fx.tree, &sc.Pipe)
			mask := sc.Pipe.LiveRows[0]
			cnt := 0
			for wi, w := range mask {
				base := wi * 64
				for i := range 64 {
					if w&(1<<uint(i)) == 0 {
						continue
					}
					r := base + i
					if r >= factRows {
						break
					}
					if c0[r] > 50 && c1[r] >= 10 && c1[r] <= 200 {
						outIdx[cnt] = uint32(r)
						cnt++
					}
				}
			}
		}
	})
	b.Run("FilterIdx_StarJIT", func(b *testing.B) {
		for range b.N {
			_, _ = ExecuteStarFilterIdxJIT(eng, pIdx, &sc)
		}
	})
}
