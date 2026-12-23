package query

import (
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pipe"
)

// OLAPJITEngine bundles verified TieredExprExecutor programs for pure
// filter+arithmetic+aggregate analytical queries, falling back transparently
// to Tier-1 safe-Go interpretation under -tags nojit or unsupported platforms.
//
// Safe for concurrent read-only evaluation once constructed; zero background
// goroutines, zero unsafe, and 0 B/op, 0 allocs/op warm.
type OLAPJITEngine struct {
	exec        *TieredExprExecutor
	tpchQ1      *exprjit.Program
	tpchQ6      *exprjit.Program
	hitsQ1      *exprjit.Program
	hitsQ2A     *exprjit.Program
	hitsQ2B     *exprjit.Program
	hitsQ7      *exprjit.Program
	hitsQ7Multi *exprjit.Program
	hitsQ29     *exprjit.Program
	hitsQ23F    *exprjit.Program
	divYearSum  *exprjit.Program
	clampSum    *exprjit.Program
	nonNullCnt  *exprjit.Program
}

// NewOLAPJITEngine constructs and registers the verified expression DAGs in a
// bounded W^X code cache (default 4 MiB).
func NewOLAPJITEngine() *OLAPJITEngine {
	exec := NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)

	// TPCH-Q1 filter+sum: WHERE ship <= 19980902 (equiv 19980903 > ship), SUM(qty).
	// Formulated with OpGt and <= 5 nodes to hit ARM64 NEON 2-wide SIMD directly.
	// Cols: 0=ship, 1=qty.
	tpchQ1 := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpConstI64, Imm: 19980903, A: -1, B: -1, C: -1},
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpGt, A: 0, B: 1, C: -1},
			{Op: exprjit.OpColRef, Col: 1, A: -1, B: -1, C: -1},
		},
		FilterNode: 2,
		ValueNode:  3,
		GroupCol:   -1,
		Sink:       exprjit.SinkSumI64,
	}

	// TPCH-Q6: WHERE ship BETWEEN [19940101,19941231] AND disc BETWEEN [5,7] AND qty < 24,
	// SUM(ext * disc). Cols: 0=ship, 1=disc, 2=qty, 3=ext.
	tpchQ6 := &exprjit.Program{
		NumCols: 4,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},          // 0: ship
			{Op: exprjit.OpConstI64, Imm: 19940101, A: -1, B: -1, C: -1}, // 1: loDate
			{Op: exprjit.OpConstI64, Imm: 19941231, A: -1, B: -1, C: -1}, // 2: hiDate
			{Op: exprjit.OpBetween, A: 0, B: 1, C: 2},                    // 3: ship in range
			{Op: exprjit.OpColRef, Col: 1, A: -1, B: -1, C: -1},          // 4: disc
			{Op: exprjit.OpConstI64, Imm: 5, A: -1, B: -1, C: -1},        // 5: loDisc
			{Op: exprjit.OpConstI64, Imm: 7, A: -1, B: -1, C: -1},        // 6: hiDisc
			{Op: exprjit.OpBetween, A: 4, B: 5, C: 6},                    // 7: disc in range
			{Op: exprjit.OpAnd, A: 3, B: 7, C: -1},                       // 8: date && disc
			{Op: exprjit.OpColRef, Col: 2, A: -1, B: -1, C: -1},          // 9: qty
			{Op: exprjit.OpConstI64, Imm: 24, A: -1, B: -1, C: -1},       // 10: maxQty
			{Op: exprjit.OpLt, A: 9, B: 10, C: -1},                       // 11: qty < 24
			{Op: exprjit.OpAnd, A: 8, B: 11, C: -1},                      // 12: filter
			{Op: exprjit.OpColRef, Col: 3, A: -1, B: -1, C: -1},          // 13: ext
			{Op: exprjit.OpMul, A: 13, B: 4, C: -1},                      // 14: ext * disc
		},
		FilterNode: 12,
		ValueNode:  14,
		GroupCol:   -1,
		Sink:       exprjit.SinkSumI64,
	}

	// CB-Q1: SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0.
	hitsQ1 := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpConstI64, Imm: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpNe, A: 0, B: 1, C: -1},
		},
		FilterNode: 2,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkCount,
	}

	// CB-Q2: SUM(col0), COUNT(*) — reused for both AdvEngineID and ResolutionWidth.
	hitsQ2A := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
		},
		FilterNode: -1,
		ValueNode:  0,
		GroupCol:   -1,
		Sink:       exprjit.SinkSumI64,
	}
	hitsQ2B := hitsQ2A

	// CB-Q7: SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID.
	hitsQ7 := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpConstI64, Imm: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpNe, A: 0, B: 1, C: -1},
			{Op: exprjit.OpConstI64, Imm: 1, A: -1, B: -1, C: -1},
		},
		FilterNode: 2,
		ValueNode:  3,
		GroupCol:   0,
		MaxGroups:  16,
		Sink:       exprjit.SinkGroupCodeSum,
	}

	// CB-Q29: WHERE CounterID=62 AND EventDate BETWEEN [20130701,20130715] AND IsRefresh=0, SUM(ResWidth).
	// Cols: 0=CounterID, 1=EventDate, 2=IsRefresh, 3=ResWidth.
	hitsQ29 := &exprjit.Program{
		NumCols: 4,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},          // 0: cid
			{Op: exprjit.OpConstI64, Imm: 62, A: -1, B: -1, C: -1},       // 1: 62
			{Op: exprjit.OpEq, A: 0, B: 1, C: -1},                        // 2: cid == 62
			{Op: exprjit.OpColRef, Col: 1, A: -1, B: -1, C: -1},          // 3: ed
			{Op: exprjit.OpConstI64, Imm: 20130701, A: -1, B: -1, C: -1}, // 4: loDate
			{Op: exprjit.OpConstI64, Imm: 20130715, A: -1, B: -1, C: -1}, // 5: hiDate
			{Op: exprjit.OpBetween, A: 3, B: 4, C: 5},                    // 6: ed in range
			{Op: exprjit.OpAnd, A: 2, B: 6, C: -1},                       // 7: cid && ed
			{Op: exprjit.OpColRef, Col: 2, A: -1, B: -1, C: -1},          // 8: ref
			{Op: exprjit.OpConstI64, Imm: 0, A: -1, B: -1, C: -1},        // 9: 0
			{Op: exprjit.OpEq, A: 8, B: 9, C: -1},                        // 10: ref == 0
			{Op: exprjit.OpAnd, A: 7, B: 10, C: -1},                      // 11: filter
			{Op: exprjit.OpColRef, Col: 3, A: -1, B: -1, C: -1},          // 12: rw
		},
		FilterNode: 11,
		ValueNode:  12,
		GroupCol:   -1,
		Sink:       exprjit.SinkSumI64,
	}

	// CB-Q23 filter indices: WHERE GoogleFilterVals == 1.
	hitsQ23F := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpConstI64, Imm: 1, A: -1, B: -1, C: -1},
			{Op: exprjit.OpEq, A: 0, B: 1, C: -1},
		},
		FilterNode: 2,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkFilterIndices,
	}

	// CB-Q7 multi-agg: SELECT AdvEngineID, COUNT(*), SUM(rw), MIN(rw), MAX(rw)
	// WHERE AdvEngineID <> 0 GROUP BY AdvEngineID in ONE native pass.
	// Cols: 0=AdvEngineID, 1=ResolutionWidth.
	hitsQ7Multi := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpConstI64, Imm: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpNe, A: 0, B: 1, C: -1},
			{Op: exprjit.OpColRef, Col: 1, A: -1, B: -1, C: -1},
		},
		FilterNode: 2,
		ValueNode:  3,
		GroupCol:   0,
		MaxGroups:  16,
		Sink:       exprjit.SinkGroupMinMaxSumCount,
	}

	// Granlund-Montgomery signed magic-divide year sum: SUM(yyyymmdd / 10000).
	divYearSum := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpDivConst, Imm: 10000, A: 0, B: -1, C: -1},
		},
		FilterNode: -1,
		ValueNode:  1,
		GroupCol:   -1,
		Sink:       exprjit.SinkSumI64,
	}

	// Branchless LEAST/GREATEST clamp sum: SUM(GREATEST(lo, LEAST(hi, val))).
	// Cols: 0=val, nodes[1]=lo, nodes[2]=hi.
	clampSum := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpConstI64, Imm: 1024, A: -1, B: -1, C: -1},
			{Op: exprjit.OpConstI64, Imm: 1920, A: -1, B: -1, C: -1},
			{Op: exprjit.OpMin2, A: 0, B: 2, C: -1},
			{Op: exprjit.OpMax2, A: 3, B: 1, C: -1},
		},
		FilterNode: -1,
		ValueNode:  4,
		GroupCol:   -1,
		Sink:       exprjit.SinkSumI64,
	}

	// Non-null count via OpIsNotNull (constant 1 in NOT-NULL fast loops).
	nonNullCnt := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			{Op: exprjit.OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: exprjit.OpIsNotNull, A: 0, B: -1, C: -1},
		},
		FilterNode: 1,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkCount,
	}

	return &OLAPJITEngine{
		exec:        exec,
		tpchQ1:      tpchQ1,
		tpchQ6:      tpchQ6,
		hitsQ1:      hitsQ1,
		hitsQ2A:     hitsQ2A,
		hitsQ2B:     hitsQ2B,
		hitsQ7:      hitsQ7,
		hitsQ7Multi: hitsQ7Multi,
		hitsQ29:     hitsQ29,
		hitsQ23F:    hitsQ23F,
		divYearSum:  divYearSum,
		clampSum:    clampSum,
		nonNullCnt:  nonNullCnt,
	}
}

// Close releases any cached executable mappings.
func (e *OLAPJITEngine) Close() error {
	if e == nil || e.exec == nil {
		return nil
	}
	return e.exec.Close()
}

// EvalTPCHQ1FilterSum runs TPCH-Q1's filter+sum verification via native JIT (or interpreter fallback).
func (e *OLAPJITEngine) EvalTPCHQ1FilterSum(ship, qty []int64) (uint64, int64, error) {
	var in exprjit.EvalInput
	in.RowCount = len(ship)
	in.Cols[0] = ship
	in.Cols[1] = qty
	var res exprjit.EvalResult
	if err := e.exec.Eval(e.tpchQ1, &in, &res); err != nil {
		return 0, 0, err
	}
	return res.Count, res.Sum, nil
}

// EvalTPCHQ6 runs TPC-H Q6 via verified native JIT (or interpreter fallback).
func (e *OLAPJITEngine) EvalTPCHQ6(ship, disc, qty, ext []int64) (uint64, int64, error) {
	var in exprjit.EvalInput
	in.RowCount = len(ship)
	in.Cols[0] = ship
	in.Cols[1] = disc
	in.Cols[2] = qty
	in.Cols[3] = ext
	var res exprjit.EvalResult
	if err := e.exec.Eval(e.tpchQ6, &in, &res); err != nil {
		return 0, 0, err
	}
	return res.Count, res.Sum, nil
}

// EvalHitsQ1 runs ClickBench Q1 via verified native JIT (or interpreter fallback).
func (e *OLAPJITEngine) EvalHitsQ1(adv []int64) (uint64, error) {
	var in exprjit.EvalInput
	in.RowCount = len(adv)
	in.Cols[0] = adv
	var res exprjit.EvalResult
	if err := e.exec.Eval(e.hitsQ1, &in, &res); err != nil {
		return 0, err
	}
	return res.Count, nil
}

// EvalHitsQ2 runs ClickBench Q2 via verified native JIT (or interpreter fallback).
func (e *OLAPJITEngine) EvalHitsQ2(adv, resWidth []int64) (sumAdv, sumRes int64, cnt uint64, err error) {
	var inA exprjit.EvalInput
	inA.RowCount = len(adv)
	inA.Cols[0] = adv
	var resA exprjit.EvalResult
	if err = e.exec.Eval(e.hitsQ2A, &inA, &resA); err != nil {
		return 0, 0, 0, err
	}
	var inB exprjit.EvalInput
	inB.RowCount = len(resWidth)
	inB.Cols[0] = resWidth
	var resB exprjit.EvalResult
	if err = e.exec.Eval(e.hitsQ2B, &inB, &resB); err != nil {
		return 0, 0, 0, err
	}
	return resA.Sum, resB.Sum, resA.Count, nil
}

// EvalHitsQ7 runs ClickBench Q7 hash-free code-domain GROUP BY via native JIT.
// Caller must zero groupSums[:16] and groupCounts[:16] before calling.
func (e *OLAPJITEngine) EvalHitsQ7(adv []int64, groupSums []int64, groupCounts []uint64) error {
	var in exprjit.EvalInput
	in.RowCount = len(adv)
	in.Cols[0] = adv
	in.GroupSums = groupSums
	in.GroupCounts = groupCounts
	var res exprjit.EvalResult
	return e.exec.Eval(e.hitsQ7, &in, &res)
}

// EvalHitsQ7MultiAgg runs ClickBench Q7 with fused COUNT/SUM/MIN/MAX of
// ResolutionWidth grouped by AdvEngineID in ONE native SinkGroupMinMaxSumCount pass.
// Caller must zero all 4 output slices[:16] before calling.
func (e *OLAPJITEngine) EvalHitsQ7MultiAgg(adv, resWidth []int64, gSums []int64, gCnts []uint64, gMins, gMaxs []int64) error {
	var in exprjit.EvalInput
	in.RowCount = len(adv)
	in.Cols[0] = adv
	in.Cols[1] = resWidth
	in.GroupSums = gSums
	in.GroupCounts = gCnts
	in.GroupMins = gMins
	in.GroupMaxs = gMaxs
	var res exprjit.EvalResult
	return e.exec.Eval(e.hitsQ7Multi, &in, &res)
}

// EvalDateYearSum computes SUM(yyyymmdd / 10000) via Granlund-Montgomery signed
// magic multiply-high (zero hardware divide).
func (e *OLAPJITEngine) EvalDateYearSum(dates []int64) (int64, error) {
	var in exprjit.EvalInput
	in.RowCount = len(dates)
	in.Cols[0] = dates
	var res exprjit.EvalResult
	if err := e.exec.Eval(e.divYearSum, &in, &res); err != nil {
		return 0, err
	}
	return res.Sum, nil
}

// EvalClampSum computes SUM(GREATEST(1024, LEAST(1920, vals))) via branchless OpMin2/OpMax2.
func (e *OLAPJITEngine) EvalClampSum(vals []int64) (int64, error) {
	var in exprjit.EvalInput
	in.RowCount = len(vals)
	in.Cols[0] = vals
	var res exprjit.EvalResult
	if err := e.exec.Eval(e.clampSum, &in, &res); err != nil {
		return 0, err
	}
	return res.Sum, nil
}

// EvalNonNullCount counts non-NULL rows via OpIsNotNull (constant-folded in NOT-NULL fast loops).
func (e *OLAPJITEngine) EvalNonNullCount(vals []int64, nulls []uint64) (uint64, error) {
	var in exprjit.EvalInput
	in.RowCount = len(vals)
	in.Cols[0] = vals
	in.ColNulls[0] = nulls
	var res exprjit.EvalResult
	if err := e.exec.Eval(e.nonNullCnt, &in, &res); err != nil {
		return 0, err
	}
	return res.Count, nil
}

// EvalHitsQ29 runs ClickBench Q29 via verified native JIT (or interpreter fallback).
func (e *OLAPJITEngine) EvalHitsQ29(cid, ed, ref, rw []int64) (uint64, int64, error) {
	var in exprjit.EvalInput
	in.RowCount = len(cid)
	in.Cols[0] = cid
	in.Cols[1] = ed
	in.Cols[2] = ref
	in.Cols[3] = rw
	var res exprjit.EvalResult
	if err := e.exec.Eval(e.hitsQ29, &in, &res); err != nil {
		return 0, 0, err
	}
	return res.Count, res.Sum, nil
}

// FastRadixGroupSum aggregates (keys, vals) using internal/pipe's 256-way
// L1 cacheline write-combining SWAR radix hash at 0 B/op, 0 allocs/op warm.
func FastRadixGroupSum(sc *pipe.FastRadixScratch, keys, vals []int64) []pipe.GroupAgg {
	return pipe.FastRadixGroupSumInto(keys, vals, sc)
}

// FastRadixCountDistinct returns the exact distinct int64 count using
// internal/pipe's 256-way L1-WCB SWAR radix hash at 0 B/op, 0 allocs/op warm.
func FastRadixCountDistinct(sc *pipe.FastRadixScratch, keys, ones []int64) int {
	return len(pipe.FastRadixGroupSumInto(keys, ones, sc))
}
