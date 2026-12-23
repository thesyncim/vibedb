package query

import (
	"errors"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pipe"
)

// ErrStarJITInvalid reports an invalid StarJITEngine, scratch, or incompatible
// exprjit.Program sink for the requested star-OLAP entrypoint.
var ErrStarJITInvalid = errors.New("query: invalid star-schema JIT configuration")

// StarJITScratch holds reusable caller-owned working memory across Yannakakis
// reduction, surviving-row compaction, and verified native JIT evaluation so
// warm queries execute at 0 B/op and 0 allocs/op.
// Not safe for concurrent use across goroutines.
type StarJITScratch struct {
	Pipe         pipe.ReduceScratch
	SurvivingIDs []uint32
	CompactCols  [exprjit.MaxCols][]int64
	CompactNulls [exprjit.MaxCols][]uint64
	OutIndices   []uint32
	GroupSums    []int64
	GroupCounts  []uint64
	Input        exprjit.EvalInput
}

// StarJITEngine composes internal/pipe (Yannakakis two-pass exact code-domain
// semi-join reduction with leaf presence pruning) with TieredExprExecutor
// (internal/exprjit verified W^X native ARM64/AMD64 JIT with NOT-NULL
// specialization and automatic -tags nojit / interpreter fallback).
//
// Zero background goroutines, zero unsafe, and zero CGO are used here.
// Concurrent read-only queries are safe when each goroutine supplies its own
// StarJITScratch and does not mutate Tree.Root.
type StarJITEngine struct {
	Tree      *pipe.JoinTree
	FactIdx   int
	FactRows  int
	NumCols   int
	FactCols  [exprjit.MaxCols][]int64
	FactNulls [exprjit.MaxCols][]uint64 // optional LSB-first null bitmaps (1 = NULL)
	Exec      *TieredExprExecutor
	ownsExec  bool
}

// StarJITResult captures Yannakakis reduction telemetry, surviving fact row
// count, terminal exprjit evaluation result, and whether native code ran.
type StarJITResult struct {
	Reduce            pipe.ReduceStats
	SurvivingFactRows int
	Eval              exprjit.EvalResult
	UsedNativeJIT     bool
}

// NewStarJITEngine binds a validated pipe.JoinTree, its fact relation index,
// aligned int64 fact columns, optional null bitmaps (1 = NULL), and an optional
// TieredExprExecutor (created if exec is nil).
func NewStarJITEngine(
	tree *pipe.JoinTree,
	factIdx int,
	numCols int,
	cols [exprjit.MaxCols][]int64,
	nulls [exprjit.MaxCols][]uint64,
	exec *TieredExprExecutor,
) (*StarJITEngine, error) {
	if tree == nil || factIdx < 0 || factIdx >= len(tree.Relations) || numCols <= 0 || numCols > exprjit.MaxCols {
		return nil, ErrStarJITInvalid
	}
	factRel := tree.Relations[factIdx]
	if factRel == nil {
		return nil, ErrStarJITInvalid
	}
	rows := factRel.RowCount
	needWords := (rows + 63) >> 6
	for c := range numCols {
		if len(cols[c]) != rows {
			return nil, ErrStarJITInvalid
		}
		if len(nulls[c]) > 0 && len(nulls[c]) < needWords {
			return nil, ErrStarJITInvalid
		}
	}
	owns := false
	if exec == nil {
		exec = NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
		owns = true
	}
	return &StarJITEngine{
		Tree:      tree,
		FactIdx:   factIdx,
		FactRows:  rows,
		NumCols:   numCols,
		FactCols:  cols,
		FactNulls: nulls,
		Exec:      exec,
		ownsExec:  owns,
	}, nil
}

// Close releases the underlying TieredExprExecutor if owned by eng.
func (eng *StarJITEngine) Close() error {
	if eng != nil && eng.ownsExec && eng.Exec != nil {
		return eng.Exec.Close()
	}
	return nil
}

// ExecuteStarFilterAggJIT runs Yannakakis semi-join reduction over eng.Tree and
// evaluates a scalar filter+aggregate program (SinkCount, SinkSumI64, or
// SinkMinMaxSumCount) over surviving fact rows using TieredExprExecutor.
// Reusing sc yields 0 B/op, 0 allocs/op warm.
func ExecuteStarFilterAggJIT(eng *StarJITEngine, prog *exprjit.Program, sc *StarJITScratch) (StarJITResult, error) {
	if prog == nil {
		return StarJITResult{}, ErrStarJITInvalid
	}
	if prog.Sink != exprjit.SinkCount && prog.Sink != exprjit.SinkSumI64 && prog.Sink != exprjit.SinkMinMaxSumCount {
		return StarJITResult{}, ErrStarJITInvalid
	}
	return executeStarJIT(eng, prog, sc)
}

// ExecuteStarGroupSumJIT runs Yannakakis semi-join reduction over eng.Tree and
// evaluates a grouped code-domain sum/count program (SinkGroupCodeSum) over
// surviving fact rows. Results accumulate in sc.GroupSums[:prog.MaxGroups] and
// sc.GroupCounts[:prog.MaxGroups] (cleared before each call).
// Reusing sc yields 0 B/op, 0 allocs/op warm.
func ExecuteStarGroupSumJIT(eng *StarJITEngine, prog *exprjit.Program, sc *StarJITScratch) (StarJITResult, error) {
	if prog == nil || prog.Sink != exprjit.SinkGroupCodeSum || prog.MaxGroups <= 0 || prog.MaxGroups > exprjit.MaxGroups {
		return StarJITResult{}, ErrStarJITInvalid
	}
	return executeStarJIT(eng, prog, sc)
}

// ExecuteStarFilterIdxJIT runs Yannakakis semi-join reduction over eng.Tree and
// materializes matching original fact row IDs into sc.OutIndices[:res.Eval.Count]
// via the branchless STR+ADD native SinkFilterIndices path when NOT-NULL.
// Reusing sc yields 0 B/op, 0 allocs/op warm.
func ExecuteStarFilterIdxJIT(eng *StarJITEngine, prog *exprjit.Program, sc *StarJITScratch) (StarJITResult, error) {
	if prog == nil || prog.Sink != exprjit.SinkFilterIndices {
		return StarJITResult{}, ErrStarJITInvalid
	}
	return executeStarJIT(eng, prog, sc)
}

// ExecuteStarJITInterpreted runs the exact same Yannakakis reduction and
// compaction pipeline through exprjit.EvalInterpreted for parity verification
// and interpreter baseline benchmarking.
func ExecuteStarJITInterpreted(eng *StarJITEngine, prog *exprjit.Program, sc *StarJITScratch) (StarJITResult, error) {
	return executeStarWithMode(eng, prog, sc, false)
}

func executeStarJIT(eng *StarJITEngine, prog *exprjit.Program, sc *StarJITScratch) (StarJITResult, error) {
	return executeStarWithMode(eng, prog, sc, true)
}

func executeStarWithMode(eng *StarJITEngine, prog *exprjit.Program, sc *StarJITScratch, allowJIT bool) (StarJITResult, error) {
	if eng == nil || eng.Tree == nil || eng.Exec == nil || prog == nil || sc == nil {
		return StarJITResult{}, ErrStarJITInvalid
	}
	if prog.NumCols < 0 || prog.NumCols > eng.NumCols {
		return StarJITResult{}, ErrStarJITInvalid
	}
	if prog.Sink == exprjit.SinkGroupCodeSum {
		if cap(sc.GroupSums) < prog.MaxGroups {
			sc.GroupSums = make([]int64, prog.MaxGroups)
		}
		if cap(sc.GroupCounts) < prog.MaxGroups {
			sc.GroupCounts = make([]uint64, prog.MaxGroups)
		}
		sc.GroupSums = sc.GroupSums[:prog.MaxGroups]
		sc.GroupCounts = sc.GroupCounts[:prog.MaxGroups]
		clear(sc.GroupSums)
		clear(sc.GroupCounts)
	}

	redStats, err := pipe.ReduceInto(eng.Tree, &sc.Pipe)
	if err != nil {
		return StarJITResult{}, err
	}
	if redStats.Empty {
		return StarJITResult{Reduce: redStats}, nil
	}

	factMask := sc.Pipe.LiveRows[eng.FactIdx]
	surviving, zeroCopy := eng.prepareInput(factMask, prog, sc)
	if surviving == 0 {
		return StarJITResult{Reduce: redStats}, nil
	}

	if prog.Sink == exprjit.SinkFilterIndices {
		if cap(sc.OutIndices) < surviving {
			sc.OutIndices = make([]uint32, surviving)
		}
		sc.OutIndices = sc.OutIndices[:surviving]
		sc.Input.OutIndices = sc.OutIndices
	} else {
		sc.Input.OutIndices = nil
	}
	if prog.Sink == exprjit.SinkGroupCodeSum {
		sc.Input.GroupSums = sc.GroupSums
		sc.Input.GroupCounts = sc.GroupCounts
	} else {
		sc.Input.GroupSums = nil
		sc.Input.GroupCounts = nil
	}

	var evalRes exprjit.EvalResult
	usedNative := false
	if allowJIT {
		if err := eng.Exec.Eval(prog, &sc.Input, &evalRes); err != nil {
			return StarJITResult{}, err
		}
		usedNative = exprjit.NativeJITSupported() && eng.Exec.IsCompiled(prog)
	} else {
		if err := exprjit.EvalInterpreted(prog, &sc.Input, &evalRes); err != nil {
			return StarJITResult{}, err
		}
	}

	// Remap compact surviving-row indices back to original fact row IDs.
	if !zeroCopy && prog.Sink == exprjit.SinkFilterIndices && evalRes.Count > 0 {
		ids := sc.SurvivingIDs
		out := sc.OutIndices[:evalRes.Count]
		for i, compactIdx := range out {
			out[i] = ids[compactIdx]
		}
	}

	return StarJITResult{
		Reduce:            redStats,
		SurvivingFactRows: surviving,
		Eval:              evalRes,
		UsedNativeJIT:     usedNative,
	}, nil
}

// prepareInput populates sc.Input with either zero-copy direct fact column
// slices (when every fact row survives semi-join reduction) or compacted slices
// holding only surviving rows for columns actually referenced by prog.
func (eng *StarJITEngine) prepareInput(factMask []uint64, prog *exprjit.Program, sc *StarJITScratch) (surviving int, zeroCopy bool) {
	liveTotal := 0
	for _, w := range factMask {
		liveTotal += bits.OnesCount64(w)
	}
	if liveTotal == 0 {
		return 0, false
	}
	if liveTotal > eng.FactRows {
		liveTotal = eng.FactRows
	}

	sc.Input.RowCount = liveTotal
	sc.Input.RowBase = 0

	// Fast path: all fact rows survived; pass columns zero-copy into exprjit.
	if liveTotal == eng.FactRows {
		for c := range prog.NumCols {
			sc.Input.Cols[c] = eng.FactCols[c]
			if len(eng.FactNulls[c]) > 0 {
				sc.Input.ColNulls[c] = eng.FactNulls[c]
			} else {
				sc.Input.ColNulls[c] = nil
			}
		}
		return liveTotal, true
	}

	if cap(sc.SurvivingIDs) < liveTotal {
		sc.SurvivingIDs = make([]uint32, liveTotal)
	}
	ids := sc.SurvivingIDs[:0]
	nRows := eng.FactRows
	for wi, w := range factMask {
		base := wi * 64
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			row := base + tz
			if row >= nRows {
				break
			}
			ids = append(ids, uint32(row))
			w &= w - 1
		}
	}
	sc.SurvivingIDs = ids
	surviving = len(ids)
	if surviving == 0 {
		return 0, false
	}

	usedMask := usedColsMaskForProgram(prog)
	nullWords := (surviving + 63) >> 6
	for c := range prog.NumCols {
		// Unreferenced columns still satisfy CheckBounds with zero copying.
		if usedMask&(uint8(1)<<uint8(c)) == 0 {
			sc.Input.Cols[c] = eng.FactCols[c][:surviving]
			if len(eng.FactNulls[c]) > 0 {
				sc.Input.ColNulls[c] = eng.FactNulls[c][:nullWords]
			} else {
				sc.Input.ColNulls[c] = nil
			}
			continue
		}
		src := eng.FactCols[c]
		if cap(sc.CompactCols[c]) < surviving {
			sc.CompactCols[c] = make([]int64, surviving)
		}
		dst := sc.CompactCols[c][:surviving]
		srcNull := eng.FactNulls[c]
		if len(srcNull) == 0 {
			for i, rid := range ids {
				dst[i] = src[rid]
			}
			sc.Input.Cols[c] = dst
			sc.Input.ColNulls[c] = nil
			continue
		}
		if cap(sc.CompactNulls[c]) < nullWords {
			sc.CompactNulls[c] = make([]uint64, nullWords)
		}
		nDst := sc.CompactNulls[c][:nullWords]
		clear(nDst)
		for i, rid := range ids {
			dst[i] = src[rid]
			if srcNull[rid>>6]&(uint64(1)<<uint(rid&63)) != 0 {
				nDst[i>>6] |= uint64(1) << uint(i&63)
			}
		}
		sc.Input.Cols[c] = dst
		sc.Input.ColNulls[c] = nDst
	}
	sc.Input.RowCount = surviving
	return surviving, false
}

func usedColsMaskForProgram(prog *exprjit.Program) uint8 {
	var mask uint8
	for i := range prog.Nodes {
		if prog.Nodes[i].Op == exprjit.OpColRef && prog.Nodes[i].Col < exprjit.MaxCols {
			mask |= uint8(1) << prog.Nodes[i].Col
		}
	}
	if prog.Sink == exprjit.SinkGroupCodeSum && prog.GroupCol >= 0 && prog.GroupCol < exprjit.MaxCols {
		mask |= uint8(1) << uint8(prog.GroupCol)
	}
	return mask
}
