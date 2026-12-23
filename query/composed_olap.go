package query

import (
	"errors"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/pipe"
)

// ComposedStarEngine unifies three zero-alloc analytical operators into a
// single end-to-end star-schema HTAP pipeline:
//   - AlgebraicCubeIndex (VAC1): inline O(log L) Fenwick + segment-tree rollup
//     with exact 128-bit SUM, 192-bit SUM_SQ, COUNT, MIN, MAX.
//   - internal/pipe: Yannakakis two-pass exact roaring code-domain semi-join
//     reduction with per-leaf presence pruning (root-invariant join cost).
//   - FusedProgram (VSM1): 8-row-unrolled register-fused predicate, affine
//     arithmetic, scalar/grouped aggregate, and Top-K VM (reusing OrderSpec).
//
// Zero background goroutines, zero unsafe, and zero CGO are used.
// ComposedStarEngine is safe for concurrent read-only queries when each
// goroutine supplies its own ComposedStarScratch; mutating Cube methods
// (InsertFact, UpdateFact, DeleteFact) require external synchronization.
var (
	// ErrComposedInvalid reports a nil engine, invalid fact relation index,
	// or mismatched fact column lengths.
	ErrComposedInvalid = errors.New("query: invalid composed star HTAP configuration")
)

// ComposedFactCols holds the dense int64 measure/filter columns and optional
// LSB-first validity bitmaps (bit 1 = non-NULL, bit 0 = NULL) aligned 1:1 with
// the fact relation rows inside the pipe.JoinTree.
type ComposedFactCols struct {
	Rows       int
	Cols       [][]int64
	Valid      [][]uint64 // optional per-column validity bitmaps (nil => all non-NULL)
	GroupCodes []uint32   // optional group-by dictionary codes aligned with fact rows
	GroupValid []uint64   // optional validity bitmap for GroupCodes
}

// ComposedStarScratch owns reusable caller-owned working memory across
// pipe.ReduceInto, compact surviving-row gathering, and VSM1 execution so
// warm queries allocate 0 B/op and 0 allocs/op.
// Not safe for concurrent sharing across goroutines.
type ComposedStarScratch struct {
	Pipe         pipe.ReduceScratch
	VM           FusedVMScratch
	SurvivingIDs []uint32
	CompactCols  [][]int64
	CompactValid [][]uint64
	CompactGroup []uint32
	CompactGVal  []uint64
	FusedInputs  []FusedColInput
	Batch        FusedBatch
}

// ComposedJoinResult captures both Yannakakis reduction telemetry and the
// fused VSM1 terminal result (with TopK RowIDs remapped to original fact rows).
type ComposedJoinResult struct {
	Reduce            pipe.ReduceStats
	SurvivingFactRows int
	Fused             FusedResult
}

// ComposedStarEngine coordinates VAC1 range rollups and pipe+VSM1 star-schema
// analytical joins over one immutable fact layout.
type ComposedStarEngine struct {
	Cube     *AlgebraicCubeIndex
	Tree     *pipe.JoinTree
	FactIdx  int
	FactCols ComposedFactCols
}

// NewComposedStarEngine validates and binds a VAC1 cube, a pipe.JoinTree, the
// index of the fact relation within tree.Relations, and aligned fact columns.
func NewComposedStarEngine(
	cube *AlgebraicCubeIndex,
	tree *pipe.JoinTree,
	factIdx int,
	factCols ComposedFactCols,
) (*ComposedStarEngine, error) {
	if tree == nil || factIdx < 0 || factIdx >= len(tree.Relations) {
		return nil, ErrComposedInvalid
	}
	factRel := tree.Relations[factIdx]
	if factRel == nil || factCols.Rows != factRel.RowCount || len(factCols.Cols) == 0 {
		return nil, ErrComposedInvalid
	}
	for i, c := range factCols.Cols {
		if len(c) != factCols.Rows {
			return nil, ErrComposedInvalid
		}
		if i < len(factCols.Valid) && factCols.Valid[i] != nil {
			if len(factCols.Valid[i]) < (factCols.Rows+63)/64 {
				return nil, ErrComposedInvalid
			}
		}
	}
	if factCols.GroupCodes != nil && len(factCols.GroupCodes) != factCols.Rows {
		return nil, ErrComposedInvalid
	}
	if factCols.GroupValid != nil && len(factCols.GroupValid) < (factCols.Rows+63)/64 {
		return nil, ErrComposedInvalid
	}
	return &ComposedStarEngine{
		Cube:     cube,
		Tree:     tree,
		FactIdx:  factIdx,
		FactCols: factCols,
	}, nil
}

// RangeCube returns exact COUNT, 128-bit SUM, 192-bit SUM_SQ, MIN, and MAX
// over leaves [loLeaf, hiLeaf] in O(log L) time with 0 B/op, 0 allocs/op warm.
func (e *ComposedStarEngine) RangeCube(loLeaf, hiLeaf int) (CubeLeafSummary, error) {
	if e == nil || e.Cube == nil {
		return CubeLeafSummary{}, ErrComposedInvalid
	}
	return e.Cube.QueryLeaves(loLeaf, hiLeaf)
}

// InsertFact applies an inline synchronous O(log L) insert into the VAC1 cube.
func (e *ComposedStarEngine) InsertFact(leafIdx int, val int64) error {
	if e == nil || e.Cube == nil {
		return ErrComposedInvalid
	}
	return e.Cube.InsertRow(leafIdx, val)
}

// UpdateFact applies an inline synchronous O(log L) update into the VAC1 cube.
// Returns needMinMaxRescan=true when oldVal was the leaf's Min or Max and the
// caller should recompute leaf extrema via Cube.SetLeaf.
func (e *ComposedStarEngine) UpdateFact(leafIdx int, oldVal, newVal int64) (bool, error) {
	if e == nil || e.Cube == nil {
		return false, ErrComposedInvalid
	}
	return e.Cube.UpdateRow(leafIdx, oldVal, newVal)
}

// DeleteFact applies an inline synchronous O(log L) delete into the VAC1 cube.
// Returns needMinMaxRescan=true if the leaf remains non-empty and oldVal matched Min or Max.
func (e *ComposedStarEngine) DeleteFact(leafIdx int, oldVal int64) (bool, error) {
	if e == nil || e.Cube == nil {
		return false, ErrComposedInvalid
	}
	return e.Cube.DeleteRow(leafIdx, oldVal)
}

// JoinFused runs Yannakakis two-pass reduction via internal/pipe and feeds
// only surviving fact rows directly into the register-fused VSM1 program.
// Reusing sc yields 0 B/op, 0 allocs/op warm.
func (e *ComposedStarEngine) JoinFused(prog *FusedProgram, sc *ComposedStarScratch) (ComposedJoinResult, error) {
	return e.JoinFusedWithRoot(e.Tree.Root, prog, sc)
}

// JoinFusedWithRoot executes JoinFused while temporarily overriding the
// Yannakakis tree root to rootIdx (useful for verifying root-invariant latency
// and result parity). Not safe for concurrent calls sharing the same Tree.
func (e *ComposedStarEngine) JoinFusedWithRoot(rootIdx int, prog *FusedProgram, sc *ComposedStarScratch) (ComposedJoinResult, error) {
	if e == nil || prog == nil || sc == nil {
		return ComposedJoinResult{}, ErrComposedInvalid
	}
	if rootIdx < 0 || rootIdx >= len(e.Tree.Relations) {
		return ComposedJoinResult{}, ErrComposedInvalid
	}
	origRoot := e.Tree.Root
	e.Tree.Root = rootIdx
	redStats, err := pipe.ReduceInto(e.Tree, &sc.Pipe)
	e.Tree.Root = origRoot
	if err != nil {
		return ComposedJoinResult{}, err
	}
	if redStats.Empty {
		return ComposedJoinResult{Reduce: redStats}, nil
	}

	factMask := sc.Pipe.LiveRows[e.FactIdx]
	surviving := e.compactSurvivingFact(factMask, prog, sc)
	if surviving == 0 {
		return ComposedJoinResult{Reduce: redStats}, nil
	}

	res, err := prog.Execute(&sc.Batch, &sc.VM)
	if err != nil {
		return ComposedJoinResult{}, err
	}
	// Remap compact Top-K row indices back to original fact row IDs.
	if prog.spec.Sink == FusedSinkTopK && len(res.TopK) > 0 {
		for i := range res.TopK {
			res.TopK[i].RowID = sc.SurvivingIDs[res.TopK[i].RowID]
		}
	}
	return ComposedJoinResult{
		Reduce:            redStats,
		SurvivingFactRows: surviving,
		Fused:             res,
	}, nil
}

// compactSurvivingFact gathers only live fact rows (skipping zero words via
// TrailingZeros64) into reusable scratch columns for VSM1 execution.
func (e *ComposedStarEngine) compactSurvivingFact(factMask []uint64, prog *FusedProgram, sc *ComposedStarScratch) int {
	nCols := len(e.FactCols.Cols)
	if cap(sc.CompactCols) < nCols {
		sc.CompactCols = make([][]int64, nCols)
		sc.CompactValid = make([][]uint64, nCols)
		sc.FusedInputs = make([]FusedColInput, nCols)
	}
	sc.CompactCols = sc.CompactCols[:nCols]
	sc.CompactValid = sc.CompactValid[:nCols]
	sc.FusedInputs = sc.FusedInputs[:nCols]

	// Count live rows quickly using hardware popcount before sizing scratch.
	liveTotal := 0
	for _, w := range factMask {
		liveTotal += bits.OnesCount64(w)
	}
	if liveTotal == 0 {
		return 0
	}
	if liveTotal > e.FactCols.Rows {
		liveTotal = e.FactCols.Rows
	}
	if cap(sc.SurvivingIDs) < liveTotal {
		sc.SurvivingIDs = make([]uint32, liveTotal)
	}
	ids := sc.SurvivingIDs[:0]
	nRows := e.FactCols.Rows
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
	surviving := len(ids)
	if surviving == 0 {
		return 0
	}

	validWords := (surviving + 63) / 64
	usedMask := prog.usedColsMask
	for c := range nCols {
		srcCol := e.FactCols.Cols[c]
		var srcValid []uint64
		if c < len(e.FactCols.Valid) {
			srcValid = e.FactCols.Valid[c]
		}
		// Always populate a valid header; copy data only for columns touched by prog.
		if usedMask&(uint64(1)<<uint(c)) == 0 {
			sc.FusedInputs[c] = FusedColInput{
				Enc:   FusedEncDense,
				Rows:  surviving,
				Dense: srcCol[:surviving],
			}
			continue
		}
		if cap(sc.CompactCols[c]) < surviving {
			sc.CompactCols[c] = make([]int64, surviving)
		}
		dst := sc.CompactCols[c][:surviving]
		if srcValid == nil {
			for i, rid := range ids {
				dst[i] = srcCol[rid]
			}
			sc.FusedInputs[c] = FusedColInput{
				Enc:   FusedEncDense,
				Rows:  surviving,
				Dense: dst,
			}
			continue
		}
		if cap(sc.CompactValid[c]) < validWords {
			sc.CompactValid[c] = make([]uint64, validWords)
		}
		vDst := sc.CompactValid[c][:validWords]
		clear(vDst)
		for i, rid := range ids {
			dst[i] = srcCol[rid]
			if srcValid[rid>>6]&(uint64(1)<<uint(rid&63)) != 0 {
				vDst[i>>6] |= uint64(1) << uint(i&63)
			}
		}
		sc.FusedInputs[c] = FusedColInput{
			Enc:   FusedEncDense,
			Rows:  surviving,
			Dense: dst,
			Valid: vDst,
		}
	}

	var gCodes []uint32
	var gValid []uint64
	if prog.spec.Sink == FusedSinkDirectCodeAgg && e.FactCols.GroupCodes != nil {
		if cap(sc.CompactGroup) < surviving {
			sc.CompactGroup = make([]uint32, surviving)
		}
		gCodes = sc.CompactGroup[:surviving]
		srcG := e.FactCols.GroupCodes
		if e.FactCols.GroupValid == nil {
			for i, rid := range ids {
				gCodes[i] = srcG[rid]
			}
		} else {
			if cap(sc.CompactGVal) < validWords {
				sc.CompactGVal = make([]uint64, validWords)
			}
			gValid = sc.CompactGVal[:validWords]
			clear(gValid)
			srcGV := e.FactCols.GroupValid
			for i, rid := range ids {
				gCodes[i] = srcG[rid]
				if srcGV[rid>>6]&(uint64(1)<<uint(rid&63)) != 0 {
					gValid[i>>6] |= uint64(1) << uint(i&63)
				}
			}
		}
	}

	sc.Batch = FusedBatch{
		Rows:       surviving,
		Cols:       sc.FusedInputs,
		GroupCodes: gCodes,
		GroupValid: gValid,
	}
	return surviving
}
