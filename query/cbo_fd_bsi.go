package query

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	sotaMaxFDNodes       = 64
	sotaMaxExactCols     = 16
	sotaMaxExactStatsBuf = 1024 // holds header + dir + join cols + synthetic exact pred col + CRC32C
	sotaMaxBMSlots       = 16
	sotaSyntheticColID   = uint32(0xFFFFFFFE)

	// VCS1 wire layout constants (mirrors internal/storeio/vcs1_stats.go).
	sotaVCS1HdrLen    = 32
	sotaVCS1DirLen    = 16
	sotaVCS1ColHdrLen = 48
	sotaVCS1MCVLen    = 16
	sotaVCS1CRCLen    = 4
)

// FDCarryMode describes how an eliminated dependent GROUP BY column obtains its value.
type FDCarryMode uint8

const (
	FDCarryNone FDCarryMode = iota
	FDCarryFirstValue
	FDCarryVFD1Map
	FDCarryFKLookup
)

// FDEdge records a functional dependency DetColID -> DepColID within TableID.
// Rewrites that eliminate columns or drop group keys MUST only use edges with
// Exact == true (and NullSafe == true when the determinant may contain NULLs).
type FDEdge struct {
	TableID  uint32
	DetColID uint32
	DepColID uint32
	Exact    bool
	NullSafe bool
	VFD      *storeio.FuncDepView
	DictA    *storeio.DictBSIView
}

// FKConstraint describes a foreign key Child.fk -> Parent.pk.
type FKConstraint struct {
	ChildTableID   uint32
	ChildFKColID   uint32
	ParentTableID  uint32
	ParentPKColID  uint32
	FKVerified     bool
	ParentPKUnique bool
	ChildFKNotNull bool
}

// FDGraph stores verified functional dependencies and FK constraints for
// algebraic query rewriting (GROUP BY reduction, VFD1 predicate pushdown, and
// redundant FK join elimination).
type FDGraph struct {
	Edges []FDEdge
	FKs   []FKConstraint
}

// AddVFD1Edge registers a VFD1-backed functional dependency A -> B.
// Exact and NullSafe are set to true if and only if vfd has zero exceptions:
// in VFD1, excCount == 0 guarantees every non-null codeA maps to a unique codeB
// and NULL codeA maps exclusively to NULL codeB.
func (g *FDGraph) AddVFD1Edge(tableID, detColID, depColID uint32, vfd *storeio.FuncDepView, dictA *storeio.DictBSIView) {
	if g == nil || vfd == nil {
		return
	}
	exact := vfd.ExceptionCount() == 0
	g.Edges = append(g.Edges, FDEdge{
		TableID:  tableID,
		DetColID: detColID,
		DepColID: depColID,
		Exact:    exact,
		NullSafe: exact,
		VFD:      vfd,
		DictA:    dictA,
	})
}

// AddVCS1Edges imports VFD1-flagged exact FD entries from a verified VCS1 stats view.
// verifiedExact must only be true when the caller has confirmed zero exceptions.
func (g *FDGraph) AddVCS1Edges(tableID uint32, stats *storeio.VCS1StatsView, verifiedExact bool) {
	if g == nil || stats == nil || !stats.Verified || stats.CorrCount == 0 {
		return
	}
	for i := range stats.CorrCount {
		ce := stats.CorrAt(i)
		if ce.Flags&storeio.VCS1CorrFlagVFD1 == 0 {
			continue
		}
		if ce.FDABMilli == 1000 {
			g.Edges = append(g.Edges, FDEdge{
				TableID:  tableID,
				DetColID: ce.ColA,
				DepColID: ce.ColB,
				Exact:    verifiedExact,
				NullSafe: verifiedExact,
			})
		}
		if ce.FDBAMilli == 1000 {
			g.Edges = append(g.Edges, FDEdge{
				TableID:  tableID,
				DetColID: ce.ColB,
				DepColID: ce.ColA,
				Exact:    verifiedExact,
				NullSafe: verifiedExact,
			})
		}
	}
}

// LookupVFDEdge returns the first VFD1-backed edge for (tableID, depColID).
func (g *FDGraph) LookupVFDEdge(tableID, depColID uint32) (FDEdge, bool) {
	if g == nil {
		return FDEdge{}, false
	}
	for i := range g.Edges {
		e := g.Edges[i]
		if e.TableID == tableID && e.DepColID == depColID && e.VFD != nil {
			return e, true
		}
	}
	return FDEdge{}, false
}

// Determines reports whether detColID functionally determines depColID within
// tableID via verified exact (and null-safe) edges using zero-alloc stack BFS.
// Returns (true, hopCount, mode).
func (g *FDGraph) Determines(tableID, detColID, depColID uint32) (bool, int, FDCarryMode) {
	if detColID == depColID {
		return true, 0, FDCarryFirstValue
	}
	if g == nil || len(g.Edges) == 0 {
		return false, 0, FDCarryNone
	}
	var queue [sotaMaxFDNodes]uint32
	var depth [sotaMaxFDNodes]int
	var mode [sotaMaxFDNodes]FDCarryMode
	var seen [sotaMaxFDNodes]uint32
	seenLen := 1
	seen[0] = detColID
	head, tail := 0, 1
	queue[0] = detColID
	depth[0] = 0
	mode[0] = FDCarryFirstValue

	for head < tail {
		cur := queue[head]
		curD := depth[head]
		curM := mode[head]
		head++
		for i := range g.Edges {
			e := &g.Edges[i]
			if e.TableID != tableID || !e.Exact || !e.NullSafe || e.DetColID != cur {
				continue
			}
			nextM := FDCarryFirstValue
			if e.VFD != nil && (curD == 0 || curM == FDCarryVFD1Map) {
				nextM = FDCarryVFD1Map
			}
			if e.DepColID == depColID {
				return true, curD + 1, nextM
			}
			dup := false
			for s := range seenLen {
				if seen[s] == e.DepColID {
					dup = true
					break
				}
			}
			if dup || tail >= sotaMaxFDNodes || seenLen >= sotaMaxFDNodes {
				continue
			}
			seen[seenLen] = e.DepColID
			seenLen++
			queue[tail] = e.DepColID
			depth[tail] = curD + 1
			mode[tail] = nextM
			tail++
		}
	}
	return false, 0, FDCarryNone
}

// DependentCarry records a column eliminated from GROUP BY because it is
// functionally determined by a surviving determinant key.
type DependentCarry struct {
	ColID    uint32
	DetColID uint32
	Mode     FDCarryMode
}

// GroupByRewriteResult holds the minimal GROUP BY keys and carried dependent columns.
type GroupByRewriteResult struct {
	Keys         []uint32
	Dropped      []DependentCarry
	ReducedCount int
}

// RewriteGroupBy simplifies GROUP BY keys using verified exact, null-safe
// functional dependencies (including transitive chains A -> B -> C).
// Duplicate keys are removed. Surviving key order is preserved. Allocates 0 B warm.
func RewriteGroupBy(g *FDGraph, tableID uint32, groupKeys []uint32, sc *SOTACBOScratch) GroupByRewriteResult {
	var res GroupByRewriteResult
	n := len(groupKeys)
	if n == 0 {
		return res
	}
	if sc == nil {
		sc = NewSOTACBOScratch()
	}

	keys := sc.gbKeys[:0]
	dropped := sc.gbDropped[:0]
	var keep [sotaMaxFDNodes]bool
	limit := n
	if limit > sotaMaxFDNodes {
		limit = sotaMaxFDNodes
	}
	for i := range limit {
		keep[i] = true
	}

	// Deduplicate identical keys first (keep earliest occurrence).
	for i := range limit {
		if !keep[i] {
			continue
		}
		for j := i + 1; j < limit; j++ {
			if keep[j] && groupKeys[j] == groupKeys[i] {
				keep[j] = false
				dropped = append(dropped, DependentCarry{
					ColID:    groupKeys[j],
					DetColID: groupKeys[i],
					Mode:     FDCarryFirstValue,
				})
			}
		}
	}

	// Eliminate any key strictly determined by another surviving key.
	// When two keys mutually determine each other (A <-> B), keep the earlier one.
	if g != nil && len(g.Edges) > 0 {
		for i := range limit {
			if !keep[i] {
				continue
			}
			col := groupKeys[i]
			for j := range limit {
				if j == i || !keep[j] {
					continue
				}
				det := groupKeys[j]
				ok, _, m := g.Determines(tableID, det, col)
				if !ok {
					continue
				}
				// For mutual FD (cycle), break ties by keeping the earlier key index.
				if j > i {
					if rev, _, _ := g.Determines(tableID, col, det); rev {
						continue
					}
				}
				keep[i] = false
				dropped = append(dropped, DependentCarry{
					ColID:    col,
					DetColID: det,
					Mode:     m,
				})
				break
			}
		}
	}

	for i := range limit {
		if keep[i] {
			keys = append(keys, groupKeys[i])
		}
	}
	for i := limit; i < n; i++ {
		keys = append(keys, groupKeys[i])
	}
	sc.gbKeys = keys
	sc.gbDropped = dropped
	res.Keys = keys
	res.Dropped = dropped
	res.ReducedCount = len(dropped)
	return res
}

// FDPushStatus reports the outcome of pushing WHERE B = const onto A via VFD1.
type FDPushStatus uint8

const (
	FDPushNone FDPushStatus = iota
	FDPushExact
	FDPushEmpty
	FDPushWithExceptions
)

// FDPredPushResult captures a rewritten predicate on determinant A's dictionary
// IDs (and optional zero-decode VRP1 bitmap when evalBitmap is true).
type FDPredPushResult struct {
	Status     FDPushStatus
	DetColID   uint32
	DepColID   uint32
	TargetCode int
	DetCodes   []uint32
	ExcCount   int
	Pred       CBOPredicate
	HasPred    bool
	MatchedVRP []byte
}

// PushEqPredicateViaVFD1 pushes WHERE colB = target onto determinant colA's
// dictionary IDs using VFD1 without decoding colB. When evalBitmap is true and
// dictA is non-nil, it also computes the exact matching VRP1 row bitmap directly
// over dictA via FilterEqViaDictAInto (handling sparse exceptions seamlessly).
// Allocates 0 B/op, 0 allocs/op warm.
func PushEqPredicateViaVFD1(
	vfd *storeio.FuncDepView,
	dictA *storeio.DictBSIView,
	detColID, depColID uint32,
	target []byte,
	mask *storeio.RoaringView,
	evalBitmap bool,
	sc *SOTACBOScratch,
) (FDPredPushResult, error) {
	var res FDPredPushResult
	res.DetColID = detColID
	res.DepColID = depColID
	if vfd == nil {
		return res, nil
	}
	if sc == nil {
		sc = NewSOTACBOScratch()
	}
	res.ExcCount = vfd.ExceptionCount()

	targetCode, found := vfd.LookupB(target)
	if !found {
		// LookupB searches the complete colB dictionary (including exception values),
		// so absence guarantees zero matching rows.
		res.Status = FDPushEmpty
		res.TargetCode = -1
		if evalBitmap && dictA != nil {
			var err error
			sc.fdVRPBuf, err = vfd.FilterEqViaDictAInto(sc.fdVRPBuf[:0], dictA, target, mask, &sc.vcc)
			if err != nil {
				return res, err
			}
			res.MatchedVRP = sc.fdVRPBuf
		}
		return res, nil
	}

	tCode := uint32(targetCode)
	res.TargetCode = targetCode
	codes := sc.fdCodes[:0]
	cardA := vfd.CardA()
	for ca := range cardA {
		if vfd.MappedCode(ca) == tCode {
			codes = append(codes, uint32(ca))
		}
	}
	sc.fdCodes = codes
	res.DetCodes = codes

	if res.ExcCount == 0 {
		if len(codes) == 0 {
			res.Status = FDPushEmpty
		} else {
			res.Status = FDPushExact
			if len(codes) == 1 {
				res.Pred = CBOPredicate{
					ColID: detColID,
					Op:    CBOPredEq,
					Kind:  storeio.VCS1KindInt64,
					Key:   storeio.VCS1OrderKeyInt64(int64(codes[0])),
					Hash:  storeio.VCS1OrderKeyInt64(int64(codes[0])),
				}
				res.HasPred = true
			} else if len(codes) <= len(res.Pred.InKeys) {
				p := CBOPredicate{
					ColID: detColID,
					Op:    CBOPredIn,
					Kind:  storeio.VCS1KindInt64,
					InLen: uint8(len(codes)),
				}
				for i, c := range codes {
					k := storeio.VCS1OrderKeyInt64(int64(c))
					p.InKeys[i] = k
					p.InHashes[i] = k
				}
				res.Pred = p
				res.HasPred = true
			}
		}
	} else {
		// Fail closed: with sparse exceptions, a bare dictA predicate alone cannot
		// express addIDs/remIDs; callers must use the evaluated bitmap or residual check.
		res.Status = FDPushWithExceptions
	}

	if evalBitmap && dictA != nil {
		var err error
		sc.fdVRPBuf, err = vfd.FilterEqViaDictAInto(sc.fdVRPBuf[:0], dictA, target, mask, &sc.vcc)
		if err != nil {
			return res, err
		}
		res.MatchedVRP = sc.fdVRPBuf
	}
	return res, nil
}

// FKColumnRef identifies a projected or referenced column belonging to TableID.
type FKColumnRef struct {
	TableID uint32
	ColID   uint32
}

// JoinType identifies join null-preservation semantics for FK join elimination.
type JoinType uint8

const (
	JoinTypeInner JoinType = iota
	JoinTypeLeft
)

// EliminatedJoin records one redundant FK parent join removed from the plan.
type EliminatedJoin struct {
	ParentTableID     uint32
	ChildTableID      uint32
	ParentPKColID     uint32
	ChildFKColID      uint32
	InjectNotNull     bool
	ProjectedRemapped int
}

// JoinEliminationResult holds the compacted CBOJoinOrderInput and elimination log.
type JoinEliminationResult struct {
	PlanInput       CBOJoinOrderInput
	Eliminated      []EliminatedJoin
	InjectedPreds   []CBOPredicate
	EliminatedCount int
}

// EliminateRedundantFKJoins iteratively removes leaf FK parent tables whose join
// is provably multiplicity-preserving and whose projected columns are either the
// PK (rewritten to child FK) or functionally determined within the child table.
// Allocates 0 B/op, 0 allocs/op warm.
func EliminateRedundantFKJoins(
	in CBOJoinOrderInput,
	joinType JoinType,
	projected []FKColumnRef,
	g *FDGraph,
	sc *SOTACBOScratch,
) JoinEliminationResult {
	var res JoinEliminationResult
	n := len(in.Relations)
	if n <= 1 || g == nil || len(g.FKs) == 0 || len(in.Edges) == 0 || n > MaxCBODPRelations {
		res.PlanInput = in
		return res
	}
	if sc == nil {
		sc = NewSOTACBOScratch()
	}

	var active [MaxCBODPRelations]bool
	var origIdxMap [MaxCBODPRelations]int
	for i := range n {
		active[i] = true
		origIdxMap[i] = -1
	}
	activeCount := n

	elimList := sc.elimList[:0]
	injected := sc.elimInjected[:0]
	// Track per-relation injected IS NOT NULL predicates by original relation index.
	var relHasInjected [MaxCBODPRelations]bool
	var relInjectedPred [MaxCBODPRelations]CBOPredicate

	changed := true
	for changed && activeCount > 1 {
		changed = false
		for pIdx := range n {
			if !active[pIdx] {
				continue
			}
			pRel := &in.Relations[pIdx]
			// Fail closed if parent carries unpushed filter predicates.
			if len(pRel.Preds) > 0 {
				continue
			}
			// Parent must be a leaf (degree 1) in the active join graph.
			deg := 0
			edgeIdx := -1
			for ei := range in.Edges {
				e := &in.Edges[ei]
				if int(e.Left) >= n || int(e.Right) >= n || !active[e.Left] || !active[e.Right] {
					continue
				}
				if int(e.Left) == pIdx || int(e.Right) == pIdx {
					deg++
					edgeIdx = ei
				}
			}
			if deg != 1 {
				continue
			}
			e := &in.Edges[edgeIdx]
			if !e.EquiJoin {
				continue
			}
			var cIdx int
			var cColID, pColID uint32
			if int(e.Left) == pIdx {
				cIdx = int(e.Right)
				pColID = e.LeftColID
				cColID = e.RightColID
			} else {
				cIdx = int(e.Left)
				pColID = e.RightColID
				cColID = e.LeftColID
			}
			if cIdx == pIdx || !active[cIdx] {
				continue
			}
			cRel := &in.Relations[cIdx]

			// Match verified FK constraint Child.fk -> Parent.pk.
			var matchedFK *FKConstraint
			for fi := range g.FKs {
				fk := &g.FKs[fi]
				if fk.ChildTableID == cRel.TableID && fk.ChildFKColID == cColID &&
					fk.ParentTableID == pRel.TableID && fk.ParentPKColID == pColID &&
					fk.ParentPKUnique {
					if joinType == JoinTypeLeft || fk.FKVerified {
						matchedFK = fk
						break
					}
				}
			}
			if matchedFK == nil {
				continue
			}

			// Verify every projected column from Parent is either Parent.pk or
			// functionally determined by Child.fk within Child (exact & null-safe).
			allDetermined := true
			remapped := 0
			for _, ref := range projected {
				if ref.TableID != pRel.TableID {
					continue
				}
				if ref.ColID == pColID {
					remapped++
					continue
				}
				ok, _, _ := g.Determines(cRel.TableID, cColID, ref.ColID)
				if !ok {
					allDetermined = false
					break
				}
				remapped++
			}
			if !allDetermined {
				continue
			}

			injectNN := joinType == JoinTypeInner && !matchedFK.ChildFKNotNull && !relHasInjected[cIdx]
			if injectNN {
				nnPred := CBOPredicate{
					ColID: cColID,
					Op:    CBOPredIsNotNull,
					Kind:  storeio.VCS1KindInt64,
				}
				relHasInjected[cIdx] = true
				relInjectedPred[cIdx] = nnPred
				injected = append(injected, nnPred)
			}

			active[pIdx] = false
			activeCount--
			elimList = append(elimList, EliminatedJoin{
				ParentTableID:     pRel.TableID,
				ChildTableID:      cRel.TableID,
				ParentPKColID:     pColID,
				ChildFKColID:      cColID,
				InjectNotNull:     injectNN,
				ProjectedRemapped: remapped,
			})
			changed = true
			break
		}
	}

	if len(elimList) == 0 {
		res.PlanInput = in
		return res
	}

	// Record surviving relation's original index for predStrings alignment.
	// Compact surviving relations and remap edge indices into caller scratch.
	newRels := sc.elimRels[:0]
	predCursor := 0
	for i := range n {
		if !active[i] {
			continue
		}
		origIdxMap[i] = len(newRels)
		sc.elimOrigIdx[len(newRels)] = i
		r := in.Relations[i]
		if relHasInjected[i] {
			if predCursor+len(r.Preds)+1 <= len(sc.elimPreds) {
				start := predCursor
				for _, p := range r.Preds {
					sc.elimPreds[predCursor] = p
					predCursor++
				}
				sc.elimPreds[predCursor] = relInjectedPred[i]
				predCursor++
				r.Preds = sc.elimPreds[start:predCursor]
			}
		}
		newRels = append(newRels, r)
	}
	newEdges := sc.elimEdges[:0]
	for i := range in.Edges {
		e := in.Edges[i]
		if int(e.Left) >= n || int(e.Right) >= n {
			continue
		}
		nl := origIdxMap[e.Left]
		nr := origIdxMap[e.Right]
		if nl < 0 || nr < 0 || nl == nr {
			continue
		}
		e.Left = uint8(nl)
		e.Right = uint8(nr)
		newEdges = append(newEdges, e)
	}

	sc.elimRels = newRels
	sc.elimEdges = newEdges
	sc.elimList = elimList
	sc.elimInjected = injected

	res.PlanInput = CBOJoinOrderInput{
		Relations:         newRels,
		Edges:             newEdges,
		NodeCount:         in.NodeCount,
		Params:            in.Params,
		AllowCrossProduct: in.AllowCrossProduct,
	}
	res.Eliminated = elimList
	res.InjectedPreds = injected
	res.EliminatedCount = len(elimList)
	return res
}

// --- BSI1 < 1 µs Exact Multi-Predicate Cardinality Estimator ---

// BSIPredBitmap binds a single predicate shape to a live, zero-copy RoaringView
// posting bitmap for sub-microsecond PopCount(AND(...)) intersection.
type BSIPredBitmap struct {
	ColID  uint32
	Op     CBOPredOp
	Key    uint64
	KeyHi  uint64
	Hash   uint64
	Bitmap *storeio.RoaringView
}

// BSIColumnBinding binds a column ID to a live BSI1, VBD1, or VFD1 view.
type BSIColumnBinding struct {
	ColID   uint32
	Kind    storeio.VCS1Kind
	BSI     *storeio.BSIView
	Dict    *storeio.DictBSIView
	VFD     *storeio.FuncDepView
	DetDict *storeio.DictBSIView
}

// BSITableIndex exposes live compressed-domain indexes for exact CBO cardinality
// estimation on one table.
type BSITableIndex struct {
	TableID   uint32
	TotalRows uint64
	Bitmaps   []BSIPredBitmap
	Columns   []BSIColumnBinding
}

// BSICardEstimate captures exact BSI1/Roaring cardinality versus the naive
// independence-assumption estimate (sel(a) * sel(b) * ...).
type BSICardEstimate struct {
	ExactRows        uint64
	TotalRows        uint64
	ExactSelectivity float64
	IndepRows        float64
	SkewFactor       float64
	UsedBSI          bool
	Empty            bool
	PredsEvaluated   int
}

// SOTACBOScratch holds reusable working memory so warm FD rewriting, VFD1
// predicate pushdown, BSI1 exact cardinality intersection, and DPsub join
// ordering execute at 0 B/op, 0 allocs/op. Not safe for concurrent use.
type SOTACBOScratch struct {
	dp   CBODPScratch
	bsi  storeio.BSIScratch
	dict storeio.DictBSIScratch
	vcc  storeio.VCC1Scratch
	rp   storeio.RoaringScratch

	vrpBufA  []byte
	vrpBufB  []byte
	fdVRPBuf []byte
	neqBuf   []byte
	actBuf   []byte
	vA       storeio.RoaringView
	vB       storeio.RoaringView
	vFD      storeio.RoaringView
	vAct     storeio.RoaringView

	bmPtrs   [sotaMaxBMSlots]*storeio.RoaringView
	bmOrder  [sotaMaxBMSlots]int
	colIdx   [sotaMaxBMSlots]int
	predUsed [sotaMaxBMSlots]bool
	inSort   [8]int64

	// Zero-CRC32C L1-resident chunk-word scratch (8 KiB each) for < 1 us BSI1/VRP1 PopCount(AND).
	curWords   [1024]uint64
	sliceWords [1024]uint64
	rangeOut   [1024]uint64
	rangeTmp   [1024]uint64
	efTmpA     [4096]uint16
	efTmpB     [4096]uint16

	gbKeys       []uint32
	gbDropped    []DependentCarry
	fdCodes      []uint32
	elimList     []EliminatedJoin
	elimInjected []CBOPredicate
	elimRels     []CBOMultiWayRelation
	elimEdges    []CBOJoinEdge
	elimOrigIdx  [MaxCBODPRelations]int
	elimPreds    [MaxCBODPRelations * 16]CBOPredicate

	exactRels       [MaxCBODPRelations]CBOMultiWayRelation
	exactEdges      [32]CBOJoinEdge
	exactPreds      [MaxCBODPRelations]CBOPredicate
	exactStatsBuf   [MaxCBODPRelations][sotaMaxExactStatsBuf]byte
	exactStatsViews [MaxCBODPRelations]storeio.VCS1StatsView
	exactColIDs     [sotaMaxExactCols]uint32
	exactCols       [sotaMaxExactCols]storeio.VCS1ColumnView
}

// NewSOTACBOScratch allocates a reusable SOTACBOScratch.
func NewSOTACBOScratch() *SOTACBOScratch {
	return &SOTACBOScratch{
		vrpBufA:      make([]byte, 0, 16384),
		vrpBufB:      make([]byte, 0, 16384),
		fdVRPBuf:     make([]byte, 0, 16384),
		neqBuf:       make([]byte, 0, 16384),
		actBuf:       make([]byte, 0, 16384),
		gbKeys:       make([]uint32, 0, sotaMaxFDNodes),
		gbDropped:    make([]DependentCarry, 0, sotaMaxFDNodes),
		fdCodes:      make([]uint32, 0, 256),
		elimList:     make([]EliminatedJoin, 0, MaxCBODPRelations),
		elimInjected: make([]CBOPredicate, 0, MaxCBODPRelations),
		elimRels:     make([]CBOMultiWayRelation, 0, MaxCBODPRelations),
		elimEdges:    make([]CBOJoinEdge, 0, 32),
	}
}

func findPredBitmap(tbl *BSITableIndex, p CBOPredicate) *storeio.RoaringView {
	if tbl == nil || len(tbl.Bitmaps) == 0 {
		return nil
	}
	for i := range tbl.Bitmaps {
		b := &tbl.Bitmaps[i]
		if b.ColID != p.ColID || b.Op != p.Op || b.Bitmap == nil {
			continue
		}
		if p.Kind == storeio.VCS1KindString {
			if b.Hash == p.Hash && b.Key == p.Key && b.KeyHi == p.KeyHi {
				return b.Bitmap
			}
		} else if b.Key == p.Key && b.KeyHi == p.KeyHi {
			return b.Bitmap
		}
	}
	return nil
}

func findColBinding(tbl *BSITableIndex, colID uint32) int {
	if tbl == nil {
		return -1
	}
	for i := range tbl.Columns {
		if tbl.Columns[i].ColID == colID {
			return i
		}
	}
	return -1
}

// indepEstimateRows computes the naive independence-assumption row count
// (RowCount * prod(sel(p_i))) ignoring VCS1 pairwise correlations.
func indepEstimateRows(stats *storeio.VCS1StatsView, preds []CBOPredicate, fallbackTotal uint64) float64 {
	total := float64(fallbackTotal)
	if stats != nil && stats.Verified && stats.RowCount > 0 {
		total = float64(stats.RowCount)
	}
	if total <= 0 {
		return 0
	}
	sel := 1.0
	for i := range preds {
		sel *= CBOSelectivity(stats, preds[i])
	}
	return total * clamp01(sel)
}

func int64FromOrderKey(k uint64, kind storeio.VCS1Kind) int64 {
	if kind == storeio.VCS1KindBool {
		if k != 0 {
			return 1
		}
		return 0
	}
	return int64(k ^ (uint64(1) << 63))
}

func canEvalColPred(cb *BSIColumnBinding, p CBOPredicate, predStr string) bool {
	if cb == nil {
		return false
	}
	if cb.VFD != nil && cb.DetDict != nil && p.Op == CBOPredEq && predStr != "" {
		return true
	}
	if cb.Dict != nil && (p.Op == CBOPredEq || p.Op == CBOPredLikePrefix) && predStr != "" {
		return true
	}
	if cb.BSI != nil {
		switch p.Op {
		case CBOPredEq, CBOPredNEq, CBOPredLT, CBOPredLE, CBOPredGT, CBOPredGE,
			CBOPredBetween, CBOPredIn, CBOPredIsNull, CBOPredIsNotNull:
			return true
		}
	}
	return false
}

// EstimateExactCardinality computes the exact correlated cardinality of a
// conjunction of predicates by intersecting live BSI1/VBD1/VFD1/RoaringView
// bitmaps (PopCount(AND(...))). Returns (est, true) only when ALL predicates
// were evaluated exactly; otherwise returns (est, false) (fail-closed).
// Allocates 0 B/op, 0 allocs/op warm.
func EstimateExactCardinality(
	tbl *BSITableIndex,
	stats *storeio.VCS1StatsView,
	preds []CBOPredicate,
	predStrings []string,
	sc *SOTACBOScratch,
) (BSICardEstimate, bool) {
	var est BSICardEstimate
	if tbl == nil || len(preds) == 0 || len(preds) > sotaMaxBMSlots {
		return est, false
	}
	totalRows := tbl.TotalRows
	if totalRows == 0 && stats != nil && stats.Verified {
		totalRows = stats.RowCount
	}
	if totalRows == 0 {
		return est, false
	}
	if sc == nil {
		sc = NewSOTACBOScratch()
	}

	bmCount := 0
	colCount := 0
	for i := range preds {
		p := preds[i]
		pStr := ""
		if i < len(predStrings) {
			pStr = predStrings[i]
		}
		if bm := findPredBitmap(tbl, p); bm != nil {
			sc.bmPtrs[bmCount] = bm
			bmCount++
			continue
		}
		ci := findColBinding(tbl, p.ColID)
		if ci < 0 || !canEvalColPred(&tbl.Columns[ci], p, pStr) {
			return est, false
		}
		sc.colIdx[colCount] = (i << 16) | ci
		colCount++
	}

	// Keep CBOPredIsNull after non-null predicates so mask is populated when possible
	// (and IsNull as final predicate computes mask.Count() - bsi.Count(mask) in O(1)).
	if colCount > 1 {
		write := 0
		for i := range colCount {
			pi := sc.colIdx[i] >> 16
			if preds[pi].Op != CBOPredIsNull {
				if write != i {
					sc.colIdx[write], sc.colIdx[i] = sc.colIdx[i], sc.colIdx[write]
				}
				write++
			}
		}
	}

	var exact uint64
	var mask *storeio.RoaringView
	useA := true

	// Fast path 0: pure RoaringView intersection without 32 KB stack zeroing or CRC32C.
	if bmCount > 0 && colCount == 0 {
		for i := range bmCount {
			sc.bmOrder[i] = i
		}
		for i := 1; i < bmCount; i++ {
			key := sc.bmOrder[i]
			kc := sc.bmPtrs[key].Count()
			j := i - 1
			for j >= 0 && sc.bmPtrs[sc.bmOrder[j]].Count() > kc {
				sc.bmOrder[j+1] = sc.bmOrder[j]
				j--
			}
			sc.bmOrder[j+1] = key
		}
		first := sc.bmPtrs[sc.bmOrder[0]]
		if first.Count() == 0 {
			exact = 0
		} else if bmCount == 1 {
			exact = first.Count()
		} else if bmCount == 2 {
			exact = vrp1CountAndFast(first, sc.bmPtrs[sc.bmOrder[1]], totalRows, sc)
		} else {
			exact = vrp1CountAndManyFast(sc.bmPtrs[:bmCount], sc.bmOrder[:bmCount], totalRows, sc)
		}
		indep := indepEstimateRows(stats, preds, totalRows)
		exactF := float64(exact)
		denom, num := indep, exactF
		if denom < 1 {
			denom = 1
		}
		if num < 1 {
			num = 1
		}
		skew := num / denom
		if denom > num {
			skew = denom / num
		}
		return BSICardEstimate{
			ExactRows:        exact,
			TotalRows:        totalRows,
			ExactSelectivity: clamp01(exactF / float64(totalRows)),
			IndepRows:        indep,
			SkewFactor:       skew,
			UsedBSI:          true,
			Empty:            exact == 0,
			PredsEvaluated:   len(preds),
		}, true
	}

	// Fast path 0b: pure live BSI1 conjunction evaluated chunk-by-chunk directly
	// on L1-resident [1024]uint64 words — zero VRP1 encoding, zero CRC32C!
	if allLiveBSIWords(tbl, preds, colCount, sc.colIdx[:colCount]) {
		if cnt, ok := evalLiveBSIWordPopCount(tbl, preds, bmCount, sc.bmPtrs[:bmCount], colCount, sc.colIdx[:colCount], totalRows, sc); ok {
			exact = cnt
			indep := indepEstimateRows(stats, preds, totalRows)
			exactF := float64(exact)
			denom, num := indep, exactF
			if denom < 1 {
				denom = 1
			}
			if num < 1 {
				num = 1
			}
			skew := num / denom
			if denom > num {
				skew = denom / num
			}
			return BSICardEstimate{
				ExactRows:        exact,
				TotalRows:        totalRows,
				ExactSelectivity: clamp01(exactF / float64(totalRows)),
				IndepRows:        indep,
				SkewFactor:       skew,
				UsedBSI:          true,
				Empty:            exact == 0,
				PredsEvaluated:   len(preds),
			}, true
		}
	}

	// Fast path 1: intersect pre-indexed RoaringView bitmaps smallest-first.
	if bmCount > 0 {
		for i := range bmCount {
			sc.bmOrder[i] = i
		}
		for i := 1; i < bmCount; i++ {
			key := sc.bmOrder[i]
			kc := sc.bmPtrs[key].Count()
			j := i - 1
			for j >= 0 && sc.bmPtrs[sc.bmOrder[j]].Count() > kc {
				sc.bmOrder[j+1] = sc.bmOrder[j]
				j--
			}
			sc.bmOrder[j+1] = key
		}
		first := sc.bmPtrs[sc.bmOrder[0]]
		if first.Count() == 0 {
			exact = 0
			colCount = 0 // short-circuit remaining live BSI predicates
		} else if bmCount == 1 {
			mask = first
			if colCount == 0 {
				exact = first.Count()
			}
		} else if bmCount == 2 && colCount == 0 {
			// Pure zero-buffer, zero-CRC32C SIMD popcount intersection!
			exact = storeio.CountAnd(first, sc.bmPtrs[sc.bmOrder[1]])
		} else {
			cur := first
			lastStep := bmCount - 1
			if colCount == 0 {
				// Leave the last bitmap for pure CountAnd without materializing output.
				lastStep = bmCount - 2
			}
			aborted := false
			for s := 1; s <= lastStep; s++ {
				next := sc.bmPtrs[sc.bmOrder[s]]
				if next.Count() == 0 {
					exact = 0
					colCount = 0
					aborted = true
					break
				}
				var err error
				if useA {
					sc.vrpBufA, err = storeio.AndInto(sc.vrpBufA[:0], cur, next, &sc.rp)
					if err != nil {
						return est, false
					}
					if err := storeio.OpenVRP1Into(sc.vrpBufA, &sc.vA); err != nil {
						return est, false
					}
					cur = &sc.vA
				} else {
					sc.vrpBufB, err = storeio.AndInto(sc.vrpBufB[:0], cur, next, &sc.rp)
					if err != nil {
						return est, false
					}
					if err := storeio.OpenVRP1Into(sc.vrpBufB, &sc.vB); err != nil {
						return est, false
					}
					cur = &sc.vB
				}
				useA = !useA
				if cur.Count() == 0 {
					exact = 0
					colCount = 0
					aborted = true
					break
				}
			}
			if !aborted {
				if colCount == 0 {
					exact = storeio.CountAnd(cur, sc.bmPtrs[sc.bmOrder[bmCount-1]])
				} else {
					mask = cur
				}
			}
		}
	}

	// Fast path 2: evaluate remaining live BSI1 / VBD1 / VFD1 predicates with
	// running mask narrowing and instant 0-cardinality short-circuit.
	for idx := range colCount {
		packed := sc.colIdx[idx]
		pi := packed >> 16
		ci := packed & 0xFFFF
		p := preds[pi]
		cb := &tbl.Columns[ci]
		pStr := ""
		if pi < len(predStrings) {
			pStr = predStrings[pi]
		}
		isLast := idx == colCount-1

		if cb.BSI != nil && (p.Op == CBOPredIsNull || p.Op == CBOPredIsNotNull) {
			if isLast {
				nonNull := cb.BSI.Count(mask)
				if p.Op == CBOPredIsNotNull {
					exact = nonNull
				} else if mask != nil {
					exact = mask.Count() - nonNull
				} else {
					exact = totalRows - nonNull
				}
				break
			}
		}

		// Final NEq can compute exact count via active - eq without materializing AndNot.
		if isLast && cb.BSI != nil && p.Op == CBOPredNEq {
			var err error
			target := int64FromOrderKey(p.Key, cb.Kind)
			nonNull := cb.BSI.Count(mask)
			if nonNull == 0 {
				exact = 0
				break
			}
			sc.vrpBufA, err = cb.BSI.EqInto(sc.vrpBufA[:0], target, mask, &sc.bsi)
			if err != nil {
				return est, false
			}
			if err := storeio.OpenVRP1Into(sc.vrpBufA, &sc.vA); err != nil {
				return est, false
			}
			exact = nonNull - sc.vA.Count()
			break
		}

		var outBuf []byte
		var outView *storeio.RoaringView
		if useA {
			outBuf = sc.vrpBufA[:0]
			outView = &sc.vA
		} else {
			outBuf = sc.vrpBufB[:0]
			outView = &sc.vB
		}

		var err error
		switch {
		case cb.VFD != nil && cb.DetDict != nil && p.Op == CBOPredEq && pStr != "":
			outBuf, err = cb.VFD.FilterEqViaDictAInto(outBuf, cb.DetDict, []byte(pStr), mask, &sc.vcc)
		case cb.Dict != nil && p.Op == CBOPredEq && pStr != "":
			outBuf, err = cb.Dict.EqStringInto(outBuf, []byte(pStr), mask, &sc.dict)
		case cb.Dict != nil && p.Op == CBOPredLikePrefix && pStr != "":
			outBuf, err = cb.Dict.PrefixInto(outBuf, []byte(pStr), mask, &sc.dict)
		case cb.BSI != nil:
			outBuf, err = evalBSIPredInto(outBuf, cb.BSI, cb.Kind, p, mask, sc)
		default:
			return est, false
		}
		if err != nil {
			return est, false
		}
		if err := storeio.OpenVRP1Into(outBuf, outView); err != nil {
			return est, false
		}
		if useA {
			sc.vrpBufA = outBuf
		} else {
			sc.vrpBufB = outBuf
		}
		useA = !useA
		mask = outView
		if mask.Count() == 0 {
			exact = 0
			break
		}
		if isLast {
			exact = mask.Count()
		}
	}

	indep := indepEstimateRows(stats, preds, totalRows)
	exactF := float64(exact)
	denom := indep
	if denom < 1 {
		denom = 1
	}
	num := exactF
	if num < 1 {
		num = 1
	}
	skew := num / denom
	if denom > num {
		skew = denom / num
	}
	est = BSICardEstimate{
		ExactRows:        exact,
		TotalRows:        totalRows,
		ExactSelectivity: clamp01(exactF / float64(totalRows)),
		IndepRows:        indep,
		SkewFactor:       skew,
		UsedBSI:          true,
		Empty:            exact == 0,
		PredsEvaluated:   len(preds),
	}
	return est, true
}

func evalBSIPredInto(dst []byte, bsi *storeio.BSIView, kind storeio.VCS1Kind, p CBOPredicate, mask *storeio.RoaringView, sc *SOTACBOScratch) ([]byte, error) {
	switch p.Op {
	case CBOPredEq:
		return bsi.EqInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredNEq:
		active := bsi.EBM()
		if mask != nil {
			var err error
			sc.actBuf, err = storeio.AndInto(sc.actBuf[:0], bsi.EBM(), mask, &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := storeio.OpenVRP1Into(sc.actBuf, &sc.vAct); err != nil {
				return dst, err
			}
			active = &sc.vAct
		}
		var err error
		sc.neqBuf, err = bsi.EqInto(sc.neqBuf[:0], int64FromOrderKey(p.Key, kind), active, &sc.bsi)
		if err != nil {
			return dst, err
		}
		if err := storeio.OpenVRP1Into(sc.neqBuf, &sc.vFD); err != nil {
			return dst, err
		}
		return storeio.AndNotInto(dst, active, &sc.vFD, &sc.rp)
	case CBOPredLT:
		return bsi.LTInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredLE:
		return bsi.LEInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredGT:
		return bsi.GTInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredGE:
		return bsi.GEInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredBetween:
		lo := int64FromOrderKey(p.Key, kind)
		hi := int64FromOrderKey(p.KeyHi, kind)
		return bsi.BetweenInto(dst, lo, hi, true, true, mask, &sc.bsi)
	case CBOPredIn:
		n := int(p.InLen)
		if n > len(p.InKeys) {
			n = len(p.InKeys)
		}
		vals := sc.inSort[:n]
		for i := range n {
			vals[i] = int64FromOrderKey(p.InKeys[i], kind)
		}
		slices.Sort(vals)
		return bsi.InSortedInto(dst, vals, mask, &sc.bsi)
	case CBOPredIsNotNull:
		if mask == nil {
			return append(dst, bsi.EBM().Raw()...), nil
		}
		return storeio.AndInto(dst, bsi.EBM(), mask, &sc.rp)
	case CBOPredIsNull:
		if mask != nil {
			return storeio.AndNotInto(dst, mask, bsi.EBM(), &sc.rp)
		}
		return dst, storeio.ErrBSI1Corrupt
	default:
		return dst, storeio.ErrBSI1Corrupt
	}
}

// buildExactVCS1StatsInto writes a compact, CRC32C-verified VCS1StatsView into
// dst preserving the table's true RowCount and join-column (NDV, NullCount)
// metadata while encoding the exact BSI1-intersected row count as a single MCV
// entry on sotaSyntheticColID. Zero heap allocations.
func buildExactVCS1StatsInto(
	dst []byte,
	view *storeio.VCS1StatsView,
	orig *storeio.VCS1StatsView,
	totalRows uint64,
	exactMatched uint64,
	joinCols []uint32,
	sc *SOTACBOScratch,
) (uint32, bool) {
	if totalRows == 0 {
		return 0, false
	}
	if exactMatched > totalRows {
		exactMatched = totalRows
	}

	// Collect unique join columns present in orig, sorted ascending by colID.
	nCols := 0
	if orig != nil && orig.Verified {
		for _, cid := range joinCols {
			if cid >= sotaSyntheticColID || nCols >= sotaMaxExactCols-1 {
				continue
			}
			dup := false
			for j := range nCols {
				if sc.exactColIDs[j] == cid {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			cv, ok := orig.LookupColumn(cid)
			if !ok {
				continue
			}
			sc.exactColIDs[nCols] = cid
			sc.exactCols[nCols] = cv
			nCols++
		}
		// Insertion sort by ascending ColID (required by OpenVCS1Into).
		for i := 1; i < nCols; i++ {
			id := sc.exactColIDs[i]
			cv := sc.exactCols[i]
			j := i - 1
			for j >= 0 && sc.exactColIDs[j] > id {
				sc.exactColIDs[j+1] = sc.exactColIDs[j]
				sc.exactCols[j+1] = sc.exactCols[j]
				j--
			}
			sc.exactColIDs[j+1] = id
			sc.exactCols[j+1] = cv
		}
	}

	synthColID := sotaSyntheticColID
	totalCols := nCols + 1
	payloadLen := nCols*sotaVCS1ColHdrLen + sotaVCS1ColHdrLen
	if exactMatched > 0 {
		payloadLen += sotaVCS1MCVLen
	}
	totalLen := sotaVCS1HdrLen + totalCols*sotaVCS1DirLen + payloadLen + sotaVCS1CRCLen
	if totalLen > len(dst) {
		return 0, false
	}

	buf := dst[:totalLen]
	clear(buf)
	buf[0], buf[1], buf[2], buf[3] = 'V', 'C', 'S', '1'
	buf[4] = 1
	binary.LittleEndian.PutUint16(buf[6:8], uint16(totalCols))
	binary.LittleEndian.PutUint64(buf[8:16], totalRows)
	binary.LittleEndian.PutUint32(buf[20:24], uint32(payloadLen))

	dirPos := sotaVCS1HdrLen
	payStart := sotaVCS1HdrLen + totalCols*sotaVCS1DirLen
	cursor := uint32(0)

	// Write preserved join columns (fixed 48 B header, exact NDV & null counts).
	for i := range nCols {
		cv := &sc.exactCols[i]
		nonNull := cv.NonNullCount
		nullCnt := cv.NullCount
		if nonNull+nullCnt != totalRows {
			// Rescale defensively to guarantee OpenVCS1Into invariant.
			if orig != nil && orig.RowCount > 0 {
				nullCnt = uint64(math.Round(float64(cv.NullCount) * float64(totalRows) / float64(orig.RowCount)))
				if nullCnt > totalRows {
					nullCnt = totalRows
				}
				nonNull = totalRows - nullCnt
			} else {
				nonNull = totalRows
				nullCnt = 0
			}
		}
		d := buf[dirPos:]
		binary.LittleEndian.PutUint32(d[0:4], cv.ColID)
		binary.LittleEndian.PutUint32(d[4:8], cursor)
		binary.LittleEndian.PutUint32(d[8:12], sotaVCS1ColHdrLen)
		d[12] = byte(cv.Kind)
		d[13] = storeio.VCS1FlagExactNDV
		dirPos += sotaVCS1DirLen

		p := buf[payStart+int(cursor):]
		binary.LittleEndian.PutUint64(p[0:8], nonNull)
		binary.LittleEndian.PutUint64(p[8:16], nullCnt)
		binary.LittleEndian.PutUint64(p[16:24], cv.NDV)
		cursor += sotaVCS1ColHdrLen
	}

	// Write synthetic column encoding exactMatched / totalRows.
	colLen := uint32(sotaVCS1ColHdrLen)
	mcvCnt := uint16(0)
	nonNull := uint64(0)
	nullCnt := totalRows
	if exactMatched > 0 {
		colLen += sotaVCS1MCVLen
		mcvCnt = 1
		nonNull = totalRows
		nullCnt = 0
	}
	d := buf[dirPos:]
	binary.LittleEndian.PutUint32(d[0:4], synthColID)
	binary.LittleEndian.PutUint32(d[4:8], cursor)
	binary.LittleEndian.PutUint32(d[8:12], colLen)
	d[12] = byte(storeio.VCS1KindInt64)
	d[13] = storeio.VCS1FlagExactNDV

	p := buf[payStart+int(cursor):]
	binary.LittleEndian.PutUint64(p[0:8], nonNull)
	binary.LittleEndian.PutUint64(p[8:16], nullCnt)
	binary.LittleEndian.PutUint64(p[16:24], 1)
	binary.LittleEndian.PutUint16(p[44:46], mcvCnt)
	if exactMatched > 0 {
		m := p[sotaVCS1ColHdrLen:]
		binary.LittleEndian.PutUint64(m[0:8], 1)
		binary.LittleEndian.PutUint64(m[8:16], exactMatched)
	}

	crc := storeio.PageChecksum(buf[:totalLen-sotaVCS1CRCLen])
	binary.LittleEndian.PutUint32(buf[totalLen-sotaVCS1CRCLen:], crc)

	if err := storeio.OpenVCS1Into(buf, view); err != nil {
		return 0, false
	}
	return synthColID, true
}

// SOTAPlanResult holds the exact BSI1-estimated, FD-rewritten physical plan and
// diagnostic telemetry comparing exact vs independence-assumption estimates.
type SOTAPlanResult struct {
	Plan              PhysicalPlan
	OK                bool
	ShortCircuitEmpty bool
	JoinElim          JoinEliminationResult
	GroupBy           GroupByRewriteResult
	Estimates         [MaxCBODPRelations]BSICardEstimate
	MaxSkewFactor     float64
}

func findBSITable(tables []BSITableIndex, tableID uint32) *BSITableIndex {
	for i := range tables {
		if tables[i].TableID == tableID {
			return &tables[i]
		}
	}
	return nil
}

// OptimizeJoinOrderSOTA runs the full SOTA planning pipeline with 0 B/op, 0 allocs/op warm:
//  1. VCC1 redundant FK join elimination (when fd != nil)
//  2. VCC1 GROUP BY A, B -> GROUP BY A reduction (when fd != nil && len(groupByKeys) > 0)
//  3. BSI1 / Roaring < 1 us exact multi-predicate cardinality estimation fed directly
//     into CBOJoinOrderInput (preserving true RowCount and join-column NDV/null stats)
//  4. Exact bushy DPsub join ordering via OptimizeJoinOrder
func OptimizeJoinOrderSOTA(
	in CBOJoinOrderInput,
	bsiTables []BSITableIndex,
	predStrings [][]string,
	joinType JoinType,
	projected []FKColumnRef,
	groupByTableID uint32,
	groupByKeys []uint32,
	fd *FDGraph,
	sc *SOTACBOScratch,
) SOTAPlanResult {
	var out SOTAPlanResult
	if sc == nil {
		sc = NewSOTACBOScratch()
	}

	// Step 1: Redundant FK join elimination.
	workIn := in
	if fd != nil && len(fd.FKs) > 0 && len(in.Relations) > 1 {
		out.JoinElim = EliminateRedundantFKJoins(in, joinType, projected, fd, sc)
		workIn = out.JoinElim.PlanInput
	}

	// Step 2: GROUP BY A, B -> GROUP BY A algebraic reduction.
	if fd != nil && len(groupByKeys) > 0 {
		out.GroupBy = RewriteGroupBy(fd, groupByTableID, groupByKeys, sc)
	}

	n := len(workIn.Relations)
	if n == 0 {
		return out
	}
	if n > MaxCBODPRelations {
		out.Plan, out.OK = OptimizeJoinOrder(workIn, &sc.dp)
		return out
	}

	// Step 3: Inject exact BSI1/Roaring correlated cardinalities into CBOJoinOrderInput.
	var joinCols [sotaMaxExactCols]uint32
	exactRels := sc.exactRels[:n]
	for i := range n {
		r := workIn.Relations[i]
		exactRels[i] = r

		tbl := findBSITable(bsiTables, r.TableID)
		if tbl == nil || len(r.Preds) == 0 {
			continue
		}
		var pStrs []string
		origI := i
		if out.JoinElim.EliminatedCount > 0 {
			origI = sc.elimOrigIdx[i]
		}
		if origI < len(predStrings) {
			pStrs = predStrings[origI]
		}
		est, ok := EstimateExactCardinality(tbl, r.Stats, r.Preds, pStrs, sc)
		if !ok {
			continue
		}
		out.Estimates[i] = est
		if est.SkewFactor > out.MaxSkewFactor {
			out.MaxSkewFactor = est.SkewFactor
		}
		if est.Empty {
			out.ShortCircuitEmpty = true
		}

		jcLen := 0
		for ei := range workIn.Edges {
			e := workIn.Edges[ei]
			if int(e.Left) == i && jcLen < len(joinCols) {
				joinCols[jcLen] = e.LeftColID
				jcLen++
			}
			if int(e.Right) == i && jcLen < len(joinCols) {
				joinCols[jcLen] = e.RightColID
				jcLen++
			}
		}

		synthColID, synthOK := buildExactVCS1StatsInto(
			sc.exactStatsBuf[i][:],
			&sc.exactStatsViews[i],
			r.Stats,
			est.TotalRows,
			est.ExactRows,
			joinCols[:jcLen],
			sc,
		)
		if !synthOK {
			continue
		}
		sc.exactPreds[i] = CBOPredicate{
			ColID: synthColID,
			Op:    CBOPredEq,
			Kind:  storeio.VCS1KindInt64,
			Key:   1,
			Hash:  1,
		}
		exactRels[i].Stats = &sc.exactStatsViews[i]
		exactRels[i].Preds = sc.exactPreds[i : i+1]
	}

	eCount := len(workIn.Edges)
	if eCount > len(sc.exactEdges) {
		eCount = len(sc.exactEdges)
	}
	copy(sc.exactEdges[:eCount], workIn.Edges[:eCount])

	exactIn := CBOJoinOrderInput{
		Relations:         exactRels,
		Edges:             sc.exactEdges[:eCount],
		NodeCount:         workIn.NodeCount,
		Params:            workIn.Params,
		AllowCrossProduct: workIn.AllowCrossProduct,
	}

	// Step 4: Run exact bushy DPsub join ordering.
	out.Plan, out.OK = OptimizeJoinOrder(exactIn, &sc.dp)
	return out
}

// --- Zero-CRC32C VRP1 & BSI1 Chunk-Word Evaluator (< 1 us warm, 0 B/op) ---

const (
	sotaVRPHdrLen = 20
	sotaVRPDirLen = 12
	sotaVRPCRCLen = 4
)

func vrp1Parts(rv *storeio.RoaringView) (dir, payload []byte, chunks int) {
	if rv == nil {
		return nil, nil, 0
	}
	raw := rv.Raw()
	if len(raw) < sotaVRPHdrLen+sotaVRPCRCLen {
		return nil, nil, 0
	}
	cc := int(binary.LittleEndian.Uint32(raw[8:12]))
	dirEnd := sotaVRPHdrLen + cc*sotaVRPDirLen
	payEnd := len(raw) - sotaVRPCRCLen
	if cc <= 0 || dirEnd > payEnd {
		return nil, nil, 0
	}
	return raw[sotaVRPHdrLen:dirEnd], raw[dirEnd:payEnd], cc
}

func vrp1ChunkAt(dir, payload []byte, chunks, i int) (key uint16, kind storeio.RoaringKind, card, elemCount int, data []byte) {
	e := dir[i*sotaVRPDirLen : (i+1)*sotaVRPDirLen]
	key = binary.LittleEndian.Uint16(e[0:2])
	kind = storeio.RoaringKind(e[2])
	card = int(binary.LittleEndian.Uint16(e[4:6])) + 1
	elemCount = int(binary.LittleEndian.Uint16(e[6:8]))
	off := int(binary.LittleEndian.Uint32(e[8:12]))
	end := len(payload)
	if i+1 < chunks {
		end = int(binary.LittleEndian.Uint32(dir[(i+1)*sotaVRPDirLen+8 : (i+1)*sotaVRPDirLen+12]))
	}
	if off < 0 || end < off || end > len(payload) {
		return key, kind, 0, 0, nil
	}
	return key, kind, card, elemCount, payload[off:end]
}

func vrp1FindChunk(dir, payload []byte, chunks int, target uint16) (kind storeio.RoaringKind, card, elemCount int, data []byte, ok bool) {
	// Single-chunk fast path (covers all tables <= 65,536 rows in 1 compare!).
	if chunks == 1 {
		if binary.LittleEndian.Uint16(dir[0:2]) != target {
			return 0, 0, 0, nil, false
		}
		_, kind, card, elemCount, data = vrp1ChunkAt(dir, payload, 1, 0)
		return kind, card, elemCount, data, card > 0
	}
	lo, hi := 0, chunks
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		mk := binary.LittleEndian.Uint16(dir[mid*sotaVRPDirLen : mid*sotaVRPDirLen+2])
		if mk < target {
			lo = mid + 1
		} else if mk > target {
			hi = mid
		} else {
			_, kind, card, elemCount, data = vrp1ChunkAt(dir, payload, chunks, mid)
			return kind, card, elemCount, data, card > 0
		}
	}
	return 0, 0, 0, nil, false
}

func efDecodeFast(dst []uint16, data []byte, card int) []uint16 {
	if card <= 0 || len(data) < 4 {
		return dst[:0]
	}
	lowBits := uint(data[0])
	lowBytes := (card*int(lowBits) + 7) >> 3
	if 4+lowBytes > len(data) {
		return dst[:0]
	}
	lowData := data[4 : 4+lowBytes]
	highData := data[4+lowBytes:]
	loMask := uint64((1 << lowBits) - 1)
	out := dst[:card]
	ones := 0
	var bitPos uint64
	var lowBitOff uint64
	wi := 0
	nW := len(highData) >> 3
	for ones < card {
		var w uint64
		if wi < nW {
			w = binary.LittleEndian.Uint64(highData[wi*8:])
		} else if wi*8 < len(highData) {
			off := wi * 8
			for k := 0; off+k < len(highData); k++ {
				w |= uint64(highData[off+k]) << uint(k*8)
			}
		} else {
			break
		}
		for w != 0 && ones < card {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			hi := (bitPos + uint64(tz)) - uint64(ones)
			var lo uint64
			if lowBits > 0 {
				bo := int(lowBitOff >> 3)
				sh := uint(lowBitOff & 7)
				if bo+8 <= len(lowData) {
					lo = (binary.LittleEndian.Uint64(lowData[bo:]) >> sh) & loMask
				} else {
					var tmp uint64
					for k := 0; bo+k < len(lowData) && k < 8; k++ {
						tmp |= uint64(lowData[bo+k]) << uint(k*8)
					}
					lo = (tmp >> sh) & loMask
				}
				if sh+lowBits > 64 && bo+8 < len(lowData) {
					lo |= (uint64(lowData[bo+8]) << (64 - sh)) & loMask
				}
				lowBitOff += uint64(lowBits)
			}
			out[ones] = uint16((hi << lowBits) | lo)
			ones++
		}
		bitPos += 64
		wi++
	}
	return out[:ones]
}

func vrp1ScatterIntoWords(dst []uint64, kind storeio.RoaringKind, card, elemCount int, data []byte, efScratch *[4096]uint16, wCount int) {
	if kind == storeio.RoaringBitmap {
		if len(data) < wCount*8 {
			clear(dst[:wCount])
			return
		}
		for w := range wCount {
			dst[w] = binary.LittleEndian.Uint64(data[w*8:])
		}
		return
	}
	clear(dst[:wCount])
	switch kind {
	case storeio.RoaringArray:
		for i := range elemCount {
			v := binary.LittleEndian.Uint16(data[i*2:])
			dst[v>>6] |= uint64(1) << (v & 63)
		}
	case storeio.RoaringRun:
		for i := range elemCount {
			s := int(binary.LittleEndian.Uint16(data[i*4:]))
			e := s + int(binary.LittleEndian.Uint16(data[i*4+2:]))
			setWordRange(dst[:wCount], s, e)
		}
	case storeio.RoaringEliasFano:
		vals := efDecodeFast(efScratch[:], data, card)
		for _, v := range vals {
			dst[v>>6] |= uint64(1) << (v & 63)
		}
	}
}

func setWordRange(words []uint64, s, e int) {
	if s > e || len(words) == 0 {
		return
	}
	sw, ew := s>>6, e>>6
	if sw >= len(words) {
		return
	}
	if ew >= len(words) {
		ew = len(words) - 1
		e = (ew << 6) | 63
	}
	loMask := ^uint64(0) << uint(s&63)
	hiMask := ^uint64(0) >> uint(63-(e&63))
	if sw == ew {
		words[sw] |= loMask & hiMask
		return
	}
	words[sw] |= loMask
	for w := sw + 1; w < ew; w++ {
		words[w] = ^uint64(0)
	}
	words[ew] |= hiMask
}

func popCountWords(words []uint64) uint64 {
	var total uint64
	i := 0
	for ; i+3 < len(words); i += 4 {
		total += uint64(bits.OnesCount64(words[i]) + bits.OnesCount64(words[i+1]) + bits.OnesCount64(words[i+2]) + bits.OnesCount64(words[i+3]))
	}
	for ; i < len(words); i++ {
		total += uint64(bits.OnesCount64(words[i]))
	}
	return total
}

func andWordsInto(dst, a, b []uint64) bool {
	var any uint64
	i := 0
	for ; i+3 < len(dst); i += 4 {
		w0 := a[i] & b[i]
		w1 := a[i+1] & b[i+1]
		w2 := a[i+2] & b[i+2]
		w3 := a[i+3] & b[i+3]
		dst[i], dst[i+1], dst[i+2], dst[i+3] = w0, w1, w2, w3
		any |= w0 | w1 | w2 | w3
	}
	for ; i < len(dst); i++ {
		w := a[i] & b[i]
		dst[i] = w
		any |= w
	}
	return any != 0
}

func andNotWordsInto(dst, a, b []uint64) bool {
	var any uint64
	i := 0
	for ; i+3 < len(dst); i += 4 {
		w0 := a[i] &^ b[i]
		w1 := a[i+1] &^ b[i+1]
		w2 := a[i+2] &^ b[i+2]
		w3 := a[i+3] &^ b[i+3]
		dst[i], dst[i+1], dst[i+2], dst[i+3] = w0, w1, w2, w3
		any |= w0 | w1 | w2 | w3
	}
	for ; i < len(dst); i++ {
		w := a[i] &^ b[i]
		dst[i] = w
		any |= w
	}
	return any != 0
}

func orWordsInto(dst, a, b []uint64) {
	i := 0
	for ; i+3 < len(dst); i += 4 {
		dst[i] = a[i] | b[i]
		dst[i+1] = a[i+1] | b[i+1]
		dst[i+2] = a[i+2] | b[i+2]
		dst[i+3] = a[i+3] | b[i+3]
	}
	for ; i < len(dst); i++ {
		dst[i] = a[i] | b[i]
	}
}

func efAndCountSameLowBits(dA []byte, cardA int, dB []byte, cardB int) int {
	loBits := uint(dA[0])
	loBytesA := (cardA*int(loBits) + 7) >> 3
	loBytesB := (cardB*int(loBits) + 7) >> 3
	lowA := dA[4 : 4+loBytesA]
	highA := dA[4+loBytesA:]
	lowB := dB[4 : 4+loBytesB]
	highB := dB[4+loBytesB:]
	loMask := uint64((1 << loBits) - 1)
	lenHA, lenHB := len(highA), len(highB)
	lenLA, lenLB := len(lowA), len(lowB)

	loadHigh := func(h []byte, n, wi int) uint64 {
		off := wi * 8
		if off+8 <= n {
			return binary.LittleEndian.Uint64(h[off:])
		}
		var w uint64
		for k := 0; off+k < n; k++ {
			w |= uint64(h[off+k]) << uint(k*8)
		}
		return w
	}
	loadLow := func(l []byte, n int, idx int) uint64 {
		if loBits == 0 {
			return 0
		}
		bo := (idx * int(loBits)) >> 3
		sh := uint((idx * int(loBits)) & 7)
		var w uint64
		if bo+8 <= n {
			w = binary.LittleEndian.Uint64(l[bo:]) >> sh
		} else {
			for k := 0; bo+k < n && k < 8; k++ {
				w |= uint64(l[bo+k]) << uint(k*8)
			}
			w >>= sh
		}
		if sh+loBits > 64 && bo+8 < n {
			w |= uint64(l[bo+8]) << (64 - sh)
		}
		return w & loMask
	}

	var wiA, wiB int
	wA := loadHigh(highA, lenHA, 0)
	wB := loadHigh(highB, lenHB, 0)
	nextHiA := func() (int, bool) {
		for wA == 0 {
			wiA++
			if wiA*8 >= lenHA {
				return 0, false
			}
			wA = loadHigh(highA, lenHA, wiA)
		}
		tz := bits.TrailingZeros64(wA)
		wA &= wA - 1
		return wiA*64 + tz, true
	}
	nextHiB := func() (int, bool) {
		for wB == 0 {
			wiB++
			if wiB*8 >= lenHB {
				return 0, false
			}
			wB = loadHigh(highB, lenHB, wiB)
		}
		tz := bits.TrailingZeros64(wB)
		wB &= wB - 1
		return wiB*64 + tz, true
	}

	ia, ib, cnt := 0, 0, 0
	bpA, ok := nextHiA()
	if !ok {
		return 0
	}
	bpB, ok := nextHiB()
	if !ok {
		return 0
	}
	hiA := bpA - ia
	hiB := bpB - ib
	for {
		if hiA < hiB {
			ia++
			if ia >= cardA {
				return cnt
			}
			bpA, ok = nextHiA()
			if !ok {
				return cnt
			}
			hiA = bpA - ia
			continue
		}
		if hiB < hiA {
			ib++
			if ib >= cardB {
				return cnt
			}
			bpB, ok = nextHiB()
			if !ok {
				return cnt
			}
			hiB = bpB - ib
			continue
		}
		if loadLow(lowA, lenLA, ia) == loadLow(lowB, lenLB, ib) {
			cnt++
		}
		ia++
		ib++
		if ia >= cardA || ib >= cardB {
			return cnt
		}
		bpA, ok = nextHiA()
		if !ok {
			return cnt
		}
		bpB, ok = nextHiB()
		if !ok {
			return cnt
		}
		hiA = bpA - ia
		hiB = bpB - ib
	}
}

func vrp1ChunkAndCountFast(kA storeio.RoaringKind, cA, nA int, dA []byte, kB storeio.RoaringKind, cB, nB int, dB []byte, wCount int, sc *SOTACBOScratch) uint64 {
	if kA == storeio.RoaringBitmap && kB == storeio.RoaringBitmap && len(dA) >= wCount*8 && len(dB) >= wCount*8 && wCount > 0 {
		bA := dA[:wCount*8]
		bB := dB[:wCount*8]
		_ = bA[wCount*8-1]
		_ = bB[wCount*8-1]
		var cnt uint64
		i := 0
		for ; i+3 < wCount; i += 4 {
			o := i * 8
			cnt += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(bA[o:])&binary.LittleEndian.Uint64(bB[o:])) +
				bits.OnesCount64(binary.LittleEndian.Uint64(bA[o+8:])&binary.LittleEndian.Uint64(bB[o+8:])) +
				bits.OnesCount64(binary.LittleEndian.Uint64(bA[o+16:])&binary.LittleEndian.Uint64(bB[o+16:])) +
				bits.OnesCount64(binary.LittleEndian.Uint64(bA[o+24:])&binary.LittleEndian.Uint64(bB[o+24:])))
		}
		for ; i < wCount; i++ {
			o := i * 8
			cnt += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(bA[o:]) & binary.LittleEndian.Uint64(bB[o:])))
		}
		return cnt
	}
	if kA == storeio.RoaringEliasFano && kB == storeio.RoaringEliasFano {
		if len(dA) >= 4 && len(dB) >= 4 && dA[0] == dB[0] {
			return uint64(efAndCountSameLowBits(dA, cA, dB, cB))
		}
		va := efDecodeFast(sc.efTmpA[:], dA, cA)
		vb := efDecodeFast(sc.efTmpB[:], dB, cB)
		return uint64(intersectU16Count(va, vb))
	}
	// Normalize EF to Array using caller scratch (0 stack zeroing!).
	if kA == storeio.RoaringEliasFano {
		va := efDecodeFast(sc.efTmpA[:], dA, cA)
		if kB == storeio.RoaringBitmap {
			var cnt uint64
			for _, v := range va {
				cnt += (binary.LittleEndian.Uint64(dB[(v>>6)*8:]) >> (v & 63)) & 1
			}
			return cnt
		}
		if kB == storeio.RoaringArray {
			var cnt uint64
			i, j := 0, 0
			for i < len(va) && j < nB {
				a := va[i]
				b := binary.LittleEndian.Uint16(dB[j*2:])
				if a < b {
					i++
				} else if b < a {
					j++
				} else {
					cnt++
					i++
					j++
				}
			}
			return cnt
		}
	}
	if kB == storeio.RoaringEliasFano {
		return vrp1ChunkAndCountFast(kB, cB, nB, dB, kA, cA, nA, dA, wCount, sc)
	}
	if kA == storeio.RoaringArray && kB == storeio.RoaringBitmap {
		var cnt uint64
		for i := range nA {
			v := binary.LittleEndian.Uint16(dA[i*2:])
			cnt += (binary.LittleEndian.Uint64(dB[(v>>6)*8:]) >> (v & 63)) & 1
		}
		return cnt
	}
	if kA == storeio.RoaringBitmap && kB == storeio.RoaringArray {
		return vrp1ChunkAndCountFast(kB, cB, nB, dB, kA, cA, nA, dA, wCount, sc)
	}
	if kA == storeio.RoaringArray && kB == storeio.RoaringArray {
		var cnt uint64
		i, j := 0, 0
		for i < nA && j < nB {
			a := binary.LittleEndian.Uint16(dA[i*2:])
			b := binary.LittleEndian.Uint16(dB[j*2:])
			if a < b {
				i++
			} else if b < a {
				j++
			} else {
				cnt++
				i++
				j++
			}
		}
		return cnt
	}
	// General fallback: scatter both into 1024-word scratch and PopCount(AND).
	vrp1ScatterIntoWords(sc.curWords[:], kA, cA, nA, dA, &sc.efTmpA, 1024)
	vrp1ScatterIntoWords(sc.sliceWords[:], kB, cB, nB, dB, &sc.efTmpB, 1024)
	var cnt uint64
	for w := range 1024 {
		cnt += uint64(bits.OnesCount64(sc.curWords[w] & sc.sliceWords[w]))
	}
	return cnt
}

func intersectU16Count(a, b []uint16) int {
	i, j, cnt := 0, 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		if va < vb {
			i++
		} else if vb < va {
			j++
		} else {
			cnt++
			i++
			j++
		}
	}
	return cnt
}

func vrp1CountAndFast(a, b *storeio.RoaringView, totalRows uint64, sc *SOTACBOScratch) uint64 {
	if a == nil || b == nil {
		return 0
	}
	dirA, payA, cA := vrp1Parts(a)
	dirB, payB, cB := vrp1Parts(b)
	if cA == 0 || cB == 0 {
		return 0
	}
	var total uint64
	ia, ib := 0, 0
	for ia < cA && ib < cB {
		ka := binary.LittleEndian.Uint16(dirA[ia*sotaVRPDirLen:])
		kb := binary.LittleEndian.Uint16(dirB[ib*sotaVRPDirLen:])
		if ka < kb {
			ia++
			continue
		}
		if kb < ka {
			ib++
			continue
		}
		_, kindA, cardA, nA, dA := vrp1ChunkAt(dirA, payA, cA, ia)
		_, kindB, cardB, nB, dB := vrp1ChunkAt(dirB, payB, cB, ib)
		total += vrp1ChunkAndCountFast(kindA, cardA, nA, dA, kindB, cardB, nB, dB, chunkWordCount(ka, totalRows), sc)
		ia++
		ib++
	}
	return total
}

func vrp1CountAndManyFast(bms []*storeio.RoaringView, order []int, totalRows uint64, sc *SOTACBOScratch) uint64 {
	first := bms[order[0]]
	dir0, pay0, c0 := vrp1Parts(first)
	if c0 == 0 {
		return 0
	}
	var total uint64
	for ci := range c0 {
		key, k0, card0, n0, d0 := vrp1ChunkAt(dir0, pay0, c0, ci)
		wCount := chunkWordCount(key, totalRows)
		vrp1ScatterIntoWords(sc.curWords[:], k0, card0, n0, d0, &sc.efTmpA, wCount)
		alive := true
		for s := 1; s < len(order); s++ {
			ds, ps, cs := vrp1Parts(bms[order[s]])
			ks, cardS, nS, dataS, ok := vrp1FindChunk(ds, ps, cs, key)
			if !ok {
				alive = false
				break
			}
			if ks == storeio.RoaringBitmap && len(dataS) >= wCount*8 {
				var any uint64
				for w := range wCount {
					v := sc.curWords[w] & binary.LittleEndian.Uint64(dataS[w*8:])
					sc.curWords[w] = v
					any |= v
				}
				if any == 0 {
					alive = false
					break
				}
			} else {
				vrp1ScatterIntoWords(sc.sliceWords[:], ks, cardS, nS, dataS, &sc.efTmpB, wCount)
				if !andWordsInto(sc.curWords[:wCount], sc.curWords[:wCount], sc.sliceWords[:wCount]) {
					alive = false
					break
				}
			}
		}
		if alive {
			total += popCountWords(sc.curWords[:wCount])
		}
	}
	return total
}

func chunkWordCount(key uint16, totalRows uint64) int {
	base := uint64(key) << 16
	if base >= totalRows {
		return 1024
	}
	rem := totalRows - base
	if rem >= 65536 {
		return 1024
	}
	wc := int((rem + 63) >> 6)
	if wc < 1 {
		return 1
	}
	if wc > 1024 {
		return 1024
	}
	return wc
}

func allLiveBSIWords(tbl *BSITableIndex, preds []CBOPredicate, colCount int, colIdx []int) bool {
	if colCount == 0 {
		return false
	}
	for i := range colCount {
		packed := colIdx[i]
		pi := packed >> 16
		ci := packed & 0xFFFF
		cb := &tbl.Columns[ci]
		if cb.BSI == nil {
			return false
		}
		switch preds[pi].Op {
		case CBOPredEq, CBOPredNEq, CBOPredLT, CBOPredLE, CBOPredGT, CBOPredGE, CBOPredBetween, CBOPredIsNotNull, CBOPredIsNull:
		default:
			return false
		}
	}
	return true
}

func bsiChunkFilterWordsGE(cur, sWords, out, tmp []uint64, bsi *storeio.BSIView, key uint16, loU uint64, bw int, ef *[4096]uint16) bool {
	if loU == 0 {
		return true
	}
	wCount := len(cur)
	clear(out)
	hasOut := false
	curAlive := true
	for b := bw - 1; b >= 0 && curAlive; b-- {
		sd, sp, scs := vrp1Parts(bsi.Slice(b))
		sk, sCard, sN, sData, ok := vrp1FindChunk(sd, sp, scs, key)
		if (loU>>uint(b))&1 != 0 {
			if !ok {
				curAlive = false
				break
			}
			curAlive = applyChunkAnd(cur, sk, sCard, sN, sData, sWords, ef, wCount)
		} else if ok {
			vrp1ScatterIntoWords(sWords, sk, sCard, sN, sData, ef, wCount)
			if andWordsInto(tmp, cur, sWords) {
				orWordsInto(out, out, tmp)
				hasOut = true
			}
			curAlive = andNotWordsInto(cur, cur, sWords)
		}
	}
	if curAlive {
		if hasOut {
			orWordsInto(cur, cur, out)
		}
		return true
	}
	if hasOut {
		copy(cur, out)
		return true
	}
	return false
}

func bsiChunkFilterWordsLE(cur, sWords, out, tmp []uint64, bsi *storeio.BSIView, key uint16, hiU uint64, bw int, ef *[4096]uint16) bool {
	wCount := len(cur)
	clear(out)
	hasOut := false
	curAlive := true
	for b := bw - 1; b >= 0 && curAlive; b-- {
		sd, sp, scs := vrp1Parts(bsi.Slice(b))
		sk, sCard, sN, sData, ok := vrp1FindChunk(sd, sp, scs, key)
		if (hiU>>uint(b))&1 == 0 {
			if !ok {
				continue
			}
			curAlive = applyChunkAndNot(cur, sk, sCard, sN, sData, sWords, ef, wCount)
		} else {
			if !ok {
				orWordsInto(out, out, cur)
				hasOut = true
				curAlive = false
				break
			}
			vrp1ScatterIntoWords(sWords, sk, sCard, sN, sData, ef, wCount)
			if andNotWordsInto(tmp, cur, sWords) {
				orWordsInto(out, out, tmp)
				hasOut = true
			}
			curAlive = andWordsInto(cur, cur, sWords)
		}
	}
	if curAlive {
		if hasOut {
			orWordsInto(cur, cur, out)
		}
		return true
	}
	if hasOut {
		copy(cur, out)
		return true
	}
	return false
}

func clearWordRange(words []uint64, s, e int) {
	if s > e || len(words) == 0 {
		return
	}
	if s < 0 {
		s = 0
	}
	sw, ew := s>>6, e>>6
	if sw >= len(words) {
		return
	}
	if ew >= len(words) {
		ew = len(words) - 1
		e = (ew << 6) | 63
	}
	loMask := ^uint64(0) << uint(s&63)
	hiMask := ^uint64(0) >> uint(63-(e&63))
	if sw == ew {
		words[sw] &^= loMask & hiMask
		return
	}
	words[sw] &^= loMask
	for w := sw + 1; w < ew; w++ {
		words[w] = 0
	}
	words[ew] &^= hiMask
}

func anyNonZeroWords(words []uint64) bool {
	var any uint64
	i := 0
	for ; i+3 < len(words); i += 4 {
		any |= words[i] | words[i+1] | words[i+2] | words[i+3]
	}
	for ; i < len(words); i++ {
		any |= words[i]
	}
	return any != 0
}

func applyChunkAnd(cur []uint64, kind storeio.RoaringKind, card, elemCount int, data []byte, sWords []uint64, ef *[4096]uint16, wCount int) bool {
	if kind == storeio.RoaringBitmap && len(data) >= wCount*8 {
		var any uint64
		i := 0
		for ; i+3 < wCount; i += 4 {
			o := i * 8
			w0 := cur[i] & binary.LittleEndian.Uint64(data[o:])
			w1 := cur[i+1] & binary.LittleEndian.Uint64(data[o+8:])
			w2 := cur[i+2] & binary.LittleEndian.Uint64(data[o+16:])
			w3 := cur[i+3] & binary.LittleEndian.Uint64(data[o+24:])
			cur[i], cur[i+1], cur[i+2], cur[i+3] = w0, w1, w2, w3
			any |= w0 | w1 | w2 | w3
		}
		for ; i < wCount; i++ {
			w := cur[i] & binary.LittleEndian.Uint64(data[i*8:])
			cur[i] = w
			any |= w
		}
		return any != 0
	}
	if kind == storeio.RoaringRun {
		// In-place gap clearing eliminates sWords zeroing + full bitmap AND pass.
		prev := 0
		for i := range elemCount {
			s := int(binary.LittleEndian.Uint16(data[i*4:]))
			e := s + int(binary.LittleEndian.Uint16(data[i*4+2:]))
			if s > prev {
				clearWordRange(cur, prev, s-1)
			}
			prev = e + 1
		}
		maxBit := wCount*64 - 1
		if prev <= maxBit {
			clearWordRange(cur, prev, maxBit)
		}
		return anyNonZeroWords(cur)
	}
	vrp1ScatterIntoWords(sWords, kind, card, elemCount, data, ef, wCount)
	return andWordsInto(cur, cur, sWords)
}

func applyChunkAndNot(cur []uint64, kind storeio.RoaringKind, card, elemCount int, data []byte, sWords []uint64, ef *[4096]uint16, wCount int) bool {
	if kind == storeio.RoaringBitmap && len(data) >= wCount*8 {
		var any uint64
		i := 0
		for ; i+3 < wCount; i += 4 {
			o := i * 8
			w0 := cur[i] &^ binary.LittleEndian.Uint64(data[o:])
			w1 := cur[i+1] &^ binary.LittleEndian.Uint64(data[o+8:])
			w2 := cur[i+2] &^ binary.LittleEndian.Uint64(data[o+16:])
			w3 := cur[i+3] &^ binary.LittleEndian.Uint64(data[o+24:])
			cur[i], cur[i+1], cur[i+2], cur[i+3] = w0, w1, w2, w3
			any |= w0 | w1 | w2 | w3
		}
		for ; i < wCount; i++ {
			w := cur[i] &^ binary.LittleEndian.Uint64(data[i*8:])
			cur[i] = w
			any |= w
		}
		return any != 0
	}
	switch kind {
	case storeio.RoaringRun:
		for i := range elemCount {
			s := int(binary.LittleEndian.Uint16(data[i*4:]))
			e := s + int(binary.LittleEndian.Uint16(data[i*4+2:]))
			clearWordRange(cur, s, e)
		}
		return anyNonZeroWords(cur)
	case storeio.RoaringArray:
		for i := range elemCount {
			v := binary.LittleEndian.Uint16(data[i*2:])
			cur[v>>6] &^= uint64(1) << (v & 63)
		}
		return anyNonZeroWords(cur)
	case storeio.RoaringEliasFano:
		vals := efDecodeFast(ef[:], data, card)
		for _, v := range vals {
			cur[v>>6] &^= uint64(1) << (v & 63)
		}
		return anyNonZeroWords(cur)
	}
	vrp1ScatterIntoWords(sWords, kind, card, elemCount, data, ef, wCount)
	return andNotWordsInto(cur, cur, sWords)
}

func evalLiveBSIWordPopCount(
	tbl *BSITableIndex,
	preds []CBOPredicate,
	bmCount int,
	bms []*storeio.RoaringView,
	colCount int,
	colIdx []int,
	totalRows uint64,
	sc *SOTACBOScratch,
) (uint64, bool) {
	// Quick bound-check reject across all Eq/Range predicates before touching any chunk.
	for i := range colCount {
		packed := colIdx[i]
		p := preds[packed>>16]
		cb := &tbl.Columns[packed&0xFFFF]
		bsi := cb.BSI
		if bsi.NonNullCount() == 0 && p.Op != CBOPredIsNull {
			return 0, true
		}
		minV, maxV := bsi.MinBound(), bsi.MaxBound()
		switch p.Op {
		case CBOPredEq:
			t := int64FromOrderKey(p.Key, cb.Kind)
			if t < minV || t > maxV {
				return 0, true
			}
		case CBOPredLT:
			if int64FromOrderKey(p.Key, cb.Kind) <= minV {
				return 0, true
			}
		case CBOPredLE:
			if int64FromOrderKey(p.Key, cb.Kind) < minV {
				return 0, true
			}
		case CBOPredGT:
			if int64FromOrderKey(p.Key, cb.Kind) >= maxV {
				return 0, true
			}
		case CBOPredGE:
			if int64FromOrderKey(p.Key, cb.Kind) > maxV {
				return 0, true
			}
		case CBOPredBetween:
			lo := int64FromOrderKey(p.Key, cb.Kind)
			hi := int64FromOrderKey(p.KeyHi, cb.Kind)
			if lo > hi || lo > maxV || hi < minV {
				return 0, true
			}
		}
	}

	// Pick driver chunk list from the first pre-bound bitmap or first non-IsNull BSI EBM.
	var driverDir, driverPay []byte
	var driverChunks int
	if bmCount > 0 {
		driverDir, driverPay, driverChunks = vrp1Parts(bms[0])
	} else {
		driverIdx := -1
		for i := range colCount {
			if preds[colIdx[i]>>16].Op != CBOPredIsNull {
				driverIdx = i
				break
			}
		}
		if driverIdx < 0 {
			// Only IsNull predicates.
			if colCount == 1 {
				bsi := tbl.Columns[colIdx[0]&0xFFFF].BSI
				return totalRows - bsi.NonNullCount(), true
			}
			return 0, false
		}
		driverDir, driverPay, driverChunks = vrp1Parts(tbl.Columns[colIdx[driverIdx]&0xFFFF].BSI.EBM())
	}
	if driverChunks == 0 {
		return 0, true
	}

	var total uint64
	for ci := range driverChunks {
		key, k0, card0, n0, d0 := vrp1ChunkAt(driverDir, driverPay, driverChunks, ci)
		wCount := chunkWordCount(key, totalRows)
		cur := sc.curWords[:wCount]
		vrp1ScatterIntoWords(sc.curWords[:], k0, card0, n0, d0, &sc.efTmpA, wCount)
		alive := true

		// Apply any remaining pre-bound RoaringView bitmaps first.
		startBM := 0
		if bmCount > 0 {
			startBM = 1
		}
		for bi := startBM; bi < bmCount && alive; bi++ {
			bd, bp, bcs := vrp1Parts(bms[bi])
			bk, bCard, bN, bData, ok := vrp1FindChunk(bd, bp, bcs, key)
			if !ok {
				alive = false
				break
			}
			alive = applyChunkAnd(cur, bk, bCard, bN, bData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
		}

		// Evaluate every live BSI1 predicate directly on L1-resident cur[0:wCount].
		for i := range colCount {
			if !alive {
				break
			}
			packed := colIdx[i]
			p := preds[packed>>16]
			cb := &tbl.Columns[packed&0xFFFF]
			bsi := cb.BSI
			bw := bsi.BitWidth()
			minV, maxV := bsi.MinBound(), bsi.MaxBound()

			if p.Op == CBOPredIsNull {
				ed, ep, ecs := vrp1Parts(bsi.EBM())
				ek, eCard, eN, eData, ok := vrp1FindChunk(ed, ep, ecs, key)
				if ok {
					alive = applyChunkAndNot(cur, ek, eCard, eN, eData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
				}
				continue
			}

			// Intersect with BSI EBM (non-null rows).
			ed, ep, ecs := vrp1Parts(bsi.EBM())
			ek, eCard, eN, eData, ok := vrp1FindChunk(ed, ep, ecs, key)
			if !ok {
				alive = false
				break
			}
			alive = applyChunkAnd(cur, ek, eCard, eN, eData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
			if !alive || p.Op == CBOPredIsNotNull {
				continue
			}

			switch p.Op {
			case CBOPredEq:
				if bw == 0 {
					continue
				}
				u := uint64(int64FromOrderKey(p.Key, cb.Kind)) - uint64(minV)
				for b := bw - 1; b >= 0 && alive; b-- {
					sd, sp, scs := vrp1Parts(bsi.Slice(b))
					sk, sCard, sN, sData, sOk := vrp1FindChunk(sd, sp, scs, key)
					if (u>>uint(b))&1 != 0 {
						if !sOk {
							alive = false
						} else {
							alive = applyChunkAnd(cur, sk, sCard, sN, sData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
						}
					} else if sOk {
						alive = applyChunkAndNot(cur, sk, sCard, sN, sData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
					}
				}
			case CBOPredNEq:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t < minV || t > maxV {
					continue
				}
				if bw == 0 {
					alive = false
					continue
				}
				copy(sc.rangeOut[:wCount], cur)
				eqAlive := true
				u := uint64(t) - uint64(minV)
				for b := bw - 1; b >= 0 && eqAlive; b-- {
					sd, sp, scs := vrp1Parts(bsi.Slice(b))
					sk, sCard, sN, sData, sOk := vrp1FindChunk(sd, sp, scs, key)
					if (u>>uint(b))&1 != 0 {
						if !sOk {
							eqAlive = false
						} else {
							eqAlive = applyChunkAnd(sc.rangeOut[:wCount], sk, sCard, sN, sData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
						}
					} else if sOk {
						eqAlive = applyChunkAndNot(sc.rangeOut[:wCount], sk, sCard, sN, sData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
					}
				}
				if eqAlive {
					alive = andNotWordsInto(cur, cur, sc.rangeOut[:wCount])
				}
			case CBOPredGE:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t > minV {
					alive = bsiChunkFilterWordsGE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t)-uint64(minV), bw, &sc.efTmpB)
				}
			case CBOPredGT:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t >= minV {
					if t == math.MaxInt64 {
						alive = false
					} else {
						alive = bsiChunkFilterWordsGE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t+1)-uint64(minV), bw, &sc.efTmpB)
					}
				}
			case CBOPredLE:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t < maxV {
					alive = bsiChunkFilterWordsLE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t)-uint64(minV), bw, &sc.efTmpB)
				}
			case CBOPredLT:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t <= maxV {
					if t == math.MinInt64 {
						alive = false
					} else {
						alive = bsiChunkFilterWordsLE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t-1)-uint64(minV), bw, &sc.efTmpB)
					}
				}
			case CBOPredBetween:
				lo := int64FromOrderKey(p.Key, cb.Kind)
				hi := int64FromOrderKey(p.KeyHi, cb.Kind)
				if lo > minV {
					alive = bsiChunkFilterWordsGE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(lo)-uint64(minV), bw, &sc.efTmpB)
				}
				if alive && hi < maxV {
					alive = bsiChunkFilterWordsLE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(hi)-uint64(minV), bw, &sc.efTmpB)
				}
			}
		}
		if alive {
			total += popCountWords(cur)
		}
	}
	return total, true
}
