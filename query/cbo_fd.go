package query

import "github.com/thesyncim/vibedb/internal/storeio"

const sotaMaxFDNodes = 64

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
func (g *FDGraph) RewriteGroupBy(tableID uint32, groupKeys []uint32, sc *SOTACBOScratch) GroupByRewriteResult {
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
