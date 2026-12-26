package query

import (
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Declared index binding is deliberately late. A Query is immutable and may
// outlive online index creation, backfill, or drop; each snapshot carries
// the exact catalog generation against which this execution chooses a plan.
//
// This file is the mask-based candidate planner shared by every backend
// whose snapshot type satisfies store.IndexSource — today store.Snapshot
// (directly) and store/durable's reusable IndexSession.
// It replaces what were previously two hand-duplicated planners
// (store_candidates.go and file_candidates.go's AND/OR/Cmp/Contains/Not
// dispatch was ~60% structurally identical between them). The remaining
// per-backend files keep only their genuinely distinct entry points and
// capabilities: store_candidates.go's storeCandidateMasks* wrap
// store.Snapshot directly, file_candidates.go's file* wrap durable's
// private-state reusable index session.
//
// Needle-scratch discipline: every AppendIndexMasks/AppendIndexCandidateMasks
// call below passes w.needleScratch (a Workspace-owned, reused array),
// never a freshly-built local array or a bare scalar spread with `...`.
// This is not a style preference — verified empirically during this
// redesign, Go's generic dictionary dispatch defeats escape analysis for a
// variadic slice built inside a function generic over an interface type
// parameter, even though the concrete (non-generic) equivalent stack-
// allocates the same construction for free. Passing an already-existing
// slice through the generic call, instead of constructing one inside it,
// keeps these calls at zero allocations.

// snapshotCandidateMasks is the shared entry point: plan p's predicate
// against snapshot's declared index catalog and return the resulting
// stable-slot masks, or a nil, unbounded result when the catalog can't
// answer it. requireExact selects between candidate masks (may still need a
// document recheck) and exact masks (already collision-verified).
// sourceCaps states optional [store.IndexSource] capabilities: a materializable
// live-row universe for complementing NOT and ordered scalar ranges. Heap owns
// the former; durable owns the latter. The planner must know which concrete
// source it is dealing with without runtime discovery.
//
// Whatever a caller puts in this field is converted to an interface, so a
// backend should state the narrowest concrete type that implements the
// capability. One pointer converts in place; a wider struct is copied to the
// heap to be boxed, which is the cost this type exists to remove.
//
// It knows because the caller says so, not because the planner asks. Asking
// meant an `any(snapshot)` type assertion inside the generic dispatch, and a
// type parameter wider than one word must be copied to the heap to be boxed.
// Both the heap Snapshot and durable IndexSession pointer are one word and
// convert in place, but capability selection remains a backend property fixed
// at compile time, so each concrete entry point states its own and the compiler
// checks the claim.
type prefixRangeIndexSource interface {
	AppendIndexPrefixCandidateMasks(
		dst []store.Mask,
		name string,
		prefix ...vibejson.Index,
	) ([]store.Mask, bool, error)
	AppendIndexPrefixRangeCandidateMasks(
		dst []store.Mask,
		name string,
		prefix []vibejson.Index,
		span store.IndexRange,
	) ([]store.Mask, bool, error)
}

type sourceCaps struct {
	// live is the heap snapshot's own live-row universe, held concrete
	// rather than as a LiveMaskSource interface: boxing the Snapshot value
	// into the interface costs a heap allocation on every warmed execution,
	// and only heap snapshots ever provide the capability (durable
	// deliberately declines it — materializing that universe needs real
	// page I/O). hasLive distinguishes a provided universe from the zero
	// caps a durable source passes.
	live         store.Snapshot
	hasLive      bool
	ranges       store.RangeIndexSource
	prefixRanges prefixRangeIndexSource
	stats        planner.TableStatistic
}

func snapshotCandidateMasks[S store.IndexSource](p *plan, snapshot S, caps sourceCaps, w *Workspace, requireExact bool) ([]store.Mask, bool, error) {
	if p.where == nil {
		return nil, false, nil
	}
	w.storeMaskUsed = 0
	w.storeIndexProbes = 0
	w.storeCoveredEqCols = w.storeCoveredEqCols[:0]
	w.storeTopLevelAnd = p.where.kind == predAnd && !requireExact
	if p.requiresSQLDomainScan() {
		return nil, false, nil
	}
	w.storeIndexes = snapshot.AppendIndexes(w.storeIndexes[:0])
	masks, bounded, exact, err := candidatesFor(p.where, snapshot, caps, p.valuePaths, w.storeIndexes, w, requireExact)
	if err != nil {
		return nil, false, err
	}
	if !bounded {
		return nil, false, nil
	}
	if masks == nil {
		return w.emptyStoreMask[:0], exact, nil
	}
	return masks, exact, nil
}

// candidatesFor is the generic Cmp/Contains/And/Or/Not dispatch shared by
// every store.IndexSource-satisfying backend.
func candidatesFor[S store.IndexSource](p *compiledPredicate, snapshot S, caps sourceCaps, paths []compiledPath, indexes []store.IndexInfo, w *Workspace, requireExact bool) ([]store.Mask, bool, bool, error) {
	switch p.kind {
	case predCmp, predCmpBound:
		needle, present, bindable := p.comparisonNeedle(w)
		if !bindable {
			return nil, false, false, nil
		}
		if !present {
			return nil, true, true, nil
		}
		if p.op != Eq {
			if requireExact || caps.ranges == nil {
				return nil, false, false, nil
			}
			span := store.IndexRange{}
			switch p.op {
			case Lt, Le:
				span.Upper, span.HasUpper = needle, true
				span.UpperInclusive = p.op == Le
			case Gt, Ge:
				span.Lower, span.HasLower = needle, true
				span.LowerInclusive = p.op == Ge
			default:
				return nil, false, false, nil
			}
			path := p.indexPath(paths)
			if index, ok := singleColumnIndex(path, indexes); ok {
				out := w.nextStoreMasks()
				out, bounded, err := caps.ranges.AppendIndexRangeCandidateMasks(
					out, index.Name, span,
				)
				if err != nil {
					return nil, false, false, err
				}
				if !bounded {
					return nil, false, false, nil
				}
				w.storeIndexProbes++
				w.keepStoreMasks(out)
				// Range masks remain candidates: the SQL comparison's NULL behavior
				// and complete scalar semantics are rechecked on every selected row.
				return out, true, false, nil
			}
			if span.HasUpper && caps.prefixRanges != nil {
				if index, ok := leadingCompoundIndex(path, indexes); ok {
					out := w.nextStoreMasks()
					out, bounded, err := caps.prefixRanges.AppendIndexPrefixRangeCandidateMasks(
						out, index.Name, nil, span,
					)
					if err != nil {
						return nil, false, false, err
					}
					if !bounded {
						return nil, false, false, nil
					}
					w.storeIndexProbes++
					w.keepStoreMasks(out)
					return out, true, false, nil
				}
			}
			return nil, false, false, nil
		}
		path := p.indexPath(paths)
		if index, ok := singleColumnIndex(path, indexes); ok {
			out := w.nextStoreMasks()
			w.needleScratch[0] = needle
			var err error
			if requireExact {
				out, err = snapshot.AppendIndexMasks(out, index.Name, w.needleScratch[:1]...)
			} else {
				out, err = snapshot.AppendIndexCandidateMasks(out, index.Name, w.needleScratch[:1]...)
			}
			if err != nil {
				return nil, false, false, err
			}
			w.storeIndexProbes++
			w.keepStoreMasks(out)
			return out, true, requireExact, nil
		}
		if !requireExact && caps.prefixRanges != nil {
			if index, ok := leadingCompoundIndex(path, indexes); ok {
				out := w.nextStoreMasks()
				w.needleScratch[0] = needle
				out, bounded, err := caps.prefixRanges.AppendIndexPrefixCandidateMasks(
					out, index.Name, w.needleScratch[:1]...,
				)
				if err != nil {
					return nil, false, false, err
				}
				if !bounded {
					return nil, false, false, nil
				}
				w.storeIndexProbes++
				w.keepStoreMasks(out)
				return out, true, false, nil
			}
		}
		// No exact index answers this leaf, so the catalog cannot bound it: it
		// falls through to a full scan.
		return nil, false, false, nil
	case predIn, predInBound, predSQLInBound:
		// The index probes one exact value at a time (its variadic values are
		// a compound key's columns, not alternatives), so a membership costs
		// one probe per alternative, unioned in a constant 3-buffer ping-pong
		// (acc, probe, merge) so large IN lists allocate nothing on warm runs.
		//
		// A late-bound membership reaches this identically once its slot is
		// filled. A binding that chose the lookup strategy has no set at all
		// and no index can bound it, so it declines here and the join is
		// answered by the per-row probe during the recheck instead.
		lits, needles, bindable := p.membership(w)
		if !bindable {
			return nil, false, false, nil
		}
		if len(needles) == 0 {
			// An empty membership matches nothing, which is an exact answer on
			// its own. lits is resolved rather than p.lits because a late-bound
			// join membership carries its values in the Workspace slot. A
			// non-empty membership without scalar needles is unindexable.
			if len(lits) == 0 {
				return nil, true, true, nil
			}
			return nil, false, false, nil
		}
		path := p.indexPath(paths)
		if index, ok := singleColumnIndex(path, indexes); ok {
			return probeMembershipSingle(snapshot, index.Name, needles, w, requireExact)
		}
		if !requireExact && caps.prefixRanges != nil && len(needles) <= maxCompoundInProbes {
			if index, ok := leadingCompoundIndex(path, indexes); ok {
				return probeMembershipPrefix(caps.prefixRanges, index.Name, needles, w)
			}
		}
		return nil, false, false, nil
	case predAntiBound, predSQLAntiBound:
		// Existential negation is a two-valued complement, not SQL NOT over a
		// nullable equality. A heap snapshot can complement an exact positive
		// membership against its metadata-only live universe; that retains
		// NULL, missing, and scalar/container values outside the membership.
		// Durable deliberately offers no live universe because obtaining one
		// would require a full document-page scan, so it declines here before
		// paying for any positive probes.
		if !caps.hasLive {
			return nil, false, false, nil
		}
		positive := *p
		positive.kind = predInBound
		if p.kind == predSQLAntiBound {
			positive.kind = predSQLInBound
		}
		return complementCandidateMasks(&positive, snapshot, caps, paths, indexes, w)
	case predExists, predIsNull:
		// An exact index stores values, not the fact that a path is missing or
		// explicitly null, so nothing in the catalog bounds these: they fall
		// through to a full scan.
		return nil, false, false, nil
	case predContains:
		if p.containPlan == nil {
			return nil, false, false, nil
		}
		return candidatesFor(p.containPlan, snapshot, caps, paths, indexes, w, requireExact)
	case predMatch:
		return matchCandidateMasks(p, w)
	case predAnd:
		return andCandidatesFor(p, snapshot, caps, paths, indexes, w, requireExact)
	case predOr:
		for _, kid := range p.kids {
			if !kid.canBoundWithRanges(
				paths, indexes, w, caps.ranges != nil,
			) {
				return nil, false, false, nil
			}
		}
		return orCandidatesFor(p, snapshot, caps, paths, indexes, w, requireExact)
	case predNot:
		if len(p.kids) != 1 {
			return nil, false, false, nil
		}
		// Complementing against the live universe is a metadata-only operation
		// on a heap Snapshot (LiveMaskSource) but would need real page I/O on
		// durable, so NOT stays unbounded for any backend that can't provide
		// it — matching durable's behavior of declining NOT
		// entirely, now expressed as an optional capability instead of a
		// hard-coded backend split. Checked before recursing into the child: a
		// backend that can never complete a NOT should decline it at zero cost,
		// not after paying for a child probe it can't use.
		if !caps.hasLive {
			return nil, false, false, nil
		}
		// Complementing a candidate superset is unsafe: a hash collision in the
		// child could remove a real NOT match. Force exact leaf rechecks before
		// subtracting from the live universe.
		return complementCandidateMasks(p.kids[0], snapshot, caps, paths, indexes, w)
	default:
		return nil, false, false, nil
	}
}

func complementCandidateMasks[S store.IndexSource](
	innerPred *compiledPredicate,
	snapshot S,
	caps sourceCaps,
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
) ([]store.Mask, bool, bool, error) {
	inner, bounded, exact, err := candidatesFor(innerPred, snapshot, caps, paths, indexes, w, true)
	if err != nil {
		return nil, false, false, err
	}
	if !bounded || !exact {
		return nil, false, false, nil
	}
	liveMasks := caps.live.AppendLiveMasks(w.nextStoreMasks())
	w.keepStoreMasks(liveMasks)
	out := andNotStoreMasks(w.nextStoreMasks(), liveMasks, inner)
	w.keepStoreMasks(out)
	return out, true, true, nil
}

func probeMembershipSingle[S store.IndexSource](
	snapshot S,
	indexName string,
	needles []vibejson.Index,
	w *Workspace,
	requireExact bool,
) ([]store.Mask, bool, bool, error) {
	if len(needles) == 1 {
		out := w.nextStoreMasks()
		w.needleScratch[0] = needles[0]
		var err error
		if requireExact {
			out, err = snapshot.AppendIndexMasks(out, indexName, w.needleScratch[:1]...)
		} else {
			out, err = snapshot.AppendIndexCandidateMasks(out, indexName, w.needleScratch[:1]...)
		}
		if err != nil {
			return nil, false, false, err
		}
		w.storeIndexProbes++
		w.keepStoreMasks(out)
		return out, true, requireExact, nil
	}
	accSlot := w.allocStoreMaskSlot()
	probeSlot := w.allocStoreMaskSlot()
	mergeSlot := w.allocStoreMaskSlot()
	var acc []store.Mask
	for i := range needles {
		w.needleScratch[0] = needles[i]
		var probe []store.Mask
		var err error
		if requireExact {
			probe, err = snapshot.AppendIndexMasks(w.storeMasks[probeSlot][:0], indexName, w.needleScratch[:1]...)
		} else {
			probe, err = snapshot.AppendIndexCandidateMasks(w.storeMasks[probeSlot][:0], indexName, w.needleScratch[:1]...)
		}
		w.storeMasks[probeSlot] = probe
		if err != nil {
			return nil, false, false, err
		}
		w.storeIndexProbes++
		if i == 0 || len(acc) == 0 {
			accSlot, probeSlot = probeSlot, accSlot
			acc = probe
			continue
		}
		if len(probe) == 0 {
			continue
		}
		merged := unionStoreMasks(w.storeMasks[mergeSlot][:0], acc, probe)
		w.storeMasks[mergeSlot] = merged
		accSlot, mergeSlot = mergeSlot, accSlot
		acc = merged
	}
	return acc, true, requireExact, nil
}

func probeMembershipPrefix(
	prefixRanges prefixRangeIndexSource,
	indexName string,
	needles []vibejson.Index,
	w *Workspace,
) ([]store.Mask, bool, bool, error) {
	if len(needles) == 1 {
		out := w.nextStoreMasks()
		w.needleScratch[0] = needles[0]
		out, bounded, err := prefixRanges.AppendIndexPrefixCandidateMasks(
			out, indexName, w.needleScratch[:1]...,
		)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			return nil, false, false, nil
		}
		w.storeIndexProbes++
		w.keepStoreMasks(out)
		return out, true, false, nil
	}
	accSlot := w.allocStoreMaskSlot()
	probeSlot := w.allocStoreMaskSlot()
	mergeSlot := w.allocStoreMaskSlot()
	var acc []store.Mask
	for i := range needles {
		w.needleScratch[0] = needles[i]
		probe, bounded, err := prefixRanges.AppendIndexPrefixCandidateMasks(
			w.storeMasks[probeSlot][:0], indexName, w.needleScratch[:1]...,
		)
		w.storeMasks[probeSlot] = probe
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			return nil, false, false, nil
		}
		w.storeIndexProbes++
		if i == 0 || len(acc) == 0 {
			accSlot, probeSlot = probeSlot, accSlot
			acc = probe
			continue
		}
		if len(probe) == 0 {
			continue
		}
		merged := unionStoreMasks(w.storeMasks[mergeSlot][:0], acc, probe)
		w.storeMasks[mergeSlot] = merged
		accSlot, mergeSlot = mergeSlot, accSlot
		acc = merged
	}
	return acc, true, false, nil
}

func probeCompoundOnce[S store.IndexSource](
	dst []store.Mask,
	plan compoundPlan,
	probeNeedles []vibejson.Index,
	snapshot S,
	caps sourceCaps,
	requireExact bool,
) ([]store.Mask, bool, error) {
	switch {
	case plan.fullExact:
		var err error
		if requireExact {
			dst, err = snapshot.AppendIndexMasks(dst, plan.index.Name, probeNeedles...)
		} else {
			dst, err = snapshot.AppendIndexCandidateMasks(dst, plan.index.Name, probeNeedles...)
		}
		return dst, true, err
	case plan.hasRange:
		var prefix []vibejson.Index
		if len(probeNeedles) > 0 {
			prefix = probeNeedles
		}
		return caps.prefixRanges.AppendIndexPrefixRangeCandidateMasks(
			dst, plan.index.Name, prefix, plan.span,
		)
	default:
		return caps.prefixRanges.AppendIndexPrefixCandidateMasks(
			dst, plan.index.Name, probeNeedles...,
		)
	}
}

func recordCoveredCompoundCols(w *Workspace, plan compoundPlan, skipPos int) {
	if !w.storeTopLevelAnd || plan.index.Kind != store.IndexExact || plan.index.State != store.IndexReady {
		return
	}
	for k := range plan.prefixLen {
		if k == skipPos {
			continue
		}
		w.storeCoveredEqCols = append(w.storeCoveredEqCols, plan.index.Columns[k])
	}
}

func evalCompoundPlan[S store.IndexSource](
	plan compoundPlan,
	values *[store.MaxIndexColumns]vibejson.Index,
	snapshot S,
	caps sourceCaps,
	w *Workspace,
	requireExact bool,
) ([]store.Mask, bool, bool, error) {
	var probeNeedles []vibejson.Index
	if plan.prefixLen <= len(w.needleScratch) {
		copy(w.needleScratch[:plan.prefixLen], values[:plan.prefixLen])
		probeNeedles = w.needleScratch[:plan.prefixLen]
	} else {
		// Copy into an independent slice rather than aliasing values so Go's
		// escape analysis keeps the caller's stack [store.MaxIndexColumns] array
		// off the heap on the 1..4-column hot path.
		wide := make([]vibejson.Index, plan.prefixLen)
		copy(wide, values[:plan.prefixLen])
		probeNeedles = wide
	}
	if plan.inPos < 0 {
		compoundMasks, bounded, err := probeCompoundOnce(
			w.nextStoreMasks(), plan, probeNeedles, snapshot, caps, requireExact,
		)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			return nil, false, false, nil
		}
		w.storeIndexProbes++
		w.keepStoreMasks(compoundMasks)
		recordCoveredCompoundCols(w, plan, -1)
		return compoundMasks, true, plan.fullExact && requireExact, nil
	}

	_, needles, bindable := plan.inLeaf.membership(w)
	if !bindable || len(needles) == 0 {
		return nil, false, false, nil
	}
	if len(needles) == 1 {
		probeNeedles[plan.inPos] = needles[0]
		compoundMasks, bounded, err := probeCompoundOnce(
			w.nextStoreMasks(), plan, probeNeedles, snapshot, caps, requireExact,
		)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			return nil, false, false, nil
		}
		w.storeIndexProbes++
		w.keepStoreMasks(compoundMasks)
		recordCoveredCompoundCols(w, plan, -1)
		return compoundMasks, true, plan.fullExact && requireExact, nil
	}

	accSlot := w.allocStoreMaskSlot()
	probeSlot := w.allocStoreMaskSlot()
	mergeSlot := w.allocStoreMaskSlot()
	var acc []store.Mask
	for i := range needles {
		probeNeedles[plan.inPos] = needles[i]
		probe, bounded, err := probeCompoundOnce(
			w.storeMasks[probeSlot][:0], plan, probeNeedles, snapshot, caps, requireExact,
		)
		w.storeMasks[probeSlot] = probe
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			return nil, false, false, nil
		}
		w.storeIndexProbes++
		if i == 0 || len(acc) == 0 {
			accSlot, probeSlot = probeSlot, accSlot
			acc = probe
			continue
		}
		if len(probe) == 0 {
			continue
		}
		merged := unionStoreMasks(w.storeMasks[mergeSlot][:0], acc, probe)
		w.storeMasks[mergeSlot] = merged
		accSlot, mergeSlot = mergeSlot, accSlot
		acc = merged
	}
	recordCoveredCompoundCols(w, plan, plan.inPos)
	return acc, true, plan.fullExact && requireExact, nil
}

func evalCompoundFallbackLeaves[S store.IndexSource](
	root *compiledPredicate,
	compound compoundPlan,
	snapshot S,
	caps sourceCaps,
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	requireExact bool,
	acc []store.Mask,
	have bool,
	allExact bool,
) ([]store.Mask, bool, bool, error) {
	for i := 0; i < compound.prefixLen; i++ {
		leaf := compound.eqLeaves[i]
		if leaf == nil {
			continue
		}
		rows, bounded, exact, err := candidatesFor(leaf, snapshot, caps, paths, indexes, w, requireExact)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			allExact = false
			continue
		}
		allExact = allExact && exact
		if len(rows) == 0 {
			return nil, true, true, nil
		}
		if !have {
			acc, have = rows, true
		} else {
			acc = intersectStoreMasks(w.nextStoreMasks(), acc, rows)
			w.keepStoreMasks(acc)
		}
		if maskRowCountUpTo(acc, 0) == 0 {
			return nil, true, true, nil
		}
		if !requireExact && maskRowCountUpTo(acc, andIntersectShortCircuitRows) <= andIntersectShortCircuitRows {
			return acc, true, false, nil
		}
	}
	if compound.hasRange && !requireExact && caps.ranges != nil &&
		compound.prefixLen < int(compound.index.ColumnCount) {
		rangePath := compound.index.Columns[compound.prefixLen]
		if index, ok := singleColumnIndex(rangePath, indexes); ok {
			if span, ok := root.findRangeBounds(rangePath, paths, w); ok {
				out := w.nextStoreMasks()
				out, bounded, err := caps.ranges.AppendIndexRangeCandidateMasks(out, index.Name, span)
				if err != nil {
					return nil, false, false, err
				}
				if bounded {
					w.storeIndexProbes++
					w.keepStoreMasks(out)
					allExact = false
					if !have {
						acc, have = out, true
					} else {
						acc = intersectStoreMasks(w.nextStoreMasks(), acc, out)
						w.keepStoreMasks(acc)
					}
				}
			}
		}
	}
	return acc, have, allExact, nil
}

func andCandidatesFor[S store.IndexSource](p *compiledPredicate, snapshot S, caps sourceCaps, paths []compiledPath, indexes []store.IndexInfo, w *Workspace, requireExact bool) ([]store.Mask, bool, bool, error) {
	if p.hasEmptyConjunct(w) {
		return nil, true, true, nil
	}

	var compound compoundPlan
	var compoundValues [store.MaxIndexColumns]vibejson.Index
	haveCompoundPlan := false
	allowPrefixRange := !requireExact && caps.prefixRanges != nil
	if plan, ok := p.bestCompoundPlanIntoWithStats(paths, indexes, w, allowPrefixRange, &compoundValues, caps.stats); ok {
		compound = plan
		haveCompoundPlan = true
	}

	var stackTasks [8]andCandidateTask
	tasks := stackTasks[:0]
	if haveCompoundPlan {
		tasks = append(tasks, andCandidateTask{
			kind:  andTaskCompound,
			score: scoreCompoundPlan(compound, p, paths, w, caps.stats),
		})
	}
	hasUnbounded := false
	tasks = collectAndTasks(
		p, p, caps, paths, indexes, w, requireExact,
		compound, haveCompoundPlan, tasks, &hasUnbounded,
	)
	if len(tasks) == 0 {
		return nil, false, false, nil
	}

	// Sort candidate tasks most-selective-first (stable insertion sort, zero allocs).
	for i := 1; i < len(tasks); i++ {
		cur := tasks[i]
		j := i - 1
		for j >= 0 && betterCandidateScore(cur.score, tasks[j].score) {
			tasks[j+1] = tasks[j]
			j--
		}
		tasks[j+1] = cur
	}

	var acc []store.Mask
	have := false
	allExact := !hasUnbounded
	compoundFailed := false
	shortCircuited := false

	for i := range tasks {
		task := &tasks[i]
		var rows []store.Mask
		var bounded bool
		var exact bool
		var err error
		switch task.kind {
		case andTaskCompound:
			rows, bounded, exact, err = evalCompoundPlan(
				compound, &compoundValues, snapshot, caps, w, requireExact,
			)
			if err != nil {
				return nil, false, false, err
			}
			if !bounded {
				compoundFailed = true
				allExact = false
				continue
			}
		case andTaskRange:
			out := w.nextStoreMasks()
			if indexes[task.indexIdx].ColumnCount == 1 {
				out, bounded, err = caps.ranges.AppendIndexRangeCandidateMasks(
					out, indexes[task.indexIdx].Name, task.span,
				)
			} else {
				out, bounded, err = caps.prefixRanges.AppendIndexPrefixRangeCandidateMasks(
					out, indexes[task.indexIdx].Name, nil, task.span,
				)
			}
			if err != nil {
				return nil, false, false, err
			}
			if !bounded {
				allExact = false
				continue
			}
			w.storeIndexProbes++
			w.keepStoreMasks(out)
			rows, exact = out, false
		case andTaskLeaf:
			rows, bounded, exact, err = candidatesFor(
				task.pred, snapshot, caps, paths, indexes, w, requireExact,
			)
			if err != nil {
				return nil, false, false, err
			}
			if !bounded {
				allExact = false
				continue
			}
		}

		allExact = allExact && exact
		if len(rows) == 0 {
			return nil, true, true, nil
		}
		if !have {
			acc, have = rows, true
		} else {
			acc = intersectStoreMasks(w.nextStoreMasks(), acc, rows)
			w.keepStoreMasks(acc)
		}

		// An empty intersection is exact regardless of remaining conjuncts
		// (0 AND X = 0), even when requireExact is true.
		if maskRowCountUpTo(acc, 0) == 0 {
			return nil, true, true, nil
		}

		// When full predicate recheck is guaranteed (!requireExact) and the
		// current candidate set is already tiny, skip remaining index probes
		// and let the per-row WHERE recheck evaluate skipped conjuncts directly.
		if !requireExact && i+1 < len(tasks) &&
			maskRowCountUpTo(acc, andIntersectShortCircuitRows) <= andIntersectShortCircuitRows {
			allExact = false
			shortCircuited = true
			break
		}
	}

	if compoundFailed && !shortCircuited {
		if !requireExact && have &&
			maskRowCountUpTo(acc, andIntersectShortCircuitRows) <= andIntersectShortCircuitRows {
			allExact = false
		} else {
			var err error
			acc, have, allExact, err = evalCompoundFallbackLeaves(
				p, compound, snapshot, caps, paths, indexes, w, requireExact,
				acc, have, allExact,
			)
			if err != nil {
				return nil, false, false, err
			}
			if have && maskRowCountUpTo(acc, 0) == 0 {
				return nil, true, true, nil
			}
		}
	}

	if !have {
		return nil, false, false, nil
	}
	return acc, true, allExact, nil
}

func orCandidatesFor[S store.IndexSource](p *compiledPredicate, snapshot S, caps sourceCaps, paths []compiledPath, indexes []store.IndexInfo, w *Workspace, requireExact bool) ([]store.Mask, bool, bool, error) {
	savedTop := w.storeTopLevelAnd
	w.storeTopLevelAnd = false
	defer func() { w.storeTopLevelAnd = savedTop }()
	var acc []store.Mask
	allExact := true
	for i, kid := range p.kids {
		rows, bounded, exact, err := candidatesFor(kid, snapshot, caps, paths, indexes, w, requireExact)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			return nil, false, false, nil
		}
		allExact = allExact && exact
		if i == 0 {
			acc = rows
			continue
		}
		acc = unionStoreMasks(w.nextStoreMasks(), acc, rows)
		w.keepStoreMasks(acc)
	}
	return acc, true, allExact, nil
}

// matchCandidateMasks prunes ==> with the slot's generation-pinned tin
// postings. Match enumerates every document the bound query accepts as DocIDs
// packing (chunk, slot); folding them into ascending chunk masks feeds the
// compact scan directly. The heap and segmented-heap probes report exact:
// the index builds from the reading snapshot's own state (state-keyed,
// immutable), DocIDs are injective (chunk, slot) addresses, and
// TestMatchSingleAgreesWithIndex proves the Match set is exactly the
// per-row verdict set — so a lone-==> compact scan over an exact mask
// skips the evalMatch recheck outright. Compound shapes still recheck through the
// shared combinators, which AND child exactness down. A missing or
// out-of-range slot (an execution that never bound, such as a join inner
// scan's private workspace) declines to the full scan rather than
// erroring: an index is an optimization, and the rechecked scan remains
// exact.
func matchCandidateMasks(
	p *compiledPredicate, w *Workspace,
) ([]store.Mask, bool, bool, error) {
	if p.slot < 0 || p.slot >= len(w.matchQueries) {
		return nil, false, false, nil
	}
	// Segmented heap path: gathered matches union exactly, with global
	// document identities the mask folding below already speaks. A shared
	// parse serves only unexpanded queries; expanding patterns re-parse
	// per shard so every shard's expansions contribute.
	if p.slot < len(w.matchShards) && len(w.matchShards[p.slot]) > 0 {
		shards := w.matchShards[p.slot]
		q := w.matchQueries[p.slot]
		var ids []tin.DocID
		if q.Expanded && p.slot < len(w.matchPatterns) {
			// Expansion needs syntax, so a shared Expanded parse
			// always has a pattern to re-parse per shard.
			pattern := byteview.String(w.matchPatterns[p.slot])
			queries := make([]tin.Query, len(shards))
			for i := range shards {
				if shards[i].Ix == nil {
					continue
				}
				qi, err := shards[i].Ix.ParseTINQL(pattern)
				if err != nil {
					return nil, false, false, nil
				}
				queries[i] = qi
			}
			ids = tinSegPool.MatchQueries(shards, queries, w.matchDocIDs[:0])
		} else {
			ids = tinSegPool.Match(shards, q, w.matchDocIDs[:0])
		}
		w.matchDocIDs = ids
		if len(ids) == 0 {
			return nil, true, false, nil
		}
		out := w.nextStoreMasks()
		out = appendMatchMasks(out, ids)
		if out == nil {
			// A slot width beyond the 64-bit mask universe cannot be pruned
			// exactly: decline rather than drop a document.
			return nil, false, false, nil
		}
		w.keepStoreMasks(out)
		return out, true, true, nil
	}
	if p.slot < len(w.matchIndexes) && w.matchIndexes[p.slot] != nil {
		ix := w.matchIndexes[p.slot]
		ids := ix.Match(w.matchQueries[p.slot], w.matchDocIDs[:0])
		w.matchDocIDs = ids
		if len(ids) == 0 {
			return nil, true, false, nil
		}
		out := w.nextStoreMasks()
		out = appendMatchMasks(out, ids)
		if out == nil {
			// A slot width beyond the 64-bit mask universe cannot be pruned
			// exactly: decline rather than drop a document.
			return nil, false, false, nil
		}
		w.keepStoreMasks(out)
		return out, true, true, nil
	}
	// Durable twin: the generation-pinned build maps the same Match
	// ordinals to stable-slot masks through its live table. Every decline
	// below — no build, no router, skew, dense hits, dropped buckets —
	// falls back to the exact full scan plus the per-row recheck.
	if w.matchTinRouter != nil && p.slot < len(w.matchTinBuilds) && w.matchTinBuilds[p.slot] != nil {
		build := w.matchTinBuilds[p.slot]
		if !build.Ready() {
			return nil, false, false, nil
		}
		ids, err := build.Match(w.matchQueries[p.slot], w.tinScratch(build), w.matchDocIDs[:0])
		if err != nil {
			return nil, false, false, err
		}
		w.matchDocIDs = ids
		if len(ids) == 0 {
			return nil, true, false, nil
		}
		out := w.nextStoreMasks()
		var ok bool
		out, w.matchTinHits, ok = build.AppendCandidateMasks(
			w.matchTinRouter, ids, out, w.matchTinHits[:0],
		)
		if !ok {
			return nil, false, false, nil
		}
		w.keepStoreMasks(out)
		return out, true, false, nil
	}
	return nil, false, false, nil
}

// appendMatchMasks folds ascending match DocIDs into ascending chunk masks.
// It returns nil if any slot escapes the mask universe; the caller must
// decline rather than emit a partial set.
func appendMatchMasks(out []store.Mask, ids []tin.DocID) []store.Mask {
	var cur uint32
	var bits uint64
	started := false
	for _, id := range ids {
		chunk := uint32(id >> 32)
		slot := uint(id & 0xffffffff)
		if slot >= 64 {
			return nil
		}
		if !started {
			cur, bits, started = chunk, uint64(1)<<slot, true
			continue
		}
		if chunk != cur {
			out = append(out, store.Mask{Chunk: cur, Bits: bits})
			cur, bits = chunk, uint64(1)<<slot
			continue
		}
		bits |= uint64(1) << slot
	}
	if started {
		out = append(out, store.Mask{Chunk: cur, Bits: bits})
	}
	return out
}
