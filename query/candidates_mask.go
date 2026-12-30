package query

import (
	"github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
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

// candidatePlanner keeps the concrete source type through recursive probes.
// Sharing this call-local state avoids boxing a heap snapshot or passing the
// catalog and capabilities separately down every branch.
type candidatePlanner[S store.IndexSource] struct {
	snapshot S
	caps     sourceCaps
	plan     *plan
	work     *Workspace
}

// masks returns nil for an unbounded scan. requireExact excludes candidates
// that still need a document recheck.
func (cp *candidatePlanner[S]) masks(requireExact bool) ([]store.Mask, bool, error) {
	p, w := cp.plan, cp.work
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
	w.storeIndexes = cp.snapshot.AppendIndexes(w.storeIndexes[:0])
	masks, bounded, exact, err := cp.candidatesFor(p.where, requireExact)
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
func (cp *candidatePlanner[S]) candidatesFor(p *compiledPredicate, requireExact bool) ([]store.Mask, bool, bool, error) {
	w := cp.work
	paths, indexes, caps := cp.plan.valuePaths, w.storeIndexes, cp.caps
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
				out, bounded, err := caps.ranges.AppendIndexRangeCandidateMasks(
					w.nextStoreMasks(), index.Name, span,
				)
				// Range masks remain candidates: the SQL comparison's NULL behavior
				// and complete scalar semantics are rechecked on every selected row.
				return finishCandidateProbe(w, out, bounded, err)
			}
			if span.HasUpper && caps.prefixRanges != nil {
				if index, ok := leadingCompoundIndex(path, indexes); ok {
					out, bounded, err := caps.prefixRanges.AppendIndexPrefixRangeCandidateMasks(
						w.nextStoreMasks(), index.Name, nil, span,
					)
					return finishCandidateProbe(w, out, bounded, err)
				}
			}
			return nil, false, false, nil
		}
		path := p.indexPath(paths)
		if index, ok := singleColumnIndex(path, indexes); ok {
			out, err := appendSingleIndexMasks(w.nextStoreMasks(), cp.snapshot, index.Name, needle, w, requireExact)
			if err != nil {
				return nil, false, false, err
			}
			w.storeIndexProbes++
			w.keepStoreMasks(out)
			return out, true, requireExact, nil
		}
		if !requireExact && caps.prefixRanges != nil {
			if index, ok := leadingCompoundIndex(path, indexes); ok {
				w.needleScratch[0] = needle
				out, bounded, err := caps.prefixRanges.AppendIndexPrefixCandidateMasks(
					w.nextStoreMasks(), index.Name, w.needleScratch[:1]...,
				)
				return finishCandidateProbe(w, out, bounded, err)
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
			return probeMembershipSingle(cp.snapshot, index.Name, needles, w, requireExact)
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
		return cp.complement(&positive)
	case predExists, predIsNull:
		// An exact index stores values, not the fact that a path is missing or
		// explicitly null, so nothing in the catalog bounds these: they fall
		// through to a full scan.
		return nil, false, false, nil
	case predContains:
		if p.containPlan == nil {
			return nil, false, false, nil
		}
		return cp.candidatesFor(p.containPlan, requireExact)
	case predMatch:
		return p.matchCandidateMasks(w)
	case predAnd:
		return cp.intersect(p, requireExact)
	case predOr:
		for _, kid := range p.kids {
			if !kid.canBoundWithRanges(
				paths, indexes, w, caps.ranges != nil,
			) {
				return nil, false, false, nil
			}
		}
		return cp.union(p, requireExact)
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
		return cp.complement(p.kids[0])
	default:
		return nil, false, false, nil
	}
}

func (cp *candidatePlanner[S]) complement(innerPred *compiledPredicate) ([]store.Mask, bool, bool, error) {
	w := cp.work
	inner, bounded, exact, err := cp.candidatesFor(innerPred, true)
	if err != nil {
		return nil, false, false, err
	}
	if !bounded || !exact {
		return nil, false, false, nil
	}
	liveMasks := cp.caps.live.AppendLiveMasks(w.nextStoreMasks())
	w.keepStoreMasks(liveMasks)
	out := andNotStoreMasks(w.nextStoreMasks(), liveMasks, inner)
	w.keepStoreMasks(out)
	return out, true, true, nil
}

type maskPingPong struct {
	accSlot, probeSlot, mergeSlot int
	acc                           []store.Mask
}

func (w *Workspace) newMaskPingPong() maskPingPong {
	return maskPingPong{
		accSlot:   w.allocStoreMaskSlot(),
		probeSlot: w.allocStoreMaskSlot(),
		mergeSlot: w.allocStoreMaskSlot(),
	}
}

func (m *maskPingPong) fold(w *Workspace, i int, probe []store.Mask) {
	w.storeMasks[m.probeSlot] = probe
	if i == 0 || len(m.acc) == 0 {
		m.accSlot, m.probeSlot = m.probeSlot, m.accSlot
		m.acc = probe
		return
	}
	if len(probe) == 0 {
		return
	}
	merged := unionStoreMasks(w.storeMasks[m.mergeSlot][:0], m.acc, probe)
	w.storeMasks[m.mergeSlot] = merged
	m.accSlot, m.mergeSlot = m.mergeSlot, m.accSlot
	m.acc = merged
}

func finishCandidateProbe(w *Workspace, out []store.Mask, bounded bool, err error) ([]store.Mask, bool, bool, error) {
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

func appendSingleIndexMasks[S store.IndexSource](
	dst []store.Mask,
	snapshot S,
	indexName string,
	needle vibejson.Index,
	w *Workspace,
	requireExact bool,
) ([]store.Mask, error) {
	w.needleScratch[0] = needle
	if requireExact {
		return snapshot.AppendIndexMasks(dst, indexName, w.needleScratch[:1]...)
	}
	return snapshot.AppendIndexCandidateMasks(dst, indexName, w.needleScratch[:1]...)
}

func (w *Workspace) intersectInto(acc []store.Mask, have bool, rows []store.Mask) ([]store.Mask, bool) {
	if !have {
		return rows, true
	}
	acc = intersectStoreMasks(w.nextStoreMasks(), acc, rows)
	w.keepStoreMasks(acc)
	return acc, true
}

func probeMembershipSingle[S store.IndexSource](
	snapshot S,
	indexName string,
	needles []vibejson.Index,
	w *Workspace,
	requireExact bool,
) ([]store.Mask, bool, bool, error) {
	if len(needles) == 1 {
		out, err := appendSingleIndexMasks(w.nextStoreMasks(), snapshot, indexName, needles[0], w, requireExact)
		if err != nil {
			return nil, false, false, err
		}
		w.storeIndexProbes++
		w.keepStoreMasks(out)
		return out, true, requireExact, nil
	}
	pp := w.newMaskPingPong()
	for i := range needles {
		probe, err := appendSingleIndexMasks(w.storeMasks[pp.probeSlot][:0], snapshot, indexName, needles[i], w, requireExact)
		if err != nil {
			w.storeMasks[pp.probeSlot] = probe
			return nil, false, false, err
		}
		w.storeIndexProbes++
		pp.fold(w, i, probe)
	}
	return pp.acc, true, requireExact, nil
}

func probeMembershipPrefix(
	prefixRanges prefixRangeIndexSource,
	indexName string,
	needles []vibejson.Index,
	w *Workspace,
) ([]store.Mask, bool, bool, error) {
	if len(needles) == 1 {
		w.needleScratch[0] = needles[0]
		out, bounded, err := prefixRanges.AppendIndexPrefixCandidateMasks(
			w.nextStoreMasks(), indexName, w.needleScratch[:1]...,
		)
		return finishCandidateProbe(w, out, bounded, err)
	}
	pp := w.newMaskPingPong()
	for i := range needles {
		w.needleScratch[0] = needles[i]
		probe, bounded, err := prefixRanges.AppendIndexPrefixCandidateMasks(
			w.storeMasks[pp.probeSlot][:0], indexName, w.needleScratch[:1]...,
		)
		if err != nil {
			w.storeMasks[pp.probeSlot] = probe
			return nil, false, false, err
		}
		if !bounded {
			w.storeMasks[pp.probeSlot] = probe
			return nil, false, false, nil
		}
		w.storeIndexProbes++
		pp.fold(w, i, probe)
	}
	return pp.acc, true, false, nil
}
