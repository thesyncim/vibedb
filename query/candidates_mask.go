package query

import (
	"github.com/thesyncim/vibedb/internal/tin"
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
}

func snapshotCandidateMasks[S store.IndexSource](p *plan, snapshot S, caps sourceCaps, w *Workspace, requireExact bool) ([]store.Mask, bool, error) {
	if p.where == nil {
		return nil, false, nil
	}
	w.storeMaskUsed = 0
	w.storeIndexProbes = 0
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
			index, ok := singleColumnIndex(p.indexPath(paths), indexes)
			if !ok {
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
		if index, ok := singleColumnIndex(p.indexPath(paths), indexes); ok {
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
		// No exact index answers this leaf, so the catalog cannot bound it: it
		// falls through to a full scan.
		return nil, false, false, nil
	case predIn, predInBound, predSQLInBound:
		// The index probes one exact value at a time (its variadic values are
		// a compound key's columns, not alternatives), so a membership costs
		// one probe per alternative, unioned. That is the same probe count a
		// disjunction of equalities would pay; what In saves is on the other
		// side of the probe, where every returned candidate is rechecked by
		// binary search instead of by a walk of the whole set.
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
		index, ok := singleColumnIndex(p.indexPath(paths), indexes)
		if !ok {
			return nil, false, false, nil
		}
		var acc []store.Mask
		for i := range needles {
			out := w.nextStoreMasks()
			w.needleScratch[0] = needles[i]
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
			if i == 0 {
				acc = out
				continue
			}
			acc = unionStoreMasks(w.nextStoreMasks(), acc, out)
			w.keepStoreMasks(acc)
		}
		return acc, true, requireExact, nil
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
		inner, bounded, exact, err := candidatesFor(
			&positive, snapshot, caps, paths, indexes, w, true,
		)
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
		live := caps.live
		if !caps.hasLive {
			return nil, false, false, nil
		}
		// Complementing a candidate superset is unsafe: a hash collision in the
		// child could remove a real NOT match. Force exact leaf rechecks before
		// subtracting from the live universe.
		inner, bounded, exact, err := candidatesFor(p.kids[0], snapshot, caps, paths, indexes, w, true)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded || !exact {
			return nil, false, false, nil
		}
		liveMasks := live.AppendLiveMasks(w.nextStoreMasks())
		w.keepStoreMasks(liveMasks)
		out := andNotStoreMasks(w.nextStoreMasks(), liveMasks, inner)
		w.keepStoreMasks(out)
		return out, true, true, nil
	default:
		return nil, false, false, nil
	}
}

type compoundPlan struct {
	index     store.IndexInfo
	prefixLen int
	eqLeaves  [store.MaxIndexColumns]*compiledPredicate
	span      store.IndexRange
	hasRange  bool
	fullExact bool
}

func compoundPlanTier(plan compoundPlan) int {
	switch {
	case plan.hasRange && plan.span.HasLower && plan.span.HasUpper:
		return 3
	case plan.hasRange:
		return 2
	case plan.fullExact:
		return 1
	default:
		return 0
	}
}

func betterCompoundPlan(cand, best compoundPlan) bool {
	if best.index.ColumnCount == 0 {
		return true
	}
	if cand.prefixLen != best.prefixLen {
		return cand.prefixLen > best.prefixLen
	}
	candTier, bestTier := compoundPlanTier(cand), compoundPlanTier(best)
	if candTier != bestTier {
		return candTier > bestTier
	}
	return cand.index.ColumnCount < best.index.ColumnCount
}

func andCandidatesFor[S store.IndexSource](p *compiledPredicate, snapshot S, caps sourceCaps, paths []compiledPath, indexes []store.IndexInfo, w *Workspace, requireExact bool) ([]store.Mask, bool, bool, error) {
	if p.hasEmptyConjunct(w) {
		return nil, true, true, nil
	}

	var acc []store.Mask
	have := false
	allExact := true

	var compound compoundPlan
	haveCompound := false
	allowPrefixRange := !requireExact && caps.prefixRanges != nil
	if plan, ok := p.bestCompoundPlanInto(paths, indexes, w, allowPrefixRange, &w.needleScratch); ok {
		compoundMasks := w.nextStoreMasks()
		var bounded bool
		var err error
		switch {
		case plan.fullExact:
			if requireExact {
				compoundMasks, err = snapshot.AppendIndexMasks(compoundMasks, plan.index.Name, w.needleScratch[:plan.prefixLen]...)
			} else {
				compoundMasks, err = snapshot.AppendIndexCandidateMasks(compoundMasks, plan.index.Name, w.needleScratch[:plan.prefixLen]...)
			}
			bounded = true
		case plan.hasRange:
			var prefix []vibejson.Index
			if plan.prefixLen > 0 {
				prefix = w.needleScratch[:plan.prefixLen]
			}
			compoundMasks, bounded, err = caps.prefixRanges.AppendIndexPrefixRangeCandidateMasks(
				compoundMasks, plan.index.Name, prefix, plan.span,
			)
		default:
			compoundMasks, bounded, err = caps.prefixRanges.AppendIndexPrefixCandidateMasks(
				compoundMasks, plan.index.Name, w.needleScratch[:plan.prefixLen]...,
			)
		}
		if err != nil {
			return nil, false, false, err
		}
		if bounded {
			w.storeIndexProbes++
			w.keepStoreMasks(compoundMasks)
			acc, have = compoundMasks, true
			haveCompound = true
			compound = plan
			allExact = plan.fullExact && requireExact
		} else {
			allExact = false
		}
	}

	var rangePath string
	haveRange := false
	if !requireExact && caps.ranges != nil {
		if index, span, ok := p.bestRangeIndex(
			paths, indexes, w, compound, haveCompound,
		); ok {
			candidate := w.nextStoreMasks()
			var bounded bool
			var err error
			candidate, bounded, err = caps.ranges.AppendIndexRangeCandidateMasks(
				candidate, index.Name, span,
			)
			if err != nil {
				return nil, false, false, err
			}
			if bounded {
				w.storeIndexProbes++
				w.keepStoreMasks(candidate)
				if have {
					acc = intersectStoreMasks(w.nextStoreMasks(), acc, candidate)
					w.keepStoreMasks(acc)
				} else {
					acc, have = candidate, true
				}
				allExact = false
				rangePath, haveRange = index.Columns[0], true
			}
		}
	}

	var err error
	acc, have, allExact, err = evalAndLeaves(
		p, snapshot, caps, paths, indexes, w, requireExact,
		compound, haveCompound, rangePath, haveRange,
		acc, have, allExact,
	)
	if err != nil {
		return nil, false, false, err
	}
	if !have {
		return nil, false, false, nil
	}
	return acc, true, allExact, nil
}

func evalAndLeaves[S store.IndexSource](
	p *compiledPredicate,
	snapshot S,
	caps sourceCaps,
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	requireExact bool,
	compound compoundPlan,
	haveCompound bool,
	rangePath string,
	haveRange bool,
	acc []store.Mask,
	have bool,
	allExact bool,
) ([]store.Mask, bool, bool, error) {
	for _, kid := range p.kids {
		if kid == nil {
			continue
		}
		if kid.kind == predAnd {
			var err error
			acc, have, allExact, err = evalAndLeaves(
				kid, snapshot, caps, paths, indexes, w, requireExact,
				compound, haveCompound, rangePath, haveRange,
				acc, have, allExact,
			)
			if err != nil {
				return nil, false, false, err
			}
			continue
		}
		if haveRange && (kid.kind == predCmp || kid.kind == predCmpBound) &&
			orderedRangeOp(kid.op) && kid.indexPath(paths) == rangePath {
			if _, present, bindable := kid.comparisonNeedle(w); bindable && present {
				continue
			}
		}
		if haveCompound && kid.coveredByCompoundPlan(paths, compound, w) {
			continue
		}
		rows, bounded, exact, err := candidatesFor(kid, snapshot, caps, paths, indexes, w, requireExact)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			allExact = false
			continue
		}
		allExact = allExact && exact
		if !have {
			acc, have = rows, true
			continue
		}
		acc = intersectStoreMasks(w.nextStoreMasks(), acc, rows)
		w.keepStoreMasks(acc)
	}
	return acc, have, allExact, nil
}

// bestRangeIndex folds the tightest lower and upper conjuncts over one ready
// single-column index into one physical span. BETWEEN and authored
// `x >= a AND x < b` therefore walk and union the selected term run once,
// rather than materializing two broad posting unions and intersecting them.
func (p *compiledPredicate) bestRangeIndex(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	compound compoundPlan,
	haveCompound bool,
) (
	store.IndexInfo,
	store.IndexRange,
	bool,
) {
	if p == nil || p.kind != predAnd {
		return store.IndexInfo{}, store.IndexRange{}, false
	}
	for _, index := range indexes {
		if index.Kind != store.IndexExact || index.State != store.IndexReady ||
			index.ColumnCount != 1 {
			continue
		}
		if haveCompound && compound.hasRange &&
			compound.prefixLen < int(compound.index.ColumnCount) &&
			compound.index.Columns[compound.prefixLen] == index.Columns[0] {
			continue
		}
		span, ok := p.findRangeBounds(index.Columns[0], paths, w)
		if !ok || !span.HasLower || !span.HasUpper {
			continue
		}
		return index, span, true
	}
	return store.IndexInfo{}, store.IndexRange{}, false
}

func orCandidatesFor[S store.IndexSource](p *compiledPredicate, snapshot S, caps sourceCaps, paths []compiledPath, indexes []store.IndexInfo, w *Workspace, requireExact bool) ([]store.Mask, bool, bool, error) {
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

// singleColumnIndex finds a ready exact index whose only column is path. It is
// the one lookup shared by candidate generation and by both no-I/O planner
// passes, so a leaf's "is this indexable" answer cannot drift from what
// candidate generation would actually probe.
func singleColumnIndex(path string, indexes []store.IndexInfo) (store.IndexInfo, bool) {
	for _, index := range indexes {
		if index.Kind == store.IndexExact && index.State == store.IndexReady &&
			index.ColumnCount == 1 && index.Columns[0] == path {
			return index, true
		}
	}
	return store.IndexInfo{}, false
}

func (p *compiledPredicate) usesPrefixRangeWorkspace(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predCmp, predCmpBound:
		return orderedRangeOp(p.op)
	case predContains:
		return p.containPlan != nil && p.containPlan.usesPrefixRangeWorkspace(paths, indexes, w)
	case predAnd:
		var scratch [store.MaxIndexColumns]vibejson.Index
		if plan, ok := p.bestCompoundPlanInto(paths, indexes, w, true, &scratch); ok && !plan.fullExact {
			return true
		}
		for _, kid := range p.kids {
			if kid.usesPrefixRangeWorkspace(paths, indexes, w) {
				return true
			}
		}
		return false
	case predOr, predNot:
		for _, kid := range p.kids {
			if kid.usesPrefixRangeWorkspace(paths, indexes, w) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (p *compiledPredicate) hasEmptyConjunct(w *Workspace) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predAnd:
		for _, kid := range p.kids {
			if kid.hasEmptyConjunct(w) {
				return true
			}
		}
		return false
	case predCmp, predCmpBound:
		_, present, bindable := p.comparisonNeedle(w)
		return bindable && !present
	case predIn, predInBound, predSQLInBound:
		lits, _, bindable := p.membership(w)
		return bindable && len(lits) == 0
	default:
		return false
	}
}

// singleColumnTinIndex reports the Ready full-text declaration covering one
// path, the only catalog shape ==> pruning accepts. Building indexes stay
// out: their postings do not exist yet.
func singleColumnTinIndex(path string, indexes []store.IndexInfo) bool {
	for _, index := range indexes {
		if index.Kind == store.IndexTin && index.State == store.IndexReady &&
			index.ColumnCount == 1 && index.Columns[0] == path {
			return true
		}
	}
	return false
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
			pattern := w.matchPatterns[p.slot]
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
	flush := func() {
		if started {
			out = append(out, store.Mask{Chunk: cur, Bits: bits})
		}
	}
	for _, id := range ids {
		chunk := uint32(id >> 32)
		slot := uint(id & 0xffffffff)
		if slot >= 64 {
			return nil
		}
		if !started || chunk != cur {
			flush()
			cur, bits, started = chunk, 0, true
		}
		bits |= uint64(1) << slot
	}
	flush()
	return out
}

// membership returns the alternatives and needles a membership leaf tests
// against, resolving a late-bound one through its slot in the executing
// Workspace. bindable is false for a binding that chose the lookup strategy:
// it has no set, so no index probe can bound it and every planner pass must
// treat it as unbounded rather than as an empty — and therefore
// nothing-matching — membership.
//
// The compile-time leaf answers from its own fields with one predictable
// branch, which is what keeps the existing In path exactly as fast as it was
// before late binding existed.
func (p *compiledPredicate) membership(w *Workspace) (lits []scalar, needles []vibejson.Index, bindable bool) {
	if p.kind != predInBound && p.kind != predSQLInBound {
		return p.lits, p.needles, true
	}
	if p.slot >= len(w.joins) {
		return nil, nil, false
	}
	b := &w.joins[p.slot]
	if b.mode != joinBindSet {
		return nil, nil, false
	}
	return b.lits, b.needles, true
}

// membershipBounded reports whether an In leaf can be answered from the index
// catalog. An empty membership is bounded without any index — it matches no
// row, and an empty candidate set proves that exactly. Otherwise every
// alternative must carry a scalar needle (compilation drops all of them if any
// one does not, so a partial, unsound bound cannot arise) and the path must
// have a ready single-column exact index.
func (p *compiledPredicate) membershipBounded(paths []compiledPath, indexes []store.IndexInfo, w *Workspace) bool {
	lits, needles, bindable := p.membership(w)
	if !bindable {
		return false
	}
	if len(lits) == 0 {
		return true
	}
	if len(needles) != len(lits) {
		return false
	}
	_, ok := singleColumnIndex(p.indexPath(paths), indexes)
	return ok
}

// equalityNeedle resolves the exact scalar value for a static or execution-
// bound equality. present=false with bindable=true is a bound SQL NULL: the
// comparison is UNKNOWN for every row and therefore has the exact empty
// candidate set without touching an index.
func (p *compiledPredicate) equalityNeedle(w *Workspace) (
	needle vibejson.Index,
	present bool,
	bindable bool,
) {
	if p.kind == predCmp {
		return p.needle, true, true
	}
	if p.kind != predCmpBound || w == nil || p.slot < 0 || p.slot >= len(w.correlations) {
		return vibejson.Index{}, false, false
	}
	if w.correlations[p.slot].kind == kindNull {
		return vibejson.Index{}, false, true
	}
	needle, ok := w.correlationNeedle(p.slot)
	return needle, ok, ok
}

// comparisonNeedle resolves the typed scalar endpoint of any comparison.
// Equality keeps its historical wrapper below; ordered range candidates use
// this broader spelling so static and late-bound comparisons share one NULL
// and binding rule.
func (p *compiledPredicate) comparisonNeedle(w *Workspace) (
	needle vibejson.Index,
	present bool,
	bindable bool,
) {
	if p.kind == predCmp {
		return p.needle, true, true
	}
	if p.kind != predCmpBound || w == nil || p.slot < 0 || p.slot >= len(w.correlations) {
		return vibejson.Index{}, false, false
	}
	if w.correlations[p.slot].kind == kindNull {
		return vibejson.Index{}, false, true
	}
	needle, ok := w.correlationNeedle(p.slot)
	return needle, ok, ok
}

func (p *compiledPredicate) comparisonScalar(w *Workspace) (
	value scalar,
	present bool,
	bindable bool,
) {
	if p.kind == predCmp {
		return p.lit, p.lit.kind != kindNull, true
	}
	if p.kind != predCmpBound || w == nil || p.slot < 0 || p.slot >= len(w.correlations) {
		return scalar{}, false, false
	}
	value = w.correlations[p.slot]
	return value, value.kind != kindNull, true
}

// canBound is the no-I/O planner pass: does the declared index catalog
// alone (no snapshot access) let this predicate return a bounded candidate
// set? OR requires every branch to prove usable before any backend attempts
// real work on the first one — a probe that turns out unbounded after a
// sibling already paid its cost (page I/O on durable) is wasted work.
//
// w is read only to resolve a late-bound membership's slot, which is already
// filled by the time any planner pass runs; the catalog itself still comes from
// indexes and no snapshot is touched.

func (p *compiledPredicate) canBoundWithRanges(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	ranges bool,
) bool {
	switch p.kind {
	case predCmp, predCmpBound:
		if p.op != Eq && (!ranges || !orderedRangeOp(p.op)) {
			return false
		}
		_, present, bindable := p.comparisonNeedle(w)
		if !bindable || !present {
			return bindable
		}
		_, ok := singleColumnIndex(p.indexPath(paths), indexes)
		return ok
	case predIn, predInBound, predSQLInBound:
		return p.membershipBounded(paths, indexes, w)
	case predContains:
		return p.containPlan != nil && p.containPlan.canBoundWithRanges(
			paths, indexes, w, ranges,
		)
	case predMatch:
		// OR-side pruning needs every disjunct bounded; a Ready tin
		// declaration over the path bounds this leaf. The bound query
		// itself is only consulted at probe time, post-bind, so this
		// stays accurate on the EXPLAIN path too.
		return singleColumnTinIndex(p.indexPath(paths), indexes)
	case predAnd:
		var scratch [store.MaxIndexColumns]vibejson.Index
		if _, ok := p.bestCompoundPlanInto(paths, indexes, w, ranges, &scratch); ok {
			return true
		}
		for _, kid := range p.kids {
			if kid.canBoundWithRanges(paths, indexes, w, ranges) {
				return true
			}
		}
		return false
	case predOr:
		if len(p.kids) == 0 {
			return false
		}
		for _, kid := range p.kids {
			if !kid.canBoundWithRanges(paths, indexes, w, ranges) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (p *compiledPredicate) hasRangeComparison() bool {
	if p == nil {
		return false
	}
	if (p.kind == predCmp || p.kind == predCmpBound) && orderedRangeOp(p.op) {
		return true
	}
	if p.containPlan != nil && p.containPlan.hasRangeComparison() {
		return true
	}
	for _, kid := range p.kids {
		if kid.hasRangeComparison() {
			return true
		}
	}
	return false
}

func orderedRangeOp(op Op) bool {
	return op == Lt || op == Le || op == Gt || op == Ge
}

// canAnswerExactly is the no-I/O proof for a direct indexed-answer lane
// (e.g. an indexed count that never touches JSON): every predicate leaf must
// have a persistent exact probe, with no unbounded residual left for the
// general row evaluator.
func (p *compiledPredicate) canAnswerExactly(paths []compiledPath, indexes []store.IndexInfo, w *Workspace) bool {
	switch p.kind {
	case predCmp, predCmpBound:
		if p.op != Eq {
			return false
		}
		_, present, bindable := p.equalityNeedle(w)
		if !bindable || !present {
			return bindable
		}
		_, ok := singleColumnIndex(p.indexPath(paths), indexes)
		return ok
	case predIn, predInBound, predSQLInBound:
		return p.membershipBounded(paths, indexes, w)
	case predContains:
		return p.containPlan != nil && p.containPlan.canAnswerExactly(paths, indexes, w)
	case predAnd:
		if len(p.kids) == 0 {
			return false
		}
		compound, eqLeaves, _ := p.bestCompoundIndex(paths, indexes, w)
		for _, kid := range p.kids {
			if kid.coveredEquality(eqLeaves, int(compound.ColumnCount)) {
				continue
			}
			if !kid.canAnswerExactly(paths, indexes, w) {
				return false
			}
		}
		return compound.ColumnCount != 0 || len(p.kids) != 0
	case predOr:
		if len(p.kids) == 0 {
			return false
		}
		for _, kid := range p.kids {
			if !kid.canAnswerExactly(paths, indexes, w) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// maxExactProbeColumns reports the widest exact-index probe selected by the
// same catalog rules as canAnswerExactly/candidatesFor. The caller invokes it
// only after canAnswerExactly succeeds. Width matters to durable admission:
// a single-column collision recheck can seek one raw scalar, while a compound
// recheck may need a complete document tape.
func (p *compiledPredicate) maxExactProbeColumns(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
) int {
	switch p.kind {
	case predCmp, predCmpBound:
		_, present, bindable := p.equalityNeedle(w)
		if !bindable || !present {
			return 0
		}
		return 1
	case predIn, predInBound, predSQLInBound:
		lits, _, bindable := p.membership(w)
		if !bindable || len(lits) == 0 {
			return 0
		}
		return 1
	case predContains:
		if p.containPlan == nil {
			return 0
		}
		return p.containPlan.maxExactProbeColumns(paths, indexes, w)
	case predAnd:
		compound, eqLeaves, _ := p.bestCompoundIndex(paths, indexes, w)
		width := int(compound.ColumnCount)
		for _, kid := range p.kids {
			if kid.coveredEquality(eqLeaves, int(compound.ColumnCount)) {
				continue
			}
			width = max(
				width,
				kid.maxExactProbeColumns(paths, indexes, w),
			)
		}
		return width
	case predOr:
		width := 0
		for _, kid := range p.kids {
			width = max(
				width,
				kid.maxExactProbeColumns(paths, indexes, w),
			)
		}
		return width
	default:
		return 0
	}
}

func (p *compiledPredicate) coveredByCompoundPlan(
	paths []compiledPath,
	plan compoundPlan,
	w *Workspace,
) bool {
	if p == nil || (p.kind != predCmp && p.kind != predCmpBound) {
		return false
	}
	_, present, bindable := p.comparisonNeedle(w)
	if !bindable || !present {
		return false
	}
	if p.op == Eq {
		for i := 0; i < plan.prefixLen; i++ {
			if plan.eqLeaves[i] == p {
				return true
			}
		}
		return false
	}
	if plan.hasRange && orderedRangeOp(p.op) &&
		plan.prefixLen < int(plan.index.ColumnCount) &&
		plan.index.Columns[plan.prefixLen] == p.indexPath(paths) {
		return true
	}
	return false
}

func (p *compiledPredicate) bestCompoundPlanInto(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	allowPrefixRange bool,
	dst *[store.MaxIndexColumns]vibejson.Index,
) (compoundPlan, bool) {
	var best compoundPlan
	var bestValues [store.MaxIndexColumns]vibejson.Index
	for _, index := range indexes {
		if index.Kind != store.IndexExact || index.State != store.IndexReady || index.ColumnCount < 2 {
			continue
		}
		var values [store.MaxIndexColumns]vibejson.Index
		var eqLeaves [store.MaxIndexColumns]*compiledPredicate
		prefixLen := 0
		for prefixLen < int(index.ColumnCount) {
			value, leaf, ok := p.findEquality(index.Columns[prefixLen], paths, w)
			if !ok {
				break
			}
			values[prefixLen] = value
			eqLeaves[prefixLen] = leaf
			prefixLen++
		}
		fullExact := prefixLen == int(index.ColumnCount)
		if !allowPrefixRange {
			if !fullExact {
				continue
			}
			cand := compoundPlan{
				index:     index,
				prefixLen: prefixLen,
				eqLeaves:  eqLeaves,
				fullExact: true,
			}
			if betterCompoundPlan(cand, best) {
				best, bestValues = cand, values
			}
			continue
		}
		var span store.IndexRange
		hasRange := false
		if !fullExact {
			span, hasRange = p.findRangeBounds(index.Columns[prefixLen], paths, w)
			// A lower-bound-only range (>, >= without an upper scalar bound)
			// accepts JSON containers (arrays/objects) under evalCmp's total
			// order, but durable exact indexes omit containers. Require an
			// upper scalar bound so containers are excluded by the predicate.
			if hasRange && !span.HasUpper {
				span, hasRange = store.IndexRange{}, false
			}
		}
		if !fullExact {
			// Soundness gate: durable compound exact indexes omit documents where
			// any indexed column is missing or non-scalar. Probing a compound
			// prefix or prefix+range is therefore a valid candidate superset only
			// when the conjunction guarantees every remaining trailing column is a
			// present scalar (e.g. prefix equality + range on the last column, or
			// an IN/equality/range constraint on each trailing column).
			trailingStart := prefixLen
			if hasRange {
				trailingStart++
			}
			allTrailingScalar := true
			for i := trailingStart; i < int(index.ColumnCount); i++ {
				if !p.requiresPresentScalar(index.Columns[i], paths, w) {
					allTrailingScalar = false
					break
				}
			}
			if !allTrailingScalar {
				continue
			}
			switch {
			case prefixLen >= 2:
				// Multi-column equality prefix (with or without trailing range).
			case prefixLen == 1 && hasRange:
				// Single-column equality prefix plus trailing range.
			case prefixLen == 1 && !hasRange:
				// Single-column equality prefix with proven-scalar trailing columns
				// (e.g. c1 = ? AND c2 IN (...)); defer to a dedicated single-column
				// index on c1 when one exists.
				if _, ok := singleColumnIndex(index.Columns[0], indexes); ok {
					continue
				}
			case prefixLen == 0 && hasRange:
				// Leading-column range on a compound index with proven-scalar
				// trailing columns; defer to a single-column index on c1 when one exists.
				if _, ok := singleColumnIndex(index.Columns[0], indexes); ok {
					continue
				}
			default:
				continue
			}
		}
		cand := compoundPlan{
			index:     index,
			prefixLen: prefixLen,
			eqLeaves:  eqLeaves,
			span:      span,
			hasRange:  hasRange,
			fullExact: fullExact,
		}
		if betterCompoundPlan(cand, best) {
			best, bestValues = cand, values
		}
	}
	if best.index.ColumnCount == 0 {
		return compoundPlan{}, false
	}
	*dst = bestValues
	return best, true
}

// requiresPresentScalar reports whether p can only evaluate to true when path
// is present in the document and holds a scalar value (not missing, array, or
// object). Compound durable exact indexes omit documents with any missing or
// non-scalar column, so prefix/range probes are sound only when every
// unconstrained trailing column satisfies this proof.
func (p *compiledPredicate) requiresPresentScalar(
	path string,
	paths []compiledPath,
	w *Workspace,
) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predCmp, predCmpBound:
		// Eq, Lt, and Le against a non-NULL scalar are false for missing, null,
		// and JSON containers (arrays/objects sort above all scalars). Gt and Ge
		// alone accept containers, so they do not prove a scalar value.
		if (p.op != Eq && p.op != Lt && p.op != Le) || p.indexPath(paths) != path {
			return false
		}
		_, present, bindable := p.comparisonNeedle(w)
		return bindable && present
	case predIn, predInBound, predSQLInBound:
		if p.indexPath(paths) != path {
			return false
		}
		lits, needles, bindable := p.membership(w)
		return bindable && len(lits) > 0 && len(needles) == len(lits)
	case predContains:
		return p.containPlan != nil && p.containPlan.requiresPresentScalar(path, paths, w)
	case predAnd:
		for _, kid := range p.kids {
			if kid.requiresPresentScalar(path, paths, w) {
				return true
			}
		}
		return false
	case predOr:
		if len(p.kids) == 0 {
			return false
		}
		for _, kid := range p.kids {
			if !kid.requiresPresentScalar(path, paths, w) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (p *compiledPredicate) findRangeBounds(
	path string,
	paths []compiledPath,
	w *Workspace,
) (store.IndexRange, bool) {
	var lower, upper *compiledPredicate
	var lowerValue, upperValue scalar
	p.collectRangeBounds(path, paths, w, &lower, &lowerValue, &upper, &upperValue)
	if lower == nil && upper == nil {
		return store.IndexRange{}, false
	}
	var span store.IndexRange
	if lower != nil {
		needle, present, bindable := lower.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, false
		}
		span.Lower = needle
		span.HasLower = true
		span.LowerInclusive = lower.op == Ge
	}
	if upper != nil {
		needle, present, bindable := upper.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, false
		}
		span.Upper = needle
		span.HasUpper = true
		span.UpperInclusive = upper.op == Le
	}
	return span, span.HasLower || span.HasUpper
}

func (p *compiledPredicate) collectRangeBounds(
	path string,
	paths []compiledPath,
	w *Workspace,
	lower **compiledPredicate,
	lowerValue *scalar,
	upper **compiledPredicate,
	upperValue *scalar,
) {
	if p == nil {
		return
	}
	if p.kind == predAnd {
		for _, kid := range p.kids {
			kid.collectRangeBounds(path, paths, w, lower, lowerValue, upper, upperValue)
		}
		return
	}
	if (p.kind != predCmp && p.kind != predCmpBound) ||
		!orderedRangeOp(p.op) || p.indexPath(paths) != path {
		return
	}
	if _, present, bindable := p.comparisonNeedle(w); !bindable || !present {
		return
	}
	value, present, bindable := p.comparisonScalar(w)
	if !bindable || !present {
		return
	}
	switch p.op {
	case Gt, Ge:
		if *lower == nil || compareScalar(value, *lowerValue) > 0 ||
			compareScalar(value, *lowerValue) == 0 && p.op == Gt && (*lower).op == Ge {
			*lower, *lowerValue = p, value
		}
	case Lt, Le:
		if *upper == nil || compareScalar(value, *upperValue) < 0 ||
			compareScalar(value, *upperValue) == 0 && p.op == Lt && (*upper).op == Le {
			*upper, *upperValue = p, value
		}
	}
}

func (p *compiledPredicate) coveredEquality(eqLeaves [store.MaxIndexColumns]*compiledPredicate, count int) bool {
	if count < 2 || p == nil {
		return false
	}
	for i := 0; i < count; i++ {
		if eqLeaves[i] == p {
			return true
		}
	}
	return false
}

// bestCompoundIndex is the value-returning form used by canAnswerExactly and
// maxExactProbeColumns, returning the chosen full-arity index and the exact
// equality leaves that supplied its columns.
func (p *compiledPredicate) bestCompoundIndex(paths []compiledPath, indexes []store.IndexInfo, w *Workspace) (store.IndexInfo, [store.MaxIndexColumns]*compiledPredicate, bool) {
	var best store.IndexInfo
	var bestLeaves [store.MaxIndexColumns]*compiledPredicate
	for _, index := range indexes {
		if index.Kind != store.IndexExact || index.State != store.IndexReady || index.ColumnCount < 2 || index.ColumnCount <= best.ColumnCount {
			continue
		}
		var leaves [store.MaxIndexColumns]*compiledPredicate
		matched := true
		for i := 0; i < int(index.ColumnCount); i++ {
			_, leaf, ok := p.findEquality(index.Columns[i], paths, w)
			if !ok {
				matched = false
				break
			}
			leaves[i] = leaf
		}
		if matched {
			best, bestLeaves = index, leaves
		}
	}
	return best, bestLeaves, best.ColumnCount != 0
}

func (p *compiledPredicate) findEquality(path string, paths []compiledPath, w *Workspace) (vibejson.Index, *compiledPredicate, bool) {
	if (p.kind == predCmp || p.kind == predCmpBound) && p.op == Eq && p.indexPath(paths) == path {
		value, present, bindable := p.equalityNeedle(w)
		return value, p, present && bindable
	}
	if p.kind == predAnd {
		for _, kid := range p.kids {
			if value, leaf, ok := kid.findEquality(path, paths, w); ok {
				return value, leaf, true
			}
		}
	}
	return vibejson.Index{}, nil, false
}

func intersectStoreMasks(dst, a, b []store.Mask) []store.Mask {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i].Chunk < b[j].Chunk:
			i = advanceStoreMasksUntil(a, i, b[j].Chunk)
		case a[i].Chunk > b[j].Chunk:
			j = advanceStoreMasksUntil(b, j, a[i].Chunk)
		default:
			if bits := a[i].Bits & b[j].Bits; bits != 0 {
				dst = append(dst, store.Mask{Chunk: a[i].Chunk, Bits: bits})
			}
			i++
			j++
		}
	}
	return dst
}

func unionStoreMasks(dst, a, b []store.Mask) []store.Mask {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i].Chunk < b[j].Chunk:
			dst = append(dst, a[i])
			i++
		case a[i].Chunk > b[j].Chunk:
			dst = append(dst, b[j])
			j++
		default:
			dst = append(dst, store.Mask{Chunk: a[i].Chunk, Bits: a[i].Bits | b[j].Bits})
			i++
			j++
		}
	}
	dst = append(dst, a[i:]...)
	return append(dst, b[j:]...)
}

func andNotStoreMasks(dst, a, b []store.Mask) []store.Mask {
	j := 0
	for _, left := range a {
		if j < len(b) && b[j].Chunk < left.Chunk {
			j = advanceStoreMasksUntil(b, j, left.Chunk)
		}
		bits := left.Bits
		if j < len(b) && b[j].Chunk == left.Chunk {
			bits &^= b[j].Bits
		}
		if bits != 0 {
			dst = append(dst, store.Mask{Chunk: left.Chunk, Bits: bits})
		}
	}
	return dst
}

// advanceStoreMasksUntil returns the first position after pos whose chunk is
// at least target. The immediate next word is checked first; when postings are
// highly skewed an exponential probe brackets the target before binary search.
// This is Roaring's advanceUntil strategy applied to stable chunk words.
// Provenance: ALGO-ROARING-001.
func advanceStoreMasksUntil(masks []store.Mask, pos int, target uint32) int {
	lower := pos + 1
	if lower >= len(masks) || masks[lower].Chunk >= target {
		return lower
	}
	remaining := len(masks) - lower
	// Dense neighbours favour the branch-predictable linear walk. Galloping
	// pays for itself when both the positional and chunk-key distances are
	// large; this is the same adaptive distinction Roaring makes between
	// locally dense and strongly skewed container streams.
	if remaining <= 16 || uint64(target)-uint64(masks[lower].Chunk) <= 8 {
		for lower < len(masks) && masks[lower].Chunk < target {
			lower++
		}
		return lower
	}

	span := 1
	previous := 0
	for span < remaining && masks[lower+span].Chunk < target {
		previous = span
		// Clamp before doubling so an adversarially large slice cannot wrap
		// int and turn a bounds-safe search into an invalid address.
		if span > (remaining-1)/2 {
			span = remaining
			break
		}
		span *= 2
	}
	upper := len(masks) - 1
	if span < remaining {
		upper = lower + span
	}
	if masks[upper].Chunk < target {
		return len(masks)
	}
	if masks[upper].Chunk == target {
		return upper
	}
	lower += previous
	if lower == upper {
		return upper
	}
	for lower+1 < upper {
		middle := lower + (upper-lower)/2
		if masks[middle].Chunk < target {
			lower = middle
		} else {
			upper = middle
		}
	}
	return upper
}
