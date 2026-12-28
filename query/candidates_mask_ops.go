package query

import (
	"math/bits"

	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func maskRowCountUpTo(masks []store.Mask, limit int) int {
	count := 0
	for _, mask := range masks {
		count += bits.OnesCount64(mask.Bits)
		if count > limit {
			return count
		}
	}
	return count
}

type compoundPlan struct {
	index     store.IndexInfo
	prefixLen int
	inPos     int
	inLeaf    *compiledPredicate
	inCount   int
	eqLeaves  [store.MaxIndexColumns]*compiledPredicate
	span      store.IndexRange
	hasRange  bool
	fullExact bool
}

// bestRangeIndex folds the tightest lower and upper conjuncts over ready
// single-column indexes and selects the most selective closed range using
// table/column statistics when available, breaking ties deterministically by
// distinct count, MCV skew, and index name.
func (p *compiledPredicate) bestRangeIndex(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	compound compoundPlan,
	haveCompound bool,
	stats planner.TableStatistic,
) (
	store.IndexInfo,
	store.IndexRange,
	bool,
) {
	if p == nil || p.kind != predAnd {
		return store.IndexInfo{}, store.IndexRange{}, false
	}
	var bestIdx store.IndexInfo
	var bestSpan store.IndexRange
	var bestScore candidateScore
	have := false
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
		span, loScalar, hiScalar, ok := p.findRangeBoundsWithScalars(index.Columns[0], paths, w)
		if !ok || !span.HasLower || !span.HasUpper {
			continue
		}
		candScore := scoreRange(index, span, loScalar, hiScalar, stats)
		if !have || betterCandidateScore(candScore, bestScore) {
			bestIdx, bestSpan, bestScore, have = index, span, candScore, true
		}
	}
	if !have {
		return store.IndexInfo{}, store.IndexRange{}, false
	}
	return bestIdx, bestSpan, true
}

// singleColumnIndexPos finds the best ready exact index whose only column is
// path, preferring unique indexes and breaking ties deterministically by index
// name.
func singleColumnIndexPos(path string, indexes []store.IndexInfo) (int, bool) {
	best := -1
	for i := range indexes {
		index := &indexes[i]
		if index.Kind != store.IndexExact || index.State != store.IndexReady ||
			index.ColumnCount != 1 || index.Columns[0] != path {
			continue
		}
		if best < 0 ||
			(index.Unique && !indexes[best].Unique) ||
			(index.Unique == indexes[best].Unique && index.Name < indexes[best].Name) {
			best = i
		}
	}
	return best, best >= 0
}

// singleColumnIndex finds the best ready exact index whose only column is path.
// It is the one lookup shared by candidate generation and by both no-I/O
// planner passes, so a leaf's "is this indexable" answer cannot drift from what
// candidate generation would actually probe.
func singleColumnIndex(path string, indexes []store.IndexInfo) (store.IndexInfo, bool) {
	pos, ok := singleColumnIndexPos(path, indexes)
	if !ok {
		return store.IndexInfo{}, false
	}
	return indexes[pos], true
}

// leadingCompoundIndexPos finds the best ready exact compound index
// (ColumnCount >= 2) whose leading column is path, preferring the narrowest
// index (fewest suffix columns), then unique indexes, then index name.
func leadingCompoundIndexPos(path string, indexes []store.IndexInfo) (int, bool) {
	best := -1
	for i := range indexes {
		index := &indexes[i]
		if index.Kind != store.IndexExact || index.State != store.IndexReady ||
			index.ColumnCount < 2 || index.Columns[0] != path {
			continue
		}
		if best < 0 ||
			index.ColumnCount < indexes[best].ColumnCount ||
			(index.ColumnCount == indexes[best].ColumnCount && index.Unique && !indexes[best].Unique) ||
			(index.ColumnCount == indexes[best].ColumnCount && index.Unique == indexes[best].Unique && index.Name < indexes[best].Name) {
			best = i
		}
	}
	return best, best >= 0
}

func leadingCompoundIndex(path string, indexes []store.IndexInfo) (store.IndexInfo, bool) {
	pos, ok := leadingCompoundIndexPos(path, indexes)
	if !ok {
		return store.IndexInfo{}, false
	}
	return indexes[pos], true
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
		if orderedRangeOp(p.op) {
			return true
		}
		if p.op != Eq {
			return false
		}
		_, present, bindable := p.comparisonNeedle(w)
		if !bindable || !present {
			return false
		}
		path := p.indexPath(paths)
		if _, ok := singleColumnIndex(path, indexes); ok {
			return false
		}
		_, ok := leadingCompoundIndex(path, indexes)
		return ok
	case predIn, predInBound, predSQLInBound:
		lits, needles, bindable := p.membership(w)
		if !bindable || len(lits) == 0 || len(needles) != len(lits) || len(needles) > maxCompoundInProbes {
			return false
		}
		path := p.indexPath(paths)
		if _, ok := singleColumnIndex(path, indexes); ok {
			return false
		}
		_, ok := leadingCompoundIndex(path, indexes)
		return ok
	case predContains:
		return p.containPlan != nil && p.containPlan.usesPrefixRangeWorkspace(paths, indexes, w)
	case predAnd:
		var scratch [store.MaxIndexColumns]vibejson.Index
		plan, havePlan := p.bestCompoundPlanIntoWithStats(paths, indexes, w, true, &scratch, planner.TableStatistic{})
		if havePlan && !plan.fullExact {
			return true
		}
		for _, kid := range p.kids {
			if havePlan && kid.coveredByCompoundPlan(paths, plan, w) {
				continue
			}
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

// membershipBoundedWithRanges reports whether an In leaf can be answered from
// the index catalog. An empty membership is bounded without any index — it
// matches no row, and an empty candidate set proves that exactly. Otherwise
// every alternative must carry a scalar needle (compilation drops all of them
// if any one does not, so a partial, unsound bound cannot arise) and the path
// must have a ready single-column exact index (or a leading compound index
// when ranges are enabled).
func (p *compiledPredicate) membershipBoundedWithRanges(paths []compiledPath, indexes []store.IndexInfo, w *Workspace, ranges bool) bool {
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
	path := p.indexPath(paths)
	if _, ok := singleColumnIndex(path, indexes); ok {
		return true
	}
	if ranges && len(needles) <= maxCompoundInProbes {
		_, ok := leadingCompoundIndex(path, indexes)
		return ok
	}
	return false
}

// comparisonNeedle resolves the typed scalar endpoint of any static or
// execution-bound comparison. present=false with bindable=true is a bound SQL
// NULL: the comparison is UNKNOWN for every row and therefore has the exact
// empty candidate set without touching an index.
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
		path := p.indexPath(paths)
		if _, ok := singleColumnIndex(path, indexes); ok {
			return true
		}
		if ranges && (p.op == Eq || p.op == Lt || p.op == Le) {
			_, ok := leadingCompoundIndex(path, indexes)
			return ok
		}
		return false
	case predIn, predInBound, predSQLInBound:
		return p.membershipBoundedWithRanges(paths, indexes, w, ranges)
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
		if _, ok := p.bestCompoundPlanIntoWithStats(paths, indexes, w, ranges, &scratch, planner.TableStatistic{}); ok {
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
		_, present, bindable := p.comparisonNeedle(w)
		if !bindable || !present {
			return bindable
		}
		_, ok := singleColumnIndex(p.indexPath(paths), indexes)
		return ok
	case predIn, predInBound, predSQLInBound:
		return p.membershipBoundedWithRanges(paths, indexes, w, false)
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
		_, present, bindable := p.comparisonNeedle(w)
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
	if p == nil {
		return false
	}
	if plan.inPos >= 0 && plan.inLeaf == p {
		return true
	}
	if p.kind != predCmp && p.kind != predCmpBound {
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
