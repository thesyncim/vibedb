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
		plan, havePlan := p.bestCompoundPlanInto(paths, indexes, w, true, &scratch)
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

// membershipBounded reports whether an In leaf can be answered from the index
// catalog. An empty membership is bounded without any index — it matches no
// row, and an empty candidate set proves that exactly. Otherwise every
// alternative must carry a scalar needle (compilation drops all of them if any
// one does not, so a partial, unsound bound cannot arise) and the path must
// have a ready single-column exact index.
func (p *compiledPredicate) membershipBounded(paths []compiledPath, indexes []store.IndexInfo, w *Workspace) bool {
	return p.membershipBoundedWithRanges(paths, indexes, w, false)
}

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

// equalityNeedle resolves the exact scalar value for a static or execution-
// bound equality. present=false with bindable=true is a bound SQL NULL: the
// comparison is UNKNOWN for every row and therefore has the exact empty
// candidate set without touching an index.
func (p *compiledPredicate) equalityNeedle(w *Workspace) (
	needle vibejson.Index,
	present bool,
	bindable bool,
) {
	return p.comparisonNeedle(w)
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

func (p *compiledPredicate) bestCompoundPlanInto(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	allowPrefixRange bool,
	dst *[store.MaxIndexColumns]vibejson.Index,
) (compoundPlan, bool) {
	return p.bestCompoundPlanIntoWithStats(paths, indexes, w, allowPrefixRange, dst, planner.TableStatistic{})
}

func (p *compiledPredicate) bestCompoundPlanIntoWithStats(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	allowPrefixRange bool,
	dst *[store.MaxIndexColumns]vibejson.Index,
	stats planner.TableStatistic,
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
		inPos := -1
		var inLeaf *compiledPredicate
		inCount := 0
		for prefixLen < int(index.ColumnCount) {
			if value, leaf, ok := p.findEquality(index.Columns[prefixLen], paths, w); ok {
				values[prefixLen] = value
				eqLeaves[prefixLen] = leaf
				prefixLen++
				continue
			}
			if inPos < 0 {
				if leaf, count, ok := p.findMembership(index.Columns[prefixLen], paths, w, maxCompoundInProbes); ok {
					inPos = prefixLen
					inLeaf = leaf
					inCount = count
					eqLeaves[prefixLen] = leaf
					prefixLen++
					continue
				}
			}
			break
		}
		fullExact := prefixLen == int(index.ColumnCount)
		if !allowPrefixRange {
			if !fullExact {
				continue
			}
			cand := compoundPlan{
				index:     index,
				prefixLen: prefixLen,
				inPos:     inPos,
				inLeaf:    inLeaf,
				inCount:   inCount,
				eqLeaves:  eqLeaves,
				fullExact: true,
			}
			if betterCompoundPlan(cand, best, p, paths, w, stats) {
				best, bestValues = cand, values
			}
			continue
		}
		var span store.IndexRange
		hasRange := false
		if !fullExact {
			span, hasRange = p.findRangeBounds(index.Columns[prefixLen], paths, w)
			// When prefixLen == 0, an open-upper leading-column range (>, >=)
			// accepts JSON containers on column 0 which exact indexes omit.
			// When prefixLen > 0, durable compound indexes store documents with
			// a container at column prefixLen under the truncated prefix key
			// [ver][c_0]...[c_{prefixLen-1}][0x00], which prefix+range unions.
			if prefixLen == 0 && hasRange && !span.HasUpper {
				span, hasRange = store.IndexRange{}, false
			}
		}
		if !fullExact {
			// Durable compound exact indexes emit the longest leading scalar
			// prefix (1..N), so any non-empty leftmost prefix (or leading
			// upper-bounded range) is a sound candidate superset even when
			// trailing columns are unconstrained, missing, NULL, or containers.
			switch {
			case prefixLen >= 2:
				// Multi-column leftmost prefix (with or without IN / trailing range).
			case prefixLen == 1 && hasRange:
				// Single-column equality or IN prefix plus trailing range.
			case prefixLen == 1 && !hasRange:
				// Bare single-column leftmost prefix: defer to a dedicated
				// single-column index on column 0 when one exists.
				if _, ok := singleColumnIndex(index.Columns[0], indexes); ok {
					continue
				}
			case prefixLen == 0 && hasRange:
				// Leading-column upper-bounded range: defer to a dedicated
				// single-column index on column 0 when one exists.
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
			inPos:     inPos,
			inLeaf:    inLeaf,
			inCount:   inCount,
			eqLeaves:  eqLeaves,
			span:      span,
			hasRange:  hasRange,
			fullExact: fullExact,
		}
		if betterCompoundPlan(cand, best, p, paths, w, stats) {
			best, bestValues = cand, values
		}
	}
	if best.index.ColumnCount == 0 {
		return compoundPlan{}, false
	}
	*dst = bestValues
	return best, true
}

func (p *compiledPredicate) findRangeBounds(
	path string,
	paths []compiledPath,
	w *Workspace,
) (store.IndexRange, bool) {
	span, _, _, ok := p.findRangeBoundsWithScalars(path, paths, w)
	return span, ok
}

func (p *compiledPredicate) findRangeBoundsWithScalars(
	path string,
	paths []compiledPath,
	w *Workspace,
) (store.IndexRange, scalar, scalar, bool) {
	var lower, upper *compiledPredicate
	var lowerValue, upperValue scalar
	var lowerInc, upperInc bool
	p.collectRangeBounds(path, paths, w, false, &lower, &lowerValue, &lowerInc, &upper, &upperValue, &upperInc)
	if lower == nil && upper == nil {
		return store.IndexRange{}, scalar{}, scalar{}, false
	}
	var span store.IndexRange
	if lower != nil {
		needle, present, bindable := lower.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, scalar{}, scalar{}, false
		}
		span.Lower = needle
		span.HasLower = true
		span.LowerInclusive = lowerInc
	}
	if upper != nil {
		needle, present, bindable := upper.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, scalar{}, scalar{}, false
		}
		span.Upper = needle
		span.HasUpper = true
		span.UpperInclusive = upperInc
	}
	return span, lowerValue, upperValue, span.HasLower || span.HasUpper
}

func (p *compiledPredicate) collectRangeBounds(
	path string,
	paths []compiledPath,
	w *Workspace,
	allowEq bool,
	lower **compiledPredicate,
	lowerValue *scalar,
	lowerInc *bool,
	upper **compiledPredicate,
	upperValue *scalar,
	upperInc *bool,
) {
	if p == nil {
		return
	}
	switch p.kind {
	case predAnd:
		for _, kid := range p.kids {
			kid.collectRangeBounds(path, paths, w, allowEq, lower, lowerValue, lowerInc, upper, upperValue, upperInc)
		}
		return
	case predOr:
		if len(p.kids) < 2 {
			if len(p.kids) == 1 {
				p.kids[0].collectRangeBounds(path, paths, w, allowEq, lower, lowerValue, lowerInc, upper, upperValue, upperInc)
			}
			return
		}
		var (
			orLo, orHi       *compiledPredicate
			orLoVal, orHiVal scalar
			orLoInc, orHiInc bool
			hasLo, hasHi     = true, true
		)
		for _, kid := range p.kids {
			var (
				kLo, kHi       *compiledPredicate
				kLoVal, kHiVal scalar
				kLoInc, kHiInc bool
			)
			kid.collectRangeBounds(path, paths, w, true, &kLo, &kLoVal, &kLoInc, &kHi, &kHiVal, &kHiInc)
			if hasLo {
				if kLo == nil {
					hasLo = false
				} else if orLo == nil {
					orLo, orLoVal, orLoInc = kLo, kLoVal, kLoInc
				} else if kLoVal.kind != orLoVal.kind {
					hasLo = false
				} else {
					c := compareScalar(kLoVal, orLoVal)
					if c < 0 || (c == 0 && kLoInc && !orLoInc) {
						orLo, orLoVal, orLoInc = kLo, kLoVal, kLoInc
					}
				}
			}
			if hasHi {
				if kHi == nil {
					hasHi = false
				} else if orHi == nil {
					orHi, orHiVal, orHiInc = kHi, kHiVal, kHiInc
				} else if kHiVal.kind != orHiVal.kind {
					hasHi = false
				} else {
					c := compareScalar(kHiVal, orHiVal)
					if c > 0 || (c == 0 && kHiInc && !orHiInc) {
						orHi, orHiVal, orHiInc = kHi, kHiVal, kHiInc
					}
				}
			}
			if !hasLo && !hasHi {
				return
			}
		}
		if hasLo && orLo != nil {
			mergeTighterLower(orLo, orLoVal, orLoInc, lower, lowerValue, lowerInc)
		}
		if hasHi && orHi != nil {
			mergeTighterUpper(orHi, orHiVal, orHiInc, upper, upperValue, upperInc)
		}
		return
	case predCmp, predCmpBound:
		if p.indexPath(paths) != path {
			return
		}
		isRange := orderedRangeOp(p.op)
		if !isRange && !(allowEq && p.op == Eq) {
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
			mergeTighterLower(p, value, p.op == Ge, lower, lowerValue, lowerInc)
		case Lt, Le:
			mergeTighterUpper(p, value, p.op == Le, upper, upperValue, upperInc)
		case Eq:
			mergeTighterLower(p, value, true, lower, lowerValue, lowerInc)
			mergeTighterUpper(p, value, true, upper, upperValue, upperInc)
		}
	}
}

func mergeTighterLower(
	cand *compiledPredicate,
	candVal scalar,
	candInc bool,
	lower **compiledPredicate,
	lowerValue *scalar,
	lowerInc *bool,
) {
	if *lower == nil {
		*lower, *lowerValue, *lowerInc = cand, candVal, candInc
		return
	}
	cmp := compareScalar(candVal, *lowerValue)
	if cmp > 0 || (cmp == 0 && !candInc && *lowerInc) {
		*lower, *lowerValue, *lowerInc = cand, candVal, candInc
	}
}

func mergeTighterUpper(
	cand *compiledPredicate,
	candVal scalar,
	candInc bool,
	upper **compiledPredicate,
	upperValue *scalar,
	upperInc *bool,
) {
	if *upper == nil {
		*upper, *upperValue, *upperInc = cand, candVal, candInc
		return
	}
	cmp := compareScalar(candVal, *upperValue)
	if cmp < 0 || (cmp == 0 && !candInc && *upperInc) {
		*upper, *upperValue, *upperInc = cand, candVal, candInc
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
// equality / IN leaves that supplied its columns.
func (p *compiledPredicate) bestCompoundIndex(paths []compiledPath, indexes []store.IndexInfo, w *Workspace) (store.IndexInfo, [store.MaxIndexColumns]*compiledPredicate, bool) {
	var best store.IndexInfo
	var bestLeaves [store.MaxIndexColumns]*compiledPredicate
	bestHasIn := false
	for _, index := range indexes {
		if index.Kind != store.IndexExact || index.State != store.IndexReady || index.ColumnCount < 2 {
			continue
		}
		var leaves [store.MaxIndexColumns]*compiledPredicate
		matched := true
		hasIn := false
		for i := 0; i < int(index.ColumnCount); i++ {
			if _, leaf, ok := p.findEquality(index.Columns[i], paths, w); ok {
				leaves[i] = leaf
				continue
			}
			if !hasIn {
				if leaf, _, ok := p.findMembership(index.Columns[i], paths, w, maxCompoundInProbes); ok {
					leaves[i] = leaf
					hasIn = true
					continue
				}
			}
			matched = false
			break
		}
		if !matched {
			continue
		}
		if best.ColumnCount == 0 ||
			index.ColumnCount > best.ColumnCount ||
			(index.ColumnCount == best.ColumnCount && !hasIn && bestHasIn) {
			best, bestLeaves, bestHasIn = index, leaves, hasIn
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

func (p *compiledPredicate) findMembership(
	path string,
	paths []compiledPath,
	w *Workspace,
	maxCount int,
) (*compiledPredicate, int, bool) {
	if (p.kind == predIn || p.kind == predInBound || p.kind == predSQLInBound) &&
		p.indexPath(paths) == path {
		lits, needles, bindable := p.membership(w)
		if !bindable || len(lits) == 0 || len(needles) != len(lits) || len(needles) > maxCount {
			return nil, 0, false
		}
		return p, len(needles), true
	}
	if p.kind == predAnd {
		var best *compiledPredicate
		bestCount := maxCount + 1
		for _, kid := range p.kids {
			if leaf, count, ok := kid.findMembership(path, paths, w, maxCount); ok && count < bestCount {
				best, bestCount = leaf, count
			}
		}
		if best != nil {
			return best, bestCount, true
		}
	}
	return nil, 0, false
}

func intersectStoreMasks(dst, a, b []store.Mask) []store.Mask {
	if len(a) == 0 || len(b) == 0 {
		return dst
	}
	if a[len(a)-1].Chunk < b[0].Chunk || b[len(b)-1].Chunk < a[0].Chunk {
		return dst
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		ac, bc := a[i].Chunk, b[j].Chunk
		switch {
		case ac < bc:
			i = advanceStoreMasksUntil(a, i, bc)
		case ac > bc:
			j = advanceStoreMasksUntil(b, j, ac)
		default:
			if bits := a[i].Bits & b[j].Bits; bits != 0 {
				dst = append(dst, store.Mask{Chunk: ac, Bits: bits})
			}
			i++
			j++
		}
	}
	return dst
}

func unionStoreMasks(dst, a, b []store.Mask) []store.Mask {
	if len(a) == 0 {
		return append(dst, b...)
	}
	if len(b) == 0 {
		return append(dst, a...)
	}
	if a[len(a)-1].Chunk < b[0].Chunk {
		dst = append(dst, a...)
		return append(dst, b...)
	}
	if b[len(b)-1].Chunk < a[0].Chunk {
		dst = append(dst, b...)
		return append(dst, a...)
	}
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
	if len(a) == 0 {
		return dst
	}
	if len(b) == 0 || a[len(a)-1].Chunk < b[0].Chunk || b[len(b)-1].Chunk < a[0].Chunk {
		return append(dst, a...)
	}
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
		middle := int(uint(lower+upper) >> 1)
		if masks[middle].Chunk < target {
			lower = middle
		} else {
			upper = middle
		}
	}
	return upper
}
