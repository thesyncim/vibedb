package query

import (
	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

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
		var span store.IndexRange
		hasRange := false
		if !fullExact {
			if !allowPrefixRange {
				continue
			}
			span, hasRange = p.findRangeBounds(index.Columns[prefixLen], paths, w)
			// When prefixLen == 0, an open-upper leading-column range (>, >=)
			// accepts JSON containers on column 0 which exact indexes omit.
			// When prefixLen > 0, durable compound indexes store documents with
			// a container at column prefixLen under the truncated prefix key
			// [ver][c_0]...[c_{prefixLen-1}][0x00], which prefix+range unions.
			if prefixLen == 0 && hasRange && !span.HasUpper {
				span, hasRange = store.IndexRange{}, false
			}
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
			orLo.mergeTighterLower(orLoVal, orLoInc, lower, lowerValue, lowerInc)
		}
		if hasHi && orHi != nil {
			orHi.mergeTighterUpper(orHiVal, orHiInc, upper, upperValue, upperInc)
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
			p.mergeTighterLower(value, p.op == Ge, lower, lowerValue, lowerInc)
		case Lt, Le:
			p.mergeTighterUpper(value, p.op == Le, upper, upperValue, upperInc)
		case Eq:
			p.mergeTighterLower(value, true, lower, lowerValue, lowerInc)
			p.mergeTighterUpper(value, true, upper, upperValue, upperInc)
		}
	}
}

func (cand *compiledPredicate) mergeTighterLower(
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

func (cand *compiledPredicate) mergeTighterUpper(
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
		value, present, bindable := p.comparisonNeedle(w)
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
