package query

import (
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	candTierUniqueExact uint8 = iota
	candTierCompoundExact
	candTierSingleExact
	candTierCompoundPrefixRange
	candTierSmallIn
	candTierClosedRange
	candTierCompoundOpenRange
	candTierOpenRange
	candTierBroad
	candTierComplement
)

const (
	candSmallInMax               = 8
	maxCompoundInProbes          = 256
	andIntersectShortCircuitRows = 16
	selectivityTieEpsilon        = 1e-12
)

type candidateScore struct {
	selectivity float64
	tier        uint8
	distinct    float64
	mcvFreq     float64
	inCount     int
	prefixLen   int
	colCount    uint8
	indexName   string
}

func betterCandidateScore(a, b candidateScore) bool {
	if math.Abs(a.selectivity-b.selectivity) > selectivityTieEpsilon {
		return a.selectivity < b.selectivity
	}
	if a.tier != b.tier {
		return a.tier < b.tier
	}
	if math.Abs(a.distinct-b.distinct) > selectivityTieEpsilon {
		return a.distinct > b.distinct
	}
	if math.Abs(a.mcvFreq-b.mcvFreq) > selectivityTieEpsilon {
		return a.mcvFreq < b.mcvFreq
	}
	if a.inCount != b.inCount {
		return a.inCount < b.inCount
	}
	if a.prefixLen != b.prefixLen {
		return a.prefixLen > b.prefixLen
	}
	if a.colCount != b.colCount {
		return a.colCount < b.colCount
	}
	return a.indexName < b.indexName
}

func lookupColumnStat(stats planner.TableStatistic, indexPath string) (planner.ColumnStatistic, bool) {
	if indexPath == "" {
		return planner.ColumnStatistic{}, false
	}
	if col, ok := stats.Column(indexPath); ok {
		return col, true
	}
	if len(indexPath) > 1 && indexPath[0] == '/' {
		if col, ok := stats.Column(indexPath[1:]); ok {
			return col, true
		}
	}
	return planner.ColumnStatistic{}, false
}

func columnMaxMCVFreq(col planner.ColumnStatistic) float64 {
	n := col.MostCommonCount()
	if n == 0 {
		return 0
	}
	maxFreq := 0.0
	for i := 0; i < n; i++ {
		if _, freq, ok := col.MostCommonAt(i); ok && freq > maxFreq {
			maxFreq = freq
		}
	}
	return maxFreq
}

func appendCanonicalStatInt64(dst []byte, v int64) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	var mag uint64
	if v < 0 {
		dst = append(dst, '-')
		mag = uint64(-(v + 1)) + 1
	} else {
		mag = uint64(v)
	}
	var digits [20]byte
	buf := strconv.AppendUint(digits[:0], mag, 10)
	exp := len(buf) - 1
	last := len(buf) - 1
	for last > 0 && buf[last] == '0' {
		last--
	}
	dst = append(dst, buf[0])
	if last > 0 {
		dst = append(dst, '.')
		dst = append(dst, buf[1:last+1]...)
	}
	if exp != 0 {
		dst = append(dst, 'e')
		dst = strconv.AppendInt(dst, int64(exp), 10)
	}
	return dst
}

func appendCanonicalStatScalar(dst []byte, v scalar) ([]byte, bool) {
	switch v.kind {
	case kindBool:
		if v.bval {
			return append(dst, "true"...), true
		}
		return append(dst, "false"...), true
	case kindNumber:
		if v.isInt {
			return appendCanonicalStatInt64(dst, v.ival), true
		}
		if len(v.num) == 0 {
			return dst, false
		}
		out, err := planner.AppendCanonicalStatisticNumber(dst, v.num)
		if err != nil {
			return dst, false
		}
		return out, true
	case kindString:
		out, err := planner.AppendCanonicalStatisticStringBytes(dst, byteview.Bytes(v.sval))
		if err != nil {
			return dst, false
		}
		return out, true
	default:
		return dst, false
	}
}

func columnEqualitySelectivity(col planner.ColumnStatistic, val scalar, present bool) (sel, mcvFreq float64) {
	distinct := col.Distinct().Value
	mcvFreq = columnMaxMCVFreq(col)
	if col.MostCommonCount() == 0 || !present {
		nonNull := max(0.0, 1.0-col.NullFraction())
		if nonNull == 0 {
			return 0, mcvFreq
		}
		return min(1.0, nonNull/max(1.0, distinct)), mcvFreq
	}
	var buf [128]byte
	canonical, ok := appendCanonicalStatScalar(buf[:0], val)
	if !ok {
		nonNull := max(0.0, 1.0-col.NullFraction())
		if nonNull == 0 {
			return 0, mcvFreq
		}
		return min(1.0, nonNull/max(1.0, distinct)), mcvFreq
	}
	est := col.EqualitySelectivityEstimateBytes(canonical)
	if est.Lower == est.Upper && est.Value > 0 {
		mcvFreq = est.Value
	}
	return min(1.0, max(0.0, est.Value)), mcvFreq
}

func columnRangeSelectivity(
	col planner.ColumnStatistic,
	span store.IndexRange,
	lowerScalar, upperScalar scalar,
) float64 {
	closed := span.HasLower && span.HasUpper
	defaultSel := 0.33
	if closed {
		defaultSel = 0.25
	}
	nonNull := max(0.0, 1.0-col.NullFraction())
	if nonNull == 0 {
		return 0
	}
	if col.HistogramCount() == 0 {
		if closed {
			cmp := compareScalar(lowerScalar, upperScalar)
			if cmp > 0 || (cmp == 0 && (!span.LowerInclusive || !span.UpperInclusive)) {
				return 1e-9
			}
		}
		return defaultSel * nonNull
	}

	var loSel, hiSel float64
	hasLo, hasHi := false, false
	if span.HasLower {
		var buf [128]byte
		if canonical, ok := appendCanonicalStatScalar(buf[:0], lowerScalar); ok {
			loSel = col.LessThanSelectivityEstimate(byteview.String(canonical), !span.LowerInclusive).Value
			hasLo = true
		}
	}
	if span.HasUpper {
		var buf [128]byte
		if canonical, ok := appendCanonicalStatScalar(buf[:0], upperScalar); ok {
			hiSel = col.LessThanSelectivityEstimate(byteview.String(canonical), span.UpperInclusive).Value
			hasHi = true
		}
	}

	switch {
	case closed && hasLo && hasHi:
		cmp := compareScalar(lowerScalar, upperScalar)
		if cmp > 0 || (cmp == 0 && (!span.LowerInclusive || !span.UpperInclusive)) {
			return 1e-9
		}
		sel := hiSel - loSel
		if sel <= 0 {
			distinct := max(1.0, col.Distinct().Value)
			floor := min(0.25, max(1.0/distinct, 0.5/float64(col.HistogramCount())))
			return min(1.0, max(1e-9, floor))
		}
		return min(1.0, max(1e-9, sel))
	case span.HasUpper && hasHi:
		return min(1.0, max(1e-9, hiSel))
	case span.HasLower && hasLo:
		return min(1.0, max(1e-9, nonNull-loSel))
	default:
		return defaultSel * nonNull
	}
}

func scoreSingleEquality(index store.IndexInfo, val scalar, present bool, stats planner.TableStatistic) candidateScore {
	score := candidateScore{
		selectivity: 0.05,
		tier:        candTierSingleExact,
		prefixLen:   1,
		colCount:    1,
		indexName:   index.Name,
	}
	tableRows := stats.Rows().Value
	col, hasCol := lookupColumnStat(stats, index.Columns[0])
	if hasCol {
		score.distinct = col.Distinct().Value
		score.mcvFreq = columnMaxMCVFreq(col)
	}
	if index.Unique {
		score.tier = candTierUniqueExact
		score.selectivity = 1e-9
		if tableRows > 0 {
			score.selectivity = min(1e-6, 1.0/tableRows)
		}
		return score
	}
	if hasCol {
		score.selectivity, score.mcvFreq = columnEqualitySelectivity(col, val, present)
	}
	return score
}

func membershipSelectivity(col planner.ColumnStatistic, lits []scalar, count int) float64 {
	if col.MostCommonCount() == 0 {
		nonNull := max(0.0, 1.0-col.NullFraction())
		perVal := nonNull / max(1.0, col.Distinct().Value)
		return min(1.0, perVal*float64(count))
	}
	limit := min(len(lits), 32)
	sum := 0.0
	for i := 0; i < limit; i++ {
		s, _ := columnEqualitySelectivity(col, lits[i], lits[i].kind != kindNull)
		sum += s
	}
	if limit > 0 && len(lits) > limit {
		sum *= float64(len(lits)) / float64(limit)
	}
	return min(1.0, max(0.0, sum))
}

func scoreMembership(index store.IndexInfo, lits []scalar, needleCount int, stats planner.TableStatistic) candidateScore {
	tier := candTierSmallIn
	defaultSel := 0.08 + 0.015*float64(needleCount)
	if needleCount > candSmallInMax {
		tier = candTierBroad
		defaultSel = min(0.85, 0.40+0.01*float64(needleCount))
	}
	score := candidateScore{
		selectivity: defaultSel,
		tier:        tier,
		inCount:     needleCount,
		prefixLen:   1,
		colCount:    1,
		indexName:   index.Name,
	}
	tableRows := stats.Rows().Value
	col, hasCol := lookupColumnStat(stats, index.Columns[0])
	if hasCol {
		score.distinct = col.Distinct().Value
		score.mcvFreq = columnMaxMCVFreq(col)
	}
	if index.Unique {
		if tableRows > 0 {
			score.selectivity = min(1.0, float64(needleCount)/tableRows)
		} else if needleCount <= candSmallInMax {
			score.selectivity = min(0.04, 1e-6*float64(needleCount))
		}
		return score
	}
	if !hasCol {
		return score
	}
	score.selectivity = membershipSelectivity(col, lits, needleCount)
	return score
}

func scoreRange(
	index store.IndexInfo,
	span store.IndexRange,
	lowerScalar, upperScalar scalar,
	stats planner.TableStatistic,
) candidateScore {
	closed := span.HasLower && span.HasUpper
	tier := candTierOpenRange
	defaultSel := 0.33
	if closed {
		tier = candTierClosedRange
		defaultSel = 0.25
	}
	score := candidateScore{
		selectivity: defaultSel,
		tier:        tier,
		colCount:    1,
		indexName:   index.Name,
	}
	if col, ok := lookupColumnStat(stats, index.Columns[0]); ok {
		score.distinct = col.Distinct().Value
		score.mcvFreq = columnMaxMCVFreq(col)
		score.selectivity = columnRangeSelectivity(col, span, lowerScalar, upperScalar)
	} else if closed {
		cmp := compareScalar(lowerScalar, upperScalar)
		if cmp > 0 || (cmp == 0 && (!span.LowerInclusive || !span.UpperInclusive)) {
			score.selectivity = 1e-9
		}
	}
	return score
}

func scoreCompoundPlan(
	plan compoundPlan,
	p *compiledPredicate,
	paths []compiledPath,
	w *Workspace,
	stats planner.TableStatistic,
) candidateScore {
	score := candidateScore{
		inCount:   plan.inCount,
		prefixLen: plan.prefixLen,
		colCount:  plan.index.ColumnCount,
		indexName: plan.index.Name,
	}
	tableRows := stats.Rows().Value
	uniqueExact := plan.fullExact && plan.index.Unique && plan.inPos < 0
	inFactor := float64(max(plan.inCount, 1))
	switch {
	case uniqueExact:
		score.tier = candTierUniqueExact
		score.selectivity = 1e-9
		if tableRows > 0 {
			score.selectivity = min(1e-6, 1.0/tableRows)
		}
	case plan.fullExact && plan.inPos < 0:
		score.tier = candTierCompoundExact
		score.selectivity = 0.01 / float64(max(plan.prefixLen, 2))
	case plan.fullExact:
		if plan.inCount <= candSmallInMax {
			score.tier = candTierSmallIn
		} else {
			score.tier = candTierBroad
		}
		score.selectivity = min(0.85, (0.01/float64(max(plan.prefixLen, 2)))*inFactor)
	case plan.hasRange && plan.span.HasLower && plan.span.HasUpper:
		if plan.inPos < 0 || plan.inCount <= candSmallInMax {
			score.tier = candTierCompoundPrefixRange
		} else {
			score.tier = candTierBroad
		}
		score.selectivity = min(0.85, (0.07/float64(max(plan.prefixLen, 1)))*inFactor)
	case plan.hasRange:
		if plan.inPos < 0 || plan.inCount <= candSmallInMax {
			score.tier = candTierCompoundOpenRange
		} else {
			score.tier = candTierBroad
		}
		score.selectivity = min(0.85, (0.28/float64(max(plan.prefixLen, 1)))*inFactor)
	case plan.prefixLen >= 2 && plan.inPos < 0:
		score.tier = candTierCompoundPrefixRange
		score.selectivity = 0.03 / float64(plan.prefixLen)
	case plan.prefixLen >= 1 && plan.inPos < 0:
		score.tier = candTierSingleExact
		score.selectivity = 0.05
	case plan.inCount <= candSmallInMax:
		score.tier = candTierSmallIn
		score.selectivity = min(0.85, (0.08/float64(max(plan.prefixLen, 1)))*inFactor)
	default:
		score.tier = candTierBroad
		score.selectivity = 0.40
	}

	anyStat := false
	prodSel := 1.0
	distinctProd := 1.0
	maxMCV := 0.0
	for i := 0; i < plan.prefixLen; i++ {
		col, ok := lookupColumnStat(stats, plan.index.Columns[i])
		if !ok {
			if i == plan.inPos {
				prodSel *= min(0.85, 0.05*inFactor)
			} else {
				prodSel *= 0.05
			}
			continue
		}
		anyStat = true
		distinctProd *= max(1.0, col.Distinct().Value)
		if i == plan.inPos {
			lits, _, _ := plan.inLeaf.membership(w)
			if mcv := columnMaxMCVFreq(col); mcv > maxMCV {
				maxMCV = mcv
			}
			prodSel *= membershipSelectivity(col, lits, max(plan.inCount, 1))
			continue
		}
		val, present, bindable := plan.eqLeaves[i].comparisonScalar(w)
		s, mcv := columnEqualitySelectivity(col, val, bindable && present)
		prodSel *= s
		if mcv > maxMCV {
			maxMCV = mcv
		}
	}
	if plan.hasRange && plan.prefixLen < int(plan.index.ColumnCount) {
		rangePath := plan.index.Columns[plan.prefixLen]
		if col, ok := lookupColumnStat(stats, rangePath); ok {
			anyStat = true
			distinctProd *= max(1.0, col.Distinct().Value)
			if mcv := columnMaxMCVFreq(col); mcv > maxMCV {
				maxMCV = mcv
			}
			_, loScalar, hiScalar, okBounds := p.findRangeBoundsWithScalars(rangePath, paths, w)
			if okBounds {
				prodSel *= columnRangeSelectivity(col, plan.span, loScalar, hiScalar)
			} else if plan.span.HasLower && plan.span.HasUpper {
				prodSel *= 0.25
			} else {
				prodSel *= 0.33
			}
		} else if plan.span.HasLower && plan.span.HasUpper {
			prodSel *= 0.25
		} else {
			prodSel *= 0.33
		}
	}
	if anyStat {
		score.distinct = distinctProd
		score.mcvFreq = maxMCV
		if !uniqueExact {
			floor := 1e-7
			if tableRows > 0 {
				floor = min(floor, 1.0/tableRows)
			}
			if prodSel == 0 {
				score.selectivity = 0
			} else {
				score.selectivity = min(1.0, max(floor, prodSel))
			}
		}
	}
	return score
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

func betterCompoundPlan(
	cand, best compoundPlan,
	p *compiledPredicate,
	paths []compiledPath,
	w *Workspace,
	stats planner.TableStatistic,
) bool {
	if best.index.ColumnCount == 0 {
		return true
	}
	candUnique := cand.fullExact && cand.index.Unique && cand.inPos < 0
	bestUnique := best.fullExact && best.index.Unique && best.inPos < 0
	if candUnique != bestUnique {
		return candUnique
	}
	if cand.prefixLen != best.prefixLen {
		return cand.prefixLen > best.prefixLen
	}
	candHasIn := cand.inPos >= 0
	bestHasIn := best.inPos >= 0
	if candHasIn != bestHasIn {
		return !candHasIn
	}
	if candHasIn && cand.inCount != best.inCount {
		return cand.inCount < best.inCount
	}
	candTier, bestTier := compoundPlanTier(cand), compoundPlanTier(best)
	if candTier != bestTier {
		return candTier > bestTier
	}
	if cand.index.ColumnCount != best.index.ColumnCount {
		return cand.index.ColumnCount < best.index.ColumnCount
	}
	candScore := scoreCompoundPlan(cand, p, paths, w, stats)
	bestScore := scoreCompoundPlan(best, p, paths, w, stats)
	return betterCandidateScore(candScore, bestScore)
}

type andTaskKind uint8

const (
	andTaskCompound andTaskKind = iota
	andTaskRange
	andTaskLeaf
)

type andCandidateTask struct {
	kind     andTaskKind
	score    candidateScore
	pred     *compiledPredicate
	indexIdx int
	span     store.IndexRange
}

func scoreAndLeaf(
	kid *compiledPredicate,
	caps sourceCaps,
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	requireExact bool,
) (candidateScore, bool) {
	switch kid.kind {
	case predCmp, predCmpBound:
		if kid.op != Eq {
			return candidateScore{}, false
		}
		_, present, bindable := kid.comparisonNeedle(w)
		if !bindable || !present {
			return candidateScore{}, false
		}
		path := kid.indexPath(paths)
		if index, ok := singleColumnIndex(path, indexes); ok {
			val, valPresent, valBindable := kid.comparisonScalar(w)
			return scoreSingleEquality(index, val, valBindable && valPresent, caps.stats), true
		}
		if !requireExact && caps.prefixRanges != nil {
			if index, ok := leadingCompoundIndex(path, indexes); ok {
				val, valPresent, valBindable := kid.comparisonScalar(w)
				sc := scoreSingleEquality(index, val, valBindable && valPresent, caps.stats)
				sc.colCount = index.ColumnCount
				if index.Unique {
					// A 1-col prefix of a multi-column UNIQUE index is not unique.
					sc.tier = candTierSingleExact
					sc.selectivity = 0.05
					if col, hasCol := lookupColumnStat(caps.stats, index.Columns[0]); hasCol {
						sc.selectivity, sc.mcvFreq = columnEqualitySelectivity(col, val, valBindable && valPresent)
					}
				}
				return sc, true
			}
		}
		return candidateScore{}, false
	case predIn, predInBound, predSQLInBound:
		lits, needles, bindable := kid.membership(w)
		if !bindable || len(needles) == 0 {
			return candidateScore{}, false
		}
		path := kid.indexPath(paths)
		if index, ok := singleColumnIndex(path, indexes); ok {
			return scoreMembership(index, lits, len(needles), caps.stats), true
		}
		if !requireExact && caps.prefixRanges != nil && len(needles) <= maxCompoundInProbes {
			if index, ok := leadingCompoundIndex(path, indexes); ok {
				sc := scoreMembership(index, lits, len(needles), caps.stats)
				sc.colCount = index.ColumnCount
				if index.Unique {
					// Prefix of multi-column UNIQUE index is not unique on col 0.
					if len(needles) <= candSmallInMax {
						sc.selectivity = 0.08 + 0.015*float64(len(needles))
					} else {
						sc.selectivity = min(0.85, 0.40+0.01*float64(len(needles)))
					}
					if col, hasCol := lookupColumnStat(caps.stats, index.Columns[0]); hasCol {
						nonNull := max(0.0, 1.0-col.NullFraction())
						perVal := nonNull / max(1.0, col.Distinct().Value)
						sc.selectivity = min(1.0, perVal*float64(len(needles)))
					}
				}
				return sc, true
			}
		}
		return candidateScore{}, false
	case predContains:
		if kid.containPlan == nil {
			return candidateScore{}, false
		}
		return scoreContainsPlan(kid.containPlan, caps, paths, indexes, w, requireExact)
	case predMatch:
		if kid.slot < 0 || kid.slot >= len(w.matchQueries) {
			return candidateScore{}, false
		}
		return candidateScore{
			selectivity: 0.45,
			tier:        candTierBroad,
			colCount:    1,
			indexName:   kid.indexPath(paths),
		}, true
	case predOr:
		if len(kid.kids) == 0 {
			return candidateScore{}, false
		}
		for _, branch := range kid.kids {
			if !branch.canBoundWithRanges(paths, indexes, w, caps.ranges != nil) {
				return candidateScore{}, false
			}
		}
		return candidateScore{
			selectivity: 0.55,
			tier:        candTierBroad,
			inCount:     len(kid.kids),
		}, true
	case predNot:
		if !caps.hasLive || len(kid.kids) != 1 {
			return candidateScore{}, false
		}
		return candidateScore{
			selectivity: 0.90,
			tier:        candTierComplement,
		}, true
	case predAntiBound, predSQLAntiBound:
		if !caps.hasLive {
			return candidateScore{}, false
		}
		return candidateScore{
			selectivity: 0.90,
			tier:        candTierComplement,
		}, true
	default:
		return candidateScore{}, false
	}
}

func scoreContainsPlan(
	p *compiledPredicate,
	caps sourceCaps,
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	requireExact bool,
) (candidateScore, bool) {
	if p == nil {
		return candidateScore{}, false
	}
	if p.kind != predAnd {
		return scoreAndLeaf(p, caps, paths, indexes, w, requireExact)
	}
	var best candidateScore
	have := false
	var scratch [store.MaxIndexColumns]vibejson.Index
	if plan, ok := p.bestCompoundPlanIntoWithStats(paths, indexes, w, !requireExact && caps.prefixRanges != nil, &scratch, caps.stats); ok {
		best = scoreCompoundPlan(plan, p, paths, w, caps.stats)
		have = true
	}
	for _, kid := range p.kids {
		sc, ok := scoreContainsPlan(kid, caps, paths, indexes, w, requireExact)
		if !ok {
			continue
		}
		if !have || betterCandidateScore(sc, best) {
			best, have = sc, true
		}
	}
	return best, have
}

func collectAndTasks(
	root *compiledPredicate,
	cur *compiledPredicate,
	caps sourceCaps,
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	requireExact bool,
	compound compoundPlan,
	haveCompound bool,
	tasks []andCandidateTask,
	hasUnbounded *bool,
) []andCandidateTask {
	for _, kid := range cur.kids {
		if kid == nil {
			continue
		}
		if kid.kind == predAnd {
			tasks = collectAndTasks(
				root, kid, caps, paths, indexes, w, requireExact,
				compound, haveCompound, tasks, hasUnbounded,
			)
			continue
		}
		if haveCompound && kid.coveredByCompoundPlan(paths, compound, w) {
			continue
		}
		if (kid.kind == predCmp || kid.kind == predCmpBound) && orderedRangeOp(kid.op) {
			if requireExact || caps.ranges == nil {
				*hasUnbounded = true
				continue
			}
			_, present, bindable := kid.comparisonNeedle(w)
			if !bindable || !present {
				*hasUnbounded = true
				continue
			}
			path := kid.indexPath(paths)
			alreadyFolded := false
			for i := range tasks {
				if tasks[i].kind == andTaskRange && indexes[tasks[i].indexIdx].Columns[0] == path {
					alreadyFolded = true
					break
				}
			}
			if alreadyFolded {
				continue
			}
			span, loScalar, hiScalar, ok := root.findRangeBoundsWithScalars(path, paths, w)
			if !ok {
				*hasUnbounded = true
				continue
			}
			idxPos, ok := singleColumnIndexPos(path, indexes)
			if !ok && span.HasUpper && caps.prefixRanges != nil {
				idxPos, ok = leadingCompoundIndexPos(path, indexes)
			}
			if !ok {
				*hasUnbounded = true
				continue
			}
			tasks = append(tasks, andCandidateTask{
				kind:     andTaskRange,
				score:    scoreRange(indexes[idxPos], span, loScalar, hiScalar, caps.stats),
				indexIdx: idxPos,
				span:     span,
			})
			continue
		}
		score, ok := scoreAndLeaf(kid, caps, paths, indexes, w, requireExact)
		if !ok {
			*hasUnbounded = true
			continue
		}
		tasks = append(tasks, andCandidateTask{
			kind:  andTaskLeaf,
			score: score,
			pred:  kid,
		})
	}
	return tasks
}
