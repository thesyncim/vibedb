package planner

import (
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
)

// JoinFilterOp classifies a single-table local filter predicate for join
// cardinality estimation.
type JoinFilterOp uint8

const (
	JoinFilterOther JoinFilterOp = iota
	JoinFilterEq
	JoinFilterNeq
	JoinFilterIn
	JoinFilterLt
	JoinFilterLte
	JoinFilterGt
	JoinFilterGte
	JoinFilterBetween
	JoinFilterIsNull
	JoinFilterIsNotNull
	JoinFilterLike
)

// JoinFilterHint describes one local single-table predicate on a relation.
type JoinFilterHint struct {
	Column    string
	Op        JoinFilterOp
	InCount   int
	LowerJSON string
	UpperJSON string
}

// JoinColumnStats holds compact per-column statistics collected by ANALYZE
// (including HyperLogLog NDV and scalar min/max bounds).
type JoinColumnStats struct {
	Name             string
	NullCount        uint64
	NonNullCount     uint64
	DistinctEstimate uint64
	MinJSON          string
	MaxJSON          string
}

// NullFraction returns the fraction of rows where this column is NULL.
func (c JoinColumnStats) NullFraction() float64 {
	total := c.NullCount + c.NonNullCount
	if total == 0 {
		return 0
	}
	return float64(c.NullCount) / float64(total)
}

// JoinTableStats holds table-level and column-level cardinality statistics.
type JoinTableStats struct {
	RowCount uint64
	Analyzed bool
	Columns  []JoinColumnStats
}

// Column looks up per-column statistics by column name.
func (t JoinTableStats) Column(name string) (JoinColumnStats, bool) {
	if name == "" || len(t.Columns) == 0 {
		return JoinColumnStats{}, false
	}
	// Columns are typically sorted by name, but fall back cleanly if not.
	if lo, ok := slices.BinarySearchFunc(t.Columns, name, func(c JoinColumnStats, target string) int {
		return strings.Compare(c.Name, target)
	}); ok {
		return t.Columns[lo], true
	}
	for i := range t.Columns {
		if t.Columns[i].Name == name {
			return t.Columns[i], true
		}
	}
	return JoinColumnStats{}, false
}

// BuildJoinTableStatsFromCatalog converts a planner.TableStatistic into
// JoinTableStats so callers backed by StatisticsCatalog can reuse the same
// join-ordering planner.
func BuildJoinTableStatsFromCatalog(stat TableStatistic, columns []string) JoinTableStats {
	rows := stat.Rows().Value
	if rows < 0 || math.IsNaN(rows) || math.IsInf(rows, 0) {
		rows = 0
	}
	out := JoinTableStats{
		RowCount: uint64(math.Round(rows)),
		Analyzed: true,
	}
	if len(columns) == 0 {
		return out
	}
	out.Columns = make([]JoinColumnStats, 0, len(columns))
	for _, col := range columns {
		cs, ok := stat.Column(col)
		if !ok {
			continue
		}
		nf := cs.NullFraction()
		if nf < 0 {
			nf = 0
		} else if nf > 1 {
			nf = 1
		}
		nulls := uint64(math.Round(rows * nf))
		nonNulls := uint64(0)
		if out.RowCount > nulls {
			nonNulls = out.RowCount - nulls
		}
		ndv := cs.Distinct().Value
		if ndv < 0 || math.IsNaN(ndv) || math.IsInf(ndv, 0) {
			ndv = 0
		}
		var minJSON, maxJSON string
		if hc := cs.HistogramCount(); hc > 0 {
			if upper, _, _, ok := cs.HistogramAt(0); ok {
				minJSON = upper
			}
			if upper, _, _, ok := cs.HistogramAt(hc - 1); ok {
				maxJSON = upper
			}
		}
		out.Columns = append(out.Columns, JoinColumnStats{
			Name:             col,
			NullCount:        nulls,
			NonNullCount:     nonNulls,
			DistinctEstimate: uint64(math.Round(ndv)),
			MinJSON:          minJSON,
			MaxJSON:          maxJSON,
		})
	}
	return out
}

// JoinRelationInput describes one relation participating in an inner equijoin.
type JoinRelationInput struct {
	Name     string
	Stats    JoinTableStats
	HasStats bool
	Filters  []JoinFilterHint
}

// JoinEdgeInput describes one equijoin predicate Left.LeftCol = Right.RightCol.
type JoinEdgeInput struct {
	Left     int
	Right    int
	LeftCol  string
	RightCol string
}

// JoinOrderInput is the complete input to PlanInnerJoinOrder.
type JoinOrderInput struct {
	Relations []JoinRelationInput
	Edges     []JoinEdgeInput
}

// JoinOrderPlan is the cost-based left-deep execution plan produced by
// PlanInnerJoinOrder.
type JoinOrderPlan struct {
	// Order is a permutation of [0..N-1] giving the left-deep join order.
	Order []int
	// BuildRight[t] reports whether stage t (joining the accumulated left
	// intermediate with Order[t+1]) should build its hash table on the right
	// operand rather than the left intermediate.
	BuildRight []bool
	// EstimatedRows is the estimated output cardinality of the full join.
	EstimatedRows float64
	// EstimatedCost is the total estimated hash-join execution cost.
	EstimatedCost float64
	// Reordered is true when Order differs from the authored [0, 1, ..., N-1].
	Reordered bool
}

const (
	defaultUnknownRelationRows = 1000.0
	joinBuildWeight            = 1.5
	joinProbeWeight            = 1.0
	joinOutputWeight           = 1.0
	joinCostTieEpsilon         = 1e-9
	dpJoinOrderMaxRelations    = 10
)

type relColFilterGroup struct {
	col          string
	eqVal        string
	neqVal       string
	extraFilters []JoinFilterHint
	scalarRange
	inCount      int
	neqCount     int
	hasEq        bool
	eqKnown      bool
	hasIn        bool
	hasIsNull    bool
	hasIsNotNull bool
	hasStrict    bool
	neqKnown     bool
}

func parseRangeBound(raw string) (canon string, isNull, ok bool) {
	if raw == "" {
		return "", false, false
	}
	if isNullScalarJSON(raw) {
		return "", true, true
	}
	c, err := CanonicalScalarJSON(raw)
	return c, err == nil && c == "null", err == nil
}

func tightenFilterRange(r *scalarRange, op JoinFilterOp, lo, hi string) (isNull, ok bool) {
	if op == JoinFilterBetween {
		cLo, nLo, okLo := parseRangeBound(lo)
		cHi, nHi, okHi := parseRangeBound(hi)
		if nLo || nHi {
			return true, true
		}
		if !okLo || !okHi {
			return false, false
		}
		r.tightenLower(cLo, true)
		r.tightenUpper(cHi, true)
		return false, true
	}
	isUpper := op == JoinFilterLt || op == JoinFilterLte
	raw := lo
	if isUpper {
		raw = hi
	}
	c, nullVal, parsed := parseRangeBound(raw)
	if !parsed || nullVal {
		return nullVal, parsed
	}
	if isUpper {
		r.tightenUpper(c, op == JoinFilterLte)
	} else {
		r.tightenLower(c, op == JoinFilterGte)
	}
	return false, true
}

func likePrefixRange(literal string) (lo string, hasHi bool, hi string, ok bool) {
	canonLo, err := CanonicalStatisticString(literal)
	if err != nil {
		return "", false, "", false
	}
	if nextPref, more := nextLexicographicPrefix(literal); more {
		if ch, errHi := CanonicalStatisticString(nextPref); errHi == nil {
			return canonLo, true, ch, true
		}
	}
	return canonLo, false, "", true
}

// EstimateRelationCardinality estimates the surviving row count of rel after
// applying its local Filters, using ANALYZE HLL NDV / null fraction / min-max
// bounds when available, merging same-column equality/range/null predicates
// (detecting contradictions like `x > 10 AND x < 5` or `x IS NULL AND x = 5`),
// and applying exponential backoff across distinct columns to prevent
// cardinality collapse.
func EstimateRelationCardinality(rel JoinRelationInput) float64 {
	base := defaultUnknownRelationRows
	if rel.HasStats {
		base = float64(rel.Stats.RowCount)
		if base == 0 {
			return 0
		}
	}
	if len(rel.Filters) == 0 {
		return base
	}
	if len(rel.Filters) == 1 {
		sel, contradictory := estimateSingleFilterSelectivity(rel, rel.Filters[0], base)
		if contradictory {
			return 0
		}
		return clampEstimatedRows(base, sel)
	}

	var stackGroups [8]relColFilterGroup
	groups := stackGroups[:0]
	var otherSelsBuf [4]float64
	sels := otherSelsBuf[:0]

	for _, f := range rel.Filters {
		if f.Column == "" {
			sel, contradictory := estimateSingleFilterSelectivity(rel, f, base)
			if contradictory {
				return 0
			}
			sels = append(sels, sel)
			continue
		}
		var g *relColFilterGroup
		groups, g = findOrAddCol(groups,
			func(x *relColFilterGroup) bool { return x.col == f.Column },
			func() relColFilterGroup { return relColFilterGroup{col: f.Column} },
		)
		switch f.Op {
		case JoinFilterIsNull:
			g.hasIsNull = true
		case JoinFilterIsNotNull:
			g.hasIsNotNull = true
		case JoinFilterEq:
			g.hasStrict = true
			if val := firstNonEmpty(f.LowerJSON, f.UpperJSON); val != "" {
				if isNullScalarJSON(val) {
					return 0
				}
				c := canonicalScalarOrRaw(val)
				if g.eqKnown && !equalCanonicalScalars(g.eqVal, c) {
					return 0
				}
				g.eqKnown, g.eqVal = true, c
			}
			g.hasEq = true
		case JoinFilterIn:
			g.hasStrict = true
			if f.InCount <= 0 {
				return 0
			}
			if !g.hasIn || f.InCount < g.inCount {
				g.inCount = f.InCount
			}
			g.hasIn = true
		case JoinFilterLt, JoinFilterLte, JoinFilterGt, JoinFilterGte, JoinFilterBetween:
			g.hasStrict = true
			if isNull, ok := tightenFilterRange(&g.scalarRange, f.Op, f.LowerJSON, f.UpperJSON); isNull {
				return 0
			} else if !ok {
				g.extraFilters = append(g.extraFilters, f)
			}
		case JoinFilterNeq:
			g.hasStrict = true
			if val := firstNonEmpty(f.LowerJSON, f.UpperJSON); val != "" {
				if isNullScalarJSON(val) {
					return 0
				}
				if !g.neqKnown {
					g.neqKnown, g.neqVal = true, canonicalScalarOrRaw(val)
				}
			}
			g.neqCount++
		case JoinFilterLike:
			g.hasStrict = true
			if f.LowerJSON != "" && isNullScalarJSON(f.LowerJSON) {
				return 0
			}
			g.extraFilters = append(g.extraFilters, f)
		default:
			g.extraFilters = append(g.extraFilters, f)
		}
	}

	for i := range groups {
		g := &groups[i]
		// Contradiction: IS NULL combined with IS NOT NULL or any strict predicate.
		if g.hasIsNull && (g.hasIsNotNull || g.hasStrict) {
			return 0
		}
		if g.hasIsNull {
			sel, _ := estimateSingleFilterSelectivity(rel, JoinFilterHint{Column: g.col, Op: JoinFilterIsNull}, base)
			sels = append(sels, sel)
			continue
		}
		if empty, point := g.canonicalBounds(); empty {
			return 0
		} else if point {
			if g.eqKnown && !equalCanonicalScalars(g.eqVal, g.loVal) {
				return 0
			}
			g.hasEq, g.eqKnown, g.eqVal = true, true, g.loVal
			g.hasLo, g.hasHi = false, false
		}
		if g.eqKnown && (g.neqKnown && equalCanonicalScalars(g.eqVal, g.neqVal) || !g.contains(g.eqVal)) {
			return 0
		}

		// Emit at most one dominant selectivity per column (no double-counting subsumed bounds).
		var hint JoinFilterHint
		switch {
		case g.hasEq:
			hint = JoinFilterHint{Column: g.col, Op: JoinFilterEq, LowerJSON: g.eqVal}
		case g.hasIn:
			hint = JoinFilterHint{Column: g.col, Op: JoinFilterIn, InCount: g.inCount}
		case g.hasLo && g.hasHi:
			hint = JoinFilterHint{Column: g.col, Op: JoinFilterBetween, LowerJSON: g.loVal, UpperJSON: g.hiVal}
		case g.hasLo:
			op := JoinFilterGt
			if g.loInc {
				op = JoinFilterGte
			}
			hint = JoinFilterHint{Column: g.col, Op: op, LowerJSON: g.loVal}
		case g.hasHi:
			op := JoinFilterLt
			if g.hiInc {
				op = JoinFilterLte
			}
			hint = JoinFilterHint{Column: g.col, Op: op, UpperJSON: g.hiVal}
		case g.neqCount > 0:
			hint = JoinFilterHint{Column: g.col, Op: JoinFilterNeq, LowerJSON: g.neqVal}
		case g.hasIsNotNull && len(g.extraFilters) == 0:
			hint = JoinFilterHint{Column: g.col, Op: JoinFilterIsNotNull}
		}
		if hint.Column != "" {
			sel, contradictory := estimateSingleFilterSelectivity(rel, hint, base)
			if contradictory {
				return 0
			}
			sels = append(sels, sel)
		}
		for _, ef := range g.extraFilters {
			sel, contradictory := estimateSingleFilterSelectivity(rel, ef, base)
			if contradictory {
				return 0
			}
			sels = append(sels, sel)
		}
	}

	sel := CombineSelectivitiesBackoff(sels)
	if sel <= 0 {
		return 0
	}
	return clampSelectivity(base*sel, 1.0, base)
}

func estimateSingleFilterSelectivity(rel JoinRelationInput, f JoinFilterHint, baseRows float64) (float64, bool) {
	cs, hasCol := rel.Stats.Column(f.Column)
	nullFrac := 0.0
	if hasCol {
		nullFrac = cs.NullFraction()
	}
	nonNullFrac := max(0.0, 1.0-nullFrac)
	minFloor := 1.0 / math.Max(baseRows, 1.0)

	switch f.Op {
	case JoinFilterIsNull:
		if hasCol {
			if nullFrac == 0 {
				return minFloor, false
			}
			return clampSelectivity(nullFrac, minFloor, 1.0), false
		}
		return 0.05, false
	case JoinFilterIsNotNull:
		if hasCol {
			if nonNullFrac == 0 {
				return minFloor, false
			}
			return clampSelectivity(nonNullFrac, minFloor, 1.0), false
		}
		return 0.95, false
	case JoinFilterEq:
		if (f.LowerJSON != "" && isNullScalarJSON(f.LowerJSON)) || (f.UpperJSON != "" && isNullScalarJSON(f.UpperJSON)) {
			return 0, true
		}
		if hasCol && cs.DistinctEstimate > 0 {
			return clampSelectivity(nonNullFrac/float64(cs.DistinctEstimate), minFloor, 1.0), false
		}
		return 0.1, false
	case JoinFilterNeq:
		if (f.LowerJSON != "" && isNullScalarJSON(f.LowerJSON)) || (f.UpperJSON != "" && isNullScalarJSON(f.UpperJSON)) {
			return 0, true
		}
		if hasCol && cs.DistinctEstimate > 0 {
			eq := nonNullFrac / float64(cs.DistinctEstimate)
			return clampSelectivity(nonNullFrac-eq, minFloor, 1.0), false
		}
		return 0.9, false
	case JoinFilterIn:
		k := float64(f.InCount)
		if k <= 0 {
			return 0, true
		}
		if hasCol && cs.DistinctEstimate > 0 {
			return clampSelectivity(k*nonNullFrac/float64(cs.DistinctEstimate), minFloor, nonNullFrac), false
		}
		return clampSelectivity(0.1*k, 0.01, 0.9), false
	case JoinFilterLt, JoinFilterLte, JoinFilterGt, JoinFilterGte:
		isUpper := f.Op == JoinFilterLt || f.Op == JoinFilterLte
		bound := f.LowerJSON
		if isUpper {
			bound = f.UpperJSON
		}
		if bound != "" && isNullScalarJSON(bound) {
			return 0, true
		}
		if hasCol && cs.MinJSON != "" && cs.MaxJSON != "" && bound != "" {
			if frac, ok := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, bound); ok {
				if !isUpper {
					frac = 1.0 - frac
				}
				return clampSelectivity(nonNullFrac*frac, minFloor, nonNullFrac), false
			}
		}
		return 0.33, false
	case JoinFilterBetween:
		if (f.LowerJSON != "" && isNullScalarJSON(f.LowerJSON)) || (f.UpperJSON != "" && isNullScalarJSON(f.UpperJSON)) {
			return 0, true
		}
		if f.LowerJSON != "" && f.UpperJSON != "" {
			if cLo, errLo := CanonicalScalarJSON(f.LowerJSON); errLo == nil {
				if cHi, errHi := CanonicalScalarJSON(f.UpperJSON); errHi == nil {
					if cmp, errCmp := CompareCanonicalScalarJSON(cLo, cHi); errCmp == nil {
						if cmp > 0 {
							return 0, true
						}
						if cmp == 0 {
							if hasCol && cs.DistinctEstimate > 0 {
								return clampSelectivity(nonNullFrac/float64(cs.DistinctEstimate), minFloor, nonNullFrac), false
							}
							return 0.1, false
						}
					}
				}
			}
		}
		if hasCol && cs.MinJSON != "" && cs.MaxJSON != "" && f.LowerJSON != "" && f.UpperJSON != "" {
			lo, okLo := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, f.LowerJSON)
			hi, okHi := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, f.UpperJSON)
			if okLo && okHi {
				span := max(0.0, hi-lo)
				return clampSelectivity(nonNullFrac*span, minFloor, nonNullFrac), false
			}
		}
		return 0.25, false
	case JoinFilterLike:
		pat := f.LowerJSON
		if pat == "" {
			pat = f.UpperJSON
		}
		if pat == "" {
			return clampSelectivity(0.15*nonNullFrac, minFloor, nonNullFrac), false
		}
		if isNullScalarJSON(pat) {
			return 0, true
		}
		kind, lit, litRunes := classifyLikePattern(rawLikePattern(pat))
		switch kind {
		case likePatternMatchAll:
			return clampSelectivity(nonNullFrac, minFloor, 1.0), false
		case likePatternExact:
			if hasCol && cs.DistinctEstimate > 0 {
				return clampSelectivity(nonNullFrac/float64(cs.DistinctEstimate), minFloor, nonNullFrac), false
			}
			return 0.1, false
		case likePatternPrefix:
			if hasCol && cs.MinJSON != "" && cs.MaxJSON != "" {
				if canonLo, hasHi, canonHi, ok := likePrefixRange(lit); ok {
					lo, okLo := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, canonLo)
					hi, okHi := 1.0, true
					if hasHi {
						hi, okHi = interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, canonHi)
					}
					if okLo && okHi {
						return clampSelectivity(nonNullFrac*max(0.0, hi-lo), minFloor, nonNullFrac), false
					}
				}
			}
			return clampSelectivity(nonNullFrac*unknownLikeSelectivity(kind, litRunes).Value, minFloor, nonNullFrac), false
		default:
			return clampSelectivity(nonNullFrac*unknownLikeSelectivity(kind, litRunes).Value, minFloor, nonNullFrac), false
		}
	default:
		return 0.5, false
	}
}

func clampSelectivity(v, lo, hi float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return lo
	}
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// interpolateRangeFraction linearly interpolates val within [minJSON, maxJSON]
func isJSONNumericStart(s string) bool {
	return len(s) > 0 && (s[0] == '-' || (s[0] >= '0' && s[0] <= '9'))
}

// for numeric or ISO-date/string scalars, returning a fraction in [0, 1].
func interpolateRangeFraction(minJSON, maxJSON, valJSON string) (float64, bool) {
	if isJSONNumericStart(minJSON) && isJSONNumericStart(maxJSON) && isJSONNumericStart(valJSON) {
		if minF, err1 := strconv.ParseFloat(minJSON, 64); err1 == nil {
			maxF, err2 := strconv.ParseFloat(maxJSON, 64)
			valF, err3 := strconv.ParseFloat(valJSON, 64)
			if err2 == nil && err3 == nil && !math.IsNaN(minF) && !math.IsNaN(maxF) && !math.IsNaN(valF) {
				if maxF <= minF {
					if valF < minF {
						return 0, true
					}
					return 1, true
				}
				return clampSelectivity((valF-minF)/(maxF-minF), 0, 1), true
			}
		}
	}
	// JSON strings (e.g. ISO dates '1995-03-15'): map common prefix + next 8 bytes.
	if len(minJSON) >= 2 && minJSON[0] == '"' && len(maxJSON) >= 2 && maxJSON[0] == '"' &&
		len(valJSON) >= 2 && valJSON[0] == '"' {
		a := strings.Trim(minJSON, `"`)
		b := strings.Trim(maxJSON, `"`)
		v := strings.Trim(valJSON, `"`)
		if a >= b {
			if v < a {
				return 0, true
			}
			return 1, true
		}
		if v <= a {
			return 0, true
		}
		if v >= b {
			return 1, true
		}
		fa := stringToOrderFloat(a)
		fb := stringToOrderFloat(b)
		fv := stringToOrderFloat(v)
		if fb > fa {
			return clampSelectivity((fv-fa)/(fb-fa), 0, 1), true
		}
	}
	return 0, false
}

func stringToOrderFloat(s string) float64 {
	var acc float64
	scale := 1.0
	limit := len(s)
	if limit > 12 {
		limit = 12
	}
	for i := 0; i < limit; i++ {
		scale /= 256.0
		acc += float64(s[i]) * scale
	}
	return acc
}

// EstimateJoinCardinality estimates the output cardinality of joining a left
// intermediate (with leftRows rows) and a right relation (with rightRows rows)
// across the given equijoin edges, using HLL NDV and null fractions when
// available.
func hllJoinSideStats(stats JoinTableStats, hasStats bool, colName string, rows float64) (ndv, nf float64) {
	if col, ok := stats.Column(colName); ok && col.DistinctEstimate > 0 {
		ndv, nf = float64(col.DistinctEstimate), col.NullFraction()
	} else {
		ndv = max(1.0, rows)
	}
	if hasStats && stats.RowCount > 0 && ndv > rows {
		ndv = max(1.0, rows)
	}
	return ndv, nf
}

func EstimateJoinCardinality(
	leftRows, rightRows float64,
	relations []JoinRelationInput,
	edges []JoinEdgeInput,
) float64 {
	if leftRows <= 0 || rightRows <= 0 {
		return 0
	}
	if len(edges) == 0 {
		return leftRows * rightRows
	}
	var edgeSelsBuf [8]float64
	edgeSels := edgeSelsBuf[:0]
	for _, e := range edges {
		lRel, rRel := relations[e.Left], relations[e.Right]
		ndvL, nfL := hllJoinSideStats(lRel.Stats, lRel.HasStats, e.LeftCol, leftRows)
		ndvR, nfR := hllJoinSideStats(rRel.Stats, rRel.HasStats, e.RightCol, rightRows)
		edgeSel := (1.0 - nfL) * (1.0 - nfR) / max(1.0, max(ndvL, ndvR))
		edgeSels = append(edgeSels, clampSelectivity(edgeSel, 1.0/max(leftRows*rightRows, 1.0), 1.0))
	}
	sel := CombineSelectivitiesBackoff(edgeSels)
	return max(1.0, leftRows*rightRows*sel)
}

// PlanInnerJoinOrder computes a cost-based left-deep join order and per-stage
// build-side selection for an N-way inner equijoin graph.
//
// For N <= 10 it runs exact DPsubset over connected subgraphs (avoiding cross
// products whenever an equijoin edge connects the next relation). For N > 10 it
// falls back to a greedy cheapest-next-connected-relation heuristic. Ties break
// deterministically in favor of the authored relation order.
func PlanInnerJoinOrder(input JoinOrderInput) JoinOrderPlan {
	n := len(input.Relations)
	if n == 0 {
		return JoinOrderPlan{}
	}
	if n == 1 {
		rows := EstimateRelationCardinality(input.Relations[0])
		return JoinOrderPlan{
			Order:         []int{0},
			EstimatedRows: rows,
		}
	}

	var relRowsBuf [dpJoinOrderMaxRelations]float64
	var relRows []float64
	if n <= dpJoinOrderMaxRelations {
		relRows = relRowsBuf[:n]
	} else {
		relRows = make([]float64, n)
	}
	for i := 0; i < n; i++ {
		relRows[i] = EstimateRelationCardinality(input.Relations[i])
	}

	if n <= dpJoinOrderMaxRelations {
		return planInnerJoinOrderDP(input, relRows)
	}
	return planInnerJoinOrderGreedy(input, relRows)
}

func planInnerJoinOrderDP(input JoinOrderInput, relRows []float64) JoinOrderPlan {
	n := len(input.Relations)
	states := 1 << n

	// Precompute adjacency bitmasks and per-relation incident edge indices so
	// the DP inner loop checks only edges touching `next` (O(deg) vs O(E)).
	var adj [dpJoinOrderMaxRelations]uint32
	var deg [dpJoinOrderMaxRelations]int
	for i := range input.Edges {
		e := input.Edges[i]
		if e.Left >= 0 && e.Left < n && e.Right >= 0 && e.Right < n && e.Left != e.Right {
			adj[e.Left] |= 1 << uint(e.Right)
			adj[e.Right] |= 1 << uint(e.Left)
			deg[e.Left]++
			deg[e.Right]++
		}
	}
	var incOff [dpJoinOrderMaxRelations + 1]int
	for i := 0; i < n; i++ {
		incOff[i+1] = incOff[i] + deg[i]
	}
	var incEdgesBuf [64]JoinEdgeInput
	var incEdges []JoinEdgeInput
	if incOff[n] <= len(incEdgesBuf) {
		incEdges = incEdgesBuf[:incOff[n]]
	} else {
		incEdges = make([]JoinEdgeInput, incOff[n])
	}
	var writePos [dpJoinOrderMaxRelations]int
	copy(writePos[:n], incOff[:n])
	for i := range input.Edges {
		e := input.Edges[i]
		if e.Left >= 0 && e.Left < n && e.Right >= 0 && e.Right < n && e.Left != e.Right {
			incEdges[writePos[e.Left]] = e
			writePos[e.Left]++
			incEdges[writePos[e.Right]] = e
			writePos[e.Right]++
		}
	}

	type dpState struct {
		cost       float64
		rows       float64
		last       int8
		buildRight bool
		valid      bool
	}
	var dpBuf [1 << dpJoinOrderMaxRelations]dpState
	dp := dpBuf[:states]
	for i := 0; i < n; i++ {
		dp[1<<i] = dpState{
			cost:  0,
			rows:  relRows[i],
			last:  int8(i),
			valid: true,
		}
	}

	var stepEdgesBuf [16]JoinEdgeInput
	stepEdges := stepEdgesBuf[:0]
	full := states - 1

	// Every extension nextMask = mask | (1<<next) satisfies nextMask > mask, so
	// a single strictly ascending pass processes every subset before its
	// supersets while preserving exact tie-breaking order across predecessors.
	for mask := 1; mask < full; mask++ {
		if !dp[mask].valid {
			continue
		}
		cur := dp[mask]
		var maskAdj uint32
		for u := uint(mask); u != 0; u &= u - 1 {
			maskAdj |= adj[bits.TrailingZeros(u)]
		}
		connectedRem := maskAdj &^ uint32(mask)

		for next := 0; next < n; next++ {
			bit := uint32(1) << uint(next)
			if uint32(mask)&bit != 0 {
				continue
			}
			// Avoid cross products whenever any connected extension exists.
			if connectedRem != 0 && connectedRem&bit == 0 {
				continue
			}
			stepEdges = stepEdges[:0]
			if connectedRem&bit != 0 {
				for _, e := range incEdges[incOff[next]:incOff[next+1]] {
					other := e.Left
					if other == next {
						other = e.Right
					}
					if uint32(mask)&(1<<uint(other)) != 0 {
						stepEdges = append(stepEdges, e)
					}
				}
			}
			rRows := relRows[next]
			outRows := EstimateJoinCardinality(cur.rows, rRows, input.Relations, stepEdges)
			buildRight, stepCost := hashStepCost(cur.rows, rRows, outRows)
			if len(stepEdges) == 0 {
				stepCost += 1e6
			}
			totalCost := cur.cost + stepCost

			nextMask := mask | int(bit)
			prev := dp[nextMask]
			if !prev.valid || totalCost < prev.cost*(1.0-joinCostTieEpsilon) ||
				(math.Abs(totalCost-prev.cost) <= math.Max(1.0, prev.cost)*joinCostTieEpsilon &&
					next > int(prev.last)) {
				dp[nextMask] = dpState{
					cost:       totalCost,
					rows:       outRows,
					last:       int8(next),
					buildRight: buildRight,
					valid:      true,
				}
			}
		}
	}

	order := make([]int, n)
	buildRight := make([]bool, n-1)
	mask := full
	for pos := n - 1; pos >= 0; pos-- {
		st := dp[mask]
		order[pos] = int(st.last)
		if pos > 0 {
			buildRight[pos-1] = st.buildRight
		}
		mask &^= 1 << uint(st.last)
	}

	return JoinOrderPlan{
		Order:         order,
		BuildRight:    buildRight,
		EstimatedRows: dp[full].rows,
		EstimatedCost: dp[full].cost,
		Reordered:     isReordered(order),
	}
}

func planInnerJoinOrderGreedy(input JoinOrderInput, relRows []float64) JoinOrderPlan {
	n := len(input.Relations)
	used := make([]bool, n)
	order := make([]int, 0, n)
	buildRight := make([]bool, 0, n-1)

	// Start with the smallest relation (ties break to lowest index).
	first := 0
	for i := 1; i < n; i++ {
		if relRows[i] < relRows[first]*(1.0-joinCostTieEpsilon) {
			first = i
		}
	}
	used[first] = true
	order = append(order, first)
	curRows := relRows[first]
	totalCost := 0.0

	var stepEdges []JoinEdgeInput
	for len(order) < n {
		bestIdx := -1
		bestCost := math.Inf(1)
		bestRows := 0.0
		bestBuildRight := true
		bestConnected := false

		for cand := 0; cand < n; cand++ {
			if used[cand] {
				continue
			}
			stepEdges = stepEdges[:0]
			for i := range input.Edges {
				e := input.Edges[i]
				if (e.Right == cand && used[e.Left]) || (e.Left == cand && used[e.Right]) {
					stepEdges = append(stepEdges, e)
				}
			}
			connected := len(stepEdges) > 0
			if bestConnected && !connected {
				continue
			}
			rRows := relRows[cand]
			outRows := EstimateJoinCardinality(curRows, rRows, input.Relations, stepEdges)
			br, cost := hashStepCost(curRows, rRows, outRows)
			if bestIdx < 0 || (connected && !bestConnected) ||
				cost < bestCost*(1.0-joinCostTieEpsilon) {
				bestIdx = cand
				bestCost = cost
				bestRows = outRows
				bestBuildRight = br
				bestConnected = connected
			}
		}
		used[bestIdx] = true
		order = append(order, bestIdx)
		buildRight = append(buildRight, bestBuildRight)
		curRows = bestRows
		totalCost += bestCost
	}

	return JoinOrderPlan{
		Order:         order,
		BuildRight:    buildRight,
		EstimatedRows: curRows,
		EstimatedCost: totalCost,
		Reordered:     isReordered(order),
	}
}

func hashStepCost(curRows, rRows, outRows float64) (buildRight bool, cost float64) {
	buildRight = rRows <= curRows
	smallSide, largeSide := curRows, rRows
	if buildRight {
		smallSide, largeSide = rRows, curRows
	}
	return buildRight, joinBuildWeight*smallSide + joinProbeWeight*largeSide + joinOutputWeight*outRows
}

func isReordered(order []int) bool {
	for i, v := range order {
		if v != i {
			return true
		}
	}
	return false
}
