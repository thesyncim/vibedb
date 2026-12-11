package planner

import (
	"math"
	"math/bits"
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
	lo, hi := 0, len(t.Columns)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if t.Columns[mid].Name < name {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(t.Columns) && t.Columns[lo].Name == name {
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

// EstimateRelationCardinality estimates the surviving row count of rel after
// applying its local Filters, using ANALYZE HLL NDV / null fraction / min-max
// bounds when available, merging paired same-column range bounds, and applying
// exponential backoff across distinct columns to prevent cardinality collapse.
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
		est := base * estimateFilterSelectivity(rel, rel.Filters[0], base)
		if est < 1.0 {
			est = 1.0
		}
		if est > base {
			est = base
		}
		return est
	}
	// Merge paired lower+upper range bounds on the same column into a single
	// BETWEEN interval, then combine distinct-column selectivities via
	// exponential backoff (s1 * s2^(1/2) * s3^(1/4)...).
	used := make([]bool, len(rel.Filters))
	sels := make([]float64, 0, len(rel.Filters))
	for i := range rel.Filters {
		if used[i] {
			continue
		}
		f := rel.Filters[i]
		if f.Op == JoinFilterGt || f.Op == JoinFilterGte {
			// Look for matching upper bound on the same column.
			for j := i + 1; j < len(rel.Filters); j++ {
				if used[j] || rel.Filters[j].Column != f.Column {
					continue
				}
				if rel.Filters[j].Op == JoinFilterLt || rel.Filters[j].Op == JoinFilterLte {
					used[j] = true
					merged := JoinFilterHint{
						Column:    f.Column,
						Op:        JoinFilterBetween,
						LowerJSON: f.LowerJSON,
						UpperJSON: rel.Filters[j].UpperJSON,
					}
					sels = append(sels, estimateFilterSelectivity(rel, merged, base))
					used[i] = true
					break
				}
			}
			if used[i] {
				continue
			}
		} else if f.Op == JoinFilterLt || f.Op == JoinFilterLte {
			for j := i + 1; j < len(rel.Filters); j++ {
				if used[j] || rel.Filters[j].Column != f.Column {
					continue
				}
				if rel.Filters[j].Op == JoinFilterGt || rel.Filters[j].Op == JoinFilterGte {
					used[j] = true
					merged := JoinFilterHint{
						Column:    f.Column,
						Op:        JoinFilterBetween,
						LowerJSON: rel.Filters[j].LowerJSON,
						UpperJSON: f.UpperJSON,
					}
					sels = append(sels, estimateFilterSelectivity(rel, merged, base))
					used[i] = true
					break
				}
			}
			if used[i] {
				continue
			}
		}
		used[i] = true
		sels = append(sels, estimateFilterSelectivity(rel, f, base))
	}
	sel := CombineSelectivitiesBackoff(sels)
	est := base * sel
	if est < 1.0 {
		est = 1.0
	}
	if est > base {
		est = base
	}
	return est
}

func estimateFilterSelectivity(rel JoinRelationInput, f JoinFilterHint, baseRows float64) float64 {
	cs, hasCol := rel.Stats.Column(f.Column)
	nullFrac := 0.0
	if hasCol {
		nullFrac = cs.NullFraction()
	}
	nonNullFrac := 1.0 - nullFrac
	if nonNullFrac < 0 {
		nonNullFrac = 0
	}

	switch f.Op {
	case JoinFilterIsNull:
		if hasCol {
			return clampSelectivity(nullFrac, 0.001, 1.0)
		}
		return 0.05
	case JoinFilterIsNotNull:
		if hasCol {
			return clampSelectivity(nonNullFrac, 0.001, 1.0)
		}
		return 0.95
	case JoinFilterEq:
		if hasCol && cs.DistinctEstimate > 0 {
			return clampSelectivity(nonNullFrac/float64(cs.DistinctEstimate), 1.0/math.Max(baseRows, 1.0), 1.0)
		}
		return 0.1
	case JoinFilterNeq:
		if hasCol && cs.DistinctEstimate > 0 {
			eq := nonNullFrac / float64(cs.DistinctEstimate)
			return clampSelectivity(nonNullFrac-eq, 0.01, 1.0)
		}
		return 0.9
	case JoinFilterIn:
		k := float64(f.InCount)
		if k <= 0 {
			return 0.001
		}
		if hasCol && cs.DistinctEstimate > 0 {
			return clampSelectivity(k*nonNullFrac/float64(cs.DistinctEstimate), 1.0/math.Max(baseRows, 1.0), nonNullFrac)
		}
		return clampSelectivity(0.1*k, 0.01, 0.9)
	case JoinFilterLt, JoinFilterLte:
		if hasCol && cs.MinJSON != "" && cs.MaxJSON != "" && f.UpperJSON != "" {
			if frac, ok := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, f.UpperJSON); ok {
				return clampSelectivity(nonNullFrac*frac, 0.01, nonNullFrac)
			}
		}
		return 0.33
	case JoinFilterGt, JoinFilterGte:
		if hasCol && cs.MinJSON != "" && cs.MaxJSON != "" && f.LowerJSON != "" {
			if frac, ok := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, f.LowerJSON); ok {
				return clampSelectivity(nonNullFrac*(1.0-frac), 0.01, nonNullFrac)
			}
		}
		return 0.33
	case JoinFilterBetween:
		if hasCol && cs.MinJSON != "" && cs.MaxJSON != "" && f.LowerJSON != "" && f.UpperJSON != "" {
			lo, okLo := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, f.LowerJSON)
			hi, okHi := interpolateRangeFraction(cs.MinJSON, cs.MaxJSON, f.UpperJSON)
			if okLo && okHi {
				span := hi - lo
				if span < 0 {
					span = 0
				}
				return clampSelectivity(nonNullFrac*span, 0.01, nonNullFrac)
			}
		}
		return 0.25
	default:
		return 0.5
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
// for numeric or ISO-date/string scalars, returning a fraction in [0, 1].
func interpolateRangeFraction(minJSON, maxJSON, valJSON string) (float64, bool) {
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
	sel := 1.0
	for i := range edges {
		e := edges[i]
		lRel := relations[e.Left]
		rRel := relations[e.Right]
		lCol, hasL := lRel.Stats.Column(e.LeftCol)
		rCol, hasR := rRel.Stats.Column(e.RightCol)

		var ndvL, ndvR float64
		var nfL, nfR float64
		if hasL && lCol.DistinctEstimate > 0 {
			ndvL = float64(lCol.DistinctEstimate)
			nfL = lCol.NullFraction()
		} else {
			ndvL = math.Max(1.0, leftRows)
		}
		if hasR && rCol.DistinctEstimate > 0 {
			ndvR = float64(rCol.DistinctEstimate)
			nfR = rCol.NullFraction()
		} else {
			ndvR = math.Max(1.0, rightRows)
		}

		// Scale base NDV down if local filters reduced the relation below its base NDV.
		if lRel.HasStats && lRel.Stats.RowCount > 0 && ndvL > leftRows {
			ndvL = math.Max(1.0, leftRows)
		}
		if rRel.HasStats && rRel.Stats.RowCount > 0 && ndvR > rightRows {
			ndvR = math.Max(1.0, rightRows)
		}

		denom := math.Max(ndvL, ndvR)
		if denom < 1.0 {
			denom = 1.0
		}
		edgeSel := (1.0 - nfL) * (1.0 - nfR) / denom
		sel *= clampSelectivity(edgeSel, 1.0/math.Max(leftRows*rightRows, 1.0), 1.0)
	}
	est := leftRows * rightRows * sel
	if est < 1.0 {
		est = 1.0
	}
	return est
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

	relRows := make([]float64, n)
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

	// Precompute adjacency bitmask for O(1) connectivity tests.
	adj := make([]uint32, n)
	for i := range input.Edges {
		e := input.Edges[i]
		if e.Left >= 0 && e.Left < n && e.Right >= 0 && e.Right < n && e.Left != e.Right {
			adj[e.Left] |= 1 << uint(e.Right)
			adj[e.Right] |= 1 << uint(e.Left)
		}
	}

	type dpState struct {
		cost       float64
		rows       float64
		last       int8
		buildRight bool
		valid      bool
	}
	dp := make([]dpState, states)
	for i := 0; i < n; i++ {
		dp[1<<i] = dpState{
			cost:  0,
			rows:  relRows[i],
			last:  int8(i),
			valid: true,
		}
	}

	var stepEdges []JoinEdgeInput
	// Process subsets in increasing popcount order.
	for size := 1; size < n; size++ {
		for mask := 1; mask < states; mask++ {
			if bits.OnesCount(uint(mask)) != size || !dp[mask].valid {
				continue
			}
			cur := dp[mask]
			// Check if any remaining node is connected to mask.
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
				for i := range input.Edges {
					e := input.Edges[i]
					if (e.Right == next && (uint32(mask)&(1<<uint(e.Left))) != 0) ||
						(e.Left == next && (uint32(mask)&(1<<uint(e.Right))) != 0) {
						stepEdges = append(stepEdges, e)
					}
				}
				rRows := relRows[next]
				outRows := EstimateJoinCardinality(cur.rows, rRows, input.Relations, stepEdges)
				buildRight := rRows <= cur.rows
				smallSide, largeSide := cur.rows, rRows
				if buildRight {
					smallSide, largeSide = rRows, cur.rows
				}
				// Slight penalty for cross products so connected plans always win.
				crossPenalty := 0.0
				if len(stepEdges) == 0 {
					crossPenalty = 1e6
				}
				stepCost := joinBuildWeight*smallSide + joinProbeWeight*largeSide + joinOutputWeight*outRows + crossPenalty
				totalCost := cur.cost + stepCost

				nextMask := mask | int(bit)
				prev := dp[nextMask]
				if !prev.valid || totalCost < prev.cost*(1.0-joinCostTieEpsilon) ||
					(math.Abs(totalCost-prev.cost) <= math.Max(1.0, prev.cost)*joinCostTieEpsilon &&
						next > int(prev.last)) {
					// Note on tie-breaking: when two left-deep paths reach the same
					// nextMask with equal cost, preferring the larger `last` preserves
					// the authored [0, 1, ..., N-1] order (where the last element is N-1).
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
	}

	full := states - 1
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
			br := rRows <= curRows
			smallSide, largeSide := curRows, rRows
			if br {
				smallSide, largeSide = rRows, curRows
			}
			cost := joinBuildWeight*smallSide + joinProbeWeight*largeSide + joinOutputWeight*outRows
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

func isReordered(order []int) bool {
	for i, v := range order {
		if v != i {
			return true
		}
	}
	return false
}
