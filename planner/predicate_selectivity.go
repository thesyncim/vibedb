package planner

import (
	"math"
	"slices"
)

func lookupTableStatCol(ts TableStatistic, name string) (ColumnStatistic, bool) {
	if cs, ok := ts.Column(name); ok {
		return cs, true
	}
	if name != "" {
		if name[0] != '/' {
			if cs, ok := ts.Column("/" + name); ok {
				return cs, true
			}
		} else if len(name) > 1 {
			if cs, ok := ts.Column(name[1:]); ok {
				return cs, true
			}
		}
	}
	return ColumnStatistic{}, false
}

func (n *RelNode) columnStat(col ColumnID) (ColumnStatistic, bool) {
	for cur := n; cur != nil; {
		if cur.HasTableStats {
			if name, ok := cur.ColNames[col]; ok {
				if cs, exists := lookupTableStatCol(cur.TableStats, name); exists {
					return cs, true
				}
			}
		}
		switch cur.Op {
		case OpLogicalFilter, OpLogicalSort, OpLogicalLimit, OpLogicalTopN, OpLogicalDistinct:
			if len(cur.Children) == 1 {
				cur = cur.Children[0]
				continue
			}
		case OpLogicalProject:
			if len(cur.Children) == 1 {
				mapped := false
				for _, item := range cur.Projections {
					if item.OutputCol == col && item.IsPassThrough {
						col = item.InputCol
						mapped = true
						break
					}
				}
				if mapped {
					cur = cur.Children[0]
					continue
				}
			}
		}
		break
	}
	return ColumnStatistic{}, false
}

type predRange struct {
	scalarRange
	col ColumnID
}

func findPredRange(ranges []predRange, col ColumnID) ([]predRange, *predRange) {
	for i := range ranges {
		if ranges[i].col == col {
			return ranges, &ranges[i]
		}
	}
	ranges = append(ranges, predRange{col: col})
	return ranges, &ranges[len(ranges)-1]
}

func clampPredSel(v, hi float64) float64 { return clampSelectivity(v, 1e-6, hi) }

func (n *RelNode) estimateConjunctSelectivity(conjuncts []Pred, eq *EquivClasses, notNull *ColSet) float64 {
	if len(conjuncts) == 0 {
		return 1.0
	}
	priorNotNull := *notNull
	if n != nil {
		priorNotNull = priorNotNull.Union(n.Props.NotNullCols)
	}

	// Fold in positive filter context to catch contradictions (e.g. x > 10 AND x < 5,
	// x = 5 AND x != 5, x IS NULL AND x = 5) and normalize NOT/IN/OR.
	var folded *Pred
	if len(conjuncts) == 1 {
		folded = conjuncts[0].FoldForFilter()
	} else {
		folded = CombineConjuncts(conjuncts).FoldForFilter()
	}
	if folded == nil || folded.Kind == PredTrue {
		return 1.0
	}
	if folded.Kind == PredFalse {
		return 0
	}
	var flatBuf [16]Pred
	flat := AppendConjuncts(flatBuf[:0], folded)
	for i := range flat {
		flat[i].extractEquivalences(eq, notNull)
	}
	if eq.Contradictory() {
		return 0
	}

	// Merge paired same-column range bounds (e.g. x >= lo AND x <= hi) into one
	// range selectivity factor rather than treating bounds independently.
	var rangesBuf [8]predRange
	ranges := rangesBuf[:0]

	var selsBuf [8]float64
	sels := selsBuf[:0]
	for i := range flat {
		c := &flat[i]
		switch c.Kind {
		case PredTrue:
			continue
		case PredFalse:
			return 0
		case PredLt, PredLte, PredGt, PredGte:
			if isNullScalarJSON(c.ValueJSON) {
				return 0
			}
			if c.ValueJSON == "" {
				sels = append(sels, 0.33)
			} else {
				var r *predRange
				ranges, r = findPredRange(ranges, c.Col)
				r.addComparison(c)
			}
		default:
			s := n.estimatePredicateSelectivity(c, priorNotNull)
			if s <= 0 {
				return 0
			}
			sels = append(sels, s)
		}
	}

	for i := range ranges {
		r := &ranges[i]
		if r.empty() {
			return 0
		}
		cs, hasCol := n.columnStat(r.col)
		est := r.estimate(cs, hasCol)
		if est.Value <= 0 {
			return 0
		}
		sels = append(sels, clampSelectivity(est.Value, 1e-6, 1.0))
	}

	return CombineSelectivitiesBackoff(sels)
}

func nonNullFrac(cs ColumnStatistic) float64 {
	return max(0, 1-cs.NullFraction())
}

func (n *RelNode) estimatePredicateSelectivity(c *Pred, priorNotNull ColSet) float64 {
	if c == nil || c.Kind == PredTrue {
		return 1.0
	}
	switch c.Kind {
	case PredFalse:
		return 0
	case PredAnd:
		eq := NewEquivClasses()
		nn := priorNotNull.Clone()
		return n.estimateConjunctSelectivity(c.Kids, eq, &nn)
	case PredOr:
		if len(c.Kids) == 0 {
			return 0
		}
		missProb := 1.0
		for i := range c.Kids {
			sk := n.estimatePredicateSelectivity(&c.Kids[i], priorNotNull)
			if sk >= 1.0 {
				return 1.0
			}
			if sk > 0 {
				missProb *= 1.0 - sk
			}
		}
		return clampSelectivity(1.0-missProb, 0, 1.0)
	case PredNot:
		if len(c.Kids) != 1 {
			return 0.5
		}
		inner := &c.Kids[0]
		if inner.Kind == PredIsNull {
			return n.estimatePredicateSelectivity(ColIsNotNull(inner.Col), priorNotNull)
		}
		if inner.Kind == PredIsNotNull {
			return n.estimatePredicateSelectivity(ColIsNull(inner.Col), priorNotNull)
		}
		innerSel := n.estimatePredicateSelectivity(inner, priorNotNull)
		used := inner.UsedCols()
		if used.Len() == 1 {
			if col, ok := used.First(); ok && inner.RejectsNulls(NewColSet(col)) {
				nonNull := 1.0
				if !priorNotNull.Contains(col) {
					if cs, hasCol := n.columnStat(col); hasCol {
						nonNull = nonNullFrac(cs)
					}
				}
				return clampSelectivity(max(0, nonNull-innerSel), 0, nonNull)
			}
		}
		return clampSelectivity(1.0-innerSel, 0, 1.0)
	case PredEq, PredNeq, PredLike, PredLt, PredLte, PredGt, PredGte:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		cs, hasCol := n.columnStat(c.Col)
		switch c.Kind {
		case PredEq:
			s := 0.1
			if hasCol {
				if c.ValueJSON == "" {
					s = nonNullFrac(cs) / max(1, cs.Distinct().Value)
				} else {
					s = cs.EqualitySelectivity(c.ValueJSON)
				}
			}
			return clampPredSel(s, 1.0)
		case PredNeq:
			if !hasCol {
				return 0.9
			}
			nn := nonNullFrac(cs)
			eqSel := nn / max(1, cs.Distinct().Value)
			if c.ValueJSON != "" {
				eqSel = cs.EqualitySelectivity(c.ValueJSON)
			}
			return clampPredSel(max(0, nn-eqSel), nn)
		case PredLike:
			if hasCol {
				if c.ValueJSON == "" {
					nn := nonNullFrac(cs)
					return clampPredSel(0.15*nn, nn)
				}
				return clampPredSel(cs.LikeSelectivityEstimate(c.ValueJSON).Value, 1.0)
			}
			if c.ValueJSON == "" {
				return 0.15
			}
			kind, _, litRunes := classifyLikePattern(rawLikePattern(c.ValueJSON))
			return clampPredSel(unknownLikeSelectivity(kind, litRunes).Value, 1.0)
		default:
			var bounds scalarRange
			if c.ValueJSON != "" {
				bounds.addComparison(c)
			}
			return clampPredSel(bounds.estimate(cs, hasCol).Value, 1.0)
		}
	case PredIn:
		nonNull := canonicalizeNonNullScalars(c.ValuesJSON)
		if len(nonNull) == 0 {
			return 0
		}
		s := min(0.9, 0.1*float64(len(nonNull)))
		if cs, exists := n.columnStat(c.Col); exists {
			sum := 0.0
			for _, v := range nonNull {
				sum += cs.EqualitySelectivity(v)
			}
			s = min(nonNullFrac(cs), sum)
		}
		return clampPredSel(s, 1.0)
	case PredIsNull:
		if priorNotNull.Contains(c.Col) {
			return 0
		}
		if cs, exists := n.columnStat(c.Col); exists {
			return clampPredSel(cs.NullFraction(), 1.0)
		}
		return 0.05
	case PredIsNotNull:
		if priorNotNull.Contains(c.Col) {
			return 1.0
		}
		if cs, exists := n.columnStat(c.Col); exists {
			nn := nonNullFrac(cs)
			if nn <= 0 {
				return 0
			}
			return clampPredSel(nn, 1.0)
		}
		return 0.95
	default:
		return 0.5
	}
}

// CombineSelectivitiesBackoff combines independent/partially-correlated
// predicate selectivities using exponential backoff (s_1 * s_2^(1/2) * s_3^(1/4)...)
// sorted from most selective to least selective to prevent cardinality collapse.
func CombineSelectivitiesBackoff(selectivities []float64) float64 {
	if len(selectivities) == 0 {
		return 1.0
	}
	if len(selectivities) == 1 {
		s := selectivities[0]
		if s <= 0 {
			return 0
		}
		if s >= 1 {
			return 1.0
		}
		return s
	}
	var stackBuf [8]float64
	var sorted []float64
	if len(selectivities) <= len(stackBuf) {
		sorted = stackBuf[:len(selectivities)]
		copy(sorted, selectivities)
	} else {
		sorted = slices.Clone(selectivities)
	}
	slices.Sort(sorted)
	combined := 1.0
	exp := 1.0
	for _, s := range sorted {
		if s <= 0 {
			return 0
		}
		if s >= 1 {
			continue
		}
		combined *= powApprox(s, exp)
		exp *= 0.5
	}
	return combined
}

func powApprox(base, exp float64) float64 {
	if exp == 1.0 {
		return base
	}
	if exp <= 0 {
		return 1.0
	}
	if base <= 0 {
		return 0
	}
	// Fast exact powers for 0.5, 0.25, 0.125 using hardware math.Sqrt.
	res := base
	for e := exp; e < 1.0; e *= 2.0 {
		res = math.Sqrt(res)
	}
	return res
}
