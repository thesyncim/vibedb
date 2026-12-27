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

func resolveRelColStat(node *RelNode, col ColumnID) (ColumnStatistic, bool) {
	for cur := node; cur != nil; {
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

func estimatePredListSelectivity(child *RelNode, conjuncts []*Pred, eq *EquivClasses, notNull *ColSet) float64 {
	if len(conjuncts) == 0 {
		return 1.0
	}
	priorNotNull := *notNull
	if child != nil {
		priorNotNull = priorNotNull.Union(child.Props.NotNullCols)
	}

	// Fold in positive filter context to catch contradictions (e.g. x > 10 AND x < 5,
	// x = 5 AND x != 5, x IS NULL AND x = 5) and normalize NOT/IN/OR.
	var folded *Pred
	if len(conjuncts) == 1 {
		folded = FoldPredicateForFilter(conjuncts[0])
	} else {
		folded = FoldPredicateForFilter(CombineConjuncts(conjuncts))
	}
	if folded == nil || folded.Kind == PredTrue {
		return 1.0
	}
	if folded.Kind == PredFalse {
		return 0
	}
	var flatBuf [16]*Pred
	flat := AppendConjuncts(flatBuf[:0], folded)
	for _, c := range flat {
		extractEquivalencesFromPred(c, eq, notNull)
	}
	if eq.Contradictory() {
		return 0
	}

	// Merge paired same-column range bounds (e.g. x >= lo AND x <= hi) into one
	// range selectivity factor rather than treating bounds independently.
	type predRange struct {
		col   ColumnID
		hasLo bool
		loVal string
		loInc bool
		hasHi bool
		hiVal string
		hiInc bool
	}
	var rangesBuf [8]predRange
	ranges := rangesBuf[:0]
	findRange := func(col ColumnID) *predRange {
		for i := range ranges {
			if ranges[i].col == col {
				return &ranges[i]
			}
		}
		ranges = append(ranges, predRange{col: col})
		return &ranges[len(ranges)-1]
	}

	var selsBuf [8]float64
	sels := selsBuf[:0]
	for _, c := range flat {
		switch c.Kind {
		case PredTrue:
			continue
		case PredFalse:
			return 0
		case PredLt, PredLte:
			if isNullScalarJSON(c.ValueJSON) {
				return 0
			}
			if c.ValueJSON != "" {
				r := findRange(c.Col)
				inc := c.Kind == PredLte
				if !r.hasHi {
					r.hasHi, r.hiVal, r.hiInc = true, c.ValueJSON, inc
				} else if cmp, err := compareScalarJSON(c.ValueJSON, r.hiVal); err == nil {
					if cmp < 0 || (cmp == 0 && !inc) {
						r.hiVal, r.hiInc = c.ValueJSON, inc
					}
				}
				continue
			}
			sels = append(sels, 0.33)
		case PredGt, PredGte:
			if isNullScalarJSON(c.ValueJSON) {
				return 0
			}
			if c.ValueJSON != "" {
				r := findRange(c.Col)
				inc := c.Kind == PredGte
				if !r.hasLo {
					r.hasLo, r.loVal, r.loInc = true, c.ValueJSON, inc
				} else if cmp, err := compareScalarJSON(c.ValueJSON, r.loVal); err == nil {
					if cmp > 0 || (cmp == 0 && !inc) {
						r.loVal, r.loInc = c.ValueJSON, inc
					}
				}
				continue
			}
			sels = append(sels, 0.33)
		default:
			s := estimateSinglePredSelectivity(child, c, priorNotNull)
			if s <= 0 {
				return 0
			}
			sels = append(sels, s)
		}
	}

	for i := range ranges {
		r := &ranges[i]
		if r.hasLo && r.hasHi {
			if cmp, err := compareScalarJSON(r.loVal, r.hiVal); err == nil {
				if cmp > 0 || (cmp == 0 && (!r.loInc || !r.hiInc)) {
					return 0
				}
			}
		}
		cs, hasCol := resolveRelColStat(child, r.col)
		est := estimateHistogramRange(cs, hasCol, r.hasLo, r.loVal, r.loInc, r.hasHi, r.hiVal, r.hiInc)
		if est.Value <= 0 {
			return 0
		}
		sels = append(sels, clampSelectivity(est.Value, 1e-6, 1.0))
	}

	return CombineSelectivitiesBackoff(sels)
}

func estimateSinglePredSelectivity(child *RelNode, c *Pred, priorNotNull ColSet) float64 {
	if c == nil || c.Kind == PredTrue {
		return 1.0
	}
	switch c.Kind {
	case PredFalse:
		return 0
	case PredAnd:
		eq := NewEquivClasses()
		nn := priorNotNull.Clone()
		return estimatePredListSelectivity(child, c.Kids, eq, &nn)
	case PredOr:
		if len(c.Kids) == 0 {
			return 0
		}
		// Inclusion-exclusion under independence: 1 - Π(1 - s_i).
		// (Same-column equalities were already merged into PredIn by FoldPredicate.)
		missProb := 1.0
		for _, k := range c.Kids {
			sk := estimateSinglePredSelectivity(child, k, priorNotNull)
			if sk >= 1.0 {
				return 1.0
			}
			if sk > 0 {
				missProb *= (1.0 - sk)
			}
		}
		return clampSelectivity(1.0-missProb, 0, 1.0)
	case PredNot:
		if len(c.Kids) != 1 {
			return 0.5
		}
		inner := c.Kids[0]
		if inner.Kind == PredIsNull {
			return estimateSinglePredSelectivity(child, ColIsNotNull(inner.Col), priorNotNull)
		}
		if inner.Kind == PredIsNotNull {
			return estimateSinglePredSelectivity(child, ColIsNull(inner.Col), priorNotNull)
		}
		innerSel := estimateSinglePredSelectivity(child, inner, priorNotNull)
		// For strict single-column predicates, NULL rows remain UNKNOWN under NOT.
		used := inner.UsedCols()
		if used.Len() == 1 {
			if col, ok := used.First(); ok && inner.RejectsNulls(NewColSet(col)) {
				nonNull := 1.0
				if !priorNotNull.Contains(col) {
					if cs, hasCol := resolveRelColStat(child, col); hasCol {
						nonNull = max(0, 1.0-cs.NullFraction())
					}
				}
				return clampSelectivity(max(0, nonNull-innerSel), 0, nonNull)
			}
		}
		return clampSelectivity(1.0-innerSel, 0, 1.0)
	case PredEq:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		s := 0.1
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			if c.ValueJSON == "" {
				s = max(0, 1-cs.NullFraction()) / max(1, cs.Distinct().Value)
			} else {
				s = cs.EqualitySelectivity(c.ValueJSON)
			}
		}
		return clampSelectivity(s, 1e-6, 1.0)
	case PredIn:
		nonNull := canonicalizeNonNullScalars(c.ValuesJSON)
		if len(nonNull) == 0 {
			return 0
		}
		s := min(0.9, 0.1*float64(len(nonNull)))
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			sum := 0.0
			for _, v := range nonNull {
				sum += cs.EqualitySelectivity(v)
			}
			s = min(max(0, 1-cs.NullFraction()), sum)
		}
		return clampSelectivity(s, 1e-6, 1.0)
	case PredNeq:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			nonNull := max(0, 1-cs.NullFraction())
			eqSel := nonNull / max(1, cs.Distinct().Value)
			if c.ValueJSON != "" {
				eqSel = cs.EqualitySelectivity(c.ValueJSON)
			}
			return clampSelectivity(max(0, nonNull-eqSel), 1e-6, nonNull)
		}
		return 0.9
	case PredLike:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			if c.ValueJSON == "" {
				nonNull := max(0, 1-cs.NullFraction())
				return clampSelectivity(0.15*nonNull, 1e-6, nonNull)
			}
			return clampSelectivity(cs.LikeSelectivityEstimate(c.ValueJSON).Value, 1e-6, 1.0)
		}
		if c.ValueJSON == "" {
			return 0.15
		}
		rawPat := c.ValueJSON
		if decoded, ok := decodeCanonicalJSONString(c.ValueJSON); ok {
			rawPat = decoded
		}
		kind, _, litRunes := classifyLikePattern(rawPat)
		return clampSelectivity(unknownLikeSelectivity(kind, litRunes).Value, 1e-6, 1.0)
	case PredLt, PredLte:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		cs, hasCol := resolveRelColStat(child, c.Col)
		est := estimateHistogramRange(cs, hasCol, false, "", false, c.ValueJSON != "", c.ValueJSON, c.Kind == PredLte)
		return clampSelectivity(est.Value, 1e-6, 1.0)
	case PredGt, PredGte:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		cs, hasCol := resolveRelColStat(child, c.Col)
		est := estimateHistogramRange(cs, hasCol, c.ValueJSON != "", c.ValueJSON, c.Kind == PredGte, false, "", false)
		return clampSelectivity(est.Value, 1e-6, 1.0)
	case PredIsNull:
		if priorNotNull.Contains(c.Col) {
			return 0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			nf := cs.NullFraction()
			if nf <= 0 {
				return 1e-6
			}
			return clampSelectivity(nf, 1e-6, 1.0)
		}
		return 0.05
	case PredIsNotNull:
		if priorNotNull.Contains(c.Col) {
			return 1.0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			nonNull := max(0, 1-cs.NullFraction())
			if nonNull <= 0 {
				return 0
			}
			return clampSelectivity(nonNull, 1e-6, 1.0)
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
