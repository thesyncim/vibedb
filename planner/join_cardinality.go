package planner

import "slices"

// EstimateJoinCardinalityAdvanced computes skew-aware, PK-FK / unique-key
// aware join cardinality for any join type (Inner, Left, Right, Full, Semi,
// Anti, Cross) using MCV overlap + containment + exponential backoff for
// multi-key joins.
func EstimateJoinCardinalityAdvanced(
	leftRows, rightRows float64,
	relations []JoinRelationSpec,
	edges []JoinEdgeInput,
	joinType JoinType,
	leftMask, rightMask RelMask,
) float64 {
	return estimateJoinCardinalityAdvancedSets(
		leftRows, rightRows, relations, edges, joinType,
		ColSet{low: uint64(leftMask)}, ColSet{low: uint64(rightMask)},
	)
}

func estimateJoinCardinalityAdvancedSets(
	leftRows, rightRows float64,
	relations []JoinRelationSpec,
	edges []JoinEdgeInput,
	joinType JoinType,
	leftSet, rightSet ColSet,
) float64 {
	if leftRows <= 0 {
		if joinType == JoinRight || joinType == JoinFull {
			return max(0, rightRows)
		}
		return 0
	}
	if rightRows <= 0 {
		if joinType == JoinLeft || joinType == JoinFull || joinType == JoinAnti {
			return max(0, leftRows)
		}
		return 0
	}
	if len(edges) == 0 {
		switch joinType {
		case JoinSemi:
			return leftRows
		case JoinAnti:
			return 0
		default:
			return leftRows * rightRows
		}
	}

	// Only collect single-relation join key columns when that side is a single
	// relation with UniqueKeys (avoids per-step map allocations on the hot path).
	singleLIdx, singleRIdx := -1, -1
	if leftSet.Len() == 1 {
		if c, ok := leftSet.First(); ok && int(c) < len(relations) && len(relations[c].UniqueKeys) > 0 {
			singleLIdx = int(c)
		}
	}
	if rightSet.Len() == 1 {
		if c, ok := rightSet.First(); ok && int(c) < len(relations) && len(relations[c].UniqueKeys) > 0 {
			singleRIdx = int(c)
		}
	}
	var lSingleBuf, rSingleBuf [4]string
	lSingleCols, rSingleCols := lSingleBuf[:0], rSingleBuf[:0]
	var edgeSelsBuf [4]float64
	edgeSels := edgeSelsBuf[:0]
	maxLeftNullFrac := 0.0
	maxRightNullFrac := 0.0
	minSemiRatio := 1.0

	for _, e := range edges {
		lRelIdx, lColName, rRelIdx, rColName := e.Left, e.LeftCol, e.Right, e.RightCol
		if lRelIdx >= 0 && !leftSet.Contains(ColumnID(lRelIdx)) && rightSet.Contains(ColumnID(lRelIdx)) {
			lRelIdx, lColName, rRelIdx, rColName = rRelIdx, rColName, lRelIdx, lColName
		}
		if lRelIdx < 0 || lRelIdx >= len(relations) || rRelIdx < 0 || rRelIdx >= len(relations) {
			continue
		}
		if lRelIdx == singleLIdx {
			lSingleCols = append(lSingleCols, lColName)
		}
		if rRelIdx == singleRIdx {
			rSingleCols = append(rSingleCols, rColName)
		}

		lSpec := relations[lRelIdx]
		rSpec := relations[rRelIdx]

		// Prefer rich StatisticsCatalog MCV-aware equijoin selectivity when both sides have it.
		if lSpec.HasTableStat && rSpec.HasTableStat {
			lStatCol, okL := lSpec.TableStat.Column(lColName)
			rStatCol, okR := rSpec.TableStat.Column(rColName)
			if okL && okR {
				nfL := lStatCol.NullFraction()
				nfR := rStatCol.NullFraction()
				if nfL > maxLeftNullFrac {
					maxLeftNullFrac = nfL
				}
				if nfR > maxRightNullFrac {
					maxRightNullFrac = nfR
				}
				est := lStatCol.EquiJoinSelectivity(rStatCol)
				// Scale selectivity if local filters shrank either side below its base NDV.
				lNDV := min(max(1, lStatCol.Distinct().Value), max(1, leftRows))
				rNDV := min(max(1, rStatCol.Distinct().Value), max(1, rightRows))
				semiR := min(1.0, rNDV/max(1.0, lNDV)) * (1.0 - nfL)
				if semiR < minSemiRatio {
					minSemiRatio = semiR
				}
				edgeSels = append(edgeSels, clampSelectivity(est.Value, 1.0/max(leftRows*rightRows, 1.0), 1.0))
				continue
			}
		}

		// Fallback to JoinTableStats HLL NDV + null fraction + containment.
		lCol, hasL := lSpec.Stats.Column(lColName)
		rCol, hasR := rSpec.Stats.Column(rColName)
		var ndvL, ndvR, nfL, nfR float64
		if hasL && lCol.DistinctEstimate > 0 {
			ndvL = float64(lCol.DistinctEstimate)
			nfL = lCol.NullFraction()
		} else {
			ndvL = max(1.0, leftRows)
		}
		if hasR && rCol.DistinctEstimate > 0 {
			ndvR = float64(rCol.DistinctEstimate)
			nfR = rCol.NullFraction()
		} else {
			ndvR = max(1.0, rightRows)
		}
		if nfL > maxLeftNullFrac {
			maxLeftNullFrac = nfL
		}
		if nfR > maxRightNullFrac {
			maxRightNullFrac = nfR
		}
		if lSpec.HasStats && lSpec.Stats.RowCount > 0 && ndvL > leftRows {
			ndvL = max(1.0, leftRows)
		}
		if rSpec.HasStats && rSpec.Stats.RowCount > 0 && ndvR > rightRows {
			ndvR = max(1.0, rightRows)
		}
		semiR := min(1.0, ndvR/max(1.0, ndvL)) * (1.0 - nfL)
		if semiR < minSemiRatio {
			minSemiRatio = semiR
		}
		denom := max(1.0, max(ndvL, ndvR))
		sel := (1.0 - nfL) * (1.0 - nfR) / denom
		edgeSels = append(edgeSels, clampSelectivity(sel, 1.0/max(leftRows*rightRows, 1.0), 1.0))
	}

	// Combine multi-key equijoin selectivities with exponential backoff.
	combinedSel := CombineSelectivitiesBackoff(edgeSels)
	innerRows := leftRows * rightRows * combinedSel

	// Check PK-FK / unique-key cardinality bounds:
	// If right is a single relation whose unique key is covered by the equijoin
	// keys, each non-null left row matches at most ONE right row!
	if singleRIdx >= 0 && relationKeyCovered(relations[singleRIdx].UniqueKeys, rSingleCols) {
		pkBound := leftRows * max(0, 1-maxLeftNullFrac)
		if innerRows > pkBound {
			innerRows = pkBound
		}
	}
	if singleLIdx >= 0 && relationKeyCovered(relations[singleLIdx].UniqueKeys, lSingleCols) {
		pkBound := rightRows * max(0, 1-maxRightNullFrac)
		if innerRows > pkBound {
			innerRows = pkBound
		}
	}

	if innerRows < 1.0 && len(edges) > 0 {
		innerRows = 1.0
	}

	switch joinType {
	case JoinInner, JoinCross:
		return innerRows
	case JoinLeft:
		return max(leftRows, innerRows)
	case JoinRight:
		return max(rightRows, innerRows)
	case JoinFull:
		matched := min(innerRows, min(leftRows, rightRows))
		return max(max(leftRows, rightRows), leftRows+rightRows-matched)
	case JoinSemi:
		semi := min(leftRows, max(1.0, leftRows*minSemiRatio))
		return min(semi, innerRows)
	case JoinAnti:
		semi := min(leftRows, max(0, leftRows*minSemiRatio))
		return max(1.0, leftRows-semi)
	default:
		return innerRows
	}
}

func relationKeyCovered(uniqueKeys [][]string, joinCols []string) bool {
	for _, key := range uniqueKeys {
		if joinKeysCover(key, joinCols) {
			return true
		}
	}
	return false
}

// An empty key gives no evidence of uniqueness or matching distribution.
func joinKeysCover(key, joinCols []string) bool {
	if len(key) == 0 || len(joinCols) == 0 {
		return false
	}
	for _, col := range key {
		if !slices.Contains(joinCols, col) {
			return false
		}
	}
	return true
}
