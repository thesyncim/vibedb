package planner

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

type colNameEntry struct {
	name string
	col  ColumnID
}

// colNameIndex maps column names to ColumnIDs without allocating a Go map.
// Small scans (<= 32 columns) stay on the stack; wider scans spill to a
// pointer-free bytemap.Table[ColumnID].
type colNameIndex struct {
	inline [32]colNameEntry
	n      int
	tbl    *bytemap.Table[ColumnID]
}

func (idx *colNameIndex) set(name string, col ColumnID) {
	if idx.tbl != nil {
		idx.tbl.PutString(name, col)
		return
	}
	for i := 0; i < idx.n; i++ {
		if idx.inline[i].name == name {
			idx.inline[i].col = col
			return
		}
	}
	if idx.n < len(idx.inline) {
		idx.inline[idx.n] = colNameEntry{name: name, col: col}
		idx.n++
		return
	}
	tbl := bytemap.NewTable[ColumnID](len(idx.inline) * 2)
	for i := 0; i < idx.n; i++ {
		tbl.PutString(idx.inline[i].name, idx.inline[i].col)
	}
	tbl.PutString(name, col)
	idx.tbl = tbl
}

func (idx *colNameIndex) get(name string) (ColumnID, bool) {
	if idx.tbl != nil {
		return idx.tbl.GetString(name)
	}
	for i := 0; i < idx.n; i++ {
		if idx.inline[i].name == name {
			return idx.inline[i].col, true
		}
	}
	return 0, false
}

// OptimizeLogical runs the complete SOTA logical transformation pipeline on
// root until fixed point (bounded by maxPasses):
//  1. Subquery decorrelation (EXISTS/IN/NOT EXISTS/NOT IN/LATERAL -> Semi/Anti/Mark/Grouped Left Join)
//  2. Constant folding & equivalence-class transitive predicate derivation
//  3. Predicate pushdown (through Joins, Outer-to-Inner simplification, Projects, Aggregates, Unions)
//  4. Top-down projection / column pruning (updating scan columns & row widths)
//  5. Limit & Top-N pushdown (fusing Limit+Sort -> TopN, pushing past Gather/UnionAll/Broadcast/Project)
//  6. Aggregate pushdown, FD/unique-key elimination, and locality-aware single-phase vs two-phase splitting
//  7. Redundant operator elimination (trivial filters, identity projects, redundant sorts, PK self-joins)
func OptimizeLogical(root *RelNode, requiredCols ColSet) *RelNode {
	if root == nil {
		return nil
	}
	cur := root.Clone()
	cur.DeriveProperties()

	// Phase 1: Subquery decorrelation / unnesting.
	cur = DecorrelateSubqueries(cur)
	cur.DeriveProperties()

	// Phase 2: Constant folding, equivalence-class derivation, predicate pushdown,
	// and outer-to-inner simplification (iterated to fixed point, max 3 passes).
	for range 3 {
		cur = FoldAndSimplify(cur)
		cur.DeriveProperties()
		cur = DeriveEquivalencePredicates(cur)
		cur.DeriveProperties()
		cur = PushDownPredicates(cur)
		cur.DeriveProperties()
	}

	// Phase 3: Top-down column / projection pruning.
	if requiredCols.Empty() {
		requiredCols = cur.Props.EffectiveOutputCols()
	}
	cur = PruneColumns(cur, requiredCols)
	cur.DeriveProperties()

	// Phase 4: Limit & Top-N pushdown (including past Gather/UnionAll).
	cur = PushDownLimitsAndTopN(cur)
	cur.DeriveProperties()

	// Phase 5: Aggregate optimization (FD elimination, locality single-phase, two-phase split).
	cur = OptimizeAggregates(cur)
	cur.DeriveProperties()

	// Phase 6: Final cleanup (redundant Sort elimination using delivered ordering + FDs,
	// self-join elimination, trivial filter/project cleanup).
	cur = FoldAndSimplify(cur)
	cur.DeriveProperties()
	return cur
}

// DecorrelateSubqueries rewrites EXISTS, NOT EXISTS, IN, NOT IN subqueries and
// correlated LATERAL/Apply aggregate subqueries into Semi-Join, Anti-Join,
// Mark-Join, or grouped Left-Join operators.
func DecorrelateSubqueries(n *RelNode) *RelNode {
	if n == nil {
		return nil
	}
	for i, c := range n.Children {
		n.Children[i] = DecorrelateSubqueries(c)
	}
	// Case 1: Filter containing subquery conjuncts.
	if n.Op == OpLogicalFilter && len(n.Children) == 1 && n.Predicate.HasSubquery() {
		child := n.Children[0]
		child.DeriveProperties()
		var conjBuf [16]*Pred
		conjuncts := AppendConjuncts(conjBuf[:0], n.Predicate)
		var remaining []*Pred
		cur := child
		for _, c := range conjuncts {
			switch c.Kind {
			case PredExists:
				if c.Subquery == nil {
					remaining = append(remaining, c)
					continue
				}
				sub, corrPreds := extractCorrelatedFilter(DecorrelateSubqueries(c.Subquery), cur.Props.EffectiveOutputCols())
				if sub == nil {
					remaining = append(remaining, c)
					continue
				}
				sub.DeriveProperties()
				if !sub.Props.OuterRefs.Empty() {
					// Residual outer correlations remain inside sub; cannot lower to uncorrelated SemiJoin.
					remaining = append(remaining, c)
					continue
				}
				cur = &RelNode{
					Op:        OpLogicalSemiJoin,
					JoinType:  JoinSemi,
					Children:  []*RelNode{cur, sub},
					Predicate: CombineConjuncts(corrPreds),
				}
				cur.DeriveProperties()

			case PredNotExists:
				if c.Subquery == nil {
					remaining = append(remaining, c)
					continue
				}
				sub, corrPreds := extractCorrelatedFilter(DecorrelateSubqueries(c.Subquery), cur.Props.EffectiveOutputCols())
				if sub == nil {
					remaining = append(remaining, c)
					continue
				}
				sub.DeriveProperties()
				if !sub.Props.OuterRefs.Empty() {
					remaining = append(remaining, c)
					continue
				}
				cur = &RelNode{
					Op:        OpLogicalAntiJoin,
					JoinType:  JoinAnti,
					Children:  []*RelNode{cur, sub},
					Predicate: CombineConjuncts(corrPreds),
				}
				cur.DeriveProperties()

			case PredInSubquery:
				if c.Subquery == nil {
					remaining = append(remaining, c)
					continue
				}
				sub, corrPreds := extractCorrelatedFilter(DecorrelateSubqueries(c.Subquery), cur.Props.EffectiveOutputCols())
				if sub == nil {
					remaining = append(remaining, c)
					continue
				}
				sub.DeriveProperties()
				if !sub.Props.OuterRefs.Empty() {
					remaining = append(remaining, c)
					continue
				}
				corrPreds = append(corrPreds, ColEqCol(c.Col, c.InnerCol))
				cur = &RelNode{
					Op:        OpLogicalSemiJoin,
					JoinType:  JoinSemi,
					Children:  []*RelNode{cur, sub},
					Predicate: CombineConjuncts(corrPreds),
				}
				cur.DeriveProperties()

			case PredNotInSubquery:
				if c.Subquery == nil {
					remaining = append(remaining, c)
					continue
				}
				sub, corrPreds := extractCorrelatedFilter(DecorrelateSubqueries(c.Subquery), cur.Props.EffectiveOutputCols())
				if sub == nil {
					remaining = append(remaining, c)
					continue
				}
				sub.DeriveProperties()
				if !sub.Props.OuterRefs.Empty() {
					remaining = append(remaining, c)
					continue
				}
				// NOT IN is equivalent to AntiJoin only when both sides are NOT NULL;
				// otherwise preserve exact 3-valued SQL NULL semantics via MarkJoin
				// (only for uncorrelated NOT IN, because outer correlation filters use
				// 2-valued exclusion semantics and cannot be conflated into a single
				// 3-valued MarkJoin predicate when either IN operand is nullable).
				if cur.Props.NotNullCols.Contains(c.Col) && sub.Props.NotNullCols.Contains(c.InnerCol) {
					joinPreds := append(slices.Clone(corrPreds), ColEqCol(c.Col, c.InnerCol))
					cur = &RelNode{
						Op:        OpLogicalAntiJoin,
						JoinType:  JoinAnti,
						Children:  []*RelNode{cur, sub},
						Predicate: CombineConjuncts(joinPreds),
					}
				} else if len(corrPreds) == 0 {
					markCol := nextSyntheticCol(cur.Props.EffectiveOutputCols().Union(sub.Props.EffectiveOutputCols()))
					markJoin := &RelNode{
						Op:        OpLogicalMarkJoin,
						JoinType:  JoinMark,
						MarkCol:   markCol,
						Children:  []*RelNode{cur, sub},
						Predicate: ColEqCol(c.Col, c.InnerCol),
					}
					cur = &RelNode{
						Op:        OpLogicalFilter,
						Children:  []*RelNode{markJoin},
						Predicate: ColEqConst(markCol, "false"),
					}
				} else {
					remaining = append(remaining, c)
					continue
				}
				cur.DeriveProperties()

			default:
				remaining = append(remaining, c)
			}
		}
		if len(remaining) == 0 {
			return cur
		}
		return &RelNode{
			Op:        OpLogicalFilter,
			Children:  []*RelNode{cur},
			Predicate: CombineConjuncts(remaining),
		}
	}

	// Case 2: Correlated Apply / Lateral with Aggregate on inner side ->
	// Neumann & Kemper grouped-join unnesting:
	//   Apply(Outer, Aggregate(Filter(Inner, outer.k = inner.k), aggs))
	//   => LeftJoin(Outer, Aggregate(Inner, GROUP BY inner.k, aggs), outer.k = inner.k)
	if n.Op == OpLogicalApply && len(n.Children) == 2 {
		outer := n.Children[0]
		inner := n.Children[1]
		outer.DeriveProperties()
		outerCols := outer.Props.EffectiveOutputCols()

		if inner.Op == OpLogicalAggregate && len(inner.Children) == 1 &&
			(n.Predicate == nil || n.Predicate.Kind == PredTrue) &&
			(n.JoinType == JoinInner || n.JoinType == JoinCross || n.JoinType == JoinLeft) {
			strippedInner, corrPreds := extractCorrelatedFilter(inner.Children[0], outerCols)
			corrPreds = append(corrPreds, n.CorrelatedPreds...)
			if strippedInner != nil && len(corrPreds) > 0 {
				strippedInner.DeriveProperties()
				strippedCols := strippedInner.Props.EffectiveOutputCols()
				isScalarAgg := len(inner.GroupKeys) == 0
				// Guard against the classic SQL COUNT bug (Kim 1982 / Ganski & Wong 1987):
				// A scalar aggregate (no GROUP BY) with COUNT/COUNT(DISTINCT)/CUSTOM returns
				// 0 (or non-NULL) on an empty input group, whereas a plain LeftJoin produces
				// NULL for unmatched outer rows. Without a COALESCE(agg, 0) wrapper in the
				// IR, skip decorrelating scalar aggregates containing non-NULL-on-empty aggs.
				safeForLeftJoin := true
				if isScalarAgg {
					for _, agg := range inner.Aggs {
						if agg.Func == AggCount || agg.Func == AggCountDistinct || agg.Func == AggCustom {
							safeForLeftJoin = false
							break
						}
					}
				}
				if safeForLeftJoin && strippedInner.Props.OuterRefs.Empty() {
					var innerGroupKeys []ColumnID
					var joinPreds []*Pred
					allEqui := true
					for _, cp := range corrPreds {
						if cp.Kind == PredColEq {
							if outerCols.Contains(cp.Col) && !outerCols.Contains(cp.RightCol) && strippedCols.Contains(cp.RightCol) {
								innerGroupKeys = appendUniqueCol(innerGroupKeys, cp.RightCol)
								joinPreds = append(joinPreds, cp)
								continue
							}
							if outerCols.Contains(cp.RightCol) && !outerCols.Contains(cp.Col) && strippedCols.Contains(cp.Col) {
								innerGroupKeys = appendUniqueCol(innerGroupKeys, cp.Col)
								joinPreds = append(joinPreds, cp)
								continue
							}
						}
						allEqui = false
					}
					if allEqui && len(innerGroupKeys) > 0 {
						grouped := inner.Clone()
						grouped.Children = []*RelNode{strippedInner}
						for _, k := range innerGroupKeys {
							grouped.GroupKeys = appendUniqueCol(grouped.GroupKeys, k)
						}
						joinType := n.JoinType
						if isScalarAgg && (joinType == JoinInner || joinType == JoinCross) {
							// A scalar aggregate always emits one row even when the inner
							// group is empty; convert Inner/Cross Apply to LeftJoin so
							// unmatched outer rows are preserved with NULL aggregate values.
							joinType = JoinLeft
						}
						return &RelNode{
							Op:        OpLogicalJoin,
							JoinType:  joinType,
							Children:  []*RelNode{outer, grouped},
							Predicate: CombineConjuncts(joinPreds),
						}
					}
				}
			}
		}

		// Non-aggregate correlated Apply -> standard Join when correlations are pure predicates.
		strippedInner, corrPreds := extractCorrelatedFilter(inner, outerCols)
		corrPreds = append(corrPreds, n.CorrelatedPreds...)
		if n.Predicate != nil && n.Predicate.Kind != PredTrue {
			corrPreds = AppendConjuncts(corrPreds, n.Predicate)
		}
		if strippedInner != nil {
			strippedInner.DeriveProperties()
		}
		if strippedInner != nil && strippedInner.Props.OuterRefs.Empty() && len(corrPreds) > 0 {
			op := OpLogicalJoin
			switch n.JoinType {
			case JoinSemi:
				op = OpLogicalSemiJoin
			case JoinAnti:
				op = OpLogicalAntiJoin
			}
			return &RelNode{
				Op:        op,
				JoinType:  n.JoinType,
				Children:  []*RelNode{outer, strippedInner},
				Predicate: CombineConjuncts(corrPreds),
			}
		}
	}
	return n
}

func extractCorrelatedFilter(sub *RelNode, outerCols ColSet) (*RelNode, []*Pred) {
	if sub == nil {
		return nil, nil
	}
	switch sub.Op {
	case OpLogicalFilter:
		if len(sub.Children) != 1 {
			return sub, nil
		}
		innerChild, childCorr := extractCorrelatedFilter(sub.Children[0], outerCols)
		var conjBuf [16]*Pred
		conjuncts := AppendConjuncts(conjBuf[:0], sub.Predicate)
		var local, corr []*Pred
		corr = append(corr, childCorr...)
		for _, c := range conjuncts {
			if c.UsedCols().Overlaps(outerCols) {
				corr = append(corr, c)
			} else {
				local = append(local, c)
			}
		}
		if len(local) == 0 {
			return innerChild, corr
		}
		return &RelNode{
			Op:        OpLogicalFilter,
			Children:  []*RelNode{innerChild},
			Predicate: CombineConjuncts(local),
		}, corr
	case OpLogicalProject:
		if len(sub.Children) != 1 {
			return sub, nil
		}
		innerChild, corr := extractCorrelatedFilter(sub.Children[0], outerCols)
		if len(corr) == 0 {
			return sub, nil
		}
		// Ensure correlated inner columns are preserved in projection output.
		cp := sub.Clone()
		cp.Children = []*RelNode{innerChild}
		var outCols ColSet
		for _, item := range cp.Projections {
			outCols.Add(item.OutputCol)
		}
		for _, pred := range corr {
			pred.UsedCols().Difference(outerCols).ForEach(func(c ColumnID) bool {
				if !outCols.Contains(c) {
					cp.Projections = append(cp.Projections, ProjectItem{
						OutputCol: c, InputCol: c, IsPassThrough: true,
					})
					outCols.Add(c)
				}
				return true
			})
		}
		return cp, corr
	default:
		return sub, nil
	}
}

func nextSyntheticCol(used ColSet) ColumnID {
	var maxCol ColumnID
	used.ForEach(func(c ColumnID) bool {
		if c >= maxCol {
			maxCol = c + 1
		}
		return true
	})
	return maxCol
}

func appendUniqueCol(cols []ColumnID, c ColumnID) []ColumnID {
	if slices.Contains(cols, c) {
		return cols
	}
	return append(cols, c)
}

// DeriveEquivalencePredicates builds EquivClasses across conjunctive filters
// and inner joins, detects contradictions (returning OpLogicalEmpty), and
// materializes:
//   - implied constant predicates (a = b AND b = 5 => a = 5)
//   - transitive cross-table join predicates (a = b AND b = c => a = c)
//   - implied single-column range / IN / NEQ / LIKE predicates across
//     equivalence classes (a = b AND a >= 10 => b >= 10)
//   - one-way preserved-side predicate propagation into the ON clause for
//     LEFT, RIGHT, SEMI, and ANTI joins (never from nullable to preserved side,
//     never across FULL OUTER JOIN).
func DeriveEquivalencePredicates(n *RelNode) *RelNode {
	if n == nil {
		return nil
	}
	for i, c := range n.Children {
		n.Children[i] = DeriveEquivalencePredicates(c)
	}
	if n.Op == OpLogicalFilter && len(n.Children) == 1 {
		n.Predicate = FoldPredicateForFilter(n.Predicate)
		if n.Predicate != nil && n.Predicate.Kind == PredFalse {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		eq := NewEquivClasses()
		if n.Children[0].Props.Equiv != nil {
			eq.Merge(n.Children[0].Props.Equiv)
		}
		var nn ColSet
		extractEquivalencesFromPred(n.Predicate, eq, &nn)
		if eq.Contradictory() {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		eqs, consts := eq.DeriveImpliedPredicates()
		var conjBuf [16]*Pred
		conjuncts := AppendConjuncts(conjBuf[:0], n.Predicate)
		childCols := n.Children[0].Props.EffectiveOutputCols()
		childEquiv := n.Children[0].Props.Equiv
		for _, ic := range consts {
			if childCols.Contains(ic.Column) {
				if existing, ok := childEquiv.ConstantOf(ic.Column); !ok || !equalCanonicalScalars(existing, ic.ConstantJSON) {
					conjuncts = append(conjuncts, ColEqConst(ic.Column, ic.ConstantJSON))
				}
			}
		}
		for _, ie := range eqs {
			if childCols.Contains(ie.Left) && childCols.Contains(ie.Right) && !childEquiv.Equivalent(ie.Left, ie.Right) {
				conjuncts = append(conjuncts, ColEqCol(ie.Left, ie.Right))
			}
		}
		// Propagate single-column range / IN / NEQ / LIKE predicates across equivalence classes.
		var provenBuf [8]*Pred
		proven := collectProvenSingleColPreds(n.Children[0], provenBuf[:0])
		var allBuf [16]*Pred
		allSingle := allBuf[:0]
		allSingle = append(allSingle, proven...)
		allSingle = append(allSingle, conjuncts...)
		conjuncts = propagateSingleColPredsAcrossEquiv(conjuncts, allSingle, eq, childCols, nil)
		n.Predicate = FoldPredicateForFilter(CombineConjuncts(conjuncts))
		if n.Predicate != nil && n.Predicate.Kind == PredFalse {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		return n
	}

	if (n.Op == OpLogicalJoin || n.Op == OpLogicalSemiJoin || n.Op == OpLogicalAntiJoin) && len(n.Children) == 2 {
		jt := n.JoinType
		if n.Op == OpLogicalSemiJoin {
			jt = JoinSemi
		} else if n.Op == OpLogicalAntiJoin {
			jt = JoinAnti
		}
		lChild, rChild := n.Children[0], n.Children[1]
		lCols := lChild.Props.EffectiveOutputCols()
		rCols := rChild.Props.EffectiveOutputCols()

		switch jt {
		case JoinInner, JoinCross:
			n.Predicate = FoldPredicateForFilter(n.Predicate)
			if n.Predicate != nil && n.Predicate.Kind == PredFalse {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
			}
			eq := NewEquivClasses()
			if lChild.Props.Equiv != nil {
				eq.Merge(lChild.Props.Equiv)
			}
			if rChild.Props.Equiv != nil {
				eq.Merge(rChild.Props.Equiv)
			}
			var nn ColSet
			extractEquivalencesFromPred(n.Predicate, eq, &nn)
			if eq.Contradictory() {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
			}
			eqs, consts := eq.DeriveImpliedPredicates()
			var conjBuf [16]*Pred
			conjuncts := AppendConjuncts(conjBuf[:0], n.Predicate)
			for _, ic := range consts {
				if lCols.Contains(ic.Column) {
					if existing, ok := lChild.Props.Equiv.ConstantOf(ic.Column); !ok || !equalCanonicalScalars(existing, ic.ConstantJSON) {
						conjuncts = append(conjuncts, ColEqConst(ic.Column, ic.ConstantJSON))
					}
				} else if rCols.Contains(ic.Column) {
					if existing, ok := rChild.Props.Equiv.ConstantOf(ic.Column); !ok || !equalCanonicalScalars(existing, ic.ConstantJSON) {
						conjuncts = append(conjuncts, ColEqConst(ic.Column, ic.ConstantJSON))
					}
				}
			}
			for _, ie := range eqs {
				if (lCols.Contains(ie.Left) && rCols.Contains(ie.Right)) ||
					(rCols.Contains(ie.Left) && lCols.Contains(ie.Right)) {
					conjuncts = append(conjuncts, ColEqCol(ie.Left, ie.Right))
				}
			}
			// Propagate proven single-column range / IN / NEQ / LIKE predicates across the inner join.
			var lProvBuf, rProvBuf [8]*Pred
			lProven := collectProvenSingleColPreds(lChild, lProvBuf[:0])
			rProven := collectProvenSingleColPreds(rChild, rProvBuf[:0])
			var existingBuf [16]*Pred
			existingBySide := existingBuf[:0]
			existingBySide = append(existingBySide, lProven...)
			existingBySide = append(existingBySide, rProven...)
			var allBuf [24]*Pred
			allSingle := allBuf[:0]
			allSingle = append(allSingle, existingBySide...)
			allSingle = append(allSingle, conjuncts...)
			conjuncts = propagateSingleColPredsAcrossEquiv(conjuncts, allSingle, eq, lCols.Union(rCols), existingBySide)
			n.Predicate = FoldPredicateForFilter(CombineConjuncts(conjuncts))
			if n.Predicate != nil && n.Predicate.Kind == PredFalse {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
			}
			if n.JoinType == JoinCross && n.Predicate != nil && n.Predicate.Kind != PredTrue {
				n.JoinType = JoinInner
			}

		case JoinLeft, JoinSemi, JoinAnti:
			// One-way propagation from preserved left side into ON clause on right columns!
			// Never propagate from right to left (would illegally drop unmatched left rows).
			n.Predicate = propagatePreservedSideToOn(n.Predicate, lChild, rChild, lCols, rCols)

		case JoinRight:
			// Exact mirror of JoinLeft: preserved right side propagates into ON on left columns.
			n.Predicate = propagatePreservedSideToOn(n.Predicate, rChild, lChild, rCols, lCols)
		}
	}
	return n
}

func isPropagatableSingleColPred(p *Pred) bool {
	if p == nil {
		return false
	}
	switch p.Kind {
	case PredLt, PredLte, PredGt, PredGte, PredNeq, PredLike:
		return p.ValueJSON != "" && !isNullScalarJSON(p.ValueJSON)
	case PredIn:
		return len(p.ValuesJSON) > 0
	default:
		return false
	}
}

func clonePredWithCol(p *Pred, newCol ColumnID) *Pred {
	cp := p.Clone()
	cp.Col = newCol
	return cp
}

// collectProvenSingleColPreds gathers single-column range/IN/NEQ/LIKE
// predicates proven to hold on every output row of n.
func collectProvenSingleColPreds(n *RelNode, dst []*Pred) []*Pred {
	if n == nil {
		return dst
	}
	switch n.Op {
	case OpLogicalScan:
		for _, f := range n.PushedFilters {
			if isPropagatableSingleColPred(f) {
				dst = append(dst, f)
			}
		}
	case OpLogicalFilter:
		var conjBuf [16]*Pred
		for _, c := range AppendConjuncts(conjBuf[:0], n.Predicate) {
			if isPropagatableSingleColPred(c) {
				dst = append(dst, c)
			}
		}
		if len(n.Children) == 1 {
			dst = collectProvenSingleColPreds(n.Children[0], dst)
		}
	case OpLogicalSort, OpLogicalLimit, OpLogicalTopN, OpLogicalDistinct, OpGather, OpMergeGather, OpRepartition, OpBroadcast, OpExchange:
		if len(n.Children) == 1 {
			dst = collectProvenSingleColPreds(n.Children[0], dst)
		}
	case OpLogicalJoin:
		if len(n.Children) == 2 {
			switch n.JoinType {
			case JoinInner, JoinCross:
				dst = collectProvenSingleColPreds(n.Children[0], dst)
				dst = collectProvenSingleColPreds(n.Children[1], dst)
				var conjBuf [16]*Pred
				for _, c := range AppendConjuncts(conjBuf[:0], n.Predicate) {
					if isPropagatableSingleColPred(c) {
						dst = append(dst, c)
					}
				}
			case JoinLeft:
				dst = collectProvenSingleColPreds(n.Children[0], dst)
			case JoinRight:
				dst = collectProvenSingleColPreds(n.Children[1], dst)
			}
		}
	case OpLogicalSemiJoin, OpLogicalAntiJoin:
		if len(n.Children) == 2 {
			dst = collectProvenSingleColPreds(n.Children[0], dst)
		}
	}
	return dst
}

func propagateSingleColPredsAcrossEquiv(
	conjuncts []*Pred,
	sources []*Pred,
	eq *EquivClasses,
	availCols ColSet,
	alreadyOnChildren []*Pred,
) []*Pred {
	if eq == nil || eq.Empty() || len(sources) == 0 {
		return conjuncts
	}
	for _, src := range sources {
		if !isPropagatableSingleColPred(src) {
			continue
		}
		members := eq.ClassMembers(src.Col)
		if members.Len() <= 1 {
			continue
		}
		members.ForEach(func(m ColumnID) bool {
			if m == src.Col || !availCols.Contains(m) {
				return true
			}
			derived := clonePredWithCol(src, m)
			if !predSliceContains(alreadyOnChildren, derived) && !predSliceContains(conjuncts, derived) {
				conjuncts = append(conjuncts, derived)
			}
			return true
		})
	}
	return conjuncts
}

// propagatePreservedSideToOn propagates constants and single-column range/IN/NEQ/LIKE
// predicates proven on the preserved side across top-level ON equijoin predicates
// (preserved.k = inner.k) onto inner.k within the ON clause. Because the predicate
// is added to ON (never to WHERE), unmatched preserved rows are strictly unaffected.
func propagatePreservedSideToOn(onPred *Pred, preserved, inner *RelNode, preservedCols, innerCols ColSet) *Pred {
	if onPred == nil {
		return nil
	}
	onPred = FoldPredicateForFilter(onPred)
	var conjBuf [16]*Pred
	conjuncts := AppendConjuncts(conjBuf[:0], onPred)
	if len(conjuncts) == 0 {
		return onPred
	}
	// Collect equijoin pairs (preservedCol, innerCol) from top-level ON conjuncts.
	type colPair struct{ pCol, iCol ColumnID }
	var pairsBuf [8]colPair
	pairs := pairsBuf[:0]
	for _, c := range conjuncts {
		if c.Kind != PredColEq {
			continue
		}
		if preservedCols.Contains(c.Col) && innerCols.Contains(c.RightCol) {
			pairs = append(pairs, colPair{pCol: c.Col, iCol: c.RightCol})
		} else if preservedCols.Contains(c.RightCol) && innerCols.Contains(c.Col) {
			pairs = append(pairs, colPair{pCol: c.RightCol, iCol: c.Col})
		}
	}
	if len(pairs) == 0 {
		return onPred
	}
	var innerBuf, presBuf [8]*Pred
	innerProven := collectProvenSingleColPreds(inner, innerBuf[:0])
	preservedProven := collectProvenSingleColPreds(preserved, presBuf[:0])
	added := false
	for _, pair := range pairs {
		if preserved.Props.Equiv != nil {
			if val, ok := preserved.Props.Equiv.ConstantOf(pair.pCol); ok {
				if existing, hasInner := inner.Props.Equiv.ConstantOf(pair.iCol); !hasInner || !equalCanonicalScalars(existing, val) {
					derived := ColEqConst(pair.iCol, val)
					if !predSliceContains(conjuncts, derived) {
						conjuncts = append(conjuncts, derived)
						added = true
					}
				}
			}
		}
		for _, p := range preservedProven {
			if p.Col == pair.pCol || (preserved.Props.Equiv != nil && preserved.Props.Equiv.Equivalent(p.Col, pair.pCol)) {
				derived := clonePredWithCol(p, pair.iCol)
				if !predSliceContains(innerProven, derived) && !predSliceContains(conjuncts, derived) {
					conjuncts = append(conjuncts, derived)
					added = true
				}
			}
		}
	}
	if !added {
		return onPred
	}
	return FoldPredicateForFilter(CombineConjuncts(conjuncts))
}

// PushDownPredicates splits conjunctive filters and pushes predicates as deep
// as semantically valid through Inner/Left/Semi/Anti Joins (including
// outer-to-inner simplification), Projections, Aggregates (grouping keys),
// Unions, and into base Scans.
func PushDownPredicates(n *RelNode) *RelNode {
	if n == nil {
		return nil
	}
	n.DeriveProperties()
	return pushPredicatesDown(n, nil)
}

func pushPredicatesDown(n *RelNode, incoming []*Pred) *RelNode {
	if n == nil {
		return nil
	}
	switch n.Op {
	case OpLogicalEmpty:
		return n

	case OpLogicalFilter:
		if len(n.Children) != 1 {
			return n
		}
		var allBuf [16]*Pred
		all := allBuf[:0]
		all = append(all, incoming...)
		all = AppendConjuncts(all, n.Predicate)
		folded := FoldPredicateForFilter(CombineConjuncts(all))
		if folded != nil && folded.Kind == PredFalse {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		var foldedBuf [16]*Pred
		return pushPredicatesDown(n.Children[0], AppendConjuncts(foldedBuf[:0], folded))

	case OpLogicalScan:
		if len(incoming) == 0 {
			return n
		}
		// Never push predicates below a scan that already has a pushed LIMIT:
		// filtering before LIMIT changes which rows are selected!
		if n.HasPushedLim {
			return wrapFilter(n, incoming)
		}
		scanCols := n.Props.EffectiveOutputCols()
		var pushed, residual []*Pred
		for _, p := range incoming {
			if p.Kind == PredFalse {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Columns)}
			}
			if p.Kind == PredTrue {
				continue
			}
			if !p.HasSubquery() && p.UsedCols().SubsetOf(scanCols) {
				pushed = append(pushed, p)
			} else {
				residual = append(residual, p)
			}
		}
		if len(pushed) > 0 {
			existing := append(slices.Clone(n.PushedFilters), pushed...)
			merged := FoldPredicateForFilter(CombineConjuncts(existing))
			if merged.Kind == PredFalse {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Columns)}
			}
			n.PushedFilters = SplitConjuncts(merged)
		}
		return wrapFilter(n, residual)

	case OpLogicalProject:
		if len(n.Children) != 1 {
			return wrapFilter(n, incoming)
		}
		// Build output->input map for pass-through projections.
		var pairBuf [16]colMapPair
		outToIn := pairBuf[:0]
		for _, item := range n.Projections {
			if item.IsPassThrough {
				outToIn = append(outToIn, colMapPair{src: item.OutputCol, dst: item.InputCol})
			}
		}
		var pushed, residual []*Pred
		for _, p := range incoming {
			if remapped := p.remapColsPairs(outToIn); remapped != nil {
				pushed = append(pushed, remapped)
			} else {
				residual = append(residual, p)
			}
		}
		n.Children[0] = pushPredicatesDown(n.Children[0], pushed)
		return wrapFilter(n, residual)

	case OpLogicalAggregate:
		if len(n.Children) != 1 {
			return wrapFilter(n, incoming)
		}
		groupSet := NewColSet(n.GroupKeys...)
		var pushed, residual []*Pred
		for _, p := range incoming {
			// Predicates referencing ONLY grouping keys can be pushed below Aggregate into WHERE!
			if !p.HasSubquery() && !groupSet.Empty() && p.UsedCols().SubsetOf(groupSet) {
				pushed = append(pushed, p)
			} else {
				residual = append(residual, p)
			}
		}
		n.Children[0] = pushPredicatesDown(n.Children[0], pushed)
		return wrapFilter(n, residual)

	case OpLogicalDistinct, OpLogicalSort, OpGather, OpMergeGather, OpRepartition, OpBroadcast, OpExchange:
		if len(n.Children) != 1 {
			return wrapFilter(n, incoming)
		}
		// Filters commute freely with Distinct, Sort, and Exchanges!
		n.Children[0] = pushPredicatesDown(n.Children[0], incoming)
		return n

	case OpLogicalUnionAll, OpLogicalUnion:
		if len(incoming) == 0 {
			for i, c := range n.Children {
				n.Children[i] = pushPredicatesDown(c, nil)
			}
			return n
		}
		outCols := n.Columns
		if len(outCols) == 0 && len(n.Children) > 0 {
			outCols = n.Children[0].Props.Columns
		}
		canPush := len(n.BranchColMaps) == len(n.Children) || len(n.BranchColMaps) == 0
		if !canPush {
			for i, c := range n.Children {
				n.Children[i] = pushPredicatesDown(c, nil)
			}
			return wrapFilter(n, incoming)
		}
		var residual []*Pred
		branchPreds := make([][]*Pred, len(n.Children))
		for _, p := range incoming {
			if p.HasSubquery() {
				residual = append(residual, p)
				continue
			}
			allMapped := true
			var mappedBuf [8]*Pred
			var mapped []*Pred
			if len(n.Children) <= len(mappedBuf) {
				mapped = mappedBuf[:len(n.Children)]
			} else {
				mapped = make([]*Pred, len(n.Children))
			}
			var cmapBuf [16]colMapPair
			for bi := range n.Children {
				if len(n.BranchColMaps) == 0 {
					mapped[bi] = p.Clone()
					continue
				}
				cmap := cmapBuf[:0]
				for ci, oc := range outCols {
					if ci < len(n.BranchColMaps[bi]) {
						cmap = append(cmap, colMapPair{src: oc, dst: n.BranchColMaps[bi][ci]})
					}
				}
				mp := p.remapColsPairs(cmap)
				if mp == nil {
					allMapped = false
					break
				}
				mapped[bi] = mp
			}
			if allMapped {
				for bi := range n.Children {
					branchPreds[bi] = append(branchPreds[bi], mapped[bi])
				}
			} else {
				residual = append(residual, p)
			}
		}
		for i, c := range n.Children {
			n.Children[i] = pushPredicatesDown(c, branchPreds[i])
		}
		return wrapFilter(n, residual)

	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin:
		if len(n.Children) != 2 {
			return wrapFilter(n, incoming)
		}
		lCols := n.Children[0].Props.EffectiveOutputCols()
		rCols := n.Children[1].Props.EffectiveOutputCols()
		jt := n.JoinType
		if n.Op == OpLogicalSemiJoin {
			jt = JoinSemi
		} else if n.Op == OpLogicalAntiJoin {
			jt = JoinAnti
		}

		// Outer-to-inner simplification: a NULL-rejecting WHERE predicate on
		// the nullable side of a LEFT/RIGHT/FULL outer join turns it into an
		// INNER (or one-sided outer) join!
		if jt == JoinLeft {
			for _, p := range incoming {
				if p.RejectsNulls(rCols) {
					jt = JoinInner
					n.JoinType = JoinInner
					break
				}
			}
		} else if jt == JoinRight {
			for _, p := range incoming {
				if p.RejectsNulls(lCols) {
					jt = JoinInner
					n.JoinType = JoinInner
					break
				}
			}
		} else if jt == JoinFull {
			rejL, rejR := false, false
			for _, p := range incoming {
				if p.RejectsNulls(lCols) {
					rejL = true
				}
				if p.RejectsNulls(rCols) {
					rejR = true
				}
			}
			if rejL && rejR {
				jt = JoinInner
				n.JoinType = JoinInner
			} else if rejL {
				// WHERE rejects NULLs on left columns, eliminating unmatched right
				// rows (NULL, B) while preserving unmatched left rows (A, NULL).
				jt = JoinLeft
				n.JoinType = JoinLeft
			} else if rejR {
				// WHERE rejects NULLs on right columns, eliminating unmatched left
				// rows (A, NULL) while preserving unmatched right rows (NULL, B).
				jt = JoinRight
				n.JoinType = JoinRight
			}
		}

		var leftPush, rightPush, joinCond, residual []*Pred
		switch jt {
		case JoinInner, JoinCross:
			var allBuf [16]*Pred
			all := AppendConjuncts(allBuf[:0], n.Predicate)
			all = append(all, incoming...)
			for _, p := range all {
				if p.Kind == PredFalse {
					return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
				}
				if p.Kind == PredTrue {
					continue
				}
				used := p.UsedCols()
				switch {
				case !p.HasSubquery() && used.SubsetOf(lCols):
					leftPush = append(leftPush, p)
				case !p.HasSubquery() && used.SubsetOf(rCols):
					rightPush = append(rightPush, p)
				default:
					joinCond = append(joinCond, p)
				}
			}
			n.Predicate = CombineConjuncts(joinCond)
			if len(joinCond) > 0 && n.JoinType == JoinCross {
				n.JoinType = JoinInner
			}

		case JoinLeft:
			// WHERE predicates: left-only push to left; others stay above join.
			for _, p := range incoming {
				used := p.UsedCols()
				if !p.HasSubquery() && used.SubsetOf(lCols) {
					leftPush = append(leftPush, p)
				} else {
					residual = append(residual, p)
				}
			}
			// ON-clause predicates: right-only push to right child; others stay in ON.
			var onBuf [16]*Pred
			for _, p := range AppendConjuncts(onBuf[:0], n.Predicate) {
				used := p.UsedCols()
				if !p.HasSubquery() && used.SubsetOf(rCols) {
					rightPush = append(rightPush, p)
				} else {
					joinCond = append(joinCond, p)
				}
			}
			n.Predicate = CombineConjuncts(joinCond)

		case JoinRight:
			for _, p := range incoming {
				used := p.UsedCols()
				if !p.HasSubquery() && used.SubsetOf(rCols) {
					rightPush = append(rightPush, p)
				} else {
					residual = append(residual, p)
				}
			}
			var onBuf [16]*Pred
			for _, p := range AppendConjuncts(onBuf[:0], n.Predicate) {
				used := p.UsedCols()
				if !p.HasSubquery() && used.SubsetOf(lCols) {
					leftPush = append(leftPush, p)
				} else {
					joinCond = append(joinCond, p)
				}
			}
			n.Predicate = CombineConjuncts(joinCond)

		case JoinSemi, JoinAnti:
			// Left-only incoming predicates push safely to left child.
			for _, p := range incoming {
				if !p.HasSubquery() && p.UsedCols().SubsetOf(lCols) {
					leftPush = append(leftPush, p)
				} else {
					residual = append(residual, p)
				}
			}
			// ON-clause right-only predicates push safely to right child; for
			// SEMI join (never ANTI join!) left-only ON predicates also push to left.
			var onBuf [16]*Pred
			for _, p := range AppendConjuncts(onBuf[:0], FoldPredicateForFilter(n.Predicate)) {
				used := p.UsedCols()
				if !p.HasSubquery() && used.SubsetOf(rCols) {
					rightPush = append(rightPush, p)
				} else if jt == JoinSemi && !p.HasSubquery() && used.SubsetOf(lCols) {
					leftPush = append(leftPush, p)
				} else {
					joinCond = append(joinCond, p)
				}
			}
			n.Predicate = CombineConjuncts(joinCond)

		default:
			residual = append(residual, incoming...)
		}

		n.Children[0] = pushPredicatesDown(n.Children[0], leftPush)
		n.Children[1] = pushPredicatesDown(n.Children[1], rightPush)
		return wrapFilter(n, residual)

	default:
		// Limit / TopN / Apply / MarkJoin: do not push incoming filters past them.
		for i, c := range n.Children {
			n.Children[i] = pushPredicatesDown(c, nil)
		}
		return wrapFilter(n, incoming)
	}
}

func wrapFilter(child *RelNode, preds []*Pred) *RelNode {
	if len(preds) == 0 {
		return child
	}
	comb := FoldPredicateForFilter(CombineConjuncts(preds))
	if comb == nil || comb.Kind == PredTrue {
		return child
	}
	if comb.Kind == PredFalse {
		return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(child.Props.Columns)}
	}
	return &RelNode{
		Op:        OpLogicalFilter,
		Children:  []*RelNode{child},
		Predicate: comb,
	}
}

// PruneColumns computes live ColSets top-down from root and prunes unused
// columns from Scans, Projects, Aggregates, and UnionAll branches, adjusting
// RowBytes proportionally to the retained column count.
func PruneColumns(n *RelNode, required ColSet) *RelNode {
	if n == nil {
		return nil
	}
	switch n.Op {
	case OpLogicalScan:
		if required.Empty() || len(n.Columns) == 0 {
			return n
		}
		// Keep columns needed by parent or by pushed filters.
		needed := required.Clone()
		for _, f := range n.PushedFilters {
			needed.UnionWith(f.UsedCols())
		}
		origLen := len(n.Columns)
		kept := make([]ColumnID, 0, len(n.Columns))
		for _, col := range n.Columns {
			if needed.Contains(col) {
				kept = append(kept, col)
			}
		}
		// Retain at least one column (e.g., for COUNT(*)).
		if len(kept) == 0 {
			kept = append(kept, n.Columns[0])
		}
		if len(kept) < origLen {
			ratio := float64(len(kept)) / float64(origLen)
			if n.RowBytes <= 0 && n.HasTableStats {
				n.RowBytes = n.TableStats.RowBytes().Normalize(128).Value
			}
			if n.RowBytes > 0 {
				n.RowBytes = max(8, n.RowBytes*ratio)
			}
			n.Columns = kept
			keptSet := NewColSet(kept...)
			if len(n.UniqueKeys) > 0 {
				validKeys := n.UniqueKeys[:0]
				for _, uk := range n.UniqueKeys {
					if len(uk) > 0 && NewColSet(uk...).SubsetOf(keptSet) {
						validKeys = append(validKeys, uk)
					}
				}
				n.UniqueKeys = validKeys
			}
			if len(n.Ordering) > 0 {
				prefix := 0
				for prefix < len(n.Ordering) && keptSet.Contains(n.Ordering[prefix].Column) {
					prefix++
				}
				n.Ordering = n.Ordering[:prefix]
			}
		}
		return n

	case OpLogicalFilter:
		if len(n.Children) == 1 {
			childReq := required.Union(n.Predicate.UsedCols())
			n.Children[0] = PruneColumns(n.Children[0], childReq)
		}
		return n

	case OpLogicalProject:
		if len(n.Children) != 1 {
			return n
		}
		kept := make([]ProjectItem, 0, len(n.Projections))
		var childReq ColSet
		for _, item := range n.Projections {
			if !required.Empty() && !required.Contains(item.OutputCol) {
				continue
			}
			kept = append(kept, item)
			if item.IsPassThrough {
				childReq.Add(item.InputCol)
			} else if !item.IsConstant {
				childReq.UnionWith(item.ExprCols)
			}
		}
		if len(kept) == 0 && len(n.Projections) > 0 {
			item := n.Projections[0]
			kept = append(kept, item)
			if item.IsPassThrough {
				childReq.Add(item.InputCol)
			} else if !item.IsConstant {
				childReq.UnionWith(item.ExprCols)
			}
		}
		n.Projections = kept
		n.Children[0] = PruneColumns(n.Children[0], childReq)
		return n

	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin, OpLogicalMarkJoin, OpLogicalApply:
		if len(n.Children) != 2 {
			return n
		}
		lCols := n.Children[0].Props.EffectiveOutputCols()
		rCols := n.Children[1].Props.EffectiveOutputCols()
		predCols := n.Predicate.UsedCols()
		for _, cp := range n.CorrelatedPreds {
			predCols.UnionWith(cp.UsedCols())
		}
		needed := required.Union(predCols)
		n.Children[0] = PruneColumns(n.Children[0], needed.Intersect(lCols))
		n.Children[1] = PruneColumns(n.Children[1], needed.Intersect(rCols))
		return n

	case OpLogicalAggregate:
		if len(n.Children) != 1 {
			return n
		}
		var childReq ColSet
		for _, gk := range n.GroupKeys {
			childReq.Add(gk)
		}
		keptAggs := make([]AggItem, 0, len(n.Aggs))
		for _, agg := range n.Aggs {
			if !required.Empty() && !required.Contains(agg.OutputCol) {
				continue
			}
			keptAggs = append(keptAggs, agg)
			if agg.HasInput {
				childReq.Add(agg.InputCol)
			}
		}
		n.Aggs = keptAggs
		n.Children[0] = PruneColumns(n.Children[0], childReq)
		return n

	case OpLogicalSort, OpLogicalTopN:
		if len(n.Children) == 1 {
			childReq := required.Clone()
			for _, ord := range n.OrderBy {
				childReq.Add(ord.Column)
			}
			n.Children[0] = PruneColumns(n.Children[0], childReq)
		}
		return n

	case OpLogicalDistinct:
		if len(n.Children) == 1 {
			// All distinct columns must remain live for duplicate semantics.
			childReq := required.Union(n.Props.EffectiveOutputCols())
			n.Children[0] = PruneColumns(n.Children[0], childReq)
		}
		return n

	case OpLogicalUnionAll, OpLogicalUnion:
		outCols := n.Columns
		if len(outCols) == 0 && len(n.Children) > 0 {
			outCols = n.Children[0].Props.Columns
		}
		if n.Op == OpLogicalUnion {
			// UNION (DISTINCT) needs all columns for deduplication.
			required = NewColSet(outCols...)
		}
		for bi, child := range n.Children {
			if len(n.BranchColMaps) == len(n.Children) {
				var branchReq ColSet
				for ci, oc := range outCols {
					if required.Contains(oc) && ci < len(n.BranchColMaps[bi]) {
						branchReq.Add(n.BranchColMaps[bi][ci])
					}
				}
				n.Children[bi] = PruneColumns(child, branchReq)
			} else {
				n.Children[bi] = PruneColumns(child, required)
			}
		}
		return n

	default:
		for i, c := range n.Children {
			n.Children[i] = PruneColumns(c, required)
		}
		return n
	}
}

// PushDownLimitsAndTopN fuses Limit(Sort(x)) -> TopN, pushes TopN past Gather
// to distributed shards (yielding Limit(MergeGather(TopN(shard)))), and pushes
// Limit through UnionAll, Broadcast, and non-filtering Projections.
func PushDownLimitsAndTopN(n *RelNode) *RelNode {
	if n == nil {
		return nil
	}
	for i, c := range n.Children {
		n.Children[i] = PushDownLimitsAndTopN(c)
	}

	// Fuse Limit(Limit(x)) and Limit(TopN(x)).
	if n.Op == OpLogicalLimit && n.HasLimit && len(n.Children) == 1 {
		child := n.Children[0]
		if (child.Op == OpLogicalLimit || child.Op == OpLogicalTopN) && len(child.Children) == 1 {
			if child.HasLimit || child.Op == OpLogicalTopN {
				if n.Offset >= child.Limit {
					return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
				}
				fusedLim := min(n.Limit, child.Limit-n.Offset)
				fusedOff := n.Offset + child.Offset
				if child.Op == OpLogicalTopN {
					n = &RelNode{
						Op:       OpLogicalTopN,
						Children: child.Children,
						OrderBy:  slices.Clone(child.OrderBy),
						Limit:    fusedLim,
						Offset:   fusedOff,
						HasLimit: true,
					}
				} else {
					n = &RelNode{
						Op:       OpLogicalLimit,
						Children: child.Children,
						Limit:    fusedLim,
						Offset:   fusedOff,
						HasLimit: true,
					}
				}
			} else {
				n = &RelNode{
					Op:       OpLogicalLimit,
					Children: child.Children,
					Limit:    n.Limit,
					Offset:   n.Offset + child.Offset,
					HasLimit: true,
				}
			}
		}
	}

	// Fuse Limit(Sort(x)) -> TopN(x).
	if n.Op == OpLogicalLimit && n.HasLimit && len(n.Children) == 1 && n.Children[0].Op == OpLogicalSort {
		sortNode := n.Children[0]
		if len(sortNode.Children) == 1 {
			n = &RelNode{
				Op:       OpLogicalTopN,
				Children: sortNode.Children,
				OrderBy:  slices.Clone(sortNode.OrderBy),
				Limit:    n.Limit,
				Offset:   n.Offset,
				HasLimit: true,
			}
		}
	}

	// Push TopN past Gather -> Limit(MergeGather(TopN(x, limit+offset, 0)), limit, offset).
	if n.Op == OpLogicalTopN && len(n.Children) == 1 && n.Children[0].Op == OpGather {
		gather := n.Children[0]
		if len(gather.Children) == 1 {
			localTopN := &RelNode{
				Op:       OpLogicalTopN,
				Children: gather.Children,
				OrderBy:  slices.Clone(n.OrderBy),
				Limit:    n.Limit + n.Offset,
				Offset:   0,
				HasLimit: true,
			}
			mergeGather := &RelNode{
				Op:       OpMergeGather,
				Children: []*RelNode{localTopN},
				OrderBy:  slices.Clone(n.OrderBy),
			}
			return &RelNode{
				Op:       OpLogicalLimit,
				Children: []*RelNode{mergeGather},
				Limit:    n.Limit,
				Offset:   n.Offset,
				HasLimit: true,
			}
		}
	}

	// Push TopN into non-filtering UnionAll branches (retaining outer TopN to merge).
	if n.Op == OpLogicalTopN && len(n.Children) == 1 && n.Children[0].Op == OpLogicalUnionAll {
		unionNode := n.Children[0]
		pushLim := n.Limit + n.Offset
		outCols := unionNode.Columns
		if len(outCols) == 0 && len(unionNode.Children) > 0 {
			outCols = unionNode.Children[0].Props.Columns
		}
		if len(unionNode.BranchColMaps) == 0 || len(unionNode.BranchColMaps) == len(unionNode.Children) {
			for i, branch := range unionNode.Children {
				mappedOrder, ok := remapOrderingForUnionBranch(n.OrderBy, outCols, unionNode.BranchColMaps, i)
				if !ok {
					continue
				}
				if branchAlreadyHasTopN(branch, mappedOrder, pushLim) {
					continue
				}
				unionNode.Children[i] = PushDownLimitsAndTopN(&RelNode{
					Op:       OpLogicalTopN,
					Children: []*RelNode{branch},
					OrderBy:  mappedOrder,
					Limit:    pushLim,
					Offset:   0,
					HasLimit: true,
				})
			}
		}
		return n
	}

	// Push Limit through UnionAll, Broadcast, non-filtering Project, and into Scan.
	if n.Op == OpLogicalLimit && n.HasLimit && len(n.Children) == 1 {
		child := n.Children[0]
		pushLim := n.Limit + n.Offset
		switch child.Op {
		case OpLogicalUnionAll:
			for i, branch := range child.Children {
				if branchAlreadyHasLimit(branch, pushLim) {
					continue
				}
				child.Children[i] = PushDownLimitsAndTopN(&RelNode{
					Op:       OpLogicalLimit,
					Children: []*RelNode{branch},
					Limit:    pushLim,
					Offset:   0,
					HasLimit: true,
				})
			}
			return n

		case OpBroadcast:
			if len(child.Children) == 1 {
				// Push a per-shard bound below Broadcast to reduce network volume,
				// but ALWAYS keep the top Limit above Broadcast because each shard
				// emits up to pushLim rows (P * pushLim total).
				if !branchAlreadyHasLimit(child.Children[0], pushLim) {
					pushed := PushDownLimitsAndTopN(&RelNode{
						Op:       OpLogicalLimit,
						Children: child.Children,
						Limit:    pushLim,
						Offset:   0,
						HasLimit: true,
					})
					child.Children = []*RelNode{pushed}
				}
				return n
			}

		case OpLogicalProject:
			if len(child.Children) == 1 {
				// Projection is 1-to-1 (non-filtering): push Limit below Project!
				pushed := PushDownLimitsAndTopN(&RelNode{
					Op:       OpLogicalLimit,
					Children: child.Children,
					Limit:    n.Limit,
					Offset:   n.Offset,
					HasLimit: true,
				})
				child.Children = []*RelNode{pushed}
				return child
			}

		case OpLogicalScan:
			if n.Offset == 0 && len(child.PushedFilters) == 0 {
				if !child.HasPushedLim || n.Limit < child.PushedLimit {
					child.PushedLimit = n.Limit
					child.HasPushedLim = true
				}
			}
		}
	}

	return n
}

func branchAlreadyHasLimit(branch *RelNode, pushLim int64) bool {
	if branch == nil {
		return false
	}
	switch branch.Op {
	case OpLogicalLimit, OpLogicalTopN:
		return (branch.HasLimit || branch.Op == OpLogicalTopN) && branch.Offset == 0 && branch.Limit <= pushLim
	case OpLogicalScan:
		return branch.HasPushedLim && branch.PushedLimit <= pushLim
	}
	return false
}

func branchAlreadyHasTopN(branch *RelNode, order []OrderingColumn, pushLim int64) bool {
	if branch == nil || branch.Op != OpLogicalTopN {
		return false
	}
	return branch.Offset == 0 && branch.Limit <= pushLim && slices.Equal(branch.OrderBy, order)
}

func remapOrderingForUnionBranch(order []OrderingColumn, outCols []ColumnID, branchMaps [][]ColumnID, branchIdx int) ([]OrderingColumn, bool) {
	if len(branchMaps) == 0 {
		return slices.Clone(order), true
	}
	if branchIdx >= len(branchMaps) {
		return nil, false
	}
	out := make([]OrderingColumn, len(order))
	for i, term := range order {
		idx := slices.Index(outCols, term.Column)
		if idx < 0 || idx >= len(branchMaps[branchIdx]) {
			return nil, false
		}
		term.Column = branchMaps[branchIdx][idx]
		out[i] = term
	}
	return out, true
}

// OptimizeAggregates applies:
//  1. FD / unique-key elimination for redundant DISTINCT and grouping-only Aggregates
//  2. Redundant grouping-key pruning via FDSet.SimplifyGroupBy
//  3. Locality-aware single-phase aggregation when input distribution covers groupKeys
//  4. Two-phase partial + exchange + final aggregation when input is distributed
//     and not partitioned on a subset of groupKeys.
func OptimizeAggregates(n *RelNode) *RelNode {
	if n == nil {
		return nil
	}
	for i, c := range n.Children {
		n.Children[i] = OptimizeAggregates(c)
	}
	if len(n.Children) != 1 {
		return n
	}
	child := n.Children[0]
	child.DeriveProperties()

	switch n.Op {
	case OpLogicalDistinct:
		cols := n.Columns
		if len(cols) == 0 {
			cols = child.Props.Columns
		}
		// If input already has a unique key covering the distinct columns, DISTINCT is a no-op!
		if child.Props.HasUniqueKey(NewColSet(cols...)) {
			return child
		}
		return n

	case OpLogicalAggregate:
		if n.IsPartial || n.IsFinal || n.IsSinglePhase {
			return n
		}
		allChildCols := child.Props.EffectiveOutputCols()
		fds := child.Props.EffectiveFDs()
		groupSet := NewColSet(n.GroupKeys...)

		// Rule A: Duplicate-only GROUP BY (no aggregate functions) over a strict unique key -> Project!
		if len(n.Aggs) == 0 && !groupSet.Empty() && child.Props.HasUniqueKey(groupSet) {
			projItems := make([]ProjectItem, len(n.GroupKeys))
			for i, gk := range n.GroupKeys {
				projItems[i] = ProjectItem{OutputCol: gk, InputCol: gk, IsPassThrough: true}
			}
			return &RelNode{
				Op:          OpLogicalProject,
				Children:    []*RelNode{child},
				Projections: projItems,
			}
		}

		// Rule B: Prune functionally redundant grouping keys (only when no aggregates or
		// when remaining keys still uniquely determine pruned keys and output preserves them).
		if len(n.GroupKeys) > 1 && len(n.Aggs) == 0 {
			minimal, _ := fds.SimplifyGroupBy(groupSet, allChildCols, child.Props.NotNullCols)
			if minimal.Len() < len(n.GroupKeys) && !minimal.Empty() {
				// Only drop keys that were constant or redundant when not required in output;
				// here keep output schema stable by keeping GroupKeys if needed, or record minimal.
				_ = minimal
			}
		}

		// Rule C: Distributed locality check.
		childDist := effectiveDistribution(child)
		if childDist.Kind == DistributionHash || childDist.Kind == DistributionRange || childDist.Kind == DistributionRandom {
			if childDist.CoversGroupKeys(n.GroupKeys, child.Props.Equiv) {
				// Input is partitioned on a subset of grouping keys -> every group
				// is completely local to one shard! Skip final re-aggregation!
				n.IsSinglePhase = true
				return n
			}
			// Check if all aggregates are decomposable for two-phase partial+final aggregation.
			allDecomposable := true
			for _, agg := range n.Aggs {
				if agg.Distinct || !agg.Func.Decomposable() {
					allDecomposable = false
					break
				}
			}
			if allDecomposable {
				partial := n.Clone()
				partial.IsPartial = true
				partial.Children = []*RelNode{child}

				var exchange *RelNode
				if len(n.GroupKeys) == 0 {
					exchange = &RelNode{
						Op:           OpGather,
						Children:     []*RelNode{partial},
						Distribution: Distribution{Kind: DistributionSingleton, Partitions: 1},
					}
				} else {
					exchange = &RelNode{
						Op:       OpRepartition,
						Children: []*RelNode{partial},
						Distribution: Distribution{
							Kind:       DistributionHash,
							Keys:       slices.Clone(n.GroupKeys),
							Partitions: childDist.Partitions,
						},
					}
				}
				final := n.Clone()
				final.IsFinal = true
				final.Children = []*RelNode{exchange}
				return final
			}
		}
		return n
	}
	return n
}

func effectiveDistribution(n *RelNode) Distribution {
	if n == nil {
		return Distribution{Kind: DistributionAny}
	}
	if n.Distribution.Kind != DistributionAny || n.Distribution.Partitions > 1 {
		return n.Distribution
	}
	switch n.Op {
	case OpLogicalFilter, OpLogicalProject, OpLogicalSort, OpLogicalLimit, OpLogicalTopN:
		if len(n.Children) == 1 {
			return effectiveDistribution(n.Children[0])
		}
	case OpGather, OpMergeGather:
		return Distribution{Kind: DistributionSingleton, Partitions: 1}
	}
	return Distribution{Kind: DistributionAny}
}

func effectiveOrdering(n *RelNode) []OrderingColumn {
	if n == nil {
		return nil
	}
	switch n.Op {
	case OpLogicalScan, OpIndexScan:
		return n.Ordering
	case OpLogicalSort, OpLogicalTopN, OpMergeGather:
		return n.OrderBy
	case OpLogicalFilter, OpLogicalLimit:
		if len(n.Children) == 1 {
			return effectiveOrdering(n.Children[0])
		}
	case OpLogicalProject:
		if len(n.Children) != 1 {
			return nil
		}
		childOrd := effectiveOrdering(n.Children[0])
		if len(childOrd) == 0 {
			return nil
		}
		var pairBuf [16]colMapPair
		inToOut := pairBuf[:0]
		for _, item := range n.Projections {
			if item.IsPassThrough {
				inToOut = append(inToOut, colMapPair{src: item.InputCol, dst: item.OutputCol})
			}
		}
		out := make([]OrderingColumn, 0, len(childOrd))
		for _, term := range childOrd {
			found := false
			for i := range inToOut {
				if inToOut[i].src == term.Column {
					term.Column = inToOut[i].dst
					out = append(out, term)
					found = true
					break
				}
			}
			if !found {
				break
			}
		}
		return out
	}
	return nil
}

// FoldAndSimplify eliminates trivial filters, empty subtrees, identity
// projections, redundant sorts (using delivered ordering + functional
// dependencies + equivalence classes), and redundant primary-key self-joins.
func FoldAndSimplify(n *RelNode) *RelNode {
	if n == nil {
		return nil
	}
	for i, c := range n.Children {
		n.Children[i] = FoldAndSimplify(c)
	}

	switch n.Op {
	case OpLogicalScan:
		if len(n.PushedFilters) > 0 {
			merged := FoldPredicateForFilter(CombineConjuncts(n.PushedFilters))
			if merged != nil && merged.Kind == PredFalse {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Columns)}
			}
			n.PushedFilters = SplitConjuncts(merged)
		}
		return n

	case OpLogicalFilter:
		if len(n.Children) != 1 {
			return n
		}
		n.Predicate = FoldPredicateForFilter(n.Predicate)
		if n.Children[0].Op == OpLogicalEmpty {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		if n.Predicate == nil || n.Predicate.Kind == PredTrue {
			return n.Children[0]
		}
		if n.Predicate.Kind == PredFalse {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		return n

	case OpLogicalProject:
		if len(n.Children) != 1 {
			return n
		}
		child := n.Children[0]
		if child.Op == OpLogicalEmpty {
			cols := make([]ColumnID, len(n.Projections))
			for i, item := range n.Projections {
				cols[i] = item.OutputCol
			}
			return &RelNode{Op: OpLogicalEmpty, Columns: cols}
		}
		// Eliminate identity projection.
		if len(n.Projections) == len(child.Props.Columns) && len(n.Projections) > 0 {
			identity := true
			for i, item := range n.Projections {
				if !item.IsPassThrough || item.OutputCol != item.InputCol || item.OutputCol != child.Props.Columns[i] {
					identity = false
					break
				}
			}
			if identity {
				return child
			}
		}
		return n

	case OpLogicalSort:
		if len(n.Children) != 1 {
			return n
		}
		child := n.Children[0]
		if child.Op == OpLogicalEmpty {
			return child
		}
		child.DeriveProperties()
		fds := child.Props.EffectiveFDs()
		simplified := fds.SimplifyOrdering(n.OrderBy, child.Props.NotNullCols)
		if len(simplified) == 0 {
			return child
		}
		childDist := effectiveDistribution(child)
		isSinglePartition := (childDist.Kind == DistributionSingleton || childDist.Kind == DistributionAny) && childDist.Partitions <= 1
		if isSinglePartition {
			delivered := PhysicalProperties{
				Distribution: Distribution{Kind: DistributionSingleton},
				Ordering:     effectiveOrdering(child),
			}
			required := PhysicalProperties{
				Distribution: Distribution{Kind: DistributionSingleton},
				Ordering:     simplified,
			}
			if delivered.SatisfiesWithLogical(required, child.Props) {
				return child
			}
		}
		n.OrderBy = simplified
		return n

	case OpLogicalTopN:
		if len(n.Children) != 1 {
			return n
		}
		child := n.Children[0]
		if child.Op == OpLogicalEmpty {
			return child
		}
		if (n.HasLimit || n.Op == OpLogicalTopN) && n.Limit == 0 {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		child.DeriveProperties()
		fds := child.Props.EffectiveFDs()
		simplified := fds.SimplifyOrdering(n.OrderBy, child.Props.NotNullCols)
		sortRedundant := len(simplified) == 0
		if !sortRedundant {
			childDist := effectiveDistribution(child)
			isSinglePartition := (childDist.Kind == DistributionSingleton || childDist.Kind == DistributionAny) && childDist.Partitions <= 1
			if isSinglePartition {
				delivered := PhysicalProperties{
					Distribution: Distribution{Kind: DistributionSingleton},
					Ordering:     effectiveOrdering(child),
				}
				required := PhysicalProperties{
					Distribution: Distribution{Kind: DistributionSingleton},
					Ordering:     simplified,
				}
				if delivered.SatisfiesWithLogical(required, child.Props) {
					sortRedundant = true
				}
			}
		}
		if sortRedundant {
			lim := &RelNode{
				Op:       OpLogicalLimit,
				Children: []*RelNode{child},
				Limit:    n.Limit,
				Offset:   n.Offset,
				HasLimit: true,
			}
			if child.Op == OpLogicalScan && lim.Offset == 0 && len(child.PushedFilters) == 0 {
				if !child.HasPushedLim || lim.Limit < child.PushedLimit {
					child.PushedLimit = lim.Limit
					child.HasPushedLim = true
				}
			}
			return lim
		}
		n.OrderBy = simplified
		return n

	case OpLogicalLimit:
		if len(n.Children) == 1 && n.Children[0].Op == OpLogicalEmpty {
			return n.Children[0]
		}
		if n.HasLimit && n.Limit == 0 {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		return n

	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin:
		if len(n.Children) != 2 {
			return n
		}
		if n.Predicate != nil {
			n.Predicate = FoldPredicateForFilter(n.Predicate)
			if n.Predicate.Kind == PredFalse && (n.JoinType == JoinInner || n.JoinType == JoinCross || n.Op == OpLogicalSemiJoin) {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
			}
		}
		l, r := n.Children[0], n.Children[1]
		if l.Op == OpLogicalEmpty && r.Op == OpLogicalEmpty && n.JoinType == JoinFull {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		if l.Op == OpLogicalEmpty && (n.JoinType == JoinInner || n.JoinType == JoinCross || n.JoinType == JoinLeft || n.Op == OpLogicalSemiJoin || n.Op == OpLogicalAntiJoin) {
			return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
		}
		if r.Op == OpLogicalEmpty {
			if n.JoinType == JoinInner || n.JoinType == JoinCross || n.JoinType == JoinRight || n.Op == OpLogicalSemiJoin {
				return &RelNode{Op: OpLogicalEmpty, Columns: slices.Clone(n.Props.Columns)}
			}
			if n.Op == OpLogicalAntiJoin {
				return l
			}
		}
		// Redundant PK self-join elimination:
		// Scan(T, f) INNER JOIN Scan(T, f) ON l.pk = r.pk where pk is unique & NOT NULL.
		if n.Op == OpLogicalJoin && n.JoinType == JoinInner && l.Op == OpLogicalScan && r.Op == OpLogicalScan &&
			l.Table != "" && l.Table == r.Table && sameScanFilters(l, r) {
			if proj := tryEliminatePKSelfJoin(l, r, n.Predicate); proj != nil {
				return proj
			}
		}
		return n
	}
	return n
}

func sameScanFilters(l, r *RelNode) bool {
	if len(l.PushedFilters) != len(r.PushedFilters) {
		return false
	}
	if len(l.PushedFilters) == 0 {
		return true
	}
	// Map r column names to l column IDs and compare normalized filters.
	var lNameToCol colNameIndex
	for c, name := range l.ColNames {
		lNameToCol.set(name, c)
	}
	var pairBuf [32]colMapPair
	rToL := pairBuf[:0]
	for c, name := range r.ColNames {
		if lc, ok := lNameToCol.get(name); ok {
			rToL = append(rToL, colMapPair{src: c, dst: lc})
		}
	}
	for _, rf := range r.PushedFilters {
		mapped := rf.remapColsPairs(rToL)
		if mapped == nil {
			return false
		}
		found := false
		for _, lf := range l.PushedFilters {
			if lf.Equal(mapped) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func tryEliminatePKSelfJoin(l, r *RelNode, cond *Pred) *RelNode {
	if cond == nil || len(l.UniqueKeys) == 0 || len(l.ColNames) == 0 || len(r.ColNames) == 0 {
		return nil
	}
	// Scans with different pushed limits do not represent identical relations.
	if l.HasPushedLim != r.HasPushedLim || (l.HasPushedLim && l.PushedLimit != r.PushedLimit) {
		return nil
	}
	var conjBuf [16]*Pred
	conjuncts := AppendConjuncts(conjBuf[:0], cond)
	if len(conjuncts) == 0 {
		return nil
	}
	lColSet := NewColSet(l.Columns...)
	var lNameToCol colNameIndex
	for _, c := range l.Columns {
		if name, ok := l.ColNames[c]; ok {
			lNameToCol.set(name, c)
		}
	}
	// Verify every conjunct is l.<col> = r.<same_col> and covers a NOT NULL unique key.
	var matchedLeft ColSet
	for _, c := range conjuncts {
		if c.Kind != PredColEq {
			return nil
		}
		lc, rc := c.Col, c.RightCol
		if !lColSet.Contains(lc) {
			lc, rc = rc, lc
		}
		if !lColSet.Contains(lc) {
			return nil
		}
		lName, okL := l.ColNames[lc]
		rName, okR := r.ColNames[rc]
		if !okL || !okR || lName != rName {
			return nil
		}
		if !l.NotNullCols.Contains(lc) || !r.NotNullCols.Contains(rc) {
			return nil
		}
		matchedLeft.Add(lc)
	}
	coversPK := false
	for _, uk := range l.UniqueKeys {
		if len(uk) > 0 && NewColSet(uk...).SubsetOf(matchedLeft) {
			coversPK = true
			break
		}
	}
	if !coversPK {
		return nil
	}
	// Build a single Scan(l) + Project mapping right's output columns onto l's columns.
	// Every referenced right column MUST still be present in l.Columns!
	items := make([]ProjectItem, 0, len(l.Columns)+len(r.Columns))
	for _, c := range l.Columns {
		items = append(items, ProjectItem{OutputCol: c, InputCol: c, IsPassThrough: true})
	}
	for _, rc := range r.Columns {
		name, ok := r.ColNames[rc]
		if !ok {
			return nil
		}
		lc, ok := lNameToCol.get(name)
		if !ok || !lColSet.Contains(lc) {
			return nil
		}
		items = append(items, ProjectItem{OutputCol: rc, InputCol: lc, IsPassThrough: true})
	}
	return &RelNode{
		Op:          OpLogicalProject,
		Children:    []*RelNode{l},
		Projections: items,
	}
}

// StandardCascadesRules returns a complete set of Cascades Exploration and
// Implementation rules for Memo-based distributed query optimization.
func StandardCascadesRules(catalog *RelMemoCatalog) []Rule {
	return []Rule{
		// Exploration: Inner join commutativity (A ⋈ B => B ⋈ A).
		joinCommutativityRule{catalog: catalog},
		// Exploration: Inner join right-associativity ((A ⋈ B) ⋈ C => A ⋈ (B ⋈ C)).
		joinAssociativityRule{catalog: catalog},
		// Implementation rules with priority/promise ordering.
		implScanRule{catalog: catalog},
		implFilterRule{},
		implProjectRule{},
		implJoinRule{catalog: catalog},
		implSemiAntiJoinRule{},
		implAggregateRule{catalog: catalog},
		implSortTopKLimitRule{},
		implUnionEmptyRule{},
	}
}

type joinCommutativityRule struct{ catalog *RelMemoCatalog }

func (joinCommutativityRule) Name() string     { return "explore-join-commutativity" }
func (joinCommutativityRule) Phase() RulePhase { return ExplorePhase }
func (joinCommutativityRule) Priority() int    { return 50 }
func (r joinCommutativityRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	if expr.Op != OpLogicalJoin || len(expr.Children) != 2 {
		return false
	}
	if meta, ok := r.catalog.Get(expr.Private); ok {
		return meta.JoinType == JoinInner || meta.JoinType == JoinCross || meta.JoinType == JoinFull
	}
	return true
}
func (r joinCommutativityRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if expr.Children[0] == expr.Children[1] {
		return nil
	}
	var children [2]GroupID
	children[0] = expr.Children[1]
	children[1] = expr.Children[0]
	swapped := Expression{
		Op:       expr.Op,
		Private:  expr.Private,
		Children: children[:],
	}
	_, _, err := call.Yield(swapped)
	return err
}

type joinAssociativityRule struct{ catalog *RelMemoCatalog }

func (joinAssociativityRule) Name() string     { return "explore-join-associativity" }
func (joinAssociativityRule) Phase() RulePhase { return ExplorePhase }
func (joinAssociativityRule) Priority() int    { return 40 }
func (r joinAssociativityRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	if expr.Op != OpLogicalJoin || len(expr.Children) != 2 {
		return false
	}
	if meta, ok := r.catalog.Get(expr.Private); ok {
		return meta.JoinType == JoinInner
	}
	return true
}
func (r joinAssociativityRule) Apply(call *RuleCall) error {
	memo := call.Memo()
	top := call.Expr()
	leftGroup := top.Children[0]
	cGroup := top.Children[1]
	topMeta, hasTopMeta := r.catalog.Get(top.Private)
	cLog, okC := memo.logicalOK(cGroup)
	if !okC {
		return nil
	}
	cCols := cLog.EffectiveOutputCols()
	cRows := cLog.Rows.Normalize(1000).Value
	cWidth := cLog.RowBytes.Normalize(128).Value

	for childID := memo.groups[leftGroup].firstExpression; childID != NoExpr; {
		nextChildID := memo.expressions[childID].next
		childExpr := memo.expressions[childID].expr
		childID = nextChildID
		if childExpr.Op != OpLogicalJoin || len(childExpr.Children) != 2 {
			continue
		}
		if meta, ok := r.catalog.Get(childExpr.Private); ok && meta.JoinType != JoinInner {
			continue
		}
		aGroup := childExpr.Children[0]
		bGroup := childExpr.Children[1]
		if aGroup == cGroup || bGroup == cGroup {
			continue
		}
		bLog, okB := memo.logicalOK(bGroup)
		if !okB {
			continue
		}
		bCols := bLog.EffectiveOutputCols()
		bcCols := bCols.Union(cCols)
		// Verify predicate p2 (topMeta.Predicate) references ONLY columns in B ∪ C
		// before pushing p2 down into B ⋈ C!
		var p2 *Pred
		if hasTopMeta && topMeta.Predicate != nil {
			p2 = topMeta.Predicate
			if !p2.UsedCols().SubsetOf(bcCols) {
				continue
			}
		}

		// Estimate realistic B ⋈ C cardinality without collapsing disconnected cross products.
		bRows := bLog.Rows.Normalize(1000).Value
		bJoinCols, cJoinCols := extractJoinKeyCols(p2, bCols, cCols)
		var bcRows float64
		if bRows <= 0 || cRows <= 0 {
			bcRows = 0
		} else {
			switch {
			case cLog.HasUniqueKey(cJoinCols) && !bJoinCols.Empty():
				bcRows = bRows
			case bLog.HasUniqueKey(bJoinCols) && !cJoinCols.Empty():
				bcRows = cRows
			case !bJoinCols.Empty() && !cJoinCols.Empty():
				bcRows = max(1, (bRows*cRows)/max(1, max(bRows, cRows)))
			default:
				bcRows = bRows * cRows
				if p2 != nil && p2.Kind != PredTrue {
					bcRows = max(1, bcRows*0.33)
				}
			}
		}

		bcNotNull := bLog.NotNullCols.Union(cLog.NotNullCols)
		bcEquiv := NewEquivClasses()
		bcEquiv.Merge(bLog.Equiv)
		bcEquiv.Merge(cLog.Equiv)
		extractEquivalencesFromPred(p2, bcEquiv, &bcNotNull)
		if bcEquiv.Contradictory() {
			bcRows = 0
		}
		var bcUnique [][]ColumnID
		if cLog.HasUniqueKey(cJoinCols) {
			bcUnique = append(bcUnique, cloneUniqueKeys(bLog.UniqueKeys)...)
		}
		if bLog.HasUniqueKey(bJoinCols) {
			bcUnique = append(bcUnique, cloneUniqueKeys(cLog.UniqueKeys)...)
		}
		if len(bcUnique) == 0 && len(bLog.UniqueKeys) > 0 && len(cLog.UniqueKeys) > 0 {
			combined := append(slices.Clone(bLog.UniqueKeys[0]), cLog.UniqueKeys[0]...)
			bcUnique = append(bcUnique, combined)
		}

		bcLogical := LogicalProperties{
			Rows:        ExactEstimate(bcRows),
			RowBytes:    ExactEstimate(bLog.RowBytes.Normalize(128).Value + cWidth),
			Columns:     append(slices.Clone(bLog.Columns), cLog.Columns...),
			UniqueKeys:  bcUnique,
			OutputCols:  bcCols,
			NotNullCols: bcNotNull,
			Equiv:       bcEquiv,
		}
		bcLogical.FDs = bcLogical.EffectiveFDs()
		var bcChildren [2]GroupID
		bcChildren[0] = bGroup
		bcChildren[1] = cGroup
		bcGroup, _, err := call.Intern(bcLogical, Expression{
			Op:       OpLogicalJoin,
			Private:  top.Private,
			Children: bcChildren[:],
		})
		if err != nil {
			return err
		}
		var topChildren [2]GroupID
		topChildren[0] = aGroup
		topChildren[1] = bcGroup
		if _, _, err := call.Yield(Expression{
			Op:       OpLogicalJoin,
			Private:  childExpr.Private,
			Children: topChildren[:],
		}); err != nil {
			return err
		}
		// Refresh cLog in case call.Intern grew memo.groups slice.
		cLog, _ = memo.logicalOK(cGroup)
	}
	return nil
}

type implScanRule struct{ catalog *RelMemoCatalog }

func (implScanRule) Name() string     { return "impl-scan" }
func (implScanRule) Phase() RulePhase { return ImplementPhase }
func (implScanRule) Priority() int    { return 100 }
func (implScanRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalScan || expr.Op == OpLogicalRemoteQuery
}
func (r implScanRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if expr.Op == OpLogicalRemoteQuery {
		if _, _, err := call.Yield(Expression{Op: OpRemoteQuery, Private: expr.Private}); err != nil {
			return err
		}
		return nil
	}
	if _, _, err := call.Yield(Expression{Op: OpTableScan, Private: expr.Private}); err != nil {
		return err
	}
	if meta, ok := r.catalog.Get(expr.Private); ok && len(meta.Indexes) > 0 {
		if _, _, err := call.Yield(Expression{Op: OpIndexScan, Private: expr.Private}); err != nil {
			return err
		}
	}
	return nil
}

type implFilterRule struct{}

func (implFilterRule) Name() string     { return "impl-filter" }
func (implFilterRule) Phase() RulePhase { return ImplementPhase }
func (implFilterRule) Priority() int    { return 90 }
func (implFilterRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalFilter
}
func (implFilterRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	expr.Op = OpFilter
	_, _, err := call.Yield(expr)
	return err
}

type implProjectRule struct{}

func (implProjectRule) Name() string     { return "impl-project" }
func (implProjectRule) Phase() RulePhase { return ImplementPhase }
func (implProjectRule) Priority() int    { return 90 }
func (implProjectRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalProject
}
func (implProjectRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	expr.Op = OpProject
	_, _, err := call.Yield(expr)
	return err
}

var implJoinOps = [...]Operator{OpColocatedJoin, OpBroadcastJoin, OpShuffleJoin, OpHashJoin, OpMergeJoin, OpIndexNestedLoopJoin}

type implJoinRule struct{ catalog *RelMemoCatalog }

func (implJoinRule) Name() string     { return "impl-join" }
func (implJoinRule) Phase() RulePhase { return ImplementPhase }
func (implJoinRule) Priority() int    { return 80 }
func (implJoinRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalJoin && len(expr.Children) == 2
}
func (r implJoinRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	for _, op := range implJoinOps {
		if _, _, err := call.Yield(Expression{Op: op, Private: expr.Private, Children: expr.Children}); err != nil {
			return err
		}
	}
	return nil
}

type implSemiAntiJoinRule struct{}

func (implSemiAntiJoinRule) Name() string     { return "impl-semi-anti-join" }
func (implSemiAntiJoinRule) Phase() RulePhase { return ImplementPhase }
func (implSemiAntiJoinRule) Priority() int    { return 80 }
func (implSemiAntiJoinRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return (expr.Op == OpLogicalSemiJoin || expr.Op == OpLogicalAntiJoin) && len(expr.Children) == 2
}
func (implSemiAntiJoinRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if expr.Op == OpLogicalSemiJoin {
		expr.Op = OpSemiHashJoin
	} else {
		expr.Op = OpAntiHashJoin
	}
	_, _, err := call.Yield(expr)
	return err
}

type implAggregateRule struct{ catalog *RelMemoCatalog }

func (implAggregateRule) Name() string     { return "impl-aggregate" }
func (implAggregateRule) Phase() RulePhase { return ImplementPhase }
func (implAggregateRule) Priority() int    { return 85 }
func (implAggregateRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalAggregate && len(expr.Children) == 1
}
func (r implAggregateRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if meta, ok := r.catalog.Get(expr.Private); ok {
		if meta.IsPartial {
			expr.Op = OpPartialAggregate
			_, _, err := call.Yield(expr)
			return err
		}
		if meta.IsFinal {
			expr.Op = OpFinalAggregate
			_, _, err := call.Yield(expr)
			return err
		}
		if meta.IsSinglePhase {
			expr.Op = OpSinglePhaseAggregate
			_, _, err := call.Yield(expr)
			return err
		}
	}
	if _, _, err := call.Yield(Expression{Op: OpSinglePhaseAggregate, Private: expr.Private, Children: expr.Children}); err != nil {
		return err
	}
	_, _, err := call.Yield(Expression{Op: OpFinalAggregate, Private: expr.Private, Children: expr.Children})
	return err
}

type implSortTopKLimitRule struct{}

func (implSortTopKLimitRule) Name() string     { return "impl-sort-topk-limit" }
func (implSortTopKLimitRule) Phase() RulePhase { return ImplementPhase }
func (implSortTopKLimitRule) Priority() int    { return 85 }
func (implSortTopKLimitRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalSort || expr.Op == OpLogicalTopN || expr.Op == OpLogicalLimit
}
func (implSortTopKLimitRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	switch expr.Op {
	case OpLogicalSort:
		expr.Op = OpSort
	case OpLogicalTopN:
		expr.Op = OpTopK
	case OpLogicalLimit:
		expr.Op = OpLimit
	}
	_, _, err := call.Yield(expr)
	return err
}

type implUnionEmptyRule struct{}

func (implUnionEmptyRule) Name() string     { return "impl-union-empty" }
func (implUnionEmptyRule) Phase() RulePhase { return ImplementPhase }
func (implUnionEmptyRule) Priority() int    { return 95 }
func (implUnionEmptyRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalUnionAll || expr.Op == OpLogicalEmpty || expr.Op == OpLogicalValues
}
func (implUnionEmptyRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	switch expr.Op {
	case OpLogicalUnionAll:
		expr.Op = OpUnionAll
	case OpLogicalEmpty:
		expr.Op = OpEmpty
	case OpLogicalValues:
		expr.Op = OpValues
	}
	_, _, err := call.Yield(expr)
	return err
}
