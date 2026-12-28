package planner

import "slices"

type colMapPair struct {
	src ColumnID
	dst ColumnID
}

// DeriveProperties computes bottom-up LogicalProperties (OutputCols,
// NotNullCols, OuterRefs, UniqueKeys, FDs, EquivClasses, Rows, RowBytes) for n
// and its entire subtree.
func (n *RelNode) DeriveProperties() LogicalProperties {
	if n == nil {
		return LogicalProperties{}
	}
	for _, c := range n.Children {
		c.DeriveProperties()
	}
	var p LogicalProperties
	switch n.Op {
	case OpLogicalEmpty:
		p.Columns = slices.Clone(n.Columns)
		p.OutputCols = NewColSet(n.Columns...)
		p.Rows = ExactEstimate(0)
		p.RowBytes = ExactEstimate(max(1, n.RowBytes))
		p.Equiv = NewEquivClasses()

	case OpLogicalScan, OpTableScan, OpIndexScan, OpRemoteQuery, OpLogicalRemoteQuery:
		p.Columns = slices.Clone(n.Columns)
		p.OutputCols = NewColSet(n.Columns...)
		p.NotNullCols = n.NotNullCols.Clone()
		p.UniqueKeys = cloneUniqueKeys(n.UniqueKeys)
		rows := n.EstRows
		if rows <= 0 && n.HasTableStats {
			rows = n.TableStats.Rows().Normalize(1000).Value
		}
		if rows <= 0 {
			rows = 1000
		}
		width := n.RowBytes
		if width <= 0 && n.HasTableStats {
			width = n.TableStats.RowBytes().Normalize(128).Value
		}
		if width <= 0 {
			width = max(16, float64(len(n.Columns))*16)
		}
		p.Equiv = NewEquivClasses()
		sel := 1.0
		if len(n.PushedFilters) > 0 {
			sel = n.estimateConjunctSelectivity(n.PushedFilters, p.Equiv, &p.NotNullCols)
			if p.Equiv.Contradictory() || sel == 0 {
				rows = 0
			} else {
				rows = max(1, rows*sel)
			}
		}
		if n.HasPushedLim && float64(n.PushedLimit) < rows {
			rows = float64(n.PushedLimit)
		}
		p.Rows = ExactEstimate(rows)
		p.RowBytes = ExactEstimate(width)
		p.populateEffectiveFDs()

	case OpLogicalFilter:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p = cloneLogicalProperties(cp)
		if p.Equiv == nil {
			p.Equiv = NewEquivClasses()
		}
		var conjBuf [16]Pred
		conjuncts := AppendConjuncts(conjBuf[:0], n.Predicate)
		sel := n.Children[0].estimateConjunctSelectivity(conjuncts, p.Equiv, &p.NotNullCols)
		if p.Equiv.Contradictory() || sel == 0 || (n.Predicate != nil && n.Predicate.Kind == PredFalse) {
			p.Rows = ExactEstimate(0)
		} else {
			p.Rows = ExactEstimate(max(1, cp.Rows.Value*sel))
		}
		// Compute outer references: columns used in predicate that are not in child output.
		used := n.Predicate.UsedCols()
		p.OuterRefs = cp.OuterRefs.Union(used.Difference(cp.EffectiveOutputCols()))
		p.populateEffectiveFDs()

	case OpLogicalProject:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p.Rows = cp.Rows
		p.Columns = make([]ColumnID, len(n.Projections))
		var outCols ColSet
		var notNull ColSet
		var usedFromChild ColSet
		var pairBuf [16]colMapPair
		inToOut := pairBuf[:0]
		setInToOut := func(src, dst ColumnID) {
			for i := range inToOut {
				if inToOut[i].src == src {
					inToOut[i].dst = dst
					return
				}
			}
			inToOut = append(inToOut, colMapPair{src: src, dst: dst})
		}
		getInToOut := func(src ColumnID) (ColumnID, bool) {
			for i := range inToOut {
				if inToOut[i].src == src {
					return inToOut[i].dst, true
				}
			}
			return 0, false
		}
		var fds FDSet
		equiv := NewEquivClasses()
		for i, item := range n.Projections {
			p.Columns[i] = item.OutputCol
			outCols.Add(item.OutputCol)
			if item.IsConstant {
				fds.AddConstant(item.OutputCol)
				equiv.AddConstant(item.OutputCol, item.ConstantJSON)
				if item.ConstantJSON != "null" {
					notNull.Add(item.OutputCol)
				}
			} else if item.IsPassThrough {
				usedFromChild.Add(item.InputCol)
				setInToOut(item.InputCol, item.OutputCol)
				if cp.NotNullCols.Contains(item.InputCol) {
					notNull.Add(item.OutputCol)
				}
			} else {
				usedFromChild.UnionWith(item.ExprCols)
			}
		}
		// Propagate unique keys whose columns are all preserved via pass-through.
		for _, key := range cp.UniqueKeys {
			remapped := make([]ColumnID, 0, len(key))
			ok := true
			for _, k := range key {
				if outC, exists := getInToOut(k); exists {
					remapped = append(remapped, outC)
				} else {
					ok = false
					break
				}
			}
			if ok && len(remapped) > 0 {
				p.UniqueKeys = append(p.UniqueKeys, remapped)
			}
		}
		if cp.Equiv != nil {
			projected := cp.Equiv.Project(usedFromChild)
			if projected != nil {
				for i := range projected.classes {
					cls := &projected.classes[i]
					var first ColumnID
					hasFirst := false
					cls.Members.ForEach(func(inC ColumnID) bool {
						if outC, ok := getInToOut(inC); ok {
							if !hasFirst {
								first = outC
								hasFirst = true
								if cls.HasConstant {
									equiv.AddConstant(outC, cls.ConstantJSON)
								}
							} else {
								equiv.AddEquality(first, outC)
							}
						}
						return true
					})
				}
			}
		}
		childColCount := max(1, cp.EffectiveOutputCols().Len())
		widthRatio := float64(max(1, len(n.Projections))) / float64(childColCount)
		if widthRatio > 1 {
			widthRatio = 1
		}
		p.RowBytes = ExactEstimate(max(8, cp.RowBytes.Value*widthRatio))
		p.OutputCols = outCols
		p.NotNullCols = notNull
		p.OuterRefs = cp.OuterRefs.Union(usedFromChild.Difference(cp.EffectiveOutputCols()))
		p.Equiv = equiv
		p.FDs = fds
		p.populateEffectiveFDs()

	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin, OpLogicalMarkJoin, OpLogicalApply:
		if len(n.Children) < 2 {
			break
		}
		lp, rp := n.Children[0].Props, n.Children[1].Props
		lCols := lp.EffectiveOutputCols()
		rCols := rp.EffectiveOutputCols()
		jt := n.JoinType
		if n.Op == OpLogicalSemiJoin {
			jt = JoinSemi
		} else if n.Op == OpLogicalAntiJoin {
			jt = JoinAnti
		} else if n.Op == OpLogicalMarkJoin {
			jt = JoinMark
		}
		p.Equiv = NewEquivClasses()
		switch jt {
		case JoinSemi, JoinAnti:
			p.Columns = slices.Clone(lp.Columns)
			p.OutputCols = lCols.Clone()
			p.NotNullCols = lp.NotNullCols.Clone()
			p.UniqueKeys = cloneUniqueKeys(lp.UniqueKeys)
			p.RowBytes = lp.RowBytes
			p.Equiv.Merge(lp.Equiv)
			if jt == JoinSemi {
				p.Rows = ExactEstimate(min(lp.Rows.Value, max(1, lp.Rows.Value*0.5)))
			} else {
				p.Rows = ExactEstimate(max(1, lp.Rows.Value*0.5))
			}
		case JoinMark:
			cols := make([]ColumnID, len(lp.Columns)+1)
			copy(cols, lp.Columns)
			cols[len(lp.Columns)] = n.MarkCol
			p.Columns = cols
			p.OutputCols = lCols.Union(NewColSet(n.MarkCol))
			p.NotNullCols = lp.NotNullCols.Clone()
			p.UniqueKeys = cloneUniqueKeys(lp.UniqueKeys)
			p.RowBytes = ExactEstimate(lp.RowBytes.Value + 8)
			p.Equiv.Merge(lp.Equiv)
			p.Rows = lp.Rows
		default:
			cols := make([]ColumnID, len(lp.Columns)+len(rp.Columns))
			copy(cols, lp.Columns)
			copy(cols[len(lp.Columns):], rp.Columns)
			p.Columns = cols
			p.OutputCols = lCols.Union(rCols)
			p.RowBytes = ExactEstimate(lp.RowBytes.Value + rp.RowBytes.Value)
			switch jt {
			case JoinInner, JoinCross:
				p.NotNullCols = lp.NotNullCols.Union(rp.NotNullCols)
				p.Equiv.Merge(lp.Equiv)
				p.Equiv.Merge(rp.Equiv)
				n.Predicate.extractEquivalences(p.Equiv, &p.NotNullCols)
			case JoinLeft:
				p.NotNullCols = lp.NotNullCols.Clone()
				p.Equiv.Merge(lp.Equiv)
			case JoinRight:
				p.NotNullCols = rp.NotNullCols.Clone()
				p.Equiv.Merge(rp.Equiv)
			case JoinFull:
				// Neither side is guaranteed non-null or equivalent.
			}
			// Unique key propagation through joins:
			// If right join key is unique on right, left's unique keys remain unique!
			leftJoinCols, rightJoinCols := n.Predicate.joinKeySets(lCols, rCols)
			rightKeyUnique := rp.HasUniqueKey(rightJoinCols)
			leftKeyUnique := lp.HasUniqueKey(leftJoinCols)
			p.UniqueKeys = propagateJoinUniqueKeys(lp, rp, jt, leftKeyUnique, rightKeyUnique)
			// Cardinality estimation respecting PK-FK unique keys.
			estRows := estimateJoinBaseRows(lp.Rows.Value, rp.Rows.Value, leftKeyUnique, rightKeyUnique, leftJoinCols, rightJoinCols)
			if jt == JoinLeft {
				estRows = max(lp.Rows.Value, estRows)
			} else if jt == JoinRight {
				estRows = max(rp.Rows.Value, estRows)
			} else if jt == JoinFull {
				estRows = max(lp.Rows.Value+rp.Rows.Value-min(lp.Rows.Value, rp.Rows.Value), estRows)
			}
			if p.Equiv.Contradictory() && jt == JoinInner {
				estRows = 0
			}
			p.Rows = ExactEstimate(estRows)
		}
		used := n.Predicate.UsedCols()
		for i := range n.CorrelatedPreds {
			used.UnionWith(n.CorrelatedPreds[i].UsedCols())
		}
		avail := lCols.Union(rCols)
		p.OuterRefs = lp.OuterRefs.Union(rp.OuterRefs).Union(used.Difference(avail))
		if n.Op == OpLogicalApply {
			// Apply binds left columns for the right child's outer references.
			p.OuterRefs = p.OuterRefs.Difference(lCols)
		}
		p.populateEffectiveFDs()

	case OpLogicalAggregate:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p.Columns = make([]ColumnID, 0, len(n.GroupKeys)+len(n.Aggs))
		for _, gk := range n.GroupKeys {
			p.Columns = append(p.Columns, gk)
			p.OutputCols.Add(gk)
			if cp.NotNullCols.Contains(gk) {
				p.NotNullCols.Add(gk)
			}
		}
		for _, agg := range n.Aggs {
			p.Columns = append(p.Columns, agg.OutputCol)
			p.OutputCols.Add(agg.OutputCol)
			if agg.Func == AggCount || agg.Func == AggCountDistinct {
				p.NotNullCols.Add(agg.OutputCol)
			}
		}
		if len(n.GroupKeys) == 0 {
			p.Rows = ExactEstimate(1)
		} else {
			p.UniqueKeys = [][]ColumnID{slices.Clone(n.GroupKeys)}
			estGroups := cp.Rows.Value
			if !cp.HasUniqueKey(NewColSet(n.GroupKeys...)) {
				estGroups = max(1, cp.Rows.Value*0.2)
			}
			p.Rows = ExactEstimate(estGroups)
		}
		p.RowBytes = ExactEstimate(max(16, float64(len(p.Columns))*16))
		if cp.Equiv != nil {
			p.Equiv = cp.Equiv.Project(NewColSet(n.GroupKeys...))
		}
		p.OuterRefs = cp.OuterRefs.Clone()
		p.populateEffectiveFDs()

	case OpLogicalDistinct:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p = cloneLogicalProperties(cp)
		cols := n.Columns
		if len(cols) == 0 {
			cols = cp.Columns
		}
		p.Columns = slices.Clone(cols)
		p.OutputCols = NewColSet(cols...)
		if !cp.HasUniqueKey(p.OutputCols) {
			p.UniqueKeys = append(p.UniqueKeys, slices.Clone(cols))
			p.Rows = ExactEstimate(max(1, cp.Rows.Value*0.5))
		}
		p.populateEffectiveFDs()

	case OpLogicalSort, OpGather, OpMergeGather, OpRepartition, OpBroadcast, OpExchange:
		if len(n.Children) > 0 {
			p = cloneLogicalProperties(n.Children[0].Props)
		}

	case OpLogicalLimit, OpLogicalTopN, OpLimit, OpTopK:
		if len(n.Children) > 0 {
			p = cloneLogicalProperties(n.Children[0].Props)
			if n.HasLimit || n.Op == OpLogicalTopN || n.Op == OpTopK {
				if float64(n.Limit) < p.Rows.Value {
					p.Rows = ExactEstimate(float64(n.Limit))
				}
			}
		}

	case OpLogicalUnion, OpLogicalUnionAll, OpUnionAll:
		if len(n.Children) == 0 {
			break
		}
		p.Columns = slices.Clone(n.Columns)
		if len(p.Columns) == 0 {
			p.Columns = slices.Clone(n.Children[0].Props.Columns)
		}
		p.OutputCols = NewColSet(p.Columns...)
		totalRows := 0.0
		maxBytes := 0.0
		for i, c := range n.Children {
			totalRows += c.Props.Rows.Value
			if c.Props.RowBytes.Value > maxBytes {
				maxBytes = c.Props.RowBytes.Value
			}
			p.OuterRefs.UnionWith(c.Props.OuterRefs)
			if i == 0 {
				p.NotNullCols = c.Props.NotNullCols.Intersect(p.OutputCols)
			} else {
				p.NotNullCols = p.NotNullCols.Intersect(c.Props.NotNullCols)
			}
		}
		if n.Op == OpLogicalUnion {
			totalRows = max(1, totalRows*0.8)
			p.UniqueKeys = [][]ColumnID{slices.Clone(p.Columns)}
		}
		p.Rows = ExactEstimate(totalRows)
		p.RowBytes = ExactEstimate(max(16, maxBytes))
		p.populateEffectiveFDs()
	}
	n.Props = p
	return p
}

func propagateJoinUniqueKeys(lp, rp LogicalProperties, jt JoinType, leftKeyUnique, rightKeyUnique bool) [][]ColumnID {
	var keys [][]ColumnID
	if rightKeyUnique && (jt == JoinInner || jt == JoinLeft) {
		keys = append(keys, cloneUniqueKeys(lp.UniqueKeys)...)
	}
	if leftKeyUnique && (jt == JoinInner || jt == JoinRight) {
		keys = append(keys, cloneUniqueKeys(rp.UniqueKeys)...)
	}
	if len(keys) == 0 && len(lp.UniqueKeys) > 0 && len(rp.UniqueKeys) > 0 && jt == JoinInner {
		keys = append(keys, append(slices.Clone(lp.UniqueKeys[0]), rp.UniqueKeys[0]...))
	}
	return keys
}

func estimateJoinBaseRows(lRows, rRows float64, leftKeyUnique, rightKeyUnique bool, lJoin, rJoin ColSet) float64 {
	switch {
	case rightKeyUnique && !lJoin.Empty():
		return lRows
	case leftKeyUnique && !rJoin.Empty():
		return rRows
	case !lJoin.Empty() && !rJoin.Empty():
		return max(1, (lRows*rRows)/max(1, max(lRows, rRows)))
	default:
		return lRows * rRows
	}
}

func (p *Pred) extractEquivalences(eq *EquivClasses, notNull *ColSet) {
	if p == nil {
		return
	}
	var conjBuf [16]Pred
	flat := AppendConjuncts(conjBuf[:0], p)
	for i := range flat {
		c := &flat[i]
		switch c.Kind {
		case PredEq:
			if !isNullScalarJSON(c.ValueJSON) {
				if c.ValueJSON != "" {
					eq.AddConstant(c.Col, c.ValueJSON)
				}
				notNull.Add(c.Col)
			}
		case PredColEq:
			eq.AddEquality(c.Col, c.RightCol)
			notNull.Add(c.Col)
			notNull.Add(c.RightCol)
		case PredIsNotNull:
			notNull.Add(c.Col)
		case PredNeq, PredLt, PredLte, PredGt, PredGte, PredLike:
			if !isNullScalarJSON(c.ValueJSON) {
				notNull.Add(c.Col)
			}
		case PredIn:
			notNull.Add(c.Col)
		case PredColCmp:
			notNull.Add(c.Col)
			notNull.Add(c.RightCol)
		}
	}
}

func (p *Pred) joinKeySets(lCols, rCols ColSet) (ColSet, ColSet) {
	var leftKeys, rightKeys ColSet
	if p == nil {
		return leftKeys, rightKeys
	}
	var conjBuf [16]Pred
	flat := AppendConjuncts(conjBuf[:0], p)
	for i := range flat {
		c := &flat[i]
		if c.Kind != PredColEq {
			continue
		}
		if lCols.Contains(c.Col) && rCols.Contains(c.RightCol) {
			leftKeys.Add(c.Col)
			rightKeys.Add(c.RightCol)
		} else if rCols.Contains(c.Col) && lCols.Contains(c.RightCol) {
			rightKeys.Add(c.Col)
			leftKeys.Add(c.RightCol)
		}
	}
	return leftKeys, rightKeys
}
