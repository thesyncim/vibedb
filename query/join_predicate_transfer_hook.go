package query

// PredicateTransferPlan captures a validated multi-way inner equijoin
// Bloom-DAG transfer plan attached to an optimized relationJoinExecPlan.
type PredicateTransferPlan struct {
	RelCount int
	Edges    []PTJoinEdge
	Info     JoinGraphSOTAInfo
	DAG      *PredicateTransferDAG
}

// Apply runs the 2-pass Forward + Backward blocked-Bloom semi-join transfer
// over rels[rel][col][row] with optional SQL NULL flags nulls[rel][col][row].
func (p *PredicateTransferPlan) Apply(rels [][][]int64, nulls [][][]bool) PTTransferResult {
	if p == nil || p.DAG == nil {
		return PTTransferResult{}
	}
	return p.DAG.TransferWithNulls(rels, nulls)
}

// PredicateTransferPlan returns the Bloom-DAG predicate transfer plan attached
// to s's optimized multi-way inner equijoin prefix, or nil when ineligible.
func (s *Statement) PredicateTransferPlan() *PredicateTransferPlan {
	if s == nil || s.nested == nil || s.nested.relationJoin == nil {
		return nil
	}
	plan := s.nested.relationJoin.execPlan
	if plan == nil {
		return nil
	}
	return plan.predicateTransfer
}

// buildPredicateTransferPlan constructs a PredicateTransferPlan for a connected
// multi-way (3+ relations) inner equijoin prefix. Returns nil for 2-way joins,
// outer joins, disconnected graphs, or keys with invalid column positions.
func buildPredicateTransferPlan(prefixLen int, allKeys []prefixJoinKeyInfo) *PredicateTransferPlan {
	if prefixLen < 3 || prefixLen > 255 || len(allKeys) < 2 {
		return nil
	}
	ptEdges := make([]PTJoinEdge, 0, len(allKeys))
	cboEdges := make([]CBOJoinEdge, 0, len(allKeys))
	for _, ki := range allKeys {
		if ki.left.root || ki.right.root ||
			ki.left.column < 0 || ki.right.column < 0 ||
			ki.leftSrc < 0 || ki.leftSrc >= prefixLen ||
			ki.rightSrc < 0 || ki.rightSrc >= prefixLen ||
			ki.leftSrc == ki.rightSrc {
			return nil
		}
		ptEdges = append(ptEdges, PTJoinEdge{
			LeftRel:  ki.leftSrc,
			RightRel: ki.rightSrc,
			LeftCol:  ki.left.column,
			RightCol: ki.right.column,
		})
		cboEdges = append(cboEdges, CBOJoinEdge{
			Left:       uint8(ki.leftSrc),
			Right:      uint8(ki.rightSrc),
			LeftColID:  uint32(ki.left.column),
			RightColID: uint32(ki.right.column),
			EquiJoin:   true,
		})
	}
	info := AnalyzeJoinGraphSOTA(cboEdges, prefixLen)
	if !info.IsConnected || !info.UsePredicateTransfer {
		return nil
	}
	return &PredicateTransferPlan{
		RelCount: prefixLen,
		Edges:    ptEdges,
		Info:     info,
		DAG:      NewPredicateTransferDAG(prefixLen, ptEdges),
	}
}
