package planner

import "slices"

// JoinIndexInfo describes an index on a base relation eligible for Index
// Nested-Loop / Lookup Join.
type JoinIndexInfo struct {
	Name        string
	Columns     []string
	Unique      bool
	Selectivity float64
}

// JoinRelationSpec describes one base relation in a join hypergraph, including
// statistics, local filters, distribution, unique keys, and available indexes.
type JoinRelationSpec struct {
	Name         string
	Stats        JoinTableStats
	HasStats     bool
	TableStat    TableStatistic
	HasTableStat bool
	Filters      []JoinFilterHint
	RowBytes     float64
	Distribution Distribution
	DistKeyCols  []string
	ShardCount   uint32
	UniqueKeys   [][]string
	Indexes      []JoinIndexInfo
	Ordering     []string
}

// ConflictRule encodes a Moerkotte & Neumann (SIGMOD 2013) CD-C conflict rule
// From -> To on a join hyperedge: whenever any relation in From appears in the
// join's inputs (S1 ∪ S2), ALL relations in To must also appear in (S1 ∪ S2).
type ConflictRule struct {
	From RelMask
	To   RelMask
}

// JoinHyperedge represents one binary or multi-table hyperedge in a join
// hypergraph, supporting Inner, Left, Right, Full, Semi, Anti, and Cross joins.
type JoinHyperedge struct {
	Left               RelMask
	Right              RelMask
	JoinType           JoinType
	Predicates         []JoinEdgeInput
	TES                RelMask
	ConflictRules      []ConflictRule
	NullRejectingLeft  bool
	NullRejectingRight bool
}

// JoinHypergraph is the complete input to PlanJoinTree.
type JoinHypergraph struct {
	Relations         []JoinRelationSpec
	Edges             []JoinHyperedge
	Config            CostConfig
	Objective         Objective
	DPhypMaxRelations int
	MaxCsgCmpPairs    int
}

// JoinInputTree represents an initial authored operator tree (supporting
// arbitrary inner, outer, semi, and anti joins) from which BuildHypergraphFromTree
// computes exact CD-C conflict rules and TES hyperedges.
type JoinInputTree struct {
	IsLeaf             bool
	RelIdx             int
	JoinType           JoinType
	Left               *JoinInputTree
	Right              *JoinInputTree
	Predicates         []JoinEdgeInput
	NullRejectingLeft  bool
	NullRejectingRight bool
}

// BuildHypergraphFromTree converts an authored join operator tree with mixed
// Inner, Left, Right, Full, Semi, and Anti joins into a JoinHypergraph with
// exact Moerkotte & Neumann CD-C conflict rules and TES sets.
func BuildHypergraphFromTree(relations []JoinRelationSpec, root *JoinInputTree) JoinHypergraph {
	hg := JoinHypergraph{
		Relations: relations,
		Config:    DefaultCostConfig(),
		Objective: DefaultObjective(),
	}
	if root == nil {
		return hg
	}
	type recordedOp struct {
		joinType          JoinType
		nullRejectingLeft bool
		leftRels          RelMask
		rightRels         RelMask
	}
	type subInfo struct {
		rels     RelMask
		opsStart uint32
		opsLen   uint32
	}
	var opsSlab []recordedOp
	var build func(*JoinInputTree) subInfo
	build = func(opB *JoinInputTree) subInfo {
		if opB == nil {
			return subInfo{}
		}
		if opB.IsLeaf {
			var mask RelMask
			if opB.RelIdx >= 0 && opB.RelIdx < 64 {
				mask = SingletonRel(opB.RelIdx)
			}
			return subInfo{rels: mask}
		}
		lInfo := build(opB.Left)
		rInfo := build(opB.Right)

		// Syntactic Eligibility Set (SES): relations directly referenced by predicates.
		var sesLeft, sesRight RelMask
		for _, p := range opB.Predicates {
			for _, rel := range [...]int{p.Left, p.Right} {
				if rel < 0 || rel >= 64 {
					continue
				}
				if lInfo.rels.Contains(rel) {
					sesLeft = sesLeft.Add(rel)
				} else if rInfo.rels.Contains(rel) {
					sesRight = sesRight.Add(rel)
				}
			}
		}
		// Degenerate predicate (e.g., cross join / TRUE ON clause): require full subtree.
		if sesLeft.Empty() {
			sesLeft = lInfo.rels
		}
		if sesRight.Empty() {
			sesRight = rInfo.rels
		}

		ses := sesLeft.Union(sesRight)
		tes := ses
		var rules []ConflictRule

		// CD-C left child conflicts: check every operator o_a inside Left subtree.
		for _, opA := range opsSlab[lInfo.opsStart : lInfo.opsStart+lInfo.opsLen] {
			la := opA.leftRels
			ra := opA.rightRels
			// Check associativity: (R1 opA R2) opB R3 == R1 opA (R2 opB R3)
			if !joinAssocValid(opA.joinType, opB.JoinType, opB.NullRejectingLeft) {
				rules = append(rules, ConflictRule{From: ra, To: la})
			}
			// Check l-asscom: (R1 opA R2) opB R3 == (R1 opB R3) opA R2
			if !joinLAsscomValid(opA.joinType, opB.JoinType) {
				rules = append(rules, ConflictRule{From: la, To: ra})
			}
		}

		// CD-C right child conflicts: check every operator o_a inside Right subtree.
		for _, opA := range opsSlab[rInfo.opsStart : rInfo.opsStart+rInfo.opsLen] {
			la := opA.leftRels
			ra := opA.rightRels
			// Check reverse associativity: R1 opB (R2 opA R3) == (R1 opB R2) opA R3.
			// Under Moerkotte & Neumann CD-C, reverse associativity depends on whether
			// opA's predicate rejects NULLs on its left input (R2), i.e., opA.NullRejectingLeft.
			if !joinAssocValid(opB.JoinType, opA.joinType, opA.nullRejectingLeft) {
				rules = append(rules, ConflictRule{From: la, To: ra})
			}
			// Check r-asscom: R1 opB (R2 opA R3) == R2 opA (R1 opB R3)
			if !joinRAsscomValid(opB.JoinType, opA.joinType) {
				rules = append(rules, ConflictRule{From: ra, To: la})
			}
		}

		// Absorb conflict rules whose From already overlaps TES directly into TES
		// (fixed-point absorption per Moerkotte & Neumann SIGMOD 2013).
		changed := true
		for changed {
			changed = false
			var kept []ConflictRule
			for _, cr := range rules {
				if cr.From.Overlaps(tes) {
					if !cr.To.SubsetOf(tes) {
						tes = tes.Union(cr.To)
						changed = true
					}
				} else if !cr.To.SubsetOf(tes) {
					kept = append(kept, cr)
				}
			}
			rules = kept
		}

		leftEnd := tes.Intersect(lInfo.rels)
		rightEnd := tes.Intersect(rInfo.rels)
		if leftEnd.Empty() {
			leftEnd = lInfo.rels
		}
		if rightEnd.Empty() {
			rightEnd = rInfo.rels
		}
		hg.Edges = append(hg.Edges, JoinHyperedge{
			Left:               leftEnd,
			Right:              rightEnd,
			JoinType:           opB.JoinType,
			Predicates:         slices.Clone(opB.Predicates),
			TES:                leftEnd.Union(rightEnd),
			ConflictRules:      rules,
			NullRejectingLeft:  opB.NullRejectingLeft,
			NullRejectingRight: opB.NullRejectingRight,
		})
		start := uint32(len(opsSlab))
		opsSlab = append(opsSlab, opsSlab[lInfo.opsStart:lInfo.opsStart+lInfo.opsLen]...)
		opsSlab = append(opsSlab, opsSlab[rInfo.opsStart:rInfo.opsStart+rInfo.opsLen]...)
		opsSlab = append(opsSlab, recordedOp{
			joinType:          opB.JoinType,
			nullRejectingLeft: opB.NullRejectingLeft,
			leftRels:          lInfo.rels,
			rightRels:         rInfo.rels,
		})
		return subInfo{
			rels:     lInfo.rels.Union(rInfo.rels),
			opsStart: start,
			opsLen:   uint32(len(opsSlab)) - start,
		}
	}
	build(root)
	return hg
}

// Moerkotte & Neumann Table 2/3 join reordering identities.
func joinAssocValid(opA, opB JoinType, predBRejectsNulls bool) bool {
	switch opA {
	case JoinInner, JoinCross:
		return opB.supportsLeftAsscom()
	case JoinLeft:
		return opB == JoinLeft && predBRejectsNulls
	default:
		return false
	}
}

func (j JoinType) supportsLeftAsscom() bool {
	return j.isInnerOrCross() || j == JoinLeft || j == JoinSemi || j == JoinAnti
}

func joinLAsscomValid(opA, opB JoinType) bool {
	return opA.supportsLeftAsscom() && opB.supportsLeftAsscom()
}

func joinRAsscomValid(opB, opA JoinType) bool {
	return opA.isInnerOrCross() && opB.isInnerOrCross()
}

// extractEdgeSideSets extracts the left and right relation sets of e for
// arbitrary relation counts (including indices >= 64 that do not fit in 64-bit
// RelMask).
func extractEdgeSideSets(e JoinHyperedge, n int) (leftSet, rightSet ColSet) {
	// The first word of a ColSet uses the same bit positions as RelMask.
	valid := PrefixMask(n - 1)
	leftSet.low = uint64(e.Left & valid)
	rightSet.low = uint64(e.Right & valid)
	for _, p := range e.Predicates {
		if p.Left < 0 || p.Left >= n || p.Right < 0 || p.Right >= n || p.Left == p.Right {
			continue
		}
		lc := ColumnID(p.Left)
		rc := ColumnID(p.Right)
		inLL := leftSet.Contains(lc)
		inLR := rightSet.Contains(lc)
		inRL := leftSet.Contains(rc)
		inRR := rightSet.Contains(rc)
		if !inLL && !inLR {
			if inRR {
				leftSet.Add(lc)
				inLL = true
			} else if inRL {
				rightSet.Add(lc)
				inLR = true
			} else {
				leftSet.Add(lc)
				inLL = true
			}
		}
		if !inRL && !inRR {
			if inLL {
				rightSet.Add(rc)
			} else if inLR {
				leftSet.Add(rc)
			} else {
				rightSet.Add(rc)
			}
		}
	}
	return leftSet, rightSet
}

func normalizeHyperedgesInto(out []JoinHyperedge, edges []JoinHyperedge, n int) []JoinHyperedge {
	if cap(out) < len(edges) {
		out = make([]JoinHyperedge, 0, len(edges))
	} else {
		out = out[:0]
	}
	for _, e := range edges {
		leftSet, rightSet := extractEdgeSideSets(e, n)
		if leftSet.Empty() || rightSet.Empty() || leftSet.Overlaps(rightSet) {
			continue
		}
		e.Left, e.Right = RelMask(leftSet.low), RelMask(rightSet.low)
		if e.TES.Empty() && !e.Left.Empty() && !e.Right.Empty() {
			e.TES = e.Left.Union(e.Right)
		}
		out = append(out, e)
	}
	return out
}
