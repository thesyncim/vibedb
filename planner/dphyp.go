package planner

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// JoinStrategy identifies the distributed/local physical join algorithm
// selected by the join enumerator.
type JoinStrategy uint8

const (
	JoinStrategyHashLocal JoinStrategy = iota
	JoinStrategyColocated
	JoinStrategyBroadcastLeft
	JoinStrategyBroadcastRight
	JoinStrategyShuffle
	JoinStrategyIndexNestedLoop
	JoinStrategyNestedLoop
)

func (s JoinStrategy) String() string {
	switch s {
	case JoinStrategyHashLocal:
		return "hash-local"
	case JoinStrategyColocated:
		return "colocated-hash"
	case JoinStrategyBroadcastLeft:
		return "broadcast-left"
	case JoinStrategyBroadcastRight:
		return "broadcast-right"
	case JoinStrategyShuffle:
		return "shuffle-hash"
	case JoinStrategyIndexNestedLoop:
		return "index-nested-loop"
	case JoinStrategyNestedLoop:
		return "nested-loop"
	default:
		return "unknown"
	}
}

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

// JoinTreeNode is one node in the physical bushy join tree produced by DPhyp
// or GOO.
type JoinTreeNode struct {
	IsLeaf         bool
	RelIdx         int
	RelName        string
	RelMask        RelMask
	Left           *JoinTreeNode
	Right          *JoinTreeNode
	JoinType       JoinType
	Strategy       JoinStrategy
	BuildRight     bool
	Edges          []JoinEdgeInput
	OutputDist     Distribution
	OutputDistCols []string
	EstimatedRows  float64
	RowBytes       float64
	Cost           Cost
	TotalScore     float64
}

// IsBushy reports whether the tree has at least one join node whose left AND
// right children are both joins (non-linear / bushy shape).
func (n *JoinTreeNode) IsBushy() bool {
	if n == nil || n.IsLeaf {
		return false
	}
	if n.Left != nil && !n.Left.IsLeaf && n.Right != nil && !n.Right.IsLeaf {
		return true
	}
	return n.Left.IsBushy() || n.Right.IsBushy()
}

// Leaves returns the left-to-right leaf relation indices in the join tree.
func (n *JoinTreeNode) Leaves() []int {
	if n == nil {
		return nil
	}
	if n.IsLeaf {
		return []int{n.RelIdx}
	}
	return append(n.Left.Leaves(), n.Right.Leaves()...)
}

// String renders a readable multi-line representation of the physical join tree.
func (n *JoinTreeNode) String() string {
	var b strings.Builder
	n.format(&b, 0)
	return b.String()
}

func (n *JoinTreeNode) format(b *strings.Builder, depth int) {
	if n == nil {
		return
	}
	b.WriteString(strings.Repeat("  ", depth))
	if n.IsLeaf {
		fmt.Fprintf(b, "Scan(%s #%d) rows=%.1f dist=%s/%d",
			n.RelName, n.RelIdx, n.EstimatedRows, n.OutputDist.Kind, n.OutputDist.Partitions)
		return
	}
	fmt.Fprintf(b, "Join(%s, %s, buildRight=%v) rows=%.1f cost={cpu=%.1f io=%.1f net=%.1f mem=%.0f}",
		n.JoinType, n.Strategy, n.BuildRight, n.EstimatedRows, n.Cost.CPU, n.Cost.IO, n.Cost.Network, n.Cost.Memory)
	b.WriteByte('\n')
	n.Left.format(b, depth+1)
	b.WriteByte('\n')
	n.Right.format(b, depth+1)
}

// JoinTreePlan is the result of PlanJoinTree.
type JoinTreePlan struct {
	Root        *JoinTreeNode
	Algorithm   string // "dphyp" or "goo"
	CsgCmpPairs int
	Subplans    int
	Reordered   bool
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
	type subInfo struct {
		rels RelMask
		ops  []*JoinInputTree
	}
	infoMap := make(map[*JoinInputTree]subInfo)
	var collect func(*JoinInputTree) subInfo
	collect = func(node *JoinInputTree) subInfo {
		if node == nil {
			return subInfo{}
		}
		if node.IsLeaf {
			si := subInfo{rels: SingletonRel(node.RelIdx)}
			infoMap[node] = si
			return si
		}
		li := collect(node.Left)
		ri := collect(node.Right)
		si := subInfo{
			rels: li.rels.Union(ri.rels),
			ops:  append(append(slices.Clone(li.ops), ri.ops...), node),
		}
		infoMap[node] = si
		return si
	}
	collect(root)

	// Build one hyperedge per join operator in post-order using CD-C rules.
	var build func(*JoinInputTree)
	build = func(opB *JoinInputTree) {
		if opB == nil || opB.IsLeaf {
			return
		}
		build(opB.Left)
		build(opB.Right)

		lInfo := infoMap[opB.Left]
		rInfo := infoMap[opB.Right]

		// Syntactic Eligibility Set (SES): relations directly referenced by predicates.
		var sesLeft, sesRight RelMask
		for _, p := range opB.Predicates {
			if lInfo.rels.Contains(p.Left) {
				sesLeft = sesLeft.Add(p.Left)
			} else if rInfo.rels.Contains(p.Left) {
				sesRight = sesRight.Add(p.Left)
			}
			if lInfo.rels.Contains(p.Right) {
				sesLeft = sesLeft.Add(p.Right)
			} else if rInfo.rels.Contains(p.Right) {
				sesRight = sesRight.Add(p.Right)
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
		for _, opA := range lInfo.ops {
			la := infoMap[opA.Left].rels
			ra := infoMap[opA.Right].rels
			// Check associativity: (R1 opA R2) opB R3 == R1 opA (R2 opB R3)
			if !joinAssocValid(opA.JoinType, opB.JoinType, opB.NullRejectingLeft) {
				rules = append(rules, ConflictRule{From: ra, To: la})
			}
			// Check l-asscom: (R1 opA R2) opB R3 == (R1 opB R3) opA R2
			if !joinLAsscomValid(opA.JoinType, opB.JoinType) {
				rules = append(rules, ConflictRule{From: la, To: ra})
			}
		}

		// CD-C right child conflicts: check every operator o_a inside Right subtree.
		for _, opA := range rInfo.ops {
			la := infoMap[opA.Left].rels
			ra := infoMap[opA.Right].rels
			// Check reverse associativity: R1 opB (R2 opA R3) == (R1 opB R2) opA R3
			if !joinAssocValid(opB.JoinType, opA.JoinType, opB.NullRejectingRight) {
				rules = append(rules, ConflictRule{From: la, To: ra})
			}
			// Check r-asscom: R1 opB (R2 opA R3) == R2 opA (R1 opB R3)
			if !joinRAsscomValid(opB.JoinType, opA.JoinType) {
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
	}
	build(root)
	return hg
}

// Moerkotte & Neumann Table 2/3 join reordering identity tables.
func joinAssocValid(opA, opB JoinType, predBRejectsNulls bool) bool {
	switch opA {
	case JoinInner, JoinCross:
		switch opB {
		case JoinInner, JoinCross, JoinLeft, JoinSemi, JoinAnti:
			return true
		default:
			return false
		}
	case JoinLeft:
		if opB == JoinLeft && predBRejectsNulls {
			return true
		}
		return false
	default:
		return false
	}
}

func joinLAsscomValid(opA, opB JoinType) bool {
	switch opA {
	case JoinInner, JoinCross:
		return opB == JoinInner || opB == JoinCross || opB == JoinLeft || opB == JoinSemi || opB == JoinAnti
	case JoinLeft:
		return opB == JoinInner || opB == JoinCross || opB == JoinLeft || opB == JoinSemi || opB == JoinAnti
	case JoinSemi, JoinAnti:
		return opB == JoinInner || opB == JoinCross || opB == JoinLeft || opB == JoinSemi || opB == JoinAnti
	default:
		return false
	}
}

func joinRAsscomValid(opB, opA JoinType) bool {
	return (opB == JoinInner || opB == JoinCross) && (opA == JoinInner || opA == JoinCross)
}

const (
	defaultDPhypMaxRelations = 16
	defaultMaxCsgCmpPairs    = 100_000
)

// PlanJoinTree enumerates optimal bushy physical join trees over hg.
// For N <= DPhypMaxRelations (default 16) it executes Moerkotte & Neumann's
// exact DPhyp algorithm over the hypergraph (supporting bushy trees,
// multi-table hyperedges, outer/semi/anti-joins via conflict rules, and
// distributed join strategy costing). For N > DPhypMaxRelations or dense
// cliques exceeding MaxCsgCmpPairs, it seamlessly executes GOO (Greedy
// Operator Ordering) to produce bushy trees in sub-millisecond time even for
// 30-100+ tables.
func PlanJoinTree(hg JoinHypergraph) JoinTreePlan {
	n := len(hg.Relations)
	if n == 0 {
		return JoinTreePlan{Algorithm: "dphyp"}
	}
	hg.Config = hg.Config.withDefaults()
	hg.Objective = hg.Objective.withDefaults()
	if hg.DPhypMaxRelations <= 0 {
		hg.DPhypMaxRelations = defaultDPhypMaxRelations
	}
	if hg.DPhypMaxRelations > 62 {
		hg.DPhypMaxRelations = 62
	}
	if hg.MaxCsgCmpPairs <= 0 {
		hg.MaxCsgCmpPairs = defaultMaxCsgCmpPairs
	}

	leaves := make([]*JoinTreeNode, n)
	for i := range n {
		leaves[i] = buildLeafJoinNode(i, hg.Relations[i], hg.Config, hg.Objective)
	}
	if n == 1 {
		return JoinTreePlan{
			Root:      leaves[0],
			Algorithm: "dphyp",
			Subplans:  1,
		}
	}

	// Normalize hyperedges so Left/Right/TES are always populated.
	edges := normalizeHyperedges(hg.Edges, n)
	hg.Edges = edges

	if n <= hg.DPhypMaxRelations {
		solver := &dphypSolver{
			hg:     hg,
			n:      n,
			dp:     make(map[RelMask]*JoinTreeNode, min(1<<min(n, 14), 16384)),
			leaves: leaves,
		}
		if plan, ok := solver.solve(); ok {
			return plan
		}
	}

	return planJoinTreeGOO(hg, leaves)
}

func buildLeafJoinNode(idx int, spec JoinRelationSpec, cfg CostConfig, obj Objective) *JoinTreeNode {
	var rows float64
	if spec.HasTableStat && len(spec.Filters) == 0 {
		rows = spec.TableStat.Rows().Normalize(defaultUnknownRelationRows).Value
	} else {
		rows = EstimateRelationCardinality(JoinRelationInput{
			Name:     spec.Name,
			Stats:    spec.Stats,
			HasStats: spec.HasStats,
			Filters:  spec.Filters,
		})
		if !spec.HasStats && spec.HasTableStat {
			base := spec.TableStat.Rows().Normalize(defaultUnknownRelationRows).Value
			rows = base
		}
	}
	width := spec.RowBytes
	if width <= 0 && spec.HasTableStat {
		width = spec.TableStat.RowBytes().Normalize(128).Value
	}
	if width <= 0 {
		width = 128
	}
	dist := spec.Distribution
	if dist.Kind == DistributionAny {
		if spec.ShardCount > 1 {
			if len(spec.DistKeyCols) > 0 {
				dist = Distribution{Kind: DistributionHash, Partitions: spec.ShardCount}
			} else {
				dist = Distribution{Kind: DistributionRandom, Partitions: spec.ShardCount}
			}
		} else {
			dist = Distribution{Kind: DistributionSingleton, Partitions: 1}
		}
	}
	if dist.Partitions == 0 && spec.ShardCount > 0 {
		dist.Partitions = spec.ShardCount
	}
	if dist.Partitions == 0 {
		dist.Partitions = 1
	}
	pages := math.Ceil((rows * width) / cfg.PageBytes)
	scanCost := Cost{
		CPU:    rows * cfg.SeqScanRowCPU,
		IO:     pages * cfg.SeqPageIO,
		Memory: min(rows*width, 1<<20),
	}
	return &JoinTreeNode{
		IsLeaf:         true,
		RelIdx:         idx,
		RelName:        spec.Name,
		RelMask:        SingletonRel(idx),
		OutputDist:     dist,
		OutputDistCols: slices.Clone(spec.DistKeyCols),
		EstimatedRows:  rows,
		RowBytes:       width,
		Cost:           scanCost,
		TotalScore:     obj.Score(scanCost),
	}
}

func normalizeHyperedges(edges []JoinHyperedge, n int) []JoinHyperedge {
	out := make([]JoinHyperedge, 0, len(edges))
	for _, e := range edges {
		l, r := e.Left, e.Right
		if l.Empty() && r.Empty() && len(e.Predicates) > 0 {
			for _, p := range e.Predicates {
				if p.Left >= 0 && p.Left < n {
					l = l.Add(p.Left)
				}
				if p.Right >= 0 && p.Right < n {
					r = r.Add(p.Right)
				}
			}
			// If a single binary predicate had both endpoints merged, split cleanly.
			if len(e.Predicates) == 1 && e.Predicates[0].Left != e.Predicates[0].Right {
				l = SingletonRel(e.Predicates[0].Left)
				r = SingletonRel(e.Predicates[0].Right)
			}
		}
		if l.Empty() || r.Empty() || l.Overlaps(r) {
			continue
		}
		e.Left = l
		e.Right = r
		if e.TES.Empty() {
			e.TES = l.Union(r)
		}
		out = append(out, e)
	}
	return out
}

type dphypSolver struct {
	hg       JoinHypergraph
	n        int
	dp       map[RelMask]*JoinTreeNode
	leaves   []*JoinTreeNode
	pairs    int
	exceeded bool
}

func (s *dphypSolver) solve() (JoinTreePlan, bool) {
	for i := 0; i < s.n; i++ {
		s.dp[SingletonRel(i)] = s.leaves[i]
	}

	// Main DPhyp loop: iterate i from N-1 down to 0.
	for i := s.n - 1; i >= 0; i-- {
		if s.exceeded {
			return JoinTreePlan{}, false
		}
		si := SingletonRel(i)
		s.emitCsg(si)
		s.enumerateCsgRec(si, PrefixMask(i))
	}
	if s.exceeded {
		return JoinTreePlan{}, false
	}

	full := (RelMask(1) << uint(s.n)) - 1
	root := s.dp[full]
	if root == nil {
		// Disconnected graph: combine maximal connected components via cross-product.
		root = s.combineDisconnectedComponents(full)
	}
	return JoinTreePlan{
		Root:        root,
		Algorithm:   "dphyp",
		CsgCmpPairs: s.pairs,
		Subplans:    len(s.dp),
		Reordered:   isReordered(root.Leaves()),
	}, true
}

// neighborhood computes N(sub, forbidden) over hyperedges: for each hyperedge
// (u, v) whose source endpoint is contained in sub and whose target endpoint is
// completely disjoint from (sub ∪ forbidden), add the minimal relation of the
// target endpoint to the neighborhood.
func (s *dphypSolver) neighborhood(sub, forbidden RelMask) RelMask {
	excl := sub.Union(forbidden)
	var nbh RelMask
	for i := range s.hg.Edges {
		e := &s.hg.Edges[i]
		// Forward direction: e.Left ⊆ sub, e.Right disjoint from excl.
		if e.Left.SubsetOf(sub) && !e.Right.Overlaps(excl) {
			nbh = nbh.Union(e.Right.LowestBitMask())
		}
		// Reverse direction: e.Right ⊆ sub, e.Left disjoint from excl.
		// Even asymmetric joins (Left/Semi/Anti) must be discoverable in both
		// hypergraph directions so DPhyp enumerates (S1, S2) regardless of which
		// side has the higher minimal index; direction legality is enforced in emitCsgCmp.
		if e.Right.SubsetOf(sub) && !e.Left.Overlaps(excl) {
			nbh = nbh.Union(e.Left.LowestBitMask())
		}
	}
	return nbh
}

func (s *dphypSolver) enumerateCsgRec(s1, x RelMask) {
	if s.exceeded {
		return
	}
	nbh := s.neighborhood(s1, x)
	if nbh.Empty() {
		return
	}
	// Enumerate non-empty subsets of nbh using bit-twiddling: sub = (sub - 1) & nbh.
	// Collect subsets in ascending order for deterministic exploration.
	subsets := enumerateNonEmptySubsets(nbh)
	for _, sub := range subsets {
		next := s1.Union(sub)
		if s.dp[next] != nil {
			s.emitCsg(next)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for _, sub := range subsets {
		s.enumerateCsgRec(s1.Union(sub), nextForbidden)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) emitCsg(s1 RelMask) {
	if s.exceeded {
		return
	}
	minBit := s1.LowestBit()
	x := s1.Union(PrefixMask(minBit))
	nbh := s.neighborhood(s1, x)
	if nbh.Empty() {
		return
	}
	// Iterate neighbors in descending index order per Moerkotte & Neumann Algorithm 2.
	var neighbors []int
	nbh.ForEach(func(v int) bool {
		neighbors = append(neighbors, v)
		return true
	})
	for idx := len(neighbors) - 1; idx >= 0; idx-- {
		vj := neighbors[idx]
		s2 := SingletonRel(vj)
		if s.dp[s2] != nil {
			s.tryEmitCsgCmp(s1, s2)
			if s.exceeded {
				return
			}
		}
		s.enumerateCmpRec(s1, s2, x.Union(nbh.Intersect(PrefixMask(vj))))
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) enumerateCmpRec(s1, s2, x RelMask) {
	if s.exceeded {
		return
	}
	nbh := s.neighborhood(s2, x)
	if nbh.Empty() {
		return
	}
	subsets := enumerateNonEmptySubsets(nbh)
	for _, sub := range subsets {
		nextS2 := s2.Union(sub)
		if s.dp[nextS2] != nil {
			s.tryEmitCsgCmp(s1, nextS2)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for _, sub := range subsets {
		s.enumerateCmpRec(s1, s2.Union(sub), nextForbidden)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) tryEmitCsgCmp(s1, s2 RelMask) {
	leftPlan := s.dp[s1]
	rightPlan := s.dp[s2]
	if leftPlan == nil || rightPlan == nil {
		return
	}
	union := s1.Union(s2)

	// Collect all eligible hyperedges connecting s1 and s2.
	var preds []JoinEdgeInput
	var joinType JoinType
	foundEdge := false
	swapped := false
	allInner := true

	for i := range s.hg.Edges {
		e := &s.hg.Edges[i]
		if !edgeConflictSatisfied(e, union) {
			continue
		}
		forward := e.Left.SubsetOf(s1) && e.Right.SubsetOf(s2)
		reverse := e.Left.SubsetOf(s2) && e.Right.SubsetOf(s1)
		if !forward && !reverse {
			continue
		}
		if !foundEdge {
			foundEdge = true
			joinType = e.JoinType
			if e.JoinType != JoinInner && e.JoinType != JoinCross {
				allInner = false
				if reverse {
					swapped = true
				}
			}
			preds = append(preds, e.Predicates...)
		} else {
			// Only merge multiple inner edges into a single join step; never merge
			// two distinct non-inner operators in one step.
			if !allInner || (e.JoinType != JoinInner && e.JoinType != JoinCross) {
				return
			}
			preds = append(preds, e.Predicates...)
		}
	}
	if !foundEdge {
		return
	}

	s.pairs++
	if s.pairs > s.hg.MaxCsgCmpPairs {
		s.exceeded = true
		return
	}

	// Ensure asymmetric joins (Left, Right, Semi, Anti) receive their preserved
	// and nullable/probe sides in canonical orientation.
	lNode, rNode := leftPlan, rightPlan
	if swapped {
		lNode, rNode = rightPlan, leftPlan
	}

	cand := costDistributedJoinStep(lNode, rNode, joinType, preds, s.hg.Relations, s.hg.Config, s.hg.Objective)
	// For commutative joins (Inner/Cross/Full), also evaluate the swapped orientation
	// when strategy/distribution favors it (already handled inside costDistributedJoinStep).
	if prev := s.dp[union]; prev == nil || betterJoinTree(cand, prev) {
		s.dp[union] = cand
	}
}

func edgeConflictSatisfied(e *JoinHyperedge, union RelMask) bool {
	if !e.TES.SubsetOf(union) {
		return false
	}
	for _, cr := range e.ConflictRules {
		if union.Overlaps(cr.From) && !cr.To.SubsetOf(union) {
			return false
		}
	}
	return true
}

func (s *dphypSolver) combineDisconnectedComponents(full RelMask) *JoinTreeNode {
	// Find maximal connected subsets present in s.dp that partition full.
	var components []*JoinTreeNode
	remaining := full
	for !remaining.Empty() {
		var bestMask RelMask
		bestSize := 0
		for mask := range s.dp {
			if mask.SubsetOf(remaining) && mask.Count() > bestSize {
				bestSize = mask.Count()
				bestMask = mask
			}
		}
		if bestMask.Empty() {
			bit := remaining.LowestBit()
			bestMask = SingletonRel(bit)
		}
		components = append(components, s.dp[bestMask])
		remaining = remaining.Diff(bestMask)
	}
	// Combine smallest components first (minimizing cross-product intermediate size).
	slices.SortFunc(components, func(a, b *JoinTreeNode) int {
		if a.EstimatedRows < b.EstimatedRows {
			return -1
		}
		if a.EstimatedRows > b.EstimatedRows {
			return 1
		}
		return a.RelMask.LowestBit() - b.RelMask.LowestBit()
	})
	cur := components[0]
	for i := 1; i < len(components); i++ {
		cur = costDistributedJoinStep(cur, components[i], JoinCross, nil, s.hg.Relations, s.hg.Config, s.hg.Objective)
	}
	return cur
}

func enumerateNonEmptySubsets(mask RelMask) []RelMask {
	count := mask.Count()
	if count == 0 {
		return nil
	}
	out := make([]RelMask, 0, (1<<count)-1)
	for sub := mask; sub != 0; sub = (sub - 1) & mask {
		out = append(out, sub)
	}
	slices.Sort(out)
	return out
}

// planJoinTreeGOO implements Fegaras's Greedy Operator Ordering (GOO), which
// constructs high-quality bushy join trees in O(N * E) time for arbitrarily
// large join graphs (30-100+ tables) by indexing active subtrees per relation
// and iterating only over active hyperedges.
func planJoinTreeGOO(hg JoinHypergraph, leaves []*JoinTreeNode) JoinTreePlan {
	n := len(leaves)
	trees := make([]*JoinTreeNode, n)
	copy(trees, leaves)
	// relToTree[r] gives the current index in trees containing relation r.
	relToTree := make([]int, n)
	treeRels := make([][]int, n)
	for i := 0; i < n; i++ {
		relToTree[i] = i
		treeRels[i] = []int{i}
	}

	type gooEdge struct {
		edge   JoinHyperedge
		lefts  []int
		rights []int
		used   bool
	}
	edges := make([]gooEdge, len(hg.Edges))
	for i, e := range hg.Edges {
		var ls, rs []int
		if !e.Left.Empty() {
			e.Left.ForEach(func(r int) bool { ls = append(ls, r); return true })
		}
		if !e.Right.Empty() {
			e.Right.ForEach(func(r int) bool { rs = append(rs, r); return true })
		}
		if len(ls) == 0 || len(rs) == 0 {
			for _, p := range e.Predicates {
				if p.Left >= 0 && p.Left < n && !slices.Contains(ls, p.Left) {
					ls = append(ls, p.Left)
				}
				if p.Right >= 0 && p.Right < n && !slices.Contains(rs, p.Right) {
					rs = append(rs, p.Right)
				}
			}
		}
		edges[i] = gooEdge{edge: e, lefts: ls, rights: rs}
	}

	type pairKey struct{ a, b int }
	type pairAccum struct {
		joinType JoinType
		swapped  bool
		preds    []JoinEdgeInput
		valid    bool
	}

	pairs := 0
	for len(trees) > 1 {
		// Group all eligible active hyperedges by the pair of current subtrees they connect.
		connected := make(map[pairKey]*pairAccum, len(edges))
		var pairOrder []pairKey

		for ei := range edges {
			ge := &edges[ei]
			if ge.used || len(ge.lefts) == 0 || len(ge.rights) == 0 {
				continue
			}
			tL := relToTree[ge.lefts[0]]
			allL := true
			for _, r := range ge.lefts[1:] {
				if relToTree[r] != tL {
					allL = false
					break
				}
			}
			if !allL {
				continue
			}
			tR := relToTree[ge.rights[0]]
			if tR == tL {
				ge.used = true
				continue
			}
			allR := true
			for _, r := range ge.rights[1:] {
				if relToTree[r] != tR {
					allR = false
					break
				}
			}
			if !allR {
				continue
			}
			if n <= 62 {
				unionMask := trees[tL].RelMask.Union(trees[tR].RelMask)
				if !edgeConflictSatisfied(&ge.edge, unionMask) {
					continue
				}
			}
			pk := pairKey{tL, tR}
			swapped := false
			if pk.a > pk.b {
				pk.a, pk.b = pk.b, pk.a
				if ge.edge.JoinType != JoinInner && ge.edge.JoinType != JoinCross {
					swapped = true
				}
			}
			acc, exists := connected[pk]
			if !exists {
				acc = &pairAccum{
					joinType: ge.edge.JoinType,
					swapped:  swapped,
					preds:    append([]JoinEdgeInput(nil), ge.edge.Predicates...),
					valid:    true,
				}
				connected[pk] = acc
				pairOrder = append(pairOrder, pk)
			} else if acc.joinType == JoinInner && ge.edge.JoinType == JoinInner {
				acc.preds = append(acc.preds, ge.edge.Predicates...)
			}
		}

		bestI, bestJ := -1, -1
		var bestCand *JoinTreeNode

		if len(pairOrder) > 0 {
			for _, pk := range pairOrder {
				acc := connected[pk]
				pairs++
				lNode, rNode := trees[pk.a], trees[pk.b]
				if acc.swapped {
					lNode, rNode = rNode, lNode
				}
				cand := costDistributedJoinStep(lNode, rNode, acc.joinType, acc.preds, hg.Relations, hg.Config, hg.Objective)
				if bestCand == nil || betterJoinTree(cand, bestCand) {
					bestI, bestJ = pk.a, pk.b
					bestCand = cand
				}
			}
		} else {
			// Disconnected components: combine the two smallest trees via cross product.
			bestI, bestJ = 0, 1
			if trees[1].EstimatedRows < trees[0].EstimatedRows {
				bestI, bestJ = 1, 0
			}
			for i := 2; i < len(trees); i++ {
				if trees[i].EstimatedRows < trees[bestI].EstimatedRows {
					bestJ = bestI
					bestI = i
				} else if trees[i].EstimatedRows < trees[bestJ].EstimatedRows {
					bestJ = i
				}
			}
			if bestI > bestJ {
				bestI, bestJ = bestJ, bestI
			}
			pairs++
			bestCand = costDistributedJoinStep(trees[bestI], trees[bestJ], JoinCross, nil, hg.Relations, hg.Config, hg.Objective)
		}

		// Merge bestJ into bestI and compact trees[last] into bestJ in O(1).
		trees[bestI] = bestCand
		treeRels[bestI] = append(treeRels[bestI], treeRels[bestJ]...)
		for _, r := range treeRels[bestJ] {
			relToTree[r] = bestI
		}
		last := len(trees) - 1
		if bestJ != last {
			trees[bestJ] = trees[last]
			treeRels[bestJ] = treeRels[last]
			for _, r := range treeRels[bestJ] {
				relToTree[r] = bestJ
			}
		}
		trees = trees[:last]
		treeRels = treeRels[:last]
	}

	root := trees[0]
	return JoinTreePlan{
		Root:        root,
		Algorithm:   "goo",
		CsgCmpPairs: pairs,
		Subplans:    2*n - 1,
		Reordered:   isReordered(root.Leaves()),
	}
}

// costDistributedJoinStep evaluates all legal physical join strategies
// (Colocated, BroadcastLeft, BroadcastRight, Shuffle, IndexNestedLoop,
// HashLocal/NestedLoop) for joining left and right, returning the cheapest
// JoinTreeNode under obj.
func costDistributedJoinStep(
	left, right *JoinTreeNode,
	joinType JoinType,
	preds []JoinEdgeInput,
	relations []JoinRelationSpec,
	cfg CostConfig,
	obj Objective,
) *JoinTreeNode {
	outRows := EstimateJoinCardinalityAdvanced(
		left.EstimatedRows, right.EstimatedRows,
		relations, preds, joinType, left.RelMask, right.RelMask,
	)
	outWidth := left.RowBytes + right.RowBytes
	if joinType == JoinSemi || joinType == JoinAnti {
		outWidth = left.RowBytes
	}

	leftKeys, rightKeys := extractSideJoinKeyNames(preds, left.RelMask, right.RelMask)
	lBytes := left.EstimatedRows * left.RowBytes
	rBytes := right.EstimatedRows * right.RowBytes
	isDistributed := left.OutputDist.Partitions > 1 || right.OutputDist.Partitions > 1
	maxShards := max(uint32(1), max(left.OutputDist.Partitions, right.OutputDist.Partitions))

	buildRight := right.EstimatedRows <= left.EstimatedRows
	if joinType == JoinSemi || joinType == JoinAnti {
		buildRight = true
	}
	smallRows, largeRows, smallWidth := left.EstimatedRows, right.EstimatedRows, left.RowBytes
	if buildRight {
		smallRows, largeRows, smallWidth = right.EstimatedRows, left.EstimatedRows, right.RowBytes
	}
	hashMem := smallRows * (smallWidth + 32)
	spillIO, spillCPU := cfg.spillPenalty(hashMem)
	baseHashCPU := smallRows*cfg.HashBuildRowCPU + largeRows*cfg.HashProbeRowCPU + outRows*0.2 + spillCPU
	baseHashStartup := smallRows * cfg.HashBuildRowCPU
	crossPenalty := 0.0
	if len(preds) == 0 {
		crossPenalty = 1e6
	}

	var best *JoinTreeNode
	consider := func(strategy JoinStrategy, stepCost Cost, outDist Distribution, outDistCols []string, br bool) {
		totalCost := left.Cost.Plus(right.Cost).Plus(stepCost)
		score := obj.Score(totalCost)
		cand := &JoinTreeNode{
			IsLeaf:         false,
			RelMask:        left.RelMask.Union(right.RelMask),
			Left:           left,
			Right:          right,
			JoinType:       joinType,
			Strategy:       strategy,
			BuildRight:     br,
			Edges:          slices.Clone(preds),
			OutputDist:     outDist,
			OutputDistCols: outDistCols,
			EstimatedRows:  outRows,
			RowBytes:       outWidth,
			Cost:           totalCost,
			TotalScore:     score,
		}
		if best == nil || betterJoinTree(cand, best) {
			best = cand
		}
	}

	// Strategy 1: Local Hash Join (when both sides are Singleton).
	if !isDistributed {
		consider(
			JoinStrategyHashLocal,
			Cost{Startup: baseHashStartup, CPU: baseHashCPU + crossPenalty, IO: spillIO, Memory: hashMem},
			Distribution{Kind: DistributionSingleton, Partitions: 1},
			nil,
			buildRight,
		)
	} else {
		// Strategy 2: Colocated Hash Join (zero network shuffle when both sides
		// are hash-partitioned on matching equijoin keys with same shard count!).
		if len(leftKeys) > 0 && left.OutputDist.Kind == DistributionHash && right.OutputDist.Kind == DistributionHash &&
			left.OutputDist.Partitions == right.OutputDist.Partitions &&
			distKeysAligned(left.OutputDistCols, leftKeys, right.OutputDistCols, rightKeys) {
			consider(
				JoinStrategyColocated,
				Cost{Startup: baseHashStartup / float64(maxShards), CPU: baseHashCPU, IO: spillIO, Memory: hashMem / float64(maxShards)},
				left.OutputDist,
				slices.Clone(left.OutputDistCols),
				buildRight,
			)
		}

		// Strategy 3: Broadcast Right (replicate right to all left shards).
		// Valid for Inner, Cross, Left, Semi, Anti!
		if rBytes <= cfg.MaxBroadcastBytes && joinType != JoinRight && joinType != JoinFull {
			fanout := max(1.0, float64(max(1, left.OutputDist.Partitions)))
			if right.OutputDist.Kind == DistributionReplicated {
				fanout = 0
			}
			netCost := rBytes * fanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
			rpcStartup := cfg.NetworkRPCRoundTrip
			if fanout == 0 {
				rpcStartup = 0
			}
			consider(
				JoinStrategyBroadcastRight,
				Cost{
					Startup: rpcStartup + baseHashStartup,
					CPU:     baseHashCPU + crossPenalty,
					IO:      spillIO,
					Network: netCost,
					Memory:  rBytes + hashMem/fanout,
				},
				left.OutputDist,
				slices.Clone(left.OutputDistCols),
				true,
			)
		}

		// Strategy 4: Broadcast Left (replicate left to all right shards).
		// Valid for Inner, Cross, Right!
		if lBytes <= cfg.MaxBroadcastBytes && (joinType == JoinInner || joinType == JoinCross || joinType == JoinRight) {
			fanout := max(1.0, float64(max(1, right.OutputDist.Partitions)))
			if left.OutputDist.Kind == DistributionReplicated {
				fanout = 0
			}
			netCost := lBytes * fanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
			rpcStartup := cfg.NetworkRPCRoundTrip
			if fanout == 0 {
				rpcStartup = 0
			}
			consider(
				JoinStrategyBroadcastLeft,
				Cost{
					Startup: rpcStartup + baseHashStartup,
					CPU:     baseHashCPU + crossPenalty,
					IO:      spillIO,
					Network: netCost,
					Memory:  lBytes + hashMem/fanout,
				},
				right.OutputDist,
				slices.Clone(right.OutputDistCols),
				false,
			)
		}

		// Strategy 5: Shuffle / Repartition Hash Join (repartition any side not
		// already hash-partitioned on the equijoin keys).
		if len(leftKeys) > 0 {
			netBytes := 0.0
			if !(left.OutputDist.Kind == DistributionHash && left.OutputDist.Partitions == maxShards && slices.Equal(left.OutputDistCols, leftKeys)) {
				netBytes += lBytes
			}
			if !(right.OutputDist.Kind == DistributionHash && right.OutputDist.Partitions == maxShards && slices.Equal(right.OutputDistCols, rightKeys)) {
				netBytes += rBytes
			}
			outDist := Distribution{Kind: DistributionHash, Partitions: maxShards}
			consider(
				JoinStrategyShuffle,
				Cost{
					Startup: cfg.NetworkRPCRoundTrip + baseHashStartup/float64(maxShards),
					CPU:     baseHashCPU + (left.EstimatedRows+right.EstimatedRows)*0.3,
					IO:      spillIO,
					Network: netBytes * cfg.NetworkByteCost,
					Memory:  hashMem / float64(maxShards),
				},
				outDist,
				slices.Clone(leftKeys),
				buildRight,
			)
		} else {
			// Distributed cross-product fallback: gather/broadcast smaller side.
			netBytes := min(lBytes, rBytes) * float64(maxShards)
			consider(
				JoinStrategyNestedLoop,
				Cost{
					Startup: cfg.NetworkRPCRoundTrip,
					CPU:     left.EstimatedRows*right.EstimatedRows*cfg.FilterEvalCPU + crossPenalty,
					Network: netBytes * cfg.NetworkByteCost,
					Memory:  min(lBytes, rBytes),
				},
				left.OutputDist,
				slices.Clone(left.OutputDistCols),
				buildRight,
			)
		}
	}

	// Strategy 6: Index Nested-Loop / Lookup Join when inner side is a base
	// relation with an index covering the equijoin keys and outer is selective.
	if right.IsLeaf && len(rightKeys) > 0 && right.RelIdx >= 0 && right.RelIdx < len(relations) {
		if hasCoveringJoinIndex(relations[right.RelIdx].Indexes, rightKeys) {
			lookupNet := 0.0
			lookupStartup := 0.0
			if isDistributed {
				lookupNet = left.EstimatedRows * right.RowBytes * cfg.NetworkByteCost * 0.25
				lookupStartup = cfg.NetworkRPCRoundTrip * 0.5
			}
			// Index lookup avoids scanning the full inner table! Subtract right's full scan cost
			// if right is only accessed via index probes, modeled by charging probe cost directly.
			probeCPU := left.EstimatedRows * cfg.IndexProbeCPU * math.Log2(max(2, right.EstimatedRows))
			probeIO := left.EstimatedRows * cfg.RandomPageIO * 0.35
			inlCost := left.Cost.Plus(Cost{
				Startup: lookupStartup,
				CPU:     probeCPU + outRows*0.2,
				IO:      probeIO,
				Network: lookupNet,
				Memory:  right.RowBytes * 64,
			})
			score := obj.Score(inlCost)
			cand := &JoinTreeNode{
				IsLeaf:         false,
				RelMask:        left.RelMask.Union(right.RelMask),
				Left:           left,
				Right:          right,
				JoinType:       joinType,
				Strategy:       JoinStrategyIndexNestedLoop,
				BuildRight:     false,
				Edges:          slices.Clone(preds),
				OutputDist:     left.OutputDist,
				OutputDistCols: slices.Clone(left.OutputDistCols),
				EstimatedRows:  outRows,
				RowBytes:       outWidth,
				Cost:           inlCost,
				TotalScore:     score,
			}
			if best == nil || betterJoinTree(cand, best) {
				best = cand
			}
		}
	}

	return best
}

func extractSideJoinKeyNames(preds []JoinEdgeInput, leftMask, rightMask RelMask) ([]string, []string) {
	var lKeys, rKeys []string
	for _, p := range preds {
		if leftMask.Contains(p.Left) && rightMask.Contains(p.Right) {
			lKeys = append(lKeys, p.LeftCol)
			rKeys = append(rKeys, p.RightCol)
		} else if rightMask.Contains(p.Left) && leftMask.Contains(p.Right) {
			lKeys = append(lKeys, p.RightCol)
			rKeys = append(rKeys, p.LeftCol)
		}
	}
	return lKeys, rKeys
}

func distKeysAligned(lDist, lJoin, rDist, rJoin []string) bool {
	if len(lDist) == 0 || len(lDist) != len(rDist) {
		return false
	}
	for i := range lDist {
		matched := false
		for j := range lJoin {
			if lJoin[j] == lDist[i] && rJoin[j] == rDist[i] {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func hasCoveringJoinIndex(indexes []JoinIndexInfo, joinCols []string) bool {
	for _, idx := range indexes {
		if len(idx.Columns) == 0 {
			continue
		}
		// Index leading column(s) must match join keys.
		if slices.Contains(joinCols, idx.Columns[0]) {
			return true
		}
	}
	return false
}

func betterJoinTree(cand, prev *JoinTreeNode) bool {
	if cand == nil {
		return false
	}
	if prev == nil {
		return true
	}
	if cand.TotalScore < prev.TotalScore*(1.0-joinCostTieEpsilon) {
		return true
	}
	if prev.TotalScore < cand.TotalScore*(1.0-joinCostTieEpsilon) {
		return false
	}
	// Deterministic tie-breaking: prefer fewer network bytes, then authored order.
	if cand.Cost.Network != prev.Cost.Network {
		return cand.Cost.Network < prev.Cost.Network
	}
	return cand.Strategy < prev.Strategy
}
