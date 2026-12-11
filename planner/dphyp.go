package planner

import (
	"fmt"
	"math"
	"math/bits"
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
		rels   RelMask
		relSet ColSet
		ops    []*JoinInputTree
	}
	infoMap := make(map[*JoinInputTree]subInfo)
	var collect func(*JoinInputTree) subInfo
	collect = func(node *JoinInputTree) subInfo {
		if node == nil {
			return subInfo{}
		}
		if node.IsLeaf {
			var mask RelMask
			if node.RelIdx >= 0 && node.RelIdx < 64 {
				mask = SingletonRel(node.RelIdx)
			}
			var set ColSet
			if node.RelIdx >= 0 {
				set.Add(ColumnID(node.RelIdx))
			}
			si := subInfo{rels: mask, relSet: set}
			infoMap[node] = si
			return si
		}
		li := collect(node.Left)
		ri := collect(node.Right)
		si := subInfo{
			rels:   li.rels.Union(ri.rels),
			relSet: li.relSet.Union(ri.relSet),
			ops:    append(append(slices.Clone(li.ops), ri.ops...), node),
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
			if p.Left >= 0 && p.Left < 64 {
				if lInfo.rels.Contains(p.Left) {
					sesLeft = sesLeft.Add(p.Left)
				} else if rInfo.rels.Contains(p.Left) {
					sesRight = sesRight.Add(p.Left)
				}
			}
			if p.Right >= 0 && p.Right < 64 {
				if lInfo.rels.Contains(p.Right) {
					sesLeft = sesLeft.Add(p.Right)
				} else if rInfo.rels.Contains(p.Right) {
					sesRight = sesRight.Add(p.Right)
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
			// Check reverse associativity: R1 opB (R2 opA R3) == (R1 opB R2) opA R3.
			// Under Moerkotte & Neumann CD-C, reverse associativity depends on whether
			// opA's predicate rejects NULLs on its left input (R2), i.e., opA.NullRejectingLeft.
			if !joinAssocValid(opB.JoinType, opA.JoinType, opA.NullRejectingLeft) {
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
	if spec.HasTableStat {
		rows = estimateLeafRowsFromTableStat(spec.TableStat, spec.Filters)
	} else {
		rows = EstimateRelationCardinality(JoinRelationInput{
			Name:     spec.Name,
			Stats:    spec.Stats,
			HasStats: spec.HasStats,
			Filters:  spec.Filters,
		})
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
	var relMask RelMask
	if idx >= 0 && idx < 64 {
		relMask = SingletonRel(idx)
	}
	return &JoinTreeNode{
		IsLeaf:         true,
		RelIdx:         idx,
		RelName:        spec.Name,
		RelMask:        relMask,
		OutputDist:     dist,
		OutputDistCols: slices.Clone(spec.DistKeyCols),
		EstimatedRows:  rows,
		RowBytes:       width,
		Cost:           scanCost,
		TotalScore:     obj.Score(scanCost),
	}
}

func estimateLeafRowsFromTableStat(stat TableStatistic, filters []JoinFilterHint) float64 {
	base := stat.Rows().Normalize(defaultUnknownRelationRows).Value
	if base <= 0 || len(filters) == 0 {
		return base
	}
	catFilters := make([]CatalogFilter, 0, len(filters))
	var inSels []float64
	for _, f := range filters {
		path := f.Column
		if path != "" && path[0] != '/' {
			if _, ok := stat.Column(path); !ok {
				if _, okSlash := stat.Column("/" + path); okSlash {
					path = "/" + path
				}
			}
		}
		if f.Op == JoinFilterIn {
			k := float64(f.InCount)
			if k <= 0 {
				inSels = append(inSels, 0.001)
			} else if col, ok := stat.Column(path); ok {
				nonNull := max(0.0, 1.0-col.NullFraction())
				ndv := max(1.0, col.Distinct().Value)
				inSels = append(inSels, clampSelectivity(k*nonNull/ndv, 1.0/max(base, 1.0), nonNull))
			} else {
				inSels = append(inSels, clampSelectivity(0.1*k, 0.01, 0.9))
			}
			continue
		}
		cf := CatalogFilter{
			Path:      path,
			Op:        f.Op,
			LowerJSON: f.LowerJSON,
			UpperJSON: f.UpperJSON,
		}
		if f.Op == JoinFilterNeq && f.LowerJSON != "" {
			cf.Values = []string{f.LowerJSON}
		}
		catFilters = append(catFilters, cf)
	}
	sel := 1.0
	if len(catFilters) > 0 && len(inSels) == 0 {
		sel = EstimateTableSelectivity(stat, catFilters).Value
	} else if len(catFilters) > 0 {
		allSels := append(inSels, EstimateTableSelectivity(stat, catFilters).Value)
		sel = CombineSelectivitiesBackoff(allSels)
	} else if len(inSels) > 0 {
		sel = CombineSelectivitiesBackoff(inSels)
	}
	if sel <= 0 {
		return 0
	}
	est := base * sel
	if est < 1.0 {
		est = 1.0
	}
	if est > base {
		est = base
	}
	return est
}

// extractEdgeSideSets extracts the left and right relation sets of e for
// arbitrary relation counts (including indices >= 64 that do not fit in 64-bit
// RelMask).
func extractEdgeSideSets(e JoinHyperedge, n int) (leftSet, rightSet ColSet) {
	e.Left.ForEach(func(r int) bool {
		if r >= 0 && r < n {
			leftSet.Add(ColumnID(r))
		}
		return true
	})
	e.Right.ForEach(func(r int) bool {
		if r >= 0 && r < n {
			rightSet.Add(ColumnID(r))
		}
		return true
	})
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

func normalizeHyperedges(edges []JoinHyperedge, n int) []JoinHyperedge {
	out := make([]JoinHyperedge, 0, len(edges))
	for _, e := range edges {
		leftSet, rightSet := extractEdgeSideSets(e, n)
		if leftSet.Empty() || rightSet.Empty() || leftSet.Overlaps(rightSet) {
			continue
		}
		var l, r RelMask
		leftSet.ForEach(func(c ColumnID) bool {
			if c < 64 {
				l = l.Add(int(c))
			}
			return true
		})
		rightSet.ForEach(func(c ColumnID) bool {
			if c < 64 {
				r = r.Add(int(c))
			}
			return true
		})
		e.Left = l
		e.Right = r
		if e.TES.Empty() && !l.Empty() && !r.Empty() {
			e.TES = l.Union(r)
		}
		out = append(out, e)
	}
	return out
}

type dphypSolver struct {
	hg        JoinHypergraph
	n         int
	dp        map[RelMask]*JoinTreeNode
	leaves    []*JoinTreeNode
	pairs     int
	probes    int
	maxProbes int
	exceeded  bool
	predsBuf  []JoinEdgeInput
}

func (s *dphypSolver) solve() (JoinTreePlan, bool) {
	s.maxProbes = max(s.hg.MaxCsgCmpPairs*64, 1<<20)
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
	// Enumerate non-empty subsets of nbh in strictly ascending order with zero
	// allocations: sub = (sub - nbh) & nbh walks every non-empty submask.
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.probes++
		if s.probes > s.maxProbes {
			s.exceeded = true
			return
		}
		next := s1.Union(sub)
		if s.dp[next] != nil {
			s.emitCsg(next)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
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
	// Iterate neighbors in descending index order per Moerkotte & Neumann
	// Algorithm 2 using bits.LeadingZeros64 with zero heap allocations.
	for rem := uint64(nbh); rem != 0; {
		vj := 63 - bits.LeadingZeros64(rem)
		rem &^= uint64(1) << uint(vj)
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
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.probes++
		if s.probes > s.maxProbes {
			s.exceeded = true
			return
		}
		nextS2 := s2.Union(sub)
		if s.dp[nextS2] != nil {
			s.tryEmitCsgCmp(s1, nextS2)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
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

	// Collect all eligible hyperedges connecting s1 and s2 using reusable scratch buffer.
	preds := s.predsBuf[:0]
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
				s.predsBuf = preds[:0]
				return
			}
			preds = append(preds, e.Predicates...)
		}
	}
	s.predsBuf = preds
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

	prev := s.dp[union]
	cand := costDistributedJoinStepWithSets(
		lNode, rNode,
		ColSet{low: uint64(lNode.RelMask)},
		ColSet{low: uint64(rNode.RelMask)},
		joinType, preds, s.hg.Relations, s.hg.Config, s.hg.Objective, prev,
	)
	if cand != nil {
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
	treeSets := make([]ColSet, n)
	for i := 0; i < n; i++ {
		relToTree[i] = i
		treeRels[i] = []int{i}
		treeSets[i].Add(ColumnID(i))
	}

	type gooEdge struct {
		edge   JoinHyperedge
		lefts  []int
		rights []int
		used   bool
	}
	edges := make([]gooEdge, len(hg.Edges))
	hasNonInnerOrConflicts := false
	for i, e := range hg.Edges {
		leftSet, rightSet := extractEdgeSideSets(e, n)
		var ls, rs []int
		leftSet.ForEach(func(c ColumnID) bool { ls = append(ls, int(c)); return true })
		rightSet.ForEach(func(c ColumnID) bool { rs = append(rs, int(c)); return true })
		if (e.JoinType != JoinInner && e.JoinType != JoinCross) || len(e.ConflictRules) > 0 {
			hasNonInnerOrConflicts = true
		}
		edges[i] = gooEdge{edge: e, lefts: ls, rights: rs}
	}

	// For N > 64, 64-bit RelMask cannot represent relations >= 64, so CD-C
	// conflict rules cannot be verified via RelMask. When any non-inner edge or
	// conflict rule is present with N > 64, execute edges in authored post-order
	// rather than silently dropping conflict checks and mis-ordering outer/semi/anti joins.
	preserveOrder := n > 64 && hasNonInnerOrConflicts

	type pairKey struct{ a, b int }
	type pairAccum struct {
		joinType JoinType
		swapped  bool
		preds    []JoinEdgeInput
		copied   bool
		valid    bool
	}

	connected := make(map[pairKey]int, len(edges))
	accums := make([]pairAccum, 0, len(edges))
	pairOrder := make([]pairKey, 0, len(edges))

	pairs := 0
	for len(trees) > 1 {
		bestI, bestJ := -1, -1
		var bestCand *JoinTreeNode

		if preserveOrder {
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
				// Apply the earliest ready edge in authored order with exact L/R orientation.
				preds := ge.edge.Predicates
				copiedPreds := false
				ge.used = true
				// Merge any additional inner edges connecting the same (tL, tR) pair
				// only when this step itself is an inner/cross join.
				if ge.edge.JoinType == JoinInner || ge.edge.JoinType == JoinCross {
					for ej := ei + 1; ej < len(edges); ej++ {
						oe := &edges[ej]
						if oe.used || (oe.edge.JoinType != JoinInner && oe.edge.JoinType != JoinCross) ||
							len(oe.lefts) == 0 || len(oe.rights) == 0 {
							continue
						}
						oL, oR := relToTree[oe.lefts[0]], relToTree[oe.rights[0]]
						if !((oL == tL && oR == tR) || (oL == tR && oR == tL)) {
							continue
						}
						same := true
						for _, r := range oe.lefts[1:] {
							if relToTree[r] != oL {
								same = false
								break
							}
						}
						for _, r := range oe.rights[1:] {
							if relToTree[r] != oR {
								same = false
								break
							}
						}
						if same {
							if !copiedPreds {
								preds = slices.Clone(preds)
								copiedPreds = true
							}
							preds = append(preds, oe.edge.Predicates...)
							oe.used = true
						}
					}
				}
				pairs++
				bestCand = costDistributedJoinStepWithSets(
					trees[tL], trees[tR],
					treeSets[tL], treeSets[tR],
					ge.edge.JoinType, preds, hg.Relations, hg.Config, hg.Objective, nil,
				)
				bestI, bestJ = tL, tR
				if bestI > bestJ {
					bestI, bestJ = bestJ, bestI
				}
				break
			}
		} else {
			// Group all eligible active hyperedges by the pair of current subtrees they connect.
			clear(connected)
			accums = accums[:0]
			pairOrder = pairOrder[:0]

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
				// All 64 relation indices 0..63 fit in RelMask, so CD-C conflict
				// rules are strictly enforced up to N <= 64.
				if n <= 64 {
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
				accIdx, exists := connected[pk]
				if !exists {
					connected[pk] = len(accums)
					accums = append(accums, pairAccum{
						joinType: ge.edge.JoinType,
						swapped:  swapped,
						preds:    ge.edge.Predicates,
						valid:    true,
					})
					pairOrder = append(pairOrder, pk)
				} else {
					acc := &accums[accIdx]
					if (acc.joinType == JoinInner || acc.joinType == JoinCross) &&
						(ge.edge.JoinType == JoinInner || ge.edge.JoinType == JoinCross) {
						if ge.edge.JoinType == JoinInner {
							acc.joinType = JoinInner
						}
						if !acc.copied {
							acc.preds = slices.Clone(acc.preds)
							acc.copied = true
						}
						acc.preds = append(acc.preds, ge.edge.Predicates...)
					} else {
						// Never silently merge or drop distinct non-inner edges connecting the same pair.
						acc.valid = false
					}
				}
			}

			for i, pk := range pairOrder {
				acc := &accums[i]
				if !acc.valid {
					continue
				}
				pairs++
				lIdx, rIdx := pk.a, pk.b
				if acc.swapped {
					lIdx, rIdx = pk.b, pk.a
				}
				cand := costDistributedJoinStepWithSets(
					trees[lIdx], trees[rIdx],
					treeSets[lIdx], treeSets[rIdx],
					acc.joinType, acc.preds, hg.Relations, hg.Config, hg.Objective, bestCand,
				)
				if cand != nil {
					bestI, bestJ = pk.a, pk.b
					bestCand = cand
				}
			}
		}

		if bestCand == nil {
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
			bestCand = costDistributedJoinStepWithSets(
				trees[bestI], trees[bestJ],
				treeSets[bestI], treeSets[bestJ],
				JoinCross, nil, hg.Relations, hg.Config, hg.Objective, nil,
			)
		}

		// Merge bestJ into bestI and compact trees[last] into bestJ in O(1).
		trees[bestI] = bestCand
		treeRels[bestI] = append(treeRels[bestI], treeRels[bestJ]...)
		treeSets[bestI].UnionWith(treeSets[bestJ])
		for _, r := range treeRels[bestJ] {
			relToTree[r] = bestI
		}
		last := len(trees) - 1
		if bestJ != last {
			trees[bestJ] = trees[last]
			treeRels[bestJ] = treeRels[last]
			treeSets[bestJ] = treeSets[last]
			for _, r := range treeRels[bestJ] {
				relToTree[r] = bestJ
			}
		}
		trees = trees[:last]
		treeRels = treeRels[:last]
		treeSets = treeSets[:last]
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
	return costDistributedJoinStepWithSets(
		left, right,
		ColSet{low: uint64(left.RelMask)},
		ColSet{low: uint64(right.RelMask)},
		joinType, preds, relations, cfg, obj, nil,
	)
}

func costDistributedJoinStepWithSets(
	left, right *JoinTreeNode,
	leftSet, rightSet ColSet,
	joinType JoinType,
	preds []JoinEdgeInput,
	relations []JoinRelationSpec,
	cfg CostConfig,
	obj Objective,
	incumbent *JoinTreeNode,
) *JoinTreeNode {
	outRows := estimateJoinCardinalityAdvancedSets(
		left.EstimatedRows, right.EstimatedRows,
		relations, preds, joinType, leftSet, rightSet,
	)
	outWidth := left.RowBytes + right.RowBytes
	if joinType == JoinSemi || joinType == JoinAnti {
		outWidth = left.RowBytes
	}

	var lKeyBuf, rKeyBuf [4]string
	leftKeys, rightKeys := appendSideJoinKeyNamesSets(lKeyBuf[:0], rKeyBuf[:0], preds, leftSet, rightSet)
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

	hasBest := false
	var bestStrategy JoinStrategy
	var bestCost Cost
	var bestScore float64
	var bestDist Distribution
	var bestDistCols []string
	var bestBuildRight bool

	considerCost := func(strategy JoinStrategy, totalCost Cost, outDist Distribution, outDistCols []string, br bool) {
		score := obj.Score(totalCost)
		if math.IsNaN(score) {
			return
		}
		if hasBest && !betterJoinMetrics(score, totalCost.Network, strategy, bestScore, bestCost.Network, bestStrategy) {
			return
		}
		hasBest = true
		bestStrategy = strategy
		bestCost = totalCost
		bestScore = score
		bestDist = outDist
		bestDistCols = outDistCols
		bestBuildRight = br
	}
	consider := func(strategy JoinStrategy, stepCost Cost, outDist Distribution, outDistCols []string, br bool) {
		considerCost(strategy, left.Cost.Plus(right.Cost).Plus(stepCost), outDist, outDistCols, br)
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
				left.OutputDistCols,
				buildRight,
			)
		}

		// Strategy 3: Broadcast Right (replicate right to all left shards).
		// Valid for Inner, Cross, Left, Semi, Anti!
		if (rBytes <= cfg.MaxBroadcastBytes || right.OutputDist.Kind == DistributionReplicated) &&
			joinType != JoinRight && joinType != JoinFull {
			execShards := max(1.0, float64(max(1, left.OutputDist.Partitions)))
			netFanout := execShards
			if right.OutputDist.Kind == DistributionReplicated {
				netFanout = 0
			}
			netCost := rBytes * netFanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
			rpcStartup := cfg.NetworkRPCRoundTrip
			if netFanout == 0 {
				rpcStartup = 0
			}
			consider(
				JoinStrategyBroadcastRight,
				Cost{
					Startup: rpcStartup + baseHashStartup,
					CPU:     baseHashCPU + crossPenalty,
					IO:      spillIO,
					Network: netCost,
					Memory:  rBytes + hashMem/execShards,
				},
				left.OutputDist,
				left.OutputDistCols,
				true,
			)
		}

		// Strategy 4: Broadcast Left (replicate left to all right shards).
		// Valid for Inner, Cross, Right!
		if (lBytes <= cfg.MaxBroadcastBytes || left.OutputDist.Kind == DistributionReplicated) &&
			(joinType == JoinInner || joinType == JoinCross || joinType == JoinRight) {
			execShards := max(1.0, float64(max(1, right.OutputDist.Partitions)))
			netFanout := execShards
			if left.OutputDist.Kind == DistributionReplicated {
				netFanout = 0
			}
			netCost := lBytes * netFanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
			rpcStartup := cfg.NetworkRPCRoundTrip
			if netFanout == 0 {
				rpcStartup = 0
			}
			consider(
				JoinStrategyBroadcastLeft,
				Cost{
					Startup: rpcStartup + baseHashStartup,
					CPU:     baseHashCPU + crossPenalty,
					IO:      spillIO,
					Network: netCost,
					Memory:  lBytes + hashMem/execShards,
				},
				right.OutputDist,
				right.OutputDistCols,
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
				leftKeys,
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
				left.OutputDistCols,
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
			considerCost(
				JoinStrategyIndexNestedLoop,
				inlCost,
				left.OutputDist,
				left.OutputDistCols,
				false,
			)
		}
	}

	if !hasBest {
		return nil
	}
	if incumbent != nil && !betterJoinMetrics(bestScore, bestCost.Network, bestStrategy, incumbent.TotalScore, incumbent.Cost.Network, incumbent.Strategy) {
		return nil
	}
	return &JoinTreeNode{
		IsLeaf:         false,
		RelMask:        left.RelMask.Union(right.RelMask),
		Left:           left,
		Right:          right,
		JoinType:       joinType,
		Strategy:       bestStrategy,
		BuildRight:     bestBuildRight,
		Edges:          slices.Clone(preds),
		OutputDist:     bestDist,
		OutputDistCols: slices.Clone(bestDistCols),
		EstimatedRows:  outRows,
		RowBytes:       outWidth,
		Cost:           bestCost,
		TotalScore:     bestScore,
	}
}

func appendSideJoinKeyNamesSets(lKeys, rKeys []string, preds []JoinEdgeInput, leftSet, rightSet ColSet) ([]string, []string) {
	for _, p := range preds {
		if p.Left < 0 || p.Right < 0 {
			continue
		}
		lc, rc := ColumnID(p.Left), ColumnID(p.Right)
		if leftSet.Contains(lc) && rightSet.Contains(rc) {
			lKeys = append(lKeys, p.LeftCol)
			rKeys = append(rKeys, p.RightCol)
		} else if rightSet.Contains(lc) && leftSet.Contains(rc) {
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

func betterJoinMetrics(candScore, candNet float64, candStrat JoinStrategy, prevScore, prevNet float64, prevStrat JoinStrategy) bool {
	candNaN := math.IsNaN(candScore)
	prevNaN := math.IsNaN(prevScore)
	if candNaN {
		return false
	}
	if prevNaN {
		return true
	}
	candInf := math.IsInf(candScore, 1)
	prevInf := math.IsInf(prevScore, 1)
	if candInf != prevInf {
		return prevInf
	}
	if !candInf {
		if candScore < prevScore*(1.0-joinCostTieEpsilon) {
			return true
		}
		if prevScore < candScore*(1.0-joinCostTieEpsilon) {
			return false
		}
	}
	// Deterministic tie-breaking: prefer fewer network bytes, then strategy order.
	if candNet != prevNet {
		if math.IsNaN(candNet) {
			return false
		}
		if math.IsNaN(prevNet) {
			return true
		}
		return candNet < prevNet
	}
	return candStrat < prevStrat
}

func betterJoinTree(cand, prev *JoinTreeNode) bool {
	if cand == nil || math.IsNaN(cand.TotalScore) {
		return false
	}
	if prev == nil {
		return true
	}
	return betterJoinMetrics(cand.TotalScore, cand.Cost.Network, cand.Strategy, prev.TotalScore, prev.Cost.Network, prev.Strategy)
}
