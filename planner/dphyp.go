package planner

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strings"
	"sync"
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
	JoinStrategyMerge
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
	case JoinStrategyMerge:
		return "merge-join"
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
	OutputOrdering []string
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
	count := n.leafCount()
	out := make([]int, 0, count)
	return n.appendLeaves(out)
}

func (n *JoinTreeNode) leafCount() int {
	if n == nil {
		return 0
	}
	if n.IsLeaf {
		return 1
	}
	return n.Left.leafCount() + n.Right.leafCount()
}

func (n *JoinTreeNode) appendLeaves(dst []int) []int {
	if n == nil {
		return dst
	}
	if n.IsLeaf {
		return append(dst, n.RelIdx)
	}
	dst = n.Left.appendLeaves(dst)
	return n.Right.appendLeaves(dst)
}

func isReorderedTree(root *JoinTreeNode) bool {
	expected := 0
	reordered := false
	var walk func(n *JoinTreeNode)
	walk = func(n *JoinTreeNode) {
		if n == nil || reordered {
			return
		}
		if n.IsLeaf {
			if n.RelIdx != expected {
				reordered = true
			}
			expected++
			return
		}
		walk(n.Left)
		walk(n.Right)
	}
	walk(root)
	return reordered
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

var dphypScratchPool = sync.Pool{New: func() any { return new(dphypScratch) }}

type dphypScratch struct {
	adjInline   [16]RelMask
	binaryAdj   []RelMask
	predsInline [8]JoinEdgeInput
	dpInline    [64]*JoinTreeNode
	dpFlatBuf   []*JoinTreeNode
	dpTable     []dphypDPSlot
	dpDirty     []uint32
	dpDirtyAll  bool
	dpLen       int
	hyperEdges  []int
	normEdges   []JoinHyperedge
	leafSlab    []JoinTreeNode
	leaves      []*JoinTreeNode
	arena       joinNodeArena
	solver      dphypSolver
}

func (sc *dphypScratch) resetAndRelease(n int) {
	if n > 0 && n <= len(sc.leafSlab) {
		clear(sc.leafSlab[:n])
	}
	if n > 0 && n <= len(sc.leaves) {
		clear(sc.leaves[:n])
	}
	if sc.dpLen > 0 {
		if n <= 6 {
			clear(sc.dpInline[:sc.dpLen])
		} else if sc.dpLen <= len(sc.dpFlatBuf) {
			clear(sc.dpFlatBuf[:sc.dpLen])
		}
	}
	sc.dpLen = 0
	if sc.dpDirtyAll || len(sc.dpDirty)*4 >= len(sc.dpTable) {
		clear(sc.dpTable)
	} else {
		for _, pos := range sc.dpDirty {
			sc.dpTable[pos] = dphypDPSlot{}
		}
	}
	sc.dpDirty = sc.dpDirty[:0]
	sc.dpDirtyAll = false
	if n <= len(sc.adjInline) {
		clear(sc.adjInline[:n])
	} else if n <= len(sc.binaryAdj) {
		clear(sc.binaryAdj[:n])
	}
	sc.hyperEdges = sc.hyperEdges[:0]
	clear(sc.normEdges)
	sc.normEdges = sc.normEdges[:0]
	sc.solver.predsBuf = sc.solver.predsBuf[:0]
	sc.arena.reset()
	sc.solver.hg = JoinHypergraph{}
	sc.solver.leaves = nil
	sc.solver.dpFlat = nil
	sc.solver.dpTable = nil
	sc.solver.dpDirty = nil
	sc.solver.hyperEdges = nil
	dphypScratchPool.Put(sc)
}

func buildOwnedLeaves(hg JoinHypergraph) []*JoinTreeNode {
	n := len(hg.Relations)
	leafSlab := make([]JoinTreeNode, n)
	leaves := make([]*JoinTreeNode, n)
	for i := range n {
		leafSlab[i] = buildLeafJoinNodeValue(i, hg.Relations[i], hg.Config, hg.Objective)
		leaves[i] = &leafSlab[i]
	}
	return leaves
}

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

	if n == 1 {
		leaf := buildLeafJoinNodeValue(0, hg.Relations[0], hg.Config, hg.Objective)
		return JoinTreePlan{
			Root:      &leaf,
			Algorithm: "dphyp",
			Subplans:  1,
		}
	}

	if n <= hg.DPhypMaxRelations {
		sc := dphypScratchPool.Get().(*dphypScratch)
		if cap(sc.leafSlab) < n {
			sc.leafSlab = make([]JoinTreeNode, n)
		} else {
			sc.leafSlab = sc.leafSlab[:n]
		}
		if cap(sc.leaves) < n {
			sc.leaves = make([]*JoinTreeNode, n)
		} else {
			sc.leaves = sc.leaves[:n]
		}
		for i := range n {
			sc.leafSlab[i] = buildLeafJoinNodeValue(i, hg.Relations[i], hg.Config, hg.Objective)
			sc.leaves[i] = &sc.leafSlab[i]
		}

		sc.normEdges = normalizeHyperedgesInto(sc.normEdges[:0], hg.Edges, n)
		hgDPhyp := hg
		hgDPhyp.Edges = sc.normEdges

		var dpFlat []*JoinTreeNode
		var dpTable []dphypDPSlot
		if n <= 6 {
			size := 1 << uint(n)
			dpFlat = sc.dpInline[:size]
			sc.dpLen = size
		} else if n <= dphypFlatMaxRelations {
			size := 1 << uint(n)
			if cap(sc.dpFlatBuf) < size {
				sc.dpFlatBuf = make([]*JoinTreeNode, size)
			} else {
				sc.dpFlatBuf = sc.dpFlatBuf[:size]
			}
			dpFlat = sc.dpFlatBuf
			sc.dpLen = size
		} else {
			if len(sc.dpTable) == 0 {
				sc.dpTable = make([]dphypDPSlot, nextIndexPow2(min(1<<min(n, 12), 256)))
			}
			dpTable = sc.dpTable
			sc.dpDirty = sc.dpDirty[:0]
			sc.dpDirtyAll = false
		}

		var binaryAdj []RelMask
		if n <= len(sc.adjInline) {
			binaryAdj = sc.adjInline[:n]
		} else {
			if cap(sc.binaryAdj) < n {
				sc.binaryAdj = make([]RelMask, n)
			} else {
				sc.binaryAdj = sc.binaryAdj[:n]
			}
			binaryAdj = sc.binaryAdj
		}

		hyperEdges := sc.hyperEdges[:0]
		for i := range sc.normEdges {
			e := &sc.normEdges[i]
			if e.Left.Count() == 1 && e.Right.Count() == 1 {
				u := e.Left.LowestBit()
				v := e.Right.LowestBit()
				binaryAdj[u] |= SingletonRel(v)
				binaryAdj[v] |= SingletonRel(u)
			} else {
				hyperEdges = append(hyperEdges, i)
			}
		}
		sc.hyperEdges = hyperEdges

		predsBuf := sc.solver.predsBuf[:0]
		if cap(predsBuf) == 0 {
			predsBuf = sc.predsInline[:0]
		}
		sc.solver = dphypSolver{
			hg:         hgDPhyp,
			n:          n,
			dpFlat:     dpFlat,
			dpTable:    dpTable,
			dpDirty:    sc.dpDirty[:0],
			hyperEdges: hyperEdges,
			leaves:     sc.leaves,
			arena:      sc.arena,
			predsBuf:   predsBuf,
		}
		plan, ok := sc.solver.solve(binaryAdj)
		// Sync arena/dpTable/dpDirty back so release clears and pools grown slices.
		sc.arena = sc.solver.arena
		sc.dpTable = sc.solver.dpTable
		sc.dpDirty = sc.solver.dpDirty
		sc.dpDirtyAll = sc.solver.dpDirtyAll
		if ok {
			plan.Root = cloneJoinTreeOwned(plan.Root)
			sc.resetAndRelease(n)
			return plan
		}
		sc.resetAndRelease(n)
	}

	hg.Edges = normalizeHyperedgesInto(make([]JoinHyperedge, 0, len(hg.Edges)), hg.Edges, n)
	return planJoinTreeGOO(hg, buildOwnedLeaves(hg))
}

const dphypFlatMaxRelations = 12

func buildLeafJoinNodeValue(idx int, spec JoinRelationSpec, cfg CostConfig, obj Objective) JoinTreeNode {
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
	return JoinTreeNode{
		IsLeaf:         true,
		RelIdx:         idx,
		RelName:        spec.Name,
		RelMask:        relMask,
		OutputDist:     dist,
		OutputDistCols: spec.DistKeyCols,
		OutputOrdering: spec.Ordering,
		EstimatedRows:  rows,
		RowBytes:       width,
		Cost:           scanCost,
		TotalScore:     obj.scoreNormalized(scanCost),
	}
}

func estimateLeafRowsFromTableStat(stat TableStatistic, filters []JoinFilterHint) float64 {
	base := stat.Rows().Normalize(defaultUnknownRelationRows).Value
	if base <= 0 || len(filters) == 0 {
		return base
	}
	var catBuf [8]CatalogFilter
	catFilters := catBuf[:0]
	var inSelsBuf [4]float64
	inSels := inSelsBuf[:0]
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
				return 0
			}
			// Contradiction check: IN (...) AND IS NULL on the same column.
			for _, other := range filters {
				if other.Op == JoinFilterIsNull && other.Column == f.Column {
					return 0
				}
			}
			if col, ok := stat.Column(path); ok {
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
		catSel := EstimateTableSelectivity(stat, catFilters).Value
		if catSel <= 0 {
			return 0
		}
		allSels := append(inSels, catSel)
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

type chunkBuf[T any] struct {
	head   []T
	chunks [][]T
	at     int
	used   int
}

func (c *chunkBuf[T]) alloc(n, minFirst int) []T {
	if n <= 0 {
		return nil
	}
	if c.head == nil {
		size := max(minFirst, 32)
		for size < n {
			size *= 2
		}
		c.head = make([]T, size)
		c.used = n
		return c.head[:n:n]
	}
	if c.at == 0 {
		if n <= len(c.head)-c.used {
			start := c.used
			c.used += n
			return c.head[start:c.used:c.used]
		}
		c.at, c.used = 1, 0
	}
	for c.at <= len(c.chunks) {
		chunk := c.chunks[c.at-1]
		if n <= len(chunk)-c.used {
			start := c.used
			c.used += n
			return chunk[start:c.used:c.used]
		}
		c.at++
		c.used = 0
	}
	size := len(c.head) * 2
	if len(c.chunks) != 0 {
		size = len(c.chunks[len(c.chunks)-1]) * 2
	}
	for size < n {
		size *= 2
	}
	chunk := make([]T, size)
	c.chunks = append(c.chunks, chunk)
	c.used = n
	return chunk[:n:n]
}

func (c *chunkBuf[T]) reset() {
	if c.head == nil {
		return
	}
	if c.at == 0 {
		if c.used > 0 {
			clear(c.head[:c.used])
		}
	} else {
		clear(c.head)
		for i := 0; i < c.at-1 && i < len(c.chunks); i++ {
			clear(c.chunks[i])
		}
		if c.at-1 < len(c.chunks) && c.used > 0 {
			clear(c.chunks[c.at-1][:c.used])
		}
	}
	c.at = 0
	c.used = 0
}

type joinNodeArena struct {
	nodes chunkBuf[JoinTreeNode]
	edges chunkBuf[JoinEdgeInput]
	cols  chunkBuf[string]
}

func (a *joinNodeArena) allocNode() *JoinTreeNode {
	return &a.nodes.alloc(1, 64)[0]
}

func (a *joinNodeArena) copyEdges(preds []JoinEdgeInput) []JoinEdgeInput {
	if len(preds) == 0 {
		return nil
	}
	dst := a.edges.alloc(len(preds), 64)
	copy(dst, preds)
	return dst
}

func (a *joinNodeArena) copyStrings(vals []string) []string {
	if len(vals) == 0 {
		return nil
	}
	dst := a.cols.alloc(len(vals), 32)
	copy(dst, vals)
	return dst
}

func (a *joinNodeArena) reset() {
	a.nodes.reset()
	a.edges.reset()
	a.cols.reset()
}

func cloneJoinTreeOwned(root *JoinTreeNode) *JoinTreeNode {
	if root == nil {
		return nil
	}
	var numNodes, numEdges, numCols int
	var count func(*JoinTreeNode)
	count = func(n *JoinTreeNode) {
		if n == nil {
			return
		}
		numNodes++
		if !n.IsLeaf {
			numEdges += len(n.Edges)
			numCols += len(n.OutputDistCols) + len(n.OutputOrdering)
			count(n.Left)
			count(n.Right)
		}
	}
	count(root)
	nodes := make([]JoinTreeNode, numNodes)
	var edges []JoinEdgeInput
	if numEdges > 0 {
		edges = make([]JoinEdgeInput, numEdges)
	}
	var cols []string
	if numCols > 0 {
		cols = make([]string, numCols)
	}
	ni, ei, ci := 0, 0, 0
	var clone func(*JoinTreeNode) *JoinTreeNode
	clone = func(n *JoinTreeNode) *JoinTreeNode {
		if n == nil {
			return nil
		}
		dst := &nodes[ni]
		ni++
		*dst = *n
		if n.IsLeaf {
			return dst
		}
		if len(n.Edges) > 0 {
			end := ei + len(n.Edges)
			copy(edges[ei:end], n.Edges)
			dst.Edges = edges[ei:end:end]
			ei = end
		}
		if len(n.OutputDistCols) > 0 {
			end := ci + len(n.OutputDistCols)
			copy(cols[ci:end], n.OutputDistCols)
			dst.OutputDistCols = cols[ci:end:end]
			ci = end
		}
		if len(n.OutputOrdering) > 0 {
			end := ci + len(n.OutputOrdering)
			copy(cols[ci:end], n.OutputOrdering)
			dst.OutputOrdering = cols[ci:end:end]
			ci = end
		}
		dst.Left = clone(n.Left)
		dst.Right = clone(n.Right)
		return dst
	}
	return clone(root)
}

type dphypDPSlot struct {
	mask RelMask
	node *JoinTreeNode
}

type dphypSolver struct {
	hg         JoinHypergraph
	n          int
	dpFlat     []*JoinTreeNode
	dpTable    []dphypDPSlot
	dpDirty    []uint32
	dpDirtyAll bool
	dpCount    int
	hyperEdges []int
	subplans   int
	leaves     []*JoinTreeNode
	arena      joinNodeArena
	pairs      int
	probes     int
	maxProbes  int
	exceeded   bool
	predsBuf   []JoinEdgeInput
}

func dphypMaskHash(m RelMask) uint64 {
	x := uint64(m) * 0x9e3779b97f4a7c15
	return x ^ (x >> 32)
}

func (s *dphypSolver) getDP(mask RelMask) *JoinTreeNode {
	if s.dpFlat != nil {
		return s.dpFlat[mask]
	}
	if len(s.dpTable) == 0 {
		return nil
	}
	m := uint64(len(s.dpTable) - 1)
	for pos := dphypMaskHash(mask) & m; ; pos = (pos + 1) & m {
		slot := s.dpTable[pos]
		if slot.mask == 0 {
			return nil
		}
		if slot.mask == mask {
			return slot.node
		}
	}
}

func (s *dphypSolver) growDPTable() {
	old := s.dpTable
	size := max(64, len(old)*2)
	next := make([]dphypDPSlot, size)
	m := uint64(size - 1)
	for _, slot := range old {
		if slot.mask == 0 {
			continue
		}
		pos := dphypMaskHash(slot.mask) & m
		for next[pos].mask != 0 {
			pos = (pos + 1) & m
		}
		next[pos] = slot
	}
	s.dpTable = next
	s.dpDirty = s.dpDirty[:0]
	s.dpDirtyAll = true
}

func (s *dphypSolver) setDP(mask RelMask, node *JoinTreeNode) {
	if s.dpFlat != nil {
		if s.dpFlat[mask] == nil && node != nil {
			s.subplans++
		}
		s.dpFlat[mask] = node
		return
	}
	if (s.dpCount+1)*10 > len(s.dpTable)*7 {
		s.growDPTable()
	}
	m := uint64(len(s.dpTable) - 1)
	for pos := dphypMaskHash(mask) & m; ; pos = (pos + 1) & m {
		slot := &s.dpTable[pos]
		if slot.mask == 0 {
			slot.mask = mask
			slot.node = node
			s.dpCount++
			if !s.dpDirtyAll {
				s.dpDirty = append(s.dpDirty, uint32(pos))
			}
			if node != nil {
				s.subplans++
			}
			return
		}
		if slot.mask == mask {
			slot.node = node
			return
		}
	}
}

func (s *dphypSolver) solve(binaryAdj []RelMask) (JoinTreePlan, bool) {
	s.maxProbes = max(s.hg.MaxCsgCmpPairs*64, 1<<20)
	for i := 0; i < s.n; i++ {
		s.setDP(SingletonRel(i), s.leaves[i])
	}

	// Main DPhyp loop: iterate i from N-1 down to 0.
	for i := s.n - 1; i >= 0; i-- {
		if s.exceeded {
			return JoinTreePlan{}, false
		}
		si := SingletonRel(i)
		s.emitCsg(si, binaryAdj)
		s.enumerateCsgRec(si, PrefixMask(i), binaryAdj)
	}
	if s.exceeded {
		return JoinTreePlan{}, false
	}

	full := (RelMask(1) << uint(s.n)) - 1
	root := s.getDP(full)
	if root == nil {
		// Disconnected graph: combine maximal connected components via cross-product.
		root = s.combineDisconnectedComponents(full)
	}
	return JoinTreePlan{
		Root:        root,
		Algorithm:   "dphyp",
		CsgCmpPairs: s.pairs,
		Subplans:    s.subplans,
		Reordered:   isReorderedTree(root),
	}, true
}

// neighborhood computes N(sub, forbidden) over hyperedges: for each hyperedge
// (u, v) whose source endpoint is contained in sub and whose target endpoint is
// completely disjoint from (sub ∪ forbidden), add the minimal relation of the
// target endpoint to the neighborhood.
func (s *dphypSolver) neighborhood(sub, forbidden RelMask, binaryAdj []RelMask) RelMask {
	excl := sub.Union(forbidden)
	var nbh RelMask
	for w := uint64(sub); w != 0; w &= w - 1 {
		nbh |= binaryAdj[bits.TrailingZeros64(w)]
	}
	nbh &^= excl
	for _, idx := range s.hyperEdges {
		e := &s.hg.Edges[idx]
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

func (s *dphypSolver) enumerateCsgRec(s1, x RelMask, binaryAdj []RelMask) {
	if s.exceeded {
		return
	}
	nbh := s.neighborhood(s1, x, binaryAdj)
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
		if s.getDP(next) != nil {
			s.emitCsg(next, binaryAdj)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.enumerateCsgRec(s1.Union(sub), nextForbidden, binaryAdj)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) emitCsg(s1 RelMask, binaryAdj []RelMask) {
	if s.exceeded {
		return
	}
	minBit := s1.LowestBit()
	x := s1.Union(PrefixMask(minBit))
	nbh := s.neighborhood(s1, x, binaryAdj)
	if nbh.Empty() {
		return
	}
	// Iterate neighbors in descending index order per Moerkotte & Neumann
	// Algorithm 2 using bits.LeadingZeros64 with zero heap allocations.
	for rem := uint64(nbh); rem != 0; {
		vj := 63 - bits.LeadingZeros64(rem)
		rem &^= uint64(1) << uint(vj)
		s2 := SingletonRel(vj)
		if s.getDP(s2) != nil {
			s.tryEmitCsgCmp(s1, s2)
			if s.exceeded {
				return
			}
		}
		s.enumerateCmpRec(s1, s2, x.Union(nbh.Intersect(PrefixMask(vj))), binaryAdj)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) enumerateCmpRec(s1, s2, x RelMask, binaryAdj []RelMask) {
	if s.exceeded {
		return
	}
	nbh := s.neighborhood(s2, x, binaryAdj)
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
		if s.getDP(nextS2) != nil {
			s.tryEmitCsgCmp(s1, nextS2)
			if s.exceeded {
				return
			}
		}
	}
	nextForbidden := x.Union(nbh)
	for sub := (RelMask(0) - nbh) & nbh; sub != 0; sub = (sub - nbh) & nbh {
		s.enumerateCmpRec(s1, s2.Union(sub), nextForbidden, binaryAdj)
		if s.exceeded {
			return
		}
	}
}

func (s *dphypSolver) tryEmitCsgCmp(s1, s2 RelMask) {
	leftPlan := s.getDP(s1)
	rightPlan := s.getDP(s2)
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

	prev := s.getDP(union)
	var eval joinStepEval
	if evalDistributedJoinStepWithSets(
		&eval,
		lNode, rNode,
		ColSet{low: uint64(lNode.RelMask)},
		ColSet{low: uint64(rNode.RelMask)},
		joinType, preds, s.hg.Relations, s.hg.Config, s.hg.Objective, prev,
	) {
		s.setDP(union, eval.materialize(&s.arena, preds))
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
	// Find maximal connected subsets present in DP table that partition full.
	var components []*JoinTreeNode
	remaining := full
	for !remaining.Empty() {
		var bestMask RelMask
		bestSize := 0
		if s.dpFlat != nil {
			for m := RelMask(1); int(m) < len(s.dpFlat); m++ {
				if s.dpFlat[m] != nil && m.SubsetOf(remaining) {
					if cnt := m.Count(); cnt > bestSize {
						bestSize = cnt
						bestMask = m
					}
				}
			}
		} else {
			for _, slot := range s.dpTable {
				if slot.mask != 0 && slot.mask.SubsetOf(remaining) && slot.mask.Count() > bestSize {
					bestSize = slot.mask.Count()
					bestMask = slot.mask
				}
			}
		}
		if bestMask.Empty() {
			bit := remaining.LowestBit()
			bestMask = SingletonRel(bit)
		}
		components = append(components, s.getDP(bestMask))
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
		var eval joinStepEval
		if evalDistributedJoinStepWithSets(
			&eval,
			cur, components[i],
			ColSet{low: uint64(cur.RelMask)},
			ColSet{low: uint64(components[i].RelMask)},
			JoinCross, nil, s.hg.Relations, s.hg.Config, s.hg.Objective, nil,
		) {
			cur = eval.materialize(&s.arena, nil)
		}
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
	// Intrusive linked lists (headRel/tailRel/nextRel) track members per tree
	// without allocating per-tree slices.
	intSlab := make([]int, 4*n)
	relToTree := intSlab[:n]
	headRel := intSlab[n : 2*n]
	tailRel := intSlab[2*n : 3*n]
	nextRel := intSlab[3*n : 4*n]
	treeSets := make([]ColSet, n)
	for i := 0; i < n; i++ {
		relToTree[i] = i
		headRel[i] = i
		tailRel[i] = i
		nextRel[i] = -1
		treeSets[i].Add(ColumnID(i))
	}

	type gooEdge struct {
		edge        JoinHyperedge
		leftInline  [2]int
		leftLen     int
		leftExtra   []int
		rightInline [2]int
		rightLen    int
		rightExtra  []int
		used        bool
	}
	edges := make([]gooEdge, len(hg.Edges))
	hasNonInnerOrConflicts := false
	for i, e := range hg.Edges {
		leftSet, rightSet := extractEdgeSideSets(e, n)
		ge := gooEdge{edge: e}
		leftSet.ForEach(func(c ColumnID) bool {
			if ge.leftLen < len(ge.leftInline) {
				ge.leftInline[ge.leftLen] = int(c)
			} else {
				ge.leftExtra = append(ge.leftExtra, int(c))
			}
			ge.leftLen++
			return true
		})
		rightSet.ForEach(func(c ColumnID) bool {
			if ge.rightLen < len(ge.rightInline) {
				ge.rightInline[ge.rightLen] = int(c)
			} else {
				ge.rightExtra = append(ge.rightExtra, int(c))
			}
			ge.rightLen++
			return true
		})
		if (e.JoinType != JoinInner && e.JoinType != JoinCross) || len(e.ConflictRules) > 0 {
			hasNonInnerOrConflicts = true
		}
		edges[i] = ge
	}

	edgeSideTree := func(inline [2]int, total int, extra []int) (int, bool) {
		if total == 0 {
			return -1, false
		}
		t := relToTree[inline[0]]
		if total == 1 {
			return t, true
		}
		if relToTree[inline[1]] != t {
			return -1, false
		}
		for _, r := range extra {
			if relToTree[r] != t {
				return -1, false
			}
		}
		return t, true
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

	type pairSlot struct {
		key uint64
		idx int32
		gen uint32
	}
	pairSlots := make([]pairSlot, max(64, nextIndexPow2(len(edges)*2+1)))
	var pairGen uint32 = 1
	packPair := func(pk pairKey) uint64 {
		return uint64(uint32(pk.a)) | uint64(uint32(pk.b))<<32
	}
	pairHash := func(k uint64) uint64 {
		x := k * 0x9e3779b97f4a7c15
		return x ^ (x >> 32)
	}
	lookupPair := func(pk pairKey) (int, bool) {
		k := packPair(pk)
		m := uint64(len(pairSlots) - 1)
		for pos := pairHash(k) & m; ; pos = (pos + 1) & m {
			sl := pairSlots[pos]
			if sl.gen != pairGen {
				return 0, false
			}
			if sl.key == k {
				return int(sl.idx), true
			}
		}
	}
	insertPair := func(pk pairKey, idx int, count int) {
		if (count+1)*10 > len(pairSlots)*7 {
			old := pairSlots
			next := make([]pairSlot, len(old)*2)
			m := uint64(len(next) - 1)
			for _, sl := range old {
				if sl.gen != pairGen {
					continue
				}
				pos := pairHash(sl.key) & m
				for next[pos].gen == pairGen {
					pos = (pos + 1) & m
				}
				next[pos] = sl
			}
			pairSlots = next
		}
		k := packPair(pk)
		m := uint64(len(pairSlots) - 1)
		for pos := pairHash(k) & m; ; pos = (pos + 1) & m {
			sl := &pairSlots[pos]
			if sl.gen != pairGen {
				*sl = pairSlot{key: k, idx: int32(idx), gen: pairGen}
				return
			}
		}
	}
	accums := make([]pairAccum, 0, len(edges))
	pairOrder := make([]pairKey, 0, len(edges))
	arena := joinNodeArena{}
	arena.nodes.head = make([]JoinTreeNode, max(1, n-1))
	arena.edges.head = make([]JoinEdgeInput, max(1, len(edges)))

	pairs := 0
	for len(trees) > 1 {
		bestI, bestJ := -1, -1
		hasBest := false
		var bestEval joinStepEval
		var bestPreds []JoinEdgeInput

		if preserveOrder {
			for ei := range edges {
				ge := &edges[ei]
				if ge.used || ge.leftLen == 0 || ge.rightLen == 0 {
					continue
				}
				tL, allL := edgeSideTree(ge.leftInline, ge.leftLen, ge.leftExtra)
				if !allL {
					continue
				}
				tR, allR := edgeSideTree(ge.rightInline, ge.rightLen, ge.rightExtra)
				if !allR {
					continue
				}
				if tR == tL {
					ge.used = true
					continue
				}
				// Apply the earliest ready edge in authored order with exact L/R orientation.
				preds := ge.edge.Predicates
				copiedPreds := false
				ge.used = true
				if ge.edge.JoinType == JoinInner || ge.edge.JoinType == JoinCross {
					for ej := ei + 1; ej < len(edges); ej++ {
						oe := &edges[ej]
						if oe.used || (oe.edge.JoinType != JoinInner && oe.edge.JoinType != JoinCross) ||
							oe.leftLen == 0 || oe.rightLen == 0 {
							continue
						}
						oL, okL := edgeSideTree(oe.leftInline, oe.leftLen, oe.leftExtra)
						if !okL {
							continue
						}
						oR, okR := edgeSideTree(oe.rightInline, oe.rightLen, oe.rightExtra)
						if !okR || !((oL == tL && oR == tR) || (oL == tR && oR == tL)) {
							continue
						}
						if !copiedPreds {
							preds = slices.Clone(preds)
							copiedPreds = true
						}
						preds = append(preds, oe.edge.Predicates...)
						oe.used = true
					}
				}
				pairs++
				if evalDistributedJoinStepWithSets(
					&bestEval,
					trees[tL], trees[tR],
					treeSets[tL], treeSets[tR],
					ge.edge.JoinType, preds, hg.Relations, hg.Config, hg.Objective, nil,
				) {
					hasBest = true
					bestPreds = preds
					bestI, bestJ = tL, tR
					if bestI > bestJ {
						bestI, bestJ = bestJ, bestI
					}
				}
				break
			}
		} else {
			pairGen++
			if pairGen == 0 {
				clear(pairSlots)
				pairGen = 1
			}
			accums = accums[:0]
			pairOrder = pairOrder[:0]

			for ei := range edges {
				ge := &edges[ei]
				if ge.used || ge.leftLen == 0 || ge.rightLen == 0 {
					continue
				}
				tL, allL := edgeSideTree(ge.leftInline, ge.leftLen, ge.leftExtra)
				if !allL {
					continue
				}
				tR, allR := edgeSideTree(ge.rightInline, ge.rightLen, ge.rightExtra)
				if !allR {
					continue
				}
				if tR == tL {
					ge.used = true
					continue
				}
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
				accIdx, exists := lookupPair(pk)
				if !exists {
					insertPair(pk, len(accums), len(accums))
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
						acc.valid = false
					}
				}
			}

			var candEval joinStepEval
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
				var inc *joinStepEval
				if hasBest {
					inc = &bestEval
				}
				if evalDistributedJoinStepWithIncumbent(
					&candEval,
					trees[lIdx], trees[rIdx],
					treeSets[lIdx], treeSets[rIdx],
					acc.joinType, acc.preds, hg.Relations, hg.Config, hg.Objective, inc,
				) {
					hasBest = true
					bestEval = candEval
					bestPreds = acc.preds
					bestI, bestJ = pk.a, pk.b
				}
			}
		}

		if !hasBest {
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
			evalDistributedJoinStepWithSets(
				&bestEval,
				trees[bestI], trees[bestJ],
				treeSets[bestI], treeSets[bestJ],
				JoinCross, nil, hg.Relations, hg.Config, hg.Objective, nil,
			)
			bestPreds = nil
		}

		// Materialize ONLY the single winning merge step into the slab arena!
		trees[bestI] = bestEval.materialize(&arena, bestPreds)
		// Splice bestJ's intrusive relation list onto bestI in O(|bestJ|).
		for r := headRel[bestJ]; r != -1; r = nextRel[r] {
			relToTree[r] = bestI
		}
		nextRel[tailRel[bestI]] = headRel[bestJ]
		tailRel[bestI] = tailRel[bestJ]
		treeSets[bestI].UnionWith(treeSets[bestJ])

		last := len(trees) - 1
		if bestJ != last {
			trees[bestJ] = trees[last]
			headRel[bestJ] = headRel[last]
			tailRel[bestJ] = tailRel[last]
			treeSets[bestJ] = treeSets[last]
			for r := headRel[bestJ]; r != -1; r = nextRel[r] {
				relToTree[r] = bestJ
			}
		}
		trees = trees[:last]
		headRel = headRel[:last]
		tailRel = tailRel[:last]
		treeSets = treeSets[:last]
	}

	root := trees[0]
	return JoinTreePlan{
		Root:        root,
		Algorithm:   "goo",
		CsgCmpPairs: pairs,
		Subplans:    2*n - 1,
		Reordered:   isReorderedTree(root),
	}
}

type joinStepEval struct {
	left              *JoinTreeNode
	right             *JoinTreeNode
	joinType          JoinType
	strategy          JoinStrategy
	buildRight        bool
	outDist           Distribution
	outDistColsInline [4]string
	outDistColsLen    int
	outDistColsExtra  []string
	outOrderingInline [4]string
	outOrderingLen    int
	outOrderingExtra  []string
	outRows           float64
	outWidth          float64
	cost              Cost
	score             float64
}

func (e *joinStepEval) setOutDistCols(cols []string) {
	e.outDistColsLen = len(cols)
	if len(cols) <= len(e.outDistColsInline) {
		copy(e.outDistColsInline[:], cols)
		e.outDistColsExtra = nil
		return
	}
	e.outDistColsExtra = slices.Clone(cols)
}

func (e *joinStepEval) outDistColsSlice() []string {
	if e.outDistColsLen == 0 {
		return nil
	}
	if e.outDistColsExtra != nil {
		return e.outDistColsExtra
	}
	return e.outDistColsInline[:e.outDistColsLen]
}

func (e *joinStepEval) setOutOrdering(cols []string) {
	e.outOrderingLen = len(cols)
	if len(cols) <= len(e.outOrderingInline) {
		copy(e.outOrderingInline[:], cols)
		e.outOrderingExtra = nil
		return
	}
	e.outOrderingExtra = slices.Clone(cols)
}

func (e *joinStepEval) outOrderingSlice() []string {
	if e.outOrderingLen == 0 {
		return nil
	}
	if e.outOrderingExtra != nil {
		return e.outOrderingExtra
	}
	return e.outOrderingInline[:e.outOrderingLen]
}

func (e *joinStepEval) materialize(arena *joinNodeArena, preds []JoinEdgeInput) *JoinTreeNode {
	var node *JoinTreeNode
	var edges []JoinEdgeInput
	var distCols []string
	var ordering []string
	rawDistCols := e.outDistColsSlice()
	rawOrdering := e.outOrderingSlice()
	if arena != nil {
		node = arena.allocNode()
		edges = arena.copyEdges(preds)
		distCols = arena.copyStrings(rawDistCols)
		ordering = arena.copyStrings(rawOrdering)
	} else {
		node = &JoinTreeNode{}
		edges = slices.Clone(preds)
		distCols = slices.Clone(rawDistCols)
		ordering = slices.Clone(rawOrdering)
	}
	*node = JoinTreeNode{
		IsLeaf:         false,
		RelMask:        e.left.RelMask.Union(e.right.RelMask),
		Left:           e.left,
		Right:          e.right,
		JoinType:       e.joinType,
		Strategy:       e.strategy,
		BuildRight:     e.buildRight,
		Edges:          edges,
		OutputDist:     e.outDist,
		OutputDistCols: distCols,
		OutputOrdering: ordering,
		EstimatedRows:  e.outRows,
		RowBytes:       e.outWidth,
		Cost:           e.cost,
		TotalScore:     e.score,
	}
	return node
}

// costDistributedJoinStep evaluates all legal physical join strategies
// (Colocated, BroadcastLeft, BroadcastRight, Shuffle, Merge, IndexNestedLoop,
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
	var eval joinStepEval
	if !evalDistributedJoinStepWithSets(
		&eval,
		left, right,
		ColSet{low: uint64(left.RelMask)},
		ColSet{low: uint64(right.RelMask)},
		joinType, preds, relations, cfg, obj, nil,
	) {
		return nil
	}
	return eval.materialize(nil, preds)
}

func evalDistributedJoinStepWithSets(
	out *joinStepEval,
	left, right *JoinTreeNode,
	leftSet, rightSet ColSet,
	joinType JoinType,
	preds []JoinEdgeInput,
	relations []JoinRelationSpec,
	cfg CostConfig,
	obj Objective,
	incumbent *JoinTreeNode,
) bool {
	var incEval *joinStepEval
	var incVal joinStepEval
	if incumbent != nil {
		incVal = joinStepEval{
			score:    incumbent.TotalScore,
			cost:     incumbent.Cost,
			strategy: incumbent.Strategy,
		}
		incEval = &incVal
	}
	return evalDistributedJoinStepWithIncumbent(out, left, right, leftSet, rightSet, joinType, preds, relations, cfg, obj, incEval)
}

func evalDistributedJoinStepWithIncumbent(
	out *joinStepEval,
	left, right *JoinTreeNode,
	leftSet, rightSet ColSet,
	joinType JoinType,
	preds []JoinEdgeInput,
	relations []JoinRelationSpec,
	cfg CostConfig,
	obj Objective,
	incumbent *joinStepEval,
) bool {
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
	crossPenalty := 0.0
	if len(preds) == 0 {
		crossPenalty = 1e6
	}

	// Spill-aware build-side choice for local and partitioned hash joins.
	buildRight, hashStartup, hashCPU, hashIO, hashMem := chooseHashBuildSide(
		left.EstimatedRows, left.RowBytes,
		right.EstimatedRows, right.RowBytes,
		outRows, joinType, maxShards, cfg, obj,
	)
	localBuildRight, localStartup, localCPU, localIO, localMem := buildRight, hashStartup, hashCPU, hashIO, hashMem
	if maxShards > 1 && !isDistributed {
		localBuildRight, localStartup, localCPU, localIO, localMem = chooseHashBuildSide(
			left.EstimatedRows, left.RowBytes,
			right.EstimatedRows, right.RowBytes,
			outRows, joinType, 1, cfg, obj,
		)
	}

	hasBest := false
	var best joinStepEval
	best.joinType = joinType
	best.outRows = outRows
	best.outWidth = outWidth

	considerCost := func(
		lChild, rChild *JoinTreeNode,
		strategy JoinStrategy,
		totalCost Cost,
		outDist Distribution,
		outDistCols []string,
		outOrdering []string,
		br bool,
	) {
		score := obj.scoreNormalized(totalCost)
		if math.IsNaN(score) {
			return
		}
		if hasBest && !betterJoinMetrics(score, totalCost.Network, strategy, best.score, best.cost.Network, best.strategy) {
			return
		}
		hasBest = true
		best.left = lChild
		best.right = rChild
		best.strategy = strategy
		best.cost = totalCost
		best.score = score
		best.outDist = outDist
		best.setOutDistCols(outDistCols)
		best.setOutOrdering(outOrdering)
		best.buildRight = br
	}
	consider := func(
		strategy JoinStrategy,
		stepCost Cost,
		outDist Distribution,
		outDistCols []string,
		outOrdering []string,
		br bool,
	) {
		considerCost(left, right, strategy, left.Cost.Plus(right.Cost).Plus(stepCost), outDist, outDistCols, outOrdering, br)
	}

	colocated := isDistributed && len(leftKeys) > 0 &&
		left.OutputDist.Kind == DistributionHash && right.OutputDist.Kind == DistributionHash &&
		left.OutputDist.Partitions == right.OutputDist.Partitions &&
		distKeysAligned(left.OutputDistCols, leftKeys, right.OutputDistCols, rightKeys)

	// Strategy 1: Local Hash Join (when both sides are Singleton).
	if !isDistributed {
		consider(
			JoinStrategyHashLocal,
			Cost{Startup: localStartup, CPU: localCPU + crossPenalty, IO: localIO, Memory: localMem},
			Distribution{Kind: DistributionSingleton, Partitions: 1},
			nil,
			nil,
			localBuildRight,
		)
	} else {
		// Strategy 2: Colocated Hash Join (zero network shuffle when both sides
		// are hash-partitioned on matching equijoin keys with same shard count!).
		if colocated {
			consider(
				JoinStrategyColocated,
				Cost{Startup: hashStartup, CPU: hashCPU, IO: hashIO, Memory: hashMem},
				left.OutputDist,
				left.OutputDistCols,
				nil,
				buildRight,
			)
		}

		// Strategy 3: Broadcast Right (replicate right to all left shards; right is build side).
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
			bcastMem := right.EstimatedRows * (right.RowBytes + 32)
			bSpillIO, bSpillCPU := cfg.spillPenalty(bcastMem)
			bStartup := rpcStartup + right.EstimatedRows*cfg.HashBuildRowCPU
			bCPU := right.EstimatedRows*cfg.HashBuildRowCPU + left.EstimatedRows*cfg.HashProbeRowCPU + outRows*0.2 + bSpillCPU + crossPenalty
			consider(
				JoinStrategyBroadcastRight,
				Cost{
					Startup: bStartup,
					CPU:     bCPU,
					IO:      bSpillIO,
					Network: netCost,
					Memory:  bcastMem,
				},
				left.OutputDist,
				left.OutputDistCols,
				nil,
				true,
			)
		}

		// Strategy 4: Broadcast Left (replicate left to all right shards; left is build side).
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
			bcastMem := left.EstimatedRows * (left.RowBytes + 32)
			bSpillIO, bSpillCPU := cfg.spillPenalty(bcastMem)
			bStartup := rpcStartup + left.EstimatedRows*cfg.HashBuildRowCPU
			bCPU := left.EstimatedRows*cfg.HashBuildRowCPU + right.EstimatedRows*cfg.HashProbeRowCPU + outRows*0.2 + bSpillCPU + crossPenalty
			consider(
				JoinStrategyBroadcastLeft,
				Cost{
					Startup: bStartup,
					CPU:     bCPU,
					IO:      bSpillIO,
					Network: netCost,
					Memory:  bcastMem,
				},
				right.OutputDist,
				right.OutputDistCols,
				nil,
				false,
			)
		}

		// Strategy 5: Shuffle / Repartition Hash Join.
		// Check partial alignment: if either side is already hash-partitioned on a
		// non-empty subset of the equijoin keys at maxShards, keep that side local
		// and shuffle only the other side on the matching key subset!
		if len(leftKeys) > 0 {
			netBytes := lBytes + rBytes
			outCols := leftKeys
			if left.OutputDist.Kind == DistributionHash && left.OutputDist.Partitions == maxShards &&
				distColsSubsetOfJoinKeys(left.OutputDistCols, leftKeys) {
				if rBytes < netBytes {
					netBytes = rBytes
					outCols = left.OutputDistCols
				}
			}
			if right.OutputDist.Kind == DistributionHash && right.OutputDist.Partitions == maxShards &&
				distColsSubsetOfJoinKeys(right.OutputDistCols, rightKeys) {
				if lBytes < netBytes {
					netBytes = lBytes
					outCols = right.OutputDistCols
				}
			}
			outDist := Distribution{Kind: DistributionHash, Partitions: maxShards}
			consider(
				JoinStrategyShuffle,
				Cost{
					Startup: cfg.NetworkRPCRoundTrip + hashStartup,
					CPU:     hashCPU + (left.EstimatedRows+right.EstimatedRows)*0.3,
					IO:      hashIO,
					Network: netBytes * cfg.NetworkByteCost,
					Memory:  hashMem,
				},
				outDist,
				outCols,
				nil,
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
				nil,
				buildRight,
			)
		}
	}

	// Strategy 6: Merge Join when both inputs are already sorted on equijoin keys
	// and execute locally or colocated (zero hash-build startup/memory, preserves ordering).
	if len(left.OutputOrdering) > 0 && len(right.OutputOrdering) > 0 && len(leftKeys) > 0 && (!isDistributed || colocated) &&
		orderingMatchesJoinKeys(left.OutputOrdering, leftKeys) &&
		orderingMatchesJoinKeys(right.OutputOrdering, rightKeys) {
		var mergeOrd []string
		switch joinType {
		case JoinInner, JoinLeft, JoinSemi, JoinAnti:
			mergeOrd = left.OutputOrdering
		case JoinRight:
			mergeOrd = right.OutputOrdering
		}
		outDist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		var outDistCols []string
		if colocated {
			outDist = left.OutputDist
			outDistCols = left.OutputDistCols
		}
		consider(
			JoinStrategyMerge,
			Cost{
				Startup: 0,
				CPU:     (left.EstimatedRows+right.EstimatedRows)*cfg.MergeJoinRowCPU + outRows*0.2,
				Memory:  (left.RowBytes + right.RowBytes) * 64,
			},
			outDist,
			outDistCols,
			mergeOrd,
			false,
		)
	}

	// Strategy 7: Symmetric Index Nested-Loop / Lookup Join.
	// - Right as indexed inner is valid ONLY for Inner, Left, Semi, Anti (never Right/Full).
	// - Left as indexed inner is valid ONLY for Inner (swapped children) and Right.
	evalINLJ := func(outer, inner *JoinTreeNode, innerKeys []string, swapForCanonical bool) {
		if !inner.IsLeaf || len(innerKeys) == 0 || inner.RelIdx < 0 || inner.RelIdx >= len(relations) {
			return
		}
		matchedIdx, ok := bestCoveringJoinIndex(relations[inner.RelIdx].Indexes, innerKeys)
		if !ok {
			return
		}
		baseInnerRows := max(inner.EstimatedRows, relationBaseRows(relations[inner.RelIdx]))
		matchesPerProbe := max(1.0, outRows/max(1.0, outer.EstimatedRows))
		if matchedIdx.Unique && allIndexColsIn(matchedIdx.Columns, innerKeys) {
			matchesPerProbe = 1.0
		}
		lookupNet := 0.0
		lookupStartup := 0.0
		if isDistributed {
			lookupNet = outer.EstimatedRows * matchesPerProbe * inner.RowBytes * cfg.NetworkByteCost * 0.25
			lookupStartup = cfg.NetworkRPCRoundTrip * 0.5
		}
		probeCPU := outer.EstimatedRows * (cfg.IndexProbeCPU*math.Log2(max(2, baseInnerRows)) + (matchesPerProbe-1.0)*0.5)
		probeIO := outer.EstimatedRows * cfg.RandomPageIO * (0.35 + 0.15*(matchesPerProbe-1.0))
		inlCost := outer.Cost.Plus(Cost{
			Startup: lookupStartup,
			CPU:     probeCPU + outRows*0.2,
			IO:      probeIO,
			Network: lookupNet,
			Memory:  inner.RowBytes * 64,
		})
		lChild, rChild := left, right
		if swapForCanonical {
			lChild, rChild = right, left
		}
		considerCost(
			lChild, rChild,
			JoinStrategyIndexNestedLoop,
			inlCost,
			outer.OutputDist,
			outer.OutputDistCols,
			outer.OutputOrdering,
			false,
		)
	}
	if right.IsLeaf && len(rightKeys) > 0 && right.RelIdx >= 0 && right.RelIdx < len(relations) && len(relations[right.RelIdx].Indexes) > 0 &&
		(joinType == JoinInner || joinType == JoinLeft || joinType == JoinSemi || joinType == JoinAnti) {
		evalINLJ(left, right, rightKeys, false)
	}
	if left.IsLeaf && len(leftKeys) > 0 && left.RelIdx >= 0 && left.RelIdx < len(relations) && len(relations[left.RelIdx].Indexes) > 0 {
		if joinType == JoinInner {
			evalINLJ(right, left, leftKeys, true)
		} else if joinType == JoinRight {
			evalINLJ(right, left, leftKeys, false)
		}
	}

	if !hasBest {
		return false
	}
	if incumbent != nil && !betterJoinMetrics(best.score, best.cost.Network, best.strategy, incumbent.score, incumbent.cost.Network, incumbent.strategy) {
		return false
	}
	*out = best
	return true
}

func chooseHashBuildSide(
	lRows, lWidth, rRows, rWidth, outRows float64,
	joinType JoinType,
	shards uint32,
	cfg CostConfig,
	obj Objective,
) (buildRight bool, startup, cpu, io, mem float64) {
	div := max(1.0, float64(max(1, shards)))
	memR := rRows * (rWidth + 32) / div
	if joinType == JoinSemi || joinType == JoinAnti {
		spIO, spCPU := cfg.spillPenalty(memR)
		return true, rRows * cfg.HashBuildRowCPU / div, rRows*cfg.HashBuildRowCPU + lRows*cfg.HashProbeRowCPU + outRows*0.2 + spCPU, spIO, memR
	}
	memL := lRows * (lWidth + 32) / div
	stR := rRows * cfg.HashBuildRowCPU / div
	cpuR := rRows*cfg.HashBuildRowCPU + lRows*cfg.HashProbeRowCPU + outRows*0.2
	stL := lRows * cfg.HashBuildRowCPU / div
	cpuL := lRows*cfg.HashBuildRowCPU + rRows*cfg.HashProbeRowCPU + outRows*0.2
	if memR <= cfg.WorkMemBytes && memL <= cfg.WorkMemBytes {
		scoreR := stR*obj.StartupWeight + cpuR*obj.CPUWeight + memR*obj.MemoryWeight
		scoreL := stL*obj.StartupWeight + cpuL*obj.CPUWeight + memL*obj.MemoryWeight
		if scoreL < scoreR*(1.0-joinCostTieEpsilon) || (math.Abs(scoreL-scoreR) <= max(1.0, scoreR)*joinCostTieEpsilon && lRows < rRows) {
			return false, stL, cpuL, 0, memL
		}
		return true, stR, cpuR, 0, memR
	}
	spIOR, spCPUR := cfg.spillPenalty(memR)
	cpuR += spCPUR
	scoreR := obj.scoreNormalized(Cost{Startup: stR, CPU: cpuR, IO: spIOR, Memory: memR})

	spIOL, spCPUL := cfg.spillPenalty(memL)
	cpuL += spCPUL
	scoreL := obj.scoreNormalized(Cost{Startup: stL, CPU: cpuL, IO: spIOL, Memory: memL})

	if scoreL < scoreR*(1.0-joinCostTieEpsilon) || (math.Abs(scoreL-scoreR) <= max(1.0, scoreR)*joinCostTieEpsilon && lRows < rRows) {
		return false, stL, cpuL, spIOL, memL
	}
	return true, stR, cpuR, spIOR, memR
}

func distColsSubsetOfJoinKeys(distCols, joinKeys []string) bool {
	if len(distCols) == 0 || len(joinKeys) == 0 {
		return false
	}
	for _, dc := range distCols {
		if !slices.Contains(joinKeys, dc) {
			return false
		}
	}
	return true
}

func orderingMatchesJoinKeys(ordering, joinKeys []string) bool {
	if len(ordering) == 0 || len(joinKeys) == 0 {
		return false
	}
	// Leading prefix of ordering must match a join key (for composite keys,
	// every key in the prefix up to min(len(ordering), len(joinKeys)) must match).
	if len(ordering) < len(joinKeys) {
		return false
	}
	for i := range joinKeys {
		if ordering[i] != joinKeys[i] {
			return false
		}
	}
	return true
}

func bestCoveringJoinIndex(indexes []JoinIndexInfo, joinCols []string) (JoinIndexInfo, bool) {
	var best JoinIndexInfo
	bestScore := -1
	for _, idx := range indexes {
		if len(idx.Columns) == 0 || !slices.Contains(joinCols, idx.Columns[0]) {
			continue
		}
		score := 1
		for i := 1; i < len(idx.Columns); i++ {
			if slices.Contains(joinCols, idx.Columns[i]) {
				score++
			} else {
				break
			}
		}
		if idx.Unique && score == len(idx.Columns) {
			score += 100
		}
		if score > bestScore {
			bestScore = score
			best = idx
		}
	}
	return best, bestScore >= 0
}

func allIndexColsIn(indexCols, joinCols []string) bool {
	for _, c := range indexCols {
		if !slices.Contains(joinCols, c) {
			return false
		}
	}
	return len(indexCols) > 0
}

func relationBaseRows(spec JoinRelationSpec) float64 {
	if spec.HasTableStat {
		return spec.TableStat.Rows().Normalize(defaultUnknownRelationRows).Value
	}
	if spec.HasStats {
		return float64(spec.Stats.RowCount)
	}
	return defaultUnknownRelationRows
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
