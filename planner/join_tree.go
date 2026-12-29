package planner

import (
	"fmt"
	"math"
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
	JoinStrategyMerge
)

func (s JoinStrategy) String() string {
	names := [...]string{
		JoinStrategyHashLocal:       "hash-local",
		JoinStrategyColocated:       "colocated-hash",
		JoinStrategyBroadcastLeft:   "broadcast-left",
		JoinStrategyBroadcastRight:  "broadcast-right",
		JoinStrategyShuffle:         "shuffle-hash",
		JoinStrategyIndexNestedLoop: "index-nested-loop",
		JoinStrategyNestedLoop:      "nested-loop",
		JoinStrategyMerge:           "merge-join",
	}
	if int(s) < len(names) && names[s] != "" {
		return names[s]
	}
	return "unknown"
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

func (n *JoinTreeNode) checkReordered(expected *int) bool {
	if n == nil {
		return false
	}
	if n.IsLeaf {
		if n.RelIdx != *expected {
			return true
		}
		*expected++
		return false
	}
	return n.Left.checkReordered(expected) || n.Right.checkReordered(expected)
}

func (root *JoinTreeNode) isReordered() bool {
	expected := 0
	return root.checkReordered(&expected)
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

// Callers overwrite the entire buffer or clear it before reuse.
func resizeJoinBuffer[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, n)
	}
	return buf[:n]
}

type joinNodeRef uint32

// joinNodeLink stores child indices parallel to joinNodeArena.nodes so DPhyp
// never writes or scans *JoinTreeNode pointers during DP search.
type joinNodeLink struct {
	left  joinNodeRef
	right joinNodeRef
}

func buildJoinLeaves(hg *JoinHypergraph, arena *joinNodeArena) {
	n := len(hg.Relations)
	if cap(arena.nodes) < n {
		arena.nodes = make([]JoinTreeNode, n)
	} else {
		arena.nodes = arena.nodes[:n]
	}
	for i := range n {
		arena.nodes[i] = buildLeafJoinNodeValue(i, hg.Relations[i], hg.Config, hg.Objective)
	}
}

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
		col, hasCol := lookupTableStatCol(stat, f.Column)
		path := f.Column
		if path != "" && path[0] != '/' {
			if _, ok := stat.Column(path); !ok && hasCol {
				path = "/" + path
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
			if hasCol {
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
	return clampEstimatedRows(base, sel)
}

func clampEstimatedRows(base, sel float64) float64 {
	if sel <= 0 {
		return 0
	}
	return min(base, max(1.0, base*sel))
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
	nodes []JoinTreeNode
	links []joinNodeLink
	edges chunkBuf[JoinEdgeInput]
	cols  chunkBuf[string]
}

func (a *joinNodeArena) node(ref joinNodeRef) *JoinTreeNode {
	return &a.nodes[ref-1]
}

func (a *joinNodeArena) allocNode() (joinNodeRef, *JoinTreeNode) {
	idx := len(a.nodes)
	a.nodes = append(a.nodes, JoinTreeNode{})
	a.links = append(a.links, joinNodeLink{})
	return joinNodeRef(idx + 1), &a.nodes[idx]
}

func (a *joinNodeArena) allocNodeDirect() (joinNodeRef, *JoinTreeNode) {
	idx := len(a.nodes)
	a.nodes = append(a.nodes, JoinTreeNode{})
	return joinNodeRef(idx + 1), &a.nodes[idx]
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

func copySubSlice[T any](buf []T, pos *int, src []T) []T {
	if len(src) == 0 {
		return nil
	}
	end := *pos + len(src)
	copy(buf[*pos:end], src)
	out := buf[*pos:end:end]
	*pos = end
	return out
}

func (a *joinNodeArena) countTree(ref joinNodeRef, numNodes, numEdges, numCols *int) {
	if ref == 0 {
		return
	}
	*numNodes++
	n := &a.nodes[ref-1]
	if !n.IsLeaf {
		*numEdges += len(n.Edges)
		*numCols += len(n.OutputDistCols) + len(n.OutputOrdering)
		lk := a.links[ref-1]
		a.countTree(lk.left, numNodes, numEdges, numCols)
		a.countTree(lk.right, numNodes, numEdges, numCols)
	}
}

func (a *joinNodeArena) cloneTree(ref joinNodeRef, nodes []JoinTreeNode, edges []JoinEdgeInput, cols []string, ni, ei, ci *int) *JoinTreeNode {
	if ref == 0 {
		return nil
	}
	n := &a.nodes[ref-1]
	dst := &nodes[*ni]
	*ni++
	*dst = *n
	if n.IsLeaf {
		return dst
	}
	dst.Edges = copySubSlice(edges, ei, n.Edges)
	dst.OutputDistCols = copySubSlice(cols, ci, n.OutputDistCols)
	dst.OutputOrdering = copySubSlice(cols, ci, n.OutputOrdering)
	lk := a.links[ref-1]
	dst.Left = a.cloneTree(lk.left, nodes, edges, cols, ni, ei, ci)
	dst.Right = a.cloneTree(lk.right, nodes, edges, cols, ni, ei, ci)
	return dst
}

func (a *joinNodeArena) materializeTree(root joinNodeRef) *JoinTreeNode {
	if root == 0 {
		return nil
	}
	var numNodes, numEdges, numCols int
	a.countTree(root, &numNodes, &numEdges, &numCols)
	nodes := make([]JoinTreeNode, numNodes)
	var edges []JoinEdgeInput
	if numEdges > 0 {
		edges = make([]JoinEdgeInput, numEdges)
	}
	var cols []string
	if numCols > 0 {
		cols = make([]string, numCols)
	}
	var ni, ei, ci int
	return a.cloneTree(root, nodes, edges, cols, &ni, &ei, &ci)
}

func (a *joinNodeArena) checkReordered(ref joinNodeRef, expected *int) bool {
	if ref == 0 {
		return false
	}
	n := &a.nodes[ref-1]
	if n.IsLeaf {
		if n.RelIdx != *expected {
			return true
		}
		*expected++
		return false
	}
	lk := a.links[ref-1]
	return a.checkReordered(lk.left, expected) || a.checkReordered(lk.right, expected)
}

func (a *joinNodeArena) isReordered(root joinNodeRef) bool {
	expected := 0
	return a.checkReordered(root, &expected)
}

func (a *joinNodeArena) reset() {
	clear(a.nodes)
	a.nodes = a.nodes[:0]
	clear(a.links)
	a.links = a.links[:0]
	a.edges.reset()
	a.cols.reset()
}
