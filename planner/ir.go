package planner

import (
	"fmt"
	"slices"
	"strings"
)

// JoinType classifies logical and physical join semantics.
type JoinType uint8

const (
	JoinInner JoinType = iota
	JoinLeft
	JoinRight
	JoinFull
	JoinSemi
	JoinAnti
	JoinMark
	JoinCross
)

func (j JoinType) isInnerOrCross() bool { return j == JoinInner || j == JoinCross }

func (j JoinType) String() string {
	switch j {
	case JoinInner:
		return "inner"
	case JoinLeft:
		return "left"
	case JoinRight:
		return "right"
	case JoinFull:
		return "full"
	case JoinSemi:
		return "semi"
	case JoinAnti:
		return "anti"
	case JoinMark:
		return "mark"
	case JoinCross:
		return "cross"
	default:
		return "unknown"
	}
}

// AggFunc classifies aggregate functions for decomposability and pushdown.
type AggFunc uint8

const (
	AggCount AggFunc = iota
	AggSum
	AggMin
	AggMax
	AggAvg
	AggCountDistinct
	AggCustom
)

// Decomposable reports whether the aggregate can be split into two-phase
// partial + final aggregation across distributed partitions.
func (a AggFunc) Decomposable() bool {
	switch a {
	case AggCount, AggSum, AggMin, AggMax, AggAvg:
		return true
	default:
		return false
	}
}

// ProjectItem describes one output column produced by OpLogicalProject.
type ProjectItem struct {
	OutputCol     ColumnID
	InputCol      ColumnID
	IsPassThrough bool
	ExprCols      ColSet
	IsConstant    bool
	ConstantJSON  string
}

// AggItem describes one aggregate function in OpLogicalAggregate.
type AggItem struct {
	OutputCol ColumnID
	Func      AggFunc
	InputCol  ColumnID
	HasInput  bool
	Distinct  bool
}

// RelIndex describes an index available on a base table scan.
type RelIndex struct {
	Name       string
	Columns    []ColumnID
	Unique     bool
	Ordering   []OrderingColumn
	IsCovering bool
}

// RelNode is a structured relational algebra node that carries logical
// operator payloads, derives full Cascades LogicalProperties, supports
// algebraic transformations, and lowers cleanly into a Cascades Memo.
type RelNode struct {
	Op       Operator
	Children []*RelNode

	// Scan metadata.
	Table         string
	Alias         string
	Columns       []ColumnID
	ColNames      map[ColumnID]string
	UniqueKeys    [][]ColumnID
	NotNullCols   ColSet
	Distribution  Distribution
	Ordering      []OrderingColumn
	Indexes       []RelIndex
	TableStats    TableStatistic
	HasTableStats bool
	EstRows       float64
	RowBytes      float64
	PushedFilters []*Pred
	PushedLimit   int64
	HasPushedLim  bool

	// Filter / Join / Apply metadata.
	Predicate       *Pred
	JoinType        JoinType
	MarkCol         ColumnID
	CorrelatedPreds []*Pred
	IsLateral       bool

	// Project metadata.
	Projections []ProjectItem

	// Aggregate / Distinct metadata.
	GroupKeys     []ColumnID
	Aggs          []AggItem
	IsPartial     bool
	IsFinal       bool
	IsSinglePhase bool

	// Sort / Limit / TopN metadata.
	OrderBy  []OrderingColumn
	Limit    int64
	Offset   int64
	HasLimit bool

	// Union metadata: BranchColMaps[branchIdx][outColIdx] is the column ID in
	// branchIdx that maps to Columns[outColIdx].
	BranchColMaps [][]ColumnID

	// Derived logical properties populated by DeriveProperties.
	Props LogicalProperties
}

// Clone creates a deep structural copy of n.
func (n *RelNode) Clone() *RelNode {
	if n == nil {
		return nil
	}
	cp := *n
	if len(n.Children) > 0 {
		cp.Children = make([]*RelNode, len(n.Children))
		for i, c := range n.Children {
			cp.Children[i] = c.Clone()
		}
	}
	cp.Columns = slices.Clone(n.Columns)
	if len(n.ColNames) > 0 {
		cp.ColNames = make(map[ColumnID]string, len(n.ColNames))
		for k, v := range n.ColNames {
			cp.ColNames[k] = v
		}
	}
	if len(n.UniqueKeys) > 0 {
		cp.UniqueKeys = cloneUniqueKeys(n.UniqueKeys)
	}
	cp.NotNullCols = n.NotNullCols.Clone()
	cp.Distribution.Keys = slices.Clone(n.Distribution.Keys)
	cp.Ordering = slices.Clone(n.Ordering)
	cp.Indexes = slices.Clone(n.Indexes)
	cp.PushedFilters = clonePredicates(n.PushedFilters)
	cp.Predicate = n.Predicate.Clone()
	cp.CorrelatedPreds = clonePredicates(n.CorrelatedPreds)
	if len(n.Projections) > 0 {
		cp.Projections = make([]ProjectItem, len(n.Projections))
		for i, p := range n.Projections {
			p.ExprCols = p.ExprCols.Clone()
			cp.Projections[i] = p
		}
	}
	cp.GroupKeys = slices.Clone(n.GroupKeys)
	cp.Aggs = slices.Clone(n.Aggs)
	cp.OrderBy = slices.Clone(n.OrderBy)
	if len(n.BranchColMaps) > 0 {
		cp.BranchColMaps = make([][]ColumnID, len(n.BranchColMaps))
		for i, m := range n.BranchColMaps {
			cp.BranchColMaps[i] = slices.Clone(m)
		}
	}
	cp.Props = cloneLogicalProperties(n.Props)
	return &cp
}

// OuterRefs computes all columns referenced inside n that are not provided by
// n's own inputs (i.e. correlated outer references).
func (n *RelNode) OuterRefs() ColSet {
	if n == nil {
		return ColSet{}
	}
	n.DeriveProperties()
	return n.Props.OuterRefs
}

func cloneUniqueKeys(keys [][]ColumnID) [][]ColumnID {
	if len(keys) == 0 {
		return nil
	}
	out := make([][]ColumnID, len(keys))
	for i, k := range keys {
		out[i] = slices.Clone(k)
	}
	return out
}

// FormatTree renders a concise multi-line representation of n for EXPLAIN and tests.
func (n *RelNode) FormatTree() string {
	var b strings.Builder
	n.formatTree(&b, 0)
	return b.String()
}

func (n *RelNode) formatTree(b *strings.Builder, depth int) {
	if n == nil {
		return
	}
	b.WriteString(strings.Repeat("  ", depth))
	b.WriteString(n.Op.String())
	switch n.Op {
	case OpLogicalScan:
		fmt.Fprintf(b, " %s cols=%v filters=%d", n.Table, n.Columns, len(n.PushedFilters))
		if n.HasPushedLim {
			fmt.Fprintf(b, " limit=%d", n.PushedLimit)
		}
	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin, OpLogicalMarkJoin, OpLogicalApply:
		fmt.Fprintf(b, " (%s)", n.JoinType)
	case OpLogicalAggregate:
		fmt.Fprintf(b, " keys=%v aggs=%d", n.GroupKeys, len(n.Aggs))
		if n.IsSinglePhase {
			b.WriteString(" [single-phase]")
		} else if n.IsPartial {
			b.WriteString(" [partial]")
		} else if n.IsFinal {
			b.WriteString(" [final]")
		}
	case OpLogicalTopN:
		fmt.Fprintf(b, " limit=%d offset=%d order=%d", n.Limit, n.Offset, len(n.OrderBy))
	case OpLogicalLimit:
		fmt.Fprintf(b, " limit=%d offset=%d", n.Limit, n.Offset)
	}
	for _, c := range n.Children {
		b.WriteByte('\n')
		c.formatTree(b, depth+1)
	}
}

const relCatalogChunkSize = 8

// RelMemoCatalog owns immutable operator payloads keyed by PrivateID when
// lowering a RelNode tree into a Cascades Memo.
type RelMemoCatalog struct {
	chunks []*[relCatalogChunkSize]RelNode
	next   PrivateID
}

// NewRelMemoCatalog creates an empty catalog for memo lowering.
func NewRelMemoCatalog() *RelMemoCatalog {
	return &RelMemoCatalog{
		next: 1,
	}
}

// Register stores a copy of node metadata and returns its PrivateID.
func (c *RelMemoCatalog) Register(node *RelNode) PrivateID {
	id := c.next
	c.next++
	idx := int(id - 1)
	chunkIdx := idx / relCatalogChunkSize
	slotIdx := idx % relCatalogChunkSize
	if chunkIdx >= len(c.chunks) {
		c.chunks = append(c.chunks, new([relCatalogChunkSize]RelNode))
	}
	cp := *node
	cp.Children = nil
	c.chunks[chunkIdx][slotIdx] = cp
	return id
}

// Get returns the metadata associated with id.
func (c *RelMemoCatalog) Get(id PrivateID) (*RelNode, bool) {
	if c == nil || id == 0 || id >= c.next {
		return nil, false
	}
	idx := int(id - 1)
	return &c.chunks[idx/relCatalogChunkSize][idx%relCatalogChunkSize], true
}

// LowerToMemo converts a RelNode tree into hash-consed equivalence groups in memo.
func LowerToMemo(root *RelNode, memo *Memo, catalog *RelMemoCatalog) (GroupID, error) {
	if root == nil || memo == nil {
		return NoGroup, ErrInvalidMemo
	}
	root.DeriveProperties()
	return lowerNodeToMemo(root, memo, catalog)
}

func lowerNodeToMemo(node *RelNode, memo *Memo, catalog *RelMemoCatalog) (GroupID, error) {
	var groupBuf [4]GroupID
	var childGroups []GroupID
	if len(node.Children) <= len(groupBuf) {
		childGroups = groupBuf[:len(node.Children)]
	} else {
		childGroups = make([]GroupID, len(node.Children))
	}
	for i, c := range node.Children {
		gid, err := lowerNodeToMemo(c, memo, catalog)
		if err != nil {
			return NoGroup, err
		}
		childGroups[i] = gid
	}
	var priv PrivateID
	if catalog != nil {
		priv = catalog.Register(node)
	}
	expr := Expression{
		Op:       node.Op,
		Children: childGroups,
		Private:  priv,
	}
	gid, _, err := memo.Intern(expr, node.Props)
	return gid, err
}
