package query

import (
	"errors"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// MaxPhysicalPlanNodes bounds the flat, pointer-free PhysicalPlan arena.
const MaxPhysicalPlanNodes = 64

// PhysicalAccessPath identifies the chosen single-table scan/lookup operator.
type PhysicalAccessPath uint8

const (
	AccessRowScan PhysicalAccessPath = iota
	AccessDirectPoint
	AccessBSI1
	AccessVBD1Dict
	AccessVCC1FD
	AccessLateMat
	AccessCWPT
	AccessCSBA
)

// String returns the canonical operator name.
func (p PhysicalAccessPath) String() string {
	switch p {
	case AccessDirectPoint:
		return "DirectPoint"
	case AccessBSI1:
		return "BSI1"
	case AccessVBD1Dict:
		return "VBD1"
	case AccessVCC1FD:
		return "VCC1"
	case AccessLateMat:
		return "LateMat"
	case AccessCWPT:
		return "CWPT"
	case AccessCSBA:
		return "CSBA"
	default:
		return "RowScan"
	}
}

// PhysicalJoinStrategy identifies the chosen physical join execution operator.
type PhysicalJoinStrategy uint8

const (
	JoinHashBroadcast PhysicalJoinStrategy = iota
	JoinHashRepartition
	JoinMerge
	JoinNestedLoop
	JoinSemi
	JoinAnti
)

// String returns the canonical join strategy name.
func (j PhysicalJoinStrategy) String() string {
	switch j {
	case JoinHashRepartition:
		return "HashRepartition"
	case JoinMerge:
		return "MergeJoin"
	case JoinNestedLoop:
		return "NestedLoop"
	case JoinSemi:
		return "SemiJoin"
	case JoinAnti:
		return "AntiJoin"
	default:
		return "HashBroadcast"
	}
}

// PhysicalOpKind identifies the operator kind stored in a PhysicalNode.
type PhysicalOpKind uint8

const (
	PhysOpScan PhysicalOpKind = iota + 1
	PhysOpFilter
	PhysOpProject
	PhysOpJoin
	PhysOpAggregate
	PhysOpSort
	PhysOpLimit
	PhysOpExchange
)

func (k PhysicalOpKind) String() string {
	switch k {
	case PhysOpScan:
		return "Scan"
	case PhysOpFilter:
		return "Filter"
	case PhysOpProject:
		return "Project"
	case PhysOpJoin:
		return "Join"
	case PhysOpAggregate:
		return "Aggregate"
	case PhysOpSort:
		return "Sort"
	case PhysOpLimit:
		return "Limit"
	case PhysOpExchange:
		return "Exchange"
	default:
		return "Unknown"
	}
}

// PhysicalNode flags.
const (
	PhysFlagBuildRight uint8 = 1 << 0
	PhysFlagPushFilter uint8 = 1 << 1
	PhysFlagPushLimit  uint8 = 1 << 2
	PhysFlagTopNHeap   uint8 = 1 << 3
)

// ErrInvalidPhysicalPlan is returned when a PhysicalPlan violates DAG, index,
// or bounds invariants.
var ErrInvalidPhysicalPlan = errors.New("query: invalid physical plan IR")

// PhysicalNode is a flat, pointer-free physical operator node.
type PhysicalNode struct {
	Kind        PhysicalOpKind
	Access      PhysicalAccessPath
	Join        PhysicalJoinStrategy
	Flags       uint8
	Left        int16
	Right       int16
	TableID     uint32
	Limit       uint64
	EstRows     float64
	Cost        float64
	Selectivity float64
}

// PhysicalPlan is a fixed-capacity, pointer-free, stack-allocatable plan tree.
type PhysicalPlan struct {
	Nodes     [MaxPhysicalPlanNodes]PhysicalNode
	Len       int
	Root      int16
	TotalCost float64
}

// Reset empties the plan while keeping it zero-alloc and stack-resident.
func (p *PhysicalPlan) Reset() {
	p.Len = 0
	p.Root = -1
	p.TotalCost = 0
}

// AddNode appends a node into the fixed arena and returns its index.
func (p *PhysicalPlan) AddNode(n PhysicalNode) (int16, bool) {
	if p.Len >= MaxPhysicalPlanNodes {
		return -1, false
	}
	idx := int16(p.Len)
	p.Nodes[p.Len] = n
	p.Len++
	return idx, true
}

// Node returns a pointer to node i inside the plan arena.
func (p *PhysicalPlan) Node(i int16) *PhysicalNode {
	if i < 0 || int(i) >= p.Len {
		return nil
	}
	return &p.Nodes[i]
}

// BuildSingleTablePlan builds a costed single-table PhysicalPlan with zero allocations.
func BuildSingleTablePlan(
	tableID uint32,
	stats *storeio.VCS1StatsView,
	preds []CBOPredicate,
	caps CBOStorageCaps,
	params CBOCostParams,
) (PhysicalPlan, bool) {
	var plan PhysicalPlan
	plan.Reset()

	choice := ChooseAccessPath(stats, preds, caps, params)
	var flags uint8
	if len(preds) > 0 && choice.Path != AccessRowScan {
		flags |= PhysFlagPushFilter
	}
	if caps.HasLimit && !caps.HasOrderBy {
		flags |= PhysFlagPushLimit
	}
	scanIdx, ok := plan.AddNode(PhysicalNode{
		Kind:        PhysOpScan,
		Access:      choice.Path,
		Flags:       flags,
		Left:        -1,
		Right:       -1,
		TableID:     tableID,
		Limit:       caps.Limit,
		EstRows:     choice.EstimatedRows,
		Cost:        choice.Cost,
		Selectivity: choice.Selectivity,
	})
	if !ok {
		return plan, false
	}
	root := scanIdx
	totalCost := choice.Cost

	if len(preds) > 0 && choice.Path == AccessRowScan {
		filterCost := choice.EstimatedRows * 0.05
		fIdx, ok := plan.AddNode(PhysicalNode{
			Kind:        PhysOpFilter,
			Left:        root,
			Right:       -1,
			TableID:     tableID,
			EstRows:     choice.EstimatedRows,
			Cost:        filterCost,
			Selectivity: choice.Selectivity,
		})
		if !ok {
			return plan, false
		}
		root = fIdx
		totalCost += filterCost
	}
	if caps.HasOrderBy && caps.HasLimit {
		sortCost := choice.EstimatedRows * math.Log2(float64(caps.Limit)+2) * params.MergeSortRowCost
		sIdx, ok := plan.AddNode(PhysicalNode{
			Kind:    PhysOpSort,
			Flags:   PhysFlagTopNHeap,
			Left:    root,
			Right:   -1,
			Limit:   caps.Limit,
			EstRows: math.Min(choice.EstimatedRows, float64(caps.Limit)),
			Cost:    sortCost,
		})
		if !ok {
			return plan, false
		}
		root = sIdx
		totalCost += sortCost
	} else if caps.HasLimit && flags&PhysFlagPushLimit == 0 {
		lIdx, ok := plan.AddNode(PhysicalNode{
			Kind:    PhysOpLimit,
			Left:    root,
			Right:   -1,
			Limit:   caps.Limit,
			EstRows: math.Min(choice.EstimatedRows, float64(caps.Limit)),
		})
		if !ok {
			return plan, false
		}
		root = lIdx
	}

	plan.Root = root
	plan.TotalCost = totalCost
	return plan, true
}

// BuildTwoWayJoinPlan builds a costed two-way join PhysicalPlan with zero allocations.
func BuildTwoWayJoinPlan(
	leftTableID, rightTableID uint32,
	leftStats, rightStats *storeio.VCS1StatsView,
	leftPreds, rightPreds []CBOPredicate,
	leftCaps, rightCaps CBOStorageCaps,
	nodeCount uint16,
	equiJoin bool,
	params CBOCostParams,
) (PhysicalPlan, bool) {
	var plan PhysicalPlan
	plan.Reset()

	lc := ChooseAccessPath(leftStats, leftPreds, leftCaps, params)
	rc := ChooseAccessPath(rightStats, rightPreds, rightCaps, params)
	lFlags := uint8(0)
	if len(leftPreds) > 0 && lc.Path != AccessRowScan {
		lFlags |= PhysFlagPushFilter
	}
	rFlags := uint8(0)
	if len(rightPreds) > 0 && rc.Path != AccessRowScan {
		rFlags |= PhysFlagPushFilter
	}

	lIdx, ok := plan.AddNode(PhysicalNode{
		Kind:        PhysOpScan,
		Access:      lc.Path,
		Flags:       lFlags,
		Left:        -1,
		Right:       -1,
		TableID:     leftTableID,
		EstRows:     lc.EstimatedRows,
		Cost:        lc.Cost,
		Selectivity: lc.Selectivity,
	})
	if !ok {
		return plan, false
	}
	rIdx, ok := plan.AddNode(PhysicalNode{
		Kind:        PhysOpScan,
		Access:      rc.Path,
		Flags:       rFlags,
		Left:        -1,
		Right:       -1,
		TableID:     rightTableID,
		EstRows:     rc.EstimatedRows,
		Cost:        rc.Cost,
		Selectivity: rc.Selectivity,
	})
	if !ok {
		return plan, false
	}

	lRows := uint64(math.Max(1, math.Round(lc.EstimatedRows)))
	rRows := uint64(math.Max(1, math.Round(rc.EstimatedRows)))
	jc := ChooseJoinStrategy(lRows, rRows, leftCaps.RowBytes, rightCaps.RowBytes, nodeCount, equiJoin, params)

	var jFlags uint8
	if jc.BuildRight {
		jFlags |= PhysFlagBuildRight
	}
	estOut := math.Max(lc.EstimatedRows, rc.EstimatedRows)
	jIdx, ok := plan.AddNode(PhysicalNode{
		Kind:    PhysOpJoin,
		Join:    jc.Strategy,
		Flags:   jFlags,
		Left:    lIdx,
		Right:   rIdx,
		EstRows: estOut,
		Cost:    jc.Cost,
	})
	if !ok {
		return plan, false
	}
	plan.Root = jIdx
	plan.TotalCost = lc.Cost + rc.Cost + jc.Cost
	return plan, true
}

// Validate verifies that the plan is a well-formed acyclic DAG within bounds.
func (p *PhysicalPlan) Validate() error {
	if p == nil || p.Len < 0 || p.Len > MaxPhysicalPlanNodes {
		return ErrInvalidPhysicalPlan
	}
	if p.Len == 0 {
		if p.Root != -1 {
			return ErrInvalidPhysicalPlan
		}
		return nil
	}
	if p.Root < 0 || int(p.Root) >= p.Len {
		return ErrInvalidPhysicalPlan
	}
	for i := 0; i < p.Len; i++ {
		n := &p.Nodes[i]
		if n.Kind < PhysOpScan || n.Kind > PhysOpExchange {
			return ErrInvalidPhysicalPlan
		}
		if n.Left >= int16(i) || n.Right >= int16(i) || n.Left < -1 || n.Right < -1 {
			return ErrInvalidPhysicalPlan
		}
		if math.IsNaN(n.Cost) || math.IsInf(n.Cost, 0) || n.Cost < 0 {
			return ErrInvalidPhysicalPlan
		}
		if math.IsNaN(n.EstRows) || math.IsInf(n.EstRows, 0) || n.EstRows < 0 {
			return ErrInvalidPhysicalPlan
		}
	}
	return nil
}

// Fingerprint computes a deterministic FNV-1a 64-bit canonical hash over the
// plan's topology, operators, flags, and table IDs with zero allocations.
func (p *PhysicalPlan) Fingerprint() uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	mix := func(v uint64) {
		for shift := 0; shift < 64; shift += 8 {
			h ^= (v >> shift) & 0xff
			h *= prime64
		}
	}
	mix(uint64(p.Len))
	mix(uint64(p.Root))
	for i := 0; i < p.Len; i++ {
		n := &p.Nodes[i]
		mix(uint64(n.Kind) | uint64(n.Access)<<8 | uint64(n.Join)<<16 | uint64(n.Flags)<<24)
		mix(uint64(uint16(n.Left)) | uint64(uint16(n.Right))<<16 | uint64(n.TableID)<<32)
		mix(n.Limit)
	}
	return h
}

// AppendExplainInto formats the plan tree deterministically into dst with 0 allocs.
func (p *PhysicalPlan) AppendExplainInto(dst []byte) []byte {
	if p == nil || p.Len == 0 || p.Root < 0 || int(p.Root) >= p.Len {
		return append(dst, "Empty"...)
	}
	return p.appendExplainNode(dst, p.Root)
}

func (p *PhysicalPlan) appendExplainNode(dst []byte, idx int16) []byte {
	if idx < 0 || int(idx) >= p.Len {
		return dst
	}
	n := &p.Nodes[idx]
	dst = append(dst, n.Kind.String()...)
	dst = append(dst, '(')
	switch n.Kind {
	case PhysOpScan:
		dst = append(dst, n.Access.String()...)
		dst = append(dst, ",t="...)
		dst = strconv.AppendUint(dst, uint64(n.TableID), 10)
		if n.Flags&PhysFlagPushFilter != 0 {
			dst = append(dst, ",pushFilter"...)
		}
		if n.Flags&PhysFlagPushLimit != 0 {
			dst = append(dst, ",pushLimit="...)
			dst = strconv.AppendUint(dst, n.Limit, 10)
		}
	case PhysOpJoin:
		dst = append(dst, n.Join.String()...)
		if n.Flags&PhysFlagBuildRight != 0 {
			dst = append(dst, ",build=right"...)
		} else {
			dst = append(dst, ",build=left"...)
		}
	case PhysOpSort:
		if n.Flags&PhysFlagTopNHeap != 0 {
			dst = append(dst, "TopN="...)
			dst = strconv.AppendUint(dst, n.Limit, 10)
		}
	case PhysOpLimit:
		dst = append(dst, "n="...)
		dst = strconv.AppendUint(dst, n.Limit, 10)
	}
	dst = append(dst, ",est="...)
	dst = strconv.AppendInt(dst, int64(math.Round(n.EstRows)), 10)
	dst = append(dst, ",cost="...)
	dst = strconv.AppendFloat(dst, n.Cost, 'f', 1, 64)
	if n.Left >= 0 {
		dst = append(dst, " ["...)
		dst = p.appendExplainNode(dst, n.Left)
		if n.Right >= 0 {
			dst = append(dst, ", "...)
			dst = p.appendExplainNode(dst, n.Right)
		}
		dst = append(dst, ']')
	}
	return append(dst, ')')
}
