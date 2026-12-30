package query

import (
	"github.com/thesyncim/vibedb-ext/cbo"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// MaxPhysicalPlanNodes bounds the flat, pointer-free PhysicalPlan arena.
const MaxPhysicalPlanNodes = cbo.MaxPhysicalPlanNodes

// PhysicalAccessPath identifies the chosen single-table scan/lookup operator.
type PhysicalAccessPath = cbo.PhysicalAccessPath

const (
	AccessRowScan     = cbo.AccessRowScan
	AccessDirectPoint = cbo.AccessDirectPoint
	AccessBSI1        = cbo.AccessBSI1
	AccessVBD1Dict    = cbo.AccessVBD1Dict
	AccessVCC1FD      = cbo.AccessVCC1FD
	AccessLateMat     = cbo.AccessLateMat
	AccessCWPT        = cbo.AccessCWPT
	AccessCSBA        = cbo.AccessCSBA
)

// PhysicalJoinStrategy identifies the chosen physical join execution operator.
type PhysicalJoinStrategy = cbo.PhysicalJoinStrategy

const (
	JoinHashBroadcast   = cbo.JoinHashBroadcast
	JoinHashRepartition = cbo.JoinHashRepartition
	JoinMerge           = cbo.JoinMerge
	JoinNestedLoop      = cbo.JoinNestedLoop
	JoinSemi            = cbo.JoinSemi
	JoinAnti            = cbo.JoinAnti
)

// PhysicalOpKind identifies the operator kind stored in a PhysicalNode.
type PhysicalOpKind = cbo.PhysicalOpKind

const (
	PhysOpScan      = cbo.PhysOpScan
	PhysOpFilter    = cbo.PhysOpFilter
	PhysOpProject   = cbo.PhysOpProject
	PhysOpJoin      = cbo.PhysOpJoin
	PhysOpAggregate = cbo.PhysOpAggregate
	PhysOpSort      = cbo.PhysOpSort
	PhysOpLimit     = cbo.PhysOpLimit
	PhysOpExchange  = cbo.PhysOpExchange
)

// PhysicalNode flags.
const (
	PhysFlagBuildRight = cbo.PhysFlagBuildRight
	PhysFlagPushFilter = cbo.PhysFlagPushFilter
	PhysFlagPushLimit  = cbo.PhysFlagPushLimit
	PhysFlagTopNHeap   = cbo.PhysFlagTopNHeap
)

// ErrInvalidPhysicalPlan is returned when a PhysicalPlan violates DAG, index,
// or bounds invariants.
var ErrInvalidPhysicalPlan = cbo.ErrInvalidPhysicalPlan

// PhysicalNode is a flat, pointer-free physical operator node.
type PhysicalNode = cbo.PhysicalNode

// PhysicalPlan is a fixed-capacity, pointer-free, stack-allocatable plan tree.
type PhysicalPlan = cbo.PhysicalPlan

// BuildSingleTablePlan builds a costed single-table PhysicalPlan with zero allocations.
func BuildSingleTablePlan(
	tableID uint32,
	stats *storeio.VCS1StatsView,
	preds []CBOPredicate,
	caps CBOStorageCaps,
	params CBOCostParams,
) (PhysicalPlan, bool) {
	return cbo.BuildSingleTablePlan(tableID, stats, preds, caps, params)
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
	return cbo.BuildTwoWayJoinPlan(
		leftTableID, rightTableID,
		leftStats, rightStats,
		leftPreds, rightPreds,
		leftCaps, rightCaps,
		nodeCount, equiJoin, params,
	)
}
