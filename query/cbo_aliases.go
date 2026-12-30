package query

import (
	"github.com/thesyncim/vibedb-ext/cbo"
	"github.com/thesyncim/vibedb-ext/planner"
)

const (
	// MaxCBODPRelations is the exact bushy DPsub cutoff (2^10 = 1024 subsets).
	// Larger join graphs fall back seamlessly to cost-based greedy merging.
	MaxCBODPRelations  = cbo.MaxCBODPRelations
	DefaultLEOCapacity = planner.DefaultLEOCapacity
)

type (
	// CBOMultiWayRelation describes one base relation entering multi-way join ordering.
	CBOMultiWayRelation = cbo.CBOMultiWayRelation
	// CBOJoinEdge describes one join predicate connecting two relations in [0..n-1].
	CBOJoinEdge = cbo.CBOJoinEdge
	// CBOJoinOrderInput holds the complete multi-way join graph for OptimizeJoinOrder.
	CBOJoinOrderInput = cbo.CBOJoinOrderInput
	// CBODPScratch holds flat, pointer-free (noscan) DPsub working memory so warm
	// multi-way join planning executes with 0 B/op, 0 allocs/op.
	CBODPScratch = cbo.CBODPScratch
	// BSIPredBitmap binds a single predicate shape to a live, zero-copy RoaringView
	// posting bitmap for sub-microsecond PopCount(AND(...)) intersection.
	BSIPredBitmap = cbo.BSIPredBitmap
	// BSIColumnBinding binds a column ID to a live BSI1, VBD1, or VFD1 view.
	BSIColumnBinding = cbo.BSIColumnBinding
	// BSITableIndex exposes live compressed-domain indexes for exact CBO cardinality
	// estimation on one table.
	BSITableIndex = cbo.BSITableIndex
	// BSICardEstimate captures exact BSI1/Roaring cardinality versus the naive
	// independence-assumption estimate (sel(a) * sel(b) * ...).
	BSICardEstimate = cbo.BSICardEstimate
	// SOTACBOScratch holds reusable working memory so warm FD rewriting, VFD1
	// predicate pushdown, BSI1 exact cardinality intersection, and DPsub join
	// ordering execute at 0 B/op, 0 allocs/op. Not safe for concurrent use.
	SOTACBOScratch = cbo.SOTACBOScratch
	// SOTAPlanResult holds the exact BSI1-estimated, FD-rewritten physical plan and
	// diagnostic telemetry comparing exact vs independence-assumption estimates.
	SOTAPlanResult = cbo.SOTAPlanResult

	LEOKey            = planner.LEOKey
	LEOConfig         = planner.LEOConfig
	LEOFeedbackResult = planner.LEOFeedbackResult
	LEOStats          = planner.LEOStats
	LEOFeedbackTable  = planner.LEOFeedbackTable
)

// NewCBODPScratch allocates a reusable CBODPScratch.
func NewCBODPScratch() *CBODPScratch { return cbo.NewCBODPScratch() }

// AcquireCBODPScratch fetches a reusable CBODPScratch from the pool.
func AcquireCBODPScratch() *CBODPScratch { return cbo.AcquireCBODPScratch() }

// OptimizeJoinOrder computes a cost-optimal bushy PhysicalPlan DAG for multi-way
// joins using VCS1 statistics.
func OptimizeJoinOrder(in CBOJoinOrderInput, sc *CBODPScratch) (PhysicalPlan, bool) {
	return cbo.OptimizeJoinOrder(in, sc)
}

// NewSOTACBOScratch allocates a reusable SOTACBOScratch.
func NewSOTACBOScratch() *SOTACBOScratch { return cbo.NewSOTACBOScratch() }

// OptimizeJoinOrderSOTA runs the full SOTA planning pipeline with 0 B/op, 0 allocs/op warm.
func OptimizeJoinOrderSOTA(
	in CBOJoinOrderInput,
	bsiTables []BSITableIndex,
	predStrings [][]string,
	joinType JoinType,
	projected []FKColumnRef,
	groupByTableID uint32,
	groupByKeys []uint32,
	fd *FDGraph,
	sc *SOTACBOScratch,
) SOTAPlanResult {
	return cbo.OptimizeJoinOrderSOTA(in, bsiTables, predStrings, joinType, projected, groupByTableID, groupByKeys, fd, sc)
}

func MakeLEOKey(tableID, colMask, predShape, joinGraphHash uint64) LEOKey {
	return planner.MakeLEOKey(tableID, colMask, predShape, joinGraphHash)
}

func HashLEOKey(k LEOKey) uint64 { return planner.HashLEOKey(k) }

func BuildLEOJoinGraphHash(tableIDs, edgeHashes []uint64) uint64 {
	return planner.BuildLEOJoinGraphHash(tableIDs, edgeHashes)
}

func DefaultLEOConfig() LEOConfig { return planner.DefaultLEOConfig() }

func NewLEOFeedbackTable(cfg LEOConfig) *LEOFeedbackTable {
	return planner.NewLEOFeedbackTable(cfg)
}

// BuildLEOPredShape computes an order-independent (colMask, predShape) pair
// from preds with zero heap allocations.
func BuildLEOPredShape(preds []CBOPredicate) (colMask, predShape uint64) {
	return cbo.BuildLEOPredShape(preds)
}
