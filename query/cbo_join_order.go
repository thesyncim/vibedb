package query

import "github.com/thesyncim/vibedb-ext/cbo"

// MaxCBODPRelations is the exact bushy DPsub cutoff (2^10 = 1024 subsets).
// Larger join graphs fall back seamlessly to cost-based greedy merging.
const MaxCBODPRelations = cbo.MaxCBODPRelations

// CBOMultiWayRelation describes one base relation entering multi-way join ordering.
type CBOMultiWayRelation = cbo.CBOMultiWayRelation

// CBOJoinEdge describes one join predicate connecting two relations in [0..n-1].
type CBOJoinEdge = cbo.CBOJoinEdge

// CBOJoinOrderInput holds the complete multi-way join graph for OptimizeJoinOrder.
type CBOJoinOrderInput = cbo.CBOJoinOrderInput

// CBODPScratch holds flat, pointer-free (noscan) DPsub working memory so warm
// multi-way join planning executes with 0 B/op, 0 allocs/op.
type CBODPScratch = cbo.CBODPScratch

// NewCBODPScratch allocates a reusable CBODPScratch.
func NewCBODPScratch() *CBODPScratch { return cbo.NewCBODPScratch() }

// AcquireCBODPScratch fetches a reusable CBODPScratch from the pool.
func AcquireCBODPScratch() *CBODPScratch { return cbo.AcquireCBODPScratch() }

// OptimizeJoinOrder computes a cost-optimal bushy PhysicalPlan DAG for multi-way
// joins using VCS1 statistics.
func OptimizeJoinOrder(in CBOJoinOrderInput, sc *CBODPScratch) (PhysicalPlan, bool) {
	return cbo.OptimizeJoinOrder(in, sc)
}
