package query

import "github.com/thesyncim/vibedb-ext/cbo"

// BSIPredBitmap binds a single predicate shape to a live, zero-copy RoaringView
// posting bitmap for sub-microsecond PopCount(AND(...)) intersection.
type BSIPredBitmap = cbo.BSIPredBitmap

// BSIColumnBinding binds a column ID to a live BSI1, VBD1, or VFD1 view.
type BSIColumnBinding = cbo.BSIColumnBinding

// BSITableIndex exposes live compressed-domain indexes for exact CBO cardinality
// estimation on one table.
type BSITableIndex = cbo.BSITableIndex

// BSICardEstimate captures exact BSI1/Roaring cardinality versus the naive
// independence-assumption estimate (sel(a) * sel(b) * ...).
type BSICardEstimate = cbo.BSICardEstimate

// SOTACBOScratch holds reusable working memory so warm FD rewriting, VFD1
// predicate pushdown, BSI1 exact cardinality intersection, and DPsub join
// ordering execute at 0 B/op, 0 allocs/op. Not safe for concurrent use.
type SOTACBOScratch = cbo.SOTACBOScratch

// NewSOTACBOScratch allocates a reusable SOTACBOScratch.
func NewSOTACBOScratch() *SOTACBOScratch { return cbo.NewSOTACBOScratch() }

// SOTAPlanResult holds the exact BSI1-estimated, FD-rewritten physical plan and
// diagnostic telemetry comparing exact vs independence-assumption estimates.
type SOTAPlanResult = cbo.SOTAPlanResult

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
