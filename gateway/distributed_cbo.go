package gateway

import (
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
	queryengine "github.com/thesyncim/vibedb/query"
)

// MaxDistributedCBORelations matches query.MaxCBODPRelations (exact DPsub cutoff).
const MaxDistributedCBORelations = queryengine.MaxCBODPRelations

// MaxDistributedPlanNodes mirrors query.PhysicalPlan's fixed node capacity.
const MaxDistributedPlanNodes = 64

// MaxDistributedEdges is the inline edge capacity for zero-alloc planning.
const MaxDistributedEdges = 32

// ShardPartitionKind describes how a table or intermediate result is distributed.
type ShardPartitionKind uint8

const (
	// ShardPartitionSingle means all rows reside on one shard or coordinator.
	ShardPartitionSingle ShardPartitionKind = iota
	// ShardPartitionHash means rows are hash-partitioned on PartitionColID.
	ShardPartitionHash
	// ShardPartitionRange means rows are range-partitioned on PartitionColID.
	ShardPartitionRange
	// ShardPartitionReplicated means a full copy exists on every shard in the group.
	ShardPartitionReplicated
	// ShardPartitionRandom means rows are spread across shards with no key affinity.
	ShardPartitionRandom
)

// DistJoinMode selects the physical cross-shard join execution strategy.
type DistJoinMode uint8

const (
	DistJoinNone DistJoinMode = iota
	// DistJoinColocated executes locally per shard with zero network shuffle.
	DistJoinColocated
	// DistJoinBroadcastCSB2 broadcasts the smaller build side using CSB2 frames.
	DistJoinBroadcastCSB2
	// DistJoinRepartitionXCB2 shuffles both sides on join key using XCB2 frames.
	DistJoinRepartitionXCB2
	// DistJoinCoordinatorGather pulls surviving rows to the coordinator.
	DistJoinCoordinatorGather
)

// String returns a human-readable label for m.
func (m DistJoinMode) String() string {
	switch m {
	case DistJoinColocated:
		return "Colocated"
	case DistJoinBroadcastCSB2:
		return "BroadcastCSB2"
	case DistJoinRepartitionXCB2:
		return "RepartitionXCB2"
	case DistJoinCoordinatorGather:
		return "CoordinatorGather"
	default:
		return "None"
	}
}

// Distributed plan node bitflags.
const (
	DistFlagBuildRight        uint8 = 1 << 0
	DistFlagPushFilter        uint8 = 1 << 1
	DistFlagPredicateTransfer uint8 = 1 << 2
)

// DistTablePlacement captures shard placement and wire-encoding metadata for one
// base relation. Strictly pointer-free (noscan).
type DistTablePlacement struct {
	ShardCount       uint16
	PlacementGroupID uint16
	PartitionKind    ShardPartitionKind
	PartitionColID   uint32
	RowBytes         uint32
	CSB2Ratio        float32 // compressed/raw ratio for CSB2 broadcast (0 => default 0.35)
	XCB2Ratio        float32 // compressed/raw ratio for XCB2 exchange (0 => default 0.45)
	JoinKeyNDV       uint64  // optional override if VCS1 stats omit the join key
}

// DistRelation bundles a query CBO relation with its shard placement descriptor.
type DistRelation struct {
	TableID   uint32
	Stats     *storeio.VCS1StatsView
	Preds     []queryengine.CBOPredicate
	Caps      queryengine.CBOStorageCaps
	Placement DistTablePlacement
}

// DistJoinEdge mirrors query.CBOJoinEdge for distributed join planning.
type DistJoinEdge struct {
	Left        uint8
	Right       uint8
	LeftColID   uint32
	RightColID  uint32
	EquiJoin    bool
	Selectivity float64
}

// DistCBOCostParams extends query.CBOCostParams with network wire-transfer and
// Bloom predicate-transfer weights.
type DistCBOCostParams struct {
	Local                queryengine.CBOCostParams
	DefaultCSB2Ratio     float64
	DefaultXCB2Ratio     float64
	GatherRawByteRatio   float64
	BloomProbeRowCost    float64
	BloomBuildRowCost    float64
	BloomMinSavingsRatio float64 // require net savings >= ratio * rawProbeNetCost
	BloomMaxBytes        uint32
}

// DefaultDistCBOCostParams returns calibrated defaults aligned with
// query.DefaultCBOCostParams().
func DefaultDistCBOCostParams() DistCBOCostParams {
	return DistCBOCostParams{
		Local:                queryengine.DefaultCBOCostParams(),
		DefaultCSB2Ratio:     0.35,
		DefaultXCB2Ratio:     0.45,
		GatherRawByteRatio:   0.65,
		BloomProbeRowCost:    0.04,
		BloomBuildRowCost:    0.12,
		BloomMinSavingsRatio: 0.15,
		BloomMaxBytes:        distBloomMaxPayloadBytes,
	}
}

// DistCBOInput is the full input to PlanDistributedPhysicalJoin.
type DistCBOInput struct {
	Relations         []DistRelation
	Edges             []DistJoinEdge
	NodeCount         uint16
	Params            DistCBOCostParams
	AllowCrossProduct bool
}

// DistributedNodeDist describes the shard distribution of a plan node's output.
// Strictly pointer-free (noscan).
type DistributedNodeDist struct {
	Kind             ShardPartitionKind
	ShardCount       uint16
	PlacementGroupID uint16
	PartitionColID   uint32
	RowBytes         uint32
	CSB2Ratio        float32
	XCB2Ratio        float32
	TableMask        uint32
}

// DistributedPhysicalNode is one flat, pointer-free (noscan) node in a
// DistributedPhysicalPlan DAG.
type DistributedPhysicalNode struct {
	Kind        queryengine.PhysicalOpKind
	Access      queryengine.PhysicalAccessPath
	LocalJoin   queryengine.PhysicalJoinStrategy
	DistMode    DistJoinMode
	Flags       uint8
	Left        int16
	Right       int16
	TableID     uint32
	BloomBytes  uint32
	EstRows     float64
	LocalCost   float64
	NetBytes    float64
	TotalCost   float64
	Selectivity float64
	OutDist     DistributedNodeDist
}

// DistributedPhysicalPlan is a fixed-size, pointer-free (noscan) distributed
// physical plan IR emitted by PlanDistributedPhysicalJoin.
type DistributedPhysicalPlan struct {
	Nodes     [MaxDistributedPlanNodes]DistributedPhysicalNode
	Len       int16
	Root      int16
	TotalCost float64
	NetBytes  float64
	NodeCount uint16
}

// Reset clears plan length and totals without zeroing unused node slots.
func (p *DistributedPhysicalPlan) Reset() {
	p.Len = 0
	p.Root = -1
	p.TotalCost = 0
	p.NetBytes = 0
	p.NodeCount = 0
}

// DistributedCBOPlanner holds reusable, caller-owned scratch memory (including
// query.CBODPScratch) so warm multi-way distributed join planning runs with
// 0 B/op, 0 allocs/op. Not safe for concurrent use.
type DistributedCBOPlanner struct {
	dpScratch queryengine.CBODPScratch
	rels      [MaxDistributedCBORelations]queryengine.CBOMultiWayRelation
	edges     [MaxDistributedEdges]queryengine.CBOJoinEdge
	nodeDist  [MaxDistributedPlanNodes]DistributedNodeDist
}

// NewDistributedCBOPlanner allocates a reusable DistributedCBOPlanner.
func NewDistributedCBOPlanner() *DistributedCBOPlanner {
	return &DistributedCBOPlanner{}
}

// PlanDistributedPhysicalJoin unifies local query.OptimizeJoinOrder (VCS1 stats
// + exact bushy DPsub for <= 10 relations) with shard placement, CSB2/XCB2
// network transfer cost, coordinator gather fallback, and DBLM1 Bloom
// predicate-transfer pushdown into a pointer-free DistributedPhysicalPlan.
func PlanDistributedPhysicalJoin(
	in DistCBOInput,
	pl *DistributedCBOPlanner,
) (DistributedPhysicalPlan, bool) {
	var out DistributedPhysicalPlan
	out.Reset()

	n := len(in.Relations)
	if n == 0 || n > MaxDistributedPlanNodes/2 {
		return out, false
	}
	if pl == nil {
		pl = NewDistributedCBOPlanner()
	}

	params := in.Params
	if params.Local.RowScanCost == 0 && params.Local.HashBuildRowCost == 0 {
		params = DefaultDistCBOCostParams()
	}
	if params.DefaultCSB2Ratio <= 0 || params.DefaultCSB2Ratio > 1 {
		params.DefaultCSB2Ratio = 0.35
	}
	if params.DefaultXCB2Ratio <= 0 || params.DefaultXCB2Ratio > 1 {
		params.DefaultXCB2Ratio = 0.45
	}
	if params.GatherRawByteRatio <= 0 || params.GatherRawByteRatio > 1 {
		params.GatherRawByteRatio = 0.65
	}
	if params.BloomMaxBytes == 0 {
		params.BloomMaxBytes = distBloomMaxPayloadBytes
	}

	nodeCount := in.NodeCount
	if nodeCount == 0 {
		for i := range n {
			if in.Relations[i].Placement.ShardCount > nodeCount {
				nodeCount = in.Relations[i].Placement.ShardCount
			}
		}
		if nodeCount == 0 {
			nodeCount = 1
		}
	}
	out.NodeCount = nodeCount

	var localRels []queryengine.CBOMultiWayRelation
	if n <= len(pl.rels) {
		localRels = pl.rels[:n]
	} else {
		localRels = make([]queryengine.CBOMultiWayRelation, n)
	}
	for i := range n {
		r := &in.Relations[i]
		localRels[i] = queryengine.CBOMultiWayRelation{
			TableID: r.TableID,
			Stats:   r.Stats,
			Preds:   r.Preds,
			Caps:    r.Caps,
		}
	}

	var localEdges []queryengine.CBOJoinEdge
	if len(in.Edges) <= len(pl.edges) {
		localEdges = pl.edges[:len(in.Edges)]
	} else {
		localEdges = make([]queryengine.CBOJoinEdge, len(in.Edges))
	}
	for i, e := range in.Edges {
		localEdges[i] = queryengine.CBOJoinEdge{
			Left:        e.Left,
			Right:       e.Right,
			LeftColID:   e.LeftColID,
			RightColID:  e.RightColID,
			EquiJoin:    e.EquiJoin,
			Selectivity: e.Selectivity,
		}
	}

	// Reuse exact local VCS1 stats + bushy DPsub join ordering & cardinality.
	localPlan, ok := queryengine.OptimizeJoinOrder(queryengine.CBOJoinOrderInput{
		Relations:         localRels,
		Edges:             localEdges,
		NodeCount:         nodeCount,
		Params:            params.Local,
		AllowCrossProduct: in.AllowCrossProduct,
	}, &pl.dpScratch)
	if !ok || localPlan.Len <= 0 || int(localPlan.Len) > MaxDistributedPlanNodes {
		return out, false
	}

	out.Len = int16(localPlan.Len)
	out.Root = localPlan.Root

	// Post-order conversion: query.Emit puts children before parents, so a single
	// forward scan visits every child before its parent join node.
	var totalNetBytes float64
	for idx := 0; idx < localPlan.Len; idx++ {
		ln := &localPlan.Nodes[idx]
		if ln.Kind == queryengine.PhysOpScan {
			relIdx := findRelIndexByTableID(in.Relations, ln.TableID)
			dist := buildLeafDist(in.Relations, relIdx, params)
			var flags uint8
			if ln.Flags&queryengine.PhysFlagPushFilter != 0 {
				flags |= DistFlagPushFilter
			}
			out.Nodes[idx] = DistributedPhysicalNode{
				Kind:        ln.Kind,
				Access:      ln.Access,
				Flags:       flags,
				Left:        -1,
				Right:       -1,
				TableID:     ln.TableID,
				EstRows:     ln.EstRows,
				LocalCost:   ln.Cost,
				TotalCost:   ln.Cost,
				Selectivity: ln.Selectivity,
				OutDist:     dist,
			}
			pl.nodeDist[idx] = dist
			continue
		}

		// Join node: both children are already converted.
		lNode := &out.Nodes[ln.Left]
		rNode := &out.Nodes[ln.Right]
		lDist := lNode.OutDist
		rDist := rNode.OutDist

		jc := queryengine.ChooseJoinStrategy(
			uint64(math.Max(1, math.Round(lNode.EstRows))),
			uint64(math.Max(1, math.Round(rNode.EstRows))),
			lDist.RowBytes,
			rDist.RowBytes,
			nodeCount,
			ln.Join != queryengine.JoinNestedLoop,
			params.Local,
		)

		lJoinCol, rJoinCol, hasEqui, edgeSel, foundEdge := findJoinEdgeBetweenMasks(
			in.Edges, lDist.TableMask, rDist.TableMask, in.Relations,
		)
		equi := hasEqui || (ln.Join != queryengine.JoinNestedLoop && !foundEdge)

		choice := chooseDistributedJoinMode(
			lNode.EstRows, rNode.EstRows,
			lDist, rDist,
			lJoinCol, rJoinCol,
			in.Relations,
			equi, edgeSel,
			nodeCount,
			params,
		)

		var flags uint8
		if choice.buildRight {
			flags |= DistFlagBuildRight
		}
		if choice.useBloom {
			flags |= DistFlagPredicateTransfer
		}

		// Preserve local DPsub cardinality directly.
		totalCost := lNode.TotalCost + rNode.TotalCost + choice.joinCost
		totalNetBytes += choice.netBytes

		out.Nodes[idx] = DistributedPhysicalNode{
			Kind:       ln.Kind,
			LocalJoin:  jc.Strategy,
			DistMode:   choice.mode,
			Flags:      flags,
			Left:       ln.Left,
			Right:      ln.Right,
			BloomBytes: choice.bloomBytes,
			EstRows:    ln.EstRows,
			LocalCost:  choice.localCost,
			NetBytes:   choice.netBytes,
			TotalCost:  totalCost,
			OutDist:    choice.outDist,
		}
		pl.nodeDist[idx] = choice.outDist
	}

	if out.Root >= 0 && out.Root < out.Len {
		out.TotalCost = out.Nodes[out.Root].TotalCost
	}
	out.NetBytes = totalNetBytes
	return out, true
}

type distJoinChoice struct {
	mode       DistJoinMode
	buildRight bool
	useBloom   bool
	bloomBytes uint32
	localCost  float64
	netBytes   float64
	joinCost   float64
	outDist    DistributedNodeDist
}

func chooseDistributedJoinMode(
	lRows, rRows float64,
	lDist, rDist DistributedNodeDist,
	lJoinCol, rJoinCol uint32,
	rels []DistRelation,
	equiJoin bool,
	edgeSel float64,
	nodeCount uint16,
	params DistCBOCostParams,
) distJoinChoice {
	lw := float64(lDist.RowBytes)
	rw := float64(rDist.RowBytes)
	if lw <= 0 {
		lw = 64
	}
	if rw <= 0 {
		rw = 64
	}
	lBytes := lRows * lw
	rBytes := rRows * rw

	buildRight := rBytes <= lBytes
	buildRows, probeRows := lRows, rRows
	buildBytes, probeBytes := lBytes, rBytes
	buildDist, probeDist := lDist, rDist
	buildCol, probeCol := lJoinCol, rJoinCol
	if buildRight {
		buildRows, probeRows = rRows, lRows
		buildBytes, probeBytes = rBytes, lBytes
		buildDist, probeDist = rDist, lDist
		buildCol, probeCol = rJoinCol, lJoinCol
	}

	localCompute := buildRows*params.Local.HashBuildRowCost + probeRows*params.Local.HashProbeRowCost
	if !equiJoin {
		localCompute = lRows*rRows*params.Local.NestedLoopPair + buildRows*params.Local.HashBuildRowCost
	}

	effectiveShards := max(nodeCount, lDist.ShardCount, rDist.ShardCount)
	if effectiveShards == 0 {
		effectiveShards = 1
	}

	colocated := isColocated(lDist, rDist, lJoinCol, rJoinCol, equiJoin)
	if colocated || effectiveShards == 1 {
		outDist := mergeOutDist(lDist, rDist, lDist.Kind, lDist.ShardCount, lDist.PlacementGroupID, lDist.PartitionColID)
		return distJoinChoice{
			mode:       DistJoinColocated,
			buildRight: buildRight,
			localCost:  localCompute,
			netBytes:   0,
			joinCost:   localCompute,
			outDist:    outDist,
		}
	}

	fanout := float64(effectiveShards - 1)
	csbRatio := float64(buildDist.CSB2Ratio)
	if csbRatio <= 0 {
		csbRatio = params.DefaultCSB2Ratio
	}
	lXcbRatio := float64(lDist.XCB2Ratio)
	if lXcbRatio <= 0 {
		lXcbRatio = params.DefaultXCB2Ratio
	}
	rXcbRatio := float64(rDist.XCB2Ratio)
	if rXcbRatio <= 0 {
		rXcbRatio = params.DefaultXCB2Ratio
	}
	probeXcbRatio := lXcbRatio
	if !buildRight {
		probeXcbRatio = rXcbRatio
	}

	// Estimate DBLM1 semi-join Bloom filter size and survival ratio on probe side.
	bloomBytes, bloomSurvive, bloomEligible := estimatePredicateTransfer(
		buildRows, probeRows, buildDist.TableMask, probeDist.TableMask,
		buildCol, probeCol, rels, equiJoin, edgeSel, params,
	)

	var best distJoinChoice
	bestSet := false
	consider := func(c distJoinChoice) {
		if !bestSet || c.joinCost < best.joinCost {
			best = c
			bestSet = true
		}
	}

	// Option 1: BroadcastCSB2 (equijoin only; send compressed build side to every probe shard).
	if equiJoin {
		bcastNet := buildBytes * csbRatio * fanout
		bcastCost := localCompute + bcastNet*params.Local.NetworkByteCost
		bcastOut := mergeOutDist(lDist, rDist, probeDist.Kind, probeDist.ShardCount, probeDist.PlacementGroupID, probeDist.PartitionColID)
		if buildDist.Kind == ShardPartitionReplicated {
			bcastNet = 0
			bcastCost = localCompute
		}
		consider(distJoinChoice{
			mode:       DistJoinBroadcastCSB2,
			buildRight: buildRight,
			localCost:  localCompute,
			netBytes:   bcastNet,
			joinCost:   bcastCost,
			outDist:    bcastOut,
		})
	}

	// Option 2: RepartitionXCB2 (equijoin only; shuffle both sides on join key).
	if equiJoin {
		repartNet := lBytes*lXcbRatio + rBytes*rXcbRatio
		repartShuffle := (lRows + rRows) * params.Local.ShuffleRowCost
		repartCost := localCompute + repartNet*params.Local.NetworkByteCost + repartShuffle
		repartOut := mergeOutDist(lDist, rDist, ShardPartitionHash, effectiveShards, 0, lJoinCol)
		consider(distJoinChoice{
			mode:       DistJoinRepartitionXCB2,
			buildRight: buildRight,
			localCost:  localCompute,
			netBytes:   repartNet,
			joinCost:   repartCost,
			outDist:    repartOut,
		})

		// Option 2b: RepartitionXCB2 + DBLM1 Predicate Transfer pushdown.
		if bloomEligible {
			buildXcbRatio := rXcbRatio
			if !buildRight {
				buildXcbRatio = lXcbRatio
			}
			bloomNet := float64(bloomBytes) * fanout
			reducedProbeBytes := probeBytes * probeXcbRatio * bloomSurvive
			reducedNet := buildBytes*buildXcbRatio + reducedProbeBytes + bloomNet
			bloomCPU := buildRows*params.BloomBuildRowCost + probeRows*params.BloomProbeRowCost
			rawProbeNet := probeBytes * probeXcbRatio
			savedNet := rawProbeNet - (reducedProbeBytes + bloomNet)
			if savedNet >= rawProbeNet*params.BloomMinSavingsRatio {
				ptShuffle := (buildRows + probeRows*bloomSurvive) * params.Local.ShuffleRowCost
				ptCost := localCompute + bloomCPU + reducedNet*params.Local.NetworkByteCost + ptShuffle
				consider(distJoinChoice{
					mode:       DistJoinRepartitionXCB2,
					buildRight: buildRight,
					useBloom:   true,
					bloomBytes: bloomBytes,
					localCost:  localCompute + bloomCPU,
					netBytes:   reducedNet,
					joinCost:   ptCost,
					outDist:    repartOut,
				})
			}
		}
	}

	// Option 3: CoordinatorGather (always valid, including non-equijoins & tiny tables).
	gatherNet := (lBytes + rBytes) * params.GatherRawByteRatio
	gatherShuffle := (lRows + rRows) * params.Local.ShuffleRowCost * 0.5
	gatherCost := localCompute + gatherNet*params.Local.NetworkByteCost + gatherShuffle
	gatherOut := mergeOutDist(lDist, rDist, ShardPartitionSingle, 1, 0, 0)
	consider(distJoinChoice{
		mode:       DistJoinCoordinatorGather,
		buildRight: buildRight,
		localCost:  localCompute,
		netBytes:   gatherNet,
		joinCost:   gatherCost,
		outDist:    gatherOut,
	})

	// Option 3b: CoordinatorGather + DBLM1 Predicate Transfer pushdown.
	if equiJoin && bloomEligible {
		bloomNet := float64(bloomBytes) * fanout
		rawProbeNet := probeBytes * params.GatherRawByteRatio
		reducedProbeNet := rawProbeNet * bloomSurvive
		savedNet := rawProbeNet - (reducedProbeNet + bloomNet)
		if savedNet >= rawProbeNet*params.BloomMinSavingsRatio {
			ptNet := buildBytes*params.GatherRawByteRatio + reducedProbeNet + bloomNet
			bloomCPU := buildRows*params.BloomBuildRowCost + probeRows*params.BloomProbeRowCost
			ptShuffle := (buildRows + probeRows*bloomSurvive) * params.Local.ShuffleRowCost * 0.5
			ptCost := localCompute + bloomCPU + ptNet*params.Local.NetworkByteCost + ptShuffle
			consider(distJoinChoice{
				mode:       DistJoinCoordinatorGather,
				buildRight: buildRight,
				useBloom:   true,
				bloomBytes: bloomBytes,
				localCost:  localCompute + bloomCPU,
				netBytes:   ptNet,
				joinCost:   ptCost,
				outDist:    gatherOut,
			})
		}
	}

	return best
}

func isColocated(l, r DistributedNodeDist, lCol, rCol uint32, equiJoin bool) bool {
	if l.Kind == ShardPartitionSingle && r.Kind == ShardPartitionSingle {
		return true
	}
	if l.Kind == ShardPartitionReplicated && r.Kind != ShardPartitionRandom {
		return true
	}
	if r.Kind == ShardPartitionReplicated && l.Kind != ShardPartitionRandom {
		return true
	}
	if !equiJoin {
		return false
	}
	if l.Kind != ShardPartitionHash && l.Kind != ShardPartitionRange {
		return false
	}
	if l.Kind != r.Kind || l.ShardCount != r.ShardCount || l.ShardCount == 0 {
		return false
	}
	if l.PlacementGroupID == 0 || l.PlacementGroupID != r.PlacementGroupID {
		return false
	}
	return l.PartitionColID != 0 && l.PartitionColID == lCol && r.PartitionColID == rCol
}

func estimatePredicateTransfer(
	buildRows, probeRows float64,
	buildMask, probeMask uint32,
	buildCol, probeCol uint32,
	rels []DistRelation,
	equiJoin bool,
	edgeSel float64,
	params DistCBOCostParams,
) (bloomBytes uint32, surviveRatio float64, eligible bool) {
	if !equiJoin || buildRows < 1 || probeRows < 16 {
		return 0, 1.0, false
	}
	keys := int(math.Min(math.Max(1, math.Round(buildRows)), float64(params.BloomMaxBytes/2)))
	blocks := distBloomBlocksForKeys(keys, int(params.BloomMaxBytes))
	bytes := uint32(distBloomHeaderBytes + blocks*distBloomBlockBytes)
	if bytes > params.BloomMaxBytes+distBloomHeaderBytes {
		return 0, 1.0, false
	}

	buildNDV := lookupMaskNDV(rels, buildMask, buildCol, buildRows)
	probeNDV := lookupMaskNDV(rels, probeMask, probeCol, probeRows)

	// Conservative semi-join survival estimate from NDV ratio + false positive rate.
	const targetFPR = 0.005
	var matchProb float64
	if probeNDV > 0 && buildNDV > 0 {
		matchProb = buildNDV / math.Max(probeNDV, buildNDV)
	} else if edgeSel > 0 && edgeSel < 1 {
		matchProb = math.Min(1.0, buildRows*edgeSel)
	} else {
		matchProb = math.Min(1.0, buildRows/probeRows)
	}
	survive := math.Min(1.0, matchProb+targetFPR)
	if survive >= 0.90 {
		return bytes, 1.0, false
	}
	return bytes, survive, true
}

func lookupMaskNDV(rels []DistRelation, mask uint32, colID uint32, fallbackRows float64) float64 {
	if bits.OnesCount32(mask) == 1 {
		idx := bits.TrailingZeros32(mask)
		if idx < len(rels) {
			r := &rels[idx]
			if r.Stats != nil && r.Stats.Verified && r.Stats.RowCount > 0 {
				if cv, ok := r.Stats.LookupColumn(colID); ok && cv.NDV > 0 {
					return float64(cv.NDV)
				}
			}
			if r.Placement.JoinKeyNDV > 0 {
				return float64(r.Placement.JoinKeyNDV)
			}
		}
	}
	return fallbackRows
}

func buildLeafDist(rels []DistRelation, idx int, params DistCBOCostParams) DistributedNodeDist {
	if idx < 0 || idx >= len(rels) {
		return DistributedNodeDist{
			Kind:       ShardPartitionSingle,
			ShardCount: 1,
			RowBytes:   64,
			CSB2Ratio:  float32(params.DefaultCSB2Ratio),
			XCB2Ratio:  float32(params.DefaultXCB2Ratio),
		}
	}
	r := &rels[idx]
	pl := r.Placement
	sc := pl.ShardCount
	if sc == 0 {
		sc = 1
	}
	rb := pl.RowBytes
	if rb == 0 {
		rb = r.Caps.RowBytes
	}
	if rb == 0 {
		rb = 64
	}
	csb := pl.CSB2Ratio
	if csb <= 0 || csb > 1 {
		csb = float32(params.DefaultCSB2Ratio)
	}
	xcb := pl.XCB2Ratio
	if xcb <= 0 || xcb > 1 {
		xcb = float32(params.DefaultXCB2Ratio)
	}
	var mask uint32
	if idx < 32 {
		mask = uint32(1) << uint(idx)
	}
	return DistributedNodeDist{
		Kind:             pl.PartitionKind,
		ShardCount:       sc,
		PlacementGroupID: pl.PlacementGroupID,
		PartitionColID:   pl.PartitionColID,
		RowBytes:         rb,
		CSB2Ratio:        csb,
		XCB2Ratio:        xcb,
		TableMask:        mask,
	}
}

func mergeOutDist(
	l, r DistributedNodeDist,
	kind ShardPartitionKind,
	shards uint16,
	groupID uint16,
	colID uint32,
) DistributedNodeDist {
	csb := (l.CSB2Ratio + r.CSB2Ratio) * 0.5
	xcb := (l.XCB2Ratio + r.XCB2Ratio) * 0.5
	return DistributedNodeDist{
		Kind:             kind,
		ShardCount:       shards,
		PlacementGroupID: groupID,
		PartitionColID:   colID,
		RowBytes:         l.RowBytes + r.RowBytes,
		CSB2Ratio:        csb,
		XCB2Ratio:        xcb,
		TableMask:        l.TableMask | r.TableMask,
	}
}

func findRelIndexByTableID(rels []DistRelation, tableID uint32) int {
	for i := range rels {
		if rels[i].TableID == tableID {
			return i
		}
	}
	return -1
}

func findJoinEdgeBetweenMasks(
	edges []DistJoinEdge,
	lMask, rMask uint32,
	rels []DistRelation,
) (lCol, rCol uint32, hasEqui bool, edgeSel float64, found bool) {
	for _, e := range edges {
		if int(e.Left) >= len(rels) || int(e.Right) >= len(rels) || e.Left == e.Right {
			continue
		}
		lb := uint32(1) << uint(e.Left)
		rb := uint32(1) << uint(e.Right)
		if lMask&lb != 0 && rMask&rb != 0 {
			return e.LeftColID, e.RightColID, e.EquiJoin, e.Selectivity, true
		}
		if lMask&rb != 0 && rMask&lb != 0 {
			return e.RightColID, e.LeftColID, e.EquiJoin, e.Selectivity, true
		}
	}
	return 0, 0, false, 0, false
}
