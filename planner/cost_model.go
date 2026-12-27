package planner

import (
	"fmt"
	"math"
	"slices"
)

// CostConfig holds hardware-grounded distributed cost weights capturing CPU
// operator work, page IO, memory/spill penalties, and distributed network
// transfer + RPC round-trip overhead.
type CostConfig struct {
	// CPU per-row weights.
	SeqScanRowCPU   float64
	IndexProbeCPU   float64
	FilterEvalCPU   float64
	ProjectRowCPU   float64
	HashBuildRowCPU float64
	HashProbeRowCPU float64
	MergeJoinRowCPU float64
	SortCompareCPU  float64
	AggRowCPU       float64

	// IO weights.
	PageBytes    float64
	SeqPageIO    float64
	RandomPageIO float64

	// Network & distributed coordination weights.
	NetworkByteCost        float64
	NetworkRPCRoundTrip    float64
	BroadcastFanoutPenalty float64

	// Memory & spill thresholds.
	WorkMemBytes      float64
	SpillIOMultiplier float64
	MaxBroadcastBytes float64

	// Default shard count when distribution leaves Partitions unspecified.
	DefaultShards uint32
}

// DefaultCostConfig returns calibrated defaults for a distributed NVMe +
// 10GbE cluster.
func DefaultCostConfig() CostConfig {
	return CostConfig{
		SeqScanRowCPU:          1.0,
		IndexProbeCPU:          3.5,
		FilterEvalCPU:          0.25,
		ProjectRowCPU:          0.15,
		HashBuildRowCPU:        1.8,
		HashProbeRowCPU:        1.0,
		MergeJoinRowCPU:        1.1,
		SortCompareCPU:         0.6,
		AggRowCPU:              1.2,
		PageBytes:              8192,
		SeqPageIO:              1.0,
		RandomPageIO:           4.0,
		NetworkByteCost:        0.04,
		NetworkRPCRoundTrip:    250.0,
		BroadcastFanoutPenalty: 1.15,
		WorkMemBytes:           64 << 20,
		SpillIOMultiplier:      3.5,
		MaxBroadcastBytes:      16 << 20,
		DefaultShards:          4,
	}
}

func (c CostConfig) withDefaults() CostConfig {
	d := DefaultCostConfig()
	if c.SeqScanRowCPU <= 0 {
		c.SeqScanRowCPU = d.SeqScanRowCPU
	}
	if c.IndexProbeCPU <= 0 {
		c.IndexProbeCPU = d.IndexProbeCPU
	}
	if c.FilterEvalCPU <= 0 {
		c.FilterEvalCPU = d.FilterEvalCPU
	}
	if c.ProjectRowCPU <= 0 {
		c.ProjectRowCPU = d.ProjectRowCPU
	}
	if c.HashBuildRowCPU <= 0 {
		c.HashBuildRowCPU = d.HashBuildRowCPU
	}
	if c.HashProbeRowCPU <= 0 {
		c.HashProbeRowCPU = d.HashProbeRowCPU
	}
	if c.MergeJoinRowCPU <= 0 {
		c.MergeJoinRowCPU = d.MergeJoinRowCPU
	}
	if c.SortCompareCPU <= 0 {
		c.SortCompareCPU = d.SortCompareCPU
	}
	if c.AggRowCPU <= 0 {
		c.AggRowCPU = d.AggRowCPU
	}
	if c.PageBytes <= 0 {
		c.PageBytes = d.PageBytes
	}
	if c.SeqPageIO <= 0 {
		c.SeqPageIO = d.SeqPageIO
	}
	if c.RandomPageIO <= 0 {
		c.RandomPageIO = d.RandomPageIO
	}
	if c.NetworkByteCost <= 0 {
		c.NetworkByteCost = d.NetworkByteCost
	}
	if c.NetworkRPCRoundTrip <= 0 {
		c.NetworkRPCRoundTrip = d.NetworkRPCRoundTrip
	}
	if c.BroadcastFanoutPenalty <= 0 {
		c.BroadcastFanoutPenalty = d.BroadcastFanoutPenalty
	}
	if c.WorkMemBytes <= 0 {
		c.WorkMemBytes = d.WorkMemBytes
	}
	if c.SpillIOMultiplier <= 0 {
		c.SpillIOMultiplier = d.SpillIOMultiplier
	}
	if c.MaxBroadcastBytes <= 0 {
		c.MaxBroadcastBytes = d.MaxBroadcastBytes
	}
	if c.DefaultShards == 0 {
		c.DefaultShards = d.DefaultShards
	}
	return c
}

// spillPenalty returns extra IO and CPU cost when an operator's working state
// exceeds WorkMemBytes (modeling external hash / merge-sort disk spilling).
func (c CostConfig) spillPenalty(memBytes float64) (extraIO, extraCPU float64) {
	if memBytes <= c.WorkMemBytes || c.WorkMemBytes <= 0 {
		return 0, 0
	}
	overflowBytes := memBytes - c.WorkMemBytes
	pages := math.Ceil(overflowBytes / c.PageBytes)
	// Two passes (write partition/run + read back) scaled by SpillIOMultiplier.
	extraIO = pages * 2.0 * c.SeqPageIO * c.SpillIOMultiplier
	extraCPU = overflowBytes / 64.0 * 0.5
	return extraIO, extraCPU
}

// DistributedPlanModel is a complete Cascades planner.Model + PropertySatisfier
// built on CostConfig and RelMemoCatalog. It supports physical distribution and
// ordering requirements, FD/Equiv-aware property satisfaction, automatic
// Exchange/Broadcast/Gather/MergeGather/Sort/TopK enforcers, and hardware-
// grounded CPU + IO + Network + Memory/Spill costs.
type DistributedPlanModel struct {
	Catalog *RelMemoCatalog
	Config  CostConfig
}

// NewDistributedPlanModel creates a Cascades cost model backed by catalog.
func NewDistributedPlanModel(catalog *RelMemoCatalog, cfg CostConfig) *DistributedPlanModel {
	return &DistributedPlanModel{
		Catalog: catalog,
		Config:  cfg.withDefaults(),
	}
}

func (m *DistributedPlanModel) IsPhysical(expr Expression) bool {
	return expr.Op.IsBuiltInPhysical()
}

// Satisfies implements PropertySatisfier using functional dependencies and
// equivalence classes from the memo group's LogicalProperties.
func (m *DistributedPlanModel) Satisfies(
	memo *Memo,
	group GroupID,
	provided PhysicalProperties,
	required PhysicalProperties,
) bool {
	logical, ok := memo.logicalOK(group)
	if !ok {
		return provided.Satisfies(required)
	}
	return provided.SatisfiesWithLogical(required, logical)
}

var (
	staticLeafAlt            = [][]PhysicalProperties{nil}
	staticAnyProp            = PhysicalProperties{Distribution: Distribution{Kind: DistributionAny}}
	staticSingletonProp      = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}}
	staticReplicatedProp     = PhysicalProperties{Distribution: Distribution{Kind: DistributionReplicated}}
	staticAnyOneAlt          = [][]PhysicalProperties{{staticAnyProp}}
	staticSingletonOneAlt    = [][]PhysicalProperties{{staticSingletonProp}}
	staticSingletonTwoAlt    = [][]PhysicalProperties{{staticSingletonProp, staticSingletonProp}}
	staticAnyTwoAlt          = [][]PhysicalProperties{{staticAnyProp, staticAnyProp}}
	staticBroadcastRightOnly = [][]PhysicalProperties{{staticAnyProp, staticReplicatedProp}}
	staticBroadcastLeftOnly  = [][]PhysicalProperties{{staticReplicatedProp, staticAnyProp}}
	staticBroadcastBoth      = [][]PhysicalProperties{{staticAnyProp, staticReplicatedProp}, {staticReplicatedProp, staticAnyProp}}
)

func (m *DistributedPlanModel) ChildPropertyAlternatives(
	memo *Memo,
	_ GroupID,
	_ ExprID,
	expr Expression,
	required PhysicalProperties,
) ([][]PhysicalProperties, error) {
	switch expr.Op {
	case OpTableScan, OpIndexScan, OpRemoteQuery, OpEmpty, OpValues:
		return staticLeafAlt, nil

	case OpFilter, OpProject, OpLimit, OpSort, OpTopK, OpPartialAggregate:
		return staticAnyOneAlt, nil

	case OpHashJoin, OpNestedLoopJoin, OpSemiHashJoin, OpAntiHashJoin:
		if len(expr.Children) != 2 {
			return nil, nil
		}
		return staticSingletonTwoAlt, nil

	case OpBroadcastJoin:
		if len(expr.Children) != 2 {
			return nil, nil
		}
		meta, _ := m.Catalog.Get(expr.Private)
		// Broadcasting right duplicates unmatched right rows on JoinRight and JoinFull.
		// Broadcasting left is valid for Inner, Cross, and Right joins (never Left/Full/Semi/Anti).
		if meta == nil {
			return staticBroadcastBoth, nil
		}
		switch meta.JoinType {
		case JoinInner, JoinCross:
			return staticBroadcastBoth, nil
		case JoinRight:
			return staticBroadcastLeftOnly, nil
		case JoinFull:
			return nil, nil
		default:
			return staticBroadcastRightOnly, nil
		}
	}

	meta, _ := m.Catalog.Get(expr.Private)
	shards := m.Config.DefaultShards
	if meta != nil && meta.Distribution.Partitions > 0 {
		shards = meta.Distribution.Partitions
	}

	switch expr.Op {
	case OpSinglePhaseAggregate, OpFinalAggregate:
		if meta != nil && len(meta.GroupKeys) > 0 && shards > 1 {
			return [][]PhysicalProperties{
				{staticSingletonProp},
				{{Distribution: Distribution{Kind: DistributionHash, Keys: meta.GroupKeys, Partitions: shards}}},
			}, nil
		}
		return staticSingletonOneAlt, nil

	case OpColocatedJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		return m.hashJoinPropertyAlternatives(memo, expr, meta, shards, true), nil

	case OpShuffleJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		return m.hashJoinPropertyAlternatives(memo, expr, meta, shards, false), nil

	case OpMergeJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		var lBuf, rBuf [4]ColumnID
		lKeys, rKeys := m.joinKeyColumnsInto(memo, expr.Children[0], expr.Children[1], meta.Predicate, lBuf[:0], rBuf[:0])
		n := len(lKeys)
		if n == 0 || n != len(rKeys) {
			return nil, nil
		}
		if n <= 2 {
			var pack struct {
				outer [1][]PhysicalProperties
				pair  [2]PhysicalProperties
				ords  [4]OrderingColumn
			}
			for i := range n {
				pack.ords[i] = OrderingColumn{Column: lKeys[i], Direction: Ascending, NullsFirst: true}
				pack.ords[n+i] = OrderingColumn{Column: rKeys[i], Direction: Ascending, NullsFirst: true}
			}
			pack.pair[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: pack.ords[:n:n]}
			pack.pair[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: pack.ords[n : n*2 : n*2]}
			pack.outer[0] = pack.pair[:]
			return pack.outer[:], nil
		}
		ords := make([]OrderingColumn, n*2)
		for i := range n {
			ords[i] = OrderingColumn{Column: lKeys[i], Direction: Ascending, NullsFirst: true}
			ords[n+i] = OrderingColumn{Column: rKeys[i], Direction: Ascending, NullsFirst: true}
		}
		var pack struct {
			outer [1][]PhysicalProperties
			pair  [2]PhysicalProperties
		}
		pack.pair[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: ords[:n:n]}
		pack.pair[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: ords[n:]}
		pack.outer[0] = pack.pair[:]
		return pack.outer[:], nil

	case OpIndexNestedLoopJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		// Right-probed INLJ is only valid for Inner, Left, Semi, Anti (never Right/Full).
		if meta.JoinType == JoinRight || meta.JoinType == JoinFull {
			return nil, nil
		}
		var lBuf, rBuf [4]ColumnID
		_, rKeys := m.joinKeyColumnsInto(memo, expr.Children[0], expr.Children[1], meta.Predicate, lBuf[:0], rBuf[:0])
		if len(rKeys) == 0 || !m.groupHasIndexForKeys(memo, expr.Children[1], rKeys) {
			return nil, nil
		}
		return staticAnyTwoAlt, nil

	case OpUnionAll:
		reqs := make([]PhysicalProperties, len(expr.Children))
		for i := range reqs {
			reqs[i] = staticAnyProp
		}
		return [][]PhysicalProperties{reqs}, nil

	default:
		_ = required
		return nil, nil
	}
}

func (m *DistributedPlanModel) Provided(
	_ *Memo,
	_ GroupID,
	_ ExprID,
	expr Expression,
	children []*Plan,
) (PhysicalProperties, error) {
	meta, _ := m.Catalog.Get(expr.Private)
	singleton := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton, Partitions: 1}}

	switch expr.Op {
	case OpEmpty, OpValues:
		return singleton, nil
	case OpTableScan, OpRemoteQuery:
		dist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		var ord []OrderingColumn
		if meta != nil {
			if meta.Distribution.Kind != DistributionAny {
				dist = meta.Distribution
			}
			ord = meta.Ordering
		}
		return PhysicalProperties{Distribution: dist, Ordering: ord}, nil
	case OpIndexScan:
		dist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		var ord []OrderingColumn
		if meta != nil {
			if meta.Distribution.Kind != DistributionAny {
				dist = meta.Distribution
			}
			if idx, ok := selectBestScanIndex(meta); ok {
				ord = idx.Ordering
			} else if len(meta.Indexes) > 0 {
				ord = meta.Indexes[0].Ordering
			} else {
				ord = meta.Ordering
			}
		}
		return PhysicalProperties{Distribution: dist, Ordering: ord}, nil
	case OpFilter, OpLimit:
		if len(children) == 1 {
			return children[0].Provided, nil
		}
		return singleton, nil
	case OpProject:
		if len(children) == 1 {
			prov := children[0].Provided
			if meta == nil || len(meta.Projections) == 0 {
				return PhysicalProperties{Distribution: prov.Distribution}, nil
			}
			// Preserve pass-through ordering and hash/range distribution keys across projection.
			var outOrd []OrderingColumn
			if len(prov.Ordering) > 0 {
				prefix := 0
				identity := true
				for _, term := range prov.Ordering {
					mappedCol, ok := mapPassThroughCol(meta.Projections, term.Column)
					if !ok {
						break
					}
					if mappedCol != term.Column {
						identity = false
					}
					prefix++
				}
				if prefix > 0 {
					if identity {
						outOrd = prov.Ordering[:prefix:prefix]
					} else {
						outOrd = make([]OrderingColumn, prefix)
						for i := range prefix {
							term := prov.Ordering[i]
							term.Column, _ = mapPassThroughCol(meta.Projections, term.Column)
							outOrd[i] = term
						}
					}
				}
			}
			outDist := prov.Distribution
			if len(outDist.Keys) > 0 {
				allMapped := true
				identity := true
				for _, k := range outDist.Keys {
					mk, ok := mapPassThroughCol(meta.Projections, k)
					if !ok {
						allMapped = false
						break
					}
					if mk != k {
						identity = false
					}
				}
				if allMapped {
					if !identity {
						mappedKeys := make([]ColumnID, len(outDist.Keys))
						for i, k := range outDist.Keys {
							mappedKeys[i], _ = mapPassThroughCol(meta.Projections, k)
						}
						outDist.Keys = mappedKeys
					}
				} else {
					outDist = Distribution{Kind: DistributionRandom, Partitions: outDist.Partitions}
				}
			}
			return PhysicalProperties{Distribution: outDist, Ordering: outOrd}, nil
		}
		return singleton, nil
	case OpSort, OpTopK:
		var ord []OrderingColumn
		if meta != nil {
			ord = meta.OrderBy
		}
		dist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		if len(children) == 1 {
			dist = children[0].Provided.Distribution
		}
		return PhysicalProperties{Distribution: dist, Ordering: ord}, nil
	case OpSinglePhaseAggregate, OpPartialAggregate, OpFinalAggregate:
		if len(children) == 1 {
			return PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
		}
		return singleton, nil
	case OpColocatedJoin, OpShuffleJoin:
		if len(children) == 2 {
			return PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
		}
		return singleton, nil
	case OpBroadcastJoin:
		if len(children) == 2 {
			if children[1].Provided.Distribution.Kind == DistributionReplicated {
				return PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
			}
			return PhysicalProperties{Distribution: children[1].Provided.Distribution}, nil
		}
		return singleton, nil
	case OpMergeJoin:
		if len(children) == 2 {
			return PhysicalProperties{
				Distribution: children[0].Provided.Distribution,
				Ordering:     children[0].Provided.Ordering,
			}, nil
		}
		return singleton, nil
	case OpHashJoin, OpNestedLoopJoin, OpSemiHashJoin, OpAntiHashJoin:
		return singleton, nil
	case OpIndexNestedLoopJoin:
		if len(children) == 2 {
			return PhysicalProperties{
				Distribution: children[0].Provided.Distribution,
				Ordering:     children[0].Provided.Ordering,
			}, nil
		}
		return singleton, nil
	case OpUnionAll:
		if len(children) > 0 {
			allSingleton := true
			for _, c := range children {
				if c.Provided.Distribution.Kind != DistributionSingleton {
					allSingleton = false
					break
				}
			}
			if allSingleton {
				return singleton, nil
			}
			return PhysicalProperties{Distribution: Distribution{Kind: DistributionRandom, Partitions: m.Config.DefaultShards}}, nil
		}
		return singleton, nil
	default:
		return PhysicalProperties{}, fmt.Errorf("unknown physical operator %s", expr.Op)
	}
}

func (m *DistributedPlanModel) LocalCost(
	memo *Memo,
	group GroupID,
	_ ExprID,
	expr Expression,
	children []*Plan,
) (Cost, error) {
	cfg := m.Config
	logical, ok := memo.logicalOK(group)
	if !ok {
		return Cost{}, ErrInvalidMemo
	}
	outRows := logical.Rows.Normalize(1000).Value
	outWidth := max(8, logical.RowBytes.Normalize(128).Value)
	meta, _ := m.Catalog.Get(expr.Private)

	switch expr.Op {
	case OpEmpty, OpValues:
		return Cost{CPU: 0.1}, nil

	case OpTableScan, OpRemoteQuery:
		baseRows := outRows
		if meta != nil && meta.EstRows > baseRows {
			baseRows = meta.EstRows
		}
		pages := math.Ceil((baseRows * outWidth) / cfg.PageBytes)
		shards := max(1, float64(max(1, metaShards(meta))))
		return Cost{
			Startup: shards * cfg.NetworkRPCRoundTrip * 0.1,
			CPU:     baseRows * cfg.SeqScanRowCPU,
			IO:      pages * cfg.SeqPageIO,
			Memory:  min(baseRows*outWidth, 1<<20),
		}, nil

	case OpIndexScan:
		// Only apply selective index seek row count when pushed filters constrain
		// an index's leading column; otherwise the index must be scanned in full.
		scanRows := outRows
		if meta != nil {
			baseRows := outRows
			if meta.EstRows > baseRows {
				baseRows = meta.EstRows
			}
			if !scanFiltersMatchAnyIndex(meta) {
				scanRows = baseRows
			}
		}
		pages := math.Ceil((scanRows * outWidth) / cfg.PageBytes)
		return Cost{
			Startup: cfg.RandomPageIO,
			CPU:     scanRows * cfg.IndexProbeCPU,
			IO:      max(1, pages) * cfg.RandomPageIO * 0.5,
			Memory:  min(scanRows*outWidth, 512<<10),
		}, nil

	case OpFilter:
		inRows := childRows(memo, children, 0, outRows)
		return Cost{CPU: inRows * cfg.FilterEvalCPU}, nil

	case OpProject:
		inRows := childRows(memo, children, 0, outRows)
		return Cost{CPU: inRows * cfg.ProjectRowCPU}, nil

	case OpLimit:
		return Cost{CPU: outRows * 0.05}, nil

	case OpSort:
		inRows := childRows(memo, children, 0, outRows)
		mem := inRows * outWidth
		spillIO, spillCPU := cfg.spillPenalty(mem)
		return Cost{
			Startup: inRows * math.Log2(max(2, inRows)) * cfg.SortCompareCPU,
			CPU:     inRows*math.Log2(max(2, inRows))*cfg.SortCompareCPU + spillCPU,
			IO:      spillIO,
			Memory:  mem,
		}, nil

	case OpTopK:
		inRows := childRows(memo, children, 0, outRows)
		k := max(1, outRows)
		if meta != nil && meta.Limit+meta.Offset > 0 {
			k = min(inRows, float64(meta.Limit+meta.Offset))
		}
		mem := k * outWidth
		return Cost{
			Startup: inRows * math.Log2(max(2, k)) * cfg.SortCompareCPU,
			CPU:     inRows * math.Log2(max(2, k)) * cfg.SortCompareCPU,
			Memory:  mem,
		}, nil

	case OpSinglePhaseAggregate, OpPartialAggregate, OpFinalAggregate:
		inRows := childRows(memo, children, 0, outRows)
		mem := outRows * (outWidth + 64)
		spillIO, spillCPU := cfg.spillPenalty(mem)
		return Cost{
			CPU:    inRows*cfg.AggRowCPU + spillCPU,
			IO:     spillIO,
			Memory: mem,
		}, nil

	case OpHashJoin, OpColocatedJoin, OpBroadcastJoin, OpShuffleJoin, OpSemiHashJoin, OpAntiHashJoin:
		lRows := childRows(memo, children, 0, 1000)
		rRows := childRows(memo, children, 1, 1000)
		lWidth := childWidth(memo, children, 0, 64)
		rWidth := childWidth(memo, children, 1, 64)
		shards := uint32(1)
		if (expr.Op == OpColocatedJoin || expr.Op == OpShuffleJoin) && len(children) == 2 {
			shards = max(uint32(1), max(children[0].Provided.Distribution.Partitions, children[1].Provided.Distribution.Partitions))
		}
		var buildRows, probeRows, buildWidth float64
		if expr.Op == OpBroadcastJoin && len(children) == 2 {
			if children[1].Provided.Distribution.Kind == DistributionReplicated {
				buildRows, probeRows, buildWidth = rRows, lRows, rWidth
			} else if children[0].Provided.Distribution.Kind == DistributionReplicated {
				buildRows, probeRows, buildWidth = lRows, rRows, lWidth
			} else if lRows < rRows {
				buildRows, probeRows, buildWidth = lRows, rRows, lWidth
			} else {
				buildRows, probeRows, buildWidth = rRows, lRows, rWidth
			}
		} else if expr.Op == OpSemiHashJoin || expr.Op == OpAntiHashJoin {
			buildRows, probeRows, buildWidth = rRows, lRows, rWidth
		} else {
			br, _, _, _, _ := chooseHashBuildSide(lRows, lWidth, rRows, rWidth, outRows, JoinInner, shards, cfg, DefaultObjective())
			if br {
				buildRows, probeRows, buildWidth = rRows, lRows, rWidth
			} else {
				buildRows, probeRows, buildWidth = lRows, rRows, lWidth
			}
		}
		div := max(1.0, float64(shards))
		hashMem := buildRows * (buildWidth + 32) / div
		spillIO, spillCPU := cfg.spillPenalty(hashMem)
		return Cost{
			Startup: buildRows * cfg.HashBuildRowCPU / div,
			CPU:     buildRows*cfg.HashBuildRowCPU + probeRows*cfg.HashProbeRowCPU + outRows*0.2 + spillCPU,
			IO:      spillIO,
			Memory:  hashMem,
		}, nil

	case OpMergeJoin:
		lRows := childRows(memo, children, 0, 1000)
		rRows := childRows(memo, children, 1, 1000)
		return Cost{
			CPU:    (lRows + rRows + outRows) * cfg.MergeJoinRowCPU,
			Memory: outWidth * 64,
		}, nil

	case OpNestedLoopJoin:
		lRows := childRows(memo, children, 0, 1000)
		rRows := childRows(memo, children, 1, 1000)
		return Cost{
			CPU:    lRows * rRows * cfg.FilterEvalCPU,
			Memory: outWidth * 16,
		}, nil

	case OpIndexNestedLoopJoin:
		lRows := childRows(memo, children, 0, 100)
		rWidth := childWidth(memo, children, 1, 64)
		return Cost{
			CPU:     lRows * cfg.IndexProbeCPU * 2.0,
			IO:      lRows * cfg.RandomPageIO * 0.25,
			Network: lRows * rWidth * cfg.NetworkByteCost * 0.1,
			Memory:  rWidth * 64,
		}, nil

	case OpUnionAll:
		return Cost{CPU: outRows * 0.1}, nil

	default:
		return Cost{}, fmt.Errorf("unknown physical operator %s", expr.Op)
	}
}

func (m *DistributedPlanModel) Enforcers(
	memo *Memo,
	group GroupID,
	provided PhysicalProperties,
	required PhysicalProperties,
) ([]EnforcerChain, error) {
	cfg := m.Config
	logical, ok := memo.logicalOK(group)
	if !ok {
		return nil, ErrInvalidMemo
	}
	rows := logical.Rows.Normalize(1000).Value
	width := max(8, logical.RowBytes.Normalize(128).Value)
	totalBytes := rows * width
	shards := float64(max(1, provided.Distribution.Partitions))
	if provided.Distribution.Partitions == 0 {
		shards = float64(cfg.DefaultShards)
	}

	// Case 1: Distribution mismatch.
	distOK := distributionSatisfiesEquiv(provided.Distribution, required.Distribution, logical.Equiv)
	if !distOK {
		switch required.Distribution.Kind {
		case DistributionReplicated:
			if totalBytes <= cfg.MaxBroadcastBytes {
				fanout := max(1, shards-1)
				if provided.Distribution.Kind == DistributionSingleton {
					fanout = float64(cfg.DefaultShards)
				}
				netCost := totalBytes * fanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
				var broadcastOrd []OrderingColumn
				if provided.Distribution.Kind == DistributionSingleton {
					broadcastOrd = provided.Ordering
				}
				broadcast := Enforcer{
					Op:       OpBroadcast,
					Provided: PhysicalProperties{Distribution: required.Distribution, Ordering: broadcastOrd},
					Cost: Cost{
						Startup: cfg.NetworkRPCRoundTrip,
						CPU:     rows * 0.2,
						Network: netCost,
						Memory:  totalBytes,
					},
				}
				if len(required.Ordering) == 0 || broadcast.Provided.SatisfiesWithLogical(required, logical) {
					return singleEnforcerChain(broadcast), nil
				}
				return pairEnforcerChain(broadcast, m.makeSortEnforcer(rows, width, required)), nil
			}
			return nil, nil

		case DistributionHash, DistributionRange:
			targetShards := float64(max(1, required.Distribution.Partitions))
			netCost := totalBytes * cfg.NetworkByteCost
			repart := Enforcer{
				Op:       OpRepartition,
				Provided: PhysicalProperties{Distribution: required.Distribution},
				Cost: Cost{
					Startup: cfg.NetworkRPCRoundTrip,
					CPU:     rows * 0.5,
					Network: netCost,
					Memory:  width * targetShards * 64,
				},
			}
			if len(required.Ordering) == 0 {
				return singleEnforcerChain(repart), nil
			}
			return pairEnforcerChain(repart, m.makeSortEnforcer(rows, width, required)), nil

		case DistributionSingleton:
			netCost := totalBytes * cfg.NetworkByteCost
			gather := Enforcer{
				Op:       OpGather,
				Provided: PhysicalProperties{Distribution: required.Distribution},
				Cost: Cost{
					Startup: cfg.NetworkRPCRoundTrip,
					CPU:     rows * 0.2,
					Network: netCost,
					Memory:  width * shards,
				},
			}
			if len(required.Ordering) == 0 {
				return singleEnforcerChain(gather), nil
			}
			sortEnf := m.makeSortEnforcer(rows, width, required)
			orderOnlyProv := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: provided.Ordering}
			orderOnlyReq := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: required.Ordering}
			if orderOnlyProv.SatisfiesWithLogical(orderOnlyReq, logical) {
				mergeGather := Enforcer{
					Op:       OpMergeGather,
					Provided: required,
					Cost: Cost{
						Startup: cfg.NetworkRPCRoundTrip,
						CPU:     rows * math.Log2(max(2, shards)) * cfg.SortCompareCPU,
						Network: netCost,
						Memory:  width * shards * 16,
					},
				}
				return pairAlternativeEnforcerChains(mergeGather, gather, sortEnf), nil
			}
			return pairEnforcerChain(gather, sortEnf), nil
		}
		return nil, nil
	}

	// Case 2: Distribution already satisfied, only Ordering needs a Sort enforcer.
	if len(required.Ordering) > 0 {
		target := PhysicalProperties{
			Distribution: provided.Distribution,
			Ordering:     required.Ordering,
		}
		return singleEnforcerChain(m.makeSortEnforcer(rows, width, target)), nil
	}
	return nil, nil
}

func (m *DistributedPlanModel) hashJoinPropertyAlternatives(
	memo *Memo,
	expr Expression,
	meta *RelNode,
	shards uint32,
	includeSingleton bool,
) [][]PhysicalProperties {
	var lBuf, rBuf [4]ColumnID
	lKeys, rKeys := m.joinKeyColumnsInto(memo, expr.Children[0], expr.Children[1], meta.Predicate, lBuf[:0], rBuf[:0])
	n := len(lKeys)
	if n == 0 || n != len(rKeys) {
		return nil
	}
	if n <= 2 {
		var pack struct {
			outer [2][]PhysicalProperties
			hash  [2]PhysicalProperties
			keys  [4]ColumnID
		}
		copy(pack.keys[:n], lKeys)
		copy(pack.keys[n:n*2], rKeys)
		pack.hash[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: pack.keys[:n:n], Partitions: shards}}
		pack.hash[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: pack.keys[n : n*2 : n*2], Partitions: shards}}
		pack.outer[0] = pack.hash[:]
		if includeSingleton {
			pack.outer[1] = staticSingletonTwoAlt[0]
			return pack.outer[:]
		}
		return pack.outer[:1]
	}
	combined := make([]ColumnID, n*2)
	copy(combined[:n], lKeys)
	copy(combined[n:], rKeys)
	var pack struct {
		outer [2][]PhysicalProperties
		hash  [2]PhysicalProperties
	}
	pack.hash[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: combined[:n:n], Partitions: shards}}
	pack.hash[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: combined[n:], Partitions: shards}}
	pack.outer[0] = pack.hash[:]
	if includeSingleton {
		pack.outer[1] = staticSingletonTwoAlt[0]
		return pack.outer[:]
	}
	return pack.outer[:1]
}

func singleEnforcerChain(e Enforcer) []EnforcerChain {
	var pack struct {
		outer [1]EnforcerChain
		step  [1]Enforcer
	}
	pack.step[0] = e
	pack.outer[0] = pack.step[:]
	return pack.outer[:]
}

func pairEnforcerChain(a, b Enforcer) []EnforcerChain {
	var pack struct {
		outer [1]EnforcerChain
		steps [2]Enforcer
	}
	pack.steps[0] = a
	pack.steps[1] = b
	pack.outer[0] = pack.steps[:]
	return pack.outer[:]
}

func pairAlternativeEnforcerChains(single, pairA, pairB Enforcer) []EnforcerChain {
	var pack struct {
		outer [2]EnforcerChain
		s1    [1]Enforcer
		s2    [2]Enforcer
	}
	pack.s1[0] = single
	pack.s2[0] = pairA
	pack.s2[1] = pairB
	pack.outer[0] = pack.s1[:]
	pack.outer[1] = pack.s2[:]
	return pack.outer[:]
}

func (m *DistributedPlanModel) makeSortEnforcer(rows, width float64, target PhysicalProperties) Enforcer {
	mem := rows * width
	spillIO, spillCPU := m.Config.spillPenalty(mem)
	sortCPU := rows * math.Log2(max(2, rows)) * m.Config.SortCompareCPU
	return Enforcer{
		Op:       OpSort,
		Provided: target,
		Cost: Cost{
			Startup: sortCPU,
			CPU:     sortCPU + spillCPU,
			IO:      spillIO,
			Memory:  mem,
		},
	}
}

func (m *DistributedPlanModel) joinKeyColumnsInto(memo *Memo, leftGroup, rightGroup GroupID, pred *Pred, lKeys, rKeys []ColumnID) ([]ColumnID, []ColumnID) {
	if pred == nil {
		return lKeys, rKeys
	}
	lLog, okL := memo.logicalOK(leftGroup)
	rLog, okR := memo.logicalOK(rightGroup)
	if !okL || !okR {
		return lKeys, rKeys
	}
	lCols := lLog.EffectiveOutputCols()
	rCols := rLog.EffectiveOutputCols()
	return collectJoinKeyColumns(pred, lCols, rCols, lKeys, rKeys)
}

func collectJoinKeyColumns(p *Pred, lCols, rCols ColSet, lKeys, rKeys []ColumnID) ([]ColumnID, []ColumnID) {
	if p == nil {
		return lKeys, rKeys
	}
	switch p.Kind {
	case PredAnd:
		for _, k := range p.Kids {
			lKeys, rKeys = collectJoinKeyColumns(k, lCols, rCols, lKeys, rKeys)
		}
	case PredColEq:
		if lCols.Contains(p.Col) && rCols.Contains(p.RightCol) {
			if !slices.Contains(lKeys, p.Col) && !slices.Contains(rKeys, p.RightCol) {
				lKeys = append(lKeys, p.Col)
				rKeys = append(rKeys, p.RightCol)
			}
		} else if rCols.Contains(p.Col) && lCols.Contains(p.RightCol) {
			if !slices.Contains(lKeys, p.RightCol) && !slices.Contains(rKeys, p.Col) {
				lKeys = append(lKeys, p.RightCol)
				rKeys = append(rKeys, p.Col)
			}
		}
	}
	return lKeys, rKeys
}

func (m *DistributedPlanModel) groupHasIndexForKeys(memo *Memo, group GroupID, keys []ColumnID) bool {
	if memo == nil || int(group) >= len(memo.groups) || len(keys) == 0 {
		return false
	}
	for id := memo.groups[group].firstExpression; id != NoExpr; id = memo.expressions[id].next {
		e := memo.expressions[id].expr
		if e.Op != OpIndexScan && e.Op != OpLogicalScan {
			continue
		}
		meta, ok := m.Catalog.Get(e.Private)
		if !ok || len(meta.Indexes) == 0 {
			continue
		}
		for _, idx := range meta.Indexes {
			if len(idx.Columns) > 0 && slices.Contains(keys, idx.Columns[0]) {
				return true
			}
		}
	}
	return false
}

func selectBestScanIndex(meta *RelNode) (RelIndex, bool) {
	if meta == nil || len(meta.Indexes) == 0 {
		return RelIndex{}, false
	}
	if len(meta.PushedFilters) > 0 {
		var filterCols ColSet
		for _, f := range meta.PushedFilters {
			switch f.Kind {
			case PredEq, PredIn, PredLt, PredLte, PredGt, PredGte, PredLike:
				filterCols.Add(f.Col)
			}
		}
		for _, idx := range meta.Indexes {
			if len(idx.Columns) > 0 && filterCols.Contains(idx.Columns[0]) {
				return idx, true
			}
		}
	}
	for _, idx := range meta.Indexes {
		if len(idx.Ordering) > 0 {
			return idx, true
		}
	}
	return meta.Indexes[0], true
}

func scanFiltersMatchAnyIndex(meta *RelNode) bool {
	if meta == nil || len(meta.Indexes) == 0 || len(meta.PushedFilters) == 0 {
		return false
	}
	var filterCols ColSet
	for _, f := range meta.PushedFilters {
		switch f.Kind {
		case PredEq, PredIn, PredLt, PredLte, PredGt, PredGte:
			filterCols.Add(f.Col)
		case PredLike:
			if f.ValueJSON != "" {
				rawPat := f.ValueJSON
				if decoded, ok := decodeCanonicalJSONString(f.ValueJSON); ok {
					rawPat = decoded
				}
				kind, _, _ := classifyLikePattern(rawPat)
				if kind == likePatternExact || kind == likePatternPrefix {
					filterCols.Add(f.Col)
				}
			}
		}
	}
	if filterCols.Empty() {
		return false
	}
	for _, idx := range meta.Indexes {
		if len(idx.Columns) > 0 && filterCols.Contains(idx.Columns[0]) {
			return true
		}
	}
	return false
}

func mapPassThroughCol(projs []ProjectItem, inputCol ColumnID) (ColumnID, bool) {
	for _, item := range projs {
		if item.IsPassThrough && item.InputCol == inputCol {
			return item.OutputCol, true
		}
	}
	return 0, false
}

func childRows(memo *Memo, children []*Plan, idx int, fallback float64) float64 {
	if idx >= len(children) || children[idx] == nil {
		return fallback
	}
	if l, ok := memo.logicalOK(children[idx].Group); ok {
		return l.Rows.Normalize(fallback).Value
	}
	return fallback
}

func childWidth(memo *Memo, children []*Plan, idx int, fallback float64) float64 {
	if idx >= len(children) || children[idx] == nil {
		return fallback
	}
	if l, ok := memo.logicalOK(children[idx].Group); ok {
		return max(8, l.RowBytes.Normalize(fallback).Value)
	}
	return fallback
}

func metaShards(meta *RelNode) uint32 {
	if meta == nil {
		return 1
	}
	if meta.Distribution.Partitions > 0 {
		return meta.Distribution.Partitions
	}
	return 1
}
