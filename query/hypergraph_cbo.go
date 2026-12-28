package query

import (
	"errors"
	"math"
	"math/bits"
)

// HyperMaxRelations is the maximum number of relations represented by a uint64
// subset bitset in OptimizeHypergraph.
const HyperMaxRelations = 64

// DefaultHyperMaxPairs caps the number of (csg, cmp) pairs evaluated by DPhyp
// before falling back cleanly with Truncated=true on dense high-cardinality graphs.
const DefaultHyperMaxPairs = 1 << 20

// HyperEdgeKind classifies the relational algebra semantics of a hyperedge.
type HyperEdgeKind uint8

const (
	HyperInner HyperEdgeKind = iota
	HyperSemi
	HyperAnti
	HyperLeftOuter
	HyperFullOuter
)

// Symmetric reports whether the edge may be applied in either operand order.
func (k HyperEdgeKind) Symmetric() bool {
	return k == HyperInner || k == HyperFullOuter
}

// HyperStrategy identifies the physical execution operator selected for a plan node.
type HyperStrategy uint8

const (
	HyperStrategyScan HyperStrategy = iota
	HyperStrategyBinaryHashJoin
	HyperStrategyYannakakis
	HyperStrategyWCOJ
)

// String returns a concise human-readable strategy name.
func (s HyperStrategy) String() string {
	switch s {
	case HyperStrategyScan:
		return "scan"
	case HyperStrategyBinaryHashJoin:
		return "binary_hash_join"
	case HyperStrategyYannakakis:
		return "yannakakis_semijoin"
	case HyperStrategyWCOJ:
		return "wcoj_leapfrog"
	default:
		return "unknown"
	}
}

// HyperTopology classifies the structure of a connected join graph component.
type HyperTopology uint8

const (
	HyperTopoSingle HyperTopology = iota
	HyperTopoChain
	HyperTopoStar
	HyperTopoSnowflake
	HyperTopoCycle
	HyperTopoTriangle
	HyperTopoClique
	HyperTopoBowtie
	HyperTopoGeneral
)

// String returns a concise human-readable topology name.
func (t HyperTopology) String() string {
	switch t {
	case HyperTopoSingle:
		return "single"
	case HyperTopoChain:
		return "chain"
	case HyperTopoStar:
		return "star"
	case HyperTopoSnowflake:
		return "snowflake"
	case HyperTopoCycle:
		return "cycle"
	case HyperTopoTriangle:
		return "triangle"
	case HyperTopoClique:
		return "clique"
	case HyperTopoBowtie:
		return "bowtie"
	case HyperTopoGeneral:
		return "general"
	default:
		return "unknown"
	}
}

// HyperRelation describes one base relation entering DPhyp optimization.
type HyperRelation struct {
	Name     string
	Rows     float64
	Width    float64
	ScanCost float64
	PKColID  uint32 // 0 means no declared single-column primary key
}

// HyperEdge describes a binary edge or arbitrary multi-relation hyperedge.
// When LeftMask or RightMask is zero, it defaults to (1<<LeftRel) / (1<<RightRel).
type HyperEdge struct {
	LeftMask       uint64
	RightMask      uint64
	Kind           HyperEdgeKind
	LeftRel        uint8
	RightRel       uint8
	LeftCol        uint32
	RightCol       uint32
	Selectivity    float64 // optional explicit override; <= 0 derives from NDV
	LeftNDV        float64
	RightNDV       float64
	LeftMaxDegree  float64 // SafeBound-style max matches per left key value (0 = unknown)
	RightMaxDegree float64 // SafeBound-style max matches per right key value (0 = unknown)
	EquiJoin       bool
}

// HyperFD records a verified functional dependency (SrcRel.SrcCol -> DstRel.DstCol)
// used by the SafeBound cardinality guard to tighten join upper bounds.
type HyperFD struct {
	SrcRel uint8
	SrcCol uint32
	DstRel uint8
	DstCol uint32
}

// HyperGraph holds the complete join hypergraph and cost-model knobs.
type HyperGraph struct {
	Relations           []HyperRelation
	Edges               []HyperEdge
	FDs                 []HyperFD
	AllowCrossProduct   bool
	DisableAdaptive     bool    // if true, returns pure binary DP plan (useful for differential tests)
	MaxEvaluatedPairs   uint32  // 0 defaults to DefaultHyperMaxPairs
	HashBuildFactor     float64 // 0 defaults to 1.8
	HashProbeFactor     float64 // 0 defaults to 1.0
	CrossProductPenalty float64 // 0 defaults to 4.0
	YannakakisFactor    float64 // 0 defaults to 0.85
	WCOJFactor          float64 // 0 defaults to 1.15
	SkewRiskWeight      float64 // 0 defaults to 0.0 (exact DP parity by default; >0 penalizes wide upper/est ratios)
}

// HyperPlanNode is one flat integer-indexed node inside HyperPlan.
type HyperPlanNode struct {
	Mask           uint64
	ChildrenMask   uint64
	Strategy       HyperStrategy
	Topology       HyperTopology
	Left           int32 // -1 if none
	Right          int32 // -1 if none
	EdgeIdx        int32 // representative edge index, -1 if none
	RelIdx         int32 // base relation index for HyperStrategyScan, -1 otherwise
	Rows           float64
	SafeUpperBound float64
	Cost           float64 // operator cost
	SubtreeCost    float64
}

// HyperPlan is the optimization output. Nodes slices alias scratch memory until
// the next OptimizeHypergraph call using the same HyperDPhypScratch.
type HyperPlan struct {
	Nodes            []HyperPlanNode
	Root             int32
	TotalCost        float64
	EstRows          float64
	SafeUpperBound   float64
	Topology         HyperTopology
	SubsetsEvaluated uint32
	PairsEvaluated   uint32
	Truncated        bool
}

var (
	ErrHyperTooManyRelations = errors.New("query: hypergraph exceeds 64 relations")
	ErrHyperEmptyGraph       = errors.New("query: hypergraph has no relations")
	ErrHyperInvalidEdge      = errors.New("query: hypergraph edge references invalid relation mask")
	ErrHyperDisconnected     = errors.New("query: hypergraph is disconnected and cross products are disallowed")
)

type hyperDPBucket struct {
	mask    uint64
	gen     uint32
	planIdx int32
	cost    float64
	rows    float64
	upper   float64
	width   float64
}

type hyperNormEdge struct {
	leftMask  uint64
	rightMask uint64
	kind      HyperEdgeKind
	leftRel   uint8
	rightRel  uint8
	leftCol   uint32
	rightCol  uint32
	sel       float64
	leftMaxD  float64
	rightMaxD float64
	origIdx   int32
	equi      bool
	simple    bool
}

// HyperDPhypScratch holds reusable, pointer-free (noscan) DPhyp working memory
// so warm hypergraph optimization runs at 0 B/op, 0 allocs/op with zero Go maps.
// Not safe for concurrent use.
type HyperDPhypScratch struct {
	buckets []hyperDPBucket
	mask    uint64
	used    int
	gen     uint32
	direct  []hyperDPBucket // direct-indexed O(1) table when n <= 12 (4096 slots, zero hashing)
	useDir  bool

	nodes []HyperPlanNode

	relRows       [HyperMaxRelations]float64
	relWidth      [HyperMaxRelations]float64
	relScan       [HyperMaxRelations]float64
	relPKCol      [HyperMaxRelations]uint32
	simpleAdj     [HyperMaxRelations]uint64
	graphAdj      [HyperMaxRelations]uint64 // undirected projection for topology classification
	edgeMaskByRel [HyperMaxRelations]uint64 // bitmask of incident edges when len(edges) <= 64
	useEdgeMasks  bool

	edges        []hyperNormEdge
	complexEdges []int32
	fdPairs      []HyperFD
	relHasFD     uint64 // bit dstRel set if any fdPairs entry targets dstRel

	// Reusable per-solve configuration.
	n                   int
	fullMask            uint64
	maxPairs            uint32
	subsetsEval         uint32
	pairsEval           uint32
	truncated           bool
	hashBuildFactor     float64
	hashProbeFactor     float64
	crossProductPenalty float64
	yannakakisFactor    float64
	wcojFactor          float64
	skewRiskWeight      float64
	allInnerEqui        bool
}

// NewHyperDPhypScratch allocates a reusable scratch buffer sized for
// initialBuckets DP entries (rounded up to a power of two; minimum 1024).
func NewHyperDPhypScratch(initialBuckets int) *HyperDPhypScratch {
	capPow2 := 1024
	if initialBuckets > capPow2 {
		capPow2 = 1 << bits.Len(uint(initialBuckets-1))
	}
	return &HyperDPhypScratch{
		buckets:      make([]hyperDPBucket, capPow2),
		mask:         uint64(capPow2 - 1),
		direct:       make([]hyperDPBucket, 1<<12),
		nodes:        make([]HyperPlanNode, 0, capPow2/2),
		edges:        make([]hyperNormEdge, 0, 64),
		complexEdges: make([]int32, 0, 16),
		fdPairs:      make([]HyperFD, 0, 32),
	}
}

// Reset clears the DP table in O(1) time using generation stamping.
func (sc *HyperDPhypScratch) Reset() {
	sc.gen++
	if sc.gen == 0 {
		for i := range sc.buckets {
			sc.buckets[i].gen = 0
		}
		for i := range sc.direct {
			sc.direct[i].gen = 0
		}
		sc.gen = 1
	}
	sc.used = 0
	sc.nodes = sc.nodes[:0]
	sc.edges = sc.edges[:0]
	sc.complexEdges = sc.complexEdges[:0]
	sc.fdPairs = sc.fdPairs[:0]
	sc.relHasFD = 0
	sc.subsetsEval = 0
	sc.pairsEval = 0
	sc.truncated = false
}

func mixHyperMask(m uint64) uint64 {
	m ^= m >> 30
	m *= 0xbf58476d1ce4e5b9
	m ^= m >> 27
	m *= 0x94d049bb133111eb
	return m ^ (m >> 31)
}

func (sc *HyperDPhypScratch) growDP() {
	newCap := len(sc.buckets) * 2
	if newCap < 1024 {
		newCap = 1024
	}
	old := sc.buckets
	gen := sc.gen
	nb := make([]hyperDPBucket, newCap)
	nmask := uint64(newCap - 1)
	for i := range old {
		if old[i].gen != gen {
			continue
		}
		slot := mixHyperMask(old[i].mask) & nmask
		for nb[slot].gen == gen {
			slot = (slot + 1) & nmask
		}
		nb[slot] = old[i]
	}
	sc.buckets = nb
	sc.mask = nmask
}

func (sc *HyperDPhypScratch) lookup(subset uint64) (int, bool) {
	if sc.useDir {
		if sc.direct[subset].gen == sc.gen {
			return int(subset), true
		}
		return -1, false
	}
	if len(sc.buckets) == 0 {
		return -1, false
	}
	gen := sc.gen
	m := sc.mask
	slot := mixHyperMask(subset) & m
	for {
		b := &sc.buckets[slot]
		if b.gen != gen {
			return -1, false
		}
		if b.mask == subset {
			return int(slot), true
		}
		slot = (slot + 1) & m
	}
}

func (sc *HyperDPhypScratch) bucketAt(slot int) hyperDPBucket {
	if sc.useDir {
		return sc.direct[slot]
	}
	return sc.buckets[slot]
}

func (sc *HyperDPhypScratch) upsert(subset uint64, planIdx int32, cost, rows, upper, width float64) {
	if sc.useDir {
		b := &sc.direct[subset]
		if b.gen != sc.gen {
			b.mask = subset
			b.gen = sc.gen
			b.planIdx = planIdx
			b.cost = cost
			b.rows = rows
			b.upper = upper
			b.width = width
			sc.used++
			sc.subsetsEval++
			return
		}
		if cost < b.cost {
			b.planIdx = planIdx
			b.cost = cost
			b.rows = rows
			b.upper = upper
			b.width = width
		}
		return
	}
	if (sc.used+1)*2 >= len(sc.buckets) {
		sc.growDP()
	}
	gen := sc.gen
	m := sc.mask
	slot := mixHyperMask(subset) & m
	for {
		b := &sc.buckets[slot]
		if b.gen != gen {
			b.mask = subset
			b.gen = gen
			b.planIdx = planIdx
			b.cost = cost
			b.rows = rows
			b.upper = upper
			b.width = width
			sc.used++
			sc.subsetsEval++
			return
		}
		if b.mask == subset {
			if cost < b.cost {
				b.planIdx = planIdx
				b.cost = cost
				b.rows = rows
				b.upper = upper
				b.width = width
			}
			return
		}
		slot = (slot + 1) & m
	}
}

// OptimizeHypergraph finds the optimal join order and physical strategy for g
// using exact Moerkotte-Neumann DPhyp enumeration over uint64 subset masks with
// FD/SafeBound cardinality upper-bound guards. Passing a reused sc guarantees
// 0 B/op, 0 allocs/op on warm calls.
func OptimizeHypergraph(g *HyperGraph, sc *HyperDPhypScratch) (HyperPlan, error) {
	if g == nil || len(g.Relations) == 0 {
		return HyperPlan{}, ErrHyperEmptyGraph
	}
	if len(g.Relations) > HyperMaxRelations {
		return HyperPlan{}, ErrHyperTooManyRelations
	}
	if sc == nil {
		sc = NewHyperDPhypScratch(1024)
	}
	sc.initialize(g)
	if err := sc.loadEdges(g); err != nil {
		return HyperPlan{}, err
	}
	sc.seedRelations()
	if sc.n == 1 {
		return HyperPlan{
			Nodes:            sc.nodes,
			Root:             0,
			TotalCost:        sc.relScan[0],
			EstRows:          sc.relRows[0],
			SafeUpperBound:   sc.relRows[0],
			Topology:         HyperTopoSingle,
			SubsetsEvaluated: sc.subsetsEval,
		}, nil
	}

	sc.enumerate()
	rootSlot, ok := sc.lookup(sc.fullMask)
	if !ok {
		if !g.AllowCrossProduct {
			return HyperPlan{}, ErrHyperDisconnected
		}
		if err := sc.combineDisconnectedComponents(); err != nil {
			return HyperPlan{}, err
		}
		rootSlot, ok = sc.lookup(sc.fullMask)
		if !ok {
			return HyperPlan{}, ErrHyperDisconnected
		}
	}

	rb := sc.bucketAt(rootSlot)
	topo := classifyHyperTopology(sc.fullMask, sc.graphAdj[:sc.n], sc.n)
	rootIdx := rb.planIdx
	totalCost := rb.cost

	if !g.DisableAdaptive && sc.allInnerEqui && sc.n >= 3 {
		rootIdx, totalCost = sc.maybeSelectAdaptiveStrategy(rootIdx, rb.mask, rb.rows, rb.upper, rb.cost, topo)
	} else {
		sc.nodes[rootIdx].Topology = topo
	}

	return HyperPlan{
		Nodes:            sc.nodes,
		Root:             rootIdx,
		TotalCost:        totalCost,
		EstRows:          rb.rows,
		SafeUpperBound:   rb.upper,
		Topology:         topo,
		SubsetsEvaluated: sc.subsetsEval,
		PairsEvaluated:   sc.pairsEval,
		Truncated:        sc.truncated,
	}, nil
}

func (sc *HyperDPhypScratch) initialize(g *HyperGraph) {
	sc.Reset()
	sc.n = len(g.Relations)
	sc.useDir = sc.n <= 12 && len(sc.direct) >= 1<<uint(min(sc.n, 12))
	if sc.n == 64 {
		sc.fullMask = ^uint64(0)
	} else {
		sc.fullMask = (uint64(1) << uint(sc.n)) - 1
	}
	sc.maxPairs = g.MaxEvaluatedPairs
	if sc.maxPairs == 0 {
		sc.maxPairs = DefaultHyperMaxPairs
	}
	sc.hashBuildFactor = g.HashBuildFactor
	if sc.hashBuildFactor <= 0 {
		sc.hashBuildFactor = 1.8
	}
	sc.hashProbeFactor = g.HashProbeFactor
	if sc.hashProbeFactor <= 0 {
		sc.hashProbeFactor = 1.0
	}
	sc.crossProductPenalty = g.CrossProductPenalty
	if sc.crossProductPenalty <= 0 {
		sc.crossProductPenalty = 4.0
	}
	sc.yannakakisFactor = g.YannakakisFactor
	if sc.yannakakisFactor <= 0 {
		sc.yannakakisFactor = 0.85
	}
	sc.wcojFactor = g.WCOJFactor
	if sc.wcojFactor <= 0 {
		sc.wcojFactor = 1.15
	}
	sc.skewRiskWeight = g.SkewRiskWeight
	sc.allInnerEqui = true

	for i := range sc.n {
		r := g.Relations[i]
		rows := r.Rows
		if rows < 1 {
			rows = 1
		}
		width := r.Width
		if width < 1 {
			width = 1
		}
		scan := r.ScanCost
		if scan <= 0 {
			scan = rows
		}
		sc.relRows[i] = rows
		sc.relWidth[i] = width
		sc.relScan[i] = scan
		sc.relPKCol[i] = r.PKColID
		sc.simpleAdj[i] = 0
		sc.graphAdj[i] = 0
		sc.edgeMaskByRel[i] = 0
	}
	sc.useEdgeMasks = len(g.Edges) <= 64

	sc.fdPairs = append(sc.fdPairs, g.FDs...)
	for i := range sc.fdPairs {
		if d := sc.fdPairs[i].DstRel; d < HyperMaxRelations {
			sc.relHasFD |= uint64(1) << uint(d)
		}
	}
}

func (sc *HyperDPhypScratch) loadEdges(g *HyperGraph) error {
	for idx := range g.Edges {
		e := g.Edges[idx]
		lm, rm := e.LeftMask, e.RightMask
		if lm == 0 {
			if int(e.LeftRel) >= sc.n {
				return ErrHyperInvalidEdge
			}
			lm = uint64(1) << uint(e.LeftRel)
		}
		if rm == 0 {
			if int(e.RightRel) >= sc.n {
				return ErrHyperInvalidEdge
			}
			rm = uint64(1) << uint(e.RightRel)
		}
		if (lm&sc.fullMask) != lm || (rm&sc.fullMask) != rm || lm&rm != 0 {
			return ErrHyperInvalidEdge
		}
		if e.Kind != HyperInner || !e.EquiJoin {
			sc.allInnerEqui = false
		}
		sel := e.Selectivity
		if sel <= 0 {
			if e.EquiJoin && e.LeftNDV > 0 && e.RightNDV > 0 {
				sel = 1.0 / math.Max(e.LeftNDV, e.RightNDV)
			} else if e.EquiJoin {
				sel = 0.1
			} else {
				sel = 0.33
			}
		}
		if sel > 1 {
			sel = 1
		}
		simple := bits.OnesCount64(lm) == 1 && bits.OnesCount64(rm) == 1
		ne := hyperNormEdge{
			leftMask:  lm,
			rightMask: rm,
			kind:      e.Kind,
			leftRel:   e.LeftRel,
			rightRel:  e.RightRel,
			leftCol:   e.LeftCol,
			rightCol:  e.RightCol,
			sel:       sel,
			leftMaxD:  e.LeftMaxDegree,
			rightMaxD: e.RightMaxDegree,
			origIdx:   int32(idx),
			equi:      e.EquiJoin,
			simple:    simple,
		}
		if simple {
			lBit := uint(bits.TrailingZeros64(lm))
			rBit := uint(bits.TrailingZeros64(rm))
			ne.leftRel = uint8(lBit)
			ne.rightRel = uint8(rBit)
			sc.simpleAdj[lBit] |= rm
			sc.simpleAdj[rBit] |= lm
			sc.graphAdj[lBit] |= rm
			sc.graphAdj[rBit] |= lm
			if sc.useEdgeMasks {
				eb := uint64(1) << uint(len(sc.edges))
				sc.edgeMaskByRel[lBit] |= eb
				sc.edgeMaskByRel[rBit] |= eb
			}
		} else {
			sc.complexEdges = append(sc.complexEdges, int32(len(sc.edges)))
			// Project hyperedge endpoints onto undirected graphAdj for topology analysis.
			eb := uint64(1) << uint(len(sc.edges))
			for lmRem := lm; lmRem != 0; lmRem &= lmRem - 1 {
				u := bits.TrailingZeros64(lmRem)
				sc.graphAdj[u] |= rm
				if sc.useEdgeMasks {
					sc.edgeMaskByRel[u] |= eb
				}
			}
			for rmRem := rm; rmRem != 0; rmRem &= rmRem - 1 {
				u := bits.TrailingZeros64(rmRem)
				sc.graphAdj[u] |= lm
				if sc.useEdgeMasks {
					sc.edgeMaskByRel[u] |= eb
				}
			}
		}
		sc.edges = append(sc.edges, ne)
	}
	return nil
}

func (sc *HyperDPhypScratch) seedRelations() {
	// Seed base relations into the DP table.
	for i := range sc.n {
		mask := uint64(1) << uint(i)
		idx := int32(len(sc.nodes))
		sc.nodes = append(sc.nodes, HyperPlanNode{
			Mask:           mask,
			Strategy:       HyperStrategyScan,
			Topology:       HyperTopoSingle,
			Left:           -1,
			Right:          -1,
			EdgeIdx:        -1,
			RelIdx:         int32(i),
			Rows:           sc.relRows[i],
			SafeUpperBound: sc.relRows[i],
			Cost:           sc.relScan[i],
			SubtreeCost:    sc.relScan[i],
		})
		sc.upsert(mask, idx, sc.relScan[i], sc.relRows[i], sc.relRows[i], sc.relWidth[i])
	}
}

func (sc *HyperDPhypScratch) enumerate() {
	// Exact Moerkotte-Neumann DPhyp outer loop: descending vertex order.
	for i := sc.n - 1; i >= 0 && !sc.truncated; i-- {
		s := uint64(1) << uint(i)
		if slot, ok := sc.lookup(s); ok {
			b := sc.bucketAt(slot)
			sc.emitCsgWithBucket(s, b)
		}
		excl := (s - 1) | s
		sc.enumerateCsgRec(s, excl)
	}
}
