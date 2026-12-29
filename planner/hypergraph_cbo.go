package planner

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
	PKColID  uint32
}

// HyperEdge describes a binary edge or arbitrary multi-relation hyperedge.
type HyperEdge struct {
	LeftMask       uint64
	RightMask      uint64
	Kind           HyperEdgeKind
	LeftRel        uint8
	RightRel       uint8
	LeftCol        uint32
	RightCol       uint32
	Selectivity    float64
	LeftNDV        float64
	RightNDV       float64
	LeftMaxDegree  float64
	RightMaxDegree float64
	EquiJoin       bool
}

// HyperFD records a verified functional dependency (SrcRel.SrcCol -> DstRel.DstCol).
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
	DisableAdaptive     bool
	MaxEvaluatedPairs   uint32
	HashBuildFactor     float64
	HashProbeFactor     float64
	CrossProductPenalty float64
	YannakakisFactor    float64
	WCOJFactor          float64
	SkewRiskWeight      float64
}

// HyperPlanNode is one flat integer-indexed node inside HyperPlan.
type HyperPlanNode struct {
	Mask           uint64
	ChildrenMask   uint64
	Strategy       HyperStrategy
	Topology       HyperTopology
	Left           int32
	Right          int32
	EdgeIdx        int32
	RelIdx         int32
	Rows           float64
	SafeUpperBound float64
	Cost           float64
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

// HyperDPhypScratch holds reusable, pointer-free DPhyp working memory so warm
// hypergraph optimization runs at 0 B/op, 0 allocs/op with zero Go maps.
type HyperDPhypScratch struct {
	buckets             []hyperDPBucket
	mask                uint64
	used                int
	gen                 uint32
	direct              []hyperDPBucket
	useDir              bool
	nodes               []HyperPlanNode
	relRows             [HyperMaxRelations]float64
	relWidth            [HyperMaxRelations]float64
	relScan             [HyperMaxRelations]float64
	relPKCol            [HyperMaxRelations]uint32
	simpleAdj           [HyperMaxRelations]uint64
	graphAdj            [HyperMaxRelations]uint64
	edgeMaskByRel       [HyperMaxRelations]uint64
	useEdgeMasks        bool
	edges               []hyperNormEdge
	complexEdges        []int32
	fdPairs             []HyperFD
	relHasFD            uint64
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

func (sc *HyperDPhypScratch) growDP() {
	newCap := max(1024, len(sc.buckets)*2)
	nb := make([]hyperDPBucket, newCap)
	nmask := uint64(newCap - 1)
	for i := range sc.buckets {
		if sc.buckets[i].gen != sc.gen {
			continue
		}
		slot := joinKeyHash(sc.buckets[i].mask) & nmask
		for nb[slot].gen == sc.gen {
			slot = (slot + 1) & nmask
		}
		nb[slot] = sc.buckets[i]
	}
	sc.buckets = nb
	sc.mask = nmask
}

func (sc *HyperDPhypScratch) lookupBucket(subset uint64) (*hyperDPBucket, bool) {
	if sc.useDir {
		if b := &sc.direct[subset]; b.gen == sc.gen {
			return b, true
		}
		return nil, false
	}
	if len(sc.buckets) == 0 {
		return nil, false
	}
	slot := joinKeyHash(subset) & sc.mask
	for {
		b := &sc.buckets[slot]
		if b.gen != sc.gen {
			return nil, false
		}
		if b.mask == subset {
			return b, true
		}
		slot = (slot + 1) & sc.mask
	}
}

func (sc *HyperDPhypScratch) upsertBucket(subset uint64, planIdx int32, cost, rows, upper, width float64) {
	if sc.useDir {
		b := &sc.direct[subset]
		if b.gen != sc.gen {
			sc.used++
			sc.subsetsEval++
		} else if cost >= b.cost {
			return
		}
		*b = hyperDPBucket{mask: subset, gen: sc.gen, planIdx: planIdx, cost: cost, rows: rows, upper: upper, width: width}
		return
	}
	if (sc.used+1)*2 >= len(sc.buckets) {
		sc.growDP()
	}
	slot := joinKeyHash(subset) & sc.mask
	for {
		b := &sc.buckets[slot]
		if b.gen != sc.gen {
			sc.used++
			sc.subsetsEval++
			*b = hyperDPBucket{mask: subset, gen: sc.gen, planIdx: planIdx, cost: cost, rows: rows, upper: upper, width: width}
			return
		}
		if b.mask == subset {
			if cost < b.cost {
				*b = hyperDPBucket{mask: subset, gen: sc.gen, planIdx: planIdx, cost: cost, rows: rows, upper: upper, width: width}
			}
			return
		}
		slot = (slot + 1) & sc.mask
	}
}

// OptimizeHypergraph finds the optimal join order and physical strategy for g
// using exact Moerkotte-Neumann DPhyp enumeration over uint64 subset masks with
// FD/SafeBound cardinality upper-bound guards.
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
			Nodes: sc.nodes, Root: 0, TotalCost: sc.relScan[0],
			EstRows: sc.relRows[0], SafeUpperBound: sc.relRows[0],
			Topology: HyperTopoSingle, SubsetsEvaluated: sc.subsetsEval,
		}, nil
	}
	for i := sc.n - 1; i >= 0 && !sc.truncated; i-- {
		s := uint64(1) << uint(i)
		if b, ok := sc.lookupBucket(s); ok {
			sc.emitCsgWithBucket(s, *b)
		}
		sc.enumerateCsgRec(s, (s-1)|s)
	}
	rb, ok := sc.lookupBucket(sc.fullMask)
	if !ok {
		if !g.AllowCrossProduct {
			return HyperPlan{}, ErrHyperDisconnected
		}
		if err := sc.combineDisconnectedComponents(); err != nil {
			return HyperPlan{}, err
		}
		if rb, ok = sc.lookupBucket(sc.fullMask); !ok {
			return HyperPlan{}, ErrHyperDisconnected
		}
	}
	rootB := *rb
	topo := classifyHyperTopology(sc.fullMask, sc.graphAdj[:sc.n], sc.n)
	rootIdx, totalCost := rootB.planIdx, rootB.cost
	if !g.DisableAdaptive && sc.allInnerEqui && sc.n >= 3 {
		rootIdx, totalCost = sc.maybeSelectAdaptiveStrategy(rootIdx, rootB.mask, rootB.rows, rootB.upper, rootB.cost, topo)
	} else {
		sc.nodes[rootIdx].Topology = topo
	}
	return HyperPlan{
		Nodes: sc.nodes, Root: rootIdx, TotalCost: totalCost,
		EstRows: rootB.rows, SafeUpperBound: rootB.upper, Topology: topo,
		SubsetsEvaluated: sc.subsetsEval, PairsEvaluated: sc.pairsEval, Truncated: sc.truncated,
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
	sc.hashBuildFactor = defaultPos(g.HashBuildFactor, 1.8)
	sc.hashProbeFactor = defaultPos(g.HashProbeFactor, 1.0)
	sc.crossProductPenalty = defaultPos(g.CrossProductPenalty, 4.0)
	sc.yannakakisFactor = defaultPos(g.YannakakisFactor, 0.85)
	sc.wcojFactor = defaultPos(g.WCOJFactor, 1.15)
	sc.skewRiskWeight = g.SkewRiskWeight
	sc.allInnerEqui = true

	for i := range sc.n {
		r := g.Relations[i]
		rows := max(1.0, r.Rows)
		sc.relRows[i] = rows
		sc.relWidth[i] = max(1.0, r.Width)
		sc.relScan[i] = defaultPos(r.ScanCost, rows)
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
		sel = min(sel, 1.0)
		simple := bits.OnesCount64(lm) == 1 && bits.OnesCount64(rm) == 1
		ne := hyperNormEdge{
			leftMask: lm, rightMask: rm, kind: e.Kind, leftRel: e.LeftRel, rightRel: e.RightRel,
			leftCol: e.LeftCol, rightCol: e.RightCol, sel: sel, leftMaxD: e.LeftMaxDegree,
			rightMaxD: e.RightMaxDegree, origIdx: int32(idx), equi: e.EquiJoin, simple: simple,
		}
		eb := uint64(1) << uint(len(sc.edges))
		if simple {
			lBit, rBit := uint(bits.TrailingZeros64(lm)), uint(bits.TrailingZeros64(rm))
			ne.leftRel, ne.rightRel = uint8(lBit), uint8(rBit)
			sc.simpleAdj[lBit] |= rm
			sc.simpleAdj[rBit] |= lm
			sc.graphAdj[lBit] |= rm
			sc.graphAdj[rBit] |= lm
			if sc.useEdgeMasks {
				sc.edgeMaskByRel[lBit] |= eb
				sc.edgeMaskByRel[rBit] |= eb
			}
		} else {
			sc.complexEdges = append(sc.complexEdges, int32(len(sc.edges)))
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
	for i := range sc.n {
		mask := uint64(1) << uint(i)
		idx := int32(len(sc.nodes))
		sc.nodes = append(sc.nodes, HyperPlanNode{
			Mask: mask, Strategy: HyperStrategyScan, Topology: HyperTopoSingle,
			Left: -1, Right: -1, EdgeIdx: -1, RelIdx: int32(i),
			Rows: sc.relRows[i], SafeUpperBound: sc.relRows[i],
			Cost: sc.relScan[i], SubtreeCost: sc.relScan[i],
		})
		sc.upsertBucket(mask, idx, sc.relScan[i], sc.relRows[i], sc.relRows[i], sc.relWidth[i])
	}
}

func (sc *HyperDPhypScratch) neighborhood(s, x uint64) uint64 {
	var n uint64
	for rem := s; rem != 0; rem &= rem - 1 {
		n |= sc.simpleAdj[bits.TrailingZeros64(rem)]
	}
	excl := s | x
	for _, ei := range sc.complexEdges {
		e := &sc.edges[ei]
		if e.leftMask&s != 0 && e.rightMask&excl == 0 {
			n |= e.rightMask & -e.rightMask
		}
		if e.rightMask&s != 0 && e.leftMask&excl == 0 {
			n |= e.leftMask & -e.leftMask
		}
	}
	return n &^ excl
}

func (sc *HyperDPhypScratch) enumerateCsgRec(s1, x uint64) {
	if sc.truncated {
		return
	}
	n := sc.neighborhood(s1, x)
	if n == 0 {
		return
	}
	for sub := (0 - n) & n; sub != 0; sub = (sub - n) & n {
		if b, ok := sc.lookupBucket(s1 | sub); ok {
			sc.emitCsgWithBucket(s1|sub, *b)
			if sc.truncated {
				return
			}
		}
	}
	nextX := x | n
	for sub := (0 - n) & n; sub != 0; sub = (sub - n) & n {
		sc.enumerateCsgRec(s1|sub, nextX)
		if sc.truncated {
			return
		}
	}
}

func (sc *HyperDPhypScratch) tryEmitCmp(s1 uint64, b1 hyperDPBucket, c2 uint64) {
	if b2, ok := sc.lookupBucket(c2); ok && sc.hasConnectingEdge(s1, c2) {
		sc.emitCsgCmpWithBuckets(s1, b1, c2, *b2)
	}
}

func (sc *HyperDPhypScratch) emitCsgWithBucket(s1 uint64, b1 hyperDPBucket) {
	if sc.truncated {
		return
	}
	minBit := s1 & -s1
	x := s1 | (minBit - 1)
	n := sc.neighborhood(s1, x)
	if n == 0 {
		return
	}
	for rem := n; rem != 0; {
		s2 := uint64(1) << uint(63-bits.LeadingZeros64(rem))
		rem &^= s2
		if sc.pairsEval >= sc.maxPairs {
			sc.truncated = true
			return
		}
		sc.tryEmitCmp(s1, b1, s2)
		sc.enumerateCmpRecWithBucket(s1, b1, s2, x|(n&((s2<<1)-1)))
	}
}

func (sc *HyperDPhypScratch) enumerateCmpRecWithBucket(s1 uint64, b1 hyperDPBucket, s2, x uint64) {
	if sc.truncated {
		return
	}
	n := sc.neighborhood(s2, x)
	if n == 0 {
		return
	}
	for sub := (0 - n) & n; sub != 0; sub = (sub - n) & n {
		sc.tryEmitCmp(s1, b1, s2|sub)
		if sc.truncated {
			return
		}
	}
	nextX := x | n
	for sub := (0 - n) & n; sub != 0; sub = (sub - n) & n {
		sc.enumerateCmpRecWithBucket(s1, b1, s2|sub, nextX)
		if sc.truncated {
			return
		}
	}
}

func (sc *HyperDPhypScratch) edgeConnects(e *hyperNormEdge, s1, s2 uint64) (forward, reverse bool) {
	if e.simple {
		if (e.leftMask&s1 != 0) && (e.rightMask&s2 != 0) {
			return true, false
		}
		if e.kind.Symmetric() && (e.rightMask&s1 != 0) && (e.leftMask&s2 != 0) {
			return false, true
		}
		return false, false
	}
	if (e.leftMask&s1 == e.leftMask) && (e.rightMask&s2 == e.rightMask) {
		return true, false
	}
	if e.kind.Symmetric() && (e.rightMask&s1 == e.rightMask) && (e.leftMask&s2 == e.leftMask) {
		return false, true
	}
	return false, false
}

func (sc *HyperDPhypScratch) incidentEdgeMask(s uint64) uint64 {
	var m uint64
	for rem := s; rem != 0; rem &= rem - 1 {
		m |= sc.edgeMaskByRel[bits.TrailingZeros64(rem)]
	}
	return m
}

func (sc *HyperDPhypScratch) hasConnectingEdge(s1, s2 uint64) bool {
	if sc.useEdgeMasks && len(sc.complexEdges) == 0 {
		for rem := s1; rem != 0; rem &= rem - 1 {
			if sc.simpleAdj[bits.TrailingZeros64(rem)]&s2 != 0 {
				return true
			}
		}
		return false
	}
	if sc.useEdgeMasks {
		cand := sc.incidentEdgeMask(s1) & sc.incidentEdgeMask(s2)
		for rem := cand; rem != 0; rem &= rem - 1 {
			f, r := sc.edgeConnects(&sc.edges[bits.TrailingZeros64(rem)], s1, s2)
			if f || r {
				return true
			}
		}
		return false
	}
	for i := range sc.edges {
		f, r := sc.edgeConnects(&sc.edges[i], s1, s2)
		if f || r {
			return true
		}
	}
	return false
}

func (sc *HyperDPhypScratch) fdDetermines(sideMask uint64, targetRel uint8, targetCol uint32) bool {
	if targetRel < uint8(sc.n) {
		if pk := sc.relPKCol[targetRel]; pk != 0 && pk == targetCol {
			return true
		}
	}
	if sc.relHasFD&(uint64(1)<<uint(targetRel)) == 0 {
		return false
	}
	for i := range sc.fdPairs {
		fd := sc.fdPairs[i]
		if fd.DstRel == targetRel && fd.DstCol == targetCol && sideMask&(uint64(1)<<uint(fd.SrcRel)) != 0 {
			return true
		}
	}
	return false
}

func (sc *HyperDPhypScratch) tightenSideBound(upper *float64, sideMask uint64, otherUpper float64, dstRel uint8, dstCol uint32, maxDeg float64) {
	if sc.fdDetermines(sideMask, dstRel, dstCol) {
		*upper = min(*upper, otherUpper)
	} else if maxDeg > 0 {
		*upper = min(*upper, otherUpper*maxDeg)
	}
}

func (sc *HyperDPhypScratch) applyEdgeToPair(
	i int, s1, s2 uint64, b1, b2 hyperDPBucket,
	sel, upper *float64, repEdge *int32, hasSemiOrAnti *bool,
) {
	e := &sc.edges[i]
	fwd, rev := sc.edgeConnects(e, s1, s2)
	if !fwd && !rev {
		return
	}
	if *repEdge < 0 {
		*repEdge = e.origIdx
	}
	*sel *= e.sel
	if e.kind == HyperSemi || e.kind == HyperAnti {
		*hasSemiOrAnti = true
		if fwd {
			*upper = min(*upper, b1.upper)
		} else {
			*upper = min(*upper, b2.upper)
		}
		return
	}
	if !e.equi {
		return
	}
	lRel, lCol, lMax := e.leftRel, e.leftCol, e.leftMaxD
	rRel, rCol, rMax := e.rightRel, e.rightCol, e.rightMaxD
	if !fwd {
		lRel, lCol, lMax, rRel, rCol, rMax = rRel, rCol, rMax, lRel, lCol, lMax
	}
	sc.tightenSideBound(upper, s1, b1.upper, rRel, rCol, rMax)
	sc.tightenSideBound(upper, s2, b2.upper, lRel, lCol, lMax)
}

func (sc *HyperDPhypScratch) emitCsgCmpWithBuckets(s1 uint64, b1 hyperDPBucket, s2 uint64, b2 hyperDPBucket) {
	sc.pairsEval++
	if sc.pairsEval >= sc.maxPairs {
		sc.truncated = true
	}
	sel, upper := 1.0, b1.upper*b2.upper
	repEdge := int32(-1)
	hasSemiOrAnti := false
	if sc.useEdgeMasks {
		cand := sc.incidentEdgeMask(s1) & sc.incidentEdgeMask(s2)
		for rem := cand; rem != 0; rem &= rem - 1 {
			sc.applyEdgeToPair(bits.TrailingZeros64(rem), s1, s2, b1, b2, &sel, &upper, &repEdge, &hasSemiOrAnti)
		}
	} else {
		for i := range sc.edges {
			sc.applyEdgeToPair(i, s1, s2, b1, b2, &sel, &upper, &repEdge, &hasSemiOrAnti)
		}
	}
	upper = max(1.0, upper)
	estRows := b1.rows * b2.rows * sel
	if hasSemiOrAnti {
		estRows = b1.rows * sel
	}
	estRows = min(max(1.0, estRows), upper)

	leftIdx, rightIdx := b1.planIdx, b2.planIdx
	buildRows, probeRows := b2.rows, b1.rows
	if b1.rows < b2.rows && !hasSemiOrAnti {
		leftIdx, rightIdx = b2.planIdx, b1.planIdx
		buildRows, probeRows = b1.rows, b2.rows
	}
	opCost := sc.hashBuildFactor*buildRows + sc.hashProbeFactor*probeRows + 0.1*estRows
	if sc.skewRiskWeight > 0 && upper > estRows {
		opCost += sc.skewRiskWeight * math.Log2(upper/estRows) * estRows
	}
	totalCost := b1.cost + b2.cost + opCost
	unionMask := s1 | s2
	if existing, ok := sc.lookupBucket(unionMask); ok && existing.cost <= totalCost {
		return
	}
	nodeIdx := int32(len(sc.nodes))
	sc.nodes = append(sc.nodes, HyperPlanNode{
		Mask: unionMask, Strategy: HyperStrategyBinaryHashJoin, Topology: HyperTopoGeneral,
		Left: leftIdx, Right: rightIdx, EdgeIdx: repEdge, RelIdx: -1,
		Rows: estRows, SafeUpperBound: upper, Cost: opCost, SubtreeCost: totalCost,
	})
	sc.upsertBucket(unionMask, nodeIdx, totalCost, estRows, upper, b1.width+b2.width)
}

func (sc *HyperDPhypScratch) combineDisconnectedComponents() error {
	var comps [HyperMaxRelations]uint64
	nComps := 0
	for rem := sc.fullMask; rem != 0; {
		var comp uint64
		for queue := uint64(1) << uint(bits.TrailingZeros64(rem)); queue != 0; {
			u := bits.TrailingZeros64(queue)
			bit := uint64(1) << uint(u)
			queue &^= bit
			if comp&bit != 0 {
				continue
			}
			comp |= bit
			queue |= sc.graphAdj[u] &^ comp & rem
		}
		comps[nComps] = comp
		nComps++
		rem &^= comp
	}
	accMask := comps[0]
	for i := 1; i < nComps; i++ {
		cMask := comps[i]
		b1, ok1 := sc.lookupBucket(accMask)
		b2, ok2 := sc.lookupBucket(cMask)
		if !ok1 || !ok2 {
			return ErrHyperDisconnected
		}
		estRows := b1.rows * b2.rows
		opCost := sc.crossProductPenalty * estRows
		totalCost := b1.cost + b2.cost + opCost
		unionMask := accMask | cMask
		nodeIdx := int32(len(sc.nodes))
		sc.nodes = append(sc.nodes, HyperPlanNode{
			Mask: unionMask, Strategy: HyperStrategyBinaryHashJoin, Topology: HyperTopoGeneral,
			Left: b1.planIdx, Right: b2.planIdx, EdgeIdx: -1, RelIdx: -1,
			Rows: estRows, SafeUpperBound: b1.upper * b2.upper, Cost: opCost, SubtreeCost: totalCost,
		})
		sc.upsertBucket(unionMask, nodeIdx, totalCost, estRows, b1.upper*b2.upper, b1.width+b2.width)
		accMask = unionMask
	}
	return nil
}

func (sc *HyperDPhypScratch) maybeSelectAdaptiveStrategy(
	dpRoot int32, fullMask uint64, estRows, upper, dpCost float64, topo HyperTopology,
) (int32, float64) {
	var sumScan, sumRows float64
	for i := range sc.n {
		sumScan += sc.relScan[i]
		sumRows += sc.relRows[i]
	}
	sc.nodes[dpRoot].Topology = topo

	var strat HyperStrategy
	var opCost float64
	switch topo {
	case HyperTopoTriangle, HyperTopoClique, HyperTopoCycle, HyperTopoBowtie:
		opCost = sc.wcojFactor*sumRows + 0.1*estRows
		if sumScan+opCost < dpCost || upper <= sumRows {
			strat = HyperStrategyWCOJ
		}
	case HyperTopoStar, HyperTopoSnowflake:
		opCost = sc.yannakakisFactor*2.0*sumRows + 0.1*estRows
		if sumScan+opCost < dpCost {
			strat = HyperStrategyYannakakis
		}
	}
	if strat == HyperStrategyScan {
		return dpRoot, dpCost
	}
	total := sumScan + opCost
	idx := int32(len(sc.nodes))
	sc.nodes = append(sc.nodes, HyperPlanNode{
		Mask: fullMask, ChildrenMask: fullMask, Strategy: strat, Topology: topo,
		Left: dpRoot, Right: -1, EdgeIdx: -1, RelIdx: -1,
		Rows: estRows, SafeUpperBound: upper, Cost: opCost, SubtreeCost: total,
	})
	return idx, total
}

func classifyHyperTopology(mask uint64, adj []uint64, n int) HyperTopology {
	k := bits.OnesCount64(mask)
	if k <= 1 {
		return HyperTopoSingle
	}
	edgeTwice, minDeg, maxDeg := 0, k, 0
	deg1, deg2, deg3Plus := 0, 0, 0
	for i := range n {
		if mask&(uint64(1)<<uint(i)) == 0 {
			continue
		}
		d := bits.OnesCount64(adj[i] & mask)
		edgeTwice += d
		minDeg, maxDeg = min(minDeg, d), max(maxDeg, d)
		switch {
		case d == 1:
			deg1++
		case d == 2:
			deg2++
		case d >= 3:
			deg3Plus++
		}
	}
	edges := edgeTwice / 2
	switch {
	case k == 3 && edges == 3:
		return HyperTopoTriangle
	case k >= 4 && edges == k*(k-1)/2:
		return HyperTopoClique
	case k == 5 && edges == 6 && maxDeg == 4 && deg2 == 4:
		return HyperTopoBowtie
	case k >= 4 && minDeg == 2 && maxDeg == 2 && edges == k:
		return HyperTopoCycle
	case edges == k-1:
		if maxDeg == k-1 && deg1 == k-1 {
			return HyperTopoStar
		}
		if maxDeg <= 2 {
			return HyperTopoChain
		}
		if deg3Plus >= 1 && k >= 4 {
			return HyperTopoSnowflake
		}
	}
	return HyperTopoGeneral
}
