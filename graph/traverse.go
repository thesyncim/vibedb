package graph

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// Direction selects adjacency traversal orientation.
type Direction uint8

const (
	// DirOut follows outgoing edges.
	DirOut Direction = Direction(vgraph.DirOut)
	// DirIn follows incoming edges.
	DirIn Direction = Direction(vgraph.DirIn)
	// DirBoth follows both outgoing and incoming edges.
	DirBoth Direction = Direction(vgraph.DirBoth)
)

// Fixed-point Personalized PageRank constants (Q34.30 integer mass).
const (
	PPRScale            uint64 = vgraph.PPRScale
	DefaultPPRAlpha     uint64 = vgraph.DefaultPPRAlpha
	DefaultPPREpsilon   uint64 = vgraph.DefaultPPREpsilon
	DefaultPPRMaxPushes int    = vgraph.DefaultPPRMaxPushes
)

// PPRConfig configures deterministic integer fixed-point Forward-Push PPR.
type PPRConfig struct {
	Alpha     uint64
	Epsilon   uint64
	MaxPushes int
	TopK      int
	Dir       Direction
	Filter    EdgeFilter
}

// PPRScore is one ranked Personalized PageRank result with Q34.30 fixed-point Score.
type PPRScore struct {
	Node  NodeID
	Score uint64
}

// PPRStats exposes fixed-point accounting from the most recent PPRInto call.
type PPRStats = vgraph.PPRStats

// IntersectScratch holds reusable zero-allocation scratch state for
// SubtreeUnionIntersectInto.
type IntersectScratch struct {
	remote     *graphPages
	Dir        Direction
	DirectOnly bool
	inner      vgraph.IntersectScratch
	outBuf     []uint32
}

// Prepare pre-sizes scratch buffers for graphs up to nodeCount nodes.
func (s *IntersectScratch) Prepare(nodeCount uint32) {
	s.inner.Prepare(nodeCount)
	if cap(s.outBuf) < 256 {
		s.outBuf = make([]uint32, 0, 256)
	}
}

// TraverseScratch holds reusable zero-allocation scratch state for
// TraverseTypedInto.
type TraverseScratch struct {
	inner   vgraph.TraverseScratch
	seedBuf []uint32
}

// Prepare pre-sizes scratch buffers for graphs up to nodeCount nodes.
func (s *TraverseScratch) Prepare(nodeCount uint32) {
	s.inner.Prepare(nodeCount)
	if cap(s.seedBuf) < 64 {
		s.seedBuf = make([]uint32, 0, 64)
	}
}

// PPRScratch holds reusable uint32 epoch-stamped scratch state for PPRInto.
type PPRScratch struct {
	inner   vgraph.PPRScratch
	seedBuf []uint32
	resBuf  []vgraph.PPRScore
}

// Prepare pre-sizes scratch buffers for graphs up to nodeCount nodes.
func (s *PPRScratch) Prepare(nodeCount uint32) {
	s.inner.Prepare(nodeCount)
	if cap(s.seedBuf) < 64 {
		s.seedBuf = make([]uint32, 0, 64)
	}
	if cap(s.resBuf) < 256 {
		s.resBuf = make([]vgraph.PPRScore, 0, 256)
	}
}

// LastStats returns the fixed-point accounting from the most recent PPRInto call.
func (s *PPRScratch) LastStats() PPRStats {
	if s == nil {
		return PPRStats{}
	}
	return s.inner.LastStats()
}

// Sentinel errors returned by multi-hop DFA walk and signed component queries.
var (
	ErrInvalidDFA         = vgraph.ErrInvalidDFA
	ErrInvalidSignedMasks = vgraph.ErrInvalidSignedMasks
	ErrScratchTooSmall    = vgraph.ErrScratchTooSmall
)

// MaxWalkStates is the maximum number of DFA states supported by TypedWalkInto.
const MaxWalkStates = vgraph.MaxWalkStates

// Default WalkLimits budgets and truncation bitmask flags for TypedWalkInto.
const (
	DefaultWalkMaxVisits         uint32 = vgraph.DefaultWalkMaxVisits
	DefaultWalkMaxFanoutPerState uint32 = vgraph.DefaultWalkMaxFanoutPerState

	WalkTruncatedNone      uint32 = vgraph.WalkTruncatedNone
	WalkTruncatedMaxVisits uint32 = vgraph.WalkTruncatedMaxVisits
	WalkTruncatedMaxFanout uint32 = vgraph.WalkTruncatedMaxFanout
	WalkTruncatedMaxHits   uint32 = vgraph.WalkTruncatedMaxHits
)

// HubVectorEntry is one precomputed PPR contribution (Node, WeightQ30) in a
// sealed hub-top-K table.
type HubVectorEntry struct {
	Node      NodeID
	WeightQ30 uint64
}

// HubVectorInput pairs a hub NodeID with its precomputed sparse top-K vector.
type HubVectorInput struct {
	Node    NodeID
	Entries []HubVectorEntry
}

// HubVectorTable is an immutable, zero-allocation sorted lookup table mapping
// high-degree hub NodeIDs to their precomputed sparse top-K PPR vectors.
type HubVectorTable struct {
	inner *vgraph.HubVectorTable
}

// NewHubVectorTable builds an immutable, sorted HubVectorTable from hubs.
func NewHubVectorTable(hubs []HubVectorInput) *HubVectorTable {
	if len(hubs) == 0 {
		return &HubVectorTable{inner: vgraph.NewHubVectorTable(nil)}
	}
	in := make([]vgraph.HubVectorInput, len(hubs))
	for i := range hubs {
		ents := make([]vgraph.HubVectorEntry, len(hubs[i].Entries))
		for j, e := range hubs[i].Entries {
			ents[j] = vgraph.HubVectorEntry{Node: uint32(e.Node), WeightQ30: e.WeightQ30}
		}
		in[i] = vgraph.HubVectorInput{Node: uint32(hubs[i].Node), Entries: ents}
	}
	return &HubVectorTable{inner: vgraph.NewHubVectorTable(in)}
}

// HubLookupFunc optionally supplies a precomputed sparse top-K PPR vector for
// a hub node. For strict zero-allocation hot paths, prefer HubVectorTable.
type HubLookupFunc func(node NodeID) ([]HubVectorEntry, bool)

// PushPPRConfig configures O(1/(alpha*epsilon)) sparse FIFO Forward-Push PPR
// with closed-form dangling absorption, optional per-edge-type weights, hub
// vector substitution, and bounded-degree hub protection.
type PushPPRConfig struct {
	Alpha        uint64
	Epsilon      uint64
	MaxPushes    int
	TopK         int
	Dir          Direction
	Filter       EdgeFilter
	TypeWeights  *[256]uint32
	HubTable     *HubVectorTable
	HubLookup    HubLookupFunc
	MaxHubDegree uint32
}

// PushPPRScratch holds reusable O(1/(alpha*epsilon)) sparse working memory for
// PushPPRInto. Reset clears only touched hash buckets (never O(N)), ensuring
// 0 B/op and 0 allocs/op after warmup independent of total node count N.
type PushPPRScratch struct {
	remote    *graphPages
	inner     vgraph.PushPPRScratch
	seedBuf   []uint32
	resBuf    []vgraph.PPRScore
	hubBuf    []vgraph.HubVectorEntry
	hubLookup HubLookupFunc
	hubBridge vgraph.HubLookupFunc
}

func (s *PushPPRScratch) lookupHubBridge(node uint32) ([]vgraph.HubVectorEntry, bool) {
	if s.hubLookup == nil {
		return nil, false
	}
	ents, ok := s.hubLookup(NodeID(node))
	if !ok {
		return nil, false
	}
	buf := s.hubBuf[:0]
	for _, e := range ents {
		buf = append(buf, vgraph.HubVectorEntry{Node: uint32(e.Node), WeightQ30: e.WeightQ30})
	}
	s.hubBuf = buf
	return buf, true
}

func (s *PushPPRScratch) clearHubLookup() {
	s.hubLookup = nil
}

// Prepare pre-sizes sparse scratch buffers for expectedTouched distinct nodes.
func (s *PushPPRScratch) Prepare(expectedTouched int) {
	s.inner.Prepare(expectedTouched)
	if cap(s.seedBuf) < 64 {
		s.seedBuf = make([]uint32, 0, 64)
	}
	if cap(s.resBuf) < 256 {
		s.resBuf = make([]vgraph.PPRScore, 0, 256)
	}
	if cap(s.hubBuf) < 64 {
		s.hubBuf = make([]vgraph.HubVectorEntry, 0, 64)
	}
	if s.hubBridge == nil {
		s.hubBridge = s.lookupHubBridge
	}
}

// LastStats returns the exact fixed-point accounting from the most recent
// PushPPRInto invocation using this scratch.
func (s *PushPPRScratch) LastStats() PPRStats {
	if s == nil {
		return PPRStats{}
	}
	return s.inner.LastStats()
}

// WalkLimits bounds total (node, state) visits and per-(node, state) edge fanout
// so high-degree hubs can never blow query latency budgets.
type WalkLimits struct {
	MaxVisits         uint32
	MaxFanoutPerState uint32
}

// SpanFilter optionally restricts traversed edges by ProvenanceSpan byte-range
// overlap within a document ordinal.
type SpanFilter struct {
	Active           bool
	MatchAnyDoc      bool
	AllowMissingSpan bool
	DocOrd           uint32
	StartByte        uint32
	EndByte          uint32
	RequiredFlags    uint32
}

// WalkTransition defines one directed state transition in a WalkDFA.
type WalkTransition struct {
	FromState         uint8
	ToState           uint8
	Dir               Direction
	MinConfidence     uint8
	EdgeTypeMask      uint64
	MatchAllTypes     bool
	CondMask          uint16
	CondEq            uint16
	FreezeDay         bool
	SkipDFASpanFilter bool
	SpanFilter        SpanFilter
}

// WalkDFA defines a generic bounded multi-hop DFA traversal over typed,
// conditionally and temporally annotated edges.
type WalkDFA struct {
	NumStates    uint8
	StartState   uint8
	AcceptMask   uint16
	MaxDepth     int
	MaxHits      int
	IncludeSeeds bool
	Limits       WalkLimits
	TypeClass    *[256]uint8
	SpanFilter   SpanFilter
	Transitions  []WalkTransition
}

// WalkHit records one accepted traversal hit emitted by TypedWalkInto.
type WalkHit struct {
	Node         NodeID
	Parent       NodeID
	Span         SpanID
	Depth        uint32
	EffectiveDay Day
	EdgeFromDay  Day
	EdgeCond     uint16
	EdgeType     EdgeType
	EdgeConf     uint8
	State        uint8
	Dir          Direction
}

// WalkScratch holds reusable sparse working memory for TypedWalkInto.
type WalkScratch struct {
	remote   *graphPages
	inner    vgraph.WalkScratch
	innerDFA vgraph.WalkDFA
	transBuf []vgraph.WalkTransition
	seedBuf  []uint32
	hitBuf   []vgraph.WalkHit
}

// Prepare pre-sizes sparse scratch buffers for walks expected to visit up to
// expectedVisited (node, state) pairs with zero heap allocations.
func (s *WalkScratch) Prepare(expectedVisited int) {
	s.inner.Prepare(expectedVisited)
	if cap(s.transBuf) < 32 {
		s.transBuf = make([]vgraph.WalkTransition, 0, 32)
	}
	if cap(s.seedBuf) < 64 {
		s.seedBuf = make([]uint32, 0, 64)
	}
	if cap(s.hitBuf) < max(64, expectedVisited) {
		s.hitBuf = make([]vgraph.WalkHit, 0, max(64, expectedVisited))
	}
}

// LastTruncated returns the truncation bitmask from the most recent
// TypedWalkInto call using this scratch.
func (s *WalkScratch) LastTruncated() uint32 {
	if s == nil {
		return WalkTruncatedNone
	}
	return s.inner.LastTruncated()
}

// LastVisits returns the (node, state) visit count from the most recent
// TypedWalkInto call using this scratch.
func (s *WalkScratch) LastVisits() uint32 {
	if s == nil {
		return 0
	}
	return s.inner.LastVisits()
}

// SignedNode records the deterministic positive-cluster assignment of one node
// under Davis clusterability decomposition.
type SignedNode struct {
	Node             NodeID
	CompID           uint32
	HasContradiction bool
}

// SignedComponent summarizes one maximal positive-connected (+)-cluster under
// Davis clusterability decomposition.
type SignedComponent struct {
	ID                 uint32
	RootNode           NodeID
	Size               uint32
	ContradictionCount uint32
	HasContradiction   bool
}

// SignedNegativeEdge records one negative (-) edge within the induced subgraph,
// classified as either an inter-cluster conflict (CompSrc != CompDst) or an
// intra-cluster internal contradiction (CompSrc == CompDst).
type SignedNegativeEdge struct {
	Src      NodeID
	Dst      NodeID
	Span     SpanID
	FromDay  Day
	CompSrc  uint32
	CompDst  uint32
	EdgeType EdgeType
}

// SignedResult holds the zero-allocation Davis clusterability decomposition
// returned by SignedComponentsInto. All slices are backed by the caller's
// SignedScratch and remain valid until the next SignedComponentsInto call
// reusing that scratch.
type SignedResult struct {
	Nodes                  []SignedNode
	Components             []SignedComponent
	Conflicts              []SignedNegativeEdge
	InternalContradictions []SignedNegativeEdge
	ContradictoryCount     uint32
}

// Clusterable reports whether the induced signed subgraph is Davis-clusterable
// (zero intra-cluster internal contradictions).
func (r SignedResult) Clusterable() bool {
	return len(r.InternalContradictions) == 0
}

// SignedScratch holds reusable sparse working memory for SignedComponentsInto.
// When FixedCapacity is true, exceeding any pre-sized node or negative-edge
// buffer capacity returns ErrScratchTooSmall instead of growing dynamically.
type SignedScratch struct {
	remote        *graphPages
	FixedCapacity bool

	// TypeClass optionally maps every uint8 EdgeType (0..255) to a class bit
	// index in [0, 63] tested against posEdgeMask and negEdgeMask. Values >= 64
	// exclude that edge type. When nil, masks test raw EdgeType values (0..63).
	TypeClass *[256]uint8

	inner             vgraph.SignedScratch
	nodeBuf           []uint32
	outNodes          []SignedNode
	outComps          []SignedComponent
	outConflicts      []SignedNegativeEdge
	outContradictions []SignedNegativeEdge
}

// Capacity returns the number of nodes s can currently process without growing.
func (s *SignedScratch) Capacity() int {
	if s == nil {
		return 0
	}
	return s.inner.Capacity()
}

// EdgeCapacity returns the number of negative edges s can currently buffer and
// classify without dynamically growing.
func (s *SignedScratch) EdgeCapacity() int {
	if s == nil {
		return 0
	}
	return min(s.inner.EdgeCapacity(), min(cap(s.outConflicts), cap(s.outContradictions)))
}

// PrepareWithEdgeCap pre-sizes all node buffers for at least nodesCap distinct
// nodes and all negative-edge / delta-edge buffers for at least negEdgesCap
// negative edges so SignedComponentsInto allocates 0 B/op and never hits
// ErrScratchTooSmall within those bounds when FixedCapacity is true.
func (s *SignedScratch) PrepareWithEdgeCap(nodesCap, negEdgesCap int) {
	s.inner.PrepareWithEdgeCap(nodesCap, negEdgesCap)
	if nodesCap < 64 {
		nodesCap = 64
	}
	if negEdgesCap < 64 {
		negEdgesCap = 64
	}
	if cap(s.nodeBuf) < nodesCap {
		s.nodeBuf = make([]uint32, 0, nodesCap)
	}
	if cap(s.outNodes) < nodesCap {
		s.outNodes = make([]SignedNode, 0, nodesCap)
	}
	if cap(s.outComps) < nodesCap {
		s.outComps = make([]SignedComponent, 0, nodesCap)
	}
	if cap(s.outConflicts) < negEdgesCap {
		s.outConflicts = make([]SignedNegativeEdge, 0, negEdgesCap)
	}
	if cap(s.outContradictions) < negEdgesCap {
		s.outContradictions = make([]SignedNegativeEdge, 0, negEdgesCap)
	}
}

// Grow pre-sizes all internal working buffers to hold at least n distinct nodes
// and at least max(64, n) negative edges without dynamic resizing during
// SignedComponentsInto.
func (s *SignedScratch) Grow(n int) {
	s.PrepareWithEdgeCap(n, n)
}

// Prepare pre-sizes sparse scratch buffers for expectedNodes distinct nodes.
// Equivalent to Grow.
func (s *SignedScratch) Prepare(expectedNodes int) {
	s.Grow(expectedNodes)
}

// ShortestPathScratch holds reusable epoch-stamped working memory for
// ShortestPathInto: per-node labels for both search directions, BFS queues,
// Dijkstra heaps, and a path buffer. Labels are epoch-stamped, so a query
// never clears per-node state. Heap and buffer capacity grows to the largest
// query's high-water mark and is reused, after which queries allocate 0 B/op.
// A non-nil weight callback is passed through a method value cached on the
// scratch, so weighted queries allocate no closure.
//
// A scratch is per-goroutine working memory: never share one between
// concurrent calls.
type ShortestPathScratch struct {
	inner        vgraph.ShortestPathScratch
	pathBuf      []uint32
	weight       func(Edge) uint64
	weightBridge func(vgraph.CSREdge) uint64
}

// Prepare pre-sizes the per-node arrays for graphs up to nodeCount nodes and
// caches the weight bridge; heaps, edge and path buffers then grow to the
// largest query's high-water mark and are reused (see Analyzer).
func (s *ShortestPathScratch) Prepare(nodeCount uint32) {
	s.inner.Prepare(nodeCount)
	if cap(s.pathBuf) < 64 {
		s.pathBuf = make([]uint32, 0, 64)
	}
	if s.weightBridge == nil {
		s.weightBridge = s.bridgeWeight
	}
}

func (s *ShortestPathScratch) bridgeWeight(e vgraph.CSREdge) uint64 {
	return s.weight(fromVGraphEdge(e))
}

// bindWeight returns the internal weight callback for weight (nil for unit
// steps), routing through the cached bridge method value.
func (s *ShortestPathScratch) bindWeight(weight func(Edge) uint64) func(vgraph.CSREdge) uint64 {
	s.weight = weight
	if weight == nil {
		return nil
	}
	if s.weightBridge == nil {
		s.weightBridge = s.bridgeWeight
	}
	return s.weightBridge
}

func (s *ShortestPathScratch) clearWeight() {
	s.weight = nil
}

// ComponentScratch holds reusable working memory for
// StronglyConnectedComponentsInto and WeaklyConnectedComponentsInto. Both
// algorithms visit every node, so each call re-initialises O(N) scratch state
// within its own O(N + E) bound.
//
// A scratch is per-goroutine working memory: never share one between
// concurrent calls.
type ComponentScratch struct {
	inner     vgraph.ComponentScratch
	memberBuf []uint32
}

// Prepare pre-sizes scratch buffers for graphs up to nodeCount nodes so the
// first call on such a graph already runs without allocating.
func (s *ComponentScratch) Prepare(nodeCount uint32) {
	s.inner.Prepare(nodeCount)
	if cap(s.memberBuf) < int(nodeCount) {
		s.memberBuf = make([]uint32, 0, int(nodeCount))
	}
}

// SubtreeUnionIntersectInto runs SubtreeUnionIntersectInto on r with zero allocations
// when scratch and dst are pre-sized or reused.
func (r *VGraphReader) SubtreeUnionIntersectInto(
	anchor, subtreeRoot NodeID,
	filter EdgeFilter,
	scratch *IntersectScratch,
	dst []NodeID,
) []NodeID {
	if r == nil || r.inner == nil {
		return dst
	}
	if scratch == nil {
		scratch = &IntersectScratch{}
	}
	scratch.inner.Dir = vgraph.Direction(scratch.Dir)
	scratch.inner.DirectOnly = scratch.DirectOnly
	scratch.outBuf = r.inner.SubtreeUnionIntersectInto(
		uint32(anchor), uint32(subtreeRoot),
		toVGraphEdgeFilter(filter), &scratch.inner, scratch.outBuf[:0],
	)
	for _, id := range scratch.outBuf {
		dst = append(dst, NodeID(id))
	}
	return dst
}

// PPRInto runs deterministic fixed-point Forward-Push PPR on r with zero
// allocations when scratch and dst are pre-sized or reused.
func (r *VGraphReader) PPRInto(
	seeds []NodeID,
	cfg PPRConfig,
	scratch *PPRScratch,
	dst []PPRScore,
) []PPRScore {
	if r == nil || r.inner == nil || len(seeds) == 0 {
		if scratch != nil {
			scratch.inner.ResetStats()
		}
		return dst
	}
	if scratch == nil {
		scratch = &PPRScratch{}
	}
	scratch.seedBuf = copyNodeIDsToUint32(scratch.seedBuf, seeds)
	scratch.resBuf = r.inner.PPRInto(
		scratch.seedBuf, toVGraphPPRConfig(cfg), &scratch.inner, scratch.resBuf[:0],
	)
	return appendVGraphPPRScores(dst, scratch.resBuf)
}

// PushPPRInto runs O(1/(alpha*epsilon)) sparse FIFO Forward-Push PPR on r with
// zero allocations when scratch and dst are pre-sized or reused.
func (r *VGraphReader) PushPPRInto(
	seeds []NodeID,
	cfg PushPPRConfig,
	scratch *PushPPRScratch,
	dst []PPRScore,
) []PPRScore {
	if r == nil || r.inner == nil || len(seeds) == 0 {
		if scratch != nil {
			scratch.inner.ResetStats()
		}
		return dst
	}
	if scratch == nil {
		scratch = &PushPPRScratch{}
	}
	scratch.seedBuf = copyNodeIDsToUint32(scratch.seedBuf, seeds)
	if cfg.HubLookup != nil {
		defer scratch.clearHubLookup()
	}
	scratch.resBuf = r.inner.PushPPRInto(
		scratch.seedBuf, toVGraphPushPPRConfig(cfg, scratch), &scratch.inner, scratch.resBuf[:0],
	)
	return appendVGraphPPRScores(dst, scratch.resBuf)
}

// TypedWalkInto executes a bounded multi-hop DFA traversal on r with zero
// allocations when scratch and out are pre-sized or reused, returning
// (out, truncatedFlags, err).
func (r *VGraphReader) TypedWalkInto(
	dfa *WalkDFA,
	seeds []NodeID,
	asOf Day,
	scratch *WalkScratch,
	out []WalkHit,
) ([]WalkHit, uint32, error) {
	if r == nil || r.inner == nil {
		if scratch != nil {
			scratch.inner.ResetStats()
		}
		return out, WalkTruncatedNone, vgraph.ErrClosed
	}
	if dfa == nil {
		if scratch != nil {
			scratch.inner.ResetStats()
		}
		return out, WalkTruncatedNone, ErrInvalidDFA
	}
	if scratch == nil {
		scratch = &WalkScratch{}
	}
	populateVGraphWalkDFA(dfa, scratch)
	scratch.seedBuf = copyNodeIDsToUint32(scratch.seedBuf, seeds)
	var trunc uint32
	var err error
	scratch.hitBuf, trunc, err = r.inner.TypedWalkInto(
		&scratch.innerDFA, scratch.seedBuf, int32(asOf), &scratch.inner, scratch.hitBuf[:0],
	)
	if err != nil {
		return out, trunc, err
	}
	return appendVGraphWalkHits(out, scratch.hitBuf), trunc, nil
}

// SignedComponentsInto runs Davis clusterability decomposition over the induced
// subgraph on nodes in r with zero allocations when scratch is pre-sized or reused.
func (r *VGraphReader) SignedComponentsInto(
	nodes []NodeID,
	posEdgeMask, negEdgeMask uint64,
	asOf Day,
	scratch *SignedScratch,
) (SignedResult, error) {
	if r == nil || r.inner == nil {
		return SignedResult{}, vgraph.ErrClosed
	}
	if scratch == nil {
		scratch = &SignedScratch{}
	}
	scratch.inner.FixedCapacity = scratch.FixedCapacity
	scratch.inner.TypeClass = scratch.TypeClass
	if scratch.FixedCapacity && (len(nodes) > scratch.Capacity() || cap(scratch.nodeBuf) < len(nodes)) {
		return SignedResult{}, ErrScratchTooSmall
	}
	scratch.nodeBuf = copyNodeIDsToUint32(scratch.nodeBuf, nodes)
	raw, err := r.inner.SignedComponentsInto(
		scratch.nodeBuf, posEdgeMask, negEdgeMask, int32(asOf), &scratch.inner,
	)
	if err != nil {
		return SignedResult{}, err
	}
	return copySignedResultIntoScratch(raw, scratch)
}

// TraverseTypedInto performs bounded-hop deterministic BFS on r with zero
// allocations when scratch and dst are pre-sized or reused.
func (r *VGraphReader) TraverseTypedInto(
	seeds []NodeID,
	maxHops int,
	dir Direction,
	filter EdgeFilter,
	scratch *TraverseScratch,
	dst []NodeID,
) []NodeID {
	if r == nil || r.inner == nil || len(seeds) == 0 {
		return dst
	}
	if scratch == nil {
		scratch = &TraverseScratch{}
	}
	scratch.seedBuf = copyNodeIDsToUint32(scratch.seedBuf, seeds)
	if !r.inner.Pin() {
		return dst
	}
	defer r.inner.Unpin()
	return vgraph.TraversePinnedInto(r.inner, nil, scratch.seedBuf, maxHops, vgraph.Direction(dir), toVGraphEdgeFilter(filter), &scratch.inner, dst)
}

// ShortestPathInto appends a deterministic minimum-cost path from src to dst
// on r; see Analyzer.ShortestPathInto for the cost model and tie-break rule.
// Once scratch has reached the high-water mark of the queries it serves and
// path has spare capacity, it allocates 0 B/op, including when weight is
// non-nil.
func (r *VGraphReader) ShortestPathInto(
	src, dst NodeID,
	dir Direction,
	filter EdgeFilter,
	weight func(Edge) uint64,
	scratch *ShortestPathScratch,
	path []NodeID,
) ([]NodeID, uint64, bool) {
	if r == nil || r.inner == nil {
		return path, 0, false
	}
	if scratch == nil {
		scratch = &ShortestPathScratch{}
	}
	wf := scratch.bindWeight(weight)
	if weight != nil {
		defer scratch.clearWeight()
	}
	var cost uint64
	var ok bool
	scratch.pathBuf, cost, ok = r.inner.ShortestPathInto(
		uint32(src), uint32(dst), vgraph.Direction(dir), toVGraphEdgeFilter(filter), wf, &scratch.inner, scratch.pathBuf[:0],
	)
	if !ok {
		return path, 0, false
	}
	return appendNodeIDs(path, scratch.pathBuf), cost, true
}

// StronglyConnectedComponentsInto partitions r's nodes into strongly connected
// components; see Analyzer.StronglyConnectedComponentsInto for the output
// shape and ordering. Edges are filtered inline. With a prepared or reused
// scratch and output slices with spare capacity it allocates 0 B/op.
func (r *VGraphReader) StronglyConnectedComponentsInto(
	filter EdgeFilter,
	scratch *ComponentScratch,
	members []NodeID,
	offsets []uint32,
) ([]NodeID, []uint32) {
	if r == nil || r.inner == nil {
		return members, append(offsets, 0)
	}
	if scratch == nil {
		scratch = &ComponentScratch{}
	}
	scratch.memberBuf, offsets = r.inner.StronglyConnectedComponentsInto(
		toVGraphEdgeFilter(filter), &scratch.inner, scratch.memberBuf[:0], offsets,
	)
	return appendNodeIDs(members, scratch.memberBuf), offsets
}

// WeaklyConnectedComponentsInto partitions r's nodes into weakly connected
// components; see Analyzer.WeaklyConnectedComponentsInto. With a prepared or
// reused scratch and output slices with spare capacity it allocates 0 B/op.
func (r *VGraphReader) WeaklyConnectedComponentsInto(
	filter EdgeFilter,
	scratch *ComponentScratch,
	members []NodeID,
	offsets []uint32,
) ([]NodeID, []uint32) {
	if r == nil || r.inner == nil {
		return members, append(offsets, 0)
	}
	if scratch == nil {
		scratch = &ComponentScratch{}
	}
	scratch.memberBuf, offsets = r.inner.WeaklyConnectedComponentsInto(
		toVGraphEdgeFilter(filter), &scratch.inner, scratch.memberBuf[:0], offsets,
	)
	return appendNodeIDs(members, scratch.memberBuf), offsets
}

func appendNodeIDs(dst []NodeID, ids []uint32) []NodeID {
	n := len(ids)
	if n == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-start < n {
		dst = slices.Grow(dst, n)
	}
	dst = dst[:start+n]
	out := dst[start:]
	for i, id := range ids {
		out[i] = NodeID(id)
	}
	return dst
}

func copyNodeIDsToUint32(dst []uint32, ids []NodeID) []uint32 {
	dst = dst[:0]
	for _, id := range ids {
		dst = append(dst, uint32(id))
	}
	return dst
}

func appendVGraphPPRScores(dst []PPRScore, src []vgraph.PPRScore) []PPRScore {
	for _, sc := range src {
		dst = append(dst, PPRScore{Node: NodeID(sc.Node), Score: sc.Score})
	}
	return dst
}

func appendVGraphWalkHits(dst []WalkHit, src []vgraph.WalkHit) []WalkHit {
	for i := range src {
		dst = append(dst, fromVGraphWalkHit(src[i]))
	}
	return dst
}

func toVGraphPPRConfig(cfg PPRConfig) vgraph.PPRConfig {
	return vgraph.PPRConfig{
		Alpha:     cfg.Alpha,
		Epsilon:   cfg.Epsilon,
		MaxPushes: cfg.MaxPushes,
		TopK:      cfg.TopK,
		Dir:       vgraph.Direction(cfg.Dir),
		Filter:    toVGraphEdgeFilter(cfg.Filter),
	}
}

func toVGraphPushPPRConfig(cfg PushPPRConfig, scratch *PushPPRScratch) vgraph.PushPPRConfig {
	var ht *vgraph.HubVectorTable
	if cfg.HubTable != nil {
		ht = cfg.HubTable.inner
	}
	var hl vgraph.HubLookupFunc
	if cfg.HubLookup != nil {
		scratch.hubLookup = cfg.HubLookup
		if scratch.hubBridge == nil {
			scratch.hubBridge = scratch.lookupHubBridge
		}
		hl = scratch.hubBridge
	} else {
		scratch.hubLookup = nil
	}
	return vgraph.PushPPRConfig{
		Alpha:        cfg.Alpha,
		Epsilon:      cfg.Epsilon,
		MaxPushes:    cfg.MaxPushes,
		TopK:         cfg.TopK,
		Dir:          vgraph.Direction(cfg.Dir),
		Filter:       toVGraphEdgeFilter(cfg.Filter),
		TypeWeights:  cfg.TypeWeights,
		HubTable:     ht,
		HubLookup:    hl,
		MaxHubDegree: cfg.MaxHubDegree,
	}
}

func toVGraphSpanFilter(sf SpanFilter) vgraph.SpanFilter {
	return vgraph.SpanFilter{
		Active:           sf.Active,
		MatchAnyDoc:      sf.MatchAnyDoc,
		AllowMissingSpan: sf.AllowMissingSpan,
		DocOrd:           sf.DocOrd,
		StartByte:        sf.StartByte,
		EndByte:          sf.EndByte,
		RequiredFlags:    sf.RequiredFlags,
	}
}

func populateVGraphWalkDFA(dfa *WalkDFA, scratch *WalkScratch) {
	tb := scratch.transBuf[:0]
	for i := range dfa.Transitions {
		tr := dfa.Transitions[i]
		tb = append(tb, vgraph.WalkTransition{
			FromState:         tr.FromState,
			ToState:           tr.ToState,
			Dir:               vgraph.Direction(tr.Dir),
			MinConfidence:     tr.MinConfidence,
			EdgeTypeMask:      tr.EdgeTypeMask,
			MatchAllTypes:     tr.MatchAllTypes,
			CondMask:          tr.CondMask,
			CondEq:            tr.CondEq,
			FreezeDay:         tr.FreezeDay,
			SkipDFASpanFilter: tr.SkipDFASpanFilter,
			SpanFilter:        toVGraphSpanFilter(tr.SpanFilter),
		})
	}
	scratch.transBuf = tb
	scratch.innerDFA = vgraph.WalkDFA{
		NumStates:    dfa.NumStates,
		StartState:   dfa.StartState,
		AcceptMask:   dfa.AcceptMask,
		MaxDepth:     dfa.MaxDepth,
		MaxHits:      dfa.MaxHits,
		IncludeSeeds: dfa.IncludeSeeds,
		Limits: vgraph.WalkLimits{
			MaxVisits:         dfa.Limits.MaxVisits,
			MaxFanoutPerState: dfa.Limits.MaxFanoutPerState,
		},
		TypeClass:   dfa.TypeClass,
		SpanFilter:  toVGraphSpanFilter(dfa.SpanFilter),
		Transitions: tb,
	}
}

func fromVGraphWalkHit(h vgraph.WalkHit) WalkHit {
	return WalkHit{
		Node:         NodeID(h.Node),
		Parent:       NodeID(h.Parent),
		Span:         SpanID(h.Span),
		Depth:        h.Depth,
		EffectiveDay: Day(h.EffectiveDay),
		EdgeFromDay:  Day(h.EdgeFromDay),
		EdgeCond:     h.EdgeCond,
		EdgeType:     EdgeType(h.EdgeType),
		EdgeConf:     h.EdgeConf,
		State:        h.State,
		Dir:          Direction(h.Dir),
	}
}

func copySignedResultIntoScratch(raw vgraph.SignedResult, scratch *SignedScratch) (SignedResult, error) {
	if scratch.FixedCapacity {
		if len(raw.Nodes) > cap(scratch.outNodes) ||
			len(raw.Components) > cap(scratch.outComps) ||
			len(raw.Conflicts) > cap(scratch.outConflicts) ||
			len(raw.InternalContradictions) > cap(scratch.outContradictions) {
			return SignedResult{}, ErrScratchTooSmall
		}
	}
	outNodes := scratch.outNodes[:0]
	for i := range raw.Nodes {
		rn := raw.Nodes[i]
		outNodes = append(outNodes, SignedNode{
			Node:             NodeID(rn.Node),
			CompID:           rn.CompID,
			HasContradiction: rn.HasContradiction,
		})
	}
	scratch.outNodes = outNodes

	outComps := scratch.outComps[:0]
	for i := range raw.Components {
		rc := raw.Components[i]
		outComps = append(outComps, SignedComponent{
			ID:                 rc.ID,
			RootNode:           NodeID(rc.RootNode),
			Size:               rc.Size,
			ContradictionCount: rc.ContradictionCount,
			HasContradiction:   rc.HasContradiction,
		})
	}
	scratch.outComps = outComps

	outConflicts := scratch.outConflicts[:0]
	for i := range raw.Conflicts {
		rf := raw.Conflicts[i]
		outConflicts = append(outConflicts, SignedNegativeEdge{
			Src:      NodeID(rf.Src),
			Dst:      NodeID(rf.Dst),
			Span:     SpanID(rf.Span),
			FromDay:  Day(rf.FromDay),
			CompSrc:  rf.CompSrc,
			CompDst:  rf.CompDst,
			EdgeType: EdgeType(rf.EdgeType),
		})
	}
	scratch.outConflicts = outConflicts

	outContradictions := scratch.outContradictions[:0]
	for i := range raw.InternalContradictions {
		rf := raw.InternalContradictions[i]
		outContradictions = append(outContradictions, SignedNegativeEdge{
			Src:      NodeID(rf.Src),
			Dst:      NodeID(rf.Dst),
			Span:     SpanID(rf.Span),
			FromDay:  Day(rf.FromDay),
			CompSrc:  rf.CompSrc,
			CompDst:  rf.CompDst,
			EdgeType: EdgeType(rf.EdgeType),
		})
	}
	scratch.outContradictions = outContradictions

	return SignedResult{
		Nodes:                  outNodes[:len(outNodes):len(outNodes)],
		Components:             outComps[:len(outComps):len(outComps)],
		Conflicts:              outConflicts[:len(outConflicts):len(outConflicts)],
		InternalContradictions: outContradictions[:len(outContradictions):len(outContradictions)],
		ContradictoryCount:     raw.ContradictoryCount,
	}, nil
}
