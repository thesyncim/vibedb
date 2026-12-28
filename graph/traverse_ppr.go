package graph

import "github.com/thesyncim/vibedb/internal/vgraph"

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

func runPPR[R interface {
	PPRInto([]uint32, vgraph.PPRConfig, *vgraph.PPRScratch, []vgraph.PPRScore) []vgraph.PPRScore
}](valid bool, inner R, seeds []NodeID, cfg PPRConfig, scratch *PPRScratch, dst []PPRScore) []PPRScore {
	if !valid || len(seeds) == 0 {
		if scratch != nil {
			scratch.inner.ResetStats()
		}
		return dst
	}
	if scratch == nil {
		scratch = &PPRScratch{}
	}
	scratch.seedBuf = copyNodeIDsToUint32(scratch.seedBuf, seeds)
	scratch.resBuf = inner.PPRInto(scratch.seedBuf, toVGraphPPRConfig(cfg), &scratch.inner, scratch.resBuf[:0])
	return appendVGraphPPRScores(dst, scratch.resBuf)
}

func runPushPPR[R interface {
	PushPPRInto([]uint32, vgraph.PushPPRConfig, *vgraph.PushPPRScratch, []vgraph.PPRScore) []vgraph.PPRScore
}](valid bool, inner R, seeds []NodeID, cfg PushPPRConfig, scratch *PushPPRScratch, dst []PPRScore) []PPRScore {
	if !valid || len(seeds) == 0 {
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
	scratch.resBuf = inner.PushPPRInto(scratch.seedBuf, scratch.config(cfg), &scratch.inner, scratch.resBuf[:0])
	return appendVGraphPPRScores(dst, scratch.resBuf)
}

// PPRInto runs deterministic fixed-point Forward-Push PPR on r with zero
// allocations when scratch and dst are pre-sized or reused.
func (r *VGraphReader) PPRInto(seeds []NodeID, cfg PPRConfig, scratch *PPRScratch, dst []PPRScore) []PPRScore {
	if r == nil || r.inner == nil {
		return runPPR[*vgraph.Reader](false, nil, seeds, cfg, scratch, dst)
	}
	return runPPR(true, r.inner, seeds, cfg, scratch, dst)
}

// PushPPRInto runs O(1/(alpha*epsilon)) sparse FIFO Forward-Push PPR on r with
// zero allocations when scratch and dst are pre-sized or reused.
func (r *VGraphReader) PushPPRInto(seeds []NodeID, cfg PushPPRConfig, scratch *PushPPRScratch, dst []PPRScore) []PPRScore {
	if r == nil || r.inner == nil {
		return runPushPPR[*vgraph.Reader](false, nil, seeds, cfg, scratch, dst)
	}
	return runPushPPR(true, r.inner, seeds, cfg, scratch, dst)
}

func appendVGraphPPRScores(dst []PPRScore, src []vgraph.PPRScore) []PPRScore {
	for _, sc := range src {
		dst = append(dst, PPRScore{Node: NodeID(sc.Node), Score: sc.Score})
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

func (scratch *PushPPRScratch) config(cfg PushPPRConfig) vgraph.PushPPRConfig {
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
