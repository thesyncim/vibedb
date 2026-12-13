package graph

import "github.com/thesyncim/vibedb/internal/vgraph"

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
	outBuf  []uint32
}

// Prepare pre-sizes scratch buffers for graphs up to nodeCount nodes.
func (s *TraverseScratch) Prepare(nodeCount uint32) {
	s.inner.Prepare(nodeCount)
	if cap(s.seedBuf) < 64 {
		s.seedBuf = make([]uint32, 0, 64)
	}
	if cap(s.outBuf) < int(nodeCount) {
		s.outBuf = make([]uint32, 0, int(nodeCount))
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

// SubtreeContains reports in O(1) time whether node lies inside ancestor's
// pre-order subtree on any View implementation.
func SubtreeContains(v View, ancestor, node NodeID) bool {
	if v == nil {
		return false
	}
	meta, ok := v.NodeMeta(ancestor)
	if !ok {
		return false
	}
	return ancestor <= node && node <= meta.Tree.SubtreeEnd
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
	scratch.seedBuf = scratch.seedBuf[:0]
	for _, s := range seeds {
		scratch.seedBuf = append(scratch.seedBuf, uint32(s))
	}
	scratch.resBuf = r.inner.PPRInto(
		scratch.seedBuf, toVGraphPPRConfig(cfg), &scratch.inner, scratch.resBuf[:0],
	)
	for _, sc := range scratch.resBuf {
		dst = append(dst, PPRScore{Node: NodeID(sc.Node), Score: sc.Score})
	}
	return dst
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
	scratch.seedBuf = scratch.seedBuf[:0]
	for _, s := range seeds {
		scratch.seedBuf = append(scratch.seedBuf, uint32(s))
	}
	scratch.outBuf = r.inner.TraverseTypedInto(
		scratch.seedBuf, maxHops, vgraph.Direction(dir),
		toVGraphEdgeFilter(filter), &scratch.inner, scratch.outBuf[:0],
	)
	for _, id := range scratch.outBuf {
		dst = append(dst, NodeID(id))
	}
	return dst
}

// ShortestPath computes the deterministic shortest path from src to dst on r.
// When weightFn is nil, unweighted BFS is used; otherwise weighted Dijkstra is used.
func (r *VGraphReader) ShortestPath(
	src, dst NodeID,
	dir Direction,
	filter EdgeFilter,
	weightFn func(Edge) uint64,
) ([]NodeID, uint64, bool) {
	if r == nil || r.inner == nil {
		return nil, 0, false
	}
	var vw func(vgraph.CSREdge) uint64
	if weightFn != nil {
		vw = func(e vgraph.CSREdge) uint64 { return weightFn(fromVGraphEdge(e)) }
	}
	raw, cost, ok := r.inner.ShortestPath(uint32(src), uint32(dst), vgraph.Direction(dir), toVGraphEdgeFilter(filter), vw)
	if !ok {
		return nil, 0, false
	}
	path := make([]NodeID, len(raw))
	for i, id := range raw {
		path[i] = NodeID(id)
	}
	return path, cost, true
}

// StronglyConnectedComponents computes Tarjan SCCs on r.
func (r *VGraphReader) StronglyConnectedComponents(filter EdgeFilter) [][]NodeID {
	if r == nil || r.inner == nil {
		return nil
	}
	raw := r.inner.StronglyConnectedComponents(toVGraphEdgeFilter(filter))
	return convertSCCs(raw)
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

func convertSCCs(raw [][]uint32) [][]NodeID {
	if len(raw) == 0 {
		return nil
	}
	out := make([][]NodeID, len(raw))
	for i, comp := range raw {
		c := make([]NodeID, len(comp))
		for j, id := range comp {
			c[j] = NodeID(id)
		}
		out[i] = c
	}
	return out
}
