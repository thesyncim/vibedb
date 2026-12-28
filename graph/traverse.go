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

// Sentinel errors returned by multi-hop DFA walk and signed component queries.
var (
	ErrInvalidDFA         = vgraph.ErrInvalidDFA
	ErrInvalidSignedMasks = vgraph.ErrInvalidSignedMasks
	ErrScratchTooSmall    = vgraph.ErrScratchTooSmall
)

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

func runSubtreeUnionIntersect[R interface {
	SubtreeUnionIntersectInto(uint32, uint32, vgraph.EdgeFilter, *vgraph.IntersectScratch, []uint32) []uint32
}](inner R, anchor, subtreeRoot NodeID, filter EdgeFilter, scratch *IntersectScratch, dst []NodeID) []NodeID {
	if scratch == nil {
		scratch = &IntersectScratch{}
	}
	scratch.inner.Dir = vgraph.Direction(scratch.Dir)
	scratch.inner.DirectOnly = scratch.DirectOnly
	scratch.outBuf = inner.SubtreeUnionIntersectInto(
		uint32(anchor), uint32(subtreeRoot),
		toVGraphEdgeFilter(filter), &scratch.inner, scratch.outBuf[:0],
	)
	return appendNodeIDs(dst, scratch.outBuf)
}

func runShortestPath[R interface {
	ShortestPathInto(uint32, uint32, vgraph.Direction, vgraph.EdgeFilter, func(vgraph.CSREdge) uint64, *vgraph.ShortestPathScratch, []uint32) ([]uint32, uint64, bool)
}](inner R, src, dst NodeID, dir Direction, filter EdgeFilter, weight func(Edge) uint64, scratch *ShortestPathScratch, path []NodeID) ([]NodeID, uint64, bool) {
	if scratch == nil {
		scratch = &ShortestPathScratch{}
	}
	wf := scratch.bindWeight(weight)
	if weight != nil {
		defer scratch.clearWeight()
	}
	var cost uint64
	var ok bool
	scratch.pathBuf, cost, ok = inner.ShortestPathInto(
		uint32(src), uint32(dst), vgraph.Direction(dir), toVGraphEdgeFilter(filter), wf, &scratch.inner, scratch.pathBuf[:0],
	)
	if !ok {
		return path, 0, false
	}
	return appendNodeIDs(path, scratch.pathBuf), cost, true
}

func runComponents[R interface {
	StronglyConnectedComponentsInto(vgraph.EdgeFilter, *vgraph.ComponentScratch, []uint32, []uint32) ([]uint32, []uint32)
	WeaklyConnectedComponentsInto(vgraph.EdgeFilter, *vgraph.ComponentScratch, []uint32, []uint32) ([]uint32, []uint32)
}](inner R, strong bool, filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	if scratch == nil {
		scratch = &ComponentScratch{}
	}
	if strong {
		scratch.memberBuf, offsets = inner.StronglyConnectedComponentsInto(
			toVGraphEdgeFilter(filter), &scratch.inner, scratch.memberBuf[:0], offsets,
		)
	} else {
		scratch.memberBuf, offsets = inner.WeaklyConnectedComponentsInto(
			toVGraphEdgeFilter(filter), &scratch.inner, scratch.memberBuf[:0], offsets,
		)
	}
	return appendNodeIDs(members, scratch.memberBuf), offsets
}

// SubtreeUnionIntersectInto runs SubtreeUnionIntersectInto on r with zero allocations
// when scratch and dst are pre-sized or reused.
func (r *VGraphReader) SubtreeUnionIntersectInto(anchor, subtreeRoot NodeID, filter EdgeFilter, scratch *IntersectScratch, dst []NodeID) []NodeID {
	if r == nil || r.inner == nil {
		return dst
	}
	return runSubtreeUnionIntersect(r.inner, anchor, subtreeRoot, filter, scratch, dst)
}

// TraverseTypedInto performs bounded-hop deterministic BFS on r with zero
// allocations when scratch and dst are pre-sized or reused.
func (r *VGraphReader) TraverseTypedInto(seeds []NodeID, maxHops int, dir Direction, filter EdgeFilter, scratch *TraverseScratch, dst []NodeID) []NodeID {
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
// on r; see Analyzer.ShortestPathInto.
func (r *VGraphReader) ShortestPathInto(src, dst NodeID, dir Direction, filter EdgeFilter, weight func(Edge) uint64, scratch *ShortestPathScratch, path []NodeID) ([]NodeID, uint64, bool) {
	if r == nil || r.inner == nil {
		return path, 0, false
	}
	return runShortestPath(r.inner, src, dst, dir, filter, weight, scratch, path)
}

// StronglyConnectedComponentsInto partitions r's nodes into strongly connected
// components; see Analyzer.StronglyConnectedComponentsInto.
func (r *VGraphReader) StronglyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	if r == nil || r.inner == nil {
		return members, append(offsets, 0)
	}
	return runComponents(r.inner, true, filter, scratch, members, offsets)
}

// WeaklyConnectedComponentsInto partitions r's nodes into weakly connected
// components; see Analyzer.WeaklyConnectedComponentsInto.
func (r *VGraphReader) WeaklyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	if r == nil || r.inner == nil {
		return members, append(offsets, 0)
	}
	return runComponents(r.inner, false, filter, scratch, members, offsets)
}

func appendNodeIDs(dst []NodeID, ids []uint32) []NodeID {
	start := len(dst)
	dst = slices.Grow(dst, len(ids))[:start+len(ids)]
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
