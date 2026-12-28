package graph

import (
	"context"
	"fmt"
	"sync"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// Analyzer is a View that also runs the package's graph algorithms. Every View
// implementation in this package (VGraphReader, DeltaOverlay, MemoryReader,
// Handle, EmptyReader) is an Analyzer, and Reader embeds it, so algorithms are
// reachable from any graph a corpus.Snapshot pins without type assertions.
//
// Adjacency order. ShortestPathInto, WeaklyConnectedComponentsInto, and
// SubtreeContains depend only on the logical graph. The other algorithms visit
// edges in each implementation's adjacency order, so their output (visit
// order, tie order, component order) can depend on it. Outgoing edges keep
// insertion order everywhere (on a DeltaOverlay: live base edges, then added
// edges in add order). Incoming edges are in sealed canonical order (source
// NodeID ascending, then outgoing position) on VGraphReader and MemoryReader,
// but on a DeltaOverlay they are live base in-edges followed by added in-edges
// in add order, which matches the canonical order of the compacted graph only
// when every added edge into a base node comes from a source at or after that
// node's last live base source and edges are added in source order. With equal
// adjacency order, every implementation returns identical results.
//
// Every method is safe for concurrent use by multiple goroutines provided each
// goroutine passes its own scratch: scratch values are per-goroutine working
// memory and must never be shared by concurrent calls. On VGraphReader and
// DeltaOverlay the Into methods allocate 0 B/op once the scratch and the
// output slices have reached the high-water mark of the queries they serve
// (Prepare pre-sizes the per-node arrays; queue, heap, and output capacity
// grows to the largest query seen and is then reused). A MemoryReader
// additionally allocates once, on its first algorithm call, to seal its
// contents (see MemoryReader).
//
// Analyzer is sealed to this package like View.
type Analyzer interface {
	View

	// SubtreeContains reports whether node lies inside ancestor's pre-order
	// subtree, including overlay-added nodes attached under it. O(1) on sealed
	// graphs; O(attachment depth) for overlay-added nodes.
	SubtreeContains(ancestor, node NodeID) bool

	// SubtreeUnionIntersectInto appends, in ascending order, every node
	// adjacent to anchor (along scratch.Dir, DirBoth when zero) via an edge
	// matching filter that either lies in subtreeRoot's subtree or has a
	// matching outgoing edge into it (direct neighbours only when
	// scratch.DirectOnly).
	SubtreeUnionIntersectInto(anchor, subtreeRoot NodeID, filter EdgeFilter, scratch *IntersectScratch, dst []NodeID) []NodeID

	// TraverseTypedInto appends the nodes reached by a breadth-first walk of
	// at most maxHops hops from seeds along dir over edges matching filter, in
	// BFS order (seeds first), each node once.
	TraverseTypedInto(seeds []NodeID, maxHops int, dir Direction, filter EdgeFilter, scratch *TraverseScratch, dst []NodeID) []NodeID

	// PageRank computes global scores in node ID order. Scores borrow scratch
	// until its next use or the backing workspace closes.
	PageRank(context.Context, PageRankConfig, *AnalysisScratch) ([]float64, PageRankStats, error)

	// PPRInto appends the top-K nodes by deterministic fixed-point
	// forward-push Personalized PageRank from seeds.
	PPRInto(seeds []NodeID, cfg PPRConfig, scratch *PPRScratch, dst []PPRScore) []PPRScore

	// PushPPRInto appends the top-K nodes by sparse FIFO forward-push PPR whose
	// working memory is O(1/(alpha*epsilon)) independent of graph size.
	PushPPRInto(seeds []NodeID, cfg PushPPRConfig, scratch *PushPPRScratch, dst []PPRScore) []PPRScore

	// TypedWalkInto runs a bounded multi-hop DFA traversal from seeds and
	// appends accepted hits, returning the truncation bitmask. It returns
	// ErrInvalidDFA for a nil or malformed dfa.
	TypedWalkInto(dfa *WalkDFA, seeds []NodeID, asOf Day, scratch *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error)

	// SignedComponentsInto runs Davis clusterability decomposition over the
	// subgraph induced by nodes. Result slices are backed by scratch.
	SignedComponentsInto(nodes []NodeID, posEdgeMask, negEdgeMask uint64, asOf Day, scratch *SignedScratch) (SignedResult, error)

	// ShortestPathInto appends a minimum-cost path from src to dst and returns
	// it with its cost and whether dst is reachable. With weight == nil every
	// step costs 1 and the cost is the hop count; otherwise a step costs
	// weight(e), where e is the matching edge with Target set to the node the
	// step arrives at, and paths whose weight sum would reach math.MaxUint64
	// are treated as absent. weight must be a pure function: it is called from
	// both search directions, possibly more than once per edge.
	//
	// Tie-break: minimum weight, then fewest hops, then the path whose node
	// sequence read from dst back to src is lexicographically smallest (every
	// node is entered from its smallest-NodeID predecessor on some optimal
	// path). The result depends only on the logical edge set.
	//
	// Runs bidirectional BFS (unit weights) or bidirectional Dijkstra, so work
	// is bounded by the region both searches explore before meeting.
	ShortestPathInto(src, dst NodeID, dir Direction, filter EdgeFilter, weight func(Edge) uint64, scratch *ShortestPathScratch, path []NodeID) ([]NodeID, uint64, bool)

	// StronglyConnectedComponentsInto partitions all nodes into strongly
	// connected components over outgoing edges matching filter (iterative
	// Tarjan, O(N + E)). It appends each component's members, sorted
	// ascending, to members and appends k+1 offsets for k components relative
	// to len(members) on entry (0, then each component's end), so component i
	// is members[m0+off[i]:m0+off[i+1]]. Components come in reverse
	// topological order of the condensation.
	StronglyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32)

	// WeaklyConnectedComponentsInto partitions all nodes into weakly connected
	// components, treating each edge matching filter as undirected
	// (union-find, O((N + E) * alpha(N))). Output shape matches
	// StronglyConnectedComponentsInto; members ascend within each component
	// and components are ordered by smallest member, independent of adjacency
	// order. Isolated nodes form singleton components.
	WeaklyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32)
}

var (
	_ Analyzer = (*VGraphReader)(nil)
	_ Analyzer = (*DeltaOverlay)(nil)
	_ Analyzer = (*MemoryReader)(nil)
	_ Analyzer = (*Handle)(nil)
	_ Analyzer = EmptyReader{}
)

// AnalyzerOf returns the Analyzer behind v. A *Handle is unwrapped to the
// reader it wraps (a nil Handle or one without a reader yields EmptyReader), so
// algorithm calls skip the Handle's extra dispatch. It reports false only for a
// nil v.
func AnalyzerOf(v View) (Analyzer, bool) {
	for {
		h, ok := v.(*Handle)
		if !ok {
			break
		}
		if h == nil || h.reader == nil {
			return EmptyReader{}, true
		}
		v = h.reader
	}
	if v == nil {
		return nil, false
	}
	a, ok := v.(Analyzer)
	return a, ok
}

var (
	emptyAnalyzerOnce   sync.Once
	emptyAnalyzerReader *VGraphReader
)

// emptyAnalyzer returns a process-wide sealed zero-node graph, opened on first
// use and never closed, so the EmptyReader methods that validate their
// arguments (TypedWalkInto, SignedComponentsInto) report exactly the errors a
// VGraphReader with no nodes reports.
func emptyAnalyzer() *VGraphReader {
	emptyAnalyzerOnce.Do(func() {
		raw, err := vgraph.NewBuilder(0).SealBytes()
		if err != nil {
			return
		}
		r, err := vgraph.OpenBytes(raw)
		if err != nil {
			return
		}
		emptyAnalyzerReader = &VGraphReader{inner: r}
	})
	return emptyAnalyzerReader
}

// SubtreeContains always reports false.
func (EmptyReader) SubtreeContains(NodeID, NodeID) bool { return false }

// SubtreeUnionIntersectInto returns dst unchanged.
func (EmptyReader) SubtreeUnionIntersectInto(_, _ NodeID, _ EdgeFilter, _ *IntersectScratch, dst []NodeID) []NodeID {
	return dst
}

// TraverseTypedInto returns dst unchanged.
func (EmptyReader) TraverseTypedInto(_ []NodeID, _ int, _ Direction, _ EdgeFilter, _ *TraverseScratch, dst []NodeID) []NodeID {
	return dst
}

// PPRInto returns dst unchanged and resets scratch statistics.
func (EmptyReader) PPRInto(_ []NodeID, _ PPRConfig, scratch *PPRScratch, dst []PPRScore) []PPRScore {
	if scratch != nil {
		scratch.inner.ResetStats()
	}
	return dst
}

// PushPPRInto returns dst unchanged and resets scratch statistics.
func (EmptyReader) PushPPRInto(_ []NodeID, _ PushPPRConfig, scratch *PushPPRScratch, dst []PPRScore) []PPRScore {
	if scratch != nil {
		scratch.inner.ResetStats()
	}
	return dst
}

// TypedWalkInto returns out unchanged with no truncation; it still reports
// ErrInvalidDFA for a nil or malformed dfa.
func (EmptyReader) TypedWalkInto(dfa *WalkDFA, seeds []NodeID, asOf Day, scratch *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	return emptyAnalyzer().TypedWalkInto(dfa, seeds, asOf, scratch, out)
}

// SignedComponentsInto returns an empty result for empty nodes; any node is
// out of range and yields ErrInvalidNodeID, and overlapping masks yield
// ErrInvalidSignedMasks.
func (EmptyReader) SignedComponentsInto(nodes []NodeID, posEdgeMask, negEdgeMask uint64, asOf Day, scratch *SignedScratch) (SignedResult, error) {
	return emptyAnalyzer().SignedComponentsInto(nodes, posEdgeMask, negEdgeMask, asOf, scratch)
}

// ShortestPathInto reports no path and returns path unchanged.
func (EmptyReader) ShortestPathInto(_, _ NodeID, _ Direction, _ EdgeFilter, _ func(Edge) uint64, _ *ShortestPathScratch, path []NodeID) ([]NodeID, uint64, bool) {
	return path, 0, false
}

// StronglyConnectedComponentsInto appends no members and the single offset 0
// (zero components).
func (EmptyReader) StronglyConnectedComponentsInto(_ EdgeFilter, _ *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	return members, append(offsets, 0)
}

// WeaklyConnectedComponentsInto appends no members and the single offset 0
// (zero components).
func (EmptyReader) WeaklyConnectedComponentsInto(_ EdgeFilter, _ *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	return members, append(offsets, 0)
}

// SubtreeContains implements Analyzer by delegating to the wrapped reader.
func (h *Handle) SubtreeContains(ancestor, node NodeID) bool {
	return h.effective().SubtreeContains(ancestor, node)
}

// SubtreeUnionIntersectInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) SubtreeUnionIntersectInto(anchor, subtreeRoot NodeID, filter EdgeFilter, scratch *IntersectScratch, dst []NodeID) []NodeID {
	return h.effective().SubtreeUnionIntersectInto(anchor, subtreeRoot, filter, scratch, dst)
}

// TraverseTypedInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) TraverseTypedInto(seeds []NodeID, maxHops int, dir Direction, filter EdgeFilter, scratch *TraverseScratch, dst []NodeID) []NodeID {
	return h.effective().TraverseTypedInto(seeds, maxHops, dir, filter, scratch, dst)
}

// PPRInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) PPRInto(seeds []NodeID, cfg PPRConfig, scratch *PPRScratch, dst []PPRScore) []PPRScore {
	return h.effective().PPRInto(seeds, cfg, scratch, dst)
}

// PushPPRInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) PushPPRInto(seeds []NodeID, cfg PushPPRConfig, scratch *PushPPRScratch, dst []PPRScore) []PPRScore {
	return h.effective().PushPPRInto(seeds, cfg, scratch, dst)
}

// TypedWalkInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) TypedWalkInto(dfa *WalkDFA, seeds []NodeID, asOf Day, scratch *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	return h.effective().TypedWalkInto(dfa, seeds, asOf, scratch, out)
}

// SignedComponentsInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) SignedComponentsInto(nodes []NodeID, posEdgeMask, negEdgeMask uint64, asOf Day, scratch *SignedScratch) (SignedResult, error) {
	return h.effective().SignedComponentsInto(nodes, posEdgeMask, negEdgeMask, asOf, scratch)
}

// ShortestPathInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) ShortestPathInto(src, dst NodeID, dir Direction, filter EdgeFilter, weight func(Edge) uint64, scratch *ShortestPathScratch, path []NodeID) ([]NodeID, uint64, bool) {
	return h.effective().ShortestPathInto(src, dst, dir, filter, weight, scratch, path)
}

// StronglyConnectedComponentsInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) StronglyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	return h.effective().StronglyConnectedComponentsInto(filter, scratch, members, offsets)
}

// WeaklyConnectedComponentsInto implements Analyzer by delegating to the wrapped reader.
func (h *Handle) WeaklyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	return h.effective().WeaklyConnectedComponentsInto(filter, scratch, members, offsets)
}

// analyzer returns r's sealed VGRAPH01 image, sealing it on first use. It
// returns a nil *VGraphReader (whose methods report empty results or
// ErrClosed) once r is closed or if sealing failed.
func (r *MemoryReader) analyzer() (*VGraphReader, error) {
	if r == nil {
		return nil, nil
	}
	r.sealOnce.Do(r.seal)
	return r.sealed, r.sealErr
}

// seal builds the VGRAPH01 image of r through the same builder calls a caller
// would make, so NodeIDs, per-node outgoing edge order, payloads, spans,
// hyperedges, cold records, and doc spans all carry over unchanged.
func (r *MemoryReader) seal() {
	if r.closed.Load() {
		return
	}
	vr, err := r.sealImage()
	if err != nil {
		r.sealErr = fmt.Errorf("graph: seal memory reader for algorithms: %w", err)
		return
	}
	r.sealed = vr
}

func (r *MemoryReader) sealImage() (*VGraphReader, error) {
	b := NewVGraphBuilder(r.generation)
	if err := b.SetHashSeed(r.hashSeed); err != nil {
		return nil, err
	}
	for t, w := range r.payloadWidths {
		if w == 0 {
			continue
		}
		if err := b.SetEdgePayloadWidth(EdgeType(t), w); err != nil {
			return nil, err
		}
	}
	for i := range r.nodes {
		if _, err := b.AddNode(r.nodes[i]); err != nil {
			return nil, err
		}
	}
	for id, rec := range r.cold {
		if len(rec) == 0 {
			continue
		}
		if err := b.SetColdRecord(NodeID(id), rec); err != nil {
			return nil, err
		}
	}
	for _, sp := range r.spans {
		if _, err := b.AddSpan(sp); err != nil {
			return nil, err
		}
	}
	for src, edges := range r.outEdges {
		var payloads [][]byte
		if src < len(r.outPayloads) {
			payloads = r.outPayloads[src]
		}
		for i, e := range edges {
			var payload []byte
			if i < len(payloads) {
				payload = payloads[i]
			}
			if err := b.AddEdgeWithPayload(NodeID(src), e, payload); err != nil {
				return nil, err
			}
		}
	}
	for ctx := range NodeID(len(r.nodes)) {
		for _, h := range r.hypers.get(ctx) {
			if err := b.AddHyper(h); err != nil {
				return nil, err
			}
		}
	}
	if err := b.SetDocSpans(r.docSpans); err != nil {
		return nil, err
	}
	raw, err := b.SealBytes()
	if err != nil {
		return nil, err
	}
	return OpenVGraphBytes(raw)
}

// SubtreeContains reports in O(1) time whether node lies inside ancestor's
// pre-order subtree (ancestor <= node <= SubtreeEnd(ancestor)). It reports
// false for out-of-range ids and after Close, like VGraphReader.
func (r *MemoryReader) SubtreeContains(ancestor, node NodeID) bool {
	if r == nil || r.closed.Load() {
		return false
	}
	n := uint64(len(r.nodes))
	return uint64(ancestor) < n && uint64(node) < n &&
		ancestor <= node && node <= r.nodes[ancestor].Tree.SubtreeEnd
}

// SubtreeUnionIntersectInto implements Analyzer on r's sealed image; see
// MemoryReader for the one-time seal.
func (r *MemoryReader) SubtreeUnionIntersectInto(anchor, subtreeRoot NodeID, filter EdgeFilter, scratch *IntersectScratch, dst []NodeID) []NodeID {
	vr, _ := r.analyzer()
	return vr.SubtreeUnionIntersectInto(anchor, subtreeRoot, filter, scratch, dst)
}

// TraverseTypedInto implements Analyzer on r's sealed image; see MemoryReader
// for the one-time seal.
func (r *MemoryReader) TraverseTypedInto(seeds []NodeID, maxHops int, dir Direction, filter EdgeFilter, scratch *TraverseScratch, dst []NodeID) []NodeID {
	vr, _ := r.analyzer()
	return vr.TraverseTypedInto(seeds, maxHops, dir, filter, scratch, dst)
}

// PPRInto implements Analyzer on r's sealed image; see MemoryReader for the
// one-time seal.
func (r *MemoryReader) PPRInto(seeds []NodeID, cfg PPRConfig, scratch *PPRScratch, dst []PPRScore) []PPRScore {
	vr, _ := r.analyzer()
	return vr.PPRInto(seeds, cfg, scratch, dst)
}

// PushPPRInto implements Analyzer on r's sealed image; see MemoryReader for
// the one-time seal.
func (r *MemoryReader) PushPPRInto(seeds []NodeID, cfg PushPPRConfig, scratch *PushPPRScratch, dst []PPRScore) []PPRScore {
	vr, _ := r.analyzer()
	return vr.PushPPRInto(seeds, cfg, scratch, dst)
}

// TypedWalkInto implements Analyzer on r's sealed image; see MemoryReader for
// the one-time seal. A seal failure is returned as the error.
func (r *MemoryReader) TypedWalkInto(dfa *WalkDFA, seeds []NodeID, asOf Day, scratch *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	vr, err := r.analyzer()
	if err != nil {
		if scratch != nil {
			scratch.inner.ResetStats()
		}
		return out, WalkTruncatedNone, err
	}
	return vr.TypedWalkInto(dfa, seeds, asOf, scratch, out)
}

// SignedComponentsInto implements Analyzer on r's sealed image; see
// MemoryReader for the one-time seal. A seal failure is returned as the error.
func (r *MemoryReader) SignedComponentsInto(nodes []NodeID, posEdgeMask, negEdgeMask uint64, asOf Day, scratch *SignedScratch) (SignedResult, error) {
	vr, err := r.analyzer()
	if err != nil {
		return SignedResult{}, err
	}
	return vr.SignedComponentsInto(nodes, posEdgeMask, negEdgeMask, asOf, scratch)
}

// ShortestPathInto implements Analyzer on r's sealed image; see MemoryReader
// for the one-time seal.
func (r *MemoryReader) ShortestPathInto(src, dst NodeID, dir Direction, filter EdgeFilter, weight func(Edge) uint64, scratch *ShortestPathScratch, path []NodeID) ([]NodeID, uint64, bool) {
	vr, _ := r.analyzer()
	return vr.ShortestPathInto(src, dst, dir, filter, weight, scratch, path)
}

// StronglyConnectedComponentsInto implements Analyzer on r's sealed image; see
// MemoryReader for the one-time seal.
func (r *MemoryReader) StronglyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	vr, _ := r.analyzer()
	return vr.StronglyConnectedComponentsInto(filter, scratch, members, offsets)
}

// WeaklyConnectedComponentsInto implements Analyzer on r's sealed image; see
// MemoryReader for the one-time seal.
func (r *MemoryReader) WeaklyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	vr, _ := r.analyzer()
	return vr.WeaklyConnectedComponentsInto(filter, scratch, members, offsets)
}
