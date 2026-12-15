package graph

import (
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// graphPages adapts the ordered adjacency protocol to the same algorithm
// loops used by local readers. Only scratch owns buffers across calls.
type graphPages struct {
	cache      AnalysisScratch
	run        analysisRun
	meta       ReadScratch
	edges      []vgraph.CSREdge
	seen       []uint64
	candidates []NodeID
	spanID     uint32
	span       vgraph.ProvenanceSpan
}

func (d *DistributedTraversal) pages(ctx context.Context, slot **graphPages, filter EdgeFilter, details bool) (*graphPages, error) {
	if *slot == nil {
		*slot = &graphPages{}
	}
	g := *slot
	r, err := d.begin(ctx, &g.cache, DirOut, filter, details, 0)
	if err != nil {
		return nil, err
	}
	g.run = r
	g.spanID = uint32(InvalidSpanID)
	return g, nil
}

func (g *graphPages) release() { g.run = analysisRun{} }

func (g *graphPages) NodeCount() uint32 { return g.run.d.NodeCount() }

func (g *graphPages) Page(u uint32, dir vgraph.Direction, skip uint64) ([]vgraph.CSREdge, uint64, error) {
	g.cache.query.Direction = Direction(dir)
	words, next, err := g.run.row(NodeID(u), skip)
	if err != nil {
		return nil, 0, err
	}
	n := len(words) / g.run.stride
	g.edges = slices.Grow(g.edges[:0], n)[:n]
	edges := g.edges
	if g.run.stride == 1 {
		for i, v := range words {
			edges[i] = vgraph.CSREdge{Target: uint32(v)}
		}
		return edges, next, nil
	}
	for i := range edges {
		edges[i] = toVGraphEdge(decodeEdge(words[i*4:]))
	}
	return edges, next, nil
}

func (g *graphPages) Span(id uint32) (vgraph.ProvenanceSpan, bool, error) {
	if id == uint32(InvalidSpanID) {
		return vgraph.ProvenanceSpan{}, false, nil
	}
	if g.spanID == id {
		return g.span, true, nil
	}
	sp, ok, err := g.run.d.Span(g.run.ctx, SpanID(id), &g.meta)
	if err != nil || !ok {
		return vgraph.ProvenanceSpan{}, false, err
	}
	g.spanID, g.span = id, toVGraphSpan(sp)
	return g.span, true, nil
}

// PushPPRInto runs sparse personalized PageRank with optional type weights,
// hub substitution and degree limits. Failed walks leave dst unchanged.
func (d *DistributedTraversal) PushPPRInto(ctx context.Context, seeds []NodeID, cfg PushPPRConfig, s *PushPPRScratch, dst []PPRScore) ([]PPRScore, error) {
	if s == nil {
		s = &PushPPRScratch{}
	}
	s.inner.ResetStats()
	g, err := d.pages(ctx, &s.remote, cfg.Filter, cfg.TypeWeights != nil)
	if err != nil {
		return dst, err
	}
	defer g.release()
	g.run.access = replayPages
	s.seedBuf = s.seedBuf[:0]
	for _, v := range seeds {
		s.seedBuf = append(s.seedBuf, uint32(v))
	}
	if cfg.HubLookup != nil {
		defer s.clearHubLookup()
	}
	// Shards have already applied the filter. Unweighted diffusion
	// therefore needs only target IDs, including on the degree pass.
	cfg.Filter = EdgeFilter{}
	s.resBuf, err = vgraph.PagedPushPPR(g, s.seedBuf, toVGraphPushPPRConfig(cfg, s), &s.inner, s.resBuf[:0])
	if err != nil {
		return dst, err
	}
	for _, v := range s.resBuf {
		dst = append(dst, PPRScore{Node: NodeID(v.Node), Score: v.Score})
	}
	return dst, nil
}

// TypedWalkInto applies the local DFA and truncation rules across shards.
// Active provenance filters require shards with a complete view.
func (d *DistributedTraversal) TypedWalkInto(ctx context.Context, dfa *WalkDFA, seeds []NodeID, asOf Day, s *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	if s == nil {
		s = &WalkScratch{}
	}
	s.inner.ResetStats()
	if dfa == nil {
		return out, 0, ErrInvalidDFA
	}
	g, err := d.pages(ctx, &s.remote, EdgeFilter{}, true)
	if err != nil {
		return out, 0, err
	}
	defer g.release()
	populateVGraphWalkDFA(dfa, s)
	s.seedBuf = s.seedBuf[:0]
	for _, v := range seeds {
		s.seedBuf = append(s.seedBuf, uint32(v))
	}
	var trunc uint32
	s.hitBuf, trunc, err = vgraph.PagedWalk(g, &s.innerDFA, s.seedBuf, int32(asOf), &s.inner, s.hitBuf[:0])
	if err != nil {
		return out, trunc, err
	}
	for _, v := range s.hitBuf {
		out = append(out, fromVGraphWalkHit(v))
	}
	return out, trunc, nil
}

// SignedComponentsInto returns scratch-backed positive clusters, conflicts
// and contradictions for the subgraph induced by nodes.
func (d *DistributedTraversal) SignedComponentsInto(ctx context.Context, nodes []NodeID, pos, neg uint64, asOf Day, s *SignedScratch) (SignedResult, error) {
	if s == nil {
		s = &SignedScratch{}
	}
	if s.FixedCapacity && (len(nodes) > s.Capacity() || len(nodes) > cap(s.nodeBuf)) {
		return SignedResult{}, ErrScratchTooSmall
	}
	g, err := d.pages(ctx, &s.remote, EdgeFilter{}, true)
	if err != nil {
		return SignedResult{}, err
	}
	defer g.release()
	s.inner.FixedCapacity, s.inner.TypeClass = s.FixedCapacity, s.TypeClass
	s.nodeBuf = s.nodeBuf[:0]
	for _, v := range nodes {
		s.nodeBuf = append(s.nodeBuf, uint32(v))
	}
	raw, err := vgraph.PagedSigned(g, s.nodeBuf, pos, neg, int32(asOf), &s.inner)
	if err != nil {
		return SignedResult{}, err
	}
	return copySignedResultIntoScratch(raw, s)
}

func (d *DistributedTraversal) SubtreeContains(ctx context.Context, root, node NodeID, s *ReadScratch) (bool, error) {
	if root >= d.count || node >= d.count {
		return false, ctx.Err()
	}
	words, err := readScratch(s).read(ctx, d, readContains, root, 0, 0, []NodeID{node})
	if err != nil {
		return false, err
	}
	if len(words) != 1 || words[0] > 1 {
		return false, ErrExpansion
	}
	return words[0] == 1, nil
}

func (g *graphPages) intersects(root NodeID, ids []NodeID) (bool, error) {
	for len(ids) > 0 {
		n := min(len(ids), expansionBatch-1)
		result, err := g.meta.read(g.run.ctx, &g.run.d, readContains, root, 0, 0, ids[:n])
		if err != nil {
			return false, err
		}
		if len(result) != n {
			return false, ErrExpansion
		}
		for _, bit := range result {
			if bit > 1 {
				return false, ErrExpansion
			}
			if bit == 1 {
				return true, nil
			}
		}
		ids = ids[n:]
	}
	return false, nil
}

// SubtreeUnionIntersectInto checks candidates against the owner's exact
// hierarchy, including nodes attached by a delta overlay.
func (d *DistributedTraversal) SubtreeUnionIntersectInto(ctx context.Context, anchor, root NodeID, f EdgeFilter, s *IntersectScratch, dst []NodeID) ([]NodeID, error) {
	if root >= d.count || anchor >= d.count {
		return dst, ctx.Err()
	}
	if s == nil {
		s = &IntersectScratch{}
	}
	g, err := d.pages(ctx, &s.remote, f, false)
	if err != nil {
		return dst, err
	}
	defer g.release()
	dir := s.Dir
	if dir == 0 {
		dir = DirBoth
	}
	if dir & ^DirBoth != 0 {
		return dst, ErrExpansion
	}
	g.cache.query.Direction = dir
	g.candidates = g.candidates[:0]
	if n := int((uint64(d.count) + 63) / 64); len(g.seen) < n {
		g.seen = make([]uint64, n)
	}
	defer func() {
		for _, v := range g.candidates {
			g.seen[v>>6] = 0
		}
	}()
	var skip uint64
	for {
		ids, next, err := g.run.row(anchor, skip)
		if err != nil {
			return dst, err
		}
		for _, v := range ids {
			word := &g.seen[v>>6]
			bit := uint64(1) << (v & 63)
			if *word&bit == 0 {
				*word |= bit
				g.candidates = append(g.candidates, v)
			}
		}
		if next == 0 {
			break
		}
		skip = next
	}
	slices.Sort(g.candidates)
	candidates := g.candidates
	g.cache.query.Direction = DirOut
	prefix := dst
	var direct [expansionBatch - 1]NodeID
	for len(candidates) > 0 {
		n := min(len(candidates), len(direct))
		bits, err := g.meta.read(ctx, d, readContains, root, 0, 0, candidates[:n])
		if err != nil {
			return prefix, err
		}
		if len(bits) != n {
			return prefix, ErrExpansion
		}
		copy(direct[:], bits)
		for i, u := range candidates[:n] {
			if direct[i] > 1 {
				return prefix, ErrExpansion
			}
			hit := direct[i] == 1
			if !hit && !s.DirectOnly {
				skip = 0
				for {
					ids, next, err := g.run.row(u, skip)
					if err != nil {
						return prefix, err
					}
					hit, err = g.intersects(root, ids)
					if err != nil {
						return prefix, err
					}
					if hit || next == 0 {
						break
					}
					skip = next
				}
			}
			if hit {
				dst = append(dst, u)
			}
		}
		candidates = candidates[n:]
	}
	return dst, nil
}
