package vgraph

// PageSource exposes a pinned generation in adjacency order. Edges remain
// valid until the next Page call. Skip is an opaque raw row offset. A zero
// continuation marks the end, even for an empty row.
type PageSource interface {
	NodeCount() uint32
	Page(node uint32, dir Direction, skip uint64) ([]CSREdge, uint64, error)
	Span(id uint32) (ProvenanceSpan, bool, error)
}

func (s *SignedScratch) PagedSigned(src PageSource, nodes []uint32, pos, neg uint64, asOf int32) (SignedResult, error) {
	return s.componentsInto(nil, nil, nodes, pos, neg, asOf, src)
}

func (s *WalkScratch) PagedWalk(src PageSource, dfa *WalkDFA, seeds []uint32, asOf int32, out []WalkHit) ([]WalkHit, uint32, error) {
	return s.walkInto(nil, nil, dfa, seeds, asOf, out, src)
}

func (s *PushPPRScratch) PagedPushPPR(src PageSource, seeds []uint32, cfg PushPPRConfig, out []PPRScore) ([]PPRScore, error) {
	var err error
	scores := s.pushInto(nil, nil, seeds, cfg, out, src, &err)
	return scores, err
}
