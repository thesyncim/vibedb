package vgraph

// PageSource exposes a pinned generation in adjacency order. Edges remain
// valid until the next Page call. Skip is an opaque raw row offset. A zero
// continuation marks the end, even for an empty row.
type PageSource interface {
	NodeCount() uint32
	Page(node uint32, dir Direction, skip uint64) ([]CSREdge, uint64, error)
	Span(id uint32) (ProvenanceSpan, bool, error)
}

func PagedSigned(src PageSource, nodes []uint32, pos, neg uint64, asOf int32, s *SignedScratch) (SignedResult, error) {
	return signedComponentsInto(nil, nil, nodes, pos, neg, asOf, s, src)
}

func PagedWalk(src PageSource, dfa *WalkDFA, seeds []uint32, asOf int32, s *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	return typedWalkInto(nil, nil, dfa, seeds, asOf, s, out, src)
}

func PagedPushPPR(src PageSource, seeds []uint32, cfg PushPPRConfig, s *PushPPRScratch, out []PPRScore) ([]PPRScore, error) {
	var err error
	scores := pushPPRInto(nil, nil, seeds, cfg, s, out, src, &err)
	return scores, err
}
