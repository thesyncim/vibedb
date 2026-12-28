package graph

import "github.com/thesyncim/vibedb/internal/vgraph"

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

// Invalid walks must clear the counters from the preceding query, even
// when there is no reader on which to run the walk.
func (s *WalkScratch) checkWalk(hasReader bool, dfa *WalkDFA) error {
	if hasReader && dfa != nil {
		return nil
	}
	if s != nil {
		s.inner.ResetStats()
	}
	if !hasReader {
		return vgraph.ErrClosed
	}
	return ErrInvalidDFA
}

func runTypedWalk[R interface {
	TypedWalkInto(*vgraph.WalkDFA, []uint32, int32, *vgraph.WalkScratch, []vgraph.WalkHit) ([]vgraph.WalkHit, uint32, error)
}](valid bool, inner R, dfa *WalkDFA, seeds []NodeID, asOf Day, scratch *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	if err := scratch.checkWalk(valid, dfa); err != nil {
		return out, WalkTruncatedNone, err
	}
	if scratch == nil {
		scratch = &WalkScratch{}
	}
	scratch.populateDFA(dfa)
	scratch.seedBuf = copyNodeIDsToUint32(scratch.seedBuf, seeds)
	var trunc uint32
	var err error
	scratch.hitBuf, trunc, err = inner.TypedWalkInto(
		&scratch.innerDFA, scratch.seedBuf, int32(asOf), &scratch.inner, scratch.hitBuf[:0],
	)
	if err != nil {
		return out, trunc, err
	}
	return appendVGraphWalkHits(out, scratch.hitBuf), trunc, nil
}

// TypedWalkInto executes a bounded multi-hop DFA traversal on r with zero
// allocations when scratch and out are pre-sized or reused, returning
// (out, truncatedFlags, err).
func (r *VGraphReader) TypedWalkInto(dfa *WalkDFA, seeds []NodeID, asOf Day, scratch *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	if r == nil || r.inner == nil {
		return runTypedWalk[*vgraph.Reader](false, nil, dfa, seeds, asOf, scratch, out)
	}
	return runTypedWalk(true, r.inner, dfa, seeds, asOf, scratch, out)
}

func appendVGraphWalkHits(dst []WalkHit, src []vgraph.WalkHit) []WalkHit {
	for i := range src {
		dst = append(dst, fromVGraphWalkHit(src[i]))
	}
	return dst
}

func (scratch *WalkScratch) populateDFA(dfa *WalkDFA) {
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
			SpanFilter:        vgraph.SpanFilter(tr.SpanFilter),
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
		Limits:       vgraph.WalkLimits(dfa.Limits),
		TypeClass:    dfa.TypeClass,
		SpanFilter:   vgraph.SpanFilter(dfa.SpanFilter),
		Transitions:  tb,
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
