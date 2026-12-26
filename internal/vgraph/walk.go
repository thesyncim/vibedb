package vgraph

import (
	"fmt"
	"math"
)

// MaxWalkStates is the maximum number of DFA states supported by TypedWalkInto.
const MaxWalkStates = 16

// Default WalkLimits budgets enforced whenever a caller leaves WalkLimits fields
// at zero so high-degree hubs can never blow query latency budgets.
const (
	DefaultWalkMaxVisits         uint32 = 4096
	DefaultWalkMaxFanoutPerState uint32 = 256
)

// Truncation bitmask flags returned by TypedWalkInto when a walk stops early
// due to WalkLimits or WalkDFA.MaxHits.
const (
	WalkTruncatedNone      uint32 = 0
	WalkTruncatedMaxVisits uint32 = 1 << 0
	WalkTruncatedMaxFanout uint32 = 1 << 1
	WalkTruncatedMaxHits   uint32 = 1 << 2
)

// WalkLimits bounds total (node, state) visits and per-(node, state) scanned
// edge fanout so high-degree hub nodes can never blow latency budgets.
// Zero fields fall back to DefaultWalkMaxVisits and DefaultWalkMaxFanoutPerState.
type WalkLimits struct {
	// MaxVisits caps total (node, state) visits (new visits plus sticky-day
	// re-visits). Zero uses DefaultWalkMaxVisits.
	MaxVisits uint32

	// MaxFanoutPerState caps incident edges examined per popped (node, state)
	// in each active direction (DirOut, DirIn) independently so high outgoing
	// fanout cannot starve incoming transitions. Zero uses
	// DefaultWalkMaxFanoutPerState. When WalkTruncatedMaxFanout is set, edge
	// traversal follows CSR + overlay append order.
	MaxFanoutPerState uint32
}

// SpanFilter optionally restricts traversed edges by ProvenanceSpan byte-range
// overlap within a document ordinal.
type SpanFilter struct {
	// Active enables provenance span filtering when true.
	Active bool

	// MatchAnyDoc, when true, ignores DocOrd and checks byte-range overlap
	// against any document ordinal.
	MatchAnyDoc bool

	// AllowMissingSpan, when true, permits edges with Span == InvalidSpanID to
	// pass the filter. When false (default), edges without a span are rejected.
	AllowMissingSpan bool

	// DocOrd restricts matching spans to this dense document ordinal when
	// MatchAnyDoc is false.
	DocOrd uint32

	// StartByte and EndByte specify the half-open query byte range
	// [StartByte, EndByte). When StartByte == EndByte, matches spans containing
	// the point StartByte (sp.StartByte <= StartByte && StartByte < sp.EndByte,
	// or exact empty point match).
	StartByte uint32
	EndByte   uint32

	// RequiredFlags, when non-zero, requires (sp.Flags & RequiredFlags) == RequiredFlags.
	RequiredFlags uint32
}

// MatchesSpan reports whether sp satisfies sf.
func (sf SpanFilter) MatchesSpan(sp ProvenanceSpan) bool {
	if !sf.Active {
		return true
	}
	if !sf.MatchAnyDoc && sp.DocOrd != sf.DocOrd {
		return false
	}
	if sf.RequiredFlags != 0 && (sp.Flags&sf.RequiredFlags) != sf.RequiredFlags {
		return false
	}
	if sf.StartByte == sf.EndByte {
		if sp.StartByte == sp.EndByte {
			return sp.StartByte == sf.StartByte
		}
		return sp.StartByte <= sf.StartByte && sf.StartByte < sp.EndByte
	}
	if sp.StartByte == sp.EndByte {
		return sf.StartByte <= sp.StartByte && sp.StartByte < sf.EndByte
	}
	return sp.StartByte < sf.EndByte && sf.StartByte < sp.EndByte
}

// WalkTransition defines one directed state transition in a WalkDFA.
type WalkTransition struct {
	// FromState and ToState index DFA states in [0, WalkDFA.NumStates).
	FromState uint8
	ToState   uint8

	// Dir selects edge traversal orientation(s): DirOut, DirIn, or DirBoth.
	Dir Direction

	// MinConfidence excludes edges with CSREdge.Conf < MinConfidence.
	MinConfidence uint8

	// EdgeTypeMask is a 64-bit bitmask over edge types [0, 63] (when
	// WalkDFA.TypeClass == nil) or over mapped edge classes [0, 63] (when
	// WalkDFA.TypeClass != nil, supporting all 256 uint8 edge types).
	// Ignored when MatchAllTypes is true.
	EdgeTypeMask uint64

	// MatchAllTypes, when true, matches any CSREdge.Type in [0, 255].
	MatchAllTypes bool

	// CondMask and CondEq filter CSREdge.Cond via (e.Cond & CondMask) == CondEq.
	// The zero value matches all edges.
	CondMask uint16
	CondEq   uint16

	// FreezeDay, when true, freezes the walk's effective as-of day at the
	// traversed edge's FromDay (if known) for all downstream hops from the
	// resulting state.
	FreezeDay bool

	// SkipDFASpanFilter, when true, skips WalkDFA.SpanFilter on this transition
	// (useful for multi-hop blast-radius walks where only the first hop checks
	// the edited byte range and later hops traverse downstream documents).
	SkipDFASpanFilter bool

	// SpanFilter applies an optional per-transition ProvenanceSpan byte-range
	// overlap filter.
	SpanFilter SpanFilter
}

// WalkDFA defines a generic bounded multi-hop DFA traversal over typed,
// conditionally and temporally annotated edges.
type WalkDFA struct {
	// NumStates is the number of states in [1, MaxWalkStates].
	NumStates uint8

	// StartState is the initial state assigned to every seed (< NumStates).
	StartState uint8

	// AcceptMask is a bitmask over states [0, NumStates). Reaching state s emits
	// a WalkHit iff (AcceptMask & (1 << s)) != 0.
	AcceptMask uint16

	// MaxDepth bounds the maximum number of edge hops from seeds (>= 0).
	MaxDepth int

	// MaxHits caps the number of WalkHits appended to out. <= 0 means unlimited.
	MaxHits int

	// IncludeSeeds, when true, emits depth-0 hits for valid seeds if StartState
	// is accepting in AcceptMask.
	IncludeSeeds bool

	// Limits bounds total (node, state) visits and per-(node, state) fanout so
	// hubs can never blow query latency budgets. Zero fields use safe defaults.
	Limits WalkLimits

	// TypeClass optionally maps every uint8 edge type (0..255) to a class bit
	// index in [0, 63] tested against WalkTransition.EdgeTypeMask. Values >= 64
	// exclude that edge type from class-filtered transitions. When nil,
	// EdgeTypeMask is tested directly against CSREdge.Type (0..63).
	TypeClass *[256]uint8

	// SpanFilter applies an optional DFA-wide ProvenanceSpan byte-range overlap
	// filter to all transitions unless tr.SkipDFASpanFilter is set.
	SpanFilter SpanFilter

	// Transitions lists the DFA's state transitions in deterministic evaluation order.
	Transitions []WalkTransition
}

// WalkHit records one accepted traversal hit emitted by TypedWalkInto.
type WalkHit struct {
	Node         uint32
	Parent       uint32
	Span         uint32
	Depth        uint32
	EffectiveDay int32
	EdgeFromDay  int32
	EdgeCond     uint16
	EdgeType     uint8
	EdgeConf     uint8
	State        uint8
	Dir          Direction
	_            [2]byte
}

const walkNoHit uint32 = math.MaxUint32

type walkVisitedEntry struct {
	key        uint64 // (uint64(node) << 4) | uint64(state)
	bestDayOrd int32  // effectiveDayOrder(best effectiveDay seen for (node, state))
	hitPos     uint32 // offset from startOutLen into out (walkNoHit if not emitted)
}

type walkQueueItem struct {
	node   uint32
	depth  uint32
	effDay int32
	state  uint8
	_      [3]byte
}

// WalkScratch holds reusable sparse working memory for TypedWalkInto. Reset
// clears only the touched hash buckets (O(visited), never O(N)), guaranteeing
// 0 B/op and 0 allocs/op after warmup independent of graph size N.
type WalkScratch struct {
	buckets        []uint32
	touchedBuckets []uint32
	visited        []walkVisitedEntry
	queue          []walkQueueItem
	edgeBuf        []CSREdge
	transBuf       []WalkTransition
	stateOff       [MaxWalkStates + 1]int
	stateDirMask   [MaxWalkStates]Direction
	lastTruncated  uint32
	lastVisits     uint32
}

func hashWalkKey(k uint64) uint32 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	return uint32(k)
}

func effectiveDayOrder(d int32) int32 {
	if d == UnknownDay {
		return math.MaxInt32
	}
	return d
}

// LastTruncated returns the truncation bitmask from the most recent
// TypedWalkInto call using this scratch.
func (s *WalkScratch) LastTruncated() uint32 {
	if s == nil {
		return WalkTruncatedNone
	}
	return s.lastTruncated
}

// LastVisits returns the number of (node, state) visits recorded by the most
// recent TypedWalkInto call using this scratch.
func (s *WalkScratch) LastVisits() uint32 {
	if s == nil {
		return 0
	}
	return s.lastVisits
}

// ResetStats clears lastTruncated and lastVisits to zero.
func (s *WalkScratch) ResetStats() {
	if s != nil {
		s.lastTruncated = WalkTruncatedNone
		s.lastVisits = 0
	}
}

// Prepare pre-sizes sparse scratch buffers for walks expected to visit up to
// expectedVisited (node, state) pairs with zero heap allocations.
func (s *WalkScratch) Prepare(expectedVisited int) {
	if expectedVisited < 64 {
		expectedVisited = 64
	}
	bCap := nextPow2Int(expectedVisited * 3)
	if len(s.buckets) < bCap {
		s.buckets = make([]uint32, bCap)
	}
	if cap(s.touchedBuckets) < expectedVisited {
		s.touchedBuckets = make([]uint32, 0, expectedVisited)
	}
	if cap(s.visited) < expectedVisited {
		s.visited = make([]walkVisitedEntry, 0, expectedVisited)
	}
	if cap(s.queue) < expectedVisited {
		s.queue = make([]walkQueueItem, 0, expectedVisited)
	}
	if cap(s.edgeBuf) < 256 {
		s.edgeBuf = make([]CSREdge, 0, 256)
	}
	if cap(s.transBuf) < 32 {
		s.transBuf = make([]WalkTransition, 0, 32)
	}
}

func (s *WalkScratch) ensureInit() {
	if len(s.buckets) == 0 {
		s.buckets = make([]uint32, 256)
	}
}

func (s *WalkScratch) growBuckets() {
	newCap := len(s.buckets) * 2
	if newCap < 256 {
		newCap = 256
	}
	buckets := make([]uint32, newCap)
	mask := uint32(newCap - 1)
	touched := s.touchedBuckets[:0]
	for i := range s.visited {
		h := hashWalkKey(s.visited[i].key) & mask
		for buckets[h] != 0 {
			h = (h + 1) & mask
		}
		buckets[h] = uint32(i) + 1
		touched = append(touched, h)
	}
	s.buckets = buckets
	s.touchedBuckets = touched
}

type walkVisitResult uint8

const (
	walkVisitSkip walkVisitResult = iota
	walkVisitAccepted
	walkVisitCapped
)

// markVisited records (node, state) with effectiveDay when visits < maxVisits.
// Returns walkVisitSkip if already visited with an equal or more permissive day
// (never triggering MaxVisits truncation on benign cycle back-edges),
// walkVisitCapped if a genuinely new visit exceeds maxVisits, or
// (walkVisitAccepted, visitedIdx) when inserted/updated.
func (s *WalkScratch) markVisited(node uint32, state uint8, effDay int32, visits, maxVisits uint32) (walkVisitResult, uint32) {
	if len(s.visited)*5 >= len(s.buckets)*2 {
		s.growBuckets()
	}
	key := (uint64(node) << 4) | uint64(state)
	ord := effectiveDayOrder(effDay)
	buckets := s.buckets
	mask := uint32(len(buckets) - 1)
	h := hashWalkKey(key) & mask
	for {
		bi := buckets[h]
		if bi == 0 {
			if visits >= maxVisits {
				return walkVisitCapped, 0
			}
			idx := uint32(len(s.visited))
			s.visited = append(s.visited, walkVisitedEntry{
				key:        key,
				bestDayOrd: ord,
				hitPos:     walkNoHit,
			})
			buckets[h] = idx + 1
			s.touchedBuckets = append(s.touchedBuckets, h)
			return walkVisitAccepted, idx
		}
		idx := bi - 1
		if s.visited[idx].key == key {
			if ord <= s.visited[idx].bestDayOrd {
				return walkVisitSkip, idx
			}
			if visits >= maxVisits {
				return walkVisitCapped, idx
			}
			s.visited[idx].bestDayOrd = ord
			return walkVisitAccepted, idx
		}
		h = (h + 1) & mask
	}
}

func (s *WalkScratch) clearTouched() {
	buckets := s.buckets
	for _, bi := range s.touchedBuckets {
		buckets[bi] = 0
	}
	s.touchedBuckets = s.touchedBuckets[:0]
	s.visited = s.visited[:0]
	s.queue = s.queue[:0]
}

func validateWalkDFA(dfa *WalkDFA) error {
	if dfa == nil {
		return fmt.Errorf("%w: nil DFA", ErrInvalidDFA)
	}
	if dfa.NumStates == 0 || dfa.NumStates > MaxWalkStates {
		return fmt.Errorf("%w: num_states=%d must be in [1, %d]", ErrInvalidDFA, dfa.NumStates, MaxWalkStates)
	}
	if dfa.StartState >= dfa.NumStates {
		return fmt.Errorf("%w: start_state=%d >= num_states=%d", ErrInvalidDFA, dfa.StartState, dfa.NumStates)
	}
	if dfa.MaxDepth < 0 {
		return fmt.Errorf("%w: max_depth=%d must be >= 0", ErrInvalidDFA, dfa.MaxDepth)
	}
	if dfa.SpanFilter.Active && dfa.SpanFilter.StartByte > dfa.SpanFilter.EndByte {
		return fmt.Errorf("%w: span filter start %d > end %d",
			ErrInvalidDFA, dfa.SpanFilter.StartByte, dfa.SpanFilter.EndByte)
	}
	for i := range dfa.Transitions {
		tr := &dfa.Transitions[i]
		if tr.FromState >= dfa.NumStates || tr.ToState >= dfa.NumStates {
			return fmt.Errorf("%w: transition %d states (%d -> %d) out of [0, %d)",
				ErrInvalidDFA, i, tr.FromState, tr.ToState, dfa.NumStates)
		}
		if tr.Dir == 0 || (tr.Dir&^DirBoth) != 0 {
			return fmt.Errorf("%w: transition %d invalid direction %d", ErrInvalidDFA, i, tr.Dir)
		}
		if !tr.MatchAllTypes && tr.EdgeTypeMask == 0 {
			return fmt.Errorf("%w: transition %d has empty edge_type_mask without match_all_types", ErrInvalidDFA, i)
		}
		if (tr.CondEq &^ tr.CondMask) != 0 {
			return fmt.Errorf("%w: transition %d cond_eq 0x%x sets bits outside cond_mask 0x%x",
				ErrInvalidDFA, i, tr.CondEq, tr.CondMask)
		}
		if tr.SpanFilter.Active && tr.SpanFilter.StartByte > tr.SpanFilter.EndByte {
			return fmt.Errorf("%w: transition %d span filter start %d > end %d",
				ErrInvalidDFA, i, tr.SpanFilter.StartByte, tr.SpanFilter.EndByte)
		}
	}
	return nil
}

func graphSpanUnpinned(base *Reader, delta *DeltaOverlay, spanID uint32) (ProvenanceSpan, bool) {
	if spanID == InvalidSpanID {
		return ProvenanceSpan{}, false
	}
	if base != nil && spanID < base.header.SpanCount {
		return base.spans[spanID], true
	}
	if delta != nil && base != nil && spanID >= base.header.SpanCount {
		idx := spanID - base.header.SpanCount
		if uint64(idx) < uint64(len(delta.addedSpans)) {
			return delta.addedSpans[idx], true
		}
	}
	return ProvenanceSpan{}, false
}

func spanMatchesEdgeUnpinned(base *Reader, delta *DeltaOverlay, spanID uint32, sf SpanFilter, src PageSource, failure *error) bool {
	if !sf.Active {
		return true
	}
	if spanID == InvalidSpanID {
		return sf.AllowMissingSpan
	}
	var sp ProvenanceSpan
	var ok bool
	if src != nil {
		sp, ok, *failure = src.Span(spanID)
		if *failure != nil {
			return false
		}
	} else {
		sp, ok = graphSpanUnpinned(base, delta, spanID)
	}
	if !ok {
		return sf.AllowMissingSpan
	}
	return sf.MatchesSpan(sp)
}

func walkTransitionMatchesEdge(
	base *Reader,
	delta *DeltaOverlay,
	tr *WalkTransition,
	typeClass *[256]uint8,
	dfaSpan SpanFilter,
	stepDir Direction,
	e CSREdge, src PageSource, failure *error,
) bool {
	if tr.Dir&stepDir == 0 {
		return false
	}
	if !tr.MatchAllTypes {
		cls := e.Type
		if typeClass != nil {
			cls = typeClass[e.Type]
		}
		if cls >= 64 || (tr.EdgeTypeMask&(uint64(1)<<cls)) == 0 {
			return false
		}
	}
	if (e.Cond & tr.CondMask) != tr.CondEq {
		return false
	}
	if tr.MinConfidence > 0 && e.Conf < tr.MinConfidence {
		return false
	}
	if dfaSpan.Active && !tr.SkipDFASpanFilter {
		if !spanMatchesEdgeUnpinned(base, delta, e.Span, dfaSpan, src, failure) {
			return false
		}
	}
	if tr.SpanFilter.Active {
		if !spanMatchesEdgeUnpinned(base, delta, e.Span, tr.SpanFilter, src, failure) {
			return false
		}
	}
	return true
}

// TypedWalkInto executes a bounded multi-hop DFA traversal from seeds as of
// calendar day asOf, appending accepted hits to out in deterministic BFS order
// and returning (out, truncatedFlags, err).
//
// WalkLimits (MaxVisits and MaxFanoutPerState) are always enforced (defaulting
// to DefaultWalkMaxVisits and DefaultWalkMaxFanoutPerState when zero) so hubs
// can never blow query latency budgets. Any enforced limit sets the matching
// WalkTruncated* bit in the returned truncated uint32.
//
// With a prepared or reused WalkScratch and sufficiently sized out buffer, this
// performs 0 B/op and 0 heap mallocs independent of total graph size N.
func (r *Reader) TypedWalkInto(
	dfa *WalkDFA,
	seeds []uint32,
	asOf int32,
	scratch *WalkScratch,
	out []WalkHit,
) ([]WalkHit, uint32, error) {
	if !r.Pin() {
		if scratch != nil {
			scratch.lastTruncated = WalkTruncatedNone
			scratch.lastVisits = 0
		}
		return out, WalkTruncatedNone, ErrClosed
	}
	defer r.Unpin()
	return typedWalkInto(r, nil, dfa, seeds, asOf, scratch, out, nil)
}

func typedWalkInto(
	base *Reader,
	delta *DeltaOverlay,
	dfa *WalkDFA,
	seeds []uint32,
	asOf int32,
	scratch *WalkScratch,
	out []WalkHit,
	src PageSource,
) ([]WalkHit, uint32, error) {
	if err := validateWalkDFA(dfa); err != nil {
		if scratch != nil {
			scratch.lastTruncated = WalkTruncatedNone
			scratch.lastVisits = 0
		}
		return out, WalkTruncatedNone, err
	}
	n := graphNodeCount(base, delta)
	if src != nil {
		n = src.NodeCount()
	}
	if n == 0 || len(seeds) == 0 {
		if scratch != nil {
			scratch.lastTruncated = WalkTruncatedNone
			scratch.lastVisits = 0
		}
		return out, WalkTruncatedNone, nil
	}
	if scratch == nil {
		scratch = &WalkScratch{}
	}
	scratch.ensureInit()
	if len(scratch.touchedBuckets) > 0 {
		scratch.clearTouched()
	}

	maxVisits := dfa.Limits.MaxVisits
	if maxVisits == 0 {
		maxVisits = DefaultWalkMaxVisits
	}
	maxFanout := dfa.Limits.MaxFanoutPerState
	if maxFanout == 0 {
		maxFanout = DefaultWalkMaxFanoutPerState
	}

	// Build compact per-state CSR transition table in WalkScratch (0 allocs after warmup).
	numStates := int(dfa.NumStates)
	var counts [MaxWalkStates]int
	scratch.stateDirMask = [MaxWalkStates]Direction{}
	for i := range dfa.Transitions {
		tr := &dfa.Transitions[i]
		counts[tr.FromState]++
		scratch.stateDirMask[tr.FromState] |= tr.Dir
	}
	totalTrans := len(dfa.Transitions)
	scratch.stateOff[0] = 0
	for s := range numStates {
		scratch.stateOff[s+1] = scratch.stateOff[s] + counts[s]
	}
	if cap(scratch.transBuf) < totalTrans {
		scratch.transBuf = make([]WalkTransition, totalTrans)
	} else {
		scratch.transBuf = scratch.transBuf[:totalTrans]
	}
	var writePos [MaxWalkStates]int
	for s := range numStates {
		writePos[s] = scratch.stateOff[s]
	}
	for i := range dfa.Transitions {
		tr := dfa.Transitions[i]
		pos := writePos[tr.FromState]
		scratch.transBuf[pos] = tr
		writePos[tr.FromState] = pos + 1
	}

	startState := dfa.StartState
	acceptMask := dfa.AcceptMask
	var maxDepth uint32
	if uint64(dfa.MaxDepth) > uint64(math.MaxUint32) {
		maxDepth = math.MaxUint32
	} else {
		maxDepth = uint32(dfa.MaxDepth)
	}
	maxHits := dfa.MaxHits
	dfaSpan := dfa.SpanFilter
	typeClass := dfa.TypeClass

	startOutLen := len(out)
	var emitted int
	var visits uint32
	var truncated uint32

	// Seed initial frontier.
	startAccepting := dfa.IncludeSeeds && (acceptMask&(uint16(1)<<startState)) != 0
	for _, s := range seeds {
		if s >= n {
			continue
		}
		res, vIdx := scratch.markVisited(s, startState, asOf, visits, maxVisits)
		switch res {
		case walkVisitSkip:
			continue
		case walkVisitCapped:
			truncated |= WalkTruncatedMaxVisits
			goto done
		}
		visits++
		if startAccepting {
			hit := WalkHit{
				Node:         s,
				Parent:       InvalidNodeID,
				Span:         InvalidSpanID,
				Depth:        0,
				EffectiveDay: asOf,
				EdgeFromDay:  UnknownDay,
				State:        startState,
			}
			if hp := scratch.visited[vIdx].hitPos; hp != walkNoHit {
				out[startOutLen+int(hp)] = hit
			} else {
				scratch.visited[vIdx].hitPos = uint32(len(out) - startOutLen)
				out = append(out, hit)
				emitted++
				if maxHits > 0 && emitted >= maxHits {
					truncated |= WalkTruncatedMaxHits
					goto done
				}
			}
		}
		if maxDepth > 0 {
			scratch.queue = append(scratch.queue, walkQueueItem{
				node:   s,
				depth:  0,
				effDay: asOf,
				state:  startState,
			})
		}
	}

	{
		var outOffsets, inOffsets []uint64
		var outEdges, inEdges []CSREdge
		var baseNodeCount uint32
		if base != nil {
			outOffsets = base.outOffsets
			outEdges = base.outEdges
			inOffsets = base.inOffsets
			inEdges = base.inEdges
			baseNodeCount = base.header.NodeCount
		}

		transBuf := scratch.transBuf
		sealedCSR := src == nil && delta == nil && base != nil
		hasDFASpan := dfaSpan.Active
		for head := 0; head < len(scratch.queue); head++ {
			cur := scratch.queue[head]
			u := cur.node
			state := cur.state
			nextDepth := cur.depth + 1
			effDay := cur.effDay

			dirMask := scratch.stateDirMask[state]
			if dirMask == 0 {
				continue
			}
			tStart := scratch.stateOff[state]
			tEnd := scratch.stateOff[state+1]
			stateTrans := transBuf[tStart:tEnd]

			var spanErr error
			for _, stepDir := range [2]Direction{DirOut, DirIn} {
				if dirMask&stepDir == 0 {
					continue
				}
				var skip uint64
				var scanned uint32
				for {
					var edges []CSREdge
					if sealedCSR {
						if u < baseNodeCount {
							if stepDir == DirOut && len(outOffsets) > 0 {
								off := outOffsets[u : u+2]
								edges = outEdges[off[0]:off[1]]
							} else if stepDir == DirIn && len(inOffsets) > 0 {
								off := inOffsets[u : u+2]
								edges = inEdges[off[0]:off[1]]
							}
						}
					} else if src != nil {
						var err error
						edges, skip, err = src.Page(u, stepDir, skip)
						if err != nil {
							scratch.clearTouched()
							scratch.ResetStats()
							return out[:startOutLen], 0, err
						}
					} else if !delta.nodeHasDelta(u) {
						if u < baseNodeCount {
							if stepDir == DirOut && len(outOffsets) > 0 {
								edges = outEdges[outOffsets[u]:outOffsets[u+1]]
							}
							if stepDir == DirIn && len(inOffsets) > 0 {
								edges = inEdges[inOffsets[u]:inOffsets[u+1]]
							}
						}
					} else {
						if stepDir == DirOut {
							scratch.edgeBuf = delta.outEdgesIntoUnpinned(u, EdgeFilter{}, scratch.edgeBuf[:0])
						} else {
							scratch.edgeBuf = delta.inEdgesIntoUnpinned(u, EdgeFilter{}, scratch.edgeBuf[:0])
						}
						edges = scratch.edgeBuf
					}
					for i := range edges {
						if scanned >= maxFanout {
							truncated |= WalkTruncatedMaxFanout
							break
						}
						scanned++
						e := edges[i]
						if e.Target >= n {
							continue
						}
						if effDay != UnknownDay && e.FromDay != UnknownDay && e.FromDay > effDay {
							continue
						}
						for j := range stateTrans {
							tr := &stateTrans[j]
							if tr.Dir&stepDir == 0 {
								continue
							}
							if !tr.MatchAllTypes {
								cls := e.Type
								if typeClass != nil {
									cls = typeClass[e.Type]
								}
								if cls >= 64 || (tr.EdgeTypeMask&(uint64(1)<<cls)) == 0 {
									continue
								}
							}
							if (e.Cond & tr.CondMask) != tr.CondEq {
								continue
							}
							if tr.MinConfidence > 0 && e.Conf < tr.MinConfidence {
								continue
							}
							if (hasDFASpan && !tr.SkipDFASpanFilter) || tr.SpanFilter.Active {
								if !walkTransitionMatchesEdge(base, delta, tr, typeClass, dfaSpan, stepDir, e, src, &spanErr) {
									if spanErr != nil {
										scratch.clearTouched()
										scratch.ResetStats()
										return out[:startOutLen], 0, spanErr
									}
									continue
								}
							}
							nextDay := effDay
							if tr.FreezeDay && e.FromDay != UnknownDay {
								nextDay = e.FromDay
							}
							res, vIdx := scratch.markVisited(e.Target, tr.ToState, nextDay, visits, maxVisits)
							switch res {
							case walkVisitSkip:
								continue
							case walkVisitCapped:
								truncated |= WalkTruncatedMaxVisits
								goto done
							}
							visits++
							if (acceptMask & (uint16(1) << tr.ToState)) != 0 {
								hit := WalkHit{
									Node:         e.Target,
									Parent:       u,
									Span:         e.Span,
									Depth:        nextDepth,
									EffectiveDay: nextDay,
									EdgeFromDay:  e.FromDay,
									EdgeCond:     e.Cond,
									EdgeType:     e.Type,
									EdgeConf:     e.Conf,
									State:        tr.ToState,
									Dir:          stepDir,
								}
								if hp := scratch.visited[vIdx].hitPos; hp != walkNoHit {
									out[startOutLen+int(hp)] = hit
								} else {
									scratch.visited[vIdx].hitPos = uint32(len(out) - startOutLen)
									out = append(out, hit)
									emitted++
									if maxHits > 0 && emitted >= maxHits {
										truncated |= WalkTruncatedMaxHits
										goto done
									}
								}
							}
							if nextDepth < maxDepth {
								scratch.queue = append(scratch.queue, walkQueueItem{
									node:   e.Target,
									depth:  nextDepth,
									effDay: nextDay,
									state:  tr.ToState,
								})
							}
						}
					}
					if skip == 0 {
						break
					}
					if scanned >= maxFanout {
						truncated |= WalkTruncatedMaxFanout
						break
					}
				}
			}
		}
	}

done:
	scratch.lastTruncated = truncated
	scratch.lastVisits = visits
	scratch.clearTouched()
	return out, truncated, nil
}
