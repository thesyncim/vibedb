package vgraph

import (
	"fmt"
	"slices"
)

// SetEdgePayloadWidth configures the fixed opaque payload width [0, MaxEdgePayloadWidth]
// for edgeType in the overlay generation. It rejects conflicting changes against
// any non-zero width on the sealed base Reader, rejects 0 -> N transitions when
// the sealed base Reader already contains edges of edgeType, and rejects changes
// after overlay edges of edgeType have already been added.
func (b *DeltaBuilder) SetEdgePayloadWidth(edgeType uint8, width uint8) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if width > MaxEdgePayloadWidth {
		return fmt.Errorf("%w: edge type %d width %d > %d",
			ErrInvalidPayloadWidth, edgeType, width, MaxEdgePayloadWidth)
	}
	if b.payloadWidths[edgeType] == width {
		return nil
	}
	if baseW := b.base.PayloadWidth(edgeType); baseW != 0 && width != baseW {
		return fmt.Errorf("%w: edge type %d width %d conflicts with base width %d",
			ErrInvalidPayloadWidth, edgeType, width, baseW)
	}
	if width > 0 && b.base.PayloadWidth(edgeType) == 0 && b.base.HasEdgeType(edgeType) {
		return fmt.Errorf("%w: edge type %d already has base edges with width 0",
			ErrInvalidPayloadWidth, edgeType)
	}
	if b.addedEdgeTypeSeen[edgeType] {
		return fmt.Errorf("%w: edge type %d already has overlay edges with width %d",
			ErrInvalidPayloadWidth, edgeType, b.payloadWidths[edgeType])
	}
	b.payloadWidths[edgeType] = width
	return nil
}

// AddEdge records a directed edge (src -> e.Target) and its reverse incoming
// edge (Target = src) in the overlay generation. Fails closed with
// ErrInvalidPayloadWidth if e.Type has a non-zero configured payload width;
// use AddEdgeWithPayload or UpsertEdgeWithPayload instead.
func (b *DeltaBuilder) AddEdge(src uint32, e CSREdge) error {
	return b.AddEdgeWithPayload(src, e, nil)
}

func (b *DeltaBuilder) validateEdgeAndPayload(src uint32, e CSREdge, payload []byte) ([]byte, error) {
	if !b.active() {
		return nil, ErrAlreadySealed
	}
	n := b.totalNodes()
	if src >= n || e.Target >= n {
		return nil, fmt.Errorf("%w: edge (%d -> %d) nodes=%d", ErrInvalidNodeID, src, e.Target, n)
	}
	if e.Span != InvalidSpanID && e.Span >= b.totalSpans() {
		return nil, fmt.Errorf("%w: edge span %d >= %d", ErrInvalidSpanID, e.Span, b.totalSpans())
	}
	if len(payload) > int(MaxEdgePayloadWidth) {
		return nil, fmt.Errorf("%w: edge type %d payload length %d > %d",
			ErrInvalidPayloadWidth, e.Type, len(payload), MaxEdgePayloadWidth)
	}
	want := int(b.payloadWidths[e.Type])
	if len(payload) != want {
		return nil, fmt.Errorf("%w: edge type %d payload length %d != configured width %d",
			ErrInvalidPayloadWidth, e.Type, len(payload), want)
	}
	if want == 0 {
		return nil, nil
	}
	cp := make([]byte, want)
	copy(cp, payload)
	return cp[:want:want], nil
}

func setPayloadSlot(m *map[uint32][][]byte, id uint32, idx, total int, cp []byte) {
	if *m == nil {
		*m = make(map[uint32][][]byte)
	}
	ps := (*m)[id]
	if cap(ps) < total {
		newCap := max(total, len(ps)*2)
		padded := make([][]byte, total, newCap)
		copy(padded, ps)
		ps = padded
	} else if len(ps) < total {
		clear(ps[len(ps):total])
		ps = ps[:total]
	}
	ps[idx] = cp
	(*m)[id] = ps
}

func (b *DeltaBuilder) appendOverlayEdge(src uint32, e CSREdge, cp []byte) {
	outIdx := len(b.addedOut[src])
	inIdx := len(b.addedIn[e.Target])
	b.addedOut[src] = append(b.addedOut[src], e)
	rev := e
	rev.Target = src
	b.addedIn[e.Target] = append(b.addedIn[e.Target], rev)
	if len(cp) > 0 {
		setPayloadSlot(&b.addedOutPayloads, src, outIdx, outIdx+1, cp)
		setPayloadSlot(&b.addedInPayloads, e.Target, inIdx, inIdx+1, cp)
	} else {
		if b.addedOutPayloads != nil && b.addedOutPayloads[src] != nil {
			b.addedOutPayloads[src] = append(b.addedOutPayloads[src], nil)
		}
		if b.addedInPayloads != nil && b.addedInPayloads[e.Target] != nil {
			b.addedInPayloads[e.Target] = append(b.addedInPayloads[e.Target], nil)
		}
	}
	b.addedEdgeTypeSeen[e.Type] = true
	b.addedEdgeCnt++
	b.deltaNodes[src] = struct{}{}
	b.deltaNodes[e.Target] = struct{}{}
}

// AddEdgeWithPayload records a directed edge (src -> e.Target) along with its
// fixed-width opaque payload and mirrors both into incoming adjacency.
// len(payload) must strictly match the configured width for e.Type (and <= 64 B);
// mismatches fail closed with ErrInvalidPayloadWidth.
func (b *DeltaBuilder) AddEdgeWithPayload(src uint32, e CSREdge, payload []byte) error {
	cp, err := b.validateEdgeAndPayload(src, e, payload)
	if err != nil {
		return err
	}
	b.appendOverlayEdge(src, e, cp)
	return nil
}

// UpsertEdgeWithPayload replaces the payload of the first live edge matching
// (src, e) or inserts a new overlay edge if no matching edge exists.
//   - If an overlay-added edge from src equals e, its payload is replaced in
//     both outgoing and incoming overlay views without duplicating the edge.
//   - Otherwise, if a live sealed base edge from src equals e, that base edge
//     (and its mirror incoming edge) is tombstoned and replaced with an overlay
//     edge carrying payload.
//   - Otherwise, a new overlay edge with payload is appended.
func (b *DeltaBuilder) UpsertEdgeWithPayload(src uint32, e CSREdge, payload []byte) error {
	cp, err := b.validateEdgeAndPayload(src, e, payload)
	if err != nil {
		return err
	}
	out := b.addedOut[src]
	for outIdx := range out {
		if out[outIdx] != e {
			continue
		}
		revWant := e
		revWant.Target = src
		in := b.addedIn[e.Target]
		inIdx := -1
		for j := range in {
			if in[j] == revWant {
				inIdx = j
				break
			}
		}
		if inIdx < 0 {
			return fmt.Errorf("%w: missing mirror overlay in-edge for src=%d target=%d", ErrCorrupt, src, e.Target)
		}
		if len(cp) > 0 {
			setPayloadSlot(&b.addedOutPayloads, src, outIdx, len(out), cp)
			setPayloadSlot(&b.addedInPayloads, e.Target, inIdx, len(in), cp)
		}
		b.deltaNodes[src] = struct{}{}
		b.deltaNodes[e.Target] = struct{}{}
		return nil
	}

	if src < b.base.header.NodeCount && len(b.base.outOffsets) > 0 {
		start := b.base.outOffsets[src]
		end := b.base.outOffsets[src+1]
		for pos := start; pos < end; pos++ {
			if !b.outTombstones.Has(pos) && b.base.outEdges[pos] == e {
				if len(cp) == 0 {
					return nil
				}
				if err := b.TombstoneBaseEdge(src, pos); err != nil {
					return err
				}
				b.appendOverlayEdge(src, e, cp)
				return nil
			}
		}
	}

	b.appendOverlayEdge(src, e, cp)
	return nil
}

// RemoveAddedEdgeMatching removes the first overlay-added outgoing edge from
// src equal to e along with its matching mirror entry in the overlay incoming
// adjacency of e.Target. It only removes overlay-added edges (use
// TombstoneBaseEdgeMatching for sealed base edges) and preserves insertion
// order of remaining overlay edges.
func (b *DeltaBuilder) RemoveAddedEdgeMatching(src uint32, e CSREdge) (bool, error) {
	if !b.active() {
		return false, ErrAlreadySealed
	}
	n := b.totalNodes()
	if src >= n || e.Target >= n {
		return false, fmt.Errorf("%w: edge (%d -> %d) nodes=%d", ErrInvalidNodeID, src, e.Target, n)
	}
	out := b.addedOut[src]
	outIdx := -1
	for i := range out {
		if out[i] == e {
			outIdx = i
			break
		}
	}
	if outIdx < 0 {
		return false, nil
	}
	revWant := e
	revWant.Target = src
	in := b.addedIn[e.Target]
	inIdx := -1
	for i := range in {
		if in[i] == revWant {
			inIdx = i
			break
		}
	}
	if inIdx < 0 {
		return false, fmt.Errorf("%w: missing mirror overlay in-edge for src=%d target=%d", ErrCorrupt, src, e.Target)
	}
	// Non-aliasing removal (belt-and-suspenders on top of DeriveDeltaBuilder's deep copy).
	if len(out) == 1 {
		delete(b.addedOut, src)
		delete(b.addedOutPayloads, src)
	} else {
		b.addedOut[src] = slices.Concat(out[:outIdx], out[outIdx+1:])
		if ps := b.addedOutPayloads[src]; outIdx < len(ps) {
			b.addedOutPayloads[src] = slices.Concat(ps[:outIdx], ps[outIdx+1:])
		}
	}
	if len(in) == 1 {
		delete(b.addedIn, e.Target)
		delete(b.addedInPayloads, e.Target)
	} else {
		b.addedIn[e.Target] = slices.Concat(in[:inIdx], in[inIdx+1:])
		if ps := b.addedInPayloads[e.Target]; inIdx < len(ps) {
			b.addedInPayloads[e.Target] = slices.Concat(ps[:inIdx], ps[inIdx+1:])
		}
	}
	if b.addedEdgeCnt > 0 {
		b.addedEdgeCnt--
	}
	b.deltaNodes[src] = struct{}{}
	b.deltaNodes[e.Target] = struct{}{}
	return true, nil
}

// TombstoneBaseEdge atomically tombstones base OutEdges[baseOutPos] belonging
// to src and its exact k-th rank mirror entry in base InEdges[target] (matching
// parallel duplicate edges by rank so DirIn order equals a compacted reseal).
// Returns ErrCorrupt if the mirror incoming edge is missing.
func (b *DeltaBuilder) TombstoneBaseEdge(src uint32, baseOutPos uint64) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	// b owns a live pin on b.base while active.
	if src >= b.base.header.NodeCount || len(b.base.outOffsets) == 0 {
		return fmt.Errorf("%w: src=%d not in base", ErrInvalidEdgeOrdinal, src)
	}
	start := b.base.outOffsets[src]
	end := b.base.outOffsets[src+1]
	if baseOutPos < start || baseOutPos >= end {
		return fmt.Errorf("%w: src=%d pos=%d range=[%d,%d)", ErrInvalidEdgeOrdinal, src, baseOutPos, start, end)
	}
	if b.outTombstones.Has(baseOutPos) {
		return nil
	}

	e := b.base.outEdges[baseOutPos]
	target := e.Target
	if target >= b.base.header.NodeCount || len(b.base.inOffsets) == 0 {
		return fmt.Errorf("%w: mirror target %d out of range", ErrCorrupt, target)
	}

	// Count the 0-based rank of baseOutPos among identical parallel out-edges
	// in [start, baseOutPos). Because Builder emits InEdges in canonical
	// (src ASC, out-edge index ASC) order, the exact mirror is the same-rank
	// occurrence of revWant in base.inEdges[inStart:inEnd].
	var rank uint64
	for pos := start; pos < baseOutPos; pos++ {
		if b.base.outEdges[pos] == e {
			rank++
		}
	}

	revWant := e
	revWant.Target = src
	inStart := b.base.inOffsets[target]
	inEnd := b.base.inOffsets[target+1]
	var seenRank uint64
	var matchedIn uint64
	foundMirror := false
	for inPos := inStart; inPos < inEnd; inPos++ {
		if b.base.inEdges[inPos] == revWant {
			if seenRank == rank {
				if b.inTombstones.Has(inPos) {
					return fmt.Errorf("%w: mirror in-edge already tombstoned for src=%d target=%d pos=%d", ErrCorrupt, src, target, baseOutPos)
				}
				matchedIn = inPos
				foundMirror = true
				break
			}
			seenRank++
		}
	}
	if !foundMirror {
		return fmt.Errorf("%w: missing mirror in-edge for src=%d target=%d pos=%d", ErrCorrupt, src, target, baseOutPos)
	}

	b.outTombstones.Set(baseOutPos)
	b.inTombstones.Set(matchedIn)
	b.tombOutCount.inc(src)
	b.deltaNodes[src] = struct{}{}
	b.deltaNodes[target] = struct{}{}
	return nil
}

// TombstoneBaseEdgeMatching finds the first live sealed base outgoing edge from
// src equal to e and atomically tombstones both its Out and mirror In ordinals.
func (b *DeltaBuilder) TombstoneBaseEdgeMatching(src uint32, e CSREdge) (bool, error) {
	if !b.active() {
		return false, ErrAlreadySealed
	}
	if src >= b.base.header.NodeCount || len(b.base.outOffsets) == 0 {
		return false, fmt.Errorf("%w: src=%d not in base", ErrInvalidNodeID, src)
	}
	start := b.base.outOffsets[src]
	end := b.base.outOffsets[src+1]
	for pos := start; pos < end; pos++ {
		if !b.outTombstones.Has(pos) && b.base.outEdges[pos] == e {
			if err := b.TombstoneBaseEdge(src, pos); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	return false, nil
}

// AddHyper records a 3-ary contextual hyperedge indexed by h.Context.
func (b *DeltaBuilder) AddHyper(h HyperTuple) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	n := b.totalNodes()
	if h.Context >= n || h.Subject >= n || h.Object >= n {
		return fmt.Errorf("%w: hyper (%d,%d,%d) nodes=%d", ErrInvalidNodeID, h.Context, h.Subject, h.Object, n)
	}
	if h.Span != InvalidSpanID && h.Span >= b.totalSpans() {
		return fmt.Errorf("%w: hyper span %d >= %d", ErrInvalidSpanID, h.Span, b.totalSpans())
	}
	b.addedHypers[h.Context] = append(b.addedHypers[h.Context], h)
	b.deltaNodes[h.Context] = struct{}{}
	return nil
}

// AddedOutEdges returns the read-only slice of overlay-added outgoing edges for id.
func (d *DeltaOverlay) AddedOutEdges(id uint32) []CSREdge {
	if d == nil {
		return nil
	}
	s := d.addedOut[id]
	return s[:len(s):len(s)]
}

// AddedInEdges returns the read-only slice of overlay-added incoming edges for id.
func (d *DeltaOverlay) AddedInEdges(id uint32) []CSREdge {
	if d == nil {
		return nil
	}
	s := d.addedIn[id]
	return s[:len(s):len(s)]
}

// AddedOutEdgePayloads returns the read-only slice of overlay-added outgoing
// edge payload views parallel to AddedOutEdges(id), or nil when id has no
// payload-bearing overlay outgoing edges.
func (d *DeltaOverlay) AddedOutEdgePayloads(id uint32) [][]byte {
	if d == nil {
		return nil
	}
	s := d.addedOutPayloads[id]
	return s[:len(s):len(s)]
}

// AddedInEdgePayloads returns the read-only slice of overlay-added incoming
// edge payload views parallel to AddedInEdges(id), or nil when id has no
// payload-bearing overlay incoming edges.
func (d *DeltaOverlay) AddedInEdgePayloads(id uint32) [][]byte {
	if d == nil {
		return nil
	}
	s := d.addedInPayloads[id]
	return s[:len(s):len(s)]
}

// PayloadWidth returns the fixed opaque payload byte width configured for
// edgeType in this overlay generation (inheriting from the sealed base Reader).
// Zero allocations.
func (d *DeltaOverlay) PayloadWidth(edgeType uint8) uint8 {
	if d == nil {
		return 0
	}
	return d.payloadWidths[edgeType]
}

// RawOutEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to sealed base outgoing CSR edge pos, or
// (nil, false) if tombstoned, out of range, or width == 0.
// Caller MUST retain an active d.Pin() for the entire lifetime of the returned
// slice. Zero allocations.
func (d *DeltaOverlay) RawOutEdgePayload(pos uint64) ([]byte, bool) {
	if d == nil || d.outTombstones.Has(pos) {
		return nil, false
	}
	return d.base.RawOutEdgePayload(pos)
}

// RawInEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to sealed base incoming CSR edge pos, or
// (nil, false) if tombstoned, out of range, or width == 0.
// Caller MUST retain an active d.Pin() for the entire lifetime of the returned
// slice. Zero allocations.
func (d *DeltaOverlay) RawInEdgePayload(pos uint64) ([]byte, bool) {
	if d == nil || d.inTombstones.Has(pos) {
		return nil, false
	}
	return d.base.RawInEdgePayload(pos)
}

// OutEdgePayloadCopy copies the fixed-width payload of sealed base outgoing CSR
// edge edgeIdx into dst[:width] while pinned and returns true. Returns false if
// closed, tombstoned, out of range, width == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (d *DeltaOverlay) OutEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if !d.Pin() {
		return false
	}
	defer d.Unpin()
	if d.outTombstones.Has(edgeIdx) {
		return false
	}
	p, ok := d.base.RawOutEdgePayload(edgeIdx)
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

// InEdgePayloadCopy copies the fixed-width payload of sealed base incoming CSR
// edge edgeIdx into dst[:width] while pinned and returns true. Returns false if
// closed, tombstoned, out of range, width == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (d *DeltaOverlay) InEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if !d.Pin() {
		return false
	}
	defer d.Unpin()
	if d.inTombstones.Has(edgeIdx) {
		return false
	}
	p, ok := d.base.RawInEdgePayload(edgeIdx)
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

func forEachOverlayAddedWithPayload(
	added []CSREdge,
	payloads [][]byte,
	mask EdgeTypeMask,
	asOfDay int32,
	fn func(e CSREdge, payload []byte) bool,
) {
	if len(added) == 0 {
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	for i := range added {
		e := added[i]
		if !allTypes && !mask.Has(e.Type) {
			continue
		}
		if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
			continue
		}
		var payload []byte
		if i < len(payloads) {
			payload = payloads[i]
		}
		if !fn(e, payload) {
			return
		}
	}
}

// ForEachOutWithPayload invokes fn for each live outgoing edge from node across
// base and overlay matching mask (empty mask matches zero types; use
// AllEdgeTypesMask() for all types) and asOfDay, passing nil for width == 0 edge
// types and a pinned 3-index (cap == len == width) read-only payload slice for
// width > 0 edge types. Unmodified nodes stay on the sealed base fast path.
// Iteration stops immediately when fn returns false. Zero allocations.
func (d *DeltaOverlay) ForEachOutWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || mask.IsZero() || !d.Pin() {
		return
	}
	defer d.Unpin()
	if node >= d.totalNodeCount {
		return
	}
	if !d.nodeHasDelta(node) {
		d.base.forEachOutWithPayloadUnpinned(node, mask, asOfDay, fn)
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	if node < d.baseNodeCount && len(d.base.outOffsets) > 0 {
		start := d.base.outOffsets[node]
		end := d.base.outOffsets[node+1]
		hasBasePay := d.base.hasPayloads && d.base.payloadEdgeCount > 0
		for pos := start; pos < end; pos++ {
			if d.outTombstones.Has(pos) {
				continue
			}
			e := d.base.outEdges[pos]
			if !allTypes && !mask.Has(e.Type) {
				continue
			}
			if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
				continue
			}
			var payload []byte
			if hasBasePay {
				if w := d.base.payloadWidths[e.Type]; w > 0 {
					payload = d.base.outEdgePayloadAtKnownWidth(pos, w)
				}
			}
			if !fn(e, payload) {
				return
			}
		}
	}
	forEachOverlayAddedWithPayload(d.addedOut[node], d.addedOutPayloads[node], mask, asOfDay, fn)
}

// ForEachInWithPayload invokes fn for each live incoming edge targeting node
// across base and overlay matching mask (empty mask matches zero types; use
// AllEdgeTypesMask() for all types) and asOfDay, passing nil for width == 0 edge
// types and a pinned 3-index (cap == len == width) read-only payload slice
// for width > 0 edge types. Unmodified nodes stay on the sealed base fast path.
// Iteration stops immediately when fn returns false. Zero allocations.
func (d *DeltaOverlay) ForEachInWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || mask.IsZero() || !d.Pin() {
		return
	}
	defer d.Unpin()
	if node >= d.totalNodeCount {
		return
	}
	if !d.nodeHasDelta(node) {
		d.base.forEachInWithPayloadUnpinned(node, mask, asOfDay, fn)
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	if node < d.baseNodeCount && len(d.base.inOffsets) > 0 {
		start := d.base.inOffsets[node]
		end := d.base.inOffsets[node+1]
		hasBasePay := d.base.hasPayloads && d.base.payloadEdgeCount > 0
		for pos := start; pos < end; pos++ {
			if d.inTombstones.Has(pos) {
				continue
			}
			e := d.base.inEdges[pos]
			if !allTypes && !mask.Has(e.Type) {
				continue
			}
			if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
				continue
			}
			var payload []byte
			if hasBasePay {
				if w := d.base.payloadWidths[e.Type]; w > 0 {
					payload = d.base.inEdgePayloadAtKnownWidth(pos, w)
				}
			}
			if !fn(e, payload) {
				return
			}
		}
	}
	forEachOverlayAddedWithPayload(d.addedIn[node], d.addedInPayloads[node], mask, asOfDay, fn)
}

func (d *DeltaOverlay) outEdgesIntoUnpinned(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if id >= d.totalNodeCount {
		return dst
	}
	filterZero := filter.IsZero()
	if !d.nodeHasDelta(id) {
		if id < d.baseNodeCount && len(d.base.outOffsets) > 0 {
			start := d.base.outOffsets[id]
			end := d.base.outOffsets[id+1]
			edges := d.base.outEdges[start:end:end]
			if filterZero {
				return append(dst, edges...)
			}
			for i := range edges {
				if filter.Matches(edges[i]) {
					dst = append(dst, edges[i])
				}
			}
		}
		return dst
	}
	if id < d.baseNodeCount && len(d.base.outOffsets) > 0 {
		start := d.base.outOffsets[id]
		end := d.base.outOffsets[id+1]
		for pos := start; pos < end; pos++ {
			if d.outTombstones.Has(pos) {
				continue
			}
			e := d.base.outEdges[pos]
			if filterZero || filter.Matches(e) {
				dst = append(dst, e)
			}
		}
	}
	if added := d.addedOut[id]; len(added) > 0 {
		if filterZero {
			dst = append(dst, added...)
		} else {
			for i := range added {
				if filter.Matches(added[i]) {
					dst = append(dst, added[i])
				}
			}
		}
	}
	return dst
}

func (d *DeltaOverlay) inEdgesIntoUnpinned(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if id >= d.totalNodeCount {
		return dst
	}
	filterZero := filter.IsZero()
	if !d.nodeHasDelta(id) {
		if id < d.baseNodeCount && len(d.base.inOffsets) > 0 {
			start := d.base.inOffsets[id]
			end := d.base.inOffsets[id+1]
			edges := d.base.inEdges[start:end:end]
			if filterZero {
				return append(dst, edges...)
			}
			for i := range edges {
				if filter.Matches(edges[i]) {
					dst = append(dst, edges[i])
				}
			}
		}
		return dst
	}
	if id < d.baseNodeCount && len(d.base.inOffsets) > 0 {
		start := d.base.inOffsets[id]
		end := d.base.inOffsets[id+1]
		for pos := start; pos < end; pos++ {
			if d.inTombstones.Has(pos) {
				continue
			}
			e := d.base.inEdges[pos]
			if filterZero || filter.Matches(e) {
				dst = append(dst, e)
			}
		}
	}
	if added := d.addedIn[id]; len(added) > 0 {
		if filterZero {
			dst = append(dst, added...)
		} else {
			for i := range added {
				if filter.Matches(added[i]) {
					dst = append(dst, added[i])
				}
			}
		}
	}
	return dst
}
