package vgraph

import "math/bits"

// PayloadWidth returns the fixed opaque payload byte width configured for
// edgeType in [0, MaxEdgePayloadWidth]. Always returns 0 on FormatVersion (v1)
// images and nil readers. Zero allocations.
func (r *Reader) PayloadWidth(edgeType uint8) uint8 {
	if r == nil || !r.hasPayloads {
		return 0
	}
	return r.payloadWidths[edgeType]
}

// HasEdgeType reports in O(1) time whether the sealed graph contains at least
// one edge of edgeType. Zero allocations.
func (r *Reader) HasEdgeType(edgeType uint8) bool {
	if r == nil {
		return false
	}
	return r.edgeTypeMask.Has(edgeType)
}

func (r *Reader) payloadSliceAt(pIdx uint64, w uint8) []byte {
	if pIdx >= uint64(len(r.payloadOffsets)) {
		return nil
	}
	start := r.payloadOffsets[pIdx]
	end := start + uint64(w)
	if end > uint64(len(r.payloadBlob)) {
		return nil
	}
	return r.payloadBlob[start:end:end]
}

func (r *Reader) outEdgePayloadAtKnownWidth(pos uint64, w uint8) []byte {
	blkIdx := pos >> 6
	if blkIdx >= uint64(len(r.outPayloadRank)) {
		return nil
	}
	blk := r.outPayloadRank[blkIdx]
	pIdx := blk.Base + uint64(bits.OnesCount64(blk.Mask&((uint64(1)<<(pos&63))-1)))
	return r.payloadSliceAt(pIdx, w)
}

func (r *Reader) inEdgePayloadAtKnownWidth(pos uint64, w uint8) []byte {
	blkIdx := pos >> 6
	if blkIdx >= uint64(len(r.inPayloadRank)) {
		return nil
	}
	blk := r.inPayloadRank[blkIdx]
	inOrd := blk.Base + uint64(bits.OnesCount64(blk.Mask&((uint64(1)<<(pos&63))-1)))
	if inOrd >= uint64(len(r.inPayloadMap)) {
		return nil
	}
	return r.payloadSliceAt(uint64(r.inPayloadMap[inOrd]), w)
}

// RawOutEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to outgoing CSR edge pos. Caller MUST retain an
// active Pin on r for the entire lifetime of the returned slice. Zero allocations.
func (r *Reader) RawOutEdgePayload(pos uint64) ([]byte, bool) {
	if r == nil || !r.hasPayloads || r.payloadEdgeCount == 0 || pos >= r.header.OutEdgeCount {
		return nil, false
	}
	w := r.payloadWidths[r.outEdges[pos].Type]
	if w == 0 {
		return nil, false
	}
	p := r.outEdgePayloadAtKnownWidth(pos, w)
	if len(p) == 0 {
		return nil, false
	}
	return p, true
}

// RawInEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to incoming CSR edge pos. Caller MUST retain an
// active Pin on r for the entire lifetime of the returned slice. Zero allocations.
func (r *Reader) RawInEdgePayload(pos uint64) ([]byte, bool) {
	if r == nil || !r.hasPayloads || r.payloadEdgeCount == 0 || pos >= r.header.InEdgeCount {
		return nil, false
	}
	w := r.payloadWidths[r.inEdges[pos].Type]
	if w == 0 {
		return nil, false
	}
	p := r.inEdgePayloadAtKnownWidth(pos, w)
	if len(p) == 0 {
		return nil, false
	}
	return p, true
}

// OutEdgePayloadCopy copies the fixed-width payload of outgoing CSR edge edgeIdx
// into dst[:width] while pinned and returns true. Returns false if r is closed,
// edgeIdx is out of range, the edge type has PayloadWidth == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (r *Reader) OutEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if !r.Pin() {
		return false
	}
	defer r.Unpin()
	p, ok := r.RawOutEdgePayload(edgeIdx)
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

// InEdgePayloadCopy copies the fixed-width payload of incoming CSR edge edgeIdx
// into dst[:width] while pinned and returns true. Returns false if r is closed,
// edgeIdx is out of range, the edge type has PayloadWidth == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (r *Reader) InEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if !r.Pin() {
		return false
	}
	defer r.Unpin()
	p, ok := r.RawInEdgePayload(edgeIdx)
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

// ForEachOutWithPayload invokes fn for each outgoing edge from node matching
// mask (empty mask matches zero types; use AllEdgeTypesMask() to visit all
// types) and asOfDay (UnknownDay disables temporal filtering; otherwise edges
// with known FromDay > asOfDay are skipped).
// For edge types with PayloadWidth == 0, payload is nil; for width > 0, payload
// is a pinned zero-copy 3-index (cap == len == width) read-only slice valid for
// the duration of fn. Iteration stops immediately when fn returns false.
// Zero allocations.
func (r *Reader) ForEachOutWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || mask.IsZero() || !r.Pin() {
		return
	}
	defer r.Unpin()
	r.forEachOutWithPayloadUnpinned(node, mask, asOfDay, fn)
}

func (r *Reader) forEachOutWithPayloadUnpinned(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if r == nil || mask.IsZero() || node >= r.header.NodeCount || len(r.outOffsets) == 0 {
		return
	}
	start := r.outOffsets[node]
	end := r.outOffsets[node+1]
	if start == end {
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	hasPay := r.hasPayloads && r.payloadEdgeCount > 0
	for pos := start; pos < end; pos++ {
		e := r.outEdges[pos]
		if !allTypes && !mask.Has(e.Type) {
			continue
		}
		if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
			continue
		}
		var payload []byte
		if hasPay {
			if w := r.payloadWidths[e.Type]; w > 0 {
				payload = r.outEdgePayloadAtKnownWidth(pos, w)
			}
		}
		if !fn(e, payload) {
			return
		}
	}
}

// ForEachInWithPayload invokes fn for each incoming edge targeting node
// matching mask (empty mask matches zero types; use AllEdgeTypesMask() for all
// types) and asOfDay, passing nil for width == 0 edge types and a pinned
// zero-copy 3-index (cap == len == width) read-only slice for width > 0 edge
// types. Iteration stops immediately when fn returns false. Zero allocations.
func (r *Reader) ForEachInWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || mask.IsZero() || !r.Pin() {
		return
	}
	defer r.Unpin()
	r.forEachInWithPayloadUnpinned(node, mask, asOfDay, fn)
}

func (r *Reader) forEachInWithPayloadUnpinned(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if r == nil || mask.IsZero() || node >= r.header.NodeCount || len(r.inOffsets) == 0 {
		return
	}
	start := r.inOffsets[node]
	end := r.inOffsets[node+1]
	if start == end {
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	hasPay := r.hasPayloads && r.payloadEdgeCount > 0
	for pos := start; pos < end; pos++ {
		e := r.inEdges[pos]
		if !allTypes && !mask.Has(e.Type) {
			continue
		}
		if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
			continue
		}
		var payload []byte
		if hasPay {
			if w := r.payloadWidths[e.Type]; w > 0 {
				payload = r.inEdgePayloadAtKnownWidth(pos, w)
			}
		}
		if !fn(e, payload) {
			return
		}
	}
}
