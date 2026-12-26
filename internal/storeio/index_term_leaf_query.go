package storeio

import (
	"bytes"
	"encoding/binary"
)

// Lookup returns the exact term's first/count posting aggregate. Its internally
// computed route selects candidates only; complete canonical bytes remain the
// proof of identity, so a collision cannot produce a false match.
func (v IndexTermLeafView) Lookup(canonical []byte) (IndexTermLeafMatch, bool) {
	return v.LookupRecord(IndexTermKeyRecord{
		RouteHash: IndexTermRouteHash(v.storeID, canonical),
		Canonical: canonical,
	})
}

// LookupRecord reuses a query planner's already computed StoreID-keyed route.
// The compact table selects candidates only; complete canonical bytes remain
// the proof of identity.
func (v IndexTermLeafView) LookupRecord(
	key IndexTermKeyRecord,
) (IndexTermLeafMatch, bool) {
	index, ok := v.lookupRecordIndex(key)
	if !ok {
		return IndexTermLeafMatch{}, false
	}
	return v.matchAt(index), true
}

// LookupDirectBlock combines exact lookup with selection of the compact
// contiguous direct representation.
func (v IndexTermLeafView) LookupDirectBlock(
	key IndexTermKeyRecord,
) (IndexTermLeafDirectBlockView, bool) {
	index, ok := v.lookupRecordIndex(key)
	if !ok {
		return IndexTermLeafDirectBlockView{}, false
	}
	if v.flags != 0 {
		position := int(v.globalPayloadAt) + index*int(v.globalStride)
		end := position + int(v.globalStride)
		return IndexTermLeafDirectBlockView{
			payload: v.encoded[position:end:end],
			base:    v.globalBase + uint32(index),
			count:   1,
			kind:    indexTermLeafGlobalDirectKind(v.flags),
			chunk:   v.globalChunk,
			row:     v.globalRow,
			mask:    v.globalMask,
		}, true
	}
	return v.directBlockAt(index)
}

// LookupGlobalMask is the fused exact point path for a uniform one-posting
// singleton or one-mask leaf.
func (v *IndexTermLeafView) LookupGlobalMask(
	key IndexTermKeyRecord,
) (tileID uint32, mask TermPostingMask, ok bool) {
	if v.flags != indexTermLeafFlagGlobalDirect1 &&
		v.flags != indexTermLeafFlagGlobalDirectN1 &&
		v.flags != indexTermLeafFlagGlobalSameN1 &&
		v.flags != indexTermLeafFlagGlobalSameRow &&
		v.flags != indexTermLeafFlagGlobalSameMask {
		return 0, TermPostingMask{}, false
	}
	slot := int(key.RouteHash & uint64(v.equalitySlots-1))
	index16 := binary.LittleEndian.Uint16(
		v.encoded[int(v.equalityAt)+slot*2 : int(v.equalityAt)+slot*2+2],
	)
	if index16 == ^uint16(0) {
		return 0, TermPostingMask{}, false
	}
	index := int(index16)
	if !v.exactKeyAt(index, key.Canonical) {
		var ok bool
		index, ok = v.lookupRecordIndexAfter(key, slot)
		if !ok {
			return 0, TermPostingMask{}, false
		}
	}
	position := int(v.globalPayloadAt) + index*int(v.globalStride)
	tileID = v.globalBase + uint32(index)
	if v.flags == indexTermLeafFlagGlobalSameRow {
		row := int(v.globalRow)
		return tileID, TermPostingMask{
			Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
		}, true
	}
	if v.flags == indexTermLeafFlagGlobalSameMask {
		return tileID, TermPostingMask{
			Chunk: v.globalChunk, Bits: v.globalMask,
		}, true
	}
	if v.flags == indexTermLeafFlagGlobalDirect1 {
		row := int(binary.LittleEndian.Uint16(
			v.encoded[position : position+2],
		))
		return tileID, TermPostingMask{
			Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
		}, true
	}
	if v.flags == indexTermLeafFlagGlobalSameN1 {
		return tileID, TermPostingMask{
			Chunk: v.globalChunk,
			Bits: binary.LittleEndian.Uint64(
				v.encoded[position : position+8],
			),
		}, true
	}
	return tileID, TermPostingMask{
		Chunk: v.encoded[position],
		Bits: binary.LittleEndian.Uint64(
			v.encoded[position+1 : position+9],
		),
	}, true
}

// lookupRecordIndexAfter continues after a first-slot collision. The common
// hit path is fused into LookupGlobalMask so it does not pay another call.
func (v *IndexTermLeafView) lookupRecordIndexAfter(
	key IndexTermKeyRecord,
	slot int,
) (int, bool) {
	for {
		slot = (slot + 1) & (int(v.equalitySlots) - 1)
		index := binary.LittleEndian.Uint16(
			v.encoded[int(v.equalityAt)+slot*2 : int(v.equalityAt)+slot*2+2],
		)
		if index == ^uint16(0) {
			return 0, false
		}
		if v.exactKeyAt(int(index), key.Canonical) {
			return int(index), true
		}
	}
}

func (v IndexTermLeafView) lookupRecordIndex(
	key IndexTermKeyRecord,
) (int, bool) {
	if v.descriptorAt == 0 && v.termCount != 0 {
		return v.denseLookup(key.Canonical)
	}
	if v.equalitySlots == 0 {
		return 0, false
	}
	slot := int(key.RouteHash & uint64(v.equalitySlots-1))
	for {
		index := binary.LittleEndian.Uint16(v.encoded[int(v.equalityAt)+slot*2 : int(v.equalityAt)+slot*2+2])
		if index == ^uint16(0) {
			return 0, false
		}
		if v.exactKeyAt(int(index), key.Canonical) {
			return int(index), true
		}
		slot = (slot + 1) & (int(v.equalitySlots) - 1)
	}
}

// Range returns [lower, upper) in canonical key order. A nil bound is open.
func (v IndexTermLeafView) Range(lower, upper []byte) IndexTermLeafIterator {
	start, end := v.RangeBounds(lower, upper)
	return IndexTermLeafIterator{leaf: v, next: uint16(start), end: uint16(end)}
}

// RangeBounds returns the term index interval [start, end) matching [lower, upper).
// A nil bound is open.
func (v IndexTermLeafView) RangeBounds(lower, upper []byte) (start, end int) {
	start, end = 0, int(v.termCount)
	if lower != nil {
		start = v.lowerBound(lower)
	}
	if upper != nil {
		end = v.lowerBound(upper)
	}
	if end < start {
		end = start
	}
	return start, end
}

// AppendKeyAt appends the canonical key bytes of term index to dst.
func (v IndexTermLeafView) AppendKeyAt(index int, dst []byte) ([]byte, bool) {
	if index < 0 || index >= int(v.termCount) {
		return dst, false
	}
	var scratch [IndexTermMaxKeyBytes]byte
	key, ok := v.reconstructKey(index, scratch[:0])
	if !ok {
		return dst, false
	}
	return append(dst, key...), true
}

// VisitRangeMasks streams every (tileID, chunk, bits) posting mask for terms
// in [start, end) in canonical order without reconstructing interior keys or
// copying per-term IndexTermLeafAggregateIterator structs. It returns true if
// fn returned false to stop iteration early.
func (v IndexTermLeafView) VisitRangeMasks(
	start, end int,
	fn func(tileID uint32, chunk uint8, bits uint64) bool,
) bool {
	if start < 0 {
		start = 0
	}
	if end > int(v.termCount) {
		end = int(v.termCount)
	}
	if start >= end {
		return false
	}
	if v.descriptorAt == 0 {
		base := binary.LittleEndian.Uint64(v.encoded[14:])
		postingAt := int(v.postingAt)
		switch v.globalStride {
		case 0:
			for i := start; i < end; i++ {
				pos := base + uint64(i)
				if !fn(uint32(pos>>6), 0, uint64(1)<<uint(pos&63)) {
					return true
				}
			}
		case 1:
			for i := start; i < end; i++ {
				pos := base + uint64(v.encoded[postingAt+i])
				if !fn(uint32(pos>>6), 0, uint64(1)<<uint(pos&63)) {
					return true
				}
			}
		case 2:
			for i := start; i < end; i++ {
				pos := base + uint64(binary.LittleEndian.Uint16(v.encoded[postingAt+2*i:]))
				if !fn(uint32(pos>>6), 0, uint64(1)<<uint(pos&63)) {
					return true
				}
			}
		default:
			for i := start; i < end; i++ {
				pos := v.densePosition(i)
				if !fn(uint32(pos>>6), 0, uint64(1)<<uint(pos&63)) {
					return true
				}
			}
		}
		return false
	}
	if v.flags != 0 {
		baseTile := v.globalBase
		payloadAt := int(v.globalPayloadAt)
		encoded := v.encoded
		switch v.flags {
		case indexTermLeafFlagGlobalSameRow:
			row := int(v.globalRow)
			ch := uint8(row >> 6)
			m := uint64(1) << uint(row&63)
			for i := start; i < end; i++ {
				if !fn(baseTile+uint32(i), ch, m) {
					return true
				}
			}
		case indexTermLeafFlagGlobalSameMask:
			ch := v.globalChunk
			m := v.globalMask
			for i := start; i < end; i++ {
				if !fn(baseTile+uint32(i), ch, m) {
					return true
				}
			}
		case indexTermLeafFlagGlobalDirect1:
			pos := payloadAt + start*2
			for i := start; i < end; i++ {
				row := int(binary.LittleEndian.Uint16(encoded[pos : pos+2]))
				pos += 2
				if !fn(baseTile+uint32(i), uint8(row>>6), uint64(1)<<uint(row&63)) {
					return true
				}
			}
		case indexTermLeafFlagGlobalSameN1:
			ch := v.globalChunk
			pos := payloadAt + start*8
			for i := start; i < end; i++ {
				m := binary.LittleEndian.Uint64(encoded[pos : pos+8])
				pos += 8
				if !fn(baseTile+uint32(i), ch, m) {
					return true
				}
			}
		case indexTermLeafFlagGlobalDirectN1:
			pos := payloadAt + start*9
			for i := start; i < end; i++ {
				ch := encoded[pos]
				m := binary.LittleEndian.Uint64(encoded[pos+1 : pos+9])
				pos += 9
				if !fn(baseTile+uint32(i), ch, m) {
					return true
				}
			}
		case indexTermLeafFlagGlobalDirectN2:
			pos := payloadAt + start*18
			for i := start; i < end; i++ {
				tile := baseTile + uint32(i)
				if !fn(tile, encoded[pos], binary.LittleEndian.Uint64(encoded[pos+1:pos+9])) {
					return true
				}
				if !fn(tile, encoded[pos+9], binary.LittleEndian.Uint64(encoded[pos+10:pos+18])) {
					return true
				}
				pos += 18
			}
		}
		return false
	}
	encoded := v.encoded
	postingAt := int(v.postingAt)
	dictAt := int(v.dictionaryAt)
	for i := start; i < end; i++ {
		rec := v.descriptor(i)
		pos := postingAt + int(binary.LittleEndian.Uint16(rec[2:4]))
		rem := binary.LittleEndian.Uint16(rec[10:12])
		prevTile := uint32(0)
		havePrev := false
		for rem != 0 {
			kind := encoded[pos]
			if isIndexTermLeafBP128Block(kind) {
				if v.visitRangeMasksSlow(pos, rem, prevTile, havePrev, true, fn) {
					return true
				}
				break
			}
			if isIndexTermLeafDirectBlock(kind) {
				base, n := trustedTermPostingUvarint(encoded[pos+1 : dictAt])
				tile := uint32(base)
				p := pos + 1 + n
				switch kind {
				case indexTermLeafDirect1SameRow:
					row := int(binary.LittleEndian.Uint16(encoded[p : p+2]))
					ch := uint8(row >> 6)
					m := uint64(1) << uint(row&63)
					for range rem {
						if !fn(tile, ch, m) {
							return true
						}
						tile++
					}
				case indexTermLeafDirectN1SameMask:
					ch := encoded[p]
					m := binary.LittleEndian.Uint64(encoded[p+1 : p+9])
					for range rem {
						if !fn(tile, ch, m) {
							return true
						}
						tile++
					}
				case indexTermLeafDirect1Contiguous:
					for range rem {
						row := int(binary.LittleEndian.Uint16(encoded[p : p+2]))
						p += 2
						if !fn(tile, uint8(row>>6), uint64(1)<<uint(row&63)) {
							return true
						}
						tile++
					}
				case indexTermLeafDirectN1Contiguous:
					for range rem {
						if !fn(tile, encoded[p], binary.LittleEndian.Uint64(encoded[p+1:p+9])) {
							return true
						}
						p += 9
						tile++
					}
				case indexTermLeafDirectN1SameChunk:
					ch := encoded[p]
					p++
					p += indexTermLeafAlign8Padding(p)
					for range rem {
						if !fn(tile, ch, binary.LittleEndian.Uint64(encoded[p:p+8])) {
							return true
						}
						p += 8
						tile++
					}
				case indexTermLeafDirectN2Contiguous:
					for range rem {
						if !fn(tile, encoded[p], binary.LittleEndian.Uint64(encoded[p+1:p+9])) {
							return true
						}
						if !fn(tile, encoded[p+9], binary.LittleEndian.Uint64(encoded[p+10:p+18])) {
							return true
						}
						p += 18
						tile++
					}
				}
				break
			}
			if kind == indexTermLeafDirect1 || kind == indexTermLeafDirectN {
				delta, n := trustedTermPostingUvarint(encoded[pos+1 : dictAt])
				tile := uint32(delta)
				if havePrev {
					tile = prevTile + 1 + uint32(delta)
				}
				payloadAt := pos + 1 + n
				prevTile = tile
				havePrev = true
				rem--
				if kind == indexTermLeafDirect1 {
					row := int(binary.LittleEndian.Uint16(encoded[payloadAt : payloadAt+2]))
					pos = payloadAt + 2
					if !fn(tile, uint8(row>>6), uint64(1)<<uint(row&63)) {
						return true
					}
					continue
				}
				cnt := int(encoded[payloadAt])
				p := payloadAt + 1
				pos = p + cnt*9
				for range cnt {
					if !fn(tile, encoded[p], binary.LittleEndian.Uint64(encoded[p+1:p+9])) {
						return true
					}
					p += 9
				}
				continue
			}
			if v.visitRangeMasksSlow(pos, rem, prevTile, havePrev, false, fn) {
				return true
			}
			break
		}
	}
	return false
}

// visitRangeMasksSlow isolates the 460-byte IndexTermLeafAggregateIterator
// frame from VisitRangeMasks so direct-encoded leaves avoid reserving or
// clearing it on the stack.
func (v IndexTermLeafView) visitRangeMasksSlow(
	pos int,
	rem uint16,
	prevTile uint32,
	havePrev bool,
	bp128 bool,
	fn func(tileID uint32, chunk uint8, bits uint64) bool,
) bool {
	var agg IndexTermLeafAggregateIterator
	if bp128 {
		agg = IndexTermLeafAggregateIterator{
			leaf:   v,
			haveBP: true,
			bp:     newBP128IterCursor(v.encoded, pos, int(rem)),
		}
	} else {
		agg = IndexTermLeafAggregateIterator{
			leaf:         v,
			position:     pos,
			remaining:    rem,
			previousTile: prevTile,
			havePrevious: havePrev,
		}
	}
	for {
		tile, m, ok := agg.Next()
		if !ok {
			return false
		}
		if !fn(tile, m.Chunk, m.Bits) {
			return true
		}
	}
}

func (v IndexTermLeafView) Ordered() IndexTermLeafIterator {
	return IndexTermLeafIterator{leaf: v, end: v.termCount}
}

func (v IndexTermLeafView) descriptor(index int) []byte {
	start := int(v.descriptorAt) + index*indexTermLeafDescriptorBytes
	return v.encoded[start : start+indexTermLeafDescriptorBytes]
}

func (v IndexTermLeafView) dictionaryRecord(index int) []byte {
	start := int(v.dictionaryAt) + index*indexTermLeafDictionaryBytes
	return v.encoded[start : start+indexTermLeafDictionaryBytes]
}

func (v IndexTermLeafView) reconstructKey(index int, dst []byte) ([]byte, bool) {
	if index < 0 || index >= int(v.termCount) {
		return dst, false
	}
	if v.descriptorAt == 0 {
		first := v.FirstCanonical()
		if cap(dst) < len(first) {
			return dst, false
		}
		dst = dst[:len(first)]
		copy(dst, first)
		prefix := int(binary.LittleEndian.Uint16(v.encoded[10:]))
		if radix := int(v.encoded[22]); radix != 0 {
			start := indexTermLeafHeaderBytes + len(first)
			ordinal := uint32(index)
			if v.encoded[23] != 0 {
				ordinal = denseSelect(v.encoded[start+radix:v.postingAt], index)
			}
			x := binary.LittleEndian.Uint32(v.encoded[24:]) + ordinal
			for i := prefix + int(binary.LittleEndian.Uint16(v.encoded[12:])) - 1; i >= prefix; i-- {
				dst[i] = v.encoded[start+int(x%uint32(radix))]
				x /= uint32(radix)
			}
		} else {
			copy(dst[prefix:], v.denseMiddle(index))
		}
		return dst, true
	}
	restart := index - index%IndexTermLeafRestartInterval
	restartRecord := v.descriptor(restart)
	restartAt := int(binary.LittleEndian.Uint16(restartRecord[0:2]))
	restartLength := int(binary.LittleEndian.Uint16(restartRecord[4:6]))
	if restartLength > cap(dst) {
		return dst, false
	}
	keys := v.encoded[int(v.keyAt):]
	if index == restart {
		dst = dst[:restartLength]
		copy(dst, keys[restartAt:restartAt+restartLength])
		return dst, true
	}
	record := v.descriptor(index)
	suffixAt := int(binary.LittleEndian.Uint16(record[0:2]))
	keyLength := int(binary.LittleEndian.Uint16(record[4:6]))
	shared := int(binary.LittleEndian.Uint16(record[6:8]))
	suffixLength := int(binary.LittleEndian.Uint16(record[8:10]))
	if shared > restartLength || shared+suffixLength != keyLength ||
		keyLength > cap(dst) {
		return dst, false
	}
	dst = dst[:keyLength]
	copy(dst[:shared], keys[restartAt:restartAt+shared])
	copy(dst[shared:], keys[suffixAt:suffixAt+suffixLength])
	return dst, true
}

func (v IndexTermLeafView) matchAt(index int) IndexTermLeafMatch {
	if v.descriptorAt == 0 {
		return IndexTermLeafMatch{leaf: v, first: uint16(index), count: 1}
	}
	record := v.descriptor(index)
	return IndexTermLeafMatch{
		leaf:  v,
		first: binary.LittleEndian.Uint16(record[2:4]),
		count: binary.LittleEndian.Uint16(record[10:12]),
	}
}

func (v IndexTermLeafView) directBlockAt(
	index int,
) (IndexTermLeafDirectBlockView, bool) {
	if index < 0 || index >= int(v.termCount) {
		return IndexTermLeafDirectBlockView{}, false
	}
	if v.flags != 0 || v.descriptorAt == 0 {
		block, _, ok := v.globalDirectElementAt(index)
		return block, ok
	}
	record := v.descriptor(index)
	position := int(v.postingAt) +
		int(binary.LittleEndian.Uint16(record[2:4]))
	count := binary.LittleEndian.Uint16(record[10:12])
	return openIndexTermLeafDirectBlock(v.encoded, position, count)
}

// GlobalDirectBlock returns the leaf-wide ordered direct column when present.
func (v IndexTermLeafView) GlobalDirectBlock() (
	IndexTermLeafDirectBlockView,
	bool,
) {
	kind, base, position, bytesPerPosting, ok := v.globalDirectLayout()
	if !ok {
		return IndexTermLeafDirectBlockView{}, false
	}
	if kind == indexTermLeafDirect1SameRow {
		return IndexTermLeafDirectBlockView{
			payload: v.encoded[position : position+2],
			base:    base, count: v.termCount, kind: kind,
			row: v.globalRow,
		}, true
	}
	if kind == indexTermLeafDirectN1SameMask {
		return IndexTermLeafDirectBlockView{
			payload: v.encoded[position : position+9],
			base:    base, count: v.termCount, kind: kind,
			chunk: v.globalChunk, mask: v.globalMask,
		}, true
	}
	end := position + int(v.termCount)*bytesPerPosting
	return IndexTermLeafDirectBlockView{
		payload: v.encoded[position:end:end],
		base:    base,
		count:   v.termCount,
		kind:    kind,
		chunk:   v.globalChunk,
		row:     v.globalRow,
		mask:    v.globalMask,
	}, true
}

// OnlyDirectBlock returns the single term's direct posting run without
// performing an unnecessary exact lookup or reconstructing its key.
func (v IndexTermLeafView) OnlyDirectBlock() (
	IndexTermLeafDirectBlockView,
	bool,
) {
	if v.termCount != 1 || v.flags != 0 {
		return IndexTermLeafDirectBlockView{}, false
	}
	return v.directBlockAt(0)
}

func (v IndexTermLeafView) globalDirectElementAt(
	index int,
) (IndexTermLeafDirectBlockView, int, bool) {
	if index < 0 || index >= int(v.termCount) {
		return IndexTermLeafDirectBlockView{}, 0, false
	}
	if v.descriptorAt == 0 {
		pos := v.densePosition(index)
		return IndexTermLeafDirectBlockView{base: uint32(pos >> 6), count: 1, kind: indexTermLeafDirect1SameRow, row: uint16(pos & 63)}, 0, true
	}
	kind, base, position, bytesPerPosting, ok := v.globalDirectLayout()
	if !ok {
		return IndexTermLeafDirectBlockView{}, 0, false
	}
	if kind == indexTermLeafDirect1SameRow {
		return IndexTermLeafDirectBlockView{
			payload: v.encoded[position : position+2],
			base:    base + uint32(index), count: 1, kind: kind,
			row: v.globalRow,
		}, position, true
	}
	if kind == indexTermLeafDirectN1SameMask {
		return IndexTermLeafDirectBlockView{
			payload: v.encoded[position : position+9],
			base:    base + uint32(index), count: 1, kind: kind,
			chunk: v.globalChunk, mask: v.globalMask,
		}, position, true
	}
	position += index * bytesPerPosting
	return IndexTermLeafDirectBlockView{
		payload: v.encoded[position : position+bytesPerPosting],
		base:    base + uint32(index),
		count:   1,
		kind:    kind,
		chunk:   v.globalChunk,
		row:     v.globalRow,
		mask:    v.globalMask,
	}, position, true
}

func (v IndexTermLeafView) globalDirectLayout() (
	kind byte,
	base uint32,
	position, bytesPerPosting int,
	ok bool,
) {
	kind = indexTermLeafGlobalDirectKind(v.flags)
	if kind == indexTermLeafNoDirectBlock {
		return 0, 0, 0, 0, false
	}
	return kind, v.globalBase, int(v.globalPayloadAt),
		int(v.globalStride), true
}

func openIndexTermLeafDirectBlock(
	encoded []byte,
	position int,
	count uint16,
) (IndexTermLeafDirectBlockView, bool) {
	kind := encoded[position]
	if isIndexTermLeafBP128Block(kind) {
		return openIndexTermLeafBP128Block(encoded, position, count), true
	}
	if !isIndexTermLeafDirectBlock(kind) {
		return IndexTermLeafDirectBlockView{}, false
	}
	base, n := trustedTermPostingUvarint(encoded[position+1:])
	position += 1 + n
	bytesPerPosting := 2
	chunk := uint8(0)
	switch kind {
	case indexTermLeafDirectN1Contiguous:
		bytesPerPosting = 9
	case indexTermLeafDirectN2Contiguous:
		bytesPerPosting = 18
	case indexTermLeafDirectN1SameChunk:
		chunk = encoded[position]
		position++
		position += indexTermLeafAlign8Padding(position)
		bytesPerPosting = 8
	case indexTermLeafDirect1SameRow:
		row := binary.LittleEndian.Uint16(encoded[position : position+2])
		return IndexTermLeafDirectBlockView{
			payload: encoded[position : position+2],
			base:    uint32(base), count: count, kind: kind, row: row,
		}, true
	case indexTermLeafDirectN1SameMask:
		chunk = encoded[position]
		mask := binary.LittleEndian.Uint64(encoded[position+1 : position+9])
		return IndexTermLeafDirectBlockView{
			payload: encoded[position : position+9],
			base:    uint32(base), count: count, kind: kind,
			chunk: chunk, mask: mask,
		}, true
	}
	end := position + int(count)*bytesPerPosting
	return IndexTermLeafDirectBlockView{
		payload: encoded[position:end:end],
		base:    uint32(base),
		count:   count,
		kind:    kind,
		chunk:   chunk,
	}, true
}

func (v IndexTermLeafView) lowerBound(key []byte) int {
	low, high := 0, int(v.termCount)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if v.compareKeyAt(middle, key) >= 0 {
			high = middle
		} else {
			low = middle + 1
		}
	}
	return low
}

func (v IndexTermLeafView) compareKeyAt(index int, key []byte) int {
	if v.descriptorAt == 0 {
		return v.compareLongKeyAt(index, key)
	}
	const commonKeyScratch = 256
	restart := index - index%IndexTermLeafRestartInterval
	for i := restart; i <= index; i++ {
		record := v.descriptor(i)
		if binary.LittleEndian.Uint16(record[4:6]) > commonKeyScratch {
			return v.compareLongKeyAt(index, key)
		}
	}
	var scratch [commonKeyScratch]byte
	candidate, ok := v.reconstructKey(index, scratch[:0])
	if !ok {
		return 1
	}
	return bytes.Compare(candidate, key)
}

// exactKeyAt verifies one accelerator candidate without materializing its
// front-coded key. Every key in a restart block references the restart key
// directly, so a hit is exactly two bounded byte comparisons.
func (v *IndexTermLeafView) exactKeyAt(index int, key []byte) bool {
	if index < 0 || index >= int(v.termCount) {
		return false
	}
	record := v.descriptor(index)
	keyLength := int(binary.LittleEndian.Uint16(record[4:6]))
	if len(key) != keyLength {
		return false
	}
	restart := index - index%IndexTermLeafRestartInterval
	if index == restart {
		suffixAt := int(binary.LittleEndian.Uint16(record[0:2]))
		return bytes.Equal(
			key,
			v.encoded[int(v.keyAt)+suffixAt:int(v.keyAt)+suffixAt+keyLength],
		)
	}
	return v.exactNonRestartKeyAt(key, record, restart)
}

// Keeping non-restart decoding out of exactKeyAt lets the dominant restart
// probe inline into the fused equality path as one complete bytes comparison.
func (v *IndexTermLeafView) exactNonRestartKeyAt(
	key, record []byte,
	restart int,
) bool {
	keyLength := len(key)
	restartRecord := v.descriptor(restart)
	restartAt := int(binary.LittleEndian.Uint16(restartRecord[0:2]))
	restartLength := int(binary.LittleEndian.Uint16(restartRecord[4:6]))
	shared := int(binary.LittleEndian.Uint16(record[6:8]))
	suffixAt := int(binary.LittleEndian.Uint16(record[0:2]))
	suffixLength := int(binary.LittleEndian.Uint16(record[8:10]))
	if shared > restartLength || shared+suffixLength != keyLength {
		return false
	}
	suffix := v.encoded[int(v.keyAt)+suffixAt : int(v.keyAt)+suffixAt+suffixLength]
	switch suffixLength {
	case 0:
	case 1:
		if key[shared] != suffix[0] {
			return false
		}
	case 2:
		if binary.LittleEndian.Uint16(key[shared:]) !=
			binary.LittleEndian.Uint16(suffix) {
			return false
		}
	case 4:
		if binary.LittleEndian.Uint32(key[shared:]) !=
			binary.LittleEndian.Uint32(suffix) {
			return false
		}
	case 8:
		if binary.LittleEndian.Uint64(key[shared:]) !=
			binary.LittleEndian.Uint64(suffix) {
			return false
		}
	default:
		if !bytes.Equal(key[shared:], suffix) {
			return false
		}
	}
	return bytes.Equal(
		key[:shared],
		v.encoded[int(v.keyAt)+restartAt:int(v.keyAt)+restartAt+shared],
	)
}

// Keeping the uncommon maximum-key scratch in a separate frame prevents every
// ordinary equality probe from clearing four KiB merely because the format
// admits a four-KiB canonical tuple.
func (v IndexTermLeafView) compareLongKeyAt(index int, key []byte) int {
	var scratch [IndexTermMaxKeyBytes]byte
	candidate, ok := v.reconstructKey(index, scratch[:0])
	if !ok {
		return 1
	}
	return bytes.Compare(candidate, key)
}
