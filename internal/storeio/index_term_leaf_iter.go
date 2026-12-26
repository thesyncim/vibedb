package storeio

import (
	"encoding/binary"
	"math/bits"
)

// Len returns how many terms are left.
func (it *IndexTermLeafIterator) Len() int { return int(it.end - it.next) }

func (it *IndexTermLeafIterator) Next() (
	key []byte,
	match IndexTermLeafMatch,
	ok bool,
) {
	if it == nil || it.next >= it.end {
		return nil, IndexTermLeafMatch{}, false
	}
	index := int(it.next)
	if it.leaf.descriptorAt == 0 {
		if !it.haveKey {
			key, ok = it.leaf.reconstructKey(index, it.key[:0])
			if !ok {
				return nil, IndexTermLeafMatch{}, false
			}
			it.haveKey = true
			it.prevLen = uint16(len(key))
			it.densePrefix = binary.LittleEndian.Uint16(it.leaf.encoded[10:])
			it.denseMidLen = binary.LittleEndian.Uint16(it.leaf.encoded[12:])
			it.denseRadix = it.leaf.encoded[22]
			it.denseBitmap = it.leaf.encoded[23] != 0
		} else {
			if it.denseRadix == 0 {
				copy(it.key[it.densePrefix:], it.leaf.denseMiddle(index))
			} else {
				start := indexTermLeafHeaderBytes + int(it.prevLen)
				ordinal := uint32(index)
				if it.denseBitmap {
					ordinal = denseSelect(it.leaf.encoded[start+int(it.denseRadix):it.leaf.postingAt], index)
				}
				x := binary.LittleEndian.Uint32(it.leaf.encoded[24:]) + ordinal
				radix := uint32(it.denseRadix)
				for i := int(it.densePrefix) + int(it.denseMidLen) - 1; i >= int(it.densePrefix); i-- {
					it.key[i] = it.leaf.encoded[start+int(x%radix)]
					x /= radix
				}
			}
			key = it.key[:it.prevLen]
		}
		it.next++
		return key, IndexTermLeafMatch{leaf: it.leaf, first: uint16(index), count: 1}, true
	}
	if it.haveKey && index%IndexTermLeafRestartInterval != 0 {
		record := it.leaf.descriptor(index)
		suffixAt := int(binary.LittleEndian.Uint16(record[0:2]))
		keyLength := int(binary.LittleEndian.Uint16(record[4:6]))
		shared := int(binary.LittleEndian.Uint16(record[6:8]))
		suffixLength := int(binary.LittleEndian.Uint16(record[8:10]))
		if shared > int(it.prevLen) || shared+suffixLength != keyLength || keyLength > len(it.key) {
			return nil, IndexTermLeafMatch{}, false
		}
		keys := it.leaf.encoded[int(it.leaf.keyAt):]
		copy(it.key[shared:keyLength], keys[suffixAt:suffixAt+suffixLength])
		key = it.key[:keyLength]
		it.prevLen = uint16(keyLength)
		match = IndexTermLeafMatch{
			leaf:  it.leaf,
			first: binary.LittleEndian.Uint16(record[2:4]),
			count: binary.LittleEndian.Uint16(record[10:12]),
		}
		it.next++
		return key, match, true
	}
	key, ok = it.leaf.reconstructKey(index, it.key[:0])
	if !ok {
		return nil, IndexTermLeafMatch{}, false
	}
	it.haveKey = true
	it.prevLen = uint16(len(key))
	record := it.leaf.descriptor(index)
	match = IndexTermLeafMatch{
		leaf:  it.leaf,
		first: binary.LittleEndian.Uint16(record[2:4]),
		count: binary.LittleEndian.Uint16(record[10:12]),
	}
	it.next++
	return key, match, true
}

func (m IndexTermLeafMatch) Len() int { return int(m.count) }

func (m IndexTermLeafMatch) Iterator() IndexTermLeafPostingIterator {
	if m.leaf.flags != 0 || m.leaf.descriptorAt == 0 {
		return m.iteratorDirect()
	}
	return IndexTermLeafPostingIterator{
		leaf: m.leaf, position: int(m.leaf.postingAt) + int(m.first),
		remaining: m.count,
	}
}

func (m IndexTermLeafMatch) iteratorDirect() IndexTermLeafPostingIterator {
	v := m.leaf
	idx := int(m.first)
	if v.descriptorAt == 0 {
		if idx >= 0 && idx < int(v.termCount) {
			pos := v.densePosition(idx)
			return IndexTermLeafPostingIterator{
				leaf: v, remaining: 1,
				sequenceKind: indexTermLeafDirect1SameRow,
				sequenceTile: uint32(pos >> 6),
				sequenceRow:  uint16(pos & 63),
			}
		}
	} else if idx >= 0 && idx < int(v.termCount) {
		if kind := indexTermLeafGlobalDirectKind(v.flags); kind != indexTermLeafNoDirectBlock {
			position := int(v.globalPayloadAt)
			if kind != indexTermLeafDirect1SameRow && kind != indexTermLeafDirectN1SameMask {
				position += idx * int(v.globalStride)
			}
			return IndexTermLeafPostingIterator{
				leaf: v, position: position, remaining: 1,
				sequenceKind: kind, sequenceTile: v.globalBase + uint32(idx),
				sequenceChunk: v.globalChunk, sequenceRow: v.globalRow,
				sequenceMask: v.globalMask,
			}
		}
	}
	return IndexTermLeafPostingIterator{
		leaf: v, position: int(v.postingAt) + idx,
		remaining: m.count,
	}
}

// MaskIterator is the preferred equality hot path when the consumer needs
// masks rather than posting metadata.
func (m IndexTermLeafMatch) MaskIterator() IndexTermLeafAggregateIterator {
	if m.leaf.flags != 0 || m.leaf.descriptorAt == 0 {
		return m.maskIteratorDirect()
	}
	return IndexTermLeafAggregateIterator{
		leaf: m.leaf, position: int(m.leaf.postingAt) + int(m.first),
		remaining: m.count,
	}
}

func (m IndexTermLeafMatch) maskIteratorDirect() IndexTermLeafAggregateIterator {
	v := m.leaf
	idx := int(m.first)
	if v.descriptorAt == 0 {
		if idx >= 0 && idx < int(v.termCount) {
			pos := v.densePosition(idx)
			return IndexTermLeafAggregateIterator{
				leaf: v, remaining: 1,
				sequenceKind: indexTermLeafDirect1SameRow,
				sequenceTile: uint32(pos >> 6),
				sequenceRow:  uint16(pos & 63),
			}
		}
	} else if idx >= 0 && idx < int(v.termCount) {
		if kind := indexTermLeafGlobalDirectKind(v.flags); kind != indexTermLeafNoDirectBlock {
			position := int(v.globalPayloadAt)
			if kind != indexTermLeafDirect1SameRow && kind != indexTermLeafDirectN1SameMask {
				position += idx * int(v.globalStride)
			}
			return IndexTermLeafAggregateIterator{
				leaf: v, position: position, remaining: 1,
				sequenceKind: kind, sequenceTile: v.globalBase + uint32(idx),
				sequenceChunk: v.globalChunk, sequenceRow: v.globalRow,
				sequenceMask: v.globalMask,
			}
		}
	}
	return IndexTermLeafAggregateIterator{
		leaf: v, position: int(v.postingAt) + idx,
		remaining: m.count,
	}
}

func (m IndexTermLeafMatch) DirectBlock() (
	IndexTermLeafDirectBlockView,
	bool,
) {
	if m.leaf.flags != 0 || m.leaf.descriptorAt == 0 {
		return m.leaf.directBlockAt(int(m.first))
	}
	position := int(m.leaf.postingAt) + int(m.first)
	return openIndexTermLeafDirectBlock(
		m.leaf.encoded, position, m.count,
	)
}

func (it *IndexTermLeafDirectBlockIterator) Next() (
	tileID uint32,
	mask TermPostingMask,
	ok bool,
) {
	if it == nil || it.remaining == 0 {
		return 0, TermPostingMask{}, false
	}
	if it.haveBP {
		tile, m, _, more := it.bp.nextMask(it.payload)
		if !more {
			it.remaining = 0
			return 0, TermPostingMask{}, false
		}
		it.remaining--
		return tile, m, true
	}
	switch it.kind {
	case indexTermLeafDirect1Contiguous:
		row := int(binary.LittleEndian.Uint16(it.payload[:2]))
		it.payload = it.payload[2:]
		tile := it.tile
		it.tile++
		it.remaining--
		return tile, TermPostingMask{
			Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
		}, true
	case indexTermLeafDirect1SameRow:
		row := int(it.row)
		tile := it.tile
		it.tile++
		it.remaining--
		return tile, TermPostingMask{
			Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
		}, true
	case indexTermLeafDirectN1Contiguous:
		record := it.payload[:9]
		it.payload = it.payload[9:]
		tile := it.tile
		it.tile++
		it.remaining--
		return tile, TermPostingMask{
			Chunk: record[0], Bits: binary.LittleEndian.Uint64(record[1:9]),
		}, true
	case indexTermLeafDirectN1SameChunk:
		mask := binary.LittleEndian.Uint64(it.payload[:8])
		it.payload = it.payload[8:]
		tile := it.tile
		it.tile++
		it.remaining--
		return tile, TermPostingMask{Chunk: it.chunk, Bits: mask}, true
	case indexTermLeafDirectN1SameMask:
		tile := it.tile
		it.tile++
		it.remaining--
		return tile, TermPostingMask{Chunk: it.chunk, Bits: it.mask}, true
	case indexTermLeafDirectN2Contiguous:
		record := it.payload
		if !it.second {
			it.second = true
			return it.tile, TermPostingMask{
				Chunk: record[0], Bits: binary.LittleEndian.Uint64(record[1:9]),
			}, true
		}
		it.second = false
		it.payload = it.payload[18:]
		tile := it.tile
		it.tile++
		it.remaining--
		return tile, TermPostingMask{
			Chunk: record[9],
			Bits:  binary.LittleEndian.Uint64(record[10:18]),
		}, true
	default:
		return 0, TermPostingMask{}, false
	}
}

// Seek returns the first mask at or after target, skipping the postings
// before it without decoding them where the encoding allows. Targets must not
// decrease, and a returned mask is consumed.
func (it *IndexTermLeafAggregateIterator) Seek(target uint32) (
	tileID uint32, mask TermPostingMask, ok bool,
) {
	for {
		// The first Next opens a block.
		if it != nil && it.haveBP && it.pendingAt >= len(it.pending) && !it.haveAdaptive {
			return it.bp.seekMask(it.leaf.encoded, target)
		}
		tileID, mask, ok = it.Next()
		if !ok || tileID >= target {
			return tileID, mask, ok
		}
	}
}

func (it *IndexTermLeafAggregateIterator) Next() (
	tileID uint32,
	mask TermPostingMask,
	ok bool,
) {
	if it == nil {
		return 0, TermPostingMask{}, false
	}
	if it.sequenceKind == indexTermLeafDirect1SameRow && it.remaining != 0 {
		tile := it.sequenceTile
		it.sequenceTile++
		it.remaining--
		row := int(it.sequenceRow)
		return tile, TermPostingMask{
			Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
		}, true
	}
	if it.pendingAt < len(it.pending) {
		record := it.pending[it.pendingAt:]
		it.pendingAt += 9
		return it.pendingTile, TermPostingMask{
			Chunk: record[0], Bits: binary.LittleEndian.Uint64(record[1:9]),
		}, true
	}
	if it.haveAdaptive {
		if mask, ok := it.adaptive.Next(); ok {
			return it.pendingTile, mask, true
		}
		it.haveAdaptive = false
	}
	if it.haveBP {
		tile, mask, _, ok := it.bp.nextMask(it.leaf.encoded)
		if ok {
			return tile, mask, true
		}
		it.haveBP = false
		return 0, TermPostingMask{}, false
	}
	for it.remaining != 0 {
		if it.sequenceKind != 0 {
			tile := it.sequenceTile
			it.sequenceTile++
			it.remaining--
			switch it.sequenceKind {
			case indexTermLeafDirect1Contiguous:
				row := int(binary.LittleEndian.Uint16(
					it.leaf.encoded[it.position : it.position+2],
				))
				it.position += 2
				return tile, TermPostingMask{
					Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
				}, true
			case indexTermLeafDirect1SameRow:
				row := int(it.sequenceRow)
				return tile, TermPostingMask{
					Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
				}, true
			case indexTermLeafDirectN1Contiguous:
				record := it.leaf.encoded[it.position : it.position+9]
				it.position += 9
				return tile, TermPostingMask{
					Chunk: record[0],
					Bits:  binary.LittleEndian.Uint64(record[1:9]),
				}, true
			case indexTermLeafDirectN1SameChunk:
				mask := binary.LittleEndian.Uint64(
					it.leaf.encoded[it.position : it.position+8],
				)
				it.position += 8
				return tile, TermPostingMask{
					Chunk: it.sequenceChunk, Bits: mask,
				}, true
			case indexTermLeafDirectN1SameMask:
				return tile, TermPostingMask{
					Chunk: it.sequenceChunk, Bits: it.sequenceMask,
				}, true
			case indexTermLeafDirectN2Contiguous:
				it.pendingTile = tile
				it.pending = it.leaf.encoded[it.position : it.position+18]
				it.position += 18
				it.pendingAt = 9
				record := it.pending
				return tile, TermPostingMask{
					Chunk: record[0],
					Bits:  binary.LittleEndian.Uint64(record[1:9]),
				}, true
			}
		}
		// Direct records were fully admitted by Open. Decode their tiny trusted
		// shape in place so singleton/few-mask equality does not pay the
		// adaptive union decoder or construct an intermediate posting view.
		position := it.position
		kind := it.leaf.encoded[position]
		if isIndexTermLeafBP128Block(kind) {
			it.haveBP = true
			it.bp = newBP128IterCursor(it.leaf.encoded, position, int(it.remaining))
			it.remaining = 0
			tile, mask, _, ok := it.bp.nextMask(it.leaf.encoded)
			if !ok {
				it.haveBP = false
				return 0, TermPostingMask{}, false
			}
			return tile, mask, true
		}
		if isIndexTermLeafDirectBlock(kind) {
			base, n := trustedTermPostingUvarint(
				it.leaf.encoded[position+1 : int(it.leaf.dictionaryAt)],
			)
			it.sequenceKind = kind
			it.sequenceTile = uint32(base)
			it.position = position + 1 + n
			if kind == indexTermLeafDirect1SameRow {
				it.sequenceRow = binary.LittleEndian.Uint16(
					it.leaf.encoded[it.position : it.position+2],
				)
			} else if kind == indexTermLeafDirectN1SameMask {
				it.sequenceChunk = it.leaf.encoded[it.position]
				it.sequenceMask = binary.LittleEndian.Uint64(
					it.leaf.encoded[it.position+1 : it.position+9],
				)
			}
			continue
		}
		if kind == indexTermLeafDirect1 || kind == indexTermLeafDirectN {
			delta, n := trustedTermPostingUvarint(
				it.leaf.encoded[position+1 : int(it.leaf.dictionaryAt)],
			)
			tile := uint32(delta)
			if it.havePrevious {
				tile = it.previousTile + 1 + uint32(delta)
			}
			payloadAt := position + 1 + n
			it.previousTile = tile
			it.havePrevious = true
			it.remaining--
			if kind == indexTermLeafDirect1 {
				row := int(binary.LittleEndian.Uint16(
					it.leaf.encoded[payloadAt : payloadAt+2],
				))
				it.position = payloadAt + 2
				return tile, TermPostingMask{
					Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
				}, true
			}
			count := int(it.leaf.encoded[payloadAt])
			it.position = payloadAt + 1 + count*9
			it.pendingTile = tile
			it.pending = it.leaf.encoded[payloadAt+1 : it.position]
			it.pendingAt = 9
			record := it.pending
			return tile, TermPostingMask{
				Chunk: record[0], Bits: binary.LittleEndian.Uint64(record[1:9]),
			}, true
		}
		decoded, admitted := it.leaf.decodePosting(
			it.position, int(it.leaf.dictionaryAt),
			it.previousTile, it.havePrevious, true,
		)
		if !admitted {
			return 0, TermPostingMask{}, false
		}
		it.position = decoded.next
		it.previousTile = decoded.tileID
		it.havePrevious = true
		it.remaining--
		record, component := makeIndexTermLeafPostingNoID(
			decoded.tileID, decoded.rows, decoded.codec, decoded.payload,
		)
		it.pendingTile = decoded.tileID
		it.adaptive = TermPostingIterator{
			posting: record, component: component,
			live:  it.leaf.live(decoded.tileID),
			chunk: -1, previousRow: -1, pendingRow: -1,
		}
		it.haveAdaptive = true
		if mask, ok := it.adaptive.Next(); ok {
			return decoded.tileID, mask, true
		}
		it.haveAdaptive = false
	}
	return 0, TermPostingMask{}, false
}

func (it *IndexTermLeafPostingIterator) Next() (
	IndexTermLeafPostingView,
	bool,
) {
	if it == nil {
		return IndexTermLeafPostingView{}, false
	}
	if it.haveBP {
		tile, mask, rows, ok := it.bp.nextMask(it.leaf.encoded)
		if !ok {
			it.haveBP = false
			return IndexTermLeafPostingView{}, false
		}
		return IndexTermLeafPostingView{
			tileID: tile, rows: rows, kind: indexTermLeafDirect1BP128,
			bpMask: mask, live: it.leaf.live(tile),
		}, true
	}
	if it.remaining == 0 {
		return IndexTermLeafPostingView{}, false
	}
	if it.sequenceKind == 0 && isIndexTermLeafBP128Block(it.leaf.encoded[it.position]) {
		it.haveBP = true
		it.bp = newBP128IterCursor(it.leaf.encoded, it.position, int(it.remaining))
		it.remaining = 0
		tile, mask, rows, ok := it.bp.nextMask(it.leaf.encoded)
		if !ok {
			it.haveBP = false
			return IndexTermLeafPostingView{}, false
		}
		return IndexTermLeafPostingView{
			tileID: tile, rows: rows, kind: indexTermLeafDirect1BP128,
			bpMask: mask, live: it.leaf.live(tile),
		}, true
	}
	if it.sequenceKind == 0 &&
		isIndexTermLeafDirectBlock(it.leaf.encoded[it.position]) {
		base, n := trustedTermPostingUvarint(
			it.leaf.encoded[it.position+1 : int(it.leaf.dictionaryAt)],
		)
		it.sequenceKind = it.leaf.encoded[it.position]
		it.sequenceTile = uint32(base)
		it.position += 1 + n
		if it.sequenceKind == indexTermLeafDirect1SameRow {
			it.sequenceRow = binary.LittleEndian.Uint16(
				it.leaf.encoded[it.position : it.position+2],
			)
		} else if it.sequenceKind == indexTermLeafDirectN1SameMask {
			it.sequenceChunk = it.leaf.encoded[it.position]
			it.sequenceMask = binary.LittleEndian.Uint64(
				it.leaf.encoded[it.position+1 : it.position+9],
			)
		}
	}
	if it.sequenceKind != 0 {
		result := IndexTermLeafPostingView{
			tileID: it.sequenceTile, kind: it.sequenceKind,
		}
		switch it.sequenceKind {
		case indexTermLeafDirect1Contiguous:
			result.rows = 1
			result.direct = it.leaf.encoded[it.position : it.position+2]
			it.position += 2
		case indexTermLeafDirect1SameRow:
			result.rows = 1
			result.directRow = it.sequenceRow
		case indexTermLeafDirectN1Contiguous:
			result.direct = it.leaf.encoded[it.position : it.position+9]
			result.rows = uint16(bits.OnesCount64(
				binary.LittleEndian.Uint64(result.direct[1:9]),
			))
			it.position += 9
		case indexTermLeafDirectN1SameChunk:
			result.direct = it.leaf.encoded[it.position : it.position+8]
			result.directChunk = it.sequenceChunk
			result.rows = uint16(bits.OnesCount64(
				binary.LittleEndian.Uint64(result.direct),
			))
			it.position += 8
		case indexTermLeafDirectN1SameMask:
			result.direct = it.leaf.encoded[it.position : it.position+9]
			result.rows = uint16(bits.OnesCount64(it.sequenceMask))
		case indexTermLeafDirectN2Contiguous:
			result.direct = it.leaf.encoded[it.position : it.position+18]
			result.rows = uint16(
				bits.OnesCount64(binary.LittleEndian.Uint64(result.direct[1:9])) +
					bits.OnesCount64(binary.LittleEndian.Uint64(result.direct[10:18])),
			)
			it.position += 18
		}
		it.sequenceTile++
		it.remaining--
		return result, true
	}
	decoded, ok := it.leaf.decodePosting(
		it.position, it.postingEnd(), it.previousTile, it.havePrevious, true,
	)
	if !ok {
		return IndexTermLeafPostingView{}, false
	}
	result := IndexTermLeafPostingView{
		tileID: decoded.tileID, rows: decoded.rows, kind: decoded.kind,
		direct: decoded.direct, live: it.leaf.live(decoded.tileID),
	}
	if decoded.kind == indexTermLeafAdaptiveInline ||
		decoded.kind == indexTermLeafAdaptiveDictionary {
		result.adaptive, result.component = makeIndexTermLeafPostingNoID(
			decoded.tileID, decoded.rows, decoded.codec, decoded.payload,
		)
	}
	it.position = decoded.next
	it.previousTile = decoded.tileID
	it.havePrevious = true
	it.remaining--
	return result, true
}

func (p IndexTermLeafPostingView) TileID() uint32 { return p.tileID }
func (p IndexTermLeafPostingView) Rows() uint16   { return p.rows }

func (p IndexTermLeafPostingView) Iterator() IndexTermLeafMaskIterator {
	switch p.kind {
	case indexTermLeafDirect1, indexTermLeafDirect1Contiguous,
		indexTermLeafDirect1SameRow:
		row := int(p.directRow)
		if p.kind != indexTermLeafDirect1SameRow {
			row = int(binary.LittleEndian.Uint16(p.direct))
		}
		return IndexTermLeafMaskIterator{
			kind: p.kind, haveOne: true,
			one: TermPostingMask{
				Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63),
			},
		}
	case indexTermLeafDirectN:
		return IndexTermLeafMaskIterator{kind: p.kind, direct: p.direct[1:]}
	case indexTermLeafDirectN1Contiguous,
		indexTermLeafDirectN2Contiguous:
		return IndexTermLeafMaskIterator{kind: p.kind, direct: p.direct}
	case indexTermLeafDirectN1SameChunk:
		return IndexTermLeafMaskIterator{
			kind: p.kind, haveOne: true,
			one: TermPostingMask{
				Chunk: p.directChunk,
				Bits:  binary.LittleEndian.Uint64(p.direct),
			},
		}
	case indexTermLeafDirectN1SameMask:
		return IndexTermLeafMaskIterator{
			kind: p.kind, haveOne: true,
			one: TermPostingMask{
				Chunk: p.direct[0],
				Bits:  binary.LittleEndian.Uint64(p.direct[1:9]),
			},
		}
	case indexTermLeafDirect1BP128, indexTermLeafDirectN1BP128:
		return IndexTermLeafMaskIterator{
			kind: p.kind, haveOne: true, one: p.bpMask,
		}
	default:
		return IndexTermLeafMaskIterator{
			kind: p.kind,
			adaptive: TermPostingIterator{
				posting: p.adaptive, component: p.component, live: p.live,
				chunk: -1, previousRow: -1, pendingRow: -1,
			},
		}
	}
}

func (it *IndexTermLeafMaskIterator) Next() (TermPostingMask, bool) {
	if it == nil {
		return TermPostingMask{}, false
	}
	switch it.kind {
	case indexTermLeafDirect1, indexTermLeafDirect1Contiguous,
		indexTermLeafDirect1SameRow:
		if !it.haveOne {
			return TermPostingMask{}, false
		}
		it.haveOne = false
		return it.one, true
	case indexTermLeafDirectN1SameChunk:
		if !it.haveOne {
			return TermPostingMask{}, false
		}
		it.haveOne = false
		return it.one, true
	case indexTermLeafDirectN1SameMask,
		indexTermLeafDirect1BP128, indexTermLeafDirectN1BP128:
		if !it.haveOne {
			return TermPostingMask{}, false
		}
		it.haveOne = false
		return it.one, true
	case indexTermLeafDirectN:
		if it.position >= len(it.direct) {
			return TermPostingMask{}, false
		}
		record := it.direct[it.position:]
		it.position += 9
		return TermPostingMask{
			Chunk: record[0], Bits: binary.LittleEndian.Uint64(record[1:9]),
		}, true
	case indexTermLeafDirectN1Contiguous,
		indexTermLeafDirectN2Contiguous:
		if it.position >= len(it.direct) {
			return TermPostingMask{}, false
		}
		record := it.direct[it.position:]
		it.position += 9
		return TermPostingMask{
			Chunk: record[0], Bits: binary.LittleEndian.Uint64(record[1:9]),
		}, true
	default:
		return it.adaptive.Next()
	}
}

func (it *IndexTermLeafPostingIterator) postingEnd() int {
	if it.remaining == 0 {
		return it.position
	}
	// The iterator operates on an already admitted stream; dictionaryAt is a
	// safe broad bound and remaining prevents crossing into the next term.
	return int(it.leaf.dictionaryAt)
}
