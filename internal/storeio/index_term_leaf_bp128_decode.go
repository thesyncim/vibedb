package storeio

import (
	"encoding/binary"
	"math/bits"
)

func (v IndexTermLeafView) admitBP128Block(position, end, count int) bool {
	if count < 2 || position+4 > end {
		return false
	}
	kind := v.encoded[position]
	position++
	base, n := canonicalTermPostingUvarint(v.encoded[position:end])
	if n <= 0 || base > uint64(^uint32(0)) {
		return false
	}
	position += n
	if position+2 > end {
		return false
	}
	tileBW := v.encoded[position]
	meta := v.encoded[position+1]
	position += 2
	// tileBW == 0 means contiguous (must use Direct1Contiguous / DirectN1Contiguous).
	if tileBW == 0 || tileBW > 32 {
		return false
	}
	deltaBytes := bp128PackedBytes(count-1, tileBW)
	if position+deltaBytes > end {
		return false
	}
	deltaSrc := v.encoded[position : position+deltaBytes]
	if !bp128ValidatePadding(deltaSrc, count-1, tileBW) {
		return false
	}
	position += deltaBytes

	// Validate canonical tileBW and uint32 tileID monotonicity without heap
	// allocation using a 128-entry stack buffer.
	var batch [128]uint32
	var maxDelta uint32
	prevTile := uint64(base)
	uvarintBytes := 1 + indexTermLeafUvarintBytes(base)
	for off := 0; off < count-1; off += len(batch) {
		chunk := min(len(batch), count-1-off)
		bp128UnpackSlice(deltaSrc, batch[:chunk], off, chunk, tileBW)
		for i := range chunk {
			d := batch[i]
			if d > maxDelta {
				maxDelta = d
			}
			prevTile += 1 + uint64(d)
			if prevTile > uint64(^uint32(0)) {
				return false
			}
			uvarintBytes += 1 + indexTermLeafUvarintBytes(uint64(d))
		}
	}
	if bp128BitWidth(maxDelta) != tileBW {
		return false
	}

	if kind == indexTermLeafDirect1BP128 {
		rowBW := meta
		if rowBW > 12 || position+2 > end {
			return false
		}
		minRow := binary.LittleEndian.Uint16(v.encoded[position : position+2])
		position += 2
		if int(minRow) >= TermPostingTileRows {
			return false
		}
		rowBytes := bp128PackedBytes(count, rowBW)
		if position+rowBytes != end {
			return false
		}
		rowSrc := v.encoded[position : position+rowBytes]
		if !bp128ValidatePadding(rowSrc, count, rowBW) {
			return false
		}
		// Total equivalent uvarint bytes: each Direct1 adds 2 row bytes.
		if bp128Direct1Size(uint32(base), count, tileBW, rowBW) >= uvarintBytes+count*2 {
			return false
		}

		// Verify canonical rowBW and liveness of every (tileID, row).
		var maxRowOff uint32
		var rowBatch [128]uint32
		tile := uint32(base)
		for off := 0; off < count; off += len(batch) {
			chunk := min(len(batch), count-off)
			if off == 0 {
				batch[0] = 0
				if chunk > 1 {
					bp128UnpackSlice(deltaSrc, batch[1:chunk], 0, chunk-1, tileBW)
				}
			} else {
				bp128UnpackSlice(deltaSrc, batch[:chunk], off-1, chunk, tileBW)
			}
			if rowBW > 0 {
				bp128UnpackSlice(rowSrc, rowBatch[:chunk], off, chunk, rowBW)
			} else {
				clear(rowBatch[:chunk])
			}
			for i := range chunk {
				if off+i > 0 {
					tile += 1 + batch[i]
				}
				rOff := rowBatch[i]
				if rOff > maxRowOff {
					maxRowOff = rOff
				}
				row := int(minRow) + int(rOff)
				if row >= TermPostingTileRows {
					return false
				}
				live := v.live(tile)
				if live == nil || live[row>>6]&(uint64(1)<<uint(row&63)) == 0 {
					return false
				}
			}
		}
		return bp128BitWidth(maxRowOff) == rowBW
	}

	// indexTermLeafDirectN1BP128
	flags := meta
	if flags&^bp128KnownFlags != 0 {
		return false
	}
	sameChunk := flags&bp128FlagSameChunk != 0
	sameMask := flags&bp128FlagSameMask != 0
	if sameMask && !sameChunk {
		return false
	}
	chunkBytes := count
	if sameChunk {
		chunkBytes = 1
	}
	maskBytes := count * 8
	if sameMask {
		maskBytes = 8
	}
	if position+chunkBytes+maskBytes != end {
		return false
	}
	chunks := v.encoded[position : position+chunkBytes]
	masks := v.encoded[position+chunkBytes : end]
	if bp128DirectN1Size(uint32(base), count, tileBW, flags) >= uvarintBytes+count*10 {
		return false
	}

	firstChunk := int(chunks[0])
	firstMask := binary.LittleEndian.Uint64(masks[0:8])
	allSameChunk := true
	allSameMask := true
	tile := uint32(base)
	for off := 0; off < count; off += len(batch) {
		chunk := min(len(batch), count-off)
		if off == 0 {
			batch[0] = 0
			if chunk > 1 {
				bp128UnpackSlice(deltaSrc, batch[1:chunk], 0, chunk-1, tileBW)
			}
		} else {
			bp128UnpackSlice(deltaSrc, batch[:chunk], off-1, chunk, tileBW)
		}
		for i := range chunk {
			idx := off + i
			if idx > 0 {
				tile += 1 + batch[i]
			}
			ch := firstChunk
			if !sameChunk {
				ch = int(chunks[idx])
				if ch != firstChunk {
					allSameChunk = false
				}
			}
			m := firstMask
			if !sameMask {
				m = binary.LittleEndian.Uint64(masks[idx*8 : idx*8+8])
				if ch != firstChunk || m != firstMask {
					allSameMask = false
				}
			}
			if ch >= TermPostingTileChunks || bits.OnesCount64(m) <= 1 {
				return false
			}
			live := v.live(tile)
			if live == nil || m&^live[ch] != 0 {
				return false
			}
		}
	}
	if !sameChunk && allSameChunk {
		return false
	}
	if !sameMask && allSameMask {
		return false
	}
	return true
}

// isCanonicalBP128Candidate returns true if an uncompressed fallback list of
// all-Direct1 or all-DirectN1 postings would have been strictly smaller as a
// BP128 block (enforcing unique canonical serialization in OpenIndexTermLeaf).
func isCanonicalBP128Candidate(
	baseTile uint32,
	count int,
	allDirect1, allDirectN1 bool,
	maxTileDelta uint32,
	minRow, maxRow uint16,
	sameChunk, sameMask bool,
	uvarintBytes int,
) bool {
	if count < 2 || maxTileDelta == 0 {
		return false
	}
	tileBW := bp128BitWidth(maxTileDelta)
	if allDirect1 {
		rowBW := bp128BitWidth(uint32(maxRow - minRow))
		return bp128Direct1Size(baseTile, count, tileBW, rowBW) < uvarintBytes
	}
	if allDirectN1 {
		var flags byte
		if sameChunk {
			flags |= bp128FlagSameChunk
		}
		if sameMask {
			flags |= bp128FlagSameMask
		}
		return bp128DirectN1Size(baseTile, count, tileBW, flags) < uvarintBytes
	}
	return false
}

// bp128DirectBlockHeader parses an already-admitted BP128 block header.
type bp128DirectBlockHeader struct {
	kind     byte
	baseTile uint32
	tileBW   uint8
	rowBW    uint8
	flags    byte
	minRow   uint16
	deltaSrc []byte
	rowSrc   []byte
	chunks   []byte
	masks    []byte
}

func parseTrustedBP128Block(encoded []byte, position, count int) bp128DirectBlockHeader {
	kind := encoded[position]
	position++
	base, n := trustedTermPostingUvarint(encoded[position:])
	position += n
	tileBW := encoded[position]
	meta := encoded[position+1]
	position += 2
	deltaBytes := bp128PackedBytes(count-1, tileBW)
	h := bp128DirectBlockHeader{
		kind:     kind,
		baseTile: uint32(base),
		tileBW:   tileBW,
		deltaSrc: encoded[position : position+deltaBytes],
	}
	position += deltaBytes
	if kind == indexTermLeafDirect1BP128 {
		h.rowBW = meta
		h.minRow = binary.LittleEndian.Uint16(encoded[position : position+2])
		position += 2
		rowBytes := bp128PackedBytes(count, h.rowBW)
		h.rowSrc = encoded[position : position+rowBytes]
		return h
	}
	h.flags = meta
	if h.flags&bp128FlagSameChunk != 0 {
		h.chunks = encoded[position : position+1]
		position++
	} else {
		h.chunks = encoded[position : position+count]
		position += count
	}
	if h.flags&bp128FlagSameMask != 0 {
		h.masks = encoded[position : position+8]
	} else {
		h.masks = encoded[position : position+count*8]
	}
	return h
}

// ForEachBP128 invokes fn in ascending tile order using caller-supplied
// pointer-free scratch buffers (0 B/0 allocs warm, full 128-wide SIMD unpack).
// Returns false if b is not a BP128 block.
func (b IndexTermLeafDirectBlockView) ForEachBP128(
	tileScratch, rowScratch *[128]uint32,
	fn func(tileID uint32, mask TermPostingMask) bool,
) bool {
	if !isIndexTermLeafBP128Block(b.kind) || b.count == 0 {
		return false
	}
	count := int(b.count)
	h := parseTrustedBP128Block(b.payload, 0, count)
	tile := h.baseTile
	if h.kind == indexTermLeafDirect1BP128 {
		for off := 0; off < count; off += 128 {
			chunk := min(128, count-off)
			if off == 0 {
				tileScratch[0] = 0
				if chunk > 1 {
					bp128UnpackSlice(h.deltaSrc, tileScratch[1:chunk], 0, chunk-1, h.tileBW)
				}
			} else {
				bp128UnpackSlice(h.deltaSrc, tileScratch[:chunk], off-1, chunk, h.tileBW)
			}
			if h.rowBW > 0 {
				bp128UnpackSlice(h.rowSrc, rowScratch[:chunk], off, chunk, h.rowBW)
				for i := range chunk {
					if off+i > 0 {
						tile += 1 + tileScratch[i]
					}
					row := int(h.minRow) + int(rowScratch[i])
					if !fn(tile, TermPostingMask{Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63)}) {
						return true
					}
				}
			} else {
				sameMask := TermPostingMask{Chunk: uint8(h.minRow >> 6), Bits: uint64(1) << uint(h.minRow&63)}
				for i := range chunk {
					if off+i > 0 {
						tile += 1 + tileScratch[i]
					}
					if !fn(tile, sameMask) {
						return true
					}
				}
			}
		}
		return true
	}

	sameChunk := h.flags&bp128FlagSameChunk != 0
	sameMask := h.flags&bp128FlagSameMask != 0
	sharedChunk := h.chunks[0]
	var sharedMask uint64
	if sameMask {
		sharedMask = binary.LittleEndian.Uint64(h.masks[0:8])
	}
	for off := 0; off < count; off += 128 {
		chunk := min(128, count-off)
		if off == 0 {
			tileScratch[0] = 0
			if chunk > 1 {
				bp128UnpackSlice(h.deltaSrc, tileScratch[1:chunk], 0, chunk-1, h.tileBW)
			}
		} else {
			bp128UnpackSlice(h.deltaSrc, tileScratch[:chunk], off-1, chunk, h.tileBW)
		}
		switch {
		case sameMask:
			pm := TermPostingMask{Chunk: sharedChunk, Bits: sharedMask}
			for i := range chunk {
				if off+i > 0 {
					tile += 1 + tileScratch[i]
				}
				if !fn(tile, pm) {
					return true
				}
			}
		case sameChunk:
			for i := range chunk {
				idx := off + i
				if idx > 0 {
					tile += 1 + tileScratch[i]
				}
				if !fn(tile, TermPostingMask{Chunk: sharedChunk, Bits: binary.LittleEndian.Uint64(h.masks[idx*8 : idx*8+8])}) {
					return true
				}
			}
		default:
			for i := range chunk {
				idx := off + i
				if idx > 0 {
					tile += 1 + tileScratch[i]
				}
				if !fn(tile, TermPostingMask{Chunk: h.chunks[idx], Bits: binary.LittleEndian.Uint64(h.masks[idx*8 : idx*8+8])}) {
					return true
				}
			}
		}
	}
	return true
}

func openIndexTermLeafBP128Block(encoded []byte, position int, count uint16) IndexTermLeafDirectBlockView {
	h := parseTrustedBP128Block(encoded, position, int(count))
	var end int
	if h.kind == indexTermLeafDirect1BP128 {
		// end = start of rowSrc + len(rowSrc)
		baseEnd := position + 1 + indexTermLeafUvarintBytes(uint64(h.baseTile)) + 2 + len(h.deltaSrc) + 2
		end = baseEnd + len(h.rowSrc)
	} else {
		baseEnd := position + 1 + indexTermLeafUvarintBytes(uint64(h.baseTile)) + 2 + len(h.deltaSrc)
		end = baseEnd + len(h.chunks) + len(h.masks)
	}
	return IndexTermLeafDirectBlockView{
		payload: encoded[position:end:end],
		base:    h.baseTile,
		count:   count,
		kind:    h.kind,
	}
}

// bp128IterCursor streams an admitted BP128 posting block in pointer-free
// (noscan) L1-resident batches of bp128IterBatch elements with 0 B/0 allocs warm.
type bp128IterCursor struct {
	deltas    [bp128IterBatch]uint32
	rows      [bp128IterBatch]uint32
	deltaOff  uint32
	rowOff    uint32
	chunksOff uint32
	masksOff  uint32
	tile      uint32
	idx       int32
	count     int32
	bufPos    uint8
	bufLen    uint8
	kind      byte
	tileBW    uint8
	rowBW     uint8
	flags     byte
	minRow    uint16
}

func newBP128IterCursor(encoded []byte, position, count int) bp128IterCursor {
	kind := encoded[position]
	pos := position + 1
	base, n := trustedTermPostingUvarint(encoded[pos:])
	pos += n
	tileBW := encoded[pos]
	meta := encoded[pos+1]
	pos += 2
	deltaOff := uint32(pos)
	pos += bp128PackedBytes(count-1, tileBW)
	c := bp128IterCursor{
		deltaOff: deltaOff,
		tile:     uint32(base),
		count:    int32(count),
		kind:     kind,
		tileBW:   tileBW,
	}
	if kind == indexTermLeafDirect1BP128 {
		c.rowBW = meta
		c.minRow = binary.LittleEndian.Uint16(encoded[pos : pos+2])
		c.rowOff = uint32(pos + 2)
		return c
	}
	c.flags = meta
	c.chunksOff = uint32(pos)
	if c.flags&bp128FlagSameChunk != 0 {
		pos++
	} else {
		pos += count
	}
	c.masksOff = uint32(pos)
	return c
}

func (c *bp128IterCursor) refill(encoded []byte) {
	chunk := min(bp128IterBatch, int(c.count-c.idx))
	deltaEnd := int(c.deltaOff) + bp128PackedBytes(int(c.count)-1, c.tileBW)
	deltaSrc := encoded[c.deltaOff:deltaEnd]
	if c.idx == 0 {
		c.deltas[0] = 0
		if chunk > 1 {
			bp128UnpackSlice(deltaSrc, c.deltas[1:chunk], 0, chunk-1, c.tileBW)
		}
	} else {
		bp128UnpackSlice(deltaSrc, c.deltas[:chunk], int(c.idx)-1, chunk, c.tileBW)
	}
	if c.kind == indexTermLeafDirect1BP128 {
		if c.rowBW > 0 {
			rowEnd := int(c.rowOff) + bp128PackedBytes(int(c.count), c.rowBW)
			bp128UnpackSlice(encoded[c.rowOff:rowEnd], c.rows[:chunk], int(c.idx), chunk, c.rowBW)
		} else {
			clear(c.rows[:chunk])
		}
	}
	c.bufPos = 0
	c.bufLen = uint8(chunk)
}

func (c *bp128IterCursor) nextMask(encoded []byte) (tileID uint32, mask TermPostingMask, rows uint16, ok bool) {
	if c.idx >= c.count {
		return 0, TermPostingMask{}, 0, false
	}
	if c.bufPos >= c.bufLen {
		c.refill(encoded)
	}
	if c.idx > 0 {
		c.tile += 1 + c.deltas[c.bufPos]
	}
	tileID = c.tile
	if c.kind == indexTermLeafDirect1BP128 {
		row := int(c.minRow) + int(c.rows[c.bufPos])
		mask = TermPostingMask{Chunk: uint8(row >> 6), Bits: uint64(1) << uint(row&63)}
		rows = 1
	} else {
		ch := encoded[c.chunksOff]
		if c.flags&bp128FlagSameChunk == 0 {
			ch = encoded[int(c.chunksOff)+int(c.idx)]
		}
		var m uint64
		if c.flags&bp128FlagSameMask != 0 {
			m = binary.LittleEndian.Uint64(encoded[c.masksOff : c.masksOff+8])
		} else {
			off := int(c.masksOff) + int(c.idx)*8
			m = binary.LittleEndian.Uint64(encoded[off : off+8])
		}
		mask = TermPostingMask{Chunk: ch, Bits: m}
		rows = uint16(bits.OnesCount64(m))
	}
	c.idx++
	c.bufPos++
	return tileID, mask, rows, true
}

// seekMask returns the first posting at or after target. Postings in between
// are stepped over by their tile deltas alone.
func (c *bp128IterCursor) seekMask(encoded []byte, target uint32) (tileID uint32, mask TermPostingMask, ok bool) {
	for c.idx < c.count {
		if c.bufPos >= c.bufLen {
			c.refill(encoded)
		}
		tile, at := c.tile, int(c.bufPos)
		deltas := c.deltas[:c.bufLen]
		if c.idx == 0 && tile < target {
			at++ // The first posting's tile is the block's base.
		}
		if c.idx != 0 || at != 0 {
			for at < len(deltas) {
				next := tile + 1 + deltas[at]
				if next >= target {
					break
				}
				tile = next
				at++
			}
		}
		c.idx += int32(at - int(c.bufPos))
		c.bufPos = uint8(at)
		c.tile = tile
		if at < len(deltas) {
			tileID, mask, _, ok = c.nextMask(encoded)
			return tileID, mask, ok
		}
	}
	return 0, TermPostingMask{}, false
}

func isIndexTermLeafBP128Block(kind byte) bool {
	return kind == indexTermLeafDirect1BP128 || kind == indexTermLeafDirectN1BP128
}
