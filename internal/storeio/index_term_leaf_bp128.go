package storeio

import (
	"encoding/binary"
	"math/bits"
	"sync"
)

const bp128MaxPooledCap = 16384

type bp128PackScratch struct {
	deltas []uint32
	rows   []uint32
}

var bp128PackScratchPool = sync.Pool{
	New: func() any {
		return &bp128PackScratch{}
	},
}

func getBP128PackScratch() *bp128PackScratch {
	return bp128PackScratchPool.Get().(*bp128PackScratch)
}

func putBP128PackScratch(sc *bp128PackScratch) {
	if sc == nil {
		return
	}
	if cap(sc.deltas) > bp128MaxPooledCap {
		sc.deltas = nil
	} else {
		sc.deltas = sc.deltas[:0]
	}
	if cap(sc.rows) > bp128MaxPooledCap {
		sc.rows = nil
	} else {
		sc.rows = sc.rows[:0]
	}
	bp128PackScratchPool.Put(sc)
}

const (
	// indexTermLeafDirect1BP128 encodes a non-contiguous Direct1 posting run:
	// kind(1) | baseTile(uvarint) | tileBW(1) | rowBW(1) | packedTileDeltas |
	// minRow(uint16 LE) | packedRowOffsets.
	indexTermLeafDirect1BP128 = indexTermLeafDirectN1SameMask + 1

	// indexTermLeafDirectN1BP128 encodes a non-contiguous DirectN(count=1)
	// posting run:
	// kind(1) | baseTile(uvarint) | tileBW(1) | flags(1) | packedTileDeltas |
	// [sharedChunk(1) if sameChunk else chunks(count)] |
	// [mask(8) if sameMask else masks(count*8)].
	indexTermLeafDirectN1BP128 = indexTermLeafDirectN1SameMask + 2

	bp128FlagSameChunk = byte(1 << 0)
	bp128FlagSameMask  = byte(1 << 1)
	bp128KnownFlags    = bp128FlagSameChunk | bp128FlagSameMask

	// bp128IterBatch keeps iterator state pointer-free and L1-friendly.
	bp128IterBatch = 16
)

// bp128PackedBytes returns the exact canonical byte count for n values packed
// tightly LSB-first at bw bits each (0 bytes when bw == 0 or n == 0).
func bp128PackedBytes(n int, bw uint8) int {
	if n <= 0 || bw == 0 {
		return 0
	}
	return (n*int(bw) + 7) >> 3
}

// bp128Pack packs n values from vals into dst using bw bits per value
// (LSB-first). Caller guarantees len(dst) >= bp128PackedBytes(n, bw) and every
// value fits in bw bits. Returns bytes written.
func bp128Pack(dst []byte, vals []uint32, bw uint8) int {
	n := len(vals)
	if n == 0 || bw == 0 {
		return 0
	}
	need := bp128PackedBytes(n, bw)
	switch bw {
	case 8:
		for i := range n {
			dst[i] = byte(vals[i])
		}
		return n
	case 16:
		for i := range n {
			binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(vals[i]))
		}
		return n * 2
	case 32:
		for i := range n {
			binary.LittleEndian.PutUint32(dst[i*4:i*4+4], vals[i])
		}
		return n * 4
	}
	clear(dst[:need])
	var acc uint64
	var accBits uint
	pos := 0
	for _, v := range vals {
		acc |= uint64(v) << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
		pos++
	}
	return pos
}

// bp128ValidatePadding checks that unused high bits in the final packed byte
// are strictly zero (fail-closed canonical encoding).
func bp128ValidatePadding(src []byte, n int, bw uint8) bool {
	if n <= 0 || bw == 0 {
		return len(src) == 0
	}
	want := bp128PackedBytes(n, bw)
	if len(src) != want {
		return false
	}
	rem := (n * int(bw)) & 7
	if rem == 0 {
		return true
	}
	mask := ^byte((1 << uint(rem)) - 1)
	return src[want-1]&mask == 0
}

// bp128UnpackSlice unpacks exactly n values starting at element offset start
// (0 <= start && start+n <= total) from a tightly packed LSB-first buffer of
// bit-width bw into dst[:n]. Zero heap allocations.
func bp128UnpackSlice(src []byte, dst []uint32, start, n int, bw uint8) {
	if n <= 0 {
		return
	}
	if bw == 0 {
		clear(dst[:n])
		return
	}
	switch bw {
	case 3:
		bp128Unpack3(src, dst[:n], start, n)
		return
	case 4:
		if start&1 != 0 {
			bitOff := start * 4
			dst[0] = uint32(src[bitOff>>3] >> 4)
			if n > 1 {
				bp128Unpack4Aligned(src[(bitOff>>3)+1:], dst[1:n])
			}
			return
		}
		bp128Unpack4Aligned(src[start>>1:], dst[:n])
		return
	case 8:
		bp128Unpack8Impl(src[start:start+n], dst[:n])
		return
	case 16:
		bp128Unpack16Impl(src[start*2:(start+n)*2], dst[:n])
		return
	case 32:
		bp128Unpack32Impl(src[start*4:(start+n)*4], dst[:n])
		return
	}
	bp128UnpackGeneral(src, dst[:n], start, n, bw)
}

func bp128Unpack3(src []byte, dst []uint32, start, n int) {
	bitOff := start * 3
	bytePos := bitOff >> 3
	bitPos := uint(bitOff & 7)
	srcLen := len(src)
	i := 0
	// Fast path: 8 3-bit values fit in exactly 3 bytes when aligned.
	if bitPos != 0 {
		for ; i < n && bitPos != 0; i++ {
			var acc uint32
			if bytePos < srcLen {
				acc = uint32(src[bytePos]) >> bitPos
			}
			if bitPos > 5 && bytePos+1 < srcLen {
				acc |= uint32(src[bytePos+1]) << (8 - bitPos)
			}
			dst[i] = acc & 7
			bitPos += 3
			if bitPos >= 8 {
				bitPos -= 8
				bytePos++
			}
		}
	}
	for ; i+8 <= n && bytePos+3 <= srcLen; i += 8 {
		s3 := src[bytePos : bytePos+3]
		w := uint32(s3[0]) | uint32(s3[1])<<8 | uint32(s3[2])<<16
		bytePos += 3
		d := dst[i : i+8]
		_ = d[7]
		d[0] = w & 7
		d[1] = (w >> 3) & 7
		d[2] = (w >> 6) & 7
		d[3] = (w >> 9) & 7
		d[4] = (w >> 12) & 7
		d[5] = (w >> 15) & 7
		d[6] = (w >> 18) & 7
		d[7] = (w >> 21) & 7
	}
	if i < n {
		bp128UnpackGeneral(src, dst[i:n], start+i, n-i, 3)
	}
}

func bp128Unpack4Aligned(src []byte, dst []uint32) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		b0 := src[i>>1]
		b1 := src[(i>>1)+1]
		b2 := src[(i>>1)+2]
		b3 := src[(i>>1)+3]
		dst[i] = uint32(b0 & 0x0f)
		dst[i+1] = uint32(b0 >> 4)
		dst[i+2] = uint32(b1 & 0x0f)
		dst[i+3] = uint32(b1 >> 4)
		dst[i+4] = uint32(b2 & 0x0f)
		dst[i+5] = uint32(b2 >> 4)
		dst[i+6] = uint32(b3 & 0x0f)
		dst[i+7] = uint32(b3 >> 4)
	}
	for ; i+2 <= n; i += 2 {
		b := src[i>>1]
		dst[i] = uint32(b & 0x0f)
		dst[i+1] = uint32(b >> 4)
	}
	if i < n {
		dst[i] = uint32(src[i>>1] & 0x0f)
	}
}

func bp128UnpackGeneral(src []byte, dst []uint32, start, n int, bw uint8) {
	bitOff := start * int(bw)
	bytePos := bitOff >> 3
	bitPos := uint(bitOff & 7)
	ubw := uint(bw)
	mask := uint64((uint64(1) << ubw) - 1)
	srcLen := len(src)

	var acc uint64
	var accBits uint
	if bytePos < srcLen {
		acc = uint64(src[bytePos]) >> bitPos
		accBits = 8 - bitPos
		bytePos++
	}
	for i := range n {
		if accBits < ubw {
			if bytePos+8 <= srcLen {
				word := binary.LittleEndian.Uint64(src[bytePos:])
				acc |= word << accBits
				consumed := (64 - accBits) >> 3
				bytePos += int(consumed)
				accBits += consumed << 3
			} else {
				for accBits < ubw && bytePos < srcLen {
					acc |= uint64(src[bytePos]) << accBits
					bytePos++
					accBits += 8
				}
			}
		}
		dst[i] = uint32(acc & mask)
		acc >>= ubw
		accBits -= ubw
	}
}

func bp128Unpack8Scalar(src []byte, dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	s := src[:n:n]
	i := 0
	for ; i+8 <= n; i += 8 {
		s8 := s[i : i+8]
		d8 := dst[i : i+8]
		_ = s8[7]
		_ = d8[7]
		d8[0] = uint32(s8[0])
		d8[1] = uint32(s8[1])
		d8[2] = uint32(s8[2])
		d8[3] = uint32(s8[3])
		d8[4] = uint32(s8[4])
		d8[5] = uint32(s8[5])
		d8[6] = uint32(s8[6])
		d8[7] = uint32(s8[7])
	}
	for ; i < n; i++ {
		dst[i] = uint32(s[i])
	}
}

func bp128Unpack16Scalar(src []byte, dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	s := src[: n*2 : n*2]
	i := 0
	for ; i+4 <= n; i += 4 {
		s8 := s[i*2 : i*2+8]
		d4 := dst[i : i+4]
		_ = s8[7]
		_ = d4[3]
		d4[0] = uint32(binary.LittleEndian.Uint16(s8[0:2]))
		d4[1] = uint32(binary.LittleEndian.Uint16(s8[2:4]))
		d4[2] = uint32(binary.LittleEndian.Uint16(s8[4:6]))
		d4[3] = uint32(binary.LittleEndian.Uint16(s8[6:8]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(binary.LittleEndian.Uint16(s[i*2 : i*2+2]))
	}
}

func bp128Unpack32Scalar(src []byte, dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	s := src[: n*4 : n*4]
	i := 0
	for ; i+4 <= n; i += 4 {
		s16 := s[i*4 : i*4+16]
		d4 := dst[i : i+4]
		_ = s16[15]
		_ = d4[3]
		d4[0] = binary.LittleEndian.Uint32(s16[0:4])
		d4[1] = binary.LittleEndian.Uint32(s16[4:8])
		d4[2] = binary.LittleEndian.Uint32(s16[8:12])
		d4[3] = binary.LittleEndian.Uint32(s16[12:16])
	}
	for ; i < n; i++ {
		dst[i] = binary.LittleEndian.Uint32(s[i*4 : i*4+4])
	}
}

func bp128BitWidth(v uint32) uint8 {
	return uint8(bits.Len32(v))
}

func bp128PostingRow(p *indexTermLeafDerivedPosting) uint16 {
	return uint16(int(p.direct[0].Chunk)*64 + bits.TrailingZeros64(p.direct[0].Bits))
}

func bp128Direct1Stats(postings []indexTermLeafDerivedPosting) (tileBW, rowBW uint8, minRow uint16, contiguous bool) {
	firstRow := bp128PostingRow(&postings[0])
	minR, maxR := firstRow, firstRow
	var maxDelta uint32
	for i := 1; i < len(postings); i++ {
		delta := postings[i].tileID - postings[i-1].tileID - 1
		if delta > maxDelta {
			maxDelta = delta
		}
		r := bp128PostingRow(&postings[i])
		if r < minR {
			minR = r
		}
		if r > maxR {
			maxR = r
		}
	}
	return bp128BitWidth(maxDelta), bp128BitWidth(uint32(maxR - minR)), minR, maxDelta == 0
}

func bp128DirectN1Stats(postings []indexTermLeafDerivedPosting) (tileBW uint8, flags byte, contiguous bool) {
	firstMask := postings[0].direct[0]
	sameChunk := true
	sameMask := true
	var maxDelta uint32
	for i := 1; i < len(postings); i++ {
		delta := postings[i].tileID - postings[i-1].tileID - 1
		if delta > maxDelta {
			maxDelta = delta
		}
		m := postings[i].direct[0]
		if m.Chunk != firstMask.Chunk {
			sameChunk = false
			sameMask = false
		} else if m.Bits != firstMask.Bits {
			sameMask = false
		}
	}
	if sameChunk {
		flags |= bp128FlagSameChunk
	}
	if sameMask {
		flags |= bp128FlagSameMask
	}
	return bp128BitWidth(maxDelta), flags, maxDelta == 0
}

func bp128EquivalentUvarintBytes(postings []indexTermLeafDerivedPosting) int {
	total := 0
	var prev uint32
	for i := range postings {
		delta := uint64(postings[i].tileID)
		if i != 0 {
			delta = uint64(postings[i].tileID - prev - 1)
		}
		total += indexTermLeafPostingBytes(&postings[i], delta)
		prev = postings[i].tileID
	}
	return total
}

func bp128Direct1Size(baseTile uint32, count int, tileBW, rowBW uint8) int {
	return 1 + indexTermLeafUvarintBytes(uint64(baseTile)) + 2 +
		bp128PackedBytes(count-1, tileBW) +
		2 + bp128PackedBytes(count, rowBW)
}

func bp128DirectN1Size(baseTile uint32, count int, tileBW, flags byte) int {
	size := 1 + indexTermLeafUvarintBytes(uint64(baseTile)) + 2 +
		bp128PackedBytes(count-1, tileBW)
	if flags&bp128FlagSameChunk != 0 {
		size++
	} else {
		size += count
	}
	if flags&bp128FlagSameMask != 0 {
		size += 8
	} else {
		size += count * 8
	}
	return size
}

// selectIndexTermLeafBP128Block chooses a BP128 posting block for non-contiguous
// all-Direct1 or all-DirectN(count=1) lists strictly when it saves bytes over
// per-posting uvarints.
func selectIndexTermLeafBP128Block(postings []indexTermLeafDerivedPosting) byte {
	n := len(postings)
	if n < 2 {
		return indexTermLeafNoDirectBlock
	}
	first := &postings[0]
	switch {
	case first.kind == indexTermLeafDirect1:
		for i := 1; i < n; i++ {
			if postings[i].kind != indexTermLeafDirect1 {
				return indexTermLeafNoDirectBlock
			}
		}
		tileBW, rowBW, _, contiguous := bp128Direct1Stats(postings)
		if contiguous {
			return indexTermLeafNoDirectBlock
		}
		if bp128Direct1Size(first.tileID, n, tileBW, rowBW) < bp128EquivalentUvarintBytes(postings) {
			return indexTermLeafDirect1BP128
		}
		return indexTermLeafNoDirectBlock

	case first.kind == indexTermLeafDirectN && first.directCount == 1:
		for i := 1; i < n; i++ {
			if postings[i].kind != indexTermLeafDirectN || postings[i].directCount != 1 {
				return indexTermLeafNoDirectBlock
			}
		}
		tileBW, flags, contiguous := bp128DirectN1Stats(postings)
		if contiguous {
			return indexTermLeafNoDirectBlock
		}
		if bp128DirectN1Size(first.tileID, n, tileBW, flags) < bp128EquivalentUvarintBytes(postings) {
			return indexTermLeafDirectN1BP128
		}
		return indexTermLeafNoDirectBlock
	default:
		return indexTermLeafNoDirectBlock
	}
}

func indexTermLeafBP128BlockBytes(kind byte, postings []indexTermLeafDerivedPosting) int {
	n := len(postings)
	baseTile := postings[0].tileID
	if kind == indexTermLeafDirect1BP128 {
		tileBW, rowBW, _, _ := bp128Direct1Stats(postings)
		return bp128Direct1Size(baseTile, n, tileBW, rowBW)
	}
	tileBW, flags, _ := bp128DirectN1Stats(postings)
	return bp128DirectN1Size(baseTile, n, tileBW, flags)
}

func appendIndexTermLeafBP128Block(dst []byte, position int, kind byte, postings []indexTermLeafDerivedPosting) int {
	n := len(postings)
	dst[position] = kind
	position++
	position += putIndexTermLeafUvarint(dst[position:], uint64(postings[0].tileID))

	// Reuse a pointer-free stack buffer for common lists and a bounded pool for
	// larger lists (> 256 postings) to keep BP128 leaf emission zero-alloc warm.
	var stackDeltas [256]uint32
	var deltas []uint32
	var sc *bp128PackScratch
	if n-1 <= len(stackDeltas) {
		deltas = stackDeltas[:n-1]
	} else {
		sc = getBP128PackScratch()
		defer putBP128PackScratch(sc)
		if cap(sc.deltas) < n-1 {
			sc.deltas = make([]uint32, n-1)
		} else {
			sc.deltas = sc.deltas[:n-1]
		}
		deltas = sc.deltas
	}
	for i := 1; i < n; i++ {
		deltas[i-1] = postings[i].tileID - postings[i-1].tileID - 1
	}

	if kind == indexTermLeafDirect1BP128 {
		tileBW, rowBW, minRow, _ := bp128Direct1Stats(postings)
		dst[position] = tileBW
		dst[position+1] = rowBW
		position += 2
		position += bp128Pack(dst[position:], deltas, tileBW)
		binary.LittleEndian.PutUint16(dst[position:position+2], minRow)
		position += 2
		if rowBW > 0 {
			var stackRows [256]uint32
			var rows []uint32
			if n <= len(stackRows) {
				rows = stackRows[:n]
			} else {
				if sc == nil {
					sc = getBP128PackScratch()
					defer putBP128PackScratch(sc)
				}
				if cap(sc.rows) < n {
					sc.rows = make([]uint32, n)
				} else {
					sc.rows = sc.rows[:n]
				}
				rows = sc.rows
			}
			for i := range n {
				rows[i] = uint32(bp128PostingRow(&postings[i]) - minRow)
			}
			position += bp128Pack(dst[position:], rows, rowBW)
		}
		return position
	}

	tileBW, flags, _ := bp128DirectN1Stats(postings)
	dst[position] = tileBW
	dst[position+1] = flags
	position += 2
	position += bp128Pack(dst[position:], deltas, tileBW)
	if flags&bp128FlagSameChunk != 0 {
		dst[position] = postings[0].direct[0].Chunk
		position++
	} else {
		for i := range n {
			dst[position] = postings[i].direct[0].Chunk
			position++
		}
	}
	if flags&bp128FlagSameMask != 0 {
		binary.LittleEndian.PutUint64(dst[position:position+8], postings[0].direct[0].Bits)
		position += 8
	} else {
		for i := range n {
			binary.LittleEndian.PutUint64(dst[position:position+8], postings[i].direct[0].Bits)
			position += 8
		}
	}
	return position
}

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
