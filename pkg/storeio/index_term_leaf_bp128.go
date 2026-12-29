package storeio

import (
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibemem/memlife"
)

const bp128MaxPooledCap = 16384

type bp128PackScratch struct {
	deltas []uint32
	rows   []uint32
}

var bp128PackScratchPool = memlife.NewPool(nil, (*bp128PackScratch).reset)

func (sc *bp128PackScratch) reset() bool {
	sc.deltas = memlife.ReuseCap(sc.deltas, bp128MaxPooledCap)
	sc.rows = memlife.ReuseCap(sc.rows, bp128MaxPooledCap)
	return true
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

func (p *indexTermLeafDerivedPosting) bp128Row() uint16 {
	return uint16(rowOfPostingMask(p.direct[0]))
}

func bp128MaxTileDelta(postings []indexTermLeafDerivedPosting) uint32 {
	var maxDelta uint32
	for i := 1; i < len(postings); i++ {
		if delta := postings[i].tileID - postings[i-1].tileID - 1; delta > maxDelta {
			maxDelta = delta
		}
	}
	return maxDelta
}

func bp128Direct1Stats(postings []indexTermLeafDerivedPosting) (tileBW, rowBW uint8, minRow uint16, contiguous bool) {
	firstRow := postings[0].bp128Row()
	minR, maxR := firstRow, firstRow
	for i := 1; i < len(postings); i++ {
		r := postings[i].bp128Row()
		minR = min(minR, r)
		maxR = max(maxR, r)
	}
	maxDelta := bp128MaxTileDelta(postings)
	return bp128BitWidth(maxDelta), bp128BitWidth(uint32(maxR - minR)), minR, maxDelta == 0
}

func bp128DirectN1Stats(postings []indexTermLeafDerivedPosting) (tileBW uint8, flags byte, contiguous bool) {
	firstMask := postings[0].direct[0]
	sameChunk, sameMask := true, true
	for i := 1; i < len(postings); i++ {
		m := postings[i].direct[0]
		if m.Chunk != firstMask.Chunk {
			sameChunk, sameMask = false, false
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
	maxDelta := bp128MaxTileDelta(postings)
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
		total += postings[i].encodedBytes(delta)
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

func bp128SliceBuf(stack []uint32, pooled *[]uint32, n int) []uint32 {
	if n <= len(stack) {
		return stack[:n]
	}
	if cap(*pooled) < n {
		*pooled = make([]uint32, n)
		return *pooled
	}
	*pooled = (*pooled)[:n]
	return *pooled
}

func appendIndexTermLeafBP128Block(dst []byte, position int, kind byte, postings []indexTermLeafDerivedPosting) int {
	n := len(postings)
	dst[position] = kind
	position++
	position += putIndexTermLeafUvarint(dst[position:], uint64(postings[0].tileID))

	// Reuse a pointer-free stack buffer for common lists and a bounded pool for
	// larger lists (> 256 postings) to keep BP128 leaf emission zero-alloc warm.
	var stackDeltas [256]uint32
	var sc *bp128PackScratch
	if n-1 > len(stackDeltas) {
		sc = bp128PackScratchPool.Get()
		defer bp128PackScratchPool.Put(sc)
	}
	var pooledDeltas *[]uint32
	if sc != nil {
		pooledDeltas = &sc.deltas
	}
	deltas := bp128SliceBuf(stackDeltas[:], pooledDeltas, n-1)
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
			var pooledRows *[]uint32
			if n > len(stackRows) {
				if sc == nil {
					sc = bp128PackScratchPool.Get()
					defer bp128PackScratchPool.Put(sc)
				}
				pooledRows = &sc.rows
			}
			rows := bp128SliceBuf(stackRows[:], pooledRows, n)
			for i := range n {
				rows[i] = uint32(postings[i].bp128Row() - minRow)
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
