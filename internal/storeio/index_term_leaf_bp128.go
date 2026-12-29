package storeio

import (
	"encoding/binary"

	"github.com/thesyncim/vibecodec/bp128"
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
	return bp128.PackedBytes(n, bw)
}

// bp128Pack packs n values from vals into dst using bw bits per value
// (LSB-first). Caller guarantees len(dst) >= bp128PackedBytes(n, bw) and every
// value fits in bw bits. Returns bytes written.
func bp128Pack(dst []byte, vals []uint32, bw uint8) int {
	return bp128.Pack(dst, vals, bw)
}

// bp128ValidatePadding checks that unused high bits in the final packed byte
// are strictly zero (fail-closed canonical encoding).
func bp128ValidatePadding(src []byte, n int, bw uint8) bool {
	return bp128.ValidatePadding(src, n, bw)
}

// bp128UnpackSlice unpacks exactly n values starting at element offset start
// (0 <= start && start+n <= total) from a tightly packed LSB-first buffer of
// bit-width bw into dst[:n]. Zero heap allocations.
func bp128UnpackSlice(src []byte, dst []uint32, start, n int, bw uint8) {
	bp128.UnpackSlice(src, dst, start, n, bw)
}

func bp128BitWidth(v uint32) uint8 {
	return bp128.BitWidth(v)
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
