package pgfts

import (
	"encoding/binary"
	"slices"
)

func bp128PackedBytes(count int, bw uint8) int {
	return int((uint64(count)*uint64(bw) + 7) >> 3)
}

func bp128PackBlock(dst []byte, vals []uint32, bw uint8) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	need := bp128PackedBytes(n, bw)
	start := len(dst)
	dst = slices.Grow(dst, need)[:start+need]
	out := dst[start : start+need]
	clear(out)
	switch bw {
	case 1:
		for i, v := range vals {
			out[i>>3] |= byte(v&1) << uint(i&7)
		}
	case 2:
		for i, v := range vals {
			out[i>>2] |= byte(v&3) << uint((i&3)*2)
		}
	case 4:
		for i, v := range vals {
			out[i>>1] |= byte(v&15) << uint((i&1)*4)
		}
	case 8:
		for i, v := range vals {
			out[i] = byte(v)
		}
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
	default:
		var bitPos uint64
		for _, v := range vals {
			val := uint64(v)
			bOff := int(bitPos >> 3)
			shift := uint(bitPos & 7)
			if bOff+8 <= len(out) {
				cur := binary.LittleEndian.Uint64(out[bOff:])
				binary.LittleEndian.PutUint64(out[bOff:], cur|(val<<shift))
			} else {
				for k := bOff; k < len(out); k++ {
					out[k] |= byte(val << shift)
					val >>= 8 - shift
					shift = 0
				}
			}
			bitPos += uint64(bw)
		}
	}
	return dst
}

func bp128UnpackBlockScalar(src []byte, count int, bw uint8, dst []uint32) {
	if bw == 0 {
		clear(dst[:count])
		return
	}
	switch bw {
	case 1:
		for i := range count {
			dst[i] = uint32((src[i>>3] >> uint(i&7)) & 1)
		}
	case 2:
		for i := range count {
			dst[i] = uint32((src[i>>2] >> uint((i&3)*2)) & 3)
		}
	case 4:
		for i := range count {
			dst[i] = uint32((src[i>>1] >> uint((i&1)*4)) & 15)
		}
	case 8:
		for i := range count {
			dst[i] = uint32(src[i])
		}
	case 16:
		for i := range count {
			dst[i] = uint32(binary.LittleEndian.Uint16(src[i*2:]))
		}
	case 32:
		for i := range count {
			dst[i] = binary.LittleEndian.Uint32(src[i*4:])
		}
	default:
		mask := uint64((1 << bw) - 1)
		var bitPos uint64
		for i := range count {
			bOff := int(bitPos >> 3)
			shift := uint(bitPos & 7)
			var val uint64
			if bOff+8 <= len(src) {
				val = binary.LittleEndian.Uint64(src[bOff:]) >> shift
			} else {
				var s uint
				for k := bOff; k < len(src); k++ {
					val |= uint64(src[k]) << s
					s += 8
				}
				val >>= shift
			}
			dst[i] = uint32(val & mask)
			bitPos += uint64(bw)
		}
	}
}

func bp128Unpack128Scalar(src []byte, bw uint8, dst *[bp128BlockDocs]uint32) {
	bp128Unpack128Fast(src, bw, dst)
}

func bp128BlockByteSize(blk bp128Block) int {
	cnt := int(blk.count)
	return bp128PackedBytes(cnt, blk.docBits) + bp128PackedBytes(cnt, blk.tfBits)
}

// blockStreams borrows the two consecutive packed streams of a validated block.
func (idx *BP128Index) blockStreams(blk bp128Block) ([]byte, []byte) {
	start := blk.dataOff
	mid := start + uint32(bp128PackedBytes(int(blk.count), blk.docBits))
	end := mid + uint32(bp128PackedBytes(int(blk.count), blk.tfBits))
	return idx.postings[start:mid], idx.postings[mid:end]
}

// restorePostingTail expands a partial block in place. A full block
// stays on the architecture-specific delta and frequency kernels.
func restorePostingTail(docs, tfs []uint32, hasPrev bool, prev uint32) {
	var next uint32
	if hasPrev {
		next = prev + 1
	}
	for i, gap := range docs {
		docs[i] = next + gap
		next = docs[i] + 1
		tfs[i]++
	}
}
