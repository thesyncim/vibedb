package bitmap

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"slices"
)

const (
	vbmMagic0     = 'V'
	vbmMagic1     = 'B'
	vbmMagic2     = 'M'
	vbmMagic3     = '1'
	vbmVersion    = 1
	vbmHdrLen     = 28
	vbmChunkLen   = 16
	vbmTrailerLen = 4
)

var vbmCRCTable = crc32c.Table

// Wire layout ("VBM1", Castagnoli CRC32C protected):
//   - Header (28 B): magic(4) + version(1) + reserved(3) + card(4) +
//     chunkCount(4) + arrLen(4) + bmpLen(4) + runLen(4).
//   - Chunks: chunkCount * 16 B (key:u16, kind:u8, rsv:u8, card:u32, off:u32, count:u32).
//   - Arrays: arrLen * 2 B (little-endian uint16).
//   - Bitmaps: bmpLen * 8 B (little-endian uint64).
//   - Runs: runLen * 4 B (little-endian uint32).
//   - Trailer (4 B): CRC32C over header + body.

// MarshalAppend serializes b into canonical VBM1 wire format with Castagnoli CRC32C.
func (b *Bitmap) MarshalAppend(dst []byte) ([]byte, error) {
	if b == nil {
		var empty Bitmap
		return empty.MarshalAppend(dst)
	}
	arrLen := len(b.Arrays)
	bmpLen := len(b.Bitmaps)
	runLen := len(b.Runs)
	chunkLen := len(b.Chunks)
	total := vbmHdrLen + chunkLen*vbmChunkLen + arrLen*2 + bmpLen*8 + runLen*4 + vbmTrailerLen
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = vbmMagic0, vbmMagic1, vbmMagic2, vbmMagic3
	buf[4] = vbmVersion
	buf[5], buf[6], buf[7] = 0, 0, 0
	binary.LittleEndian.PutUint32(buf[8:12], b.Card)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(chunkLen))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(arrLen))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(bmpLen))
	binary.LittleEndian.PutUint32(buf[24:28], uint32(runLen))

	pos := vbmHdrLen
	for _, ch := range b.Chunks {
		binary.LittleEndian.PutUint16(buf[pos:pos+2], ch.Key)
		buf[pos+2] = byte(ch.Kind)
		buf[pos+3] = 0
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], ch.Card)
		switch ch.Kind {
		case ChunkArray:
			binary.LittleEndian.PutUint32(buf[pos+8:pos+12], ch.ArrOff)
			binary.LittleEndian.PutUint32(buf[pos+12:pos+16], uint32(ch.ArrLen))
		case ChunkBitmap:
			binary.LittleEndian.PutUint32(buf[pos+8:pos+12], ch.BmpOff)
			binary.LittleEndian.PutUint32(buf[pos+12:pos+16], ChunkWords)
		case ChunkRun:
			binary.LittleEndian.PutUint32(buf[pos+8:pos+12], ch.RunOff)
			binary.LittleEndian.PutUint32(buf[pos+12:pos+16], uint32(ch.RunLen))
		default:
			return dst[:start], ErrCorrupt
		}
		pos += vbmChunkLen
	}
	for _, v := range b.Arrays {
		binary.LittleEndian.PutUint16(buf[pos:pos+2], v)
		pos += 2
	}
	for _, v := range b.Bitmaps {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], v)
		pos += 8
	}
	for _, v := range b.Runs {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], v)
		pos += 4
	}
	crc := crc32.Checksum(buf[:pos], vbmCRCTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return dst, nil
}

// Unmarshal decodes and verifies a VBM1 frame, failing closed on any corruption.
func Unmarshal(src []byte) (*Bitmap, error) {
	var b Bitmap
	if err := UnmarshalInto(src, &b); err != nil {
		return nil, err
	}
	return &b, nil
}

func (b *Bitmap) reset() {
	b.Card = 0
	b.Chunks = b.Chunks[:0]
	b.Arrays = b.Arrays[:0]
	b.Bitmaps = b.Bitmaps[:0]
	b.Runs = b.Runs[:0]
}

// UnmarshalInto decodes and verifies a VBM1 frame into dst, reusing dst slab
// capacity (0 B/op, 0 allocs/op on warm calls). On error, dst is reset to an
// empty Bitmap so callers never observe a partially decoded frame.
func UnmarshalInto(src []byte, dst *Bitmap) error {
	if dst == nil {
		return ErrCorrupt
	}
	if len(src) < vbmHdrLen+vbmTrailerLen {
		dst.reset()
		return ErrCorrupt
	}
	if src[0] != vbmMagic0 || src[1] != vbmMagic1 || src[2] != vbmMagic2 || src[3] != vbmMagic3 {
		dst.reset()
		return ErrCorrupt
	}
	if src[4] != vbmVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		dst.reset()
		return ErrCorrupt
	}
	card := binary.LittleEndian.Uint32(src[8:12])
	chunkCount := uint64(binary.LittleEndian.Uint32(src[12:16]))
	arrLen := uint64(binary.LittleEndian.Uint32(src[16:20]))
	bmpLen := uint64(binary.LittleEndian.Uint32(src[20:24]))
	runLen := uint64(binary.LittleEndian.Uint32(src[24:28]))

	if chunkCount > math.MaxUint16+1 {
		dst.reset()
		return ErrCorrupt
	}
	need := uint64(vbmHdrLen) + chunkCount*vbmChunkLen + arrLen*2 + bmpLen*8 + runLen*4 + uint64(vbmTrailerLen)
	if need != uint64(len(src)) {
		dst.reset()
		return ErrCorrupt
	}
	crcOff := len(src) - vbmTrailerLen
	if crc32.Checksum(src[:crcOff], vbmCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		dst.reset()
		return ErrCorrupt
	}

	if cap(dst.Chunks) < int(chunkCount) {
		dst.Chunks = make([]ChunkMeta, chunkCount)
	} else {
		dst.Chunks = dst.Chunks[:chunkCount]
	}
	pos := vbmHdrLen
	var sumCard uint64
	var prevKey uint16
	for i := range int(chunkCount) {
		key := binary.LittleEndian.Uint16(src[pos : pos+2])
		kind := ChunkKind(src[pos+2])
		rsv := src[pos+3]
		cCard := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		off := binary.LittleEndian.Uint32(src[pos+8 : pos+12])
		cnt := binary.LittleEndian.Uint32(src[pos+12 : pos+16])
		pos += vbmChunkLen
		if rsv != 0 || cCard == 0 || cCard > ChunkSize {
			dst.reset()
			return ErrCorrupt
		}
		if i > 0 && key <= prevKey {
			dst.reset()
			return ErrCorrupt
		}
		prevKey = key
		sumCard += uint64(cCard)
		ch := ChunkMeta{Key: key, Kind: kind, Card: cCard}
		switch kind {
		case ChunkArray:
			if cnt == 0 || cnt > MaxArrayCard || cnt != cCard || uint64(off)+uint64(cnt) > arrLen {
				dst.reset()
				return ErrCorrupt
			}
			ch.ArrOff = off
			ch.ArrLen = uint16(cnt)
		case ChunkBitmap:
			if cnt != ChunkWords || uint64(off)+ChunkWords > bmpLen {
				dst.reset()
				return ErrCorrupt
			}
			ch.BmpOff = off
		case ChunkRun:
			if cnt == 0 || cnt > math.MaxUint16 || uint64(off)+uint64(cnt) > runLen {
				dst.reset()
				return ErrCorrupt
			}
			ch.RunOff = off
			ch.RunLen = uint16(cnt)
		default:
			dst.reset()
			return ErrCorrupt
		}
		dst.Chunks[i] = ch
	}
	if sumCard != uint64(card) {
		dst.reset()
		return ErrCorrupt
	}
	if cap(dst.Arrays) < int(arrLen) {
		dst.Arrays = make([]uint16, arrLen)
	} else {
		dst.Arrays = dst.Arrays[:arrLen]
	}
	for i := range int(arrLen) {
		dst.Arrays[i] = binary.LittleEndian.Uint16(src[pos : pos+2])
		pos += 2
	}
	if cap(dst.Bitmaps) < int(bmpLen) {
		dst.Bitmaps = make([]uint64, bmpLen)
	} else {
		dst.Bitmaps = dst.Bitmaps[:bmpLen]
	}
	for i := range int(bmpLen) {
		dst.Bitmaps[i] = binary.LittleEndian.Uint64(src[pos : pos+8])
		pos += 8
	}
	if cap(dst.Runs) < int(runLen) {
		dst.Runs = make([]uint32, runLen)
	} else {
		dst.Runs = dst.Runs[:runLen]
	}
	for i := range int(runLen) {
		dst.Runs[i] = binary.LittleEndian.Uint32(src[pos : pos+4])
		pos += 4
	}
	// Validate decoded array ordering and run bounds/disjointness/cardinality so
	// downstream chunk ops can never panic or miscompute on crafted frames.
	for _, ch := range dst.Chunks {
		switch ch.Kind {
		case ChunkArray:
			arr := dst.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)]
			for i := 1; i < len(arr); i++ {
				if arr[i] <= arr[i-1] {
					dst.reset()
					return ErrCorrupt
				}
			}
		case ChunkRun:
			rs := dst.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)]
			var runCard uint32
			var prevEnd uint32
			for i, packed := range rs {
				s := uint32(uint16(packed))
				d := uint32(uint16(packed >> 16))
				e := s + d
				if e > math.MaxUint16 || (i > 0 && s <= prevEnd) {
					dst.reset()
					return ErrCorrupt
				}
				prevEnd = e
				runCard += d + 1
			}
			if runCard != ch.Card {
				dst.reset()
				return ErrCorrupt
			}
		}
	}
	dst.Card = card
	return nil
}
