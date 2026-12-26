package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
)

const (
	bwvMagic0     = 'B'
	bwvMagic1     = 'W'
	bwvMagic2     = 'V'
	bwvMagic3     = '1'
	bwvVersion    = 1
	bwvHdrLen     = 24
	bwvCRCLen     = 4
	bwvFlagNulls  = uint16(1)
	bwvFlagSigned = uint16(2)
	bwvGroupWords = 16 // 1,024 rows per group; 64-bit group fits inside L1D (8 KiB).
)

// ErrBitWeavingCorrupt is returned when a BWV1 buffer fails header, CRC32C,
// tail-bit, or bounds validation.
var ErrBitWeavingCorrupt = errors.New("storeio: corrupt BWV1 bitweaving column")

var bwvCastagnoli = crc32c.Table

// BitWeavingView is a validated zero-copy view over a serialized BWV1 column.
// Each group of up to 16 64-bit words (1,024 rows) stores bit planes MSB-first
// so early-stop predicate scans read only the leading significant bits inside L1D.
type BitWeavingView struct {
	raw        []byte
	rows       int
	numWords   int
	numGroups  int
	bitWidth   uint8
	hasNulls   bool
	isSigned   bool
	base       uint64
	nullBitmap []byte
	slices     []byte
}

// Rows returns the total number of logical rows (including NULLs).
func (v *BitWeavingView) Rows() int { return v.rows }

// BitWidth returns the number of vertical bit-slices stored per row (0..64).
func (v *BitWeavingView) BitWidth() uint8 { return v.bitWidth }

// HasNulls reports whether a validity bitmap is present.
func (v *BitWeavingView) HasNulls() bool { return v.hasNulls }

// IsSigned reports whether the logical domain is signed int64.
func (v *BitWeavingView) IsSigned() bool { return v.isSigned }

// Bytes returns the serialized BWV1 frame size in bytes.
func (v *BitWeavingView) Bytes() int { return len(v.raw) }

// Base returns the order-preserving uint64 minimum subtracted from values.
func (v *BitWeavingView) Base() uint64 { return v.base }

// BitWeavingScratch holds reusable scratch buffers for zero-alloc warm encode
// and decode calls.
type BitWeavingScratch struct {
	words []uint64
}

func bwvMask(w uint8) uint64 {
	if w == 64 {
		return ^uint64(0)
	}
	return (uint64(1) << w) - 1
}

func bwvTailMask(rows int) uint64 {
	rem := rows & 63
	if rem == 0 {
		return ^uint64(0)
	}
	return (uint64(1) << uint(rem)) - 1
}

func bwvGroupWordCount(numWords, groupIdx int) int {
	start := groupIdx * bwvGroupWords
	rem := numWords - start
	if rem > bwvGroupWords {
		return bwvGroupWords
	}
	return rem
}

func bwvSliceWordOffset(numWords, bitWidth int, groupIdx, sliceIdx, localWord int) int {
	gStart := groupIdx * bwvGroupWords
	gw := bwvGroupWordCount(numWords, groupIdx)
	return (gStart*bitWidth + sliceIdx*gw + localWord) * 8
}

func bwvInt64ToOrdered(v int64) uint64 {
	return uint64(v) ^ (1 << 63)
}

func bwvOrderedToInt64(u uint64) int64 {
	return int64(u ^ (1 << 63))
}

func (v *BitWeavingView) validWord(w int) uint64 {
	var valid uint64 = ^uint64(0)
	if v.hasNulls {
		valid = binary.LittleEndian.Uint64(v.nullBitmap[w*8:])
	}
	if w == v.numWords-1 {
		valid &= bwvTailMask(v.rows)
	}
	return valid
}

func (v *BitWeavingView) sliceWord(groupBaseWord, gw, sliceIdx, localWord int) uint64 {
	off := (groupBaseWord*int(v.bitWidth) + sliceIdx*gw + localWord) * 8
	return binary.LittleEndian.Uint64(v.slices[off:])
}

// EncodeBitWeavingUint64Into encodes unsigned uint64 values (and optional
// validBitmap where bit=1 means non-null) into a CRC32C-checked BWV1 frame
// appended to dst.
func EncodeBitWeavingUint64Into(dst []byte, vals []uint64, validBitmap []byte, sc *BitWeavingScratch) []byte {
	return encodeBitWeaving(dst, vals, nil, false, validBitmap, sc)
}

// EncodeBitWeavingInt64Into encodes signed int64 values using an order-preserving
// sign-bit flip into a CRC32C-checked BWV1 frame appended to dst.
func EncodeBitWeavingInt64Into(dst []byte, vals []int64, validBitmap []byte, sc *BitWeavingScratch) []byte {
	return encodeBitWeaving(dst, nil, vals, true, validBitmap, sc)
}

func encodeBitWeaving(dst []byte, uvals []uint64, ivals []int64, isSigned bool, validBitmap []byte, sc *BitWeavingScratch) []byte {
	n := len(uvals)
	if isSigned {
		n = len(ivals)
	}
	numWords := (n + 63) >> 6
	hasNulls := false
	needBM := (n + 7) >> 3
	if len(validBitmap) >= needBM && n > 0 {
		full := n >> 3
		for i := range full {
			if validBitmap[i] != 0xff {
				hasNulls = true
				break
			}
		}
		if !hasNulls && (n&7) != 0 {
			mask := byte((1 << uint(n&7)) - 1)
			if validBitmap[full]&mask != mask {
				hasNulls = true
			}
		}
	}

	var minU, maxU uint64
	first := true
	for i := range n {
		if hasNulls && validBitmap[i>>3]&(1<<(uint(i)&7)) == 0 {
			continue
		}
		var u uint64
		if isSigned {
			u = bwvInt64ToOrdered(ivals[i])
		} else {
			u = uvals[i]
		}
		if first {
			minU, maxU = u, u
			first = false
			continue
		}
		if u < minU {
			minU = u
		}
		if u > maxU {
			maxU = u
		}
	}
	bitWidth := uint8(0)
	if !first && maxU > minU {
		bitWidth = uint8(bits.Len64(maxU - minU))
	}

	nullBytes := 0
	if hasNulls {
		nullBytes = numWords * 8
	}
	sliceBytes := numWords * int(bitWidth) * 8
	bodyLen := nullBytes + sliceBytes
	totalNeed := bwvHdrLen + bodyLen + bwvCRCLen

	start := len(dst)
	if cap(dst)-start < totalNeed {
		grown := make([]byte, start+totalNeed)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+totalNeed]
	}
	out := dst[start : start+totalNeed]
	clear(out)

	flags := uint16(0)
	if hasNulls {
		flags |= bwvFlagNulls
	}
	if isSigned {
		flags |= bwvFlagSigned
	}
	out[0], out[1], out[2], out[3] = bwvMagic0, bwvMagic1, bwvMagic2, bwvMagic3
	out[4] = bwvVersion
	out[5] = bitWidth
	binary.LittleEndian.PutUint16(out[6:], flags)
	binary.LittleEndian.PutUint32(out[8:], uint32(n))
	binary.LittleEndian.PutUint32(out[12:], uint32(bodyLen))
	binary.LittleEndian.PutUint64(out[16:], minU)

	nullDst := out[bwvHdrLen : bwvHdrLen+nullBytes]
	if hasNulls {
		copy(nullDst, validBitmap[:needBM])
		if numWords > 0 {
			lastOff := (numWords - 1) * 8
			last := binary.LittleEndian.Uint64(nullDst[lastOff:]) & bwvTailMask(n)
			binary.LittleEndian.PutUint64(nullDst[lastOff:], last)
		}
	}

	slicesDst := out[bwvHdrLen+nullBytes : bwvHdrLen+bodyLen]
	if bitWidth > 0 && n > 0 {
		numGroups := (numWords + bwvGroupWords - 1) / bwvGroupWords
		bw := int(bitWidth)
		for g := range numGroups {
			gBase := g * bwvGroupWords
			gw := bwvGroupWordCount(numWords, g)
			for lw := range gw {
				w := gBase + lw
				rowStart := w * 64
				rowEnd := min(rowStart+64, n)
				var acc [64]uint64
				for r := rowStart; r < rowEnd; r++ {
					bitPos := uint(r - rowStart)
					if hasNulls && validBitmap[r>>3]&(1<<(uint(r)&7)) == 0 {
						continue
					}
					var u uint64
					if isSigned {
						u = bwvInt64ToOrdered(ivals[r])
					} else {
						u = uvals[r]
					}
					off := u - minU
					bit := uint64(1) << bitPos
					for off != 0 {
						tz := bits.TrailingZeros64(off)
						acc[tz] |= bit
						off &= off - 1
					}
				}
				// Write MSB-first: slice s stores bit (bitWidth - 1 - s).
				for s := range bw {
					plane := bw - 1 - s
					dstOff := (gBase*bw + s*gw + lw) * 8
					binary.LittleEndian.PutUint64(slicesDst[dstOff:], acc[plane])
				}
			}
		}
	}

	crc := crc32.Checksum(out[:bwvHdrLen+bodyLen], bwvCastagnoli)
	binary.LittleEndian.PutUint32(out[bwvHdrLen+bodyLen:], crc)
	return dst
}

// OpenBitWeavingInto validates a BWV1 frame (magic, version, bitWidth, flags,
// exact body length, Castagnoli CRC32C, and zeroed null tail bits) and sets dst
// to a zero-copy view over src.
func OpenBitWeavingInto(src []byte, dst *BitWeavingView) error {
	if dst == nil || len(src) < bwvHdrLen+bwvCRCLen {
		return ErrBitWeavingCorrupt
	}
	if src[0] != bwvMagic0 || src[1] != bwvMagic1 || src[2] != bwvMagic2 || src[3] != bwvMagic3 || src[4] != bwvVersion {
		return ErrBitWeavingCorrupt
	}
	bitWidth := src[5]
	if bitWidth > 64 {
		return ErrBitWeavingCorrupt
	}
	flags := binary.LittleEndian.Uint16(src[6:])
	if flags&^(bwvFlagNulls|bwvFlagSigned) != 0 {
		return ErrBitWeavingCorrupt
	}
	rowsU := binary.LittleEndian.Uint32(src[8:])
	bodyLenU := binary.LittleEndian.Uint32(src[12:])
	base := binary.LittleEndian.Uint64(src[16:])
	if uint64(bwvHdrLen)+uint64(bodyLenU)+uint64(bwvCRCLen) != uint64(len(src)) {
		return ErrBitWeavingCorrupt
	}
	numWordsU := (uint64(rowsU) + 63) >> 6
	hasNulls := flags&bwvFlagNulls != 0
	isSigned := flags&bwvFlagSigned != 0
	var nullBytesU uint64
	if hasNulls {
		nullBytesU = numWordsU * 8
	}
	sliceBytesU := numWordsU * uint64(bitWidth) * 8
	if uint64(bodyLenU) != nullBytesU+sliceBytesU {
		return ErrBitWeavingCorrupt
	}
	rows := int(rowsU)
	bodyLen := int(bodyLenU)
	numWords := int(numWordsU)
	nullBytes := int(nullBytesU)
	if bitWidth < 64 && base > math.MaxUint64-bwvMask(bitWidth) {
		// Reject impossible overflowed base/width headers.
		return ErrBitWeavingCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[bwvHdrLen+bodyLen:])
	if crc32.Checksum(src[:bwvHdrLen+bodyLen], bwvCastagnoli) != wantCRC {
		return ErrBitWeavingCorrupt
	}
	body := src[bwvHdrLen : bwvHdrLen+bodyLen]
	var nullBM []byte
	if hasNulls {
		nullBM = body[:nullBytes]
		if numWords > 0 {
			last := binary.LittleEndian.Uint64(nullBM[(numWords-1)*8:])
			if last&^bwvTailMask(rows) != 0 {
				return ErrBitWeavingCorrupt
			}
		}
	}
	*dst = BitWeavingView{
		raw:        src,
		rows:       rows,
		numWords:   numWords,
		numGroups:  (numWords + bwvGroupWords - 1) / bwvGroupWords,
		bitWidth:   bitWidth,
		hasNulls:   hasNulls,
		isSigned:   isSigned,
		base:       base,
		nullBitmap: nullBM,
		slices:     body[nullBytes:],
	}
	return nil
}

// DecodeUint64Into reconstructs unsigned uint64 values into dst (NULL rows are zeroed).
func (v *BitWeavingView) DecodeUint64Into(dst []uint64) ([]uint64, error) {
	if v == nil || v.isSigned {
		return nil, ErrBitWeavingCorrupt
	}
	return v.decodeRawInto(dst, false)
}

// DecodeInt64Into reconstructs signed int64 values into dst (NULL rows are zeroed).
func (v *BitWeavingView) DecodeInt64Into(dst []int64) ([]int64, error) {
	if v == nil || !v.isSigned {
		return nil, ErrBitWeavingCorrupt
	}
	if cap(dst) < v.rows {
		dst = make([]int64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	bw := int(v.bitWidth)
	for g := range v.numGroups {
		gBase := g * bwvGroupWords
		gw := bwvGroupWordCount(v.numWords, g)
		for lw := range gw {
			w := gBase + lw
			valid := v.validWord(w)
			rowStart := w * 64
			rowEnd := min(rowStart+64, v.rows)
			var acc [64]uint64
			for s := range bw {
				col := v.sliceWord(gBase, gw, s, lw) & valid
				shift := uint(bw - 1 - s)
				for col != 0 {
					tz := bits.TrailingZeros64(col)
					acc[tz] |= 1 << shift
					col &= col - 1
				}
			}
			for r := rowStart; r < rowEnd; r++ {
				local := uint(r - rowStart)
				if valid&(1<<local) != 0 {
					dst[r] = bwvOrderedToInt64(v.base + acc[local])
				} else {
					dst[r] = 0
				}
			}
		}
	}
	return dst, nil
}

func (v *BitWeavingView) decodeRawInto(dst []uint64, _ bool) ([]uint64, error) {
	if cap(dst) < v.rows {
		dst = make([]uint64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	bw := int(v.bitWidth)
	for g := range v.numGroups {
		gBase := g * bwvGroupWords
		gw := bwvGroupWordCount(v.numWords, g)
		for lw := range gw {
			w := gBase + lw
			valid := v.validWord(w)
			rowStart := w * 64
			rowEnd := min(rowStart+64, v.rows)
			var acc [64]uint64
			for s := range bw {
				col := v.sliceWord(gBase, gw, s, lw) & valid
				shift := uint(bw - 1 - s)
				for col != 0 {
					tz := bits.TrailingZeros64(col)
					acc[tz] |= 1 << shift
					col &= col - 1
				}
			}
			for r := rowStart; r < rowEnd; r++ {
				local := uint(r - rowStart)
				if valid&(1<<local) != 0 {
					dst[r] = v.base + acc[local]
				} else {
					dst[r] = 0
				}
			}
		}
	}
	return dst, nil
}
