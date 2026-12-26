// Package derive implements secondary indexes as pure deterministic derived
// state of folded leaves.
//
// Secondary index entries are never written to the WAL and never dirtied on the
// commit path (unique constraints remain eager). Each folded leaf carries a
// compact bit-packed sort permutation per indexed column (LeafLocator), and
// each fold appends one deduplicated (col, code, leaf_id) Run. Wiping all
// derived artifacts loses zero committed data: RebuildFromLeaves reconstructs
// bit-identical locators and runs purely from folded leaves.
//
// Pure safe Go: no background goroutines, no CGO.
package derive

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
	"slices"
)

const (
	locMagic0     = 'D'
	locMagic1     = 'L'
	locMagic2     = 'O'
	locMagic3     = 'C'
	locVersion    = 1
	locHeaderLen  = 24
	locTrailerLen = 4
)

var castagnoliTable = crc32c.Table

// ErrCorruptLocator reports a truncated, malformed, checksum-failed, or
// non-bijective DLOC locator frame.
var ErrCorruptLocator = errors.New("derive: corrupt DLOC leaf locator")

// LeafLocator stores a bit-packed sort permutation of row indices [0, rowCount)
// ordered by indexed column code ascending (tie-broken by row index ascending).
//
// At rowCount = 4,096, BitWidth is 12 bits/row/index (6,144 bytes).
//
// Thread-safety: immutable after construction or OpenLocatorInto; safe for
// concurrent reads.
type LeafLocator struct {
	LeafID   uint64
	ColID    uint16
	RowCount uint32
	BitWidth uint8
	packed   []byte
	// scratch buffers used only during construction and bijection validation.
	orderBuf []uint32
	seenBuf  []uint64
}

// LocatorBitWidth returns ceil(log2(rowCount)), or 0 for rowCount <= 1.
func LocatorBitWidth(rowCount uint32) uint8 {
	if rowCount <= 1 {
		return 0
	}
	return uint8(bits.Len32(rowCount - 1))
}

func locatorPackedLen(rowCount uint32, bitWidth uint8) int {
	totalBits := uint64(rowCount) * uint64(bitWidth)
	return int((totalBits + 7) / 8)
}

// BuildLeafLocator builds a new LeafLocator for codes.
func BuildLeafLocator(leafID uint64, colID uint16, codes []uint64) *LeafLocator {
	loc := &LeafLocator{}
	loc.BuildInto(leafID, colID, codes)
	return loc
}

// BuildInto populates l with the bit-packed sort permutation of codes, reusing
// l's backing buffers when possible.
func (l *LeafLocator) BuildInto(leafID uint64, colID uint16, codes []uint64) {
	n := uint32(len(codes))
	bw := LocatorBitWidth(n)
	need := locatorPackedLen(n, bw)

	l.LeafID = leafID
	l.ColID = colID
	l.RowCount = n
	l.BitWidth = bw

	if cap(l.orderBuf) < int(n) {
		l.orderBuf = make([]uint32, n)
	} else {
		l.orderBuf = l.orderBuf[:n]
	}
	order := l.orderBuf
	for i := range int(n) {
		order[i] = uint32(i)
	}
	slices.SortFunc(order, func(a, b uint32) int {
		ca, cb := codes[a], codes[b]
		if ca < cb {
			return -1
		}
		if ca > cb {
			return 1
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	})

	if cap(l.packed) < need {
		l.packed = make([]byte, need)
	} else {
		l.packed = l.packed[:need]
		clear(l.packed)
	}
	if bw == 0 || n == 0 {
		return
	}
	var bitPos uint64
	bw64 := uint64(bw)
	for _, rowIdx := range order {
		writeBitsLE(l.packed, bitPos, uint64(rowIdx), bw)
		bitPos += bw64
	}
}

// BitsPerRow returns the exact packed bit cost per row for this index column.
func (l *LeafLocator) BitsPerRow() float64 {
	if l == nil || l.RowCount == 0 {
		return 0
	}
	return float64(len(l.packed)*8) / float64(l.RowCount)
}

// ByteLen returns the size of the bit-packed permutation payload in bytes.
func (l *LeafLocator) ByteLen() int {
	if l == nil {
		return 0
	}
	return len(l.packed)
}

// At unpacks the row index at sortedPos in O(1) with zero allocations.
func (l *LeafLocator) At(sortedPos uint32) uint32 {
	if l.BitWidth == 0 {
		return 0
	}
	return uint32(readBitsLE(l.packed, uint64(sortedPos)*uint64(l.BitWidth), l.BitWidth))
}

// FindCodeInto performs O(log n) binary search over l against leafCodes and
// appends all matching row positions to dst. Warm calls perform 0 allocations.
func (l *LeafLocator) FindCodeInto(code uint64, leafCodes []uint64, dst []uint32) []uint32 {
	if l == nil || l.RowCount == 0 || len(leafCodes) < int(l.RowCount) {
		return dst
	}
	lo, hi := uint32(0), l.RowCount
	for lo < hi {
		mid := lo + ((hi - lo) >> 1)
		if leafCodes[l.At(mid)] < code {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	for pos := lo; pos < l.RowCount; pos++ {
		row := l.At(pos)
		if leafCodes[row] != code {
			break
		}
		dst = append(dst, row)
	}
	return dst
}

// MarshalLocatorInto appends the canonical Castagnoli CRC32C-protected DLOC
// frame for l to dst.
func (l *LeafLocator) MarshalLocatorInto(dst []byte) ([]byte, error) {
	if l == nil {
		return dst, ErrCorruptLocator
	}
	expectedBW := LocatorBitWidth(l.RowCount)
	if l.BitWidth != expectedBW {
		return dst, ErrCorruptLocator
	}
	need := locatorPackedLen(l.RowCount, l.BitWidth)
	if len(l.packed) != need {
		return dst, ErrCorruptLocator
	}
	start := len(dst)
	total := locHeaderLen + need + locTrailerLen
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = locMagic0, locMagic1, locMagic2, locMagic3
	buf[4] = locVersion
	buf[5] = l.BitWidth
	binary.LittleEndian.PutUint16(buf[6:8], l.ColID)
	binary.LittleEndian.PutUint64(buf[8:16], l.LeafID)
	binary.LittleEndian.PutUint32(buf[16:20], l.RowCount)
	binary.LittleEndian.PutUint32(buf[20:24], uint32(need))
	copy(buf[locHeaderLen:locHeaderLen+need], l.packed)
	crc := crc32.Checksum(buf[:locHeaderLen+need], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[locHeaderLen+need:], crc)
	return dst, nil
}

// OpenLocator decodes, checksum-verifies, and bijection-validates a DLOC frame.
func OpenLocator(src []byte) (*LeafLocator, error) {
	var loc LeafLocator
	if err := OpenLocatorInto(src, &loc); err != nil {
		return nil, err
	}
	return &loc, nil
}

// OpenLocatorInto decodes and strictly validates a DLOC frame into dst,
// reusing dst buffers on warm calls. Fails closed with ErrCorruptLocator on
// any CRC32C mismatch, header/padding error, out-of-range index, or duplicate.
func OpenLocatorInto(src []byte, dst *LeafLocator) error {
	if dst == nil || len(src) < locHeaderLen+locTrailerLen {
		return ErrCorruptLocator
	}
	if src[0] != locMagic0 || src[1] != locMagic1 || src[2] != locMagic2 || src[3] != locMagic3 {
		return ErrCorruptLocator
	}
	if src[4] != locVersion {
		return ErrCorruptLocator
	}
	crcOff := len(src) - locTrailerLen
	if crc32.Checksum(src[:crcOff], castagnoliTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return ErrCorruptLocator
	}
	bw := src[5]
	colID := binary.LittleEndian.Uint16(src[6:8])
	leafID := binary.LittleEndian.Uint64(src[8:16])
	rowCount := binary.LittleEndian.Uint32(src[16:20])
	packedLen := uint64(binary.LittleEndian.Uint32(src[20:24]))

	if bw != LocatorBitWidth(rowCount) {
		return ErrCorruptLocator
	}
	wantPacked := uint64(locatorPackedLen(rowCount, bw))
	if packedLen != wantPacked || uint64(locHeaderLen)+wantPacked+locTrailerLen != uint64(len(src)) {
		return ErrCorruptLocator
	}
	payload := src[locHeaderLen : locHeaderLen+int(wantPacked)]

	// Unused tail bits in the final byte must be zero.
	if remBits := (uint64(rowCount) * uint64(bw)) & 7; remBits != 0 && len(payload) > 0 {
		if payload[len(payload)-1]>>uint(remBits) != 0 {
			return ErrCorruptLocator
		}
	}

	// Verify exact bijection over [0, rowCount).
	if rowCount > 1 {
		words := int((uint64(rowCount) + 63) / 64)
		if cap(dst.seenBuf) < words {
			dst.seenBuf = make([]uint64, words)
		} else {
			dst.seenBuf = dst.seenBuf[:words]
			clear(dst.seenBuf)
		}
		var bitPos uint64
		bw64 := uint64(bw)
		for range int(rowCount) {
			idx := readBitsLE(payload, bitPos, bw)
			bitPos += bw64
			if idx >= uint64(rowCount) {
				return ErrCorruptLocator
			}
			w := idx >> 6
			m := uint64(1) << uint(idx&63)
			if dst.seenBuf[w]&m != 0 {
				return ErrCorruptLocator
			}
			dst.seenBuf[w] |= m
		}
	}

	if cap(dst.packed) < len(payload) {
		dst.packed = make([]byte, len(payload))
	} else {
		dst.packed = dst.packed[:len(payload)]
	}
	copy(dst.packed, payload)
	dst.LeafID = leafID
	dst.ColID = colID
	dst.RowCount = rowCount
	dst.BitWidth = bw
	return nil
}

func writeBitsLE(buf []byte, bitPos, val uint64, width uint8) {
	byteIdx := int(bitPos >> 3)
	bitOff := uint(bitPos & 7)
	if byteIdx+8 <= len(buf) {
		w := binary.LittleEndian.Uint64(buf[byteIdx : byteIdx+8])
		w |= val << bitOff
		binary.LittleEndian.PutUint64(buf[byteIdx:byteIdx+8], w)
		if bitOff+uint(width) > 64 {
			buf[byteIdx+8] |= byte(val >> (64 - bitOff))
		}
		return
	}
	if byteIdx+4 <= len(buf) && bitOff+uint(width) <= 32 {
		w := binary.LittleEndian.Uint32(buf[byteIdx : byteIdx+4])
		w |= uint32(val) << bitOff
		binary.LittleEndian.PutUint32(buf[byteIdx:byteIdx+4], w)
		return
	}
	v := val << bitOff
	rem := int(width) + int(bitOff)
	for rem > 0 {
		buf[byteIdx] |= byte(v)
		v >>= 8
		rem -= 8
		byteIdx++
	}
}

func readBitsLE(buf []byte, bitPos uint64, width uint8) uint64 {
	byteIdx := int(bitPos >> 3)
	bitOff := uint(bitPos & 7)
	mask := (uint64(1) << uint(width)) - 1
	if width == 64 {
		mask = ^uint64(0)
	}
	if byteIdx+4 <= len(buf) && bitOff+uint(width) <= 32 {
		return (uint64(binary.LittleEndian.Uint32(buf[byteIdx:byteIdx+4])) >> bitOff) & mask
	}
	if byteIdx+8 <= len(buf) {
		w := binary.LittleEndian.Uint64(buf[byteIdx:byteIdx+8]) >> bitOff
		if bitOff+uint(width) <= 64 {
			return w & mask
		}
		if byteIdx+9 <= len(buf) {
			return (w | (uint64(buf[byteIdx+8]) << (64 - bitOff))) & mask
		}
	}
	total := int(width) + int(bitOff)
	var v uint64
	var shift uint
	for total > 0 {
		v |= uint64(buf[byteIdx]) << shift
		shift += 8
		total -= 8
		byteIdx++
	}
	return (v >> bitOff) & mask
}
