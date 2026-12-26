// Package leaf implements a dense bit-packed columnar leaf format (IPM1)
// supporting zero-bloat in-place scalar updates with O(log T) incremental
// Castagnoli CRC32C maintenance over GF(2).
package leaf

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"sync"
)

const (
	// MagicIPM1 identifies the IPM1 packed-column leaf format.
	MagicIPM1 = "IPM1"

	ipm1Version     = 1
	ipm1HeaderBytes = 32
	ipm1ColDirBytes = 16
	ipm1TrailerCRC  = 4
)

var (
	// ErrInvalidFormat indicates a malformed or unsupported IPM1 leaf image.
	ErrInvalidFormat = errors.New("leaf: invalid IPM1 format")
	// ErrCRCMismatch indicates the stored Castagnoli CRC32C did not match Bytes.
	ErrCRCMismatch = errors.New("leaf: Castagnoli CRC32C mismatch")
	// ErrOutOfRange indicates a column or row index outside the leaf bounds.
	ErrOutOfRange = errors.New("leaf: column or row index out of range")
	// ErrInvalidSpec indicates an invalid column specification or row count.
	ErrInvalidSpec = errors.New("leaf: invalid column specification")
)

var (
	castagnoliTable = crc32c.Table

	gf2Once           sync.Once
	crc32cByteTab     [16][4][256]uint32 // 64 KiB: 4 loads/set-bit for rem < 64 KiB
	crc32cNibbleTabHi [16][8][16]uint32  // 8 KiB: 8 loads/set-bit for bits 16..31
)

func initGF2Tables() {
	gf2Once.Do(func() {
		var mat [32][32]uint32
		// mat[0] advances an un-inverted reflected Castagnoli CRC state by 1 zero byte.
		for j := range 32 {
			v := uint32(1) << uint(j)
			mat[0][j] = castagnoliTable[byte(v)] ^ (v >> 8)
		}
		// Repeated squaring in GF(2): mat[k] = mat[k-1]^2 advances by 2^k zero bytes.
		for k := 1; k < 32; k++ {
			for j := range 32 {
				mat[k][j] = applyGF2Matrix(&mat[k-1], mat[k-1][j])
			}
		}
		// Byte-split tables for k=0..15 (leaf offsets < 64 KiB).
		for k := range 16 {
			for b := range 4 {
				base := b * 8
				for v := range 256 {
					var acc uint32
					for bit := range 8 {
						if v&(1<<uint(bit)) != 0 {
							acc ^= mat[k][base+bit]
						}
					}
					crc32cByteTab[k][b][v] = acc
				}
			}
		}
		// Nibble-split tables for k=16..31 (offsets up to 4 GiB).
		for k := 16; k < 32; k++ {
			for n := range 8 {
				base := n * 4
				for v := range 16 {
					var acc uint32
					if v&1 != 0 {
						acc ^= mat[k][base]
					}
					if v&2 != 0 {
						acc ^= mat[k][base+1]
					}
					if v&4 != 0 {
						acc ^= mat[k][base+2]
					}
					if v&8 != 0 {
						acc ^= mat[k][base+3]
					}
					crc32cNibbleTabHi[k-16][n][v] = acc
				}
			}
		}
	})
}

func applyGF2Matrix(mat *[32]uint32, vec uint32) uint32 {
	var out uint32
	for vec != 0 {
		bit := bits.TrailingZeros32(vec)
		out ^= mat[bit]
		vec &= vec - 1
	}
	return out
}

// shiftCRC32CZeroBytes advances an un-inverted reflected Castagnoli CRC state
// across rem trailing zero bytes in O(popcount(rem)) L1D lookups.
func shiftCRC32CZeroBytes(crc, rem uint32) uint32 {
	lo := rem & 0xffff
	for lo != 0 {
		k := bits.TrailingZeros32(lo)
		tab := &crc32cByteTab[k]
		crc = tab[0][byte(crc)] ^
			tab[1][byte(crc>>8)] ^
			tab[2][byte(crc>>16)] ^
			tab[3][byte(crc>>24)]
		lo &= lo - 1
	}
	hi := rem >> 16
	for hi != 0 {
		k := bits.TrailingZeros32(hi)
		tab := &crc32cNibbleTabHi[k]
		crc = tab[0][crc&0xf] ^
			tab[1][(crc>>4)&0xf] ^
			tab[2][(crc>>8)&0xf] ^
			tab[3][(crc>>12)&0xf] ^
			tab[4][(crc>>16)&0xf] ^
			tab[5][(crc>>20)&0xf] ^
			tab[6][(crc>>24)&0xf] ^
			tab[7][crc>>28]
		hi &= hi - 1
	}
	return crc
}

// crc32cWordDelta computes the exact Castagnoli CRC32C XOR delta caused by
// XORing the 8-byte little-endian word at byteOff (in a totalLen-byte buffer)
// with delta. Only the minimal contiguous changed byte span is folded.
func crc32cWordDelta(delta uint64, byteOff, totalLen int) uint32 {
	lo := bits.TrailingZeros64(delta) >> 3
	hi := 7 - (bits.LeadingZeros64(delta) >> 3)
	var crc uint32
	if lo == hi {
		crc = castagnoliTable[byte(delta>>uint(lo<<3))]
	} else {
		for i := lo; i <= hi; i++ {
			b := byte(delta >> uint(i<<3))
			crc = castagnoliTable[byte(crc)^b] ^ (crc >> 8)
		}
	}
	rem := uint32(totalLen - (byteOff + hi + 1))
	return shiftCRC32CZeroBytes(crc, rem)
}

// ColumnSpec describes one densely bit-packed unsigned integer column.
type ColumnSpec struct {
	BitWidth uint8 // 1..64
}

type colMeta struct {
	byteOffset uint32
	wordCount  uint32
	bitWidth   uint8
	mask       uint64
}

// InPlaceLeaf holds one IPM1 dense bit-packed columnar leaf and its exact
// Castagnoli CRC32C covering Bytes.
//
// Invariants:
//   - Bytes holds [header (32 B) | colDir (colCount*16 B) | 8-byte-aligned packed columns].
//   - StoredCRC == crc32.Checksum(Bytes, crc32c.Table).
//   - Not safe for concurrent mutation; concurrent read-only access is safe.
type InPlaceLeaf struct {
	Bytes      []byte
	StoredCRC  uint32
	colCount   int
	rowCount   int
	dataOffset int
	widenCount uint32
	cols       []colMeta
}

func columnWordCount(rowCount int, bitWidth uint8) (uint32, bool) {
	if rowCount < 0 {
		return 0, false
	}
	if rowCount == 0 {
		return 0, true
	}
	if bitWidth == 0 || bitWidth > 64 {
		return 0, false
	}
	hi, lo := bits.Mul64(uint64(rowCount), uint64(bitWidth))
	if hi != 0 {
		return 0, false
	}
	words := ((lo - 1) >> 6) + 1
	if words > math.MaxUint32/8 {
		return 0, false
	}
	return uint32(words), true
}

func widthMask(bitWidth uint8) uint64 {
	if bitWidth == 64 {
		return ^uint64(0)
	}
	return (uint64(1) << uint(bitWidth)) - 1
}

// NewInPlaceLeaf allocates a zero-initialized IPM1 leaf with the given column
// bit-widths and row count, computing its initial Castagnoli CRC32C.
func NewInPlaceLeaf(specs []ColumnSpec, rowCount int) (*InPlaceLeaf, error) {
	initGF2Tables()
	if len(specs) == 0 || len(specs) > math.MaxUint16 || rowCount < 0 || uint64(rowCount) > math.MaxUint32 {
		return nil, ErrInvalidSpec
	}
	dataOff64 := uint64(ipm1HeaderBytes) + uint64(len(specs))*uint64(ipm1ColDirBytes)
	if dataOff64 > math.MaxUint32 {
		return nil, ErrInvalidSpec
	}
	cols := make([]colMeta, len(specs))
	cur := dataOff64
	for i, s := range specs {
		words, ok := columnWordCount(rowCount, s.BitWidth)
		if !ok {
			return nil, ErrInvalidSpec
		}
		colBytes := uint64(words) << 3
		if cur+colBytes > math.MaxUint32 {
			return nil, ErrInvalidSpec
		}
		cols[i] = colMeta{
			byteOffset: uint32(cur),
			wordCount:  words,
			bitWidth:   s.BitWidth,
			mask:       widthMask(s.BitWidth),
		}
		cur += colBytes
	}
	buf := make([]byte, int(cur))
	copy(buf[0:4], MagicIPM1)
	buf[4] = ipm1Version
	buf[5] = 0
	binary.LittleEndian.PutUint16(buf[6:8], uint16(len(specs)))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(rowCount))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(dataOff64))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(cur))
	binary.LittleEndian.PutUint32(buf[20:24], 0)
	binary.LittleEndian.PutUint32(buf[24:28], 0)
	binary.LittleEndian.PutUint32(buf[28:32], 0)
	for i, c := range cols {
		off := ipm1HeaderBytes + i*ipm1ColDirBytes
		binary.LittleEndian.PutUint32(buf[off:off+4], c.byteOffset)
		binary.LittleEndian.PutUint32(buf[off+4:off+8], c.wordCount)
		buf[off+8] = c.bitWidth
	}
	return &InPlaceLeaf{
		Bytes:      buf,
		StoredCRC:  crc32.Checksum(buf, castagnoliTable),
		colCount:   len(specs),
		rowCount:   rowCount,
		dataOffset: int(dataOff64),
		cols:       cols,
	}, nil
}

// OpenInPlaceLeaf validates an IPM1 byte image with its trailing 4-byte
// Castagnoli CRC32C and returns a zero-copy view over raw[:len(raw)-4].
func OpenInPlaceLeaf(raw []byte) (*InPlaceLeaf, error) {
	initGF2Tables()
	if len(raw) < ipm1HeaderBytes+ipm1TrailerCRC {
		return nil, ErrInvalidFormat
	}
	bodyLen := len(raw) - ipm1TrailerCRC
	body := raw[:bodyLen]
	if string(body[0:4]) != MagicIPM1 || body[4] != ipm1Version || body[5] != 0 {
		return nil, ErrInvalidFormat
	}
	colCount := int(binary.LittleEndian.Uint16(body[6:8]))
	rowCountU := binary.LittleEndian.Uint32(body[8:12])
	dataOff := binary.LittleEndian.Uint32(body[12:16])
	totalBytes := binary.LittleEndian.Uint32(body[16:20])
	reserved0 := binary.LittleEndian.Uint32(body[20:24])
	widenCount := binary.LittleEndian.Uint32(body[24:28])
	reserved1 := binary.LittleEndian.Uint32(body[28:32])
	if colCount == 0 || reserved0 != 0 || reserved1 != 0 ||
		uint64(totalBytes) != uint64(bodyLen) || bodyLen&7 != 0 {
		return nil, ErrInvalidFormat
	}
	wantCRC := binary.LittleEndian.Uint32(raw[bodyLen:])
	if crc32.Checksum(body, castagnoliTable) != wantCRC {
		return nil, ErrCRCMismatch
	}
	expectDataOff := uint64(ipm1HeaderBytes) + uint64(colCount)*uint64(ipm1ColDirBytes)
	if uint64(dataOff) != expectDataOff || dataOff&7 != 0 || uint64(dataOff) > uint64(bodyLen) {
		return nil, ErrInvalidFormat
	}
	if uint64(rowCountU) > uint64(math.MaxInt) {
		return nil, ErrInvalidFormat
	}
	rowCount := int(rowCountU)
	cols := make([]colMeta, colCount)
	cur := expectDataOff
	for i := range colCount {
		off := ipm1HeaderBytes + i*ipm1ColDirBytes
		colOff := binary.LittleEndian.Uint32(body[off : off+4])
		wordCount := binary.LittleEndian.Uint32(body[off+4 : off+8])
		bw := body[off+8]
		if body[off+9] != 0 || body[off+10] != 0 || body[off+11] != 0 ||
			binary.LittleEndian.Uint32(body[off+12:off+16]) != 0 {
			return nil, ErrInvalidFormat
		}
		expectWords, ok := columnWordCount(rowCount, bw)
		if !ok || wordCount != expectWords || uint64(colOff) != cur || colOff&7 != 0 {
			return nil, ErrInvalidFormat
		}
		cur += uint64(wordCount) << 3
		if cur > uint64(bodyLen) {
			return nil, ErrInvalidFormat
		}
		cols[i] = colMeta{
			byteOffset: colOff,
			wordCount:  wordCount,
			bitWidth:   bw,
			mask:       widthMask(bw),
		}
	}
	if cur != uint64(bodyLen) {
		return nil, ErrInvalidFormat
	}
	return &InPlaceLeaf{
		Bytes:      body,
		StoredCRC:  wantCRC,
		colCount:   colCount,
		rowCount:   rowCount,
		dataOffset: int(dataOff),
		widenCount: widenCount,
		cols:       cols,
	}, nil
}

// SerializeInto appends Bytes followed by the 4-byte little-endian StoredCRC to dst.
func (l *InPlaceLeaf) SerializeInto(dst []byte) []byte {
	dst = append(dst, l.Bytes...)
	return binary.LittleEndian.AppendUint32(dst, l.StoredCRC)
}

// ColCount returns the number of columns in the leaf.
func (l *InPlaceLeaf) ColCount() int { return l.colCount }

// RowCount returns the number of rows in the leaf.
func (l *InPlaceLeaf) RowCount() int { return l.rowCount }

// ColumnBitWidth returns the current bit-width of column col.
func (l *InPlaceLeaf) ColumnBitWidth(col int) uint8 { return l.cols[col].bitWidth }

// WidenCount returns how many times a column has been widened due to overflow.
func (l *InPlaceLeaf) WidenCount() uint32 { return l.widenCount }

// Verify checks StoredCRC against a full Castagnoli CRC32C scan of Bytes.
func (l *InPlaceLeaf) Verify() error {
	if l == nil || len(l.Bytes) < ipm1HeaderBytes {
		return ErrInvalidFormat
	}
	if crc32.Checksum(l.Bytes, castagnoliTable) != l.StoredCRC {
		return ErrCRCMismatch
	}
	return nil
}

// Get returns the packed unsigned value at (col, row).
func (l *InPlaceLeaf) Get(col, row int) (uint64, error) {
	if col < 0 || col >= l.colCount || row < 0 || row >= l.rowCount {
		return 0, ErrOutOfRange
	}
	return l.getUnchecked(col, row), nil
}

func (l *InPlaceLeaf) getUnchecked(col, row int) uint64 {
	c := &l.cols[col]
	bw := uint(c.bitWidth)
	if bw == 64 {
		byteOff := int(c.byteOffset) + (row << 3)
		return binary.LittleEndian.Uint64(l.Bytes[byteOff : byteOff+8])
	}
	bitPos := uint64(row) * uint64(bw)
	byteOff := int(c.byteOffset) + int((bitPos>>6)<<3)
	bitOff := uint(bitPos & 63)
	w0 := binary.LittleEndian.Uint64(l.Bytes[byteOff : byteOff+8])
	if bitOff+bw <= 64 {
		return (w0 >> bitOff) & c.mask
	}
	loBits := 64 - bitOff
	w1 := binary.LittleEndian.Uint64(l.Bytes[byteOff+8 : byteOff+16])
	return ((w0 >> bitOff) | (w1 << loBits)) & c.mask
}

// UpdateInPlace mutates (col, row) to newVal.
//
// When newVal fits within the column's current bit-width (the common case),
// only the exact packed bits are modified in place (zero bloat, 0 allocs) and
// StoredCRC is updated incrementally in O(log T) via GF(2) linearity.
// When newVal exceeds the current bit-width, only column col is widened
// inline to the minimum required width, StoredCRC is refreshed, and widened
// is returned as true.
func (l *InPlaceLeaf) UpdateInPlace(col, row int, newVal uint64) (widened bool, err error) {
	if col < 0 || col >= l.colCount || row < 0 || row >= l.rowCount {
		return false, ErrOutOfRange
	}
	c := &l.cols[col]
	bw := uint(c.bitWidth)
	if bw < 64 && (newVal>>bw) != 0 {
		if err := l.widenColumn(col, row, newVal); err != nil {
			return false, err
		}
		return true, nil
	}
	bitPos := uint64(row) * uint64(bw)
	byteOff := int(c.byteOffset) + int((bitPos>>6)<<3)
	bitOff := uint(bitPos & 63)
	totalLen := len(l.Bytes)
	body := l.Bytes

	if bitOff+bw <= 64 {
		oldW0 := binary.LittleEndian.Uint64(body[byteOff : byteOff+8])
		newW0 := (oldW0 &^ (c.mask << bitOff)) | ((newVal & c.mask) << bitOff)
		delta0 := oldW0 ^ newW0
		if delta0 != 0 {
			binary.LittleEndian.PutUint64(body[byteOff:byteOff+8], newW0)
			l.StoredCRC ^= crc32cWordDelta(delta0, byteOff, totalLen)
		}
		return false, nil
	}

	loBits := 64 - bitOff
	loMask := (uint64(1) << loBits) - 1
	hiBits := bw - loBits
	hiMask := (uint64(1) << hiBits) - 1

	oldW0 := binary.LittleEndian.Uint64(body[byteOff : byteOff+8])
	newW0 := (oldW0 &^ (loMask << bitOff)) | ((newVal & loMask) << bitOff)
	delta0 := oldW0 ^ newW0
	if delta0 != 0 {
		binary.LittleEndian.PutUint64(body[byteOff:byteOff+8], newW0)
		l.StoredCRC ^= crc32cWordDelta(delta0, byteOff, totalLen)
	}

	byteOff1 := byteOff + 8
	oldW1 := binary.LittleEndian.Uint64(body[byteOff1 : byteOff1+8])
	newW1 := (oldW1 &^ hiMask) | ((newVal >> loBits) & hiMask)
	delta1 := oldW1 ^ newW1
	if delta1 != 0 {
		binary.LittleEndian.PutUint64(body[byteOff1:byteOff1+8], newW1)
		l.StoredCRC ^= crc32cWordDelta(delta1, byteOff1, totalLen)
	}
	return false, nil
}

// widenColumn expands only column col to fit newVal, keeping every other
// column's packed bits verbatim and updating header offsets and StoredCRC.
func (l *InPlaceLeaf) widenColumn(col, row int, newVal uint64) error {
	newWidth := uint8(bits.Len64(newVal))
	if newWidth <= l.cols[col].bitWidth {
		newWidth = l.cols[col].bitWidth
	}
	newWords, ok := columnWordCount(l.rowCount, newWidth)
	if !ok {
		return ErrInvalidSpec
	}
	oldBytes := uint64(l.cols[col].wordCount) << 3
	newBytes := uint64(newWords) << 3
	growth := int64(newBytes) - int64(oldBytes)
	newTotal := uint64(len(l.Bytes)) + uint64(growth)
	if newTotal > math.MaxUint32 {
		return ErrInvalidSpec
	}

	newMask := widthMask(newWidth)
	newBuf := make([]byte, int(newTotal))
	// Copy header + directory + all columns before col verbatim.
	colStart := int(l.cols[col].byteOffset)
	copy(newBuf[:colStart], l.Bytes[:colStart])

	// Re-pack only column col with the wider bit-width.
	newColSlice := newBuf[colStart : colStart+int(newBytes)]
	newBW := uint(newWidth)
	for r := range l.rowCount {
		v := l.getUnchecked(col, r)
		if r == row {
			v = newVal
		}
		v &= newMask
		bitPos := uint64(r) * uint64(newBW)
		wOff := int((bitPos >> 6) << 3)
		bitOff := uint(bitPos & 63)
		w0 := binary.LittleEndian.Uint64(newColSlice[wOff:wOff+8]) | (v << bitOff)
		binary.LittleEndian.PutUint64(newColSlice[wOff:wOff+8], w0)
		if bitOff+newBW > 64 {
			w1 := binary.LittleEndian.Uint64(newColSlice[wOff+8:wOff+16]) | (v >> (64 - bitOff))
			binary.LittleEndian.PutUint64(newColSlice[wOff+8:wOff+16], w1)
		}
	}

	// Copy all columns after col verbatim.
	oldEnd := colStart + int(oldBytes)
	newEnd := colStart + int(newBytes)
	copy(newBuf[newEnd:], l.Bytes[oldEnd:])

	// Update metadata and directory entries.
	l.cols[col].bitWidth = newWidth
	l.cols[col].wordCount = newWords
	l.cols[col].mask = newMask
	dirOff := ipm1HeaderBytes + col*ipm1ColDirBytes
	binary.LittleEndian.PutUint32(newBuf[dirOff+4:dirOff+8], newWords)
	newBuf[dirOff+8] = newWidth
	for i := col + 1; i < l.colCount; i++ {
		shifted := uint32(uint64(l.cols[i].byteOffset) + uint64(growth))
		l.cols[i].byteOffset = shifted
		dOff := ipm1HeaderBytes + i*ipm1ColDirBytes
		binary.LittleEndian.PutUint32(newBuf[dOff:dOff+4], shifted)
	}
	l.widenCount++
	binary.LittleEndian.PutUint32(newBuf[16:20], uint32(newTotal))
	binary.LittleEndian.PutUint32(newBuf[24:28], l.widenCount)

	l.Bytes = newBuf
	l.StoredCRC = crc32.Checksum(newBuf, castagnoliTable)
	return nil
}
