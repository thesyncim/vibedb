package columnbatch

import (
	"encoding/binary"
	"math/bits"
)

// CompressedOpScratch owns reusable, pointer-free scratch buffers for
// zero-decompress operators so steady-state execution achieves 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type CompressedOpScratch struct {
	i64       []int64
	f64       []float64
	u32       []uint32
	u32b      []uint32
	dictOffs  []uint32
	dictOffsB []uint32
	hashTab   []uint64
	// Time bucket aggregation state.
	bucketKeys []int64
	bucketCnts []uint64
	bucketTab  []uint64
	// Join state (CSR build-side row index).
	joinCounts  []uint32
	joinOffsets []uint32
	joinCursor  []uint32
	joinRows    []uint32
	codeMap     EncodedDictCodeMap
	// Group-by state indexed directly by integer dictionary code.
	grpCounts []uint64
	grpI64    []int64
	grpF64    []float64
	// Reusable template decode scratch (no per-call heap allocations).
	tmpBytes   []byte
	tplMatches []bool
	// Reusable small-dim join lookup buffers (0 allocs warm).
	joinDimOff []uint32
	joinDimCnt []uint32
	joinDimIdx []uint32
	// Scratch for FSST/LIKE literal parsing and compressed-domain symbol DFA.
	kmpLPS  []int
	fsstDFA []uint8
	// Reusable wide-stripe chunk decode scratch.
	wideBatch Batch
	wideCol   Column
	matchBits [MaxDictEntries / 64]uint64
}

func growScratch[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, n)
	}
	return buf[:n]
}

func (sc *CompressedOpScratch) ensureI64(n int) []int64 {
	sc.i64 = growScratch(sc.i64, n)
	return sc.i64
}

func (sc *CompressedOpScratch) ensureF64(n int) []float64 {
	sc.f64 = growScratch(sc.f64, n)
	return sc.f64
}

func (sc *CompressedOpScratch) ensureU32(n int) []uint32 {
	sc.u32 = growScratch(sc.u32, n)
	return sc.u32
}

func (sc *CompressedOpScratch) ensureU32b(n int) []uint32 {
	sc.u32b = growScratch(sc.u32b, n)
	return sc.u32b
}

func (sc *CompressedOpScratch) ensureHashTab(minSlots int) []uint64 {
	size := 16
	for size < minSlots {
		size <<= 1
	}
	if cap(sc.hashTab) < size {
		sc.hashTab = make([]uint64, size)
	} else {
		sc.hashTab = sc.hashTab[:size]
		clear(sc.hashTab)
	}
	return sc.hashTab
}

// stripeColInfo locates a single column inside a validated standard or wide VCSB stripe.
type stripeColInfo struct {
	rows     int
	colType  ColType
	enc      Encoding
	colFlags uint8
	scale    int8
	hasNulls bool
	allNull  bool
	nullData []byte // raw LE uint64 words when hasNulls && !allNull
	data     []byte // encoding payload after optional null bitset
}

func (ci *stripeColInfo) isNull(row int) bool {
	if ci.allNull {
		return true
	}
	if !ci.hasNulls {
		return false
	}
	w := row >> 6
	word := binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
	return (word>>(uint(row)&63))&1 != 0
}

func (ci *stripeColInfo) nullWord(blockIdx, blockRows int) uint64 {
	if ci.allNull {
		if blockRows >= 64 {
			return ^uint64(0)
		}
		return (uint64(1) << uint(blockRows)) - 1
	}
	if !ci.hasNulls {
		return 0
	}
	word := binary.LittleEndian.Uint64(ci.nullData[blockIdx*8 : blockIdx*8+8])
	if blockRows < 64 {
		word &= (uint64(1) << uint(blockRows)) - 1
	}
	return word
}

// parseStripeColEntry parses and validates one column frame starting at pos.
func parseStripeColEntry(src []byte, pos, rows int) (stripeColInfo, int, error) {
	sp, next, err := parseStripeColSpan(src, pos)
	if err != nil {
		return stripeColInfo{}, 0, err
	}
	payload := src[sp.payloadStart:sp.payloadEnd]
	ci := stripeColInfo{
		rows:     rows,
		colType:  sp.colType,
		enc:      sp.enc,
		colFlags: sp.colFlags,
		scale:    sp.scale,
		data:     payload,
	}
	if rows > 0 {
		switch sp.colFlags {
		case colFlagAllNull:
			ci.hasNulls = true
			ci.allNull = true
		case 0:
			nb := NullWords(rows) * 8
			if len(payload) < nb {
				return ci, 0, ErrCorruptStream
			}
			ci.hasNulls = true
			ci.nullData = payload[:nb]
			ci.data = payload[nb:]
		}
	}
	return ci, next, nil
}

// locateStripeCol validates the VCSB header, CRC32C, and column framing, returning
// the parsed metadata and payload slice for colIdx without heap allocations.
func locateStripeCol(src []byte, colIdx int) (stripeColInfo, error) {
	var out stripeColInfo
	if colIdx < 0 {
		return out, ErrBoundsExceeded
	}
	numCols, rows, err := parseStripeHeader(src, true, true)
	if err != nil {
		return out, err
	}
	if colIdx >= numCols {
		return out, ErrBoundsExceeded
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		ci, nextPos, err := parseStripeColEntry(src, pos, rows)
		if err != nil {
			return out, err
		}
		if i == colIdx {
			out = ci
		}
		pos = nextPos
	}
	if pos != len(src) {
		return out, ErrCorruptStream
	}
	return out, nil
}

func locateStripeColsMulti(src []byte, colIdxs []int, dst []stripeColInfo) error {
	numCols, rows, err := parseStripeHeader(src, true, true)
	if err != nil {
		return err
	}
	for _, ci := range colIdxs {
		if ci < 0 || ci >= numCols {
			return ErrBoundsExceeded
		}
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		ci, nextPos, err := parseStripeColEntry(src, pos, rows)
		if err != nil {
			return err
		}
		for k, target := range colIdxs {
			if target == i {
				dst[k] = ci
			}
		}
		pos = nextPos
	}
	if pos != len(src) {
		return ErrCorruptStream
	}
	return nil
}

// VerifiedStripe caches validated VCSB header and column metadata after ONE
// CRC32C check so multi-predicate evaluation validates each immutable stripe
// exactly once instead of once per predicate.
type VerifiedStripe struct {
	rows int
	cols []stripeColInfo
}

// OpenVerifiedStripe validates magic, version, flags, bounds, column framing,
// and CRC32C once, populating dst for zero-CRC multi-predicate evaluation.
func OpenVerifiedStripe(src []byte, dst *VerifiedStripe) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	numCols, rows, err := parseStripeHeader(src, true, true)
	if err != nil {
		return err
	}
	dst.cols = growScratch(dst.cols, numCols)
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		ci, nextPos, err := parseStripeColEntry(src, pos, rows)
		if err != nil {
			return err
		}
		dst.cols[i] = ci
		pos = nextPos
	}
	if pos != len(src) {
		return ErrCorruptStream
	}
	dst.rows = rows
	return nil
}

// NumCols returns the number of columns in the verified stripe.
func (vs *VerifiedStripe) NumCols() int { return len(vs.cols) }

// ColEncoding returns the Encoding of column colIdx (or EncRaw if out of range).
func (vs *VerifiedStripe) ColEncoding(colIdx int) Encoding {
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return EncRaw
	}
	return vs.cols[colIdx].enc
}

// FilterInt64Range evaluates lo <= col <= hi without re-computing CRC32C.
func (vs *VerifiedStripe) FilterInt64Range(colIdx int, lo, hi int64, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return vs.cols[colIdx].filterInt64Range(lo, hi, hasLo, hasHi, dst, sc)
}

// FilterFloat64Range evaluates lo <= col <= hi without re-computing CRC32C.
func (vs *VerifiedStripe) FilterFloat64Range(colIdx int, lo, hi float64, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return vs.cols[colIdx].filterFloat64Range(lo, hi, hasLo, hasHi, dst, sc)
}

// FilterDictEq evaluates col == needle without re-computing CRC32C.
func (vs *VerifiedStripe) FilterDictEq(colIdx int, needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return vs.cols[colIdx].filterDictEq(needle, dst, sc)
}

// FilterDictRange evaluates lo <= col <= hi without re-computing CRC32C.
func (vs *VerifiedStripe) FilterDictRange(colIdx int, lo, hi []byte, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return vs.cols[colIdx].filterDictRange(lo, hi, hasLo, hasHi, dst, sc)
}

// MatchTextEq evaluates exact text equality without re-computing CRC32C.
func (vs *VerifiedStripe) MatchTextEq(colIdx int, needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return vs.cols[colIdx].matchTextEq(needle, dst, sc)
}

// MatchTextLikeRange evaluates SQL LIKE / ILIKE over [rowLo, rowHi) without re-computing CRC32C.
func (vs *VerifiedStripe) MatchTextLikeRange(colIdx int, pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if caseInsensitive && !isASCIIString(pattern) {
		return dst, false, nil
	}
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return vs.cols[colIdx].matchTextLikeRange(pattern, caseInsensitive, rowLo, rowHi, dst, sc)
}

// StripeColEncodings validates the VCSB stripe header and CRC32C once and fills
// dst[k] with the Encoding of column colIdxs[k] (zero heap allocations).
func StripeColEncodings(src []byte, colIdxs []int, dst []Encoding) error {
	if len(colIdxs) == 0 {
		return nil
	}
	if len(dst) < len(colIdxs) {
		return ErrBoundsExceeded
	}
	numCols, rows, err := parseStripeHeader(src, true, true)
	if err != nil {
		return err
	}
	for _, ci := range colIdxs {
		if ci < 0 || ci >= numCols {
			return ErrBoundsExceeded
		}
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		ci, nextPos, err := parseStripeColEntry(src, pos, rows)
		if err != nil {
			return err
		}
		for k, target := range colIdxs {
			if target == i {
				dst[k] = ci.enc
			}
		}
		pos = nextPos
	}
	if pos != len(src) {
		return ErrCorruptStream
	}
	return nil
}

func emitValidMaskBits(valid uint64, base uint32, dst []uint32) []uint32 {
	for valid != 0 {
		bit := bits.TrailingZeros64(valid)
		dst = append(dst, base+uint32(bit))
		valid &= valid - 1
	}
	return dst
}

func (ci *stripeColInfo) emitNonNullRange(start, end int, dst []uint32) []uint32 {
	if start >= end || (ci != nil && ci.allNull) {
		return dst
	}
	if ci == nil || !ci.hasNulls {
		n := end - start
		out, pos := prepareU32Dst(dst, n)
		d := out[pos : pos+n]
		i := 0
		base := uint32(start)
		for ; i+4 <= n; i += 4 {
			w := d[i : i+4 : i+4]
			b := base + uint32(i)
			w[0] = b
			w[1] = b + 1
			w[2] = b + 2
			w[3] = b + 3
		}
		for ; i < n; i++ {
			d[i] = base + uint32(i)
		}
		return out
	}
	pos := start
	for pos < end {
		w := pos >> 6
		lo := uint(pos & 63)
		rem := 64 - int(lo)
		take := end - pos
		if take > rem {
			take = rem
		}
		nullW := binary.LittleEndian.Uint64(ci.nullData[w*8:w*8+8]) >> lo
		valid := ^nullW
		if take < 64 {
			valid &= (uint64(1) << uint(take)) - 1
		}
		dst = emitValidMaskBits(valid, uint32(pos), dst)
		pos += take
	}
	return dst
}

func (ci *stripeColInfo) nonNullInRange(start, end int) uint64 {
	if start >= end || (ci != nil && ci.allNull) {
		return 0
	}
	if ci == nil || !ci.hasNulls {
		return uint64(end - start)
	}
	var nulls uint64
	pos := start
	for pos < end {
		w := pos >> 6
		lo := uint(pos & 63)
		rem := 64 - int(lo)
		take := end - pos
		if take > rem {
			take = rem
		}
		nullW := binary.LittleEndian.Uint64(ci.nullData[w*8:w*8+8]) >> lo
		if take < 64 {
			nullW &= (uint64(1) << uint(take)) - 1
		}
		nulls += uint64(bits.OnesCount64(nullW))
		pos += take
	}
	return uint64(end-start) - nulls
}

func (ci *stripeColInfo) emitAllNonNull(dst []uint32) []uint32 {
	if ci == nil || ci.allNull || ci.rows == 0 {
		return dst
	}
	return ci.emitNonNullRange(0, ci.rows, dst)
}

func parseConstBytes(data []byte, checkMax bool) ([]byte, error) {
	if len(data) < 4 {
		return nil, ErrCorruptStream
	}
	l := binary.LittleEndian.Uint32(data[:4])
	if (checkMax && l > MaxCellLen) || uint64(l) != uint64(len(data)-4) {
		return nil, ErrCorruptStream
	}
	return data[4:], nil
}
