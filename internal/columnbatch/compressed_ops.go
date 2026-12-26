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
	u32c      []uint32
	dictOffs  []uint32
	dictOffsB []uint32
	hashTab   []uint64
	matchBits [MaxDictEntries / 64]uint64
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
	grpSeen   []uint8
	grpSumI64 []int64
	grpMinI64 []int64
	grpMaxI64 []int64
	grpSumF64 []float64
	grpMinF64 []float64
	grpMaxF64 []float64
	// Reusable template decode scratch (no per-call heap allocations).
	tmpBytes  []byte
	tplIds    []uint32
	tplCursor [tplMaxTemplates]int
	tplIntBuf [tplMaxTemplates][]int64
	tplStrOff [tplMaxTemplates][]uint32
	nullsU64  []uint64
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

func (sc *CompressedOpScratch) ensureU32c(n int) []uint32 {
	sc.u32c = growScratch(sc.u32c, n)
	return sc.u32c
}

func (sc *CompressedOpScratch) ensureU8(buf *[]uint8, n int) []uint8 {
	*buf = growScratch(*buf, n)
	return *buf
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

// validateStripeHeader verifies VCSB header magic, version, flags, bounds, and CRC32C.
func validateStripeHeader(src []byte) (numCols, rows int, err error) {
	if len(src) < stripeHeaderSize {
		return 0, 0, ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return 0, 0, ErrBadMagic
	}
	if src[4] != StripeVersion {
		return 0, 0, ErrBadVersion
	}
	if src[5] != 0 {
		return 0, 0, ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])
	if int(colsU16) > MaxBatchCols || rowsU32 > MaxWideStripeRows {
		return 0, 0, ErrBoundsExceeded
	}
	if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
		return 0, 0, ErrBadCRC
	}
	return int(colsU16), int(rowsU32), nil
}

// parseStripeColEntry parses and validates one column frame starting at pos.
func parseStripeColEntry(src []byte, pos, rows int) (stripeColInfo, int, error) {
	var ci stripeColInfo
	if pos+2 > len(src) {
		return ci, 0, ErrCorruptStream
	}
	nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
	pos += 2
	if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
		return ci, 0, ErrCorruptStream
	}
	pos += nameLen
	colType := ColType(src[pos])
	enc := Encoding(src[pos+1])
	colFlags := src[pos+2]
	scale := int8(src[pos+3])
	payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
	pos += 8
	if !colType.Valid() {
		return ci, 0, ErrInvalidColumn
	}
	if !enc.valid() {
		return ci, 0, ErrInvalidEncoding
	}
	if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
		return ci, 0, ErrBadFlags
	}
	if uint64(payloadLenU32) > uint64(len(src)-pos) {
		return ci, 0, ErrCorruptStream
	}
	payload := src[pos : pos+int(payloadLenU32)]
	pos += int(payloadLenU32)

	ci = stripeColInfo{
		rows:     rows,
		colType:  colType,
		enc:      enc,
		colFlags: colFlags,
		scale:    scale,
	}
	if rows > 0 {
		switch colFlags {
		case colFlagAllValid:
			ci.data = payload
		case colFlagAllNull:
			ci.hasNulls = true
			ci.allNull = true
			ci.data = payload
		case 0:
			nb := NullWords(rows) * 8
			if len(payload) < nb {
				return ci, 0, ErrCorruptStream
			}
			ci.hasNulls = true
			ci.nullData = payload[:nb]
			ci.data = payload[nb:]
		}
	} else {
		ci.data = payload
	}
	return ci, pos, nil
}

// locateStripeCol validates the VCSB header, CRC32C, and column framing, returning
// the parsed metadata and payload slice for colIdx without heap allocations.
func locateStripeCol(src []byte, colIdx int) (stripeColInfo, error) {
	var out stripeColInfo
	if colIdx < 0 {
		return out, ErrBoundsExceeded
	}
	numCols, rows, err := validateStripeHeader(src)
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
	numCols, rows, err := validateStripeHeader(src)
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

// parseStripeColSpans populates spans for numCols columns from an already-validated stripe.
func parseStripeColSpans(src []byte, numCols int, spans []stripeColSpan) {
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		nameStart := pos + 2
		nameEnd := nameStart + nameLen
		colType := ColType(src[nameEnd])
		enc := Encoding(src[nameEnd+1])
		colFlags := src[nameEnd+2]
		scale := int8(src[nameEnd+3])
		payloadLen := int(binary.LittleEndian.Uint32(src[nameEnd+4 : nameEnd+8]))
		payloadStart := nameEnd + 8
		payloadEnd := payloadStart + payloadLen
		spans[i] = stripeColSpan{
			nameStart: nameStart, nameEnd: nameEnd,
			colType: colType, enc: enc, colFlags: colFlags, scale: scale,
			payloadStart: payloadStart, payloadEnd: payloadEnd,
		}
		pos = payloadEnd
	}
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
	numCols, rows, err := validateStripeHeader(src)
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
	return filterEncodedInt64RangeCol(vs.cols[colIdx], lo, hi, hasLo, hasHi, dst, sc)
}

// FilterFloat64Range evaluates lo <= col <= hi without re-computing CRC32C.
func (vs *VerifiedStripe) FilterFloat64Range(colIdx int, lo, hi float64, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return filterEncodedFloat64RangeCol(vs.cols[colIdx], lo, hi, hasLo, hasHi, dst, sc)
}

// FilterDictEq evaluates col == needle without re-computing CRC32C.
func (vs *VerifiedStripe) FilterDictEq(colIdx int, needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return filterEncodedDictEqCol(vs.cols[colIdx], needle, dst, sc)
}

// FilterDictRange evaluates lo <= col <= hi without re-computing CRC32C.
func (vs *VerifiedStripe) FilterDictRange(colIdx int, lo, hi []byte, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	return filterEncodedDictRangeCol(vs.cols[colIdx], lo, hi, hasLo, hasHi, dst, sc)
}

// MatchTextEq evaluates exact text equality without re-computing CRC32C.
func (vs *VerifiedStripe) MatchTextEq(colIdx int, needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	dst = dst[:0]
	if colIdx < 0 || colIdx >= len(vs.cols) {
		return dst, false, ErrBoundsExceeded
	}
	ci := vs.cols[colIdx]
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesPayloadEq(&ci, ci.enc, ci.data, ci.rows, needle, dst, sc)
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
	ci := vs.cols[colIdx]
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if rowLo < 0 {
		rowLo = 0
	}
	if rowHi > ci.rows {
		rowHi = ci.rows
	}
	if ci.rows == 0 || rowLo >= rowHi || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesPayloadLikeRange(&ci, ci.enc, ci.data, ci.rows, pattern, caseInsensitive, rowLo, rowHi, dst, sc)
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
	numCols, rows, err := validateStripeHeader(src)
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

func emitNonNullRange(ci *stripeColInfo, start, end int, dst []uint32) []uint32 {
	if start >= end || (ci != nil && ci.allNull) {
		return dst
	}
	if ci == nil || !ci.hasNulls {
		for i := start; i < end; i++ {
			dst = append(dst, uint32(i))
		}
		return dst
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

func nonNullInRange(ci *stripeColInfo, start, end int) uint64 {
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

func emitAllNonNull(ci *stripeColInfo, dst []uint32) []uint32 {
	if ci == nil || ci.allNull || ci.rows == 0 {
		return dst
	}
	return emitNonNullRange(ci, 0, ci.rows, dst)
}
