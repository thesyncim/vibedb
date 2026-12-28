package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// WideBlockSkipView is a zero-copy, CRC32C-validated immutable view over an
// inline WSK1 skip trailer inside a wide "VCSB" leaf.
type WideBlockSkipView struct {
	raw      []byte
	colCount int
}

// OpenWideBlockSkipView strictly validates a WSK1 skip trailer (magic, version,
// reserved flags, column offset table, per-column bounds, embedded VTT1 CRC32C,
// and outer WSK1 CRC32C).
func OpenWideBlockSkipView(src []byte, expectCols int) (WideBlockSkipView, error) {
	corrupt := func(what string) (WideBlockSkipView, error) {
		return WideBlockSkipView{}, fmt.Errorf("%w: wide skip %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if len(src) < columnarWideSkipHeaderBytes {
		return corrupt("short header")
	}
	if string(src[0:4]) != ColumnarWideSkipMagic || src[4] != ColumnarWideSkipVersion || src[5] != 0 {
		return corrupt("header magic/version/flags")
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	if colCount <= 0 || colCount > columnbatch.MaxBatchCols || colCount != expectCols {
		return corrupt("col count")
	}
	wantCRC := binary.LittleEndian.Uint32(src[8:12])
	gotCRC := crc32.Checksum(src[columnarWideSkipHeaderBytes:], wideSkipCRCTable)
	if gotCRC != wantCRC {
		return corrupt("crc mismatch")
	}
	tableEnd := columnarWideSkipHeaderBytes + colCount*4
	if tableEnd > len(src) {
		return corrupt("offset table truncated")
	}
	prevOff := tableEnd
	for ci := range colCount {
		off := int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+ci*4:]))
		if off != prevOff || off >= len(src) {
			return corrupt("column offset order")
		}
		end := len(src)
		if ci+1 < colCount {
			end = int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+(ci+1)*4:]))
		}
		if end <= off || end > len(src) {
			return corrupt("column slice bounds")
		}
		if err := validateWideColSkipEntry(src[off:end]); err != nil {
			return corrupt(err.Error())
		}
		prevOff = end
	}
	if prevOff != len(src) {
		return corrupt("trailing bytes")
	}
	return WideBlockSkipView{raw: src, colCount: colCount}, nil
}

func validateWideColSkipEntry(entry []byte) error {
	if len(entry) < 2 {
		return fmt.Errorf("short col entry")
	}
	colType := columnbatch.ColType(entry[0])
	flags := entry[1]
	if !colType.Valid() {
		return fmt.Errorf("invalid col type")
	}
	if flags&^wideSkipAllColFlags != 0 {
		return fmt.Errorf("unknown col flags")
	}
	pos := 2
	if flags&wideSkipAllNull != 0 {
		if flags&(wideSkipHasMinMax|wideSkipHasVTT1|wideSkipMaxTruncated) != 0 || pos != len(entry) {
			return fmt.Errorf("all-null col has payload")
		}
		return nil
	}
	if flags&wideSkipHasMinMax != 0 {
		switch colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if pos+16 > len(entry) {
				return fmt.Errorf("int64 minmax truncated")
			}
			minV := int64(binary.LittleEndian.Uint64(entry[pos : pos+8]))
			maxV := int64(binary.LittleEndian.Uint64(entry[pos+8 : pos+16]))
			if minV > maxV {
				return fmt.Errorf("int64 min > max")
			}
			pos += 16
		case columnbatch.TypeFloat64:
			if pos+16 > len(entry) {
				return fmt.Errorf("float64 minmax truncated")
			}
			minV := math.Float64frombits(binary.LittleEndian.Uint64(entry[pos : pos+8]))
			maxV := math.Float64frombits(binary.LittleEndian.Uint64(entry[pos+8 : pos+16]))
			if math.IsNaN(minV) || math.IsNaN(maxV) || minV > maxV {
				return fmt.Errorf("float64 min/max invalid")
			}
			pos += 16
		case columnbatch.TypeBool:
			if pos+2 > len(entry) {
				return fmt.Errorf("bool minmax truncated")
			}
			if entry[pos] > 1 || entry[pos+1] > 1 || entry[pos] > entry[pos+1] {
				return fmt.Errorf("bool min/max invalid")
			}
			pos += 2
		case columnbatch.TypeBytes:
			if pos+2 > len(entry) {
				return fmt.Errorf("bytes min len truncated")
			}
			minLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2
			if minLen > ColumnarWideSkipMaxBoundBytes || pos+minLen+2 > len(entry) {
				return fmt.Errorf("bytes min bounds")
			}
			minB := entry[pos : pos+minLen]
			pos += minLen
			maxLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2
			if maxLen > ColumnarWideSkipMaxBoundBytes || pos+maxLen > len(entry) {
				return fmt.Errorf("bytes max bounds")
			}
			maxB := entry[pos : pos+maxLen]
			pos += maxLen
			if bytes.Compare(minB, maxB) > 0 {
				return fmt.Errorf("bytes min > max")
			}
		default:
			return fmt.Errorf("minmax unsupported for col type")
		}
	}
	if flags&wideSkipHasVTT1 != 0 {
		if colType != columnbatch.TypeBytes || pos+4 > len(entry) {
			return fmt.Errorf("vtt1 header bounds")
		}
		vttLen := uint64(binary.LittleEndian.Uint32(entry[pos : pos+4]))
		pos += 4
		if vttLen == 0 || vttLen != uint64(len(entry)-pos) {
			return fmt.Errorf("vtt1 length mismatch")
		}
		if _, err := DecodeTokenTrigramFilter(entry[pos : pos+int(vttLen)]); err != nil {
			return fmt.Errorf("vtt1 corrupt: %w", err)
		}
		pos += int(vttLen)
	}
	if pos != len(entry) {
		return fmt.Errorf("trailing col entry bytes")
	}
	return nil
}

// Raw returns the serialized WSK1 byte slice.
func (s WideBlockSkipView) Raw() []byte { return s.raw }

// Valid reports whether s holds validated WSK1 skip metadata.
func (s WideBlockSkipView) Valid() bool {
	return s.colCount > 0 && len(s.raw) >= columnarWideSkipHeaderBytes
}

// ColCount returns the number of columns described by s.
func (s WideBlockSkipView) ColCount() int { return s.colCount }

func (s WideBlockSkipView) colSlice(col int) ([]byte, bool) {
	if col < 0 || col >= s.colCount || len(s.raw) < columnarWideSkipHeaderBytes+s.colCount*4 {
		return nil, false
	}
	start := int(binary.LittleEndian.Uint32(s.raw[columnarWideSkipHeaderBytes+col*4:]))
	end := len(s.raw)
	if col+1 < s.colCount {
		end = int(binary.LittleEndian.Uint32(s.raw[columnarWideSkipHeaderBytes+(col+1)*4:]))
	}
	if start < 0 || end < start || end > len(s.raw) || end-start < 2 {
		return nil, false
	}
	return s.raw[start:end], true
}

// Int64Bounds returns the inline WSK1 min/max bounds and null flags for an
// int64/decimal column without allocating or touching overflow extents.
// When ok is false, callers must not drop or skip based on bounds.
func (s WideBlockSkipView) Int64Bounds(col int) (minV, maxV int64, hasNull, allNull, ok bool) {
	e, valid := s.colSlice(col)
	if !valid {
		return 0, 0, false, false, false
	}
	flags := e[1]
	allNull = flags&wideSkipAllNull != 0
	hasNull = allNull || flags&wideSkipHasNull != 0
	if allNull {
		return 0, 0, true, true, true
	}
	ct := columnbatch.ColType(e[0])
	if (ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal) || flags&wideSkipHasMinMax == 0 || len(e) < 18 {
		return 0, 0, hasNull, false, false
	}
	minV = int64(binary.LittleEndian.Uint64(e[2:10]))
	maxV = int64(binary.LittleEndian.Uint64(e[10:18]))
	return minV, maxV, hasNull, false, true
}

// CanSkipInt64Range reports whether lo <= col <= hi is provably disjoint from
// every non-null value in col. Guaranteed zero false positives and 0 allocs.
func (s WideBlockSkipView) CanSkipInt64Range(col int, lo, hi int64, hasLo, hasHi bool) bool {
	if hasLo && hasHi && lo > hi {
		return true
	}
	e, ok := s.colSlice(col)
	if !ok {
		return false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return true
	}
	ct := columnbatch.ColType(e[0])
	if (ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal) || flags&wideSkipHasMinMax == 0 || len(e) < 18 {
		return false
	}
	minV := int64(binary.LittleEndian.Uint64(e[2:10]))
	maxV := int64(binary.LittleEndian.Uint64(e[10:18]))
	if hasLo && maxV < lo {
		return true
	}
	if hasHi && minV > hi {
		return true
	}
	return false
}

// CanSkipFloat64Range reports whether lo <= col <= hi is provably disjoint from
// every non-null value in col. Guaranteed zero false positives and 0 allocs.
func (s WideBlockSkipView) CanSkipFloat64Range(col int, lo, hi float64, hasLo, hasHi bool) bool {
	if (hasLo && math.IsNaN(lo)) || (hasHi && math.IsNaN(hi)) {
		return false
	}
	if hasLo && hasHi && lo > hi {
		return true
	}
	e, ok := s.colSlice(col)
	if !ok {
		return false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeFloat64 || flags&wideSkipHasMinMax == 0 || len(e) < 18 {
		return false
	}
	minV := math.Float64frombits(binary.LittleEndian.Uint64(e[2:10]))
	maxV := math.Float64frombits(binary.LittleEndian.Uint64(e[10:18]))
	if hasLo && maxV < lo {
		return true
	}
	if hasHi && minV > hi {
		return true
	}
	return false
}

// CanSkipBoolEq reports whether col == target is provably absent from col.
func (s WideBlockSkipView) CanSkipBoolEq(col int, target bool) bool {
	e, ok := s.colSlice(col)
	if !ok {
		return false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeBool || flags&wideSkipHasMinMax == 0 || len(e) < 4 {
		return false
	}
	minB, maxB := e[2], e[3]
	if target {
		return maxB == 0
	}
	return minB == 1
}

func (s WideBlockSkipView) bytesMinMax(col int) (minB, maxB []byte, maxTrunc bool, allNull bool, ok bool) {
	e, found := s.colSlice(col)
	if !found {
		return nil, nil, false, false, false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return nil, nil, false, true, true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeBytes || flags&wideSkipHasMinMax == 0 || len(e) < 4 {
		return nil, nil, false, false, false
	}
	minLen := int(binary.LittleEndian.Uint16(e[2:4]))
	pos := 4
	if pos+minLen+2 > len(e) {
		return nil, nil, false, false, false
	}
	minB = e[pos : pos+minLen]
	pos += minLen
	maxLen := int(binary.LittleEndian.Uint16(e[pos : pos+2]))
	pos += 2
	if pos+maxLen > len(e) {
		return nil, nil, false, false, false
	}
	maxB = e[pos : pos+maxLen]
	return minB, maxB, flags&wideSkipMaxTruncated != 0, false, true
}

// CanSkipBytesRange reports whether lo <= col <= hi is provably disjoint from
// every non-null value in col. Sound even when stored max is prefix-truncated.
func (s WideBlockSkipView) CanSkipBytesRange(col int, lo, hi []byte, hasLo, hasHi bool) bool {
	if hasLo && hasHi && bytes.Compare(lo, hi) > 0 {
		return true
	}
	minB, maxB, maxTrunc, allNull, ok := s.bytesMinMax(col)
	if !ok {
		return false
	}
	if allNull {
		return true
	}
	if hasHi && bytes.Compare(hi, minB) < 0 {
		return true
	}
	if hasLo {
		if !maxTrunc {
			if bytes.Compare(lo, maxB) > 0 {
				return true
			}
		} else {
			n := min(len(lo), len(maxB))
			if bytes.Compare(lo[:n], maxB) > 0 {
				return true
			}
		}
	}
	return false
}

// CanSkipBytesEq reports whether col == val is provably absent from col.
func (s WideBlockSkipView) CanSkipBytesEq(col int, val []byte) bool {
	return s.CanSkipBytesRange(col, val, val, true, true)
}

func (s WideBlockSkipView) vttView(col int) (VSK1TokenTrigramView, bool, bool) {
	e, ok := s.colSlice(col)
	if !ok {
		return VSK1TokenTrigramView{}, false, false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return VSK1TokenTrigramView{}, true, true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeBytes || flags&wideSkipHasVTT1 == 0 {
		return VSK1TokenTrigramView{}, false, false
	}
	pos := 2
	if flags&wideSkipHasMinMax != 0 {
		if pos+2 > len(e) {
			return VSK1TokenTrigramView{}, false, false
		}
		minLen := int(binary.LittleEndian.Uint16(e[pos : pos+2]))
		pos += 2 + minLen
		if pos+2 > len(e) {
			return VSK1TokenTrigramView{}, false, false
		}
		maxLen := int(binary.LittleEndian.Uint16(e[pos : pos+2]))
		pos += 2 + maxLen
	}
	if pos+4 > len(e) {
		return VSK1TokenTrigramView{}, false, false
	}
	vttLen := int(binary.LittleEndian.Uint32(e[pos : pos+4]))
	pos += 4
	if vttLen <= 0 || pos+vttLen > len(e) {
		return VSK1TokenTrigramView{}, false, false
	}
	v, err := DecodeTokenTrigramFilter(e[pos : pos+vttLen])
	if err != nil {
		return VSK1TokenTrigramView{}, false, false
	}
	return v, false, true
}

// CanSkipLike reports whether SQL LIKE/ILIKE pattern is provably unmatched by
// every value in col using the embedded VTT1 Binary-Fuse3 token+trigram filter.
func (s WideBlockSkipView) CanSkipLike(col int, pattern []byte, caseInsensitive bool) bool {
	v, allNull, ok := s.vttView(col)
	if !ok {
		return false
	}
	if allNull {
		return true
	}
	return !TokenTrigramMayContainLike(v, pattern, caseInsensitive)
}

// CanSkipTokens reports whether the block provably cannot contain all given
// ASCII tokens using the embedded VTT1 Binary-Fuse3 token filter.
func (s WideBlockSkipView) CanSkipTokens(col int, tokens [][]byte) bool {
	v, allNull, ok := s.vttView(col)
	if !ok {
		return false
	}
	if allNull {
		return len(tokens) > 0
	}
	return !TokenTrigramMayContainTokens(v, tokens)
}

// HasVTT1 reports whether col carries an embedded VTT1 token+trigram filter.
func (s WideBlockSkipView) HasVTT1(col int) bool {
	_, _, ok := s.vttView(col)
	return ok
}
