package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

var wideSkipCRCTable = crc32.MakeTable(crc32.Castagnoli)

type vsk1HashSet struct {
	slots   []uint64
	uniq    []uint64
	hasZero bool
}

func (s *vsk1HashSet) reset(minCap int) {
	size := 256
	for size < minCap {
		size <<= 1
	}
	if cap(s.slots) < size {
		s.slots = make([]uint64, size)
	} else {
		s.slots = s.slots[:size]
		clear(s.slots)
	}
	s.uniq = s.uniq[:0]
	s.hasZero = false
}

func (s *vsk1HashSet) add(h uint64) bool {
	if h == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		s.uniq = append(s.uniq, 0)
		return true
	}
	mask := uint64(len(s.slots) - 1)
	idx := (h ^ (h >> 32)) & mask
	for {
		cur := s.slots[idx]
		if cur == h {
			return false
		}
		if cur == 0 {
			s.slots[idx] = h
			s.uniq = append(s.uniq, h)
			return true
		}
		idx = (idx + 1) & mask
	}
}

func hashBytesFNV64(b []byte) uint64 {
	h := vsk1FNVOffset64
	for _, c := range b {
		h ^= uint64(c)
		h *= vsk1FNVPrime64
	}
	return vsk1Mix64(h)
}

// encodeColumnFilter builds a CRC32C-protected standalone VTT1
// token+trigram filter trailer directly from a TypeBytes column using O(N)
// streaming deduplication of both strings and hashes. If the encoded filter
// cannot possibly fit in colVTTBudget bytes, it bails out immediately and
// returns (dst, false, nil) without completing the scan or building Fuse8.
func (builder *ColumnarWideLeafBuilder) encodeColumnFilter(
	dst []byte,
	col *columnbatch.Column,
	rows int,
	colVTTBudget int,
) ([]byte, bool, error) {
	if colVTTBudget <= vsk1TTHdrLen || rows <= 0 {
		return dst, false, nil
	}
	var localBuilder ColumnarWideLeafBuilder
	if builder == nil {
		builder = &localBuilder
	}
	maxSafeKeys := colVTTBudget - vsk1TTHdrLen
	// Size hash sets so load factor stays <= 0.5 up to maxSafeKeys.
	minSlots := (maxSafeKeys + 1) * 2
	builder.tokSet.reset(minSlots)
	builder.triSet.reset(minSlots)
	rawHashes := builder.rawHashes[:0]

	// Compact bounded open-addressing table for skipping duplicate string values
	// (stores row+1; 0 = empty). 8-step probe cap guarantees zero rehashing.
	valSlots := 1024
	for valSlots < rows*2 && valSlots < (1<<16) {
		valSlots <<= 1
	}
	if cap(builder.valSeen) < valSlots {
		builder.valSeen = make([]uint32, valSlots)
	}
	valSeen := builder.valSeen[:valSlots]
	clear(valSeen)
	valMask := uint64(valSlots - 1)

	hasFold := false
	for r := 0; r < rows; r++ {
		if col.IsNull(r) {
			continue
		}
		s := col.Bytes(r)
		// Skip duplicate values using bounded linear probing.
		if len(s) > 0 {
			vh := hashBytesFNV64(s)
			slot := vh & valMask
			dup := false
			for step := 0; step < 8; step++ {
				ent := valSeen[slot]
				if ent == 0 {
					valSeen[slot] = uint32(r + 1)
					break
				}
				if bytes.Equal(col.Bytes(int(ent-1)), s) {
					dup = true
					break
				}
				slot = (slot + 1) & valMask
			}
			if dup {
				continue
			}
		}
		if !hasFold && vsk1TextHasFoldToASCII(s) {
			hasFold = true
		}
		// Extract & deduplicate token hashes.
		rawHashes = vsk1AppendValueTokenHashes(rawHashes[:0], s)
		for _, h := range rawHashes {
			if builder.tokSet.add(h) {
				if len(builder.tokSet.uniq)+len(builder.triSet.uniq) > maxSafeKeys {
					builder.rawHashes = rawHashes[:0]
					return dst, false, nil
				}
			}
		}
		// Extract & deduplicate trigram hashes.
		rawHashes = vsk1AppendValueTrigramHashes(rawHashes[:0], s)
		for _, h := range rawHashes {
			if builder.triSet.add(h) {
				if len(builder.tokSet.uniq)+len(builder.triSet.uniq) > maxSafeKeys {
					builder.rawHashes = rawHashes[:0]
					return dst, false, nil
				}
			}
		}
	}
	builder.rawHashes = rawHashes[:0]

	uniqTok := builder.tokSet.uniq
	uniqTri := builder.triSet.uniq
	if len(uniqTok) == 0 && len(uniqTri) == 0 {
		return dst, false, nil
	}

	var (
		flags       uint8
		tokSegLen   uint32
		tokSegCount uint16
		tokSeed     uint32
		triSegLen   uint32
		triSegCount uint16
		triSeed     uint32
	)
	start := len(dst)
	dst = slices.Grow(dst, vsk1TTHdrLen)[:start+vsk1TTHdrLen]
	if len(uniqTok) > 0 {
		if fp, sl, sc, sd, ok := vsk1BuildFuse8Filter(uniqTok, 0x544f4b4e, &builder.vttScratch); ok {
			if len(dst)-start+len(fp) > colVTTBudget {
				return dst[:start], false, nil
			}
			flags |= VSK1TTFlagHasToken
			tokSegLen = sl
			tokSegCount = sc
			tokSeed = sd
			dst = append(dst, fp...)
		}
	}
	if len(uniqTri) > 0 {
		if fp, sl, sc, sd, ok := vsk1BuildFuse8Filter(uniqTri, 0x54524947, &builder.vttScratch); ok {
			if len(dst)-start+len(fp) > colVTTBudget {
				return dst[:start], false, nil
			}
			flags |= VSK1TTFlagHasTrigram
			triSegLen = sl
			triSegCount = sc
			triSeed = sd
			dst = append(dst, fp...)
		}
	}
	if hasFold {
		flags |= VSK1TTFlagHasFoldToASCII
	}

	hdr := dst[start : start+vsk1TTHdrLen]
	hdr[0] = vsk1TTMagic0
	hdr[1] = vsk1TTMagic1
	hdr[2] = vsk1TTMagic2
	hdr[3] = vsk1TTMagic3
	hdr[4] = vsk1TTVersion
	hdr[5] = flags
	hdr[6] = 0
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], tokSegLen)
	binary.LittleEndian.PutUint16(hdr[12:14], tokSegCount)
	binary.LittleEndian.PutUint16(hdr[14:16], triSegCount)
	binary.LittleEndian.PutUint32(hdr[16:20], tokSeed)
	binary.LittleEndian.PutUint32(hdr[20:24], triSegLen)
	binary.LittleEndian.PutUint32(hdr[24:28], triSeed)
	sum := vsk1CRC32(hdr[:vsk1TTCRCOffset], dst[start+vsk1TTHdrLen:])
	binary.LittleEndian.PutUint32(hdr[vsk1TTCRCOffset:vsk1TTHdrLen], sum)
	return dst, true, nil
}

// appendColumnFilter reserves worst-case min/max space for the remaining
// columns. Omit optional VTT1 data if the filter would exceed the leaf budget.
func (b *ColumnarWideLeafBuilder) appendColumnFilter(dst []byte, start int, wb *columnbatch.WideBatch, ci int) ([]byte, error) {
	budget := ColumnarWideSkipMaxTotalBytes - (len(dst) - start) - 4
	for j := ci + 1; j < len(wb.Cols); j++ {
		budget -= 2
		switch wb.Cols[j].Type {
		case columnbatch.TypeBytes:
			budget -= 4 + 2*ColumnarWideSkipMaxBoundBytes
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeFloat64:
			budget -= 16
		case columnbatch.TypeBool:
			budget -= 2
		}
	}
	budget = min(budget, ColumnarWideSkipMaxInlineVTT1BytesPerCol)
	if budget <= vsk1TTHdrLen {
		return dst, nil
	}
	at := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst, fitted, err := b.encodeColumnFilter(dst, &wb.Cols[ci], wb.Rows, budget)
	size := len(dst) - at - 4
	if err != nil || !fitted || size <= 0 || size > budget {
		return dst[:at], err
	}
	binary.LittleEndian.PutUint32(dst[at:], uint32(size))
	return dst, nil
}

// BuildColumnarWideSkipMetaInto constructs a CRC32C-protected WSK1 skip trailer
// for wb, embedding VTT1 Binary-Fuse3 token+trigram filters for every column
// index listed in skipTextCols (must be TypeBytes).
func BuildColumnarWideSkipMetaInto(
	dst []byte,
	wb *columnbatch.WideBatch,
	skipTextCols []int,
	builder *ColumnarWideLeafBuilder,
) ([]byte, error) {
	if wb == nil || wb.Rows < 0 || wb.Rows > ColumnarWideLeafMaxRows || len(wb.Cols) > columnbatch.MaxBatchCols {
		return dst, fmt.Errorf("%w: wide skip batch bounds", ErrInvalidWrite)
	}
	numCols := len(wb.Cols)
	if numCols == 0 {
		return dst, fmt.Errorf("%w: wide skip requires at least one column", ErrInvalidWrite)
	}
	// One bit per column avoids a heap allocation on wide batches.
	var wantVTT [(columnbatch.MaxBatchCols + 63) / 64]uint64
	for _, ci := range skipTextCols {
		if ci >= 0 && ci < numCols && wb.Cols[ci].Type == columnbatch.TypeBytes {
			wantVTT[ci/64] |= 1 << (ci % 64)
		}
	}

	start := len(dst)
	tableEnd := columnarWideSkipHeaderBytes + numCols*4
	dst = slices.Grow(dst, tableEnd)[:start+tableEnd]
	// Store offsets relative to start inside the table area.
	for ci := range numCols {
		relOff := len(dst) - start
		binary.LittleEndian.PutUint32(dst[start+columnarWideSkipHeaderBytes+ci*4:], uint32(relOff))

		col := &wb.Cols[ci]
		if !col.Type.Valid() || col.Rows != wb.Rows {
			return dst[:start], fmt.Errorf("%w: wide skip col %d invalid", ErrInvalidWrite, ci)
		}
		var flags uint8
		hasNull := false
		if wb.Rows == 0 {
			flags |= wideSkipAllNull
			dst = append(dst, uint8(col.Type), flags)
			continue
		}

		metaPos := len(dst)
		dst = append(dst, uint8(col.Type), 0) // patch flags after computing bounds/VTT1

		// Fuse null check + min/max computation in a single pass per column.
		first := true
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			var minV, maxV int64
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				v := col.I64[r]
				if first {
					minV, maxV = v, v
					first = false
				} else {
					if v < minV {
						minV = v
					}
					if v > maxV {
						maxV = v
					}
				}
			}
			if first {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				flags |= wideSkipHasMinMax
				dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
				dst = binary.LittleEndian.AppendUint64(dst, uint64(maxV))
			}

		case columnbatch.TypeFloat64:
			var minV, maxV float64
			hasNaN := false
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				v := col.F64[r]
				if math.IsNaN(v) {
					hasNaN = true
				} else if first {
					minV, maxV = v, v
					first = false
				} else {
					if v < minV {
						minV = v
					}
					if v > maxV {
						maxV = v
					}
				}
			}
			if first && !hasNaN {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				if !hasNaN {
					flags |= wideSkipHasMinMax
					dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(minV))
					dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(maxV))
				}
			}

		case columnbatch.TypeBool:
			minB, maxB := uint8(1), uint8(0)
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				first = false
				if col.Bool(r) {
					maxB = 1
				} else {
					minB = 0
				}
			}
			if first {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				flags |= wideSkipHasMinMax
				dst = append(dst, minB, maxB)
			}

		case columnbatch.TypeBytes:
			var minB, maxB []byte
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				v := col.Bytes(r)
				if first {
					minB, maxB = v, v
					first = false
				} else {
					if bytes.Compare(v, minB) < 0 {
						minB = v
					}
					if bytes.Compare(v, maxB) > 0 {
						maxB = v
					}
				}
			}
			if first {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				if len(minB) > ColumnarWideSkipMaxBoundBytes {
					minB = minB[:ColumnarWideSkipMaxBoundBytes]
				}
				if len(maxB) > ColumnarWideSkipMaxBoundBytes {
					maxB = maxB[:ColumnarWideSkipMaxBoundBytes]
					flags |= wideSkipMaxTruncated
				}
				flags |= wideSkipHasMinMax
				dst = binary.LittleEndian.AppendUint16(dst, uint16(len(minB)))
				dst = append(dst, minB...)
				dst = binary.LittleEndian.AppendUint16(dst, uint16(len(maxB)))
				dst = append(dst, maxB...)

				if wantVTT[ci/64]&(1<<(ci%64)) != 0 {
					before := len(dst)
					var err error
					dst, err = builder.appendColumnFilter(dst, start, wb, ci)
					if err != nil {
						return dst[:start], fmt.Errorf("%w: build VTT1 col %d: %w", ErrInvalidWrite, ci, err)
					}
					if len(dst) > before {
						flags |= wideSkipHasVTT1
					}
				}
			}

		default:
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
				} else {
					first = false
				}
			}
			if first {
				flags |= wideSkipAllNull
			}
			if hasNull {
				flags |= wideSkipHasNull
			}
		}
		dst[metaPos+1] = flags
	}

	hdr := dst[start : start+columnarWideSkipHeaderBytes]
	copy(hdr[0:4], ColumnarWideSkipMagic)
	hdr[4] = ColumnarWideSkipVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(numCols))
	crc := crc32.Checksum(dst[start+columnarWideSkipHeaderBytes:], wideSkipCRCTable)
	binary.LittleEndian.PutUint32(hdr[8:12], crc)
	return dst, nil
}

// StripColumnarWideSkipVTT1Into copies a validated WSK1 skip trailer into dst
// with all embedded VTT1 token+trigram filters removed while preserving every
// column's null flags and min/max bounds. Used as a last-resort fallback if a
// leaf with huge keys or many columns would otherwise exceed 64 KiB.
func StripColumnarWideSkipVTT1Into(dst, src []byte, expectCols int) ([]byte, error) {
	if _, err := OpenWideBlockSkipView(src, expectCols); err != nil {
		return dst, err
	}
	colCount := expectCols
	start := len(dst)
	tableEnd := columnarWideSkipHeaderBytes + colCount*4
	dst = slices.Grow(dst, tableEnd)[:start+tableEnd]
	for ci := range colCount {
		relOff := len(dst) - start
		binary.LittleEndian.PutUint32(dst[start+columnarWideSkipHeaderBytes+ci*4:], uint32(relOff))
		entryStart := int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+ci*4:]))
		entryEnd := len(src)
		if ci+1 < colCount {
			entryEnd = int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+(ci+1)*4:]))
		}
		entry := src[entryStart:entryEnd]
		flags := entry[1]
		if flags&wideSkipHasVTT1 == 0 {
			dst = append(dst, entry...)
			continue
		}
		// Strip trailing vttLen(4) + VTT1 bytes and clear wideSkipHasVTT1.
		pos := 2
		if flags&wideSkipHasMinMax != 0 {
			minLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2 + minLen
			maxLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2 + maxLen
		}
		dst = append(dst, entry[0], flags&^wideSkipHasVTT1)
		dst = append(dst, entry[2:pos]...)
	}
	hdr := dst[start : start+columnarWideSkipHeaderBytes]
	copy(hdr[0:4], ColumnarWideSkipMagic)
	hdr[4] = ColumnarWideSkipVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(colCount))
	crc := crc32.Checksum(dst[start+columnarWideSkipHeaderBytes:], wideSkipCRCTable)
	binary.LittleEndian.PutUint32(hdr[8:12], crc)
	return dst, nil
}
