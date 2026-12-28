package storeio

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// OpenCompactVRT1Stripe validates the VRS1 header, CRC32C, schema match, and
// contiguous column directory bounds with zero heap allocations.
func OpenCompactVRT1Stripe(src []byte, schema *VRT1Schema) (CompactVRT1Stripe, error) {
	if schema == nil {
		return CompactVRT1Stripe{}, ErrCompactVRT1Schema
	}
	if len(src) < vrt1StripeHeaderBytes+vrt1StripeCRCBytes {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: truncated header", ErrCompactVRT1Corrupt)
	}
	if src[0] != vrt1StripeMagic[0] || src[1] != vrt1StripeMagic[1] ||
		src[2] != vrt1StripeMagic[2] || src[3] != vrt1StripeMagic[3] {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: bad magic", ErrCompactVRT1Corrupt)
	}
	if src[4] != vrt1StripeVersion {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: unsupported version %d", ErrCompactVRT1Corrupt, src[4])
	}
	if src[5] != 0 {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: non-zero flags %#x", ErrCompactVRT1Corrupt, src[5])
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	if colCount != len(schema.cols) {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: column count %d != %d", ErrCompactVRT1Corrupt, colCount, len(schema.cols))
	}
	rowCount := binary.LittleEndian.Uint32(src[8:12])
	if rowCount > MaxVRT1StripeRows {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: row count %d exceeds cap", ErrCompactVRT1Corrupt, rowCount)
	}
	bodyEnd := len(src) - vrt1StripeCRCBytes
	wantCRC := binary.LittleEndian.Uint32(src[bodyEnd:])
	if gotCRC := crc32.Checksum(src[:bodyEnd], vrt1StripeCRCTable); gotCRC != wantCRC {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: CRC32C mismatch", ErrCompactVRT1Corrupt)
	}
	dirEnd := vrt1StripeHeaderBytes + colCount*8
	if dirEnd > bodyEnd {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: truncated column directory", ErrCompactVRT1Corrupt)
	}
	expectedOff := uint32(dirEnd)
	for i := range colCount {
		off := binary.LittleEndian.Uint32(src[vrt1StripeHeaderBytes+i*8:])
		ln := binary.LittleEndian.Uint32(src[vrt1StripeHeaderBytes+i*8+4:])
		if off != expectedOff || ln == 0 || uint64(off)+uint64(ln) > uint64(bodyEnd) {
			return CompactVRT1Stripe{}, fmt.Errorf("%w: invalid directory entry for col %d", ErrCompactVRT1Corrupt, i)
		}
		expectedOff = off + ln
	}
	if int(expectedOff) != bodyEnd {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: trailing bytes before CRC", ErrCompactVRT1Corrupt)
	}
	return CompactVRT1Stripe{
		src:      src,
		schema:   schema,
		rowCount: int(rowCount),
		dirOff:   vrt1StripeHeaderBytes,
	}, nil
}

// RowCount returns the number of rows in the stripe.
func (s CompactVRT1Stripe) RowCount() int { return s.rowCount }

func (s CompactVRT1Stripe) columnBlock(col int) (codec VRT1ColumnCodec, nulls, body []byte, err error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return 0, nil, nil, ErrCompactVRT1Schema
	}
	off := binary.LittleEndian.Uint32(s.src[s.dirOff+col*8:])
	ln := binary.LittleEndian.Uint32(s.src[s.dirOff+col*8+4:])
	blk := s.src[off : off+ln]
	if len(blk) < 1 {
		return 0, nil, nil, ErrCompactVRT1Corrupt
	}
	tag := blk[0]
	if (tag & 0xf0) != 0 {
		return 0, nil, nil, fmt.Errorf("%w: non-zero block reserved bits", ErrCompactVRT1Corrupt)
	}
	hasNulls := (tag & 1) != 0
	codec = VRT1ColumnCodec((tag >> 1) & 7)
	pos := 1
	if hasNulls {
		nb := vrt1BitmapBytes(s.rowCount)
		if len(blk)-pos < nb {
			return 0, nil, nil, fmt.Errorf("%w: truncated column NULL bitmap", ErrCompactVRT1Corrupt)
		}
		nulls = blk[pos : pos+nb]
		if !vrt1UnusedBitmapBitsZero(nulls, s.rowCount) {
			return 0, nil, nil, fmt.Errorf("%w: non-zero unused NULL bitmap bits", ErrCompactVRT1Corrupt)
		}
		pos += nb
	}
	return codec, nulls, blk[pos:], nil
}

func (s CompactVRT1Stripe) checkNullAt(nulls []byte, row int) bool {
	return len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
}

// ReadRowInt64 projects a single int64/timestamp value without decoding the column.
func (s CompactVRT1Stripe) ReadRowInt64(col, row int) (int64, bool, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return 0, false, ErrCompactVRT1Schema
	}
	kind := s.schema.cols[col].kind
	if kind != VRT1ColInt64 && kind != VRT1ColTimestamp {
		return 0, false, ErrCompactVRT1Type
	}
	if row < 0 || row >= s.rowCount {
		return 0, false, fmt.Errorf("%w: row %d out of range", ErrCompactVRT1Corrupt, row)
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return 0, false, err
	}
	if s.checkNullAt(nulls, row) {
		return 0, true, nil
	}
	switch codec {
	case vrt1CodecConst:
		if len(body) != 8 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		return int64(binary.LittleEndian.Uint64(body)), false, nil
	case vrt1CodecFOR:
		if len(body) < 9 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		minV := binary.LittleEndian.Uint64(body[0:8])
		width := body[8]
		if width > 64 || len(body)-9 != vrt1PackedBytes(s.rowCount, width) {
			return 0, false, ErrCompactVRT1Corrupt
		}
		return int64(minV + vrt1UnpackBitAt(body[9:], row, width)), false, nil
	case vrt1CodecDeltaFOR:
		if len(body) < 17 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		firstV := int64(binary.LittleEndian.Uint64(body[0:8]))
		minD := int64(binary.LittleEndian.Uint64(body[8:16]))
		width := body[16]
		if width > 64 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		firstNonNull := 0
		for firstNonNull < s.rowCount && s.checkNullAt(nulls, firstNonNull) {
			firstNonNull++
		}
		if firstNonNull >= s.rowCount {
			return 0, false, ErrCompactVRT1Corrupt
		}
		deltaCount := s.rowCount - 1 - firstNonNull
		if len(body)-17 != vrt1PackedBytes(deltaCount, width) {
			return 0, false, ErrCompactVRT1Corrupt
		}
		cur := uint64(firstV)
		if row == firstNonNull {
			return firstV, false, nil
		}
		packed := body[17:]
		for i := firstNonNull + 1; i <= row; i++ {
			if s.checkNullAt(nulls, i) {
				continue
			}
			delta := vrt1UnpackBitAt(packed, i-(firstNonNull+1), width)
			cur += uint64(minD) + delta
		}
		return int64(cur), false, nil
	default:
		return 0, false, ErrCompactVRT1Corrupt
	}
}

func vrt1OpenTextDict(body []byte, rows int) (dictCount, endsOff, dataOff, codesOff int, ok bool) {
	if len(body) < 2 {
		return 0, 0, 0, 0, false
	}
	dictCount = int(binary.LittleEndian.Uint16(body[0:2]))
	if dictCount == 0 || dictCount > maxVRT1DictEntries {
		return 0, 0, 0, 0, false
	}
	endsOff = 2
	dataOff = endsOff + dictCount*4
	codesOff = len(body) - rows
	if dataOff > codesOff || codesOff < 0 {
		return 0, 0, 0, 0, false
	}
	return dictCount, endsOff, dataOff, codesOff, true
}

// ReadRowText projects a single text value into dst.
func (s CompactVRT1Stripe) ReadRowText(dst []byte, col, row int, scratch *VRT1StripeScratch) ([]byte, bool, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return dst, false, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColText {
		return dst, false, ErrCompactVRT1Type
	}
	if row < 0 || row >= s.rowCount {
		return dst, false, fmt.Errorf("%w: row %d out of range", ErrCompactVRT1Corrupt, row)
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return dst, false, err
	}
	if s.checkNullAt(nulls, row) {
		return dst, true, nil
	}
	switch codec {
	case vrt1CodecTextDict:
		dictCount, endsOff, dataOff, codesOff, ok := vrt1OpenTextDict(body, s.rowCount)
		if !ok {
			return dst, false, ErrCompactVRT1Corrupt
		}
		code := int(body[codesOff+row])
		if code >= dictCount {
			return dst, false, ErrCompactVRT1Corrupt
		}
		var start uint32
		if code > 0 {
			start = binary.LittleEndian.Uint32(body[endsOff+(code-1)*4:])
		}
		end := binary.LittleEndian.Uint32(body[endsOff+code*4:])
		dataLen := uint32(codesOff - dataOff)
		if end < start || end > dataLen {
			return dst, false, ErrCompactVRT1Corrupt
		}
		return append(dst, body[dataOff+int(start):dataOff+int(end)]...), false, nil
	case vrt1CodecStructural:
		if scratch == nil {
			scratch = &VRT1StripeScratch{}
		}
		if err := DecodeStructuralColumnInto(&scratch.structCol, body); err != nil {
			return dst, false, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		out, err := scratch.structCol.DecodeRow(dst, row)
		if err != nil {
			return dst, false, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		return out, false, nil
	default:
		return dst, false, ErrCompactVRT1Corrupt
	}
}

// ProjectInt64ColumnInto decodes one int64/timestamp column with zero heap allocs warm.
func (s CompactVRT1Stripe) ProjectInt64ColumnInto(dst []int64, nullsDst []byte, col int) ([]int64, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	kind := s.schema.cols[col].kind
	if kind != VRT1ColInt64 && kind != VRT1ColTimestamp {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	n := s.rowCount
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
	nullsDst = copyNullBitmapInto(nullsDst, nulls, n)
	switch codec {
	case vrt1CodecConst:
		if n == 0 {
			if len(body) != 0 {
				return nil, nil, ErrCompactVRT1Corrupt
			}
			return dst, nullsDst, nil
		}
		if len(body) != 8 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		val := int64(binary.LittleEndian.Uint64(body))
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dst[i] = 0
			} else {
				dst[i] = val
			}
		}
		return dst, nullsDst, nil
	case vrt1CodecFOR:
		if len(body) < 9 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		minV := binary.LittleEndian.Uint64(body[0:8])
		width := body[8]
		if width > 64 || len(body)-9 != vrt1PackedBytes(n, width) {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		packed := body[9:]
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dst[i] = 0
				continue
			}
			dst[i] = int64(minV + vrt1UnpackBitAt(packed, i, width))
		}
		return dst, nullsDst, nil
	case vrt1CodecDeltaFOR:
		if len(body) < 17 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		firstV := int64(binary.LittleEndian.Uint64(body[0:8]))
		minD := int64(binary.LittleEndian.Uint64(body[8:16]))
		width := body[16]
		if width > 64 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		firstNonNull := 0
		for firstNonNull < n && s.checkNullAt(nulls, firstNonNull) {
			dst[firstNonNull] = 0
			firstNonNull++
		}
		if firstNonNull >= n {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		deltaCount := n - 1 - firstNonNull
		if len(body)-17 != vrt1PackedBytes(deltaCount, width) {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		packed := body[17:]
		cur := uint64(firstV)
		dst[firstNonNull] = firstV
		for i := firstNonNull + 1; i < n; i++ {
			if s.checkNullAt(nulls, i) {
				dst[i] = 0
				continue
			}
			cur += uint64(minD) + vrt1UnpackBitAt(packed, i-(firstNonNull+1), width)
			dst[i] = int64(cur)
		}
		return dst, nullsDst, nil
	default:
		return nil, nil, ErrCompactVRT1Corrupt
	}
}

// ProjectFloat64ColumnInto decodes one float64 column via ALP with zero allocs warm.
func (s CompactVRT1Stripe) ProjectFloat64ColumnInto(dst []float64, nullsDst []byte, col int, scratch *VRT1StripeScratch) ([]float64, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColFloat64 {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	if codec != vrt1CodecALP {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	if scratch == nil {
		scratch = &VRT1StripeScratch{}
	}
	rest, err := OpenALP(body, &scratch.alpView)
	if err != nil || len(rest) != 0 {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	dst, err = scratch.alpView.DecodeALPFloat64Into(dst[:0], &scratch.alp)
	if err != nil || len(dst) != s.rowCount {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	nullsDst = copyNullBitmapInto(nullsDst, nulls, s.rowCount)
	return dst, nullsDst, nil
}

// ProjectBoolColumnInto decodes one packed bool column with zero allocs warm.
func (s CompactVRT1Stripe) ProjectBoolColumnInto(dst []bool, nullsDst []byte, col int) ([]bool, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColBool {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	n := s.rowCount
	if codec != vrt1CodecBoolPack || len(body) != vrt1BitmapBytes(n) || !vrt1UnusedBitmapBitsZero(body, n) {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	if cap(dst) < n {
		dst = make([]bool, n)
	} else {
		dst = dst[:n]
	}
	for i := range n {
		if s.checkNullAt(nulls, i) {
			dst[i] = false
		} else {
			dst[i] = (body[i>>3] & (1 << (uint(i) & 7))) != 0
		}
	}
	return dst, copyNullBitmapInto(nullsDst, nulls, n), nil
}

// ProjectUUIDColumnInto decodes one UUID column with zero allocs warm.
func (s CompactVRT1Stripe) ProjectUUIDColumnInto(dst [][16]byte, nullsDst []byte, col int) ([][16]byte, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColUUID {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	n := s.rowCount
	if cap(dst) < n {
		dst = make([][16]byte, n)
	} else {
		dst = dst[:n]
	}
	switch codec {
	case vrt1CodecConst:
		if len(body) != 16 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		if n > 0 {
			var u [16]byte
			copy(u[:], body)
			for i := range n {
				if s.checkNullAt(nulls, i) {
					dst[i] = [16]byte{}
				} else {
					dst[i] = u
				}
			}
		}
	case vrt1CodecUUIDRaw:
		if len(body) != n*16 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dst[i] = [16]byte{}
			} else {
				copy(dst[i][:], body[i*16:i*16+16])
			}
		}
	default:
		return nil, nil, ErrCompactVRT1Corrupt
	}
	return dst, copyNullBitmapInto(nullsDst, nulls, n), nil
}

// ProjectTextColumnInto decodes one text column with zero heap allocs warm.
func (s CompactVRT1Stripe) ProjectTextColumnInto(dstBytes []byte, dstSpans [][]byte, nullsDst []byte, col int, scratch *VRT1StripeScratch) ([]byte, [][]byte, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColText {
		return nil, nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, nil, err
	}
	n := s.rowCount
	if cap(dstSpans) < n {
		dstSpans = make([][]byte, n)
	} else {
		dstSpans = dstSpans[:n]
	}
	nullsDst = copyNullBitmapInto(nullsDst, nulls, n)
	switch codec {
	case vrt1CodecTextDict:
		dictCount, endsOff, dataOff, codesOff, ok := vrt1OpenTextDict(body, n)
		if !ok {
			return nil, nil, nil, ErrCompactVRT1Corrupt
		}
		data := body[dataOff:codesOff]
		codes := body[codesOff:]
		var prev uint32
		for d := range dictCount {
			end := binary.LittleEndian.Uint32(body[endsOff+d*4:])
			if end < prev || end > uint32(len(data)) {
				return nil, nil, nil, ErrCompactVRT1Corrupt
			}
			prev = end
		}
		if int(prev) != len(data) {
			return nil, nil, nil, ErrCompactVRT1Corrupt
		}
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dstSpans[i] = nil
				continue
			}
			code := int(codes[i])
			if code >= dictCount {
				return nil, nil, nil, ErrCompactVRT1Corrupt
			}
			var st uint32
			if code > 0 {
				st = binary.LittleEndian.Uint32(body[endsOff+(code-1)*4:])
			}
			en := binary.LittleEndian.Uint32(body[endsOff+code*4:])
			dstSpans[i] = data[st:en]
		}
		return dstBytes, dstSpans, nullsDst, nil
	case vrt1CodecStructural:
		if scratch == nil {
			scratch = &VRT1StripeScratch{}
		}
		if err := DecodeStructuralColumnInto(&scratch.structCol, body); err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		if scratch.structCol.Len() != n {
			return nil, nil, nil, ErrCompactVRT1Corrupt
		}
		dstBytes, dstSpans, err = scratch.structCol.DecodeAllInto(dstBytes[:0], dstSpans[:0], &scratch.structural)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		if len(nulls) != 0 {
			for i := range n {
				if s.checkNullAt(nulls, i) {
					dstSpans[i] = nil
				}
			}
		}
		return dstBytes, dstSpans, nullsDst, nil
	default:
		return nil, nil, nil, ErrCompactVRT1Corrupt
	}
}

func copyNullBitmapInto(dst, src []byte, rows int) []byte {
	if len(src) == 0 {
		return dst[:0]
	}
	nb := vrt1BitmapBytes(rows)
	if cap(dst) < nb {
		dst = make([]byte, nb)
	} else {
		dst = dst[:nb]
	}
	copy(dst, src[:nb])
	return dst
}
