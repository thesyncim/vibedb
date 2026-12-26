package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/pierrec/lz4/v4"
)

// DecodeRowProjectedInto decodes ONLY the single row at rowIdx for the
// requested 0-based column indices (cols == nil for all columns; non-nil empty
// []int{} for 0 columns with dst.Rows == 1) directly into dst.
//
// When dst is warm, this achieves 0 allocs/op for schemas with <= 64 columns
// and performs O(1) direct extraction for fixed-width, constant, FOR-bitpacked,
// dictionary, and dynamic encodings without decoding unreferenced rows.
func DecodeRowProjectedInto(dst *Batch, src []byte, rowIdx int, cols []int) error {
	return decodeRowProjected(dst, src, rowIdx, cols, false)
}

// DecodeRowProjectedTrustedCRCInto is like DecodeRowProjectedInto for callers
// whose enclosing storage page (e.g., storeio.PagePrimaryLeaf) has already
// verified a full-page CRC32C checksum and admitted the stripe.
func DecodeRowProjectedTrustedCRCInto(dst *Batch, src []byte, rowIdx int, cols []int) error {
	return decodeRowProjected(dst, src, rowIdx, cols, true)
}

func decodeRowProjected(dst *Batch, src []byte, rowIdx int, cols []int, skipCRC bool) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	if len(src) < stripeHeaderSize {
		return ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return ErrBadMagic
	}
	if src[4] != StripeVersion {
		return ErrBadVersion
	}
	if src[5] != 0 {
		return ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	if int(colsU16) > MaxBatchCols || rowsU32 > MaxBatchRows {
		return ErrBoundsExceeded
	}
	if !skipCRC {
		if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
			return ErrBadCRC
		}
	}

	numCols := int(colsU16)
	rows := int(rowsU32)
	if rowIdx < 0 || rowIdx >= rows {
		return ErrInvalidBatch
	}

	// Fast single-pass path when all columns are requested.
	if cols == nil {
		dst.Rows = 1
		dst.ClearSel()
		if cap(dst.Cols) >= numCols {
			dst.Cols = dst.Cols[:numCols]
		} else {
			old := dst.Cols
			dst.Cols = make([]Column, numCols)
			copy(dst.Cols, old)
		}
		pos := stripeHeaderSize
		for i := 0; i < numCols; i++ {
			if pos+2 > len(src) {
				dst.Reset()
				return ErrCorruptStream
			}
			nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
			pos += 2
			if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
				dst.Reset()
				return ErrCorruptStream
			}
			nameBytes := src[pos : pos+nameLen]
			pos += nameLen

			colType := ColType(src[pos])
			enc := Encoding(src[pos+1])
			colFlags := src[pos+2]
			scale := int8(src[pos+3])
			payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
			pos += 8

			if !colType.Valid() {
				dst.Reset()
				return ErrInvalidColumn
			}
			if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
				dst.Reset()
				return ErrBadFlags
			}
			remaining := uint64(len(src) - pos)
			if uint64(payloadLenU32) > remaining {
				dst.Reset()
				return ErrCorruptStream
			}
			payload := src[pos : pos+int(payloadLenU32)]
			pos += int(payloadLenU32)

			col := &dst.Cols[i]
			if col.Name != string(nameBytes) {
				col.Name = string(nameBytes)
			}
			col.Type = colType
			col.Scale = scale
			if err := decodeColumnRow(dst, col, enc, colFlags, rows, rowIdx, payload); err != nil {
				dst.Reset()
				return err
			}
		}
		if pos != len(src) {
			dst.Reset()
			return ErrCorruptStream
		}
		return nil
	}

	// Validate requested column indices before touching dst.
	for _, idx := range cols {
		if idx < 0 || idx >= numCols {
			return ErrBoundsExceeded
		}
	}

	var stackSpans [64]stripeColSpan
	var spans []stripeColSpan
	if numCols <= len(stackSpans) {
		spans = stackSpans[:numCols]
	} else {
		spans = make([]stripeColSpan, numCols)
	}

	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return ErrCorruptStream
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return ErrCorruptStream
		}
		nameStart := pos
		nameEnd := pos + nameLen
		pos = nameEnd

		colType := ColType(src[pos])
		enc := Encoding(src[pos+1])
		colFlags := src[pos+2]
		scale := int8(src[pos+3])
		payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		pos += 8

		if !colType.Valid() {
			return ErrInvalidColumn
		}
		if enc < EncRaw || enc > EncTemplate {
			return ErrInvalidEncoding
		}
		if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
			return ErrBadFlags
		}
		remaining := uint64(len(src) - pos)
		if uint64(payloadLenU32) > remaining {
			return ErrCorruptStream
		}
		payloadStart := pos
		payloadEnd := pos + int(payloadLenU32)
		pos = payloadEnd

		spans[i] = stripeColSpan{
			nameStart:    nameStart,
			nameEnd:      nameEnd,
			colType:      colType,
			enc:          enc,
			colFlags:     colFlags,
			scale:        scale,
			payloadStart: payloadStart,
			payloadEnd:   payloadEnd,
		}
	}
	if pos != len(src) {
		return ErrCorruptStream
	}

	outCols := len(cols)
	dst.Rows = 1
	dst.ClearSel()
	if cap(dst.Cols) >= outCols {
		dst.Cols = dst.Cols[:outCols]
	} else {
		old := dst.Cols
		dst.Cols = make([]Column, outCols)
		copy(dst.Cols, old)
	}

	for outIdx, srcIdx := range cols {
		sp := &spans[srcIdx]
		col := &dst.Cols[outIdx]
		nameBytes := src[sp.nameStart:sp.nameEnd]
		if col.Name != string(nameBytes) {
			col.Name = string(nameBytes)
		}
		col.Type = sp.colType
		col.Scale = sp.scale
		if err := decodeColumnRow(dst, col, sp.enc, sp.colFlags, rows, rowIdx, src[sp.payloadStart:sp.payloadEnd]); err != nil {
			dst.Reset()
			return err
		}
	}
	return nil
}

func validEncodingForColType(colType ColType, enc Encoding) bool {
	if enc == EncLZ4 {
		return true
	}
	switch colType {
	case TypeInt64, TypeDecimal:
		return enc == EncRaw || enc == EncConst || enc == EncRLE || enc == EncDeltaFOR || enc == EncDict || enc == EncDoD || enc == EncDictHash
	case TypeFloat64:
		return enc == EncRaw || enc == EncConst || enc == EncRLE || enc == EncDeltaFOR || enc == EncDict || enc == EncALP
	case TypeBool:
		return enc == EncRaw || enc == EncConst || enc == EncRLE
	case TypeBytes:
		return enc == EncRaw || enc == EncConst || enc == EncDict || enc == EncRLE || enc == EncDictHash || enc == EncFSST || enc == EncTemplate
	case TypeDynamic:
		return enc == EncRaw
	default:
		return false
	}
}

func decodeColumnRow(batch *Batch, col *Column, enc Encoding, colFlags uint8, rows, rowIdx int, payload []byte) error {
	col.Reset()

	data := payload
	isNull := false
	switch colFlags {
	case colFlagAllValid:
	case colFlagAllNull:
		isNull = true
	case 0:
		nw := NullWords(rows)
		nullBytes := nw * 8
		if len(data) < nullBytes {
			return ErrCorruptStream
		}
		if rem := rows & 63; rem != 0 {
			lastWord := binary.LittleEndian.Uint64(data[(nw-1)*8 : nw*8])
			mask := (uint64(1) << uint(rem)) - 1
			if lastWord&^mask != 0 {
				return ErrCorruptStream
			}
		}
		word := binary.LittleEndian.Uint64(data[(rowIdx>>6)*8 : (rowIdx>>6)*8+8])
		isNull = (word>>uint(rowIdx&63))&1 != 0
		data = data[nullBytes:]
	default:
		return ErrBadFlags
	}

	if enc == EncAllNull {
		if len(data) != 0 {
			return ErrCorruptStream
		}
		if colFlags != colFlagAllNull {
			return ErrInvalidEncoding
		}
		col.AppendNull()
		return nil
	}

	if isNull {
		if !validEncodingForColType(col.Type, enc) {
			return ErrInvalidEncoding
		}
		col.AppendNull()
		return nil
	}

	if enc == EncLZ4 {
		if len(data) < 4 {
			return ErrCorruptStream
		}
		rawLenU32 := binary.LittleEndian.Uint32(data[:4])
		if rawLenU32 == 0 || uint64(rawLenU32) > stripeMaxArenaSize {
			return ErrBoundsExceeded
		}
		rawLen := int(rawLenU32)
		if cap(batch.scratch) < rawLen {
			batch.scratch = make([]byte, rawLen)
		} else {
			batch.scratch = batch.scratch[:rawLen]
		}
		n, err := lz4.UncompressBlock(data[4:], batch.scratch)
		if err != nil || n != rawLen {
			return ErrCorruptStream
		}
		return decodeRawColumnRow(col, rows, rowIdx, batch.scratch[:n])
	}

	switch col.Type {
	case TypeInt64, TypeDecimal:
		return decodeInt64ColumnRow(col, enc, rows, rowIdx, data)
	case TypeFloat64:
		return decodeFloat64ColumnRow(batch, col, enc, rows, rowIdx, data)
	case TypeBool:
		return decodeBoolColumnRow(col, enc, rows, rowIdx, data)
	case TypeBytes:
		return decodeBytesColumnRow(batch, col, enc, colFlags, payload, rows, rowIdx, data)
	case TypeDynamic:
		if enc != EncRaw {
			return ErrInvalidEncoding
		}
		return decodeRawDynamicColumnRow(col, rows, rowIdx, data)
	default:
		return ErrInvalidColumn
	}
}

func decodeRawColumnRow(col *Column, rows, rowIdx int, data []byte) error {
	switch col.Type {
	case TypeInt64, TypeDecimal:
		return decodeInt64ColumnRow(col, EncRaw, rows, rowIdx, data)
	case TypeFloat64:
		return decodeFloat64ColumnRow(nil, col, EncRaw, rows, rowIdx, data)
	case TypeBool:
		return decodeBoolColumnRow(col, EncRaw, rows, rowIdx, data)
	case TypeBytes:
		return decodeRawBytesColumnRow(col, rows, rowIdx, data)
	case TypeDynamic:
		return decodeRawDynamicColumnRow(col, rows, rowIdx, data)
	default:
		return ErrInvalidColumn
	}
}

func decodeInt64ColumnRow(col *Column, enc Encoding, rows, rowIdx int, data []byte) error {
	switch enc {
	case EncRaw:
		if len(data) != rows*8 {
			return ErrCorruptStream
		}
		col.AppendInt64(int64(binary.LittleEndian.Uint64(data[rowIdx*8 : rowIdx*8+8])))
		return nil

	case EncConst:
		if len(data) != 8 {
			return ErrCorruptStream
		}
		col.AppendInt64(int64(binary.LittleEndian.Uint64(data)))
		return nil

	case EncDict:
		if len(data) < 3 {
			return ErrCorruptStream
		}
		dictCount := int(binary.LittleEndian.Uint16(data[0:2]))
		bw := int(data[2])
		if dictCount == 0 || dictCount > maxScalarDictEntries || dictCount > rows || bw > 8 {
			return ErrCorruptStream
		}
		valsEnd := 3 + dictCount*8
		packedLen := packedByteLen(rows, bw)
		if len(data) != valsEnd+packedLen {
			return ErrCorruptStream
		}
		code := unpackBitWidthAt(data[valsEnd:], rowIdx, bw)
		if code >= uint64(dictCount) {
			return ErrCorruptStream
		}
		off := 3 + int(code)*8
		col.AppendInt64(int64(binary.LittleEndian.Uint64(data[off : off+8])))
		return nil

	case EncRLE:
		if len(data) < 4 {
			return ErrCorruptStream
		}
		runsU32 := binary.LittleEndian.Uint32(data[:4])
		if runsU32 == 0 || runsU32 > uint32(rows) {
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if len(data) != 4+runs*10 {
			return ErrCorruptStream
		}
		curRow := 0
		off := 4
		var foundVal int64
		found := false
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			if runLen == 0 || curRow+runLen > rows {
				return ErrCorruptStream
			}
			if !found && rowIdx < curRow+runLen {
				foundVal = int64(binary.LittleEndian.Uint64(data[off+2 : off+10]))
				found = true
			}
			curRow += runLen
			off += 10
		}
		if curRow != rows || !found {
			return ErrCorruptStream
		}
		col.AppendInt64(foundVal)
		return nil

	case EncDeltaFOR:
		if len(data) < 10 {
			return ErrCorruptStream
		}
		mode := data[0]
		bw := int(data[1])
		if bw > 64 {
			return ErrCorruptStream
		}
		base := int64(binary.LittleEndian.Uint64(data[2:10]))
		switch mode {
		case 0: // FOR — O(1) random bit extraction.
			packed := data[10:]
			if len(packed) != packedByteLen(rows, bw) {
				return ErrCorruptStream
			}
			u := unpackBitWidthAt(packed, rowIdx, bw)
			col.AppendInt64(int64(uint64(base) + u))
			return nil
		case 1: // DeltaFOR — prefix sum up to rowIdx without allocating full vector.
			if len(data) < 18 {
				return ErrCorruptStream
			}
			minDelta := int64(binary.LittleEndian.Uint64(data[10:18]))
			packed := data[18:]
			if len(packed) != packedByteLen(rows-1, bw) {
				return ErrCorruptStream
			}
			col.AppendInt64(unpackDeltaInt64At(packed, base, minDelta, bw, rowIdx))
			return nil
		default:
			return ErrCorruptStream
		}

	case EncDoD:
		return decodeDoDRow(col, rows, rowIdx, data)

	case EncDictHash:
		return decodeDictHashInt64Row(col, rows, rowIdx, data)

	default:
		return ErrInvalidEncoding
	}
}

// unpackBitWidthAt extracts the idx-th bw-bit unsigned integer (0 <= bw <= 64)
// from packed in O(1) time. Caller must have validated len(packed) == packedByteLen(count, bw)
// and 0 <= idx < count.
func unpackBitWidthAt(packed []byte, idx, bw int) uint64 {
	if bw == 0 {
		return 0
	}
	if bw == 64 {
		off := idx * 8
		return binary.LittleEndian.Uint64(packed[off : off+8])
	}
	bitPos := uint64(idx) * uint64(bw)
	bytePos := int(bitPos >> 3)
	bitShift := uint(bitPos & 7)
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	if bitShift+ubw <= 64 && bytePos+8 <= len(packed) {
		return (binary.LittleEndian.Uint64(packed[bytePos:bytePos+8]) >> bitShift) & mask
	}
	acc := uint64(packed[bytePos]) >> bitShift
	have := 8 - bitShift
	bytePos++
	for have < ubw {
		acc |= uint64(packed[bytePos]) << have
		bytePos++
		have += 8
	}
	return acc & mask
}

// unpackDeltaInt64At computes the exact rowIdx-th value of a DeltaFOR stream
// without materializing the intermediate vector.
func unpackDeltaInt64At(packed []byte, first, minDelta int64, bw, rowIdx int) int64 {
	if rowIdx == 0 {
		return first
	}
	baseSum := uint64(first) + uint64(rowIdx)*uint64(minDelta)
	if bw == 0 {
		return int64(baseSum)
	}
	m := rowIdx
	var deltaSum uint64
	switch bw {
	case 1:
		fullBytes := m >> 3
		for bi := 0; bi < fullBytes; bi++ {
			deltaSum += uint64(bits.OnesCount8(packed[bi]))
		}
		if rem := m & 7; rem != 0 {
			mask := byte((1 << uint(rem)) - 1)
			deltaSum += uint64(bits.OnesCount8(packed[fullBytes] & mask))
		}
	case 2:
		fullBytes := m >> 2
		for bi := 0; bi < fullBytes; bi++ {
			b := packed[bi]
			deltaSum += uint64((b & 3) + ((b >> 2) & 3) + ((b >> 4) & 3) + (b >> 6))
		}
		if rem := m & 3; rem != 0 {
			b := packed[fullBytes]
			for k := 0; k < rem; k++ {
				deltaSum += uint64((b >> uint(k*2)) & 3)
			}
		}
	case 4:
		fullBytes := m >> 1
		for bi := 0; bi < fullBytes; bi++ {
			b := packed[bi]
			deltaSum += uint64((b & 0x0f) + (b >> 4))
		}
		if m&1 != 0 {
			deltaSum += uint64(packed[fullBytes] & 0x0f)
		}
	case 8:
		for _, b := range packed[:m] {
			deltaSum += uint64(b)
		}
	case 16:
		for i := 0; i < m; i++ {
			deltaSum += uint64(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
		}
	case 32:
		for i := 0; i < m; i++ {
			deltaSum += uint64(binary.LittleEndian.Uint32(packed[i*4 : i*4+4]))
		}
	case 64:
		for i := 0; i < m; i++ {
			deltaSum += binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
		}
	default:
		ubw := uint(bw)
		mask := (uint64(1) << ubw) - 1
		var acc uint64
		var accBits uint
		pos := 0
		for i := 0; i < m; i++ {
			for accBits+8 <= 64 && accBits < ubw {
				acc |= uint64(packed[pos]) << accBits
				pos++
				accBits += 8
			}
			var u uint64
			if accBits >= ubw {
				u = acc & mask
				acc >>= ubw
				accBits -= ubw
			} else {
				need := ubw - accBits
				b := uint64(packed[pos])
				pos++
				u = (acc | (b << accBits)) & mask
				acc = b >> need
				accBits = 8 - need
			}
			deltaSum += u
		}
	}
	return int64(baseSum + deltaSum)
}

func decodeFloat64ColumnRow(batch *Batch, col *Column, enc Encoding, rows, rowIdx int, data []byte) error {
	switch enc {
	case EncRaw:
		if len(data) != rows*8 {
			return ErrCorruptStream
		}
		col.AppendFloat64(math.Float64frombits(binary.LittleEndian.Uint64(data[rowIdx*8 : rowIdx*8+8])))
		return nil

	case EncConst:
		if len(data) != 8 {
			return ErrCorruptStream
		}
		col.AppendFloat64(math.Float64frombits(binary.LittleEndian.Uint64(data)))
		return nil

	case EncDict:
		if len(data) < 3 {
			return ErrCorruptStream
		}
		dictCount := int(binary.LittleEndian.Uint16(data[0:2]))
		bw := int(data[2])
		if dictCount == 0 || dictCount > maxScalarDictEntries || dictCount > rows || bw > 8 {
			return ErrCorruptStream
		}
		valsEnd := 3 + dictCount*8
		packedLen := packedByteLen(rows, bw)
		if len(data) != valsEnd+packedLen {
			return ErrCorruptStream
		}
		code := unpackBitWidthAt(data[valsEnd:], rowIdx, bw)
		if code >= uint64(dictCount) {
			return ErrCorruptStream
		}
		off := 3 + int(code)*8
		col.AppendFloat64(math.Float64frombits(binary.LittleEndian.Uint64(data[off : off+8])))
		return nil

	case EncDeltaFOR:
		if len(data) < 1 {
			return ErrCorruptStream
		}
		tzBytes := int(data[0])
		if tzBytes < 1 || tzBytes > 7 {
			return ErrCorruptStream
		}
		keep := 8 - tzBytes
		if len(data) != 1+rows*keep {
			return ErrCorruptStream
		}
		p := data[1:]
		if keep == 4 {
			off := rowIdx * 4
			col.AppendFloat64(math.Float64frombits(uint64(binary.LittleEndian.Uint32(p[off:off+4])) << 32))
			return nil
		}
		off := rowIdx * keep
		var u uint64
		for k := 0; k < keep; k++ {
			u |= uint64(p[off+k]) << uint(k*8)
		}
		col.AppendFloat64(math.Float64frombits(u << uint(tzBytes*8)))
		return nil

	case EncRLE:
		if len(data) < 4 {
			return ErrCorruptStream
		}
		runsU32 := binary.LittleEndian.Uint32(data[:4])
		if runsU32 == 0 || runsU32 > uint32(rows) {
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if len(data) != 4+runs*10 {
			return ErrCorruptStream
		}
		curRow := 0
		off := 4
		var foundBits uint64
		found := false
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			if runLen == 0 || curRow+runLen > rows {
				return ErrCorruptStream
			}
			if !found && rowIdx < curRow+runLen {
				foundBits = binary.LittleEndian.Uint64(data[off+2 : off+10])
				found = true
			}
			curRow += runLen
			off += 10
		}
		if curRow != rows || !found {
			return ErrCorruptStream
		}
		col.AppendFloat64(math.Float64frombits(foundBits))
		return nil

	case EncALP:
		return decodeALPRow(batch, col, rows, rowIdx, data)

	default:
		return ErrInvalidEncoding
	}
}

func decodeBoolColumnRow(col *Column, enc Encoding, rows, rowIdx int, data []byte) error {
	switch enc {
	case EncRaw:
		nw := NullWords(rows)
		if len(data) != nw*8 {
			return ErrCorruptStream
		}
		if rem := rows & 63; rem != 0 {
			lastWord := binary.LittleEndian.Uint64(data[(nw-1)*8 : nw*8])
			mask := (uint64(1) << uint(rem)) - 1
			if lastWord&^mask != 0 {
				return ErrCorruptStream
			}
		}
		word := binary.LittleEndian.Uint64(data[(rowIdx>>6)*8 : (rowIdx>>6)*8+8])
		col.AppendBool((word>>uint(rowIdx&63))&1 != 0)
		return nil

	case EncConst:
		if len(data) != 1 || (data[0] != 0 && data[0] != 1) {
			return ErrCorruptStream
		}
		col.AppendBool(data[0] == 1)
		return nil

	case EncRLE:
		if len(data) < 5 || (data[0] != 0 && data[0] != 1) {
			return ErrCorruptStream
		}
		runsU32 := binary.LittleEndian.Uint32(data[1:5])
		if runsU32 == 0 || runsU32 > uint32(rows) {
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if len(data) != 5+runs*2 {
			return ErrCorruptStream
		}
		bit := data[0]
		curRow := 0
		off := 5
		var foundBit byte
		found := false
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			off += 2
			if runLen == 0 || curRow+runLen > rows {
				return ErrCorruptStream
			}
			if !found && rowIdx < curRow+runLen {
				foundBit = bit
				found = true
			}
			curRow += runLen
			bit ^= 1
		}
		if curRow != rows || !found {
			return ErrCorruptStream
		}
		col.AppendBool(foundBit == 1)
		return nil

	default:
		return ErrInvalidEncoding
	}
}

func decodeBytesColumnRow(batch *Batch, col *Column, enc Encoding, colFlags uint8, fullPayload []byte, rows, rowIdx int, data []byte) error {
	switch enc {
	case EncRaw:
		return decodeRawBytesColumnRow(col, rows, rowIdx, data)

	case EncConst:
		if len(data) < 4 {
			return ErrCorruptStream
		}
		nU32 := binary.LittleEndian.Uint32(data[:4])
		if nU32 > MaxCellLen || uint64(nU32) != uint64(len(data)-4) {
			return ErrCorruptStream
		}
		col.AppendBytes(data[4:])
		return nil

	case EncRLE:
		if len(data) < 8 {
			return ErrCorruptStream
		}
		dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
		dictArenaLenU32 := binary.LittleEndian.Uint32(data[4:8])
		if dictCountU32 == 0 || dictCountU32 > uint32(rows) || dictCountU32 > maxDictEntries || uint64(dictArenaLenU32) > stripeMaxArenaSize {
			return ErrCorruptStream
		}
		dictCount := int(dictCountU32)
		dictArenaLen := int(dictArenaLenU32)
		lensBytes := uint64(dictCount) * 4
		headerAndArena := uint64(8) + lensBytes + uint64(dictArenaLen) + 4
		if headerAndArena > uint64(len(data)) {
			return ErrCorruptStream
		}
		arenaBase := 8 + int(lensBytes)
		runsOff := arenaBase + dictArenaLen
		runsU32 := binary.LittleEndian.Uint32(data[runsOff : runsOff+4])
		if runsU32 == 0 || runsU32 > uint32(rows) {
			return ErrCorruptStream
		}
		runs := int(runsU32)
		rleStart := runsOff + 4
		if uint64(len(data)-rleStart) != uint64(runs)*4 {
			return ErrCorruptStream
		}
		curRow := 0
		off := rleStart
		var code uint32
		found := false
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			c := uint32(binary.LittleEndian.Uint16(data[off+2 : off+4]))
			off += 4
			if runLen == 0 || curRow+runLen > rows || c >= dictCountU32 {
				return ErrCorruptStream
			}
			if !found && rowIdx < curRow+runLen {
				code = c
				found = true
			}
			curRow += runLen
		}
		if curRow != rows || !found {
			return ErrCorruptStream
		}
		var entryOff uint64
		lenOff := 8
		for d := uint32(0); d < code; d++ {
			lU32 := binary.LittleEndian.Uint32(data[lenOff : lenOff+4])
			lenOff += 4
			if lU32 > MaxCellLen || entryOff+uint64(lU32) > uint64(dictArenaLen) {
				return ErrCorruptStream
			}
			entryOff += uint64(lU32)
		}
		entryLen := binary.LittleEndian.Uint32(data[lenOff : lenOff+4])
		if entryLen > MaxCellLen || entryOff+uint64(entryLen) > uint64(dictArenaLen) {
			return ErrCorruptStream
		}
		start := arenaBase + int(entryOff)
		col.AppendBytes(data[start : start+int(entryLen)])
		return nil

	case EncDict:
		if len(data) < 8 {
			return ErrCorruptStream
		}
		dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
		dictArenaLenU32 := binary.LittleEndian.Uint32(data[4:8])
		if dictCountU32 == 0 || dictCountU32 > uint32(rows) || uint64(dictArenaLenU32) > stripeMaxArenaSize {
			return ErrCorruptStream
		}
		dictCount := int(dictCountU32)
		dictArenaLen := int(dictArenaLenU32)
		lensBytes := uint64(dictCount) * 4
		headerAndArena := uint64(8) + lensBytes + uint64(dictArenaLen) + 1
		if headerAndArena > uint64(len(data)) {
			return ErrCorruptStream
		}
		arenaBase := 8 + int(lensBytes)
		bwOff := arenaBase + dictArenaLen
		bw := int(data[bwOff])
		if bw > 16 {
			return ErrCorruptStream
		}
		packed := data[bwOff+1:]
		if len(packed) != packedByteLen(rows, bw) {
			return ErrCorruptStream
		}
		code := uint32(unpackBitWidthAt(packed, rowIdx, bw))
		if code >= dictCountU32 {
			return ErrCorruptStream
		}
		var entryOff uint64
		off := 8
		for d := uint32(0); d < code; d++ {
			lU32 := binary.LittleEndian.Uint32(data[off : off+4])
			off += 4
			if lU32 > MaxCellLen || entryOff+uint64(lU32) > uint64(dictArenaLen) {
				return ErrCorruptStream
			}
			entryOff += uint64(lU32)
		}
		entryLen := binary.LittleEndian.Uint32(data[off : off+4])
		if entryLen > MaxCellLen || entryOff+uint64(entryLen) > uint64(dictArenaLen) {
			return ErrCorruptStream
		}
		start := arenaBase + int(entryOff)
		col.AppendBytes(data[start : start+int(entryLen)])
		return nil

	case EncDictHash:
		return decodeDictHashBytesRow(batch, col, rows, rowIdx, data)

	case EncFSST:
		return decodeFSSTRow(col, rows, rowIdx, data)

	case EncTemplate:
		return decodeTemplateRow(col, colFlags, fullPayload, rows, rowIdx, data)

	default:
		return ErrInvalidEncoding
	}
}

func decodeRawBytesColumnRow(col *Column, rows, rowIdx int, data []byte) error {
	if len(data) < 4 {
		return ErrCorruptStream
	}
	arenaLenU32 := binary.LittleEndian.Uint32(data[:4])
	if uint64(arenaLenU32) > stripeMaxArenaSize {
		return ErrBoundsExceeded
	}
	arenaLen := uint64(arenaLenU32)
	metaBytes := uint64(4) + uint64(rows)*4
	if metaBytes+arenaLen != uint64(len(data)) {
		return ErrCorruptStream
	}
	var cellOff uint64
	off := 4
	for i := 0; i < rowIdx; i++ {
		lU32 := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if lU32 > MaxCellLen || cellOff+uint64(lU32) > arenaLen {
			return ErrCorruptStream
		}
		cellOff += uint64(lU32)
	}
	cellLen := binary.LittleEndian.Uint32(data[off : off+4])
	if cellLen > MaxCellLen || cellOff+uint64(cellLen) > arenaLen {
		return ErrCorruptStream
	}
	start := int(metaBytes) + int(cellOff)
	col.AppendBytes(data[start : start+int(cellLen)])
	return nil
}

func decodeRawDynamicColumnRow(col *Column, rows, rowIdx int, data []byte) error {
	if len(data) < 4 {
		return ErrCorruptStream
	}
	arenaLenU32 := binary.LittleEndian.Uint32(data[:4])
	if uint64(arenaLenU32) > stripeMaxArenaSize {
		return ErrBoundsExceeded
	}
	arenaLen := uint64(arenaLenU32)
	expected := uint64(4) + uint64(rows) + uint64(rows)*8 + arenaLen
	if expected != uint64(len(data)) {
		return ErrCorruptStream
	}
	k := DynamicKind(data[4+rowIdx])
	if !k.Valid() || k == DynNull {
		return ErrCorruptStream
	}
	wordOff := 4 + rows + rowIdx*8
	w := binary.LittleEndian.Uint64(data[wordOff : wordOff+8])
	switch k {
	case DynBool:
		col.AppendDynamicBool(w != 0)
	case DynInt64:
		col.AppendDynamicInt64(int64(w))
	case DynFloat64:
		col.AppendDynamicFloat64(math.Float64frombits(w))
	case DynBytes, DynJSON:
		cellOff := w >> refOffBits
		cellLen := w & refLenMask
		if cellLen > MaxCellLen || cellOff > arenaLen || cellOff+cellLen > arenaLen {
			return ErrCorruptStream
		}
		arenaBase := 4 + rows + rows*8
		slice := data[arenaBase+int(cellOff) : arenaBase+int(cellOff)+int(cellLen)]
		if k == DynBytes {
			col.AppendDynamicBytes(slice)
		} else {
			col.AppendDynamicJSON(slice)
		}
	default:
		return ErrCorruptStream
	}
	return nil
}
