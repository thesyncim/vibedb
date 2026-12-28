package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// DecodeRowProjectedInto decodes ONLY the single row at rowIdx for the
// requested 0-based column indices (cols == nil for all columns; non-nil empty
// []int{} for 0 columns with dst.Rows == 1) directly into dst.
//
// When dst is warm, this achieves 0 allocs/op for schemas with <= 64 columns
// and performs O(1) direct extraction for fixed-width, constant, FOR-bitpacked,
// dictionary, and dynamic encodings without decoding unreferenced rows.
func DecodeRowProjectedInto(dst *Batch, src []byte, rowIdx int, cols []int) error {
	return dst.decodeProjected(src, cols, &rowIdx, true)
}

// DecodeRowProjectedTrustedCRCInto is like DecodeRowProjectedInto for callers
// whose enclosing storage page (e.g., storeio.PagePrimaryLeaf) has already
// verified a full-page CRC32C checksum and admitted the stripe.
func DecodeRowProjectedTrustedCRCInto(dst *Batch, src []byte, rowIdx int, cols []int) error {
	return dst.decodeProjected(src, cols, &rowIdx, false)
}

func validEncodingForColType(colType ColType, enc Encoding) bool {
	if enc == EncLZ4 {
		return true
	}
	switch colType {
	case TypeInt64, TypeDecimal:
		return enc == EncRaw || enc == EncConst || enc == EncRLE || enc == EncDeltaFOR || enc == EncDict || enc == EncDoD
	case TypeFloat64:
		return enc == EncRaw || enc == EncConst || enc == EncRLE || enc == EncDeltaFOR || enc == EncDict || enc == EncALP
	case TypeBool:
		return enc == EncRaw || enc == EncConst || enc == EncRLE
	case TypeBytes:
		return enc == EncRaw || enc == EncConst || enc == EncDict || enc == EncRLE || enc == EncFSST || enc == EncTemplate
	case TypeDynamic:
		return enc == EncRaw
	default:
		return false
	}
}

func (batch *Batch) decodeColumnRow(col *Column, enc Encoding, colFlags uint8, rows, rowIdx int, payload []byte) error {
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
		var err error
		data, err = batch.decompressColumn(data)
		if err != nil {
			return err
		}
		enc = EncRaw
	}

	switch col.Type {
	case TypeInt64, TypeDecimal:
		return col.decodeInt64Row(enc, rows, rowIdx, data)
	case TypeFloat64:
		return batch.decodeFloat64Row(col, enc, rows, rowIdx, data)
	case TypeBool:
		return col.decodeBoolRow(enc, rows, rowIdx, data)
	case TypeBytes:
		return batch.decodeBytesRow(col, enc, colFlags, payload, rows, rowIdx, data)
	case TypeDynamic:
		if enc != EncRaw {
			return ErrInvalidEncoding
		}
		return col.decodeRawDynamicRow(rows, rowIdx, data)
	default:
		return ErrInvalidColumn
	}
}

// Validate the full run sequence even when the requested row occurs early.
func numericRunAt(data []byte, rows, rowIdx int) (uint64, error) {
	runs := numericRunCount(data, rows)
	var value uint64
	row := 0
	for i := range runs {
		off := 4 + 10*i
		n := int(binary.LittleEndian.Uint16(data[off : off+2]))
		if n == 0 || row+n > rows {
			return 0, ErrCorruptStream
		}
		if row <= rowIdx && rowIdx < row+n {
			value = binary.LittleEndian.Uint64(data[off+2 : off+10])
		}
		row += n
	}
	if row != rows || rowIdx < 0 || rowIdx >= rows {
		return 0, ErrCorruptStream
	}
	return value, nil
}

func (col *Column) decodeInt64Row(enc Encoding, rows, rowIdx int, data []byte) error {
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
		return col.decodeDictInt64Row(rows, rowIdx, data)

	case EncRLE:
		value, err := numericRunAt(data, rows, rowIdx)
		if err != nil {
			return err
		}
		col.AppendInt64(int64(value))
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
		return col.decodeDoDRow(rows, rowIdx, data)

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

func (batch *Batch) decodeFloat64Row(col *Column, enc Encoding, rows, rowIdx int, data []byte) error {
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
		dictCount, bw, valsEnd := floatDictionaryLayout(data, rows)
		if dictCount == 0 {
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
		keep := floatDeltaWidth(data, rows)
		if keep == 0 {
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
		col.AppendFloat64(math.Float64frombits(u << uint((8-keep)*8)))
		return nil

	case EncRLE:
		value, err := numericRunAt(data, rows, rowIdx)
		if err != nil {
			return err
		}
		col.AppendFloat64(math.Float64frombits(value))
		return nil

	case EncALP:
		return batch.decodeALPRow(col, rows, rowIdx, data)

	default:
		return ErrInvalidEncoding
	}
}

func (col *Column) decodeBoolRow(enc Encoding, rows, rowIdx int, data []byte) error {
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

func (batch *Batch) decodeBytesRow(col *Column, enc Encoding, colFlags uint8, fullPayload []byte, rows, rowIdx int, data []byte) error {
	switch enc {
	case EncRaw:
		return col.decodeRawBytesRow(rows, rowIdx, data)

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
		return batch.decodeDictBytesRow(col, rows, rowIdx, data)

	case EncFSST:
		return col.decodeFSSTRow(rows, rowIdx, data)

	case EncTemplate:
		return col.decodeTemplateRow(colFlags, fullPayload, rows, rowIdx, data)

	default:
		return ErrInvalidEncoding
	}
}

func (col *Column) decodeRawBytesRow(rows, rowIdx int, data []byte) error {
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

func (col *Column) decodeRawDynamicRow(rows, rowIdx int, data []byte) error {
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
