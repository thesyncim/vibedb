package columnbatch

import (
	"encoding/binary"
	"math"

	"github.com/pierrec/lz4/v4"
)

// DecodeBatchInto decodes a binary stripe into dst, reusing all backing
// buffers in dst to achieve 0 B/op, 0 allocs/op on warm decode.
// All bounds, 32-bit integer safety, and CRC32C checks are fail-closed.
func DecodeBatchInto(dst *Batch, src []byte) error {
	return decodeBatchProjected(dst, src, nil, false)
}

// DecodeBatchProjectedInto decodes only the requested 0-based column indices
// from a canonical VCSB stripe into dst, skipping unreferenced columns
// completely. When cols is nil, all columns are decoded (equivalent to
// DecodeBatchInto). When cols is a non-nil empty slice, 0 columns are decoded
// and dst.Rows is populated (useful for COUNT(*)).
//
// Warm reuse of dst performs 0 allocations for schemas with <= 64 columns.
func DecodeBatchProjectedInto(dst *Batch, src []byte, cols []int) error {
	return decodeBatchProjected(dst, src, cols, false)
}

// DecodeBatchProjectedTrustedCRCInto is like DecodeBatchProjectedInto for
// callers whose enclosing storage page (e.g., storeio.PagePrimaryLeaf) has
// already verified a full-page CRC32C checksum and admitted the stripe.
func DecodeBatchProjectedTrustedCRCInto(dst *Batch, src []byte, cols []int) error {
	return decodeBatchProjected(dst, src, cols, true)
}

func decodeBatchProjected(dst *Batch, src []byte, cols []int, skipCRC bool) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	numCols, rows, err := parseStripeHeader(src, false, !skipCRC)
	if err != nil {
		return err
	}

	// Fast path: decode all columns in a single pass when cols == nil.
	if cols == nil {
		dst.Rows = rows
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
			sp, nextPos, err := parseStripeColSpan(src, pos)
			if err != nil {
				dst.Reset()
				return err
			}
			pos = nextPos
			col := &dst.Cols[i]
			nameBytes := src[sp.nameStart:sp.nameEnd]
			// Zero-alloc name comparison when warm-decoding with the same schema.
			if col.Name != string(nameBytes) {
				col.Name = string(nameBytes)
			}
			col.Type = sp.colType
			col.Scale = sp.scale
			col.Rows = rows
			if err := decodeColumn(dst, col, sp.enc, sp.colFlags, rows, src[sp.payloadStart:sp.payloadEnd]); err != nil {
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

	// Index column spans on the stack for <= 64 columns (0 heap allocs).
	var stackSpans [64]stripeColSpan
	var spans []stripeColSpan
	if numCols <= len(stackSpans) {
		spans = stackSpans[:numCols]
	} else {
		spans = make([]stripeColSpan, numCols)
	}

	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		sp, nextPos, err := parseStripeColSpan(src, pos)
		if err != nil {
			return err
		}
		spans[i] = sp
		pos = nextPos
	}
	if pos != len(src) {
		return ErrCorruptStream
	}

	outCols := len(cols)
	dst.Rows = rows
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
		col.Rows = rows
		if err := decodeColumn(dst, col, sp.enc, sp.colFlags, rows, src[sp.payloadStart:sp.payloadEnd]); err != nil {
			dst.Reset()
			return err
		}
	}
	return nil
}

// DecodeWideStripeChunkInto decodes rows [rowStart, rowStart+rowCount) for the
// requested columns (nil for all) from a standard or wide VCSB stripe into dst.
// rowCount must be <= MaxBatchRows so dst remains a standard cache-resident Batch.
func DecodeWideStripeChunkInto(dst *Batch, src []byte, rowStart, rowCount int, cols []int) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	if rowStart < 0 || rowCount < 0 || rowCount > MaxBatchRows {
		return ErrBoundsExceeded
	}
	numCols, numRows, err := validateStripeHeaderAndCols(src, true)
	if err != nil {
		return err
	}
	if rowStart+rowCount > numRows {
		return ErrBoundsExceeded
	}
	if cols == nil {
		cols = make([]int, numCols)
		for i := range cols {
			cols[i] = i
		}
	}
	for _, idx := range cols {
		if idx < 0 || idx >= numCols {
			return ErrBoundsExceeded
		}
	}
	if numRows <= MaxBatchRows && rowStart == 0 && rowCount == numRows {
		return DecodeBatchProjectedTrustedCRCInto(dst, src, cols)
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
		sp, nextPos, err := parseStripeColSpan(src, pos)
		if err != nil {
			return err
		}
		spans[i] = sp
		pos = nextPos
	}

	outCols := len(cols)
	dst.Rows = rowCount
	dst.ClearSel()
	if cap(dst.Cols) >= outCols {
		dst.Cols = dst.Cols[:outCols]
	} else {
		dst.Cols = make([]Column, outCols)
	}
	var fullBatch Batch
	var fullCol Column
	for outIdx, srcIdx := range cols {
		sp := &spans[srcIdx]
		col := &dst.Cols[outIdx]
		nameBytes := src[sp.nameStart:sp.nameEnd]
		if col.Name != string(nameBytes) {
			col.Name = string(nameBytes)
		}
		col.Type = sp.colType
		col.Scale = sp.scale
		col.Reset()
		if rowCount == 0 {
			continue
		}
		fullCol.Type = sp.colType
		fullCol.Scale = sp.scale
		fullCol.Rows = numRows
		fullCol.Reset()
		if err := decodeColumn(&fullBatch, &fullCol, sp.enc, sp.colFlags, numRows, src[sp.payloadStart:sp.payloadEnd]); err != nil {
			dst.Reset()
			return err
		}
		fullCol.Rows = numRows
		if err := col.copyRange(&fullCol, rowStart, rowStart+rowCount); err != nil {
			dst.Reset()
			return err
		}
		col.Rows = rowCount
		col.RefreshNullState()
	}
	return nil
}

func decodeColumn(batch *Batch, col *Column, enc Encoding, colFlags uint8, rows int, payload []byte) error {
	col.resizeNulls(rows)
	col.hasNulls = false

	data := payload
	if rows > 0 {
		switch colFlags {
		case colFlagAllValid:
			// Nulls already zeroed by resizeNulls.
		case colFlagAllNull:
			nw := NullWords(rows)
			for w := 0; w < nw; w++ {
				col.Nulls[w] = ^uint64(0)
			}
			if rem := rows & 63; rem != 0 {
				col.Nulls[nw-1] = (uint64(1) << uint(rem)) - 1
			}
			col.hasNulls = true
		case 0:
			nw := NullWords(rows)
			nullBytes := nw * 8
			if len(data) < nullBytes {
				return ErrCorruptStream
			}
			for w := 0; w < nw; w++ {
				word := binary.LittleEndian.Uint64(data[w*8 : w*8+8])
				if w == nw-1 && (rows&63) != 0 {
					mask := (uint64(1) << uint(rows&63)) - 1
					if word&^mask != 0 {
						return ErrCorruptStream
					}
				}
				col.Nulls[w] = word
				if word != 0 {
					col.hasNulls = true
				}
			}
			data = data[nullBytes:]
		}
	}

	if enc == EncAllNull {
		if len(data) != 0 {
			return ErrCorruptStream
		}
		if rows > 0 && colFlags != colFlagAllNull {
			return ErrInvalidEncoding
		}
		allocateZeroColumnPayload(col, rows)
		return nil
	}

	if rows == 0 {
		if len(data) != 0 {
			return ErrCorruptStream
		}
		allocateZeroColumnPayload(col, 0)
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
		return decodeRawColumn(col, rows, batch.scratch[:n])
	}

	switch col.Type {
	case TypeInt64, TypeDecimal:
		return decodeInt64Column(batch, col, enc, rows, data)
	case TypeFloat64:
		return decodeFloat64Column(batch, col, enc, rows, data)
	case TypeBool:
		return decodeBoolColumn(col, enc, rows, data)
	case TypeBytes:
		return decodeBytesColumn(batch, col, enc, rows, data)
	case TypeDynamic:
		if enc != EncRaw {
			return ErrInvalidEncoding
		}
		return decodeRawDynamicColumn(col, rows, data)
	default:
		return ErrInvalidColumn
	}
}

func allocateZeroColumnPayload(col *Column, rows int) {
	switch col.Type {
	case TypeInt64, TypeDecimal:
		col.resizeI64(rows)
		clear(col.I64)
	case TypeFloat64:
		col.resizeF64(rows)
		clear(col.F64)
	case TypeBool:
		col.resizeBools(rows)
	case TypeBytes:
		col.resizeRefs(rows)
		clear(col.Refs)
		col.Arena = col.Arena[:0]
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
	case TypeDynamic:
		col.resizeDynamic(rows)
		clear(col.Kinds)
		clear(col.Words)
		col.Arena = col.Arena[:0]
	}
}

func decodeRawColumn(col *Column, rows int, data []byte) error {
	switch col.Type {
	case TypeInt64, TypeDecimal:
		return decodeInt64Column(nil, col, EncRaw, rows, data)
	case TypeFloat64:
		return decodeFloat64Column(nil, col, EncRaw, rows, data)
	case TypeBool:
		return decodeBoolColumn(col, EncRaw, rows, data)
	case TypeBytes:
		return decodeRawBytesColumn(col, rows, data)
	case TypeDynamic:
		return decodeRawDynamicColumn(col, rows, data)
	default:
		return ErrInvalidColumn
	}
}

func decodeInt64Column(batch *Batch, col *Column, enc Encoding, rows int, data []byte) error {
	col.resizeI64(rows)
	dst := col.I64
	switch enc {
	case EncRaw:
		if len(data) != rows*8 {
			return ErrCorruptStream
		}
		for i := 0; i < rows; i++ {
			dst[i] = int64(binary.LittleEndian.Uint64(data[i*8 : i*8+8]))
		}
		return nil

	case EncConst:
		if len(data) != 8 {
			return ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(data))
		for i := 0; i < rows; i++ {
			dst[i] = v
		}
		return nil

	case EncDict:
		return decodeDictInt64Column(batch, col, rows, data)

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
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			val := int64(binary.LittleEndian.Uint64(data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > rows {
				return ErrCorruptStream
			}
			for k := 0; k < runLen; k++ {
				dst[row+k] = val
			}
			row += runLen
		}
		if row != rows {
			return ErrCorruptStream
		}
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
		case 0: // FOR
			packed := data[10:]
			if len(packed) != packedByteLen(rows, bw) {
				return ErrCorruptStream
			}
			unpackFORInt64(dst, packed, base, bw)
			return nil
		case 1: // DeltaFOR
			if len(data) < 18 {
				return ErrCorruptStream
			}
			minDelta := int64(binary.LittleEndian.Uint64(data[10:18]))
			packed := data[18:]
			if len(packed) != packedByteLen(rows-1, bw) {
				return ErrCorruptStream
			}
			unpackDeltaInt64(dst, packed, base, minDelta, bw)
			return nil
		default:
			return ErrCorruptStream
		}

	case EncDoD:
		return decodeDoDColumn(col, rows, data)

	default:
		return ErrInvalidEncoding
	}
}

func decodeFloat64Column(batch *Batch, col *Column, enc Encoding, rows int, data []byte) error {
	col.resizeF64(rows)
	dst := col.F64
	switch enc {
	case EncRaw:
		if len(data) != rows*8 {
			return ErrCorruptStream
		}
		for i := 0; i < rows; i++ {
			dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(data[i*8 : i*8+8]))
		}
		return nil

	case EncConst:
		if len(data) != 8 {
			return ErrCorruptStream
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(data))
		for i := 0; i < rows; i++ {
			dst[i] = v
		}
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
		var dictVals [maxScalarDictEntries]float64
		for d := 0; d < dictCount; d++ {
			dictVals[d] = math.Float64frombits(binary.LittleEndian.Uint64(data[3+d*8 : 3+d*8+8]))
		}
		codes := batch.resizeDictIndices(rows)
		unpackUint32(codes, data[valsEnd:], bw)
		if uint32(1)<<uint(bw) > uint32(dictCount) {
			if maxUint32Slice(codes) >= uint32(dictCount) {
				return ErrCorruptStream
			}
		}
		i := 0
		for ; i+4 <= rows; i += 4 {
			cw := codes[i : i+4 : i+4]
			dw := dst[i : i+4 : i+4]
			dw[0] = dictVals[cw[0]]
			dw[1] = dictVals[cw[1]]
			dw[2] = dictVals[cw[2]]
			dw[3] = dictVals[cw[3]]
		}
		for ; i < rows; i++ {
			dst[i] = dictVals[codes[i]]
		}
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
			_ = dst[rows-1]
			_ = p[rows*4-1]
			for i := 0; i < rows; i++ {
				dst[i] = math.Float64frombits(uint64(binary.LittleEndian.Uint32(p[i*4:i*4+4])) << 32)
			}
			return nil
		}
		shift := uint(tzBytes * 8)
		pos := 0
		for i := 0; i < rows; i++ {
			var u uint64
			for k := 0; k < keep; k++ {
				u |= uint64(p[pos+k]) << uint(k*8)
			}
			pos += keep
			dst[i] = math.Float64frombits(u << shift)
		}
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
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			val := math.Float64frombits(binary.LittleEndian.Uint64(data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > rows {
				return ErrCorruptStream
			}
			for k := 0; k < runLen; k++ {
				dst[row+k] = val
			}
			row += runLen
		}
		if row != rows {
			return ErrCorruptStream
		}
		return nil

	case EncALP:
		return decodeALPColumn(batch, col, rows, data)

	default:
		return ErrInvalidEncoding
	}
}

func decodeBoolColumn(col *Column, enc Encoding, rows int, data []byte) error {
	col.resizeBools(rows)
	nw := NullWords(rows)
	switch enc {
	case EncRaw:
		if len(data) != nw*8 {
			return ErrCorruptStream
		}
		for w := 0; w < nw; w++ {
			word := binary.LittleEndian.Uint64(data[w*8 : w*8+8])
			if w == nw-1 && (rows&63) != 0 {
				mask := (uint64(1) << uint(rows&63)) - 1
				if word&^mask != 0 {
					return ErrCorruptStream
				}
			}
			col.Bools[w] = word
		}
		return nil

	case EncConst:
		if len(data) != 1 || (data[0] != 0 && data[0] != 1) {
			return ErrCorruptStream
		}
		if data[0] == 1 {
			for w := 0; w < nw; w++ {
				col.Bools[w] = ^uint64(0)
			}
			if rem := rows & 63; rem != 0 {
				col.Bools[nw-1] = (uint64(1) << uint(rem)) - 1
			}
		}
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
		row := 0
		off := 5
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			off += 2
			if runLen == 0 || row+runLen > rows {
				return ErrCorruptStream
			}
			if bit == 1 {
				end := row + runLen
				for pos := row; pos < end; {
					w := pos >> 6
					lo := uint(pos & 63)
					remInWord := 64 - int(lo)
					take := end - pos
					if take > remInWord {
						take = remInWord
					}
					if take == 64 {
						col.Bools[w] = ^uint64(0)
					} else {
						col.Bools[w] |= ((uint64(1) << uint(take)) - 1) << lo
					}
					pos += take
				}
			}
			row += runLen
			bit ^= 1
		}
		if row != rows {
			return ErrCorruptStream
		}
		return nil

	default:
		return ErrInvalidEncoding
	}
}

func decodeBytesColumn(batch *Batch, col *Column, enc Encoding, rows int, data []byte) error {
	switch enc {
	case EncRaw:
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
		return decodeRawBytesColumn(col, rows, data)

	case EncConst:
		if len(data) < 4 {
			return ErrCorruptStream
		}
		nU32 := binary.LittleEndian.Uint32(data[:4])
		if nU32 > MaxCellLen || uint64(nU32) != uint64(len(data)-4) {
			return ErrCorruptStream
		}
		n := int(nU32)
		col.resizeArena(n)
		copy(col.Arena, data[4:])
		col.resizeRefs(rows)
		ref := PackRef(0, n)
		for i := 0; i < rows; i++ {
			col.Refs[i] = ref
		}
		col.resizeDictRefs(1)
		col.DictRefs[0] = ref
		col.resizeDictCodes(rows)
		clear(col.DictCodes)
		return nil

	case EncRLE:
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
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
		col.resizeDictRefs(dictCount)
		off := 8
		arenaOff := 0
		for d := 0; d < dictCount; d++ {
			lU32 := binary.LittleEndian.Uint32(data[off : off+4])
			off += 4
			if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(dictArenaLen) {
				col.DictRefs = col.DictRefs[:0]
				return ErrCorruptStream
			}
			col.DictRefs[d] = PackRef(arenaOff, int(lU32))
			arenaOff += int(lU32)
		}
		if arenaOff != dictArenaLen {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		col.resizeArena(dictArenaLen)
		copy(col.Arena, data[off:off+dictArenaLen])
		off += dictArenaLen

		runsU32 := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if runsU32 == 0 || runsU32 > uint32(rows) {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if uint64(len(data)-off) != uint64(runs)*4 {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		col.resizeDictCodes(rows)
		col.resizeRefs(rows)
		dictRefs := col.DictRefs
		dictCodes := col.DictCodes
		refs := col.Refs
		row := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(data[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > rows || code >= dictCountU32 {
				col.DictRefs = col.DictRefs[:0]
				col.DictCodes = col.DictCodes[:0]
				return ErrCorruptStream
			}
			ref := dictRefs[code]
			end := row + runLen
			for k := row; k < end; k++ {
				dictCodes[k] = code
				refs[k] = ref
			}
			row = end
		}
		if row != rows {
			col.DictRefs = col.DictRefs[:0]
			col.DictCodes = col.DictCodes[:0]
			return ErrCorruptStream
		}
		return nil

	case EncDict:
		return decodeDictBytesColumn(batch, col, rows, data)

	case EncFSST:
		return decodeFSSTColumn(col, rows, data)

	case EncTemplate:
		return decodeTemplateColumn(batch, col, rows, data)

	default:
		return ErrInvalidEncoding
	}
}

func decodeRawBytesColumn(col *Column, rows int, data []byte) error {
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	if len(data) < 4 {
		return ErrCorruptStream
	}
	arenaLenU32 := binary.LittleEndian.Uint32(data[:4])
	if uint64(arenaLenU32) > stripeMaxArenaSize {
		return ErrBoundsExceeded
	}
	arenaLen := int(arenaLenU32)
	metaBytes := uint64(4) + uint64(rows)*4
	if metaBytes+uint64(arenaLen) != uint64(len(data)) {
		return ErrCorruptStream
	}

	col.resizeRefs(rows)
	off := 4
	arenaOff := 0
	for i := 0; i < rows; i++ {
		lU32 := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(arenaLen) {
			return ErrCorruptStream
		}
		col.Refs[i] = PackRef(arenaOff, int(lU32))
		arenaOff += int(lU32)
	}
	if arenaOff != arenaLen {
		return ErrCorruptStream
	}
	col.resizeArena(arenaLen)
	copy(col.Arena, data[off:off+arenaLen])
	return nil
}

func decodeRawDynamicColumn(col *Column, rows int, data []byte) error {
	if len(data) < 4 {
		return ErrCorruptStream
	}
	arenaLenU32 := binary.LittleEndian.Uint32(data[:4])
	if uint64(arenaLenU32) > stripeMaxArenaSize {
		return ErrBoundsExceeded
	}
	arenaLen := int(arenaLenU32)
	expected := uint64(4) + uint64(rows) + uint64(rows)*8 + uint64(arenaLen)
	if expected != uint64(len(data)) {
		return ErrCorruptStream
	}

	col.resizeDynamic(rows)
	off := 4
	copy(col.Kinds, data[off:off+rows])
	off += rows

	for i := 0; i < rows; i++ {
		k := DynamicKind(col.Kinds[i])
		if !k.Valid() {
			return ErrCorruptStream
		}
		w := binary.LittleEndian.Uint64(data[off : off+8])
		off += 8
		if col.IsNull(i) {
			col.Kinds[i] = uint8(DynNull)
			col.Words[i] = 0
			continue
		}
		if k == DynNull {
			return ErrCorruptStream
		}
		if k == DynBytes || k == DynJSON {
			cellOff := w >> refOffBits
			cellLen := w & refLenMask
			if cellLen > MaxCellLen || cellOff > uint64(arenaLen) || cellOff+cellLen > uint64(arenaLen) {
				return ErrCorruptStream
			}
		}
		col.Words[i] = w
	}
	col.resizeArena(arenaLen)
	copy(col.Arena, data[off:off+arenaLen])
	return nil
}
