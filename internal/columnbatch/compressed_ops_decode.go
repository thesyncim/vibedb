package columnbatch

import (
	"encoding/binary"
	"math"

	"github.com/pierrec/lz4/v4"
)

func stringEqualsBytes(s string, b []byte) bool {
	if len(s) != len(b) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] != b[i] {
			return false
		}
	}
	return true
}

// DecodeSelectedRowsInto decodes ONLY the strictly ascending row indices in sel
// for projCols (nil for all) from a standard or wide VCSB stripe into dst.
// Unlike DecodeWideStripeChunkWithScratchInto (which inflates <=4096-row chunks),
// every encoding reads only the selected rows (O(1) for Const/Dict/FOR/Raw,
// two-pointer sweep for RLE, mini-block-cached for DoD, direct row decode for
// ALP/FSST/Template). Warm steady-state calls allocate 0 B/op when dst & sc are reused.
func DecodeSelectedRowsInto(
	dst *Batch,
	src []byte,
	sel []uint32,
	projCols []int,
	sc *CompressedOpScratch,
) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	numCols, numRows, err := validateStripeHeaderAndCols(src, true)
	if err != nil {
		return err
	}
	for i := range sel {
		r := int(sel[i])
		if r >= numRows {
			return ErrBoundsExceeded
		}
		if i > 0 && sel[i] < sel[i-1] {
			return ErrBoundsExceeded
		}
	}
	var stackCols [64]int
	if projCols == nil {
		if numCols <= len(stackCols) {
			projCols = stackCols[:numCols]
		} else {
			projCols = make([]int, numCols)
		}
		for i := range projCols {
			projCols[i] = i
		}
	}
	for _, idx := range projCols {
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
	parseStripeColSpans(src, numCols, spans)

	nSel := len(sel)
	outCols := len(projCols)
	dst.Rows = nSel
	dst.ClearSel()
	if cap(dst.Cols) >= outCols {
		dst.Cols = dst.Cols[:outCols]
	} else {
		dst.Cols = make([]Column, outCols)
	}
	for outIdx, srcIdx := range projCols {
		sp := &spans[srcIdx]
		col := &dst.Cols[outIdx]
		nameBytes := src[sp.nameStart:sp.nameEnd]
		if len(col.Name) != len(nameBytes) || !stringEqualsBytes(col.Name, nameBytes) {
			col.Name = string(nameBytes)
		}
		col.Type = sp.colType
		col.Scale = sp.scale
		col.Reset()
		if nSel == 0 {
			continue
		}
		payload := src[sp.payloadStart:sp.payloadEnd]
		if err := decodeColumnSelectedRows(col, sp.enc, sp.colFlags, numRows, sel, payload, sc); err != nil {
			dst.Reset()
			return err
		}
		col.Rows = nSel
	}
	return nil
}

func decodeColumnSelectedRows(
	col *Column,
	enc Encoding,
	colFlags uint8,
	rows int,
	sel []uint32,
	payload []byte,
	sc *CompressedOpScratch,
) error {
	n := len(sel)
	var nullData []byte
	hasNulls := false
	data := payload
	switch colFlags {
	case colFlagAllValid:
	case colFlagAllNull:
		col.resizeNulls(n)
		for i := range col.Nulls {
			col.Nulls[i] = ^uint64(0)
		}
		if rem := n & 63; rem != 0 {
			col.Nulls[len(col.Nulls)-1] = (uint64(1) << uint(rem)) - 1
		}
		col.hasNulls = true
		switch col.Type {
		case TypeInt64, TypeDecimal:
			col.resizeI64(n)
			clear(col.I64)
		case TypeFloat64:
			col.resizeF64(n)
			clear(col.F64)
		case TypeBool:
			col.resizeBools(n)
			clear(col.Bools)
		case TypeBytes:
			col.resizeRefs(n)
			clear(col.Refs)
			col.Arena = col.Arena[:0]
		case TypeDynamic:
			for i := 0; i < n; i++ {
				col.AppendNull()
			}
			col.Rows = n
			return nil
		}
		col.Rows = n
		return nil
	case 0:
		nw := NullWords(rows)
		nullBytes := nw * 8
		if len(data) < nullBytes {
			return ErrCorruptStream
		}
		nullData = data[:nullBytes]
		data = data[nullBytes:]
		hasNulls = true
	default:
		return ErrBadFlags
	}

	if enc == EncAllNull {
		return ErrInvalidEncoding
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
		sc.wideBatch.scratch = growScratch(sc.wideBatch.scratch, rawLen)
		decLen, err := lz4.UncompressBlock(data[4:], sc.wideBatch.scratch)
		if err != nil || decLen != rawLen {
			return ErrCorruptStream
		}
		data = sc.wideBatch.scratch[:decLen]
		enc = EncRaw
	}

	isSelNull := func(r int) bool {
		if !hasNulls {
			return false
		}
		w := binary.LittleEndian.Uint64(nullData[(r>>6)*8 : (r>>6)*8+8])
		return (w>>uint(r&63))&1 != 0
	}

	switch col.Type {
	case TypeInt64, TypeDecimal:
		col.resizeI64(n)
		col.resizeNulls(n)
		clear(col.Nulls)
		col.hasNulls = false
		dst := col.I64
		switch enc {
		case EncRaw:
			if len(data) != rows*8 {
				return ErrCorruptStream
			}
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
				dst[i] = int64(binary.LittleEndian.Uint64(data[r*8 : r*8+8]))
			}
			return nil
		case EncConst:
			if len(data) != 8 {
				return ErrCorruptStream
			}
			v := int64(binary.LittleEndian.Uint64(data))
			for i, rU32 := range sel {
				if isSelNull(int(rU32)) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
				dst[i] = v
			}
			return nil
		case EncDict:
			v, err := parseDictInt64Meta(data, rows)
			if err != nil {
				return err
			}
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
				code := uint32(unpackBitWidthAt(v.packed, r, v.bw))
				if code >= uint32(v.dictCount) {
					return ErrCorruptStream
				}
				dst[i] = v.valueAt(int(code))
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
			curRow := 0
			off := 4
			si := 0
			for r := 0; r < runs && si < n; r++ {
				runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
				if runLen == 0 || curRow+runLen > rows {
					return ErrCorruptStream
				}
				runEnd := curRow + runLen
				val := int64(binary.LittleEndian.Uint64(data[off+2 : off+10]))
				off += 10
				for si < n && int(sel[si]) < runEnd {
					row := int(sel[si])
					if isSelNull(row) {
						col.Nulls[si>>6] |= uint64(1) << uint(si&63)
						col.hasNulls = true
						dst[si] = 0
					} else {
						dst[si] = val
					}
					si++
				}
				curRow = runEnd
			}
			if si < n {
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
			if mode == 0 {
				packed := data[10:]
				if len(packed) != packedByteLen(rows, bw) {
					return ErrCorruptStream
				}
				for i, rU32 := range sel {
					r := int(rU32)
					if isSelNull(r) {
						col.Nulls[i>>6] |= uint64(1) << uint(i&63)
						col.hasNulls = true
						dst[i] = 0
						continue
					}
					u := unpackBitWidthAt(packed, r, bw)
					dst[i] = int64(uint64(base) + u)
				}
				return nil
			}
			if mode == 1 {
				if len(data) < 18 {
					return ErrCorruptStream
				}
				minDelta := uint64(binary.LittleEndian.Uint64(data[10:18]))
				packed := data[18:]
				if len(packed) != packedByteLen(rows-1, bw) {
					return ErrCorruptStream
				}
				curRow := 0
				curV := uint64(base)
				for i, rU32 := range sel {
					r := int(rU32)
					for curRow < r {
						curV += minDelta + unpackBitWidthAt(packed, curRow, bw)
						curRow++
					}
					if isSelNull(r) {
						col.Nulls[i>>6] |= uint64(1) << uint(i&63)
						col.hasNulls = true
						dst[i] = 0
						continue
					}
					dst[i] = int64(curV)
				}
				return nil
			}
			return ErrCorruptStream
		case EncDoD:
			numBlocks, blocksStart, err := validateDoDHeader(data, rows)
			if err != nil {
				return err
			}
			var tmp [dodMiniBlockRows]int64
			cachedBlock := -1
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
				b := r >> 6
				if b != cachedBlock {
					blockData, err := dodBlockSlice(data, numBlocks, blocksStart, b)
					if err != nil {
						return err
					}
					rowStart := b << 6
					blockRows := rows - rowStart
					if blockRows > dodMiniBlockRows {
						blockRows = dodMiniBlockRows
					}
					var nw uint64
					if hasNulls {
						nw = binary.LittleEndian.Uint64(nullData[b*8 : b*8+8])
						if blockRows < 64 {
							nw &= (uint64(1) << uint(blockRows)) - 1
						}
					}
					if _, _, err := decodeDoDBlock(blockData, blockRows, nw, tmp[:blockRows]); err != nil {
						return err
					}
					cachedBlock = b
				}
				dst[i] = tmp[r&63]
			}
			return nil
		default:
			return ErrInvalidEncoding
		}

	case TypeFloat64:
		if enc == EncALP {
			return decodeALPSelectedRows(col, rows, sel, nullData, hasNulls, data)
		}
		col.resizeF64(n)
		col.resizeNulls(n)
		clear(col.Nulls)
		col.hasNulls = false
		dst := col.F64
		switch enc {
		case EncRaw:
			if len(data) != rows*8 {
				return ErrCorruptStream
			}
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
				dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(data[r*8 : r*8+8]))
			}
			return nil
		case EncConst:
			if len(data) != 8 {
				return ErrCorruptStream
			}
			v := math.Float64frombits(binary.LittleEndian.Uint64(data))
			for i, rU32 := range sel {
				if isSelNull(int(rU32)) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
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
			if len(data) != valsEnd+packedByteLen(rows, bw) {
				return ErrCorruptStream
			}
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
				code := unpackBitWidthAt(data[valsEnd:], r, bw)
				if code >= uint64(dictCount) {
					return ErrCorruptStream
				}
				off := 3 + int(code)*8
				dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(data[off : off+8]))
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
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
				off := r * keep
				if keep == 4 {
					dst[i] = math.Float64frombits(uint64(binary.LittleEndian.Uint32(p[off:off+4])) << 32)
					continue
				}
				var u uint64
				for k := 0; k < keep; k++ {
					u |= uint64(p[off+k]) << uint(k*8)
				}
				dst[i] = math.Float64frombits(u << uint(tzBytes*8))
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
			curRow := 0
			off := 4
			si := 0
			for r := 0; r < runs && si < n; r++ {
				runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
				if runLen == 0 || curRow+runLen > rows {
					return ErrCorruptStream
				}
				runEnd := curRow + runLen
				fv := math.Float64frombits(binary.LittleEndian.Uint64(data[off+2 : off+10]))
				off += 10
				for si < n && int(sel[si]) < runEnd {
					row := int(sel[si])
					if isSelNull(row) {
						col.Nulls[si>>6] |= uint64(1) << uint(si&63)
						col.hasNulls = true
						dst[si] = 0
					} else {
						dst[si] = fv
					}
					si++
				}
				curRow = runEnd
			}
			if si < n {
				return ErrCorruptStream
			}
			return nil
		default:
			return ErrInvalidEncoding
		}

	case TypeBool:
		col.resizeBools(n)
		clear(col.Bools)
		col.resizeNulls(n)
		clear(col.Nulls)
		col.hasNulls = false
		switch enc {
		case EncRaw:
			nw := NullWords(rows)
			if len(data) != nw*8 {
				return ErrCorruptStream
			}
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					continue
				}
				word := binary.LittleEndian.Uint64(data[(r>>6)*8 : (r>>6)*8+8])
				if (word>>uint(r&63))&1 != 0 {
					col.Bools[i>>6] |= uint64(1) << uint(i&63)
				}
			}
			return nil
		case EncConst:
			if len(data) != 1 || (data[0] != 0 && data[0] != 1) {
				return ErrCorruptStream
			}
			bval := data[0] == 1
			for i, rU32 := range sel {
				if isSelNull(int(rU32)) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					continue
				}
				if bval {
					col.Bools[i>>6] |= uint64(1) << uint(i&63)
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
			curRow := 0
			off := 5
			si := 0
			for r := 0; r < runs && si < n; r++ {
				runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
				off += 2
				if runLen == 0 || curRow+runLen > rows {
					return ErrCorruptStream
				}
				runEnd := curRow + runLen
				for si < n && int(sel[si]) < runEnd {
					row := int(sel[si])
					if isSelNull(row) {
						col.Nulls[si>>6] |= uint64(1) << uint(si&63)
						col.hasNulls = true
					} else if bit == 1 {
						col.Bools[si>>6] |= uint64(1) << uint(si&63)
					}
					si++
				}
				curRow = runEnd
				bit ^= 1
			}
			if si < n {
				return ErrCorruptStream
			}
			return nil
		default:
			return ErrInvalidEncoding
		}

	case TypeBytes:
		if enc == EncTemplate {
			var err error
			sc.nullsU64, err = decodeTemplateSelectedRows(col, colFlags, nullData, rows, sel, data, sc.nullsU64, &sc.wideBatch, &sc.wideCol)
			return err
		}
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
		col.resizeRefs(n)
		col.resizeNulls(n)
		clear(col.Nulls)
		col.hasNulls = false
		arena := col.Arena[:0]
		switch enc {
		case EncRaw:
			if len(data) < 4 {
				return ErrCorruptStream
			}
			arenaLen := binary.LittleEndian.Uint32(data[0:4])
			lensBytes := uint64(rows) * 4
			if uint64(4)+lensBytes+uint64(arenaLen) != uint64(len(data)) {
				return ErrCorruptStream
			}
			sc.dictOffs = growScratch(sc.dictOffs, rows+1)
			offs := sc.dictOffs
			offs[0] = 0
			maxRow := int(sel[n-1])
			var acc uint32
			for i := 0; i <= maxRow; i++ {
				l := binary.LittleEndian.Uint32(data[4+i*4 : 8+i*4])
				if l > MaxCellLen || uint64(acc)+uint64(l) > uint64(arenaLen) {
					return ErrCorruptStream
				}
				acc += l
				offs[i+1] = acc
			}
			rawArena := data[4+int(lensBytes):]
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					col.Refs[i] = 0
					continue
				}
				s := rawArena[offs[r]:offs[r+1]]
				start := len(arena)
				arena = append(arena, s...)
				col.Refs[i] = PackRef(start, len(s))
			}
			col.Arena = arena
			return nil
		case EncConst:
			if len(data) < 4 {
				return ErrCorruptStream
			}
			nU32 := binary.LittleEndian.Uint32(data[:4])
			if nU32 > MaxCellLen || uint64(nU32) != uint64(len(data)-4) {
				return ErrCorruptStream
			}
			val := data[4:]
			arena = append(arena, val...)
			constRef := PackRef(0, len(val))
			for i, rU32 := range sel {
				if isSelNull(int(rU32)) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					col.Refs[i] = 0
					continue
				}
				col.Refs[i] = constRef
			}
			col.Arena = arena
			return nil
		case EncDict:
			v, offs, err := parseDictBytesMeta(data, rows, sc.dictOffs)
			sc.dictOffs = offs
			if err != nil {
				return err
			}
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					col.Refs[i] = 0
					continue
				}
				code := uint32(unpackBitWidthAt(v.packed, r, v.bw))
				if code >= uint32(v.dictCount) {
					return ErrCorruptStream
				}
				s := v.entryAt(int(code))
				start := len(arena)
				arena = append(arena, s...)
				col.Refs[i] = PackRef(start, len(s))
			}
			col.Arena = arena
			return nil
		case EncRLE:
			dc, lens, rArena, offs, runs, rData, err := parseRLEBytesMeta(data, rows, sc.dictOffs)
			sc.dictOffs = offs
			if err != nil {
				return err
			}
			curRow := 0
			off := 0
			si := 0
			for r := 0; r < runs && si < n; r++ {
				runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
				code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
				off += 4
				if runLen == 0 || curRow+runLen > rows || code >= uint32(dc) {
					return ErrCorruptStream
				}
				runEnd := curRow + runLen
				if si < n && int(sel[si]) < runEnd {
					s := rleBytesEntryAt(lens, rArena, offs, int(code))
					start := len(arena)
					arena = append(arena, s...)
					runRef := PackRef(start, len(s))
					for si < n && int(sel[si]) < runEnd {
						row := int(sel[si])
						if isSelNull(row) {
							col.Nulls[si>>6] |= uint64(1) << uint(si&63)
							col.hasNulls = true
							col.Refs[si] = 0
						} else {
							col.Refs[si] = runRef
						}
						si++
					}
				}
				curRow = runEnd
			}
			if si < n {
				return ErrCorruptStream
			}
			col.Arena = arena
			return nil
		case EncFSST:
			v, err := parseFSSTMeta(data, rows)
			if err != nil {
				return err
			}
			for i, rU32 := range sel {
				r := int(rU32)
				if isSelNull(r) {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					col.Refs[i] = 0
					continue
				}
				start := len(arena)
				arena, err = v.decodeRowInto(arena, r)
				if err != nil {
					return err
				}
				cellLen := len(arena) - start
				if cellLen > MaxCellLen {
					return ErrBoundsExceeded
				}
				col.Refs[i] = PackRef(start, cellLen)
			}
			col.Arena = arena
			return nil
		default:
			return ErrInvalidEncoding
		}

	case TypeDynamic:
		if enc != EncRaw {
			return ErrInvalidEncoding
		}
		for _, rU32 := range sel {
			r := int(rU32)
			if isSelNull(r) {
				col.AppendNull()
				continue
			}
			if err := decodeRawDynamicColumnRow(col, rows, r, data); err != nil {
				return err
			}
		}
		return nil
	default:
		return ErrInvalidColumn
	}
}

// DecodeWideStripeChunkWithScratchInto decodes rows [rowStart, rowStart+rowCount)
// for cols (nil for all) from a standard or wide VCSB stripe into dst, reusing
// sc.wideBatch and sc.wideCol so steady-state chunk decodes achieve 0 B/op, 0 allocs/op.
func DecodeWideStripeChunkWithScratchInto(
	dst *Batch,
	src []byte,
	rowStart, rowCount int,
	cols []int,
	sc *CompressedOpScratch,
) error {
	if sc == nil {
		return DecodeWideStripeChunkInto(dst, src, rowStart, rowCount, cols)
	}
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
	if rowStart > numRows || rowCount > numRows-rowStart {
		return ErrBoundsExceeded
	}
	var stackCols [64]int
	if cols == nil {
		if numCols <= len(stackCols) {
			cols = stackCols[:numCols]
		} else {
			cols = make([]int, numCols)
		}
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
	parseStripeColSpans(src, numCols, spans)

	outCols := len(cols)
	dst.Rows = rowCount
	dst.ClearSel()
	if cap(dst.Cols) >= outCols {
		dst.Cols = dst.Cols[:outCols]
	} else {
		dst.Cols = make([]Column, outCols)
	}
	fullBatch := &sc.wideBatch
	fullCol := &sc.wideCol
	for outIdx, srcIdx := range cols {
		sp := &spans[srcIdx]
		col := &dst.Cols[outIdx]
		nameBytes := src[sp.nameStart:sp.nameEnd]
		if len(col.Name) != len(nameBytes) || !stringEqualsBytes(col.Name, nameBytes) {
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
		if err := decodeColumn(fullBatch, fullCol, sp.enc, sp.colFlags, numRows, src[sp.payloadStart:sp.payloadEnd]); err != nil {
			dst.Reset()
			return err
		}
		fullCol.Rows = numRows
		if !fullCol.HasNulls() && (fullCol.Type == TypeInt64 || fullCol.Type == TypeDecimal || fullCol.Type == TypeFloat64) {
			if rowStart+rowCount > fullCol.Rows {
				dst.Reset()
				return ErrInvalidColumn
			}
			switch fullCol.Type {
			case TypeInt64, TypeDecimal:
				col.I64 = append(col.I64[:0], fullCol.I64[rowStart:rowStart+rowCount]...)
			case TypeFloat64:
				col.F64 = append(col.F64[:0], fullCol.F64[rowStart:rowStart+rowCount]...)
			}
			col.resizeNulls(rowCount)
			clear(col.Nulls)
			col.Rows = rowCount
			continue
		}
		if err := col.copyRange(fullCol, rowStart, rowStart+rowCount); err != nil {
			dst.Reset()
			return err
		}
		col.Rows = rowCount
	}
	return nil
}
