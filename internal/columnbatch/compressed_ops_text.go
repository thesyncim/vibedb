package columnbatch

import (
	"bytes"
	"encoding/binary"
)

// MatchEncodedTextEq matches exact equality on EncDict, EncConst, EncRLE,
// EncFSST, and EncTemplate TypeBytes columns without decompressing non-matching rows.
func MatchEncodedTextEq(
	stripe []byte,
	colIdx int,
	needle []byte,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	return ci.matchTextEq(needle, dst, sc)
}

func (ci *stripeColInfo) matchTextEq(needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return ci.matchBytesPayloadEq(needle, dst, sc)
}

func (ci *stripeColInfo) matchBytesEqSimple(needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	data, rows := ci.data, ci.rows
	switch ci.enc {
	case EncConst:
		if len(data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(data[0:4])
		if uint64(l) != uint64(len(data)-4) {
			return dst, false, ErrCorruptStream
		}
		if bytes.Equal(data[4:], needle) {
			return ci.emitNonNullRange(0, rows, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		target := -1
		for d := 0; d < dc; d++ {
			if bytes.Equal(rleBytesEntryAt(lens, arena, offs, d), needle) {
				target = d
				break
			}
		}
		if target < 0 {
			return dst, true, nil
		}
		tU := uint32(target)
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if code == tU {
				dst = ci.emitNonNullRange(row, row+runLen, dst)
			}
			row += runLen
		}
		if row != rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		idx := v.lowerBound(needle)
		if idx >= v.dictCount || !bytes.Equal(v.entryAt(idx), needle) {
			return dst, true, nil
		}
		target := uint32(idx)
		if swarDst, handled, err := ci.swarFilterPacked(v.packed, rows, v.bw, target, target, uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
		}
		codes := sc.ensureU32(rows)
		unpackUint32(codes, v.packed, v.bw)
		dst, err = ci.filterCodesRangeU32(codes, rows, v.dictCount, target, target, dst)
		return dst, true, err

	default:
		return dst, false, nil
	}
}

func (ci *stripeColInfo) matchBytesPayloadEq(needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	switch ci.enc {
	case EncConst, EncRLE, EncDict:
		return ci.matchBytesEqSimple(needle, dst, sc)

	case EncFSST:
		return ci.matchFSSTEq(needle, dst)
	case EncTemplate:
		return ci.matchTemplateEq(needle, dst, sc)
	default:
		return dst, false, nil
	}
}

func (ci *stripeColInfo) matchTemplateEq(needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	data, rows := ci.data, ci.rows
	v, err := parseTemplateMeta(data, rows, ci.nonNullInRange(0, rows))
	if err != nil {
		return dst, false, err
	}

	// Reject incompatible static fragments before unpacking any columns.
	var possible [tplMaxTemplates]bool
	var slotVals [tplMaxTemplates][tplMaxSlots][]byte
	candidates := v.residualRows
	for t := range v.numTemplates {
		td := &v.tpls[t]
		if td.match(needle, slotVals[t][:td.numSlots]) {
			possible[t] = true
			candidates += td.rows
		}
	}
	if candidates == 0 {
		return dst, true, nil
	}

	// Partition a single buffer by template ID, including the residual ID.
	sc.tplMatches = growScratch(sc.tplMatches, candidates)
	buf := sc.tplMatches
	for i := range buf {
		buf[i] = true
	}
	var hits [tplMaxTemplates + 1][]bool
	for t := range v.numTemplates {
		if !possible[t] {
			continue
		}
		td := &v.tpls[t]
		hits[t], buf = buf[:td.rows], buf[td.rows:]
		for s := range td.numSlots {
			if err := sc.intersectTemplateSlot(hits[t], td.slots[s], slotVals[t][s]); err != nil {
				return dst, false, err
			}
		}
	}
	if v.residualRows > 0 {
		hits[v.numTemplates] = buf
		res := tplSlotMeta{colType: TypeBytes, enc: v.resEnc, data: v.resData}
		if err := sc.intersectTemplateSlot(buf, res, needle); err != nil {
			return dst, false, err
		}
	}

	// Nested dictionary filters also unpack into sc.u32. Read the template
	// IDs only after the filters finish, then consume hits in row order.
	ids := sc.ensureU32(rows)
	unpackUint32(ids, v.idsPacked, v.idBW)
	for row, id := range ids {
		if ci.isNull(row) {
			continue
		}
		if id > uint32(v.numTemplates) {
			return dst, false, ErrCorruptStream
		}
		if id < uint32(v.numTemplates) && !possible[id] {
			continue
		}
		if len(hits[id]) == 0 {
			return dst, false, ErrCorruptStream
		}
		if hits[id][0] {
			dst = append(dst, uint32(row))
		}
		hits[id] = hits[id][1:]
	}
	return dst, true, nil
}

func (sc *CompressedOpScratch) intersectTemplateSlot(matches []bool, slot tplSlotMeta, want []byte) error {
	rows := len(matches)
	var wantInt int64
	if slot.colType == TypeInt64 {
		var ok bool
		wantInt, ok = isCanonicalNonNegInt64(want)
		if !ok {
			clear(matches)
			return nil
		}
	} else {
		values := stripeColInfo{enc: slot.enc, data: slot.data, rows: rows}
		idxs, ok, err := values.matchBytesPayloadEq(want, sc.u32b[:0], sc)
		sc.u32b = idxs
		if err != nil {
			return err
		}
		if ok {
			// Filters return ordered row indices. Clear the gaps so earlier
			// slot comparisons remain in effect without a second bitmap.
			start := 0
			for _, idx := range idxs {
				clear(matches[start:idx])
				start = int(idx) + 1
			}
			clear(matches[start:])
			return nil
		}
	}

	col := &sc.wideCol
	col.Reset()
	col.Type, col.Rows = slot.colType, rows
	if err := sc.wideBatch.decodeColumn(col, slot.enc, colFlagAllValid, rows, slot.data); err != nil {
		return err
	}
	if slot.colType == TypeInt64 {
		for i, val := range col.I64[:rows] {
			matches[i] = matches[i] && val == wantInt
		}
	} else {
		for i := range matches {
			matches[i] = matches[i] && bytes.Equal(col.Bytes(i), want)
		}
	}
	return nil
}
