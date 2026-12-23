package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"strconv"
)

// ReconstructAllInto losslessly reconstructs every JSON object in v into dst
// and spans at 0 B/op, 0 allocs/op warm (decoding each column only once).
func (v *ShredView) ReconstructAllInto(dst []byte, spans []ColumnSpan, sc *ShredScratch) ([]byte, []ColumnSpan, error) {
	if v == nil {
		return nil, nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	nCols := len(v.cols)
	if cap(sc.colInt) < nCols {
		sc.colInt = make([][]int64, nCols)
		sc.colFloat = make([][]float64, nCols)
		sc.colStr = make([][][]byte, nCols)
	}
	if cap(sc.colDat) < nCols {
		sc.colDat = make([][]byte, nCols)
		sc.colSpn = make([][]ColumnSpan, nCols)
	}
	sc.colInt = sc.colInt[:nCols]
	sc.colFloat = sc.colFloat[:nCols]
	sc.colStr = sc.colStr[:nCols]
	sc.colDat = sc.colDat[:nCols]
	sc.colSpn = sc.colSpn[:nCols]

	for i := range nCols {
		c := &v.cols[i]
		switch c.colType {
		case ShredInt64:
			var err error
			sc.colInt[i], err = c.cscView.DecodeInt64Into(sc.colInt[i][:0], &sc.csc)
			if err != nil {
				return nil, nil, err
			}
		case ShredFloat64:
			var err error
			sc.colFloat[i], err = c.cscView.DecodeFloat64Into(sc.colFloat[i][:0], &sc.csc)
			if err != nil {
				return nil, nil, err
			}
		case ShredString:
			dat, spn, err := decodeShredBytesInto(&c.cscView, sc.colDat[i][:0], sc.colSpn[i][:0], sc)
			if err != nil {
				return nil, nil, err
			}
			sc.colDat[i] = dat
			sc.colSpn[i] = spn
			if cap(sc.colStr[i]) < v.rows {
				sc.colStr[i] = make([][]byte, v.rows)
			}
			sc.colStr[i] = sc.colStr[i][:v.rows]
			for j := range v.rows {
				s := spn[j]
				sc.colStr[i][j] = dat[s.Start:s.End]
			}
		}
	}
	var res []byte
	var rSpn []ColumnSpan
	if v.hasRes {
		var err error
		res, rSpn, err = v.decodeResiduals(sc)
		if err != nil {
			return nil, nil, err
		}
	}
	if cap(spans) < v.rows {
		spans = make([]ColumnSpan, 0, v.rows)
	}
	spans = spans[:0]
	for row := range v.rows {
		start := len(dst)
		dst = v.appendRowJSON(dst, row, sc, res, rSpn)
		spans = append(spans, ColumnSpan{Start: uint32(start), End: uint32(len(dst))})
	}
	return dst, spans, nil
}

func (v *ShredView) ReconstructRowInto(dst []byte, row int, sc *ShredScratch) ([]byte, error) {
	if v == nil || row < 0 || row >= v.rows {
		return nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	dst = append(dst, '{')
	first := true
	for i := range v.cols {
		c := &v.cols[i]
		if c.presentBM != nil && !vjsBitGet(c.presentBM, row) {
			continue
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONString(dst, c.key)
		dst = append(dst, ':')
		if c.hasNulls && vjsBitGet(c.nullBM, row) {
			dst = append(dst, "null"...)
			continue
		}
		switch c.colType {
		case ShredInt64:
			vals, err := c.cscView.DecodeInt64Into(sc.decInt[:0], &sc.csc)
			if err != nil {
				return nil, err
			}
			sc.decInt = vals
			dst = strconv.AppendInt(dst, vals[row], 10)
		case ShredFloat64:
			vals, err := c.cscView.DecodeFloat64Into(sc.decFlt[:0], &sc.csc)
			if err != nil {
				return nil, err
			}
			sc.decFlt = vals
			dst = strconv.AppendFloat(dst, vals[row], 'g', -1, 64)
		case ShredBool:
			if vjsBitGet(c.data, row) {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case ShredString:
			dat, spn, err := decodeShredBytesInto(&c.cscView, sc.decDat[:0], sc.decSpn[:0], sc)
			if err != nil {
				return nil, err
			}
			sc.decDat, sc.decSpn = dat, spn
			dst = appendJSONString(dst, dat[spn[row].Start:spn[row].End])
		}
	}
	if v.hasRes && vjsBitGet(v.resFlagBM, row) {
		res, rSpn, err := v.decodeResiduals(sc)
		if err != nil {
			return nil, err
		}
		rb := res[rSpn[row].Start:rSpn[row].End]
		if len(rb) > 2 && rb[0] == '{' && rb[len(rb)-1] == '}' {
			if !first {
				dst = append(dst, ',')
			}
			dst = append(dst, rb[1:len(rb)-1]...)
		}
	}
	return append(dst, '}'), nil
}

func (v *ShredView) appendRowJSON(dst []byte, row int, sc *ShredScratch, res []byte, rSpn []ColumnSpan) []byte {
	dst = append(dst, '{')
	first := true
	for i := range v.cols {
		c := &v.cols[i]
		if c.presentBM != nil && !vjsBitGet(c.presentBM, row) {
			continue
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONString(dst, c.key)
		dst = append(dst, ':')
		if c.hasNulls && vjsBitGet(c.nullBM, row) {
			dst = append(dst, "null"...)
			continue
		}
		switch c.colType {
		case ShredInt64:
			dst = strconv.AppendInt(dst, sc.colInt[i][row], 10)
		case ShredFloat64:
			dst = strconv.AppendFloat(dst, sc.colFloat[i][row], 'g', -1, 64)
		case ShredBool:
			if vjsBitGet(c.data, row) {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case ShredString:
			dst = appendJSONString(dst, sc.colStr[i][row])
		}
	}
	if v.hasRes && vjsBitGet(v.resFlagBM, row) {
		rb := res[rSpn[row].Start:rSpn[row].End]
		if len(rb) > 2 && rb[0] == '{' && rb[len(rb)-1] == '}' {
			if !first {
				dst = append(dst, ',')
			}
			dst = append(dst, rb[1:len(rb)-1]...)
		}
	}
	return append(dst, '}')
}

func decodeShredBytesInto(cv *CascadeView, data []byte, spans []ColumnSpan, sc *ShredScratch) ([]byte, []ColumnSpan, error) {
	if !cv.hasNulls {
		return decodeCascadeBytesNodeInto(data[:0], spans[:0], cv.rootNode, cv.rows, &sc.csc)
	}
	// Use dedicated nnDataBuf/nnSpansBuf so nested CascadeDict/CascadeRLE decoding
	// inside sc.csc cannot overwrite the non-null span array.
	nnData, nnSpans, err := decodeCascadeBytesNodeInto(sc.nnDataBuf[:0], sc.nnSpansBuf[:0], cv.rootNode, cv.nonNullRows, &sc.csc)
	if err != nil {
		return nil, nil, err
	}
	sc.nnDataBuf, sc.nnSpansBuf = nnData, nnSpans
	data = append(data[:0], nnData...)
	if cap(spans) < cv.rows {
		spans = make([]ColumnSpan, cv.rows)
	} else {
		spans = spans[:cv.rows]
	}
	ni := 0
	for i := range cv.rows {
		if cv.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			spans[i] = nnSpans[ni]
			ni++
		} else {
			spans[i] = ColumnSpan{}
		}
	}
	return data, spans, nil
}

func (v *ShredView) decodeResiduals(sc *ShredScratch) ([]byte, []ColumnSpan, error) {
	dat, spn, err := decodeShredBytesInto(&v.resView, sc.decRes[:0], sc.decRSpn[:0], sc)
	if err != nil {
		return nil, nil, err
	}
	sc.decRes, sc.decRSpn = dat, spn
	return dat, spn, nil
}

func bitmapPopcount(bm []byte, n int) int {
	full := n / 64
	count := 0
	for w := range full {
		count += bits.OnesCount64(binary.LittleEndian.Uint64(bm[w*8:]))
	}
	for i := full * 64; i < n; i++ {
		if vjsBitGet(bm, i) {
			count++
		}
	}
	return count
}

func appendPresentRows(dst []uint32, bm []byte, n int) []uint32 {
	if bm == nil {
		for i := range n {
			dst = append(dst, uint32(i))
		}
		return dst
	}
	full := n / 64
	for w := range full {
		bw := binary.LittleEndian.Uint64(bm[w*8:])
		base := uint32(w * 64)
		for bw != 0 {
			tz := bits.TrailingZeros64(bw)
			dst = append(dst, base+uint32(tz))
			bw &= bw - 1
		}
	}
	for i := full * 64; i < n; i++ {
		if vjsBitGet(bm, i) {
			dst = append(dst, uint32(i))
		}
	}
	return dst
}

func jsonObjectHasKey(doc, key []byte, unesc *[]byte) bool {
	found := false
	*unesc = (*unesc)[:0]
	_ = scanJSONObject(doc, func(k, _ []byte, _ jsonValKind, _ int64, _ float64, _ bool, _ []byte) {
		if bytes.Equal(k, key) {
			found = true
		}
	}, unesc)
	return found
}

func extractJSONTextInto(doc, key, dst []byte, unesc *[]byte) ([]byte, bool, error) {
	found := false
	*unesc = (*unesc)[:0]
	err := scanJSONObject(doc, func(k, rawVal []byte, kind jsonValKind, _ int64, _ float64, _ bool, sv []byte) {
		if !bytes.Equal(k, key) || kind == jvNull {
			return
		}
		found = true
		if kind == jvString {
			dst = append(dst, sv...)
		} else {
			dst = append(dst, rawVal...)
		}
	}, unesc)
	return dst, found, err
}

func jsonObjectMatchesKV(doc, key []byte, wantKind jsonValKind, wantI int64, wantF float64, wantB bool, wantS []byte, unesc *[]byte) bool {
	matched := false
	*unesc = (*unesc)[:0]
	_ = scanJSONObject(doc, func(k, _ []byte, kind jsonValKind, iv int64, fv float64, bv bool, sv []byte) {
		if !bytes.Equal(k, key) {
			return
		}
		switch wantKind {
		case jvNull:
			matched = kind == jvNull
		case jvInt:
			matched = (kind == jvInt && iv == wantI) || (kind == jvFloat && fv == float64(wantI))
		case jvFloat:
			matched = (kind == jvFloat && fv == wantF) || (kind == jvInt && float64(iv) == wantF)
		case jvBool:
			matched = kind == jvBool && bv == wantB
		case jvString:
			matched = kind == jvString && bytes.Equal(sv, wantS)
		}
	}, unesc)
	return matched
}

// filterBitPackIntFast evaluates ordered predicates directly on packed uint64
// offsets using an accumulator register (zero per-row base addition or switch).
func filterBitPackIntFast(dst []uint32, body []byte, rows int, op CascadePredOp, lo, hi int64) []uint32 {
	if rows == 0 {
		return dst
	}
	base := int64(binary.LittleEndian.Uint64(body))
	w := int(body[8])
	packed := body[9:]
	maxOff := cascadeBitMask(uint8(w))
	if w == 0 {
		if evalOrderedPredInt(base, op, lo, hi) {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst
	}
	var loOff, hiOff uint64
	invert := false
	switch op {
	case CascadeOpEq:
		if lo < base || uint64(lo-base) > maxOff {
			return dst
		}
		loOff, hiOff = uint64(lo-base), uint64(lo-base)
	case CascadeOpNe:
		if lo < base || uint64(lo-base) > maxOff {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
			return dst
		}
		loOff, hiOff, invert = uint64(lo-base), uint64(lo-base), true
	case CascadeOpGt:
		if lo < base {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
			return dst
		}
		off := uint64(lo - base)
		if off >= maxOff {
			return dst
		}
		loOff, hiOff = off+1, maxOff
	case CascadeOpGe:
		if lo <= base {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
			return dst
		}
		off := uint64(lo - base)
		if off > maxOff {
			return dst
		}
		loOff, hiOff = off, maxOff
	case CascadeOpLt:
		if lo <= base {
			return dst
		}
		off := uint64(lo - base)
		if off > maxOff {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
			return dst
		}
		loOff, hiOff = 0, off-1
	case CascadeOpLe:
		if lo < base {
			return dst
		}
		off := uint64(lo - base)
		if off >= maxOff {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
			return dst
		}
		loOff, hiOff = 0, off
	case CascadeOpBetween:
		if hi < base {
			return dst
		}
		if lo > base {
			loOff = uint64(lo - base)
			if loOff > maxOff {
				return dst
			}
		}
		hiOff = maxOff
		if uint64(hi-base) < maxOff {
			hiOff = uint64(hi - base)
		}
		if loOff > hiOff {
			return dst
		}
	default:
		return dst
	}
	mask := maxOff
	var acc uint64
	accBits := 0
	pos := 0
	span := hiOff - loOff
	for i := range rows {
		if accBits < w && pos < len(packed) {
			if pos+8 <= len(packed) && accBits == 0 {
				acc = binary.LittleEndian.Uint64(packed[pos:])
				pos += 8
				accBits = 64
			} else {
				for accBits <= 56 && pos < len(packed) {
					acc |= uint64(packed[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
		}
		var v uint64
		if accBits >= w {
			v = acc & mask
			acc >>= uint(w)
			accBits -= w
		} else {
			v = cascadeReadBits(packed, i*w, uint8(w))
		}
		hit := v-loOff <= span
		if hit != invert {
			dst = append(dst, uint32(i))
		}
	}
	return dst
}

func evalOrderedPredInt(v int64, op CascadePredOp, lo, hi int64) bool {
	switch op {
	case CascadeOpEq:
		return v == lo
	case CascadeOpNe:
		return v != lo
	case CascadeOpLt:
		return v < lo
	case CascadeOpLe:
		return v <= lo
	case CascadeOpGt:
		return v > lo
	case CascadeOpGe:
		return v >= lo
	case CascadeOpBetween:
		return v >= lo && v <= hi
	default:
		return false
	}
}

// filterDictBytesFast evaluates string predicates directly against packed
// dictionary codes (<= 64 entries) using a single uint64 match mask without
// materializing an intermediate []int64 code buffer.
func filterDictBytesFast(dst []uint32, body []byte, rows int, op CascadePredOp, lo, hi []byte, sc *ShredScratch) ([]uint32, bool, error) {
	dc := int(binary.LittleEndian.Uint32(body))
	if dc == 0 || dc > 64 {
		return dst, false, nil
	}
	dl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, dc)
	codesNode := body[4+dl:]
	if CascadeScheme(codesNode[0]) != CascadeBitPackFOR {
		return dst, false, nil
	}
	dData, dSpans, err := decodeCascadeBytesNodeInto(sc.nnDataBuf[:0], sc.nnSpansBuf[:0], body[4:4+dl], dc, &sc.csc)
	if err != nil {
		return nil, false, err
	}
	sc.nnDataBuf, sc.nnSpansBuf = dData, dSpans
	var matchMask uint64
	for id := range dc {
		sp := dSpans[id]
		if evalBytesPred(dData[sp.Start:sp.End], op, lo, hi, nil) {
			matchMask |= 1 << uint(id)
		}
	}
	if matchMask == 0 {
		return dst, true, nil
	}
	cBody := codesNode[1:]
	base := int64(binary.LittleEndian.Uint64(cBody))
	w := int(cBody[8])
	packed := cBody[9:]
	if w == 0 {
		if base >= 0 && base < 64 && matchMask&(1<<uint(base)) != 0 {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil
	}
	mask := cascadeBitMask(uint8(w))
	var acc uint64
	accBits := 0
	pos := 0
	for i := range rows {
		if accBits < w && pos < len(packed) {
			if pos+8 <= len(packed) && accBits == 0 {
				acc = binary.LittleEndian.Uint64(packed[pos:])
				pos += 8
				accBits = 64
			} else {
				for accBits <= 56 && pos < len(packed) {
					acc |= uint64(packed[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
		}
		var off uint64
		if accBits >= w {
			off = acc & mask
			acc >>= uint(w)
			accBits -= w
		} else {
			off = cascadeReadBits(packed, i*w, uint8(w))
		}
		id := uint64(base) + off
		if id < 64 && matchMask&(1<<id) != 0 {
			dst = append(dst, uint32(i))
		}
	}
	return dst, true, nil
}

// ReconstructAllInto losslessly reconstructs every JSON object in v into dst
// and spans at 0 B/op, 0 allocs/op warm (decoding each column only once).
