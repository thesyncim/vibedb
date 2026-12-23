package storeio

import (
	"encoding/binary"
	"math/bits"
	"strconv"
)

// Query and lossless reconstruction operations over a validated ShredView.
// Every method accepts caller-owned dst and ShredScratch buffers and runs at
// 0 B/op, 0 allocs/op warm.

// CountHasKey returns the exact number of rows matching `attrs ? key`
// (explicit JSON null counts as present; absent key does not).
func (v *ShredView) CountHasKey(key []byte, sc *ShredScratch) (int, error) {
	if v == nil {
		return 0, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	slot := v.ColumnIndex(key)
	if slot >= 0 {
		col := &v.cols[slot]
		if !col.hasFallback || !v.hasRes {
			if col.presentBM == nil {
				return v.rows, nil
			}
			return bitmapPopcount(col.presentBM, v.rows), nil
		}
		count := 0
		if col.presentBM == nil {
			count = v.rows
		} else {
			count = bitmapPopcount(col.presentBM, v.rows)
		}
		res, spn, err := v.decodeResiduals(sc)
		if err != nil {
			return 0, err
		}
		for i := range v.rows {
			if col.presentBM != nil && vjsBitGet(col.presentBM, i) {
				continue
			}
			if !vjsBitGet(v.resFlagBM, i) {
				continue
			}
			if jsonObjectHasKey(res[spn[i].Start:spn[i].End], key, &sc.unescBuf) {
				count++
			}
		}
		return count, nil
	}
	if !v.hasRes {
		return 0, nil
	}
	res, spn, err := v.decodeResiduals(sc)
	if err != nil {
		return 0, err
	}
	count := 0
	for i := range v.rows {
		if !vjsBitGet(v.resFlagBM, i) {
			continue
		}
		if jsonObjectHasKey(res[spn[i].Start:spn[i].End], key, &sc.unescBuf) {
			count++
		}
	}
	return count, nil
}

// HasKeyInto appends all row indices matching `attrs ? key` to dst.
// Explicit JSON null evaluates to true; absent keys evaluate to false.
func (v *ShredView) HasKeyInto(dst []uint32, key []byte, sc *ShredScratch) ([]uint32, error) {
	if v == nil {
		return nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	slot := v.ColumnIndex(key)
	if slot >= 0 {
		col := &v.cols[slot]
		if !col.hasFallback || !v.hasRes {
			return appendPresentRows(dst, col.presentBM, v.rows), nil
		}
		res, spn, err := v.decodeResiduals(sc)
		if err != nil {
			return nil, err
		}
		for i := range v.rows {
			if col.presentBM == nil || vjsBitGet(col.presentBM, i) {
				dst = append(dst, uint32(i))
				continue
			}
			if vjsBitGet(v.resFlagBM, i) && jsonObjectHasKey(res[spn[i].Start:spn[i].End], key, &sc.unescBuf) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	}
	if !v.hasRes {
		return dst, nil
	}
	res, spn, err := v.decodeResiduals(sc)
	if err != nil {
		return nil, err
	}
	for i := range v.rows {
		if vjsBitGet(v.resFlagBM, i) && jsonObjectHasKey(res[spn[i].Start:spn[i].End], key, &sc.unescBuf) {
			dst = append(dst, uint32(i))
		}
	}
	return dst, nil
}

// ExtractTextInto evaluates `attrs->>key` for a single row and appends its
// textual value to dst. Returns found=false for absent keys and explicit JSON
// null (matching SQL `attrs->>key IS NULL`).
func (v *ShredView) ExtractTextInto(row int, key []byte, dst []byte, sc *ShredScratch) ([]byte, bool, error) {
	if v == nil || row < 0 || row >= v.rows {
		return dst, false, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	slot := v.ColumnIndex(key)
	if slot >= 0 {
		col := &v.cols[slot]
		present := col.presentBM == nil || vjsBitGet(col.presentBM, row)
		if present {
			if col.hasNulls && vjsBitGet(col.nullBM, row) {
				return dst, false, nil
			}
			switch col.colType {
			case ShredInt64:
				vals, err := col.cscView.DecodeInt64Into(sc.decInt[:0], &sc.csc)
				if err != nil {
					return dst, false, err
				}
				sc.decInt = vals
				return strconv.AppendInt(dst, vals[row], 10), true, nil
			case ShredFloat64:
				vals, err := col.cscView.DecodeFloat64Into(sc.decFlt[:0], &sc.csc)
				if err != nil {
					return dst, false, err
				}
				sc.decFlt = vals
				return strconv.AppendFloat(dst, vals[row], 'g', -1, 64), true, nil
			case ShredBool:
				if vjsBitGet(col.data, row) {
					return append(dst, "true"...), true, nil
				}
				return append(dst, "false"...), true, nil
			case ShredString:
				dat, spn, err := decodeShredBytesInto(&col.cscView, sc.decDat[:0], sc.decSpn[:0], sc)
				if err != nil {
					return dst, false, err
				}
				sc.decDat, sc.decSpn = dat, spn
				return append(dst, dat[spn[row].Start:spn[row].End]...), true, nil
			}
		}
		if !col.hasFallback || !v.hasRes || !vjsBitGet(v.resFlagBM, row) {
			return dst, false, nil
		}
	}
	if !v.hasRes || !vjsBitGet(v.resFlagBM, row) {
		return dst, false, nil
	}
	res, spn, err := v.decodeResiduals(sc)
	if err != nil {
		return dst, false, err
	}
	return extractJSONTextInto(res[spn[row].Start:spn[row].End], key, dst, &sc.unescBuf)
}

// FilterIntInto evaluates `(attrs->>key)::int <op> lo/hi` directly on the
// compressed CSC1 integer column, appending matching row indices to dst.
func (v *ShredView) FilterIntInto(dst []uint32, key []byte, op CascadePredOp, lo, hi int64, sc *ShredScratch) ([]uint32, error) {
	if v == nil {
		return nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	slot := v.ColumnIndex(key)
	if slot < 0 || v.cols[slot].colType != ShredInt64 {
		return dst, nil
	}
	col := &v.cols[slot]
	if col.cscView.rootScheme == CascadeBitPackFOR && op != CascadeOpIn && !col.cscView.hasNulls {
		return filterBitPackIntFast(dst, col.cscView.rootNode[1:], col.cscView.nonNullRows, op, lo, hi), nil
	}
	dst, err := col.cscView.FilterInt64Into(dst, op, lo, hi, nil, &sc.csc)
	if err != nil {
		return nil, err
	}
	return dst, nil
}

// FilterFloatInto evaluates `(attrs->>key)::float8 <op> lo/hi` directly on the
// compressed CSC1 float64 column, appending matching row indices to dst.
func (v *ShredView) FilterFloatInto(dst []uint32, key []byte, op CascadePredOp, lo, hi float64, sc *ShredScratch) ([]uint32, error) {
	if v == nil {
		return nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	slot := v.ColumnIndex(key)
	if slot < 0 || v.cols[slot].colType != ShredFloat64 {
		return dst, nil
	}
	return v.cols[slot].cscView.FilterFloat64Into(dst, op, lo, hi, nil, &sc.csc)
}

// FilterBoolInto scans the packed 1-bit boolean bitmap for rows where key is
// present, non-null, and equal to want.
func (v *ShredView) FilterBoolInto(dst []uint32, key []byte, want bool, sc *ShredScratch) ([]uint32, error) {
	if v == nil {
		return nil, ErrShredCorrupt
	}
	slot := v.ColumnIndex(key)
	if slot < 0 || v.cols[slot].colType != ShredBool {
		return dst, nil
	}
	col := &v.cols[slot]
	words := len(col.data) / 8
	for w := range words {
		off := w * 8
		bitsWord := binary.LittleEndian.Uint64(col.data[off:])
		if !want {
			bitsWord = ^bitsWord
		}
		if col.presentBM != nil {
			bitsWord &= binary.LittleEndian.Uint64(col.presentBM[off:])
		}
		if col.hasNulls {
			bitsWord &^= binary.LittleEndian.Uint64(col.nullBM[off:])
		}
		base := uint32(w * 64)
		for bitsWord != 0 {
			tz := bits.TrailingZeros64(bitsWord)
			dst = append(dst, base+uint32(tz))
			bitsWord &= bitsWord - 1
		}
	}
	for i := words * 64; i < v.rows; i++ {
		if col.presentBM != nil && !vjsBitGet(col.presentBM, i) {
			continue
		}
		if col.hasNulls && vjsBitGet(col.nullBM, i) {
			continue
		}
		if vjsBitGet(col.data, i) == want {
			dst = append(dst, uint32(i))
		}
	}
	return dst, nil
}

// FilterStringInto evaluates a string predicate directly on the compressed
// CSC1 bytes column (Dict-of-FSST, RLE, FSST), appending matching row indices.
func (v *ShredView) FilterStringInto(dst []uint32, key []byte, op CascadePredOp, lo, hi []byte, sc *ShredScratch) ([]uint32, error) {
	if v == nil {
		return nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	slot := v.ColumnIndex(key)
	if slot < 0 || v.cols[slot].colType != ShredString {
		return dst, nil
	}
	col := &v.cols[slot]
	if col.cscView.rootScheme == CascadeDict && op != CascadeOpIn && !col.cscView.hasNulls {
		if out, ok, err := filterDictBytesFast(dst, col.cscView.rootNode[1:], col.cscView.nonNullRows, op, lo, hi, sc); err != nil {
			return nil, err
		} else if ok {
			return out, nil
		}
	}
	return col.cscView.FilterBytesInto(dst, op, lo, hi, nil, &sc.csc)
}

// ContainsKVInto evaluates `attrs @> '{"key": valJSON}'` directly over shredded
// columns (checking residual JSON only for fallback rows or unshredded keys).
func (v *ShredView) ContainsKVInto(dst []uint32, key []byte, valJSON []byte, sc *ShredScratch) ([]uint32, error) {
	if v == nil {
		return nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	sc.unescBuf = sc.unescBuf[:0]
	i := skipJSONWS(valJSON, 0)
	_, raw, kind, iv, fv, bv, sv, err := parseJSONValue(valJSON, i, &sc.unescBuf)
	if err != nil {
		return nil, err
	}
	return v.containsParsedKVInto(dst, key, raw, kind, iv, fv, bv, sv, sc)
}

func (v *ShredView) containsParsedKVInto(dst []uint32, key, raw []byte, kind jsonValKind, iv int64, fv float64, bv bool, sv []byte, sc *ShredScratch) ([]uint32, error) {
	slot := v.ColumnIndex(key)
	if slot >= 0 {
		col := &v.cols[slot]
		if kind == jvNull {
			if col.hasNulls {
				for w := range len(col.nullBM) / 8 {
					off := w * 8
					bw := binary.LittleEndian.Uint64(col.nullBM[off:])
					if col.presentBM != nil {
						bw &= binary.LittleEndian.Uint64(col.presentBM[off:])
					}
					base := uint32(w * 64)
					for bw != 0 {
						tz := bits.TrailingZeros64(bw)
						dst = append(dst, base+uint32(tz))
						bw &= bw - 1
					}
				}
				for i := (len(col.nullBM) / 8) * 64; i < v.rows; i++ {
					if vjsBitGet(col.nullBM, i) && (col.presentBM == nil || vjsBitGet(col.presentBM, i)) {
						dst = append(dst, uint32(i))
					}
				}
			}
			return dst, nil
		}
		var err error
		switch col.colType {
		case ShredInt64:
			if kind == jvInt {
				dst, err = col.cscView.FilterInt64Into(dst, CascadeOpEq, iv, iv, nil, &sc.csc)
			}
		case ShredFloat64:
			if kind == jvFloat {
				dst, err = col.cscView.FilterFloat64Into(dst, CascadeOpEq, fv, fv, nil, &sc.csc)
			} else if kind == jvInt {
				dst, err = col.cscView.FilterFloat64Into(dst, CascadeOpEq, float64(iv), float64(iv), nil, &sc.csc)
			}
		case ShredBool:
			if kind == jvBool {
				dst, err = v.FilterBoolInto(dst, key, bv, sc)
			}
		case ShredString:
			if kind == jvString {
				if col.cscView.rootScheme == CascadeDict && !col.cscView.hasNulls {
					var ok bool
					dst, ok, err = filterDictBytesFast(dst, col.cscView.rootNode[1:], col.cscView.nonNullRows, CascadeOpEq, sv, sv, sc)
					if err != nil || ok {
						break
					}
				}
				dst, err = col.cscView.FilterBytesInto(dst, CascadeOpEq, sv, sv, nil, &sc.csc)
			}
		}
		if err != nil {
			return nil, err
		}
		if !col.hasFallback || !v.hasRes {
			return dst, nil
		}
		res, spn, err := v.decodeResiduals(sc)
		if err != nil {
			return nil, err
		}
		for r := range v.rows {
			if col.presentBM != nil && vjsBitGet(col.presentBM, r) {
				continue
			}
			if vjsBitGet(v.resFlagBM, r) && jsonObjectMatchesKV(res[spn[r].Start:spn[r].End], key, kind, iv, fv, bv, sv, &sc.unescBuf) {
				dst = append(dst, uint32(r))
			}
		}
		return dst, nil
	}
	if !v.hasRes {
		return dst, nil
	}
	res, spn, err := v.decodeResiduals(sc)
	if err != nil {
		return nil, err
	}
	for r := range v.rows {
		if vjsBitGet(v.resFlagBM, r) && jsonObjectMatchesKV(res[spn[r].Start:spn[r].End], key, kind, iv, fv, bv, sv, &sc.unescBuf) {
			dst = append(dst, uint32(r))
		}
	}
	_ = raw
	return dst, nil
}

// ContainsObjectInto evaluates multi-key `attrs @> probeJSON` by intersecting
// matching row sets across every key/value pair in probeJSON directly in
// compressed column space.
func (v *ShredView) ContainsObjectInto(dst []uint32, probeJSON []byte, sc *ShredScratch) ([]uint32, error) {
	if v == nil {
		return nil, ErrShredCorrupt
	}
	if sc == nil {
		sc = &ShredScratch{}
	}
	sc.unescBuf = sc.unescBuf[:0]
	sc.probeKV = sc.probeKV[:0]
	if err := scanJSONObject(probeJSON, func(key, rawVal []byte, kind jsonValKind, iv int64, fv float64, bv bool, sv []byte) {
		sc.probeKV = append(sc.probeKV, jsonKV{key: key, raw: rawVal, kind: kind, iv: iv, fv: fv, bv: bv, sv: sv})
	}, &sc.unescBuf); err != nil {
		return nil, err
	}
	if len(sc.probeKV) == 0 {
		for i := range v.rows {
			dst = append(dst, uint32(i))
		}
		return dst, nil
	}
	if cap(sc.hitFlag) < v.rows {
		sc.hitFlag = make([]uint8, v.rows)
	}
	sc.hitFlag = sc.hitFlag[:v.rows]
	for kIdx, kv := range sc.probeKV {
		var err error
		sc.selA, err = v.containsParsedKVInto(sc.selA[:0], kv.key, kv.raw, kv.kind, kv.iv, kv.fv, kv.bv, kv.sv, sc)
		if err != nil {
			return nil, err
		}
		if len(sc.selA) == 0 {
			return dst, nil
		}
		if kIdx == 0 {
			if cap(sc.selB) < len(sc.selA) {
				sc.selB = make([]uint32, 0, len(sc.selA))
			}
			sc.selB = append(sc.selB[:0], sc.selA...)
			continue
		}
		clear(sc.hitFlag)
		for _, r := range sc.selA {
			sc.hitFlag[r] = 1
		}
		write := 0
		for _, r := range sc.selB {
			if sc.hitFlag[r] != 0 {
				sc.selB[write] = r
				write++
			}
		}
		sc.selB = sc.selB[:write]
		if write == 0 {
			return dst, nil
		}
	}
	return append(dst, sc.selB...), nil
}
