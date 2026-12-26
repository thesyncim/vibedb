package storeio

import (
	"encoding/binary"
	"math"
)

func decodeCascadeIntNodeInto(dst []int64, node []byte, rows int, sc *SotaCascadeScratch) ([]int64, error) {
	if cap(dst) < rows {
		dst = make([]int64, rows)
	} else {
		dst = dst[:rows]
	}
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		v := int64(binary.LittleEndian.Uint64(body))
		for i := range rows {
			dst[i] = v
		}
		return dst, nil
	case CascadeUncompressedInt:
		for i := range rows {
			dst[i] = int64(binary.LittleEndian.Uint64(body[i*8:]))
		}
		return dst, nil
	case CascadeBitPackFOR:
		base := int64(binary.LittleEndian.Uint64(body))
		w := body[8]
		packed := body[9:]
		switch w {
		case 0:
			for i := range rows {
				dst[i] = base
			}
		case 8:
			for i := range rows {
				dst[i] = base + int64(packed[i])
			}
		case 16:
			for i := range rows {
				dst[i] = base + int64(binary.LittleEndian.Uint16(packed[i*2:]))
			}
		case 32:
			for i := range rows {
				dst[i] = base + int64(binary.LittleEndian.Uint32(packed[i*4:]))
			}
		case 64:
			for i := range rows {
				dst[i] = base + int64(binary.LittleEndian.Uint64(packed[i*8:]))
			}
		default:
			bitPos := 0
			i := 0
			if w <= 57 && len(packed) >= 8 {
				mask := cascadeBitMask(w)
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i+4 <= rows && ((bitPos+3*wi)>>3) <= safeBytes; i += 4 {
					b0 := bitPos >> 3
					s0 := uint(bitPos & 7)
					bitPos += wi
					b1 := bitPos >> 3
					s1 := uint(bitPos & 7)
					bitPos += wi
					b2 := bitPos >> 3
					s2 := uint(bitPos & 7)
					bitPos += wi
					b3 := bitPos >> 3
					s3 := uint(bitPos & 7)
					bitPos += wi
					out := dst[i : i+4]
					out[0] = base + int64((binary.LittleEndian.Uint64(packed[b0:])>>s0)&mask)
					out[1] = base + int64((binary.LittleEndian.Uint64(packed[b1:])>>s1)&mask)
					out[2] = base + int64((binary.LittleEndian.Uint64(packed[b2:])>>s2)&mask)
					out[3] = base + int64((binary.LittleEndian.Uint64(packed[b3:])>>s3)&mask)
				}
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					dst[i] = base + int64((binary.LittleEndian.Uint64(packed[bitPos>>3:])>>uint(bitPos&7))&mask)
					bitPos += wi
				}
			}
			for ; i < rows; i++ {
				dst[i] = base + int64(cascadeReadBits(packed, bitPos, w))
				bitPos += int(w)
			}
		}
		return dst, nil
	case CascadeDeltaFOR:
		cur := int64(binary.LittleEndian.Uint64(body))
		dMin := int64(binary.LittleEndian.Uint64(body[8:]))
		w := body[16]
		packed := body[17:]
		dst[0] = cur
		switch w {
		case 0:
			for i := 1; i < rows; i++ {
				cur += dMin
				dst[i] = cur
			}
		case 8:
			for i := 1; i < rows; i++ {
				cur += dMin + int64(packed[i-1])
				dst[i] = cur
			}
		case 16:
			for i := 1; i < rows; i++ {
				cur += dMin + int64(binary.LittleEndian.Uint16(packed[(i-1)*2:]))
				dst[i] = cur
			}
		case 32:
			for i := 1; i < rows; i++ {
				cur += dMin + int64(binary.LittleEndian.Uint32(packed[(i-1)*4:]))
				dst[i] = cur
			}
		case 64:
			for i := 1; i < rows; i++ {
				cur += dMin + int64(binary.LittleEndian.Uint64(packed[(i-1)*8:]))
				dst[i] = cur
			}
		default:
			bitPos := 0
			i := 1
			if w <= 57 && len(packed) >= 8 {
				mask := cascadeBitMask(w)
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					cur += dMin + int64((binary.LittleEndian.Uint64(packed[bitPos>>3:])>>uint(bitPos&7))&mask)
					bitPos += wi
					dst[i] = cur
				}
			}
			for ; i < rows; i++ {
				cur += dMin + int64(cascadeReadBits(packed, bitPos, w))
				bitPos += int(w)
				dst[i] = cur
			}
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, rc)
		var rVals, rLens []int64
		var err error
		if sc != nil {
			rVals, err = decodeCascadeIntNodeInto(sc.runValInt, body[4:4+vl], rc, nil)
			if err != nil {
				return nil, err
			}
			sc.runValInt = rVals
			rLens, err = decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, nil)
			if err != nil {
				return nil, err
			}
			sc.runLens = rLens
		} else {
			rVals, err = decodeCascadeIntNodeInto(nil, body[4:4+vl], rc, nil)
			if err != nil {
				return nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(nil, body[4+vl:], rc, nil)
			if err != nil {
				return nil, err
			}
		}
		at := 0
		for r := range rc {
			v := rVals[r]
			rl := int(rLens[r])
			for range rl {
				dst[at] = v
				at++
			}
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, dc)
		var dict, codes []int64
		var err error
		if sc != nil {
			dict, err = decodeCascadeIntNodeInto(sc.dictInt, body[4:4+dl], dc, nil)
			if err != nil {
				return nil, err
			}
			sc.dictInt = dict
			codes, err = decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, nil)
			if err != nil {
				return nil, err
			}
			sc.dictCodes = codes
		} else {
			dict, err = decodeCascadeIntNodeInto(nil, body[4:4+dl], dc, nil)
			if err != nil {
				return nil, err
			}
			codes, err = decodeCascadeIntNodeInto(nil, body[4+dl:], rows, nil)
			if err != nil {
				return nil, err
			}
		}
		for i := range rows {
			dst[i] = dict[codes[i]]
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

func decodeCascadeFloatNodeInto(dst []float64, node []byte, rows int, sc *SotaCascadeScratch) ([]float64, error) {
	if cap(dst) < rows {
		dst = make([]float64, rows)
	} else {
		dst = dst[:rows]
	}
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		v := math.Float64frombits(binary.LittleEndian.Uint64(body))
		for i := range rows {
			dst[i] = v
		}
		return dst, nil
	case CascadeALP:
		var av ALPView
		if _, err := OpenALP(body, &av); err != nil {
			return nil, ErrSotaCascadeCorrupt
		}
		var alpSc *ALPScratch
		if sc != nil {
			alpSc = &sc.alp
		}
		return av.DecodeALPFloat64Into(dst[:0], alpSc)
	case CascadePseudoDecimal:
		scale := body[0]
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		ml := cascadeNodeLenFast(body[5:], CascadeTypeInt64, rows)
		var mants []int64
		var err error
		if sc != nil {
			mants, err = decodeCascadeIntNodeInto(sc.intBuf, body[5:5+ml], rows, sc)
			sc.intBuf = mants
		} else {
			mants, err = decodeCascadeIntNodeInto(nil, body[5:5+ml], rows, nil)
		}
		if err != nil {
			return nil, err
		}
		mul := cscPow10F[scale]
		for i := range rows {
			dst[i] = float64(mants[i]) / mul
		}
		excData := body[5+ml:]
		for i := range excN {
			pos := binary.LittleEndian.Uint32(excData[i*12:])
			bitsV := binary.LittleEndian.Uint64(excData[i*12+4:])
			dst[pos] = math.Float64frombits(bitsV)
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, rc)
		var rVals []float64
		var rLens []int64
		var err error
		if sc != nil {
			rVals, err = decodeCascadeFloatNodeInto(sc.runValFlt, body[4:4+vl], rc, sc)
			sc.runValFlt = rVals
			if err != nil {
				return nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, sc)
			sc.runLens = rLens
		} else {
			rVals, err = decodeCascadeFloatNodeInto(nil, body[4:4+vl], rc, nil)
			if err != nil {
				return nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(nil, body[4+vl:], rc, nil)
		}
		if err != nil {
			return nil, err
		}
		at := 0
		for r := range rc {
			v := rVals[r]
			rl := int(rLens[r])
			for range rl {
				dst[at] = v
				at++
			}
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, dc)
		var dict []float64
		var codes []int64
		var err error
		if sc != nil {
			dict, err = decodeCascadeFloatNodeInto(sc.dictFlt, body[4:4+dl], dc, sc)
			sc.dictFlt = dict
			if err != nil {
				return nil, err
			}
			codes, err = decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, sc)
			sc.dictCodes = codes
		} else {
			dict, err = decodeCascadeFloatNodeInto(nil, body[4:4+dl], dc, nil)
			if err != nil {
				return nil, err
			}
			codes, err = decodeCascadeIntNodeInto(nil, body[4+dl:], rows, nil)
		}
		if err != nil {
			return nil, err
		}
		for i := range rows {
			dst[i] = dict[codes[i]]
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

func decodeCascadeBytesNodeInto(data []byte, spans []ColumnSpan, node []byte, rows int, sc *SotaCascadeScratch) ([]byte, []ColumnSpan, error) {
	return decodeCascadeBytesNodeDepthInto(data, spans, node, rows, sc, 0)
}

func decodeCascadeBytesNodeDepthInto(data []byte, spans []ColumnSpan, node []byte, rows int, sc *SotaCascadeScratch, depth int) ([]byte, []ColumnSpan, error) {
	if cap(spans) < rows {
		spans = make([]ColumnSpan, rows)
	} else {
		spans = spans[:rows]
	}
	if rows == 0 {
		return data, spans, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		l := int(binary.LittleEndian.Uint32(body))
		start := uint32(len(data))
		data = append(data, body[4:4+l]...)
		sp := ColumnSpan{Start: start, End: start + uint32(l)}
		for i := range rows {
			spans[i] = sp
		}
		return data, spans, nil
	case CascadeUncompressedBytes:
		hdr := (rows + 1) * 4
		rawStart := uint32(len(data))
		total := int(binary.LittleEndian.Uint32(body[rows*4:]))
		data = append(data, body[hdr:hdr+total]...)
		prev := uint32(0)
		for i := range rows {
			end := binary.LittleEndian.Uint32(body[(i+1)*4:])
			spans[i] = ColumnSpan{Start: rawStart + prev, End: rawStart + end}
			prev = end
		}
		return data, spans, nil
	case CascadeFSST:
		fl := int(binary.LittleEndian.Uint32(body))
		var col StructuralColumn
		colPtr := &col
		if sc != nil {
			colPtr = &sc.fsstCol
		}
		if err := DecodeStructuralColumnInto(colPtr, body[4:4+fl]); err != nil || colPtr.Kind() != StructuralFSST {
			return nil, nil, ErrSotaCascadeCorrupt
		}
		for i := range rows {
			start := uint32(len(data))
			var err error
			data, err = colPtr.DecodeRow(data, i)
			if err != nil {
				return nil, nil, ErrSotaCascadeCorrupt
			}
			spans[i] = ColumnSpan{Start: start, End: uint32(len(data))}
		}
		return data, spans, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, rc)
		var rData []byte
		var rSpans []ColumnSpan
		var rLens []int64
		var err error
		if sc != nil && depth < len(sc.depthRowBuf) {
			rData, rSpans, err = decodeCascadeBytesNodeDepthInto(sc.depthRowBuf[depth][:0], sc.depthSpanBuf[depth][:0], body[4:4+vl], rc, sc, depth+1)
			if err != nil {
				return nil, nil, err
			}
			sc.depthRowBuf[depth], sc.depthSpanBuf[depth] = rData, rSpans
			rLens, err = decodeCascadeIntNodeInto(sc.depthLensBuf[depth][:0], body[4+vl:], rc, sc)
			sc.depthLensBuf[depth] = rLens
		} else {
			rData, rSpans, err = decodeCascadeBytesNodeDepthInto(nil, nil, body[4:4+vl], rc, nil, depth+1)
			if err != nil {
				return nil, nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(nil, body[4+vl:], rc, nil)
		}
		if err != nil {
			return nil, nil, err
		}
		baseOff := uint32(len(data))
		data = append(data, rData...)
		at := 0
		for r := range rc {
			sp := ColumnSpan{Start: baseOff + rSpans[r].Start, End: baseOff + rSpans[r].End}
			rl := int(rLens[r])
			for range rl {
				spans[at] = sp
				at++
			}
		}
		return data, spans, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, dc)
		var dData []byte
		var dSpans []ColumnSpan
		var codes []int64
		var err error
		if sc != nil && depth < len(sc.depthRowBuf) {
			dData, dSpans, err = decodeCascadeBytesNodeDepthInto(sc.depthRowBuf[depth][:0], sc.depthSpanBuf[depth][:0], body[4:4+dl], dc, sc, depth+1)
			if err != nil {
				return nil, nil, err
			}
			sc.depthRowBuf[depth], sc.depthSpanBuf[depth] = dData, dSpans
			codes, err = decodeCascadeIntNodeInto(sc.depthLensBuf[depth][:0], body[4+dl:], rows, sc)
			sc.depthLensBuf[depth] = codes
		} else {
			dData, dSpans, err = decodeCascadeBytesNodeDepthInto(nil, nil, body[4:4+dl], dc, nil, depth+1)
			if err != nil {
				return nil, nil, err
			}
			codes, err = decodeCascadeIntNodeInto(nil, body[4+dl:], rows, nil)
		}
		if err != nil {
			return nil, nil, err
		}
		baseOff := uint32(len(data))
		data = append(data, dData...)
		for i := range rows {
			sp := dSpans[codes[i]]
			spans[i] = ColumnSpan{Start: baseOff + sp.Start, End: baseOff + sp.End}
		}
		return data, spans, nil
	default:
		return nil, nil, ErrSotaCascadeCorrupt
	}
}

// --- Public Decode APIs ---

// DecodeInt64Into decodes an int64 CSC1 frame into dst (NULL rows are zeroed).
func (v *CascadeView) DecodeInt64Into(dst []int64, sc *SotaCascadeScratch) ([]int64, error) {
	if v == nil || v.colType != CascadeTypeInt64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if !v.hasNulls {
		return decodeCascadeIntNodeInto(dst, v.rootNode, v.rows, sc)
	}
	if cap(dst) < v.rows {
		dst = make([]int64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	var nn []int64
	var err error
	if sc != nil {
		nn, err = decodeCascadeIntNodeInto(sc.nonNullInt, v.rootNode, v.nonNullRows, sc)
		sc.nonNullInt = nn
	} else {
		nn, err = decodeCascadeIntNodeInto(nil, v.rootNode, v.nonNullRows, nil)
	}
	if err != nil {
		return nil, err
	}
	ni := 0
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			dst[i] = nn[ni]
			ni++
		} else {
			dst[i] = 0
		}
	}
	return dst, nil
}

// DecodeFloat64Into decodes a float64 CSC1 frame bit-exactly into dst.
func (v *CascadeView) DecodeFloat64Into(dst []float64, sc *SotaCascadeScratch) ([]float64, error) {
	if v == nil || v.colType != CascadeTypeFloat64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if !v.hasNulls {
		return decodeCascadeFloatNodeInto(dst, v.rootNode, v.rows, sc)
	}
	if cap(dst) < v.rows {
		dst = make([]float64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	var nn []float64
	var err error
	if sc != nil {
		nn, err = decodeCascadeFloatNodeInto(sc.nonNullFlt, v.rootNode, v.nonNullRows, sc)
		sc.nonNullFlt = nn
	} else {
		nn, err = decodeCascadeFloatNodeInto(nil, v.rootNode, v.nonNullRows, nil)
	}
	if err != nil {
		return nil, err
	}
	ni := 0
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			dst[i] = nn[ni]
			ni++
		} else {
			dst[i] = 0
		}
	}
	return dst, nil
}

// DecodeBytesInto decodes a byte-slice CSC1 frame into data + spans.
func (v *CascadeView) DecodeBytesInto(data []byte, spans []ColumnSpan, sc *SotaCascadeScratch) ([]byte, []ColumnSpan, error) {
	if v == nil || v.colType != CascadeTypeBytes {
		return nil, nil, ErrSotaCascadeCorrupt
	}
	if !v.hasNulls {
		return decodeCascadeBytesNodeInto(data[:0], spans[:0], v.rootNode, v.rows, sc)
	}
	var nnData []byte
	var nnSpans []ColumnSpan
	var err error
	if sc != nil {
		nnData, nnSpans, err = decodeCascadeBytesNodeDepthInto(sc.nnDataBuf[:0], sc.nnSpansBuf[:0], v.rootNode, v.nonNullRows, sc, 0)
		sc.nnDataBuf, sc.nnSpansBuf = nnData, nnSpans
	} else {
		nnData, nnSpans, err = decodeCascadeBytesNodeDepthInto(nil, nil, v.rootNode, v.nonNullRows, nil, 0)
	}
	if err != nil {
		return nil, nil, err
	}
	data = append(data[:0], nnData...)
	if cap(spans) < v.rows {
		spans = make([]ColumnSpan, v.rows)
	} else {
		spans = spans[:v.rows]
	}
	ni := 0
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			spans[i] = nnSpans[ni]
			ni++
		} else {
			spans[i] = ColumnSpan{}
		}
	}
	return data, spans, nil
}

// --- Compressed-Domain Predicate Filtering (0 B/op, 0 allocs/op warm) ---
