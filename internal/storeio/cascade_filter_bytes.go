package storeio

import (
	"bytes"
	"encoding/binary"
)

func evalBytesPred(v []byte, op CascadePredOp, lo, hi []byte, inSet [][]byte) bool {
	switch op {
	case CascadeOpEq:
		return bytes.Equal(v, lo)
	case CascadeOpNe:
		return !bytes.Equal(v, lo)
	case CascadeOpLt:
		return bytes.Compare(v, lo) < 0
	case CascadeOpLe:
		return bytes.Compare(v, lo) <= 0
	case CascadeOpGt:
		return bytes.Compare(v, lo) > 0
	case CascadeOpGe:
		return bytes.Compare(v, lo) >= 0
	case CascadeOpBetween:
		return bytes.Compare(v, lo) >= 0 && bytes.Compare(v, hi) <= 0
	case CascadeOpIn:
		for _, x := range inSet {
			if bytes.Equal(v, x) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// FilterBytesInto evaluates a byte-slice predicate directly on dictionary /
// RLE / constant encodings (decoding Dict-of-FSST entries only once, never
// touching per-row strings!), appending matching original row indices to dst.
func (v *CascadeView) FilterBytesInto(dst []uint32, op CascadePredOp, lo, hi []byte, inSet [][]byte, sc *SotaCascadeScratch) ([]uint32, error) {
	if v == nil || v.colType != CascadeTypeBytes {
		return nil, ErrSotaCascadeCorrupt
	}
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	start := len(dst)
	dst, err := filterBytesNodeInto(dst, v.rootNode, v.nonNullRows, op, lo, hi, inSet, sc)
	if err != nil {
		return nil, err
	}
	return v.remapNonNulls(dst, start, sc), nil
}

func filterBytesNodeInto(dst []uint32, node []byte, rows int, op CascadePredOp, lo, hi []byte, inSet [][]byte, sc *SotaCascadeScratch) ([]uint32, error) {
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		l := int(binary.LittleEndian.Uint32(body))
		if evalBytesPred(body[4:4+l], op, lo, hi, inSet) {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, rc)
		rData, rSpans, err := decodeCascadeBytesNodeInto(sc.rowBuf[:0], sc.spansBuf[:0], body[4:4+vl], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.rowBuf, sc.spansBuf = rData, rSpans
		rLens, err := decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.runLens = rLens
		row := uint32(0)
		for r := range rc {
			sp := rSpans[r]
			rl := uint32(rLens[r])
			if evalBytesPred(rData[sp.Start:sp.End], op, lo, hi, inSet) {
				for k := range rl {
					dst = append(dst, row+k)
				}
			}
			row += rl
		}
		return dst, nil
	case CascadeDict:
		// Dict-of-FSST compressed-domain pushdown: evaluate predicate ONCE
		// per dictionary entry, then scan packed integer codes!
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, dc)
		dData, dSpans, err := decodeCascadeBytesNodeInto(sc.rowBuf[:0], sc.spansBuf[:0], body[4:4+dl], dc, sc)
		if err != nil {
			return nil, err
		}
		sc.rowBuf, sc.spansBuf = dData, dSpans
		words := (dc + 63) >> 6
		if cap(sc.dictBits) < words {
			sc.dictBits = make([]uint64, words)
		}
		match := sc.dictBits[:words]
		clear(match)
		anyMatch := false
		for id := range dc {
			sp := dSpans[id]
			if evalBytesPred(dData[sp.Start:sp.End], op, lo, hi, inSet) {
				match[id>>6] |= 1 << (uint(id) & 63)
				anyMatch = true
			}
		}
		sc.dictBits = match
		if !anyMatch {
			return dst, nil
		}
		codes, err := decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, sc)
		if err != nil {
			return nil, err
		}
		sc.dictCodes = codes
		for i := range rows {
			c := uint(codes[i])
			if match[c>>6]&(1<<(c&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeUncompressedBytes:
		hdr := (rows + 1) * 4
		prev := uint32(0)
		for i := range rows {
			end := binary.LittleEndian.Uint32(body[(i+1)*4:])
			if evalBytesPred(body[hdr+int(prev):hdr+int(end)], op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
			prev = end
		}
		return dst, nil
	case CascadeFSST:
		fl := int(binary.LittleEndian.Uint32(body))
		if err := DecodeStructuralColumnInto(&sc.fsstCol, body[4:4+fl]); err != nil || sc.fsstCol.Kind() != StructuralFSST {
			return nil, ErrSotaCascadeCorrupt
		}
		for i := range rows {
			var err error
			sc.rowBuf, err = sc.fsstCol.DecodeRow(sc.rowBuf[:0], i)
			if err != nil {
				return nil, ErrSotaCascadeCorrupt
			}
			if evalBytesPred(sc.rowBuf, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}
