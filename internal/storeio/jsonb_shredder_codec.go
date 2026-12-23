package storeio

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

func EncodeShreddedJSONBInto(dst []byte, docs [][]byte, schema []ShredColumnSchema, sc *ShredScratch) ([]byte, error) {
	if sc == nil {
		sc = &ShredScratch{}
	}
	n := len(docs)
	if uint64(n) > uint64(vjsMaxRows) || len(schema) > vjsMaxCols {
		return nil, ErrShredCorrupt
	}
	nCols := len(schema)
	bmLen := vjsBMLen(n)

	// Build open-addressed lookup table for promoted keys.
	tSize := 16
	for tSize < nCols*2 {
		tSize <<= 1
	}
	if cap(sc.colHash) < tSize {
		sc.colHash = make([]uint64, tSize)
		sc.colSlot = make([]int32, tSize)
	}
	sc.colHash = sc.colHash[:tSize]
	sc.colSlot = sc.colSlot[:tSize]
	for i := range tSize {
		sc.colSlot[i] = -1
	}
	tMask := uint64(tSize - 1)
	for i, col := range schema {
		if len(col.Key) > vjsMaxKeyLen || col.Type > ShredString {
			return nil, ErrShredCorrupt
		}
		h := shredHashBytes(col.Key)
		pos := h & tMask
		for sc.colSlot[pos] >= 0 {
			pos = (pos + 1) & tMask
		}
		sc.colHash[pos] = h
		sc.colSlot[pos] = int32(i)
	}

	sc.ensureEncodeCols(nCols, n, bmLen)
	sc.resFlag = vjsEnsureZeroBM(sc.resFlag, bmLen)
	sc.resBuf = sc.resBuf[:0]
	if cap(sc.resRows) < n {
		sc.resRows = make([][]byte, n)
	}
	sc.resRows = sc.resRows[:n]
	anyRes := false

	for row := range n {
		sc.rowTmp = sc.rowTmp[:0]
		if err := scanJSONObject(docs[row], func(key []byte, rawVal []byte, kind jsonValKind, iv int64, fv float64, bv bool, sv []byte) {
			slot := -1
			if nCols > 0 {
				h := shredHashBytes(key)
				pos := h & tMask
				for {
					s := sc.colSlot[pos]
					if s < 0 {
						break
					}
					if sc.colHash[pos] == h && bytes.Equal(schema[s].Key, key) {
						slot = int(s)
						break
					}
					pos = (pos + 1) & tMask
				}
			}
			if slot >= 0 {
				typ := schema[slot].Type
				if kind == jvNull {
					vjsBitSet(sc.colPresent[slot], row)
					vjsBitSet(sc.colNull[slot], row)
					sc.colHasNull[slot] = true
					return
				}
				switch typ {
				case ShredInt64:
					if kind == jvInt {
						vjsBitSet(sc.colPresent[slot], row)
						vjsBitSet(sc.colValid[slot], row)
						sc.colInt[slot][row] = iv
						return
					}
				case ShredFloat64:
					if kind == jvFloat {
						vjsBitSet(sc.colPresent[slot], row)
						vjsBitSet(sc.colValid[slot], row)
						sc.colFloat[slot][row] = fv
						return
					} else if kind == jvInt && float64(iv) == float64(int64(float64(iv))) && int64(float64(iv)) == iv && !isNegZeroRaw(rawVal) {
						// Preserve exact distinction: keep int-formatted numbers in residual
						// so lossless JSON reconstruction never turns 5 into 5.0 or vice versa.
					}
				case ShredBool:
					if kind == jvBool {
						vjsBitSet(sc.colPresent[slot], row)
						vjsBitSet(sc.colValid[slot], row)
						if bv {
							vjsBitSet(sc.colBool[slot], row)
						}
						return
					}
				case ShredString:
					if kind == jvString {
						vjsBitSet(sc.colPresent[slot], row)
						vjsBitSet(sc.colValid[slot], row)
						sc.colStr[slot][row] = sv
						return
					}
				}
				sc.colFall[slot] = true
			}
			// Residual key/value (rare tail key or type conflict).
			if len(sc.rowTmp) == 0 {
				sc.rowTmp = append(sc.rowTmp, '{')
			} else {
				sc.rowTmp = append(sc.rowTmp, ',')
			}
			sc.rowTmp = appendJSONString(sc.rowTmp, key)
			sc.rowTmp = append(sc.rowTmp, ':')
			sc.rowTmp = append(sc.rowTmp, rawVal...)
		}, &sc.unescBuf); err != nil {
			return nil, err
		}
		if len(sc.rowTmp) > 0 {
			sc.rowTmp = append(sc.rowTmp, '}')
			rs := len(sc.resBuf)
			sc.resBuf = append(sc.resBuf, sc.rowTmp...)
			sc.resRows[row] = sc.resBuf[rs : rs+len(sc.rowTmp)]
			vjsBitSet(sc.resFlag, row)
			anyRes = true
		} else {
			sc.resRows[row] = nil
		}
	}

	// Serialize directory and body.
	sc.dirBuf = sc.dirBuf[:0]
	sc.bodyBuf = sc.bodyBuf[:0]
	for i, col := range schema {
		allPresent := n == 0 || bitmapAllSet(sc.colPresent[i], n)
		var pLen, pOff uint32
		if !allPresent {
			pOff = uint32(len(sc.bodyBuf))
			sc.bodyBuf = append(sc.bodyBuf, sc.colPresent[i]...)
			pLen = uint32(len(sc.colPresent[i]))
		}
		var nLen, nOff uint32
		flags := uint8(0)
		if sc.colHasNull[i] {
			flags |= vjsColFlagNull
			nOff = uint32(len(sc.bodyBuf))
			sc.bodyBuf = append(sc.bodyBuf, sc.colNull[i]...)
			nLen = uint32(len(sc.colNull[i]))
		}
		if sc.colFall[i] {
			flags |= vjsColFlagFall
		}
		dOff := uint32(len(sc.bodyBuf))
		valid := sc.colValid[i]
		switch col.Type {
		case ShredInt64:
			sc.cscBuf, _ = EncodeSotaCascadeInt64Into(sc.cscBuf[:0], sc.colInt[i], valid, &sc.csc)
			sc.bodyBuf = append(sc.bodyBuf, sc.cscBuf...)
		case ShredFloat64:
			sc.cscBuf, _ = EncodeSotaCascadeFloat64Into(sc.cscBuf[:0], sc.colFloat[i], valid, &sc.csc)
			sc.bodyBuf = append(sc.bodyBuf, sc.cscBuf...)
		case ShredBool:
			sc.bodyBuf = append(sc.bodyBuf, sc.colBool[i]...)
		case ShredString:
			var sch CascadeScheme
			sc.cscBuf, sch = EncodeSotaCascadeBytesInto(sc.cscBuf[:0], sc.colStr[i], valid, &sc.csc)
			// If O(1) power-of-two stratified sampling missed low cardinality
			// (e.g. period-4 column), try exact CSC1 Dict and keep whichever is smaller.
			if sch == CascadeFSST || sch == CascadeSparseNull || sch == CascadeUncompressedBytes {
				target := sc.colStr[i]
				hasNull := false
				var nullBM []byte
				if len(valid) >= bmLen {
					nullBM = valid[:bmLen]
					if cap(sc.csc.nonNullByt) < n {
						sc.csc.nonNullByt = make([][]byte, 0, n)
					}
					nn := sc.csc.nonNullByt[:0]
					for r := range n {
						if vjsBitGet(valid, r) {
							nn = append(nn, target[r])
						} else {
							hasNull = true
						}
					}
					sc.csc.nonNullByt = nn
					if hasNull {
						target = nn
					} else {
						nullBM = nil
					}
				}
				if len(target) > 0 {
					if cand, ok := tryEncodeSotaBytesDict(sc.csc.nodeBufB[:0], target, 1, &sc.csc); ok {
						sc.csc.nodeBufB = cand
						sc.csc.nodeBufA = cscFinalizeFrame(sc.csc.nodeBufA[:0], CascadeTypeBytes, hasNull, n, nullBM, cand)
						if len(sc.csc.nodeBufA) < len(sc.cscBuf) {
							sc.cscBuf = append(sc.cscBuf[:0], sc.csc.nodeBufA...)
						}
					}
				}
			}
			sc.bodyBuf = append(sc.bodyBuf, sc.cscBuf...)
		}
		dLen := uint32(len(sc.bodyBuf)) - dOff

		sc.dirBuf = binary.LittleEndian.AppendUint16(sc.dirBuf, uint16(len(col.Key)))
		sc.dirBuf = append(sc.dirBuf, col.Key...)
		sc.dirBuf = append(sc.dirBuf, byte(col.Type), flags)
		sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, pLen)
		sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, nLen)
		sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, dLen)
		sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, pOff)
		sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, nOff)
		sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, dOff)
	}

	var rfLen, rfOff, rLen, rOff uint32
	if anyRes {
		rfOff = uint32(len(sc.bodyBuf))
		sc.bodyBuf = append(sc.bodyBuf, sc.resFlag...)
		rfLen = uint32(len(sc.resFlag))
		rOff = uint32(len(sc.bodyBuf))
		sc.cscBuf, _ = EncodeSotaCascadeBytesInto(sc.cscBuf[:0], sc.resRows, sc.resFlag, &sc.csc)
		sc.bodyBuf = append(sc.bodyBuf, sc.cscBuf...)
		rLen = uint32(len(sc.bodyBuf)) - rOff
	}
	sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, rfLen)
	sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, rLen)
	sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, rfOff)
	sc.dirBuf = binary.LittleEndian.AppendUint32(sc.dirBuf, rOff)

	need := vjsHeaderLen + len(sc.dirBuf) + len(sc.bodyBuf) + vjsTrailerLen
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	out := dst[start : start+need]
	out[0], out[1], out[2], out[3] = vjsMagic0, vjsMagic1, vjsMagic2, vjsMagic3
	out[4] = vjsVersion
	out[5] = 0
	binary.LittleEndian.PutUint16(out[6:], uint16(nCols))
	binary.LittleEndian.PutUint32(out[8:], uint32(n))
	binary.LittleEndian.PutUint32(out[12:], uint32(len(sc.dirBuf)))
	binary.LittleEndian.PutUint32(out[16:], uint32(len(sc.bodyBuf)))
	binary.LittleEndian.PutUint32(out[20:], 0)
	off := vjsHeaderLen
	off += copy(out[off:], sc.dirBuf)
	off += copy(out[off:], sc.bodyBuf)
	crc := crc32.Checksum(out[:off], vjsCRCTable)
	binary.LittleEndian.PutUint32(out[off:], crc)
	return dst, nil
}

func (sc *ShredScratch) ensureEncodeCols(nCols, n, bmLen int) {
	if cap(sc.colPresent) < nCols {
		sc.colPresent = make([][]byte, nCols)
		sc.colNull = make([][]byte, nCols)
		sc.colValid = make([][]byte, nCols)
		sc.colInt = make([][]int64, nCols)
		sc.colFloat = make([][]float64, nCols)
		sc.colBool = make([][]byte, nCols)
		sc.colStr = make([][][]byte, nCols)
		sc.colFall = make([]bool, nCols)
		sc.colHasNull = make([]bool, nCols)
	}
	sc.colPresent = sc.colPresent[:nCols]
	sc.colNull = sc.colNull[:nCols]
	sc.colValid = sc.colValid[:nCols]
	sc.colInt = sc.colInt[:nCols]
	sc.colFloat = sc.colFloat[:nCols]
	sc.colBool = sc.colBool[:nCols]
	sc.colStr = sc.colStr[:nCols]
	sc.colFall = sc.colFall[:nCols]
	sc.colHasNull = sc.colHasNull[:nCols]
	for i := range nCols {
		sc.colPresent[i] = vjsEnsureZeroBM(sc.colPresent[i], bmLen)
		sc.colNull[i] = vjsEnsureZeroBM(sc.colNull[i], bmLen)
		sc.colValid[i] = vjsEnsureZeroBM(sc.colValid[i], bmLen)
		sc.colBool[i] = vjsEnsureZeroBM(sc.colBool[i], bmLen)
		if cap(sc.colInt[i]) < n {
			sc.colInt[i] = make([]int64, n)
		} else {
			sc.colInt[i] = sc.colInt[i][:n]
		}
		if cap(sc.colFloat[i]) < n {
			sc.colFloat[i] = make([]float64, n)
		} else {
			sc.colFloat[i] = sc.colFloat[i][:n]
		}
		if cap(sc.colStr[i]) < n {
			sc.colStr[i] = make([][]byte, n)
		} else {
			sc.colStr[i] = sc.colStr[i][:n]
		}
		clear(sc.colStr[i])
		sc.colFall[i] = false
		sc.colHasNull[i] = false
	}
}

func bitmapAllSet(bm []byte, n int) bool {
	full := n >> 3
	for i := range full {
		if bm[i] != 0xff {
			return false
		}
	}
	if rem := n & 7; rem != 0 {
		mask := byte((1 << uint(rem)) - 1)
		if bm[full]&mask != mask {
			return false
		}
	}
	return true
}

// OpenShredViewInto validates a serialized VJS1 frame (magic, version, flags,
// exact bounds, trailing Castagnoli CRC32C, and every nested CSC1 payload) and
// populates dst without copying payload bytes. Warm calls reuse dst's internal
// slices for 0 B/op, 0 allocs/op.
func OpenShredViewInto(src []byte, dst *ShredView) error {
	if dst == nil || len(src) < vjsHeaderLen+vjsResDescLen+vjsTrailerLen {
		return ErrShredCorrupt
	}
	if src[0] != vjsMagic0 || src[1] != vjsMagic1 || src[2] != vjsMagic2 || src[3] != vjsMagic3 {
		return ErrShredCorrupt
	}
	if src[4] != vjsVersion || src[5] != 0 {
		return ErrShredCorrupt
	}
	nCols := int(binary.LittleEndian.Uint16(src[6:]))
	rows := binary.LittleEndian.Uint32(src[8:])
	dirLen := binary.LittleEndian.Uint32(src[12:])
	bodyLen := binary.LittleEndian.Uint32(src[16:])
	reserved := binary.LittleEndian.Uint32(src[20:])
	if nCols > vjsMaxCols || rows > vjsMaxRows || reserved != 0 {
		return ErrShredCorrupt
	}
	total := uint64(vjsHeaderLen) + uint64(dirLen) + uint64(bodyLen) + uint64(vjsTrailerLen)
	if total != uint64(len(src)) || dirLen < vjsResDescLen {
		return ErrShredCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[len(src)-vjsTrailerLen:])
	if crc32.Checksum(src[:len(src)-vjsTrailerLen], vjsCRCTable) != wantCRC {
		return ErrShredCorrupt
	}
	dir := src[vjsHeaderLen : vjsHeaderLen+int(dirLen)]
	body := src[vjsHeaderLen+int(dirLen) : vjsHeaderLen+int(dirLen)+int(bodyLen)]
	bmLen := vjsBMLen(int(rows))

	if cap(dst.cols) < nCols {
		dst.cols = make([]shredColView, nCols)
	}
	dst.cols = dst.cols[:nCols]
	dst.raw = src
	dst.rows = int(rows)

	pos := 0
	for i := range nCols {
		if pos+2 > len(dir) {
			return ErrShredCorrupt
		}
		kLen := int(binary.LittleEndian.Uint16(dir[pos:]))
		pos += 2
		if kLen > vjsMaxKeyLen || pos+kLen+26 > len(dir) {
			return ErrShredCorrupt
		}
		key := dir[pos : pos+kLen]
		pos += kLen
		colType := ShredType(dir[pos])
		colFlags := dir[pos+1]
		pos += 2
		if colType > ShredString || colFlags&^(vjsColFlagNull|vjsColFlagFall) != 0 {
			return ErrShredCorrupt
		}
		pLen := binary.LittleEndian.Uint32(dir[pos:])
		nLen := binary.LittleEndian.Uint32(dir[pos+4:])
		dLen := binary.LittleEndian.Uint32(dir[pos+8:])
		pOff := binary.LittleEndian.Uint32(dir[pos+12:])
		nOff := binary.LittleEndian.Uint32(dir[pos+16:])
		dOff := binary.LittleEndian.Uint32(dir[pos+20:])
		pos += 24
		if (pLen != 0 && int(pLen) != bmLen) || (nLen != 0 && int(nLen) != bmLen) {
			return ErrShredCorrupt
		}
		hasNulls := colFlags&vjsColFlagNull != 0
		if hasNulls != (nLen != 0) {
			return ErrShredCorrupt
		}
		if uint64(pOff)+uint64(pLen) > uint64(len(body)) ||
			uint64(nOff)+uint64(nLen) > uint64(len(body)) ||
			uint64(dOff)+uint64(dLen) > uint64(len(body)) {
			return ErrShredCorrupt
		}
		cv := &dst.cols[i]
		cv.key = key
		cv.colType = colType
		cv.hasNulls = hasNulls
		cv.hasFallback = colFlags&vjsColFlagFall != 0
		if pLen > 0 {
			cv.presentBM = body[pOff : pOff+pLen]
		} else {
			cv.presentBM = nil
		}
		if nLen > 0 {
			cv.nullBM = body[nOff : nOff+nLen]
		} else {
			cv.nullBM = nil
		}
		cv.data = body[dOff : dOff+dLen]
		if colType == ShredBool {
			if len(cv.data) != bmLen {
				return ErrShredCorrupt
			}
		} else {
			if err := OpenCascadeInto(cv.data, &cv.cscView); err != nil {
				return ErrShredCorrupt
			}
			if cv.cscView.Rows() != int(rows) {
				return ErrShredCorrupt
			}
		}
	}
	if pos+vjsResDescLen != len(dir) {
		return ErrShredCorrupt
	}
	rfLen := binary.LittleEndian.Uint32(dir[pos:])
	rLen := binary.LittleEndian.Uint32(dir[pos+4:])
	rfOff := binary.LittleEndian.Uint32(dir[pos+8:])
	rOff := binary.LittleEndian.Uint32(dir[pos+12:])
	if (rfLen == 0) != (rLen == 0) {
		return ErrShredCorrupt
	}
	dst.hasRes = rLen != 0
	if dst.hasRes {
		if int(rfLen) != bmLen || uint64(rfOff)+uint64(rfLen) > uint64(len(body)) || uint64(rOff)+uint64(rLen) > uint64(len(body)) {
			return ErrShredCorrupt
		}
		dst.resFlagBM = body[rfOff : rfOff+rfLen]
		dst.resData = body[rOff : rOff+rLen]
		if err := OpenCascadeInto(dst.resData, &dst.resView); err != nil {
			return ErrShredCorrupt
		}
		if dst.resView.Rows() != int(rows) {
			return ErrShredCorrupt
		}
	} else {
		dst.resFlagBM = nil
		dst.resData = nil
	}

	// Build key lookup table inside dst.
	if nCols > 0 {
		tSize := 16
		for tSize < nCols*2 {
			tSize <<= 1
		}
		if cap(dst.colHash) < tSize {
			dst.colHash = make([]uint64, tSize)
			dst.colSlot = make([]int32, tSize)
		}
		dst.colHash = dst.colHash[:tSize]
		dst.colSlot = dst.colSlot[:tSize]
		for i := range tSize {
			dst.colSlot[i] = -1
		}
		tMask := uint64(tSize - 1)
		for i := range nCols {
			h := shredHashBytes(dst.cols[i].key)
			pos := h & tMask
			for dst.colSlot[pos] >= 0 {
				pos = (pos + 1) & tMask
			}
			dst.colHash[pos] = h
			dst.colSlot[pos] = int32(i)
		}
	} else {
		dst.colHash = dst.colHash[:0]
		dst.colSlot = dst.colSlot[:0]
	}
	return nil
}

// --- Zero-alloc JSON object scanner & canonical writer ---
