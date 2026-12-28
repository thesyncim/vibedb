package codec

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// DecodeXCR1Into validates and decodes all columns of frame into caller-owned
// dst with zero heap allocations once warmed.
func DecodeXCR1Into(dst *XCR1Decoded, frame []byte, sc *XCR1Scratch) error {
	if dst == nil {
		return ErrXCR1Input
	}
	if sc == nil {
		sc = &XCR1Scratch{}
	}
	rows, ncols, metas, err := ParseXCR1Header(frame, sc.metas)
	sc.metas = metas
	if err != nil {
		return err
	}
	dst.prepare(rows, ncols)
	sc.ensureCols(ncols)
	return dst.decodeColumns(frame, sc)
}

func (dst *XCR1Decoded) decodeColumns(frame []byte, sc *XCR1Scratch) error {
	rows := dst.Rows
	nullBytes := (rows + 7) >> 3
	for ci, m := range sc.metas {
		dst.Kinds[ci] = m.Kind
		dst.Modes[ci] = m.Mode
		dst.Parents[ci] = m.Parent
		dst.HasNulls[ci] = m.HasNulls
		if m.HasNulls {
			nb, err := decodeNullsInto(dst.NullsData[ci], frame[m.NullsOff:m.NullsOff+m.NullsLen], nullBytes, &sc.rans)
			if err != nil {
				return err
			}
			dst.NullsData[ci] = nb
		} else {
			dst.NullsData[ci] = dst.NullsData[ci][:0]
		}
		pay := frame[m.PayloadOff : m.PayloadOff+m.PayloadLen]
		if m.Kind == XCR1Bytes {
			if err := dst.decodeBytesCol(ci, rows, m, pay, sc); err != nil {
				return err
			}
		} else {
			if err := dst.decodeInt64Col(ci, rows, m, pay, sc); err != nil {
				return err
			}
		}
	}
	return nil
}

func (dst *XCR1Decoded) prepare(rows, ncols int) {
	dst.Rows = rows
	dst.Cols = ncols
	if cap(dst.Kinds) < ncols {
		dst.Kinds = make([]XCR1Kind, ncols)
		dst.Modes = make([]XCR1Mode, ncols)
		dst.Parents = make([]uint16, ncols)
		dst.HasNulls = make([]bool, ncols)
		dst.BytesData = make([][][]byte, ncols)
		dst.IntsData = make([][]int64, ncols)
		dst.NullsData = make([][]byte, ncols)
	} else {
		dst.Kinds = dst.Kinds[:ncols]
		dst.Modes = dst.Modes[:ncols]
		dst.Parents = dst.Parents[:ncols]
		dst.HasNulls = dst.HasNulls[:ncols]
		dst.BytesData = dst.BytesData[:ncols]
		dst.IntsData = dst.IntsData[:ncols]
		dst.NullsData = dst.NullsData[:ncols]
	}
	dst.ByteArena = dst.ByteArena[:0]
}

func decodeNullsInto(dst, enc []byte, want int, rsc *storeio.RANSScratch) ([]byte, error) {
	if len(enc) == want {
		out := growBytes(dst[:0], want)
		copy(out, enc)
		return out, nil
	}
	if len(enc) >= 4 && string(enc[:4]) == "VRA1" {
		out, _, err := storeio.DecodeRANSInto(dst[:0], enc, want, rsc)
		if err != nil || len(out) != want {
			return out, ErrXCR1Corrupt
		}
		return out, nil
	}
	return dst, ErrXCR1Corrupt
}

func (dst *XCR1Decoded) decodeRawBytes(ci, rows int, raw []byte) error {
	if len(raw) < 1 {
		return ErrXCR1Corrupt
	}
	dst.BytesData[ci] = resizeScratch(dst.BytesData[ci], rows)
	out := dst.BytesData[ci]
	if raw[0] == xcrRawFixedLen {
		if len(raw) < 5 {
			return ErrXCR1Corrupt
		}
		flen := int(binary.LittleEndian.Uint32(raw[1:5]))
		data := raw[5:]
		if uint64(rows)*uint64(flen) != uint64(len(data)) {
			return ErrXCR1Corrupt
		}
		base := len(dst.ByteArena)
		dst.ByteArena = append(dst.ByteArena, data...)
		for i := range rows {
			off := base + i*flen
			out[i] = dst.ByteArena[off : off+flen : off+flen]
		}
		return nil
	}
	if raw[0] != 0 || uint64(rows)*4 > uint64(len(raw)-1) {
		return ErrXCR1Corrupt
	}
	hdr := raw[1 : 1+rows*4]
	data := raw[1+rows*4:]
	total := 0
	for i := range rows {
		total += int(binary.LittleEndian.Uint32(hdr[i*4:]))
	}
	if total != len(data) {
		return ErrXCR1Corrupt
	}
	base := len(dst.ByteArena)
	dst.ByteArena = append(dst.ByteArena, data...)
	cur := base
	for i := range rows {
		l := int(binary.LittleEndian.Uint32(hdr[i*4:]))
		out[i] = dst.ByteArena[cur : cur+l : cur+l]
		cur += l
	}
	return nil
}

// decodeDictionary validates the shared dictionary prefix and publishes the
// column as a dependency parent only after its entire code stream is valid.
func (sc *XCR1Scratch) decodeDictionary(ci, rows int, m XCR1ColumnMeta, pay []byte) ([]uint32, error) {
	parent := int(m.Parent)
	if m.Mode == XCR1ModeFDCat && (parent >= ci || !sc.colDictOK[parent]) {
		return nil, ErrXCR1Corrupt
	}
	if len(pay) < 9 {
		return nil, ErrXCR1Corrupt
	}
	card := binary.LittleEndian.Uint32(pay[:4])
	size := binary.LittleEndian.Uint32(pay[5:9])
	if card == 0 || card > xcrMaxDictCard || uint64(size) > uint64(len(pay)-9) {
		return nil, ErrXCR1Corrupt
	}
	raw, rest := pay[9:9+int(size)], pay[9+int(size):]
	var err error
	switch pay[4] {
	case 0:
	case xcrStreamRANS:
		limit := 1 << 28
		if m.Kind == XCR1Int64 {
			limit = int(card) * 8
		}
		raw, _, err = storeio.DecodeRANSInto(sc.decTmp[:0], raw, limit, &sc.rans)
		sc.decTmp = raw
		if err != nil {
			return nil, ErrXCR1Corrupt
		}
	default:
		return nil, ErrXCR1Corrupt
	}

	if m.Kind == XCR1Int64 {
		if len(raw) != int(card)*8 {
			return nil, ErrXCR1Corrupt
		}
		sc.intVals = resizeScratch(sc.intVals, int(card))
		for i := range sc.intVals {
			sc.intVals[i] = int64(binary.LittleEndian.Uint64(raw[i*8:]))
		}
	} else {
		sc.dictSlab.Reset()
		for range card {
			if len(raw) < 4 {
				return nil, ErrXCR1Corrupt
			}
			n := binary.LittleEndian.Uint32(raw[:4])
			raw = raw[4:]
			if uint64(n) > uint64(len(raw)) {
				return nil, ErrXCR1Corrupt
			}
			sc.dictSlab.Append(raw[:n])
			raw = raw[n:]
		}
		if len(raw) != 0 {
			return nil, ErrXCR1Corrupt
		}
	}

	codes := sc.colCodes[ci]
	if m.Mode == XCR1ModeFDCat {
		codes, err = sc.decodeFDCodes(codes, rows, card, sc.colCodes[parent], rest)
	} else {
		codes, err = sc.decodeDictCodesStream(codes, rows, card, rest)
	}
	sc.colCodes[ci] = codes
	if err != nil {
		return nil, err
	}
	sc.colCards[ci] = card
	sc.colDictOK[ci] = true
	return codes, nil
}

func (sc *XCR1Scratch) decodeFDCodes(dst []uint32, rows int, card uint32, parentCodes []uint32, rest []byte) ([]uint32, error) {
	if len(rest) < 6 {
		return dst, ErrXCR1Corrupt
	}
	fdFlags := rest[0]
	wb := int(rest[1])
	modalLen := binary.LittleEndian.Uint32(rest[2:6])
	pos := 6
	if uint64(modalLen) > uint64(len(rest)-pos) {
		return dst, ErrXCR1Corrupt
	}
	mRaw := rest[pos : pos+int(modalLen)]
	pos += int(modalLen)
	if (fdFlags & xcrFDModalRANS) != 0 {
		var err error
		mRaw, _, err = storeio.DecodeRANSInto(sc.decTmp2[:0], mRaw, xcrMaxDictCard*4, &sc.rans)
		sc.decTmp2 = mRaw
		if err != nil {
			return dst, ErrXCR1Corrupt
		}
	}
	if wb != 1 && wb != 2 && wb != 4 || len(mRaw)%wb != 0 {
		return dst, ErrXCR1Corrupt
	}
	cardX := len(mRaw) / wb
	modal, err := unpackU32Width(sc.modalCodes, mRaw, cardX, wb, card)
	sc.modalCodes = modal
	if err != nil {
		return dst, err
	}

	out := resizeScratch(dst, rows)
	if (fdFlags & xcrFDHasExc) == 0 {
		if pos != len(rest) {
			return out, ErrXCR1Corrupt
		}
		for i := range rows {
			px := int(parentCodes[i])
			if px >= cardX {
				return out, ErrXCR1Corrupt
			}
			out[i] = modal[px]
		}
		return out, nil
	}

	if pos+8 > len(rest) {
		return out, ErrXCR1Corrupt
	}
	excCount := int(binary.LittleEndian.Uint32(rest[pos : pos+4]))
	bmLen := binary.LittleEndian.Uint32(rest[pos+4 : pos+8])
	pos += 8
	if uint64(bmLen) > uint64(len(rest)-pos) {
		return out, ErrXCR1Corrupt
	}
	bm := rest[pos : pos+int(bmLen)]
	pos += int(bmLen)
	wantBM := (rows + 7) >> 3
	if (fdFlags & xcrFDExcBMRANS) != 0 {
		bm, _, err = storeio.DecodeRANSInto(sc.decTmp3[:0], bm, wantBM, &sc.rans)
		sc.decTmp3 = bm
		if err != nil {
			return out, ErrXCR1Corrupt
		}
	}
	if len(bm) != wantBM {
		return out, ErrXCR1Corrupt
	}

	if pos+4 > len(rest) {
		return out, ErrXCR1Corrupt
	}
	excLen := binary.LittleEndian.Uint32(rest[pos : pos+4])
	pos += 4
	if uint64(excLen) > uint64(len(rest)-pos) || pos+int(excLen) != len(rest) {
		return out, ErrXCR1Corrupt
	}
	excRaw := rest[pos:]
	if (fdFlags & xcrFDExcVRA1) != 0 {
		excRaw, _, err = storeio.DecodeRANSInto(sc.excRawBuf[:0], excRaw, excCount*wb, &sc.rans)
		sc.excRawBuf = excRaw
		if err != nil {
			return out, ErrXCR1Corrupt
		}
	}
	excCodes, err := unpackU32Width(sc.ptModal, excRaw, excCount, wb, card)
	sc.ptModal = excCodes
	if err != nil {
		return out, err
	}

	// Fast unrolled bitmap scan: zero-bytes emit 8 modal lookups without branching.
	ei := 0
	nFull := rows &^ 7
	for i := 0; i < nFull; i += 8 {
		b := bm[i>>3]
		if b == 0 {
			for k := range 8 {
				px := int(parentCodes[i+k])
				if px >= cardX {
					return out, ErrXCR1Corrupt
				}
				out[i+k] = modal[px]
			}
			continue
		}
		for k := range 8 {
			if (b & (1 << uint(k))) != 0 {
				if ei >= excCount {
					return out, ErrXCR1Corrupt
				}
				out[i+k] = excCodes[ei]
				ei++
			} else {
				px := int(parentCodes[i+k])
				if px >= cardX {
					return out, ErrXCR1Corrupt
				}
				out[i+k] = modal[px]
			}
		}
	}
	for i := nFull; i < rows; i++ {
		if (bm[i>>3] & (1 << uint(i&7))) != 0 {
			if ei >= excCount {
				return out, ErrXCR1Corrupt
			}
			out[i] = excCodes[ei]
			ei++
		} else {
			px := int(parentCodes[i])
			if px >= cardX {
				return out, ErrXCR1Corrupt
			}
			out[i] = modal[px]
		}
	}
	if ei != excCount {
		return out, ErrXCR1Corrupt
	}
	return out, nil
}

func (sc *XCR1Scratch) decodeDictCodesStream(dst []uint32, rows int, card uint32, rest []byte) ([]uint32, error) {
	if len(rest) < 6 {
		return dst, ErrXCR1Corrupt
	}
	cFlag := rest[0]
	wb := int(rest[1])
	cLen := binary.LittleEndian.Uint32(rest[2:6])
	if uint64(cLen) != uint64(len(rest)-6) {
		return dst, ErrXCR1Corrupt
	}
	cRaw := rest[6:]
	if cFlag == xcrStreamRANS {
		var err error
		cRaw, _, err = storeio.DecodeRANSInto(sc.decTmp2[:0], cRaw, rows*wb, &sc.rans)
		sc.decTmp2 = cRaw
		if err != nil {
			return dst, ErrXCR1Corrupt
		}
	} else if cFlag != 0 {
		return dst, ErrXCR1Corrupt
	}
	return unpackU32Width(dst, cRaw, rows, wb, card)
}

func (dst *XCR1Decoded) materializeBytesFromDict(ci, rows int, codes []uint32, sc *XCR1Scratch) {
	dst.BytesData[ci] = resizeScratch(dst.BytesData[ci], rows)
	dictLen := sc.dictSlab.Len()
	// Append each entry once and share it across rows with the same code.
	base := len(dst.ByteArena)
	dst.ByteArena = growBytes(dst.ByteArena, base+sc.dictSlab.Bytes())[:base]
	sc.ptDict = resizeScratch(sc.ptDict, dictLen+1)
	for d := range dictLen {
		sc.ptDict[d] = uint32(len(dst.ByteArena))
		dst.ByteArena = append(dst.ByteArena, sc.dictSlab.Get(d)...)
	}
	sc.ptDict[dictLen] = uint32(len(dst.ByteArena))
	out := dst.BytesData[ci]
	for i := range rows {
		c := codes[i]
		s, e := sc.ptDict[c], sc.ptDict[c+1]
		out[i] = dst.ByteArena[s:e:e]
	}
}

func (dst *XCR1Decoded) decodeBytesCol(ci, rows int, m XCR1ColumnMeta, pay []byte, sc *XCR1Scratch) error {
	switch m.Mode {
	case XCR1ModeRaw:
		return dst.decodeRawBytes(ci, rows, pay)
	case XCR1ModeRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.decTmp[:0], pay, 1<<28, &sc.rans)
		sc.decTmp = raw
		if err != nil {
			return ErrXCR1Corrupt
		}
		return dst.decodeRawBytes(ci, rows, raw)
	case XCR1ModeDict, XCR1ModeFDCat:
		codes, err := sc.decodeDictionary(ci, rows, m, pay)
		if err != nil {
			return err
		}
		dst.materializeBytesFromDict(ci, rows, codes, sc)
		return nil
	default:
		return ErrXCR1Corrupt
	}
}

func (dst *XCR1Decoded) decodeInt64Col(ci, rows int, m XCR1ColumnMeta, pay []byte, sc *XCR1Scratch) error {
	out := resizeScratch(dst.IntsData[ci], rows)
	dst.IntsData[ci] = out
	switch m.Mode {
	case XCR1ModeRaw:
		if len(pay) != rows*8 {
			return ErrXCR1Corrupt
		}
		for i := range rows {
			out[i] = int64(binary.LittleEndian.Uint64(pay[i*8:]))
		}
		return nil
	case XCR1ModeRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.decTmp[:0], pay, rows*8, &sc.rans)
		sc.decTmp = raw
		if err != nil || len(raw) != rows*8 {
			return ErrXCR1Corrupt
		}
		for i := range rows {
			out[i] = int64(binary.LittleEndian.Uint64(raw[i*8:]))
		}
		return nil
	case XCR1ModeFOR:
		if len(pay) < 9 {
			return ErrXCR1Corrupt
		}
		minV := int64(binary.LittleEndian.Uint64(pay[0:8]))
		wb := int(pay[8])
		if wb == 0 {
			if len(pay) != 9 {
				return ErrXCR1Corrupt
			}
			for i := range rows {
				out[i] = minV
			}
			return nil
		}
		if len(pay) < 14 {
			return ErrXCR1Corrupt
		}
		cFlag := pay[9]
		cLen := binary.LittleEndian.Uint32(pay[10:14])
		if uint64(cLen) != uint64(len(pay)-14) {
			return ErrXCR1Corrupt
		}
		raw := pay[14:]
		if cFlag == xcrStreamRANS {
			var err error
			raw, _, err = storeio.DecodeRANSInto(sc.decTmp[:0], raw, rows*wb, &sc.rans)
			sc.decTmp = raw
			if err != nil {
				return ErrXCR1Corrupt
			}
		} else if cFlag != 0 {
			return ErrXCR1Corrupt
		}
		if len(raw) != rows*wb {
			return ErrXCR1Corrupt
		}
		unpackIntDeltas(out, raw, minV, wb)
		if rows > 0 {
			maxD := uint64(0)
			for i := range rows {
				if d := uint64(out[i]) - uint64(minV); d > maxD {
					maxD = d
				}
			}
			sc.setFORCodes(ci, out, minV, maxD)
		}
		return nil
	case XCR1ModeDict, XCR1ModeFDCat:
		codes, err := sc.decodeDictionary(ci, rows, m, pay)
		if err != nil {
			return err
		}
		for i, c := range codes {
			out[i] = sc.intVals[c]
		}
		return nil
	case XCR1ModeFDIntResidual:
		p := int(m.Parent)
		if p >= ci || !sc.colDictOK[p] {
			return ErrXCR1Corrupt
		}
		if len(pay) < 9 {
			return ErrXCR1Corrupt
		}
		mFlag := pay[0]
		mLen := binary.LittleEndian.Uint32(pay[1:5])
		pos := 5
		if uint64(mLen) > uint64(len(pay)-pos) {
			return ErrXCR1Corrupt
		}
		mRaw := pay[pos : pos+int(mLen)]
		pos += int(mLen)
		if mFlag == xcrStreamRANS {
			var err error
			mRaw, _, err = storeio.DecodeRANSInto(sc.decTmp[:0], mRaw, xcrMaxDictCard*8, &sc.rans)
			sc.decTmp = mRaw
			if err != nil {
				return ErrXCR1Corrupt
			}
		} else if mFlag != 0 {
			return ErrXCR1Corrupt
		}
		if len(mRaw)%8 != 0 {
			return ErrXCR1Corrupt
		}
		cardX := len(mRaw) / 8
		sc.modalInts = resizeScratch(sc.modalInts, cardX)
		for x := range cardX {
			sc.modalInts[x] = int64(binary.LittleEndian.Uint64(mRaw[x*8:]))
		}
		if pos+4 > len(pay) {
			return ErrXCR1Corrupt
		}
		rLen := binary.LittleEndian.Uint32(pay[pos : pos+4])
		pos += 4
		if uint64(rLen) != uint64(len(pay)-pos) {
			return ErrXCR1Corrupt
		}
		resRaw, _, err := storeio.DecodeRANSInto(sc.decTmp2[:0], pay[pos:], rows*10, &sc.rans)
		sc.decTmp2 = resRaw
		if err != nil {
			return ErrXCR1Corrupt
		}
		pCodes := sc.colCodes[p]
		rpos := 0
		for i := range rows {
			px := int(pCodes[i])
			if px >= cardX {
				return ErrXCR1Corrupt
			}
			u, n := binary.Uvarint(resRaw[rpos:])
			if n <= 0 {
				return ErrXCR1Corrupt
			}
			rpos += n
			out[i] = sc.modalInts[px] + zigzagDecode64(u)
		}
		if rpos != len(resRaw) {
			return ErrXCR1Corrupt
		}
		return nil
	default:
		return ErrXCR1Corrupt
	}
}

func unpackIntDeltas(dst []int64, raw []byte, minV int64, wb int) {
	switch wb {
	case 1:
		for i := range dst {
			dst[i] = int64(uint64(minV) + uint64(raw[i]))
		}
	case 2:
		for i := range dst {
			dst[i] = int64(uint64(minV) + uint64(binary.LittleEndian.Uint16(raw[i*2:])))
		}
	case 4:
		for i := range dst {
			dst[i] = int64(uint64(minV) + uint64(binary.LittleEndian.Uint32(raw[i*4:])))
		}
	default:
		for i := range dst {
			dst[i] = int64(uint64(minV) + binary.LittleEndian.Uint64(raw[i*8:]))
		}
	}
}

// DecodeXCR1RowAt validates frame and returns a single cell (colIdx, rowIdx)
// without materializing unrelated columns. Slices returned alias sc's scratch
// buffers until the next call using sc.
func DecodeXCR1RowAt(frame []byte, colIdx, rowIdx int, sc *XCR1Scratch) (b []byte, v int64, isNull bool, err error) {
	if sc == nil {
		sc = &XCR1Scratch{}
	}
	rows, ncols, metas, err := ParseXCR1Header(frame, sc.metas)
	sc.metas = metas
	if err != nil {
		return nil, 0, false, err
	}
	if colIdx < 0 || colIdx >= ncols || rowIdx < 0 || rowIdx >= rows {
		return nil, 0, false, ErrXCR1Corrupt
	}
	m := metas[colIdx]
	if m.HasNulls {
		nb, nerr := decodeNullsInto(sc.ptNull, frame[m.NullsOff:m.NullsOff+m.NullsLen], (rows+7)>>3, &sc.rans)
		sc.ptNull = nb
		if nerr != nil {
			return nil, 0, false, nerr
		}
		if isNullAt(nb, rowIdx) {
			return nil, 0, true, nil
		}
	}
	// Resolve only the ancestor chain required for colIdx.
	var need [xcrMaxCols]bool
	cur := colIdx
	for {
		need[cur] = true
		p := metas[cur].Parent
		if p == xcrNoParent {
			break
		}
		cur = int(p)
	}
	// Fast direct O(1) point reads for raw fixed-length bytes and raw int64.
	if metas[colIdx].Mode == XCR1ModeRaw {
		pay := frame[m.PayloadOff : m.PayloadOff+m.PayloadLen]
		if m.Kind == XCR1Bytes && len(pay) >= 5 && pay[0] == xcrRawFixedLen {
			flen := int(binary.LittleEndian.Uint32(pay[1:5]))
			off := 5 + rowIdx*flen
			if uint64(rows)*uint64(flen) != uint64(len(pay)-5) || off+flen > len(pay) {
				return nil, 0, false, ErrXCR1Corrupt
			}
			return pay[off : off+flen : off+flen], 0, false, nil
		}
		if m.Kind == XCR1Int64 {
			if len(pay) != rows*8 {
				return nil, 0, false, ErrXCR1Corrupt
			}
			return nil, int64(binary.LittleEndian.Uint64(pay[rowIdx*8:])), false, nil
		}
	}

	sc.ptDec.prepare(rows, ncols)
	sc.ensureCols(ncols)
	for ci := 0; ci <= colIdx; ci++ {
		if !need[ci] {
			continue
		}
		cm := metas[ci]
		pay := frame[cm.PayloadOff : cm.PayloadOff+cm.PayloadLen]
		if cm.Kind == XCR1Bytes {
			err = sc.ptDec.decodeBytesCol(ci, rows, cm, pay, sc)
		} else {
			err = sc.ptDec.decodeInt64Col(ci, rows, cm, pay, sc)
		}
		if err != nil {
			return nil, 0, false, err
		}
	}
	if m.Kind == XCR1Bytes {
		return sc.ptDec.BytesData[colIdx][rowIdx], 0, false, nil
	}
	return nil, sc.ptDec.IntsData[colIdx][rowIdx], false, nil
}
