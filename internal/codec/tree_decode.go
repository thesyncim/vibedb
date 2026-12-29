package codec

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (f *TreeFrame) prepareScalarDecode(colIdx int, want TreeColKind, sc *TreeDecodeScratch) ([]byte, TreeStrategy, int, *TreeDecodeScratch, error) {
	if colIdx < 0 || colIdx >= len(f.cols) || f.cols[colIdx].kind != want {
		return nil, 0, 0, sc, ErrTreeCorrupt
	}
	if sc == nil {
		sc = &TreeDecodeScratch{}
	}
	m := f.cols[colIdx]
	return f.body[m.payloadOff : m.payloadOff+m.payloadLen], m.strategy, int(f.rowCount), sc, nil
}

// DecodeColumnInt64Into decodes an Int64 column into dst[:0], achieving
// 0 B/op, 0 allocs/op warm when dst and sc are reused.
func (f *TreeFrame) DecodeColumnInt64Into(dst []int64, colIdx int, sc *TreeDecodeScratch) ([]int64, error) {
	pay, strategy, n, sc, err := f.prepareScalarDecode(colIdx, TreeInt64, sc)
	if err != nil {
		return dst[:0], err
	}
	m := f.cols[colIdx]
	out := resizeScratch(dst, n)
	if strategy == StratRaw || strategy == StratRANS {
		raw, err := sc.decodeLE64(pay, strategy, n)
		if err != nil {
			return out[:0], err
		}
		readInt64sLE(out, raw)
		return out, nil
	}
	switch strategy {
	case StratFOR, StratFORRANS:
		if err := sc.decodeFORInto(out, pay, n); err != nil {
			return out[:0], err
		}
		return out, nil
	case StratDeltaFORRANS:
		if err := sc.decodeFORInto(out, pay, n); err != nil {
			return out[:0], err
		}
		for i := 1; i < n; i++ {
			out[i] += out[i-1]
		}
		return out, nil
	case StratDictRANS:
		if err := sc.decodeInt64DictRANSInto(out, pay, n); err != nil {
			return out[:0], err
		}
		return out, nil
	case StratDiffPred:
		px, err := f.decodeParentInt64(int(m.parent0), n, sc)
		if err != nil {
			return out[:0], err
		}
		if err := sc.decodeFORInto(out, pay, n); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] += px[i]
		}
		return out, nil
	case StratRatioPred:
		if len(pay) < 24 {
			return out[:0], ErrTreeCorrupt
		}
		num := int64(binary.LittleEndian.Uint64(pay[0:8]))
		den := int64(binary.LittleEndian.Uint64(pay[8:16]))
		rnd := int64(binary.LittleEndian.Uint64(pay[16:24]))
		if den == 0 {
			return out[:0], ErrTreeCorrupt
		}
		px, err := f.decodeParentInt64(int(m.parent0), n, sc)
		if err != nil {
			return out[:0], err
		}
		if err := sc.decodeFORInto(out, pay[24:], n); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] += (px[i]*num + rnd) / den
		}
		return out, nil
	case StratSumPred:
		pa, err := f.decodeParentInt64(int(m.parent0), n, sc)
		if err != nil {
			return out[:0], err
		}
		pb, err := f.DecodeColumnInt64Into(sc.p1Ints[:0], int(m.parent1), sc)
		if err != nil {
			return out[:0], err
		}
		sc.p1Ints = pb
		if err := sc.decodeFORInto(out, pay, n); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] += pa[i] + pb[i]
		}
		return out, nil
	}
	return out[:0], ErrTreeCorrupt
}

func (sc *TreeDecodeScratch) decodeLE64(pay []byte, st TreeStrategy, n int) ([]byte, error) {
	raw := pay
	if st == StratRANS {
		var err error
		if raw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], pay, n*8, &sc.rans); err != nil {
			return nil, ErrTreeCorrupt
		}
		sc.tmp = raw
	}
	if len(raw) != n*8 {
		return nil, ErrTreeCorrupt
	}
	return raw, nil
}

func (f *TreeFrame) decodeParentInt64(parentIdx, n int, sc *TreeDecodeScratch) ([]int64, error) {
	ps := f.cols[parentIdx].strategy
	if (ps >= StratDiffPred && ps <= StratSumPred) || sc.parentDepth > 0 {
		slot := sc.parentDepth
		sc.parentDepth++
		need := (slot + 1) * n
		if cap(sc.parentPoolFlat) < need {
			grown := make([]int64, need)
			copy(grown, sc.parentPoolFlat)
			sc.parentPoolFlat = grown
		} else if len(sc.parentPoolFlat) < need {
			sc.parentPoolFlat = sc.parentPoolFlat[:need]
		}
		buf := sc.parentPoolFlat[slot*n : need]
		res, err := f.DecodeColumnInt64Into(buf[:0], parentIdx, sc)
		sc.parentDepth--
		return res, err
	}
	px, err := f.DecodeColumnInt64Into(sc.p0Ints[:0], parentIdx, sc)
	if err != nil {
		return nil, err
	}
	sc.p0Ints = px
	return px, nil
}

func (sc *TreeDecodeScratch) decodeFORInto(out []int64, pay []byte, n int) error {
	if len(pay) < 9 {
		return ErrTreeCorrupt
	}
	mn := binary.LittleEndian.Uint64(pay[0:8])
	wb := pay[8]
	rest := pay[9:]
	if wb == 0 {
		for i := range n {
			out[i] = int64(mn)
		}
		return nil
	}
	if wb&0x80 != 0 {
		bw := wb & 0x7f
		if bw > 64 || uint64(len(rest)) < packedByteLen(uint64(n), bw) {
			return ErrTreeCorrupt
		}
		for i := range n {
			out[i] = int64(mn + readPackedU64(rest, uint64(i), bw))
		}
		return nil
	}
	if wb > 8 {
		return ErrTreeCorrupt
	}
	raw := rest
	if len(raw) != n*int(wb) {
		var err error
		raw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], rest, n*int(wb), &sc.rans)
		if err != nil || len(raw) != n*int(wb) {
			return ErrTreeCorrupt
		}
		sc.tmp = raw
	}
	for i := range n {
		out[i] = int64(mn + readUintLEAt(raw, i, int(wb)))
	}
	return nil
}

func (sc *TreeDecodeScratch) decodeInt64DictRANSInto(out []int64, pay []byte, n int) error {
	if len(pay) < 2 {
		return ErrTreeCorrupt
	}
	dc := int(binary.LittleEndian.Uint16(pay[0:2]))
	hdrLen := 2 + dc*8
	if len(pay) < hdrLen || dc == 0 {
		return ErrTreeCorrupt
	}
	cw := 1
	if dc > 256 {
		cw = 2
	}
	cb, _, err := storeio.DecodeRANSInto(sc.tmp[:0], pay[hdrLen:], n*cw, &sc.rans)
	if err != nil || len(cb) != n*cw {
		return ErrTreeCorrupt
	}
	sc.tmp = cb
	for i := range n {
		c := int(cb[i])
		if cw == 2 {
			c = int(binary.LittleEndian.Uint16(cb[i*2:]))
		}
		if c >= dc {
			return ErrTreeCorrupt
		}
		out[i] = int64(binary.LittleEndian.Uint64(pay[2+c*8:]))
	}
	return nil
}

// DecodeColumnFloat64Into decodes a Float64 column bit-exact into dst[:0].
func (f *TreeFrame) DecodeColumnFloat64Into(dst []float64, colIdx int, sc *TreeDecodeScratch) ([]float64, error) {
	pay, strategy, n, sc, err := f.prepareScalarDecode(colIdx, TreeFloat64, sc)
	if err != nil {
		return dst[:0], err
	}
	out := resizeScratch(dst, n)
	if strategy == StratRaw || strategy == StratRANS {
		raw, err := sc.decodeLE64(pay, strategy, n)
		if err != nil {
			return out[:0], err
		}
		readFloat64sLE(out, raw)
		return out, nil
	}
	switch strategy {
	case StratDictRANS:
		sc.p0Ints = resizeScratch(sc.p0Ints, n)
		if err := sc.decodeInt64DictRANSInto(sc.p0Ints, pay, n); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] = math.Float64frombits(uint64(sc.p0Ints[i]))
		}
		return out, nil
	case StratScaledInt:
		if len(pay) < 8 {
			return out[:0], ErrTreeCorrupt
		}
		scale := math.Float64frombits(binary.LittleEndian.Uint64(pay[0:8]))
		sc.p0Ints = resizeScratch(sc.p0Ints, n)
		if err := sc.decodeFORInto(sc.p0Ints, pay[8:], n); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] = float64(sc.p0Ints[i]) / scale
		}
		return out, nil
	case StratAFM1:
		var af ALPFrame
		if err := af.open(pay); err != nil || af.Count() != n {
			return out[:0], ErrTreeCorrupt
		}
		return af.DecodeALPBatchInto(out, &sc.alp)
	}
	return out[:0], ErrTreeCorrupt
}

// DecodeColumnBytesInto decodes a Bytes column into dst[:0] backed by arena[:0].
func (f *TreeFrame) DecodeColumnBytesInto(dst [][]byte, arena []byte, colIdx int, sc *TreeDecodeScratch) ([][]byte, []byte, error) {
	if colIdx < 0 || colIdx >= len(f.cols) || f.cols[colIdx].kind != TreeBytes {
		return dst[:0], arena[:0], ErrTreeCorrupt
	}
	if sc == nil {
		sc = &TreeDecodeScratch{}
	}
	out, ar, err := f.decodeBytesStrategy(dst, nil, nil, arena, colIdx, sc, false)
	if err != nil {
		return out[:0], ar, err
	}
	return out, ar, nil
}

// DecodeColumnBytesFlatInto decodes a Bytes column into a flat pointer-free
// arena with parallel uint32 offset and length arrays.
func (f *TreeFrame) DecodeColumnBytesFlatInto(dst []byte, offs, lens []uint32, colIdx int, sc *TreeDecodeScratch) ([]byte, []uint32, []uint32, error) {
	if colIdx < 0 || colIdx >= len(f.cols) || f.cols[colIdx].kind != TreeBytes {
		return dst[:0], offs[:0], lens[:0], ErrTreeCorrupt
	}
	if sc == nil {
		sc = &TreeDecodeScratch{}
	}
	return f.decodeColumnBytesFlatInto(dst, offs, lens, colIdx, sc)
}

func (f *TreeFrame) decodeColumnBytesFlatInto(ar []byte, offs, lens []uint32, colIdx int, sc *TreeDecodeScratch) ([]byte, []uint32, []uint32, error) {
	n := int(f.rowCount)
	offs = resizeScratch(offs, n)
	lens = resizeScratch(lens, n)
	_, ar, err := f.decodeBytesStrategy(nil, offs, lens, ar, colIdx, sc, true)
	if err != nil {
		return ar, offs[:0], lens[:0], err
	}
	return ar, offs, lens, nil
}

func (f *TreeFrame) decodeBytesStrategy(out [][]byte, offs, lens []uint32, arena []byte, colIdx int, sc *TreeDecodeScratch, flat bool) ([][]byte, []byte, error) {
	m := f.cols[colIdx]
	pay := f.body[m.payloadOff : m.payloadOff+m.payloadLen]
	n := int(f.rowCount)
	if !flat {
		out = resizeScratch(out, n)
	}
	ar := arena[:0]
	setSlot := func(i, s, e int) {
		if flat {
			offs[i], lens[i] = uint32(s), uint32(e-s)
		} else {
			out[i] = ar[s:e]
		}
	}

	emitRaw := func(raw []byte) ([][]byte, []byte, error) {
		offsBytes := (n + 1) * 4
		if len(raw) < offsBytes {
			return out, ar, ErrTreeCorrupt
		}
		data := raw[offsBytes:]
		base := len(ar)
		ar = append(ar, data...)
		for i := range n {
			lo := binary.LittleEndian.Uint32(raw[i*4:])
			hi := binary.LittleEndian.Uint32(raw[(i+1)*4:])
			if hi < lo || int(hi) > len(data) {
				return out, ar, ErrTreeCorrupt
			}
			setSlot(i, base+int(lo), base+int(hi))
		}
		return out, ar, nil
	}

	switch m.strategy {
	case StratRaw:
		return emitRaw(pay)
	case StratRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.tmp[:0], pay, 1<<28, &sc.rans)
		if err != nil {
			return out, ar, ErrTreeCorrupt
		}
		sc.tmp = raw
		return emitRaw(raw)
	case StratHexPack:
		if err := sc.hexFrame.Open(pay); err != nil || sc.hexFrame.RowCount() != n {
			return out, ar, ErrTreeCorrupt
		}
		rb := sc.hexTmp[:0]
		for i := range n {
			var err error
			rb, err = sc.hexFrame.DecodeAtInto(rb[:0], i)
			if err != nil {
				return out, ar, err
			}
			s := len(ar)
			ar = append(ar, rb...)
			setSlot(i, s, len(ar))
		}
		sc.hexTmp = rb
		return out, ar, nil
	case StratDotQuad:
		if err := sc.decodeOctets(pay, n); err != nil {
			return out, ar, err
		}
		for i := range n {
			s := len(ar)
			for k := range 4 {
				if k > 0 {
					ar = append(ar, '.')
				}
				v := sc.oct[k][i]
				if v < 0 || v > 255 {
					return out, ar, ErrTreeCorrupt
				}
				if v >= 100 {
					ar = append(ar, byte('0'+v/100), byte('0'+(v/10)%10), byte('0'+v%10))
				} else if v >= 10 {
					ar = append(ar, byte('0'+v/10), byte('0'+v%10))
				} else {
					ar = append(ar, byte('0'+v))
				}
			}
			setSlot(i, s, len(ar))
		}
		return out, ar, nil
	case StratShredRANS:
		if err := sc.openShred(pay, n); err != nil {
			return out, ar, err
		}
		rb := sc.rowBuf
		for i := range n {
			var err error
			rb, err = sc.shred.DecodeAtInto(rb[:0], i)
			if err != nil {
				sc.rowBuf = rb
				return out, ar, err
			}
			s := len(ar)
			ar = append(ar, rb...)
			setSlot(i, s, len(ar))
		}
		sc.rowBuf = rb
		return out, ar, nil
	case StratDictRANS:
		dRaw, cRaw, dc, cw, err := sc.decodeByteDictionary(pay, n)
		if err != nil {
			return out, ar, err
		}
		data := dRaw[(dc+1)*4:]
		base := len(ar)
		ar = append(ar, data...)
		for i := range n {
			c := int(cRaw[i])
			if cw == 2 {
				c = int(binary.LittleEndian.Uint16(cRaw[i*2:]))
			}
			if c >= dc {
				return out, ar, ErrTreeCorrupt
			}
			lo := binary.LittleEndian.Uint32(dRaw[c*4:])
			hi := binary.LittleEndian.Uint32(dRaw[(c+1)*4:])
			if hi < lo || int(hi) > len(data) {
				return out, ar, ErrTreeCorrupt
			}
			setSlot(i, base+int(lo), base+int(hi))
		}
		return out, ar, nil
	case StratCondRANS:
		if flat {
			var outSlices [][]byte
			var err error
			outSlices, ar, err = f.DecodeColumnBytesInto(nil, ar, colIdx, sc)
			if err != nil {
				return out, ar, err
			}
			ar = ar[:0]
			for i, s := range outSlices {
				offs[i], lens[i] = uint32(len(ar)), uint32(len(s))
				ar = append(ar, s...)
			}
			return out, ar, nil
		}
		raw, _, err := storeio.DecodeRANSInto(sc.condRaw[:0], pay, 1<<28, &sc.rans)
		if err != nil || len(raw) < 8 {
			return out, ar, ErrTreeCorrupt
		}
		sc.condRaw = raw
		dLen := int(binary.LittleEndian.Uint32(raw[0:4]))
		mLen := int(binary.LittleEndian.Uint32(raw[4:8]))
		if 8+dLen+mLen > len(raw) {
			return out, ar, ErrTreeCorrupt
		}
		if err := sc.condModel.Open(raw[8+dLen : 8+dLen+mLen]); err != nil || len(sc.condModel.Edges) < 2 {
			return out, ar, ErrTreeCorrupt
		}
		if err := sc.condCol.Open(raw[8+dLen+mLen:], &sc.condModel.Edges[1]); err != nil || int(sc.condCol.Rows) != n {
			return out, ar, ErrTreeCorrupt
		}
		dRaw := raw[8 : 8+dLen]
		dc := int(sc.condCol.CardY)
		offsBytes := (dc + 1) * 4
		if len(dRaw) < offsBytes {
			return out, ar, ErrTreeCorrupt
		}
		dData := dRaw[offsBytes:]
		base := len(ar)
		ar = append(ar, dData...)
		pAr, pOffs, pLens, err := f.decodeColumnBytesFlatInto(sc.pArena[:0], sc.pOffs[:0], sc.pLens[:0], int(m.parent0), sc)
		if err != nil {
			return out, ar, err
		}
		sc.pArena, sc.pOffs, sc.pLens = pAr, pOffs, pLens
		sc.condKeyIdx.Reset()
		pCodes := resizeScratch(sc.codes, n)
		var nextCode uint32
		for i := range n {
			ps := pAr[pOffs[i] : pOffs[i]+pLens[i]]
			code, ok := sc.condKeyIdx.Get(ps)
			if !ok {
				code = nextCode
				nextCode++
				sc.condKeyIdx.Put(ps, code)
			}
			pCodes[i] = code
		}
		sc.codes = pCodes
		for i := range n {
			c := sc.condCol.DecodeCodeAt(uint32(i), pCodes[i], 0)
			if int(c) >= dc {
				return out, ar, ErrTreeCorrupt
			}
			lo := binary.LittleEndian.Uint32(dRaw[int(c)*4:])
			hi := binary.LittleEndian.Uint32(dRaw[(int(c)+1)*4:])
			if hi < lo || int(hi) > len(dData) {
				return out, ar, ErrTreeCorrupt
			}
			out[i] = ar[base+int(lo) : base+int(hi)]
		}
		return out, ar, nil
	}
	return out, ar, ErrTreeCorrupt
}

// Both byte-slice and flat outputs read the same dictionary and code
// streams. Validate their lengths before converting offsets to int.
func (sc *TreeDecodeScratch) decodeByteDictionary(pay []byte, rows int) (dict, codes []byte, count, width int, err error) {
	if len(pay) < 9 {
		return nil, nil, 0, 0, ErrTreeCorrupt
	}
	width, card, size := int(pay[0]), binary.LittleEndian.Uint32(pay[1:5]), binary.LittleEndian.Uint32(pay[5:9])
	if (width != 1 && width != 2) || uint64(size) > uint64(len(pay)-9) {
		return nil, nil, 0, 0, ErrTreeCorrupt
	}
	dict, codes = pay[9:9+int(size)], pay[9+int(size):]
	if dict, err = sc.maybeDecodeRANS(&sc.dictRaw, dict, 1<<28); err != nil || (uint64(card)+1)*4 > uint64(len(dict)) {
		return nil, nil, 0, 0, ErrTreeCorrupt
	}
	if codes, err = sc.maybeDecodeRANS(&sc.tmp, codes, rows*width); err != nil || len(codes) != rows*width {
		return nil, nil, 0, 0, ErrTreeCorrupt
	}
	return dict, codes, int(card), width, nil
}

func (sc *TreeDecodeScratch) maybeDecodeRANS(dst *[]byte, src []byte, limit int) ([]byte, error) {
	if len(src) < 4 || string(src[:4]) != "VRA1" {
		return src, nil
	}
	out, _, err := storeio.DecodeRANSInto((*dst)[:0], src, limit, &sc.rans)
	if err != nil {
		return nil, ErrTreeCorrupt
	}
	*dst = out
	return out, nil
}

func (sc *TreeDecodeScratch) openShred(pay []byte, n int) error {
	raw, err := sc.maybeDecodeRANS(&sc.tmp, pay, 1<<28)
	if err != nil || sc.shred.Open(raw) != nil || sc.shred.RowCount() != n {
		return ErrTreeCorrupt
	}
	return nil
}

func (sc *TreeDecodeScratch) decodeOctets(pay []byte, n int) error {
	p := 0
	for k := range 4 {
		if p+4 > len(pay) {
			return ErrTreeCorrupt
		}
		el := binary.LittleEndian.Uint32(pay[p:])
		p += 4
		if uint64(el) > uint64(len(pay)-p) {
			return ErrTreeCorrupt
		}
		buf := resizeScratch(sc.oct[k], n)
		if err := sc.decodeFORInto(buf, pay[p:p+int(el)], n); err != nil {
			return err
		}
		sc.oct[k], p = buf, p+int(el)
	}
	if p != len(pay) {
		return ErrTreeCorrupt
	}
	return nil
}
