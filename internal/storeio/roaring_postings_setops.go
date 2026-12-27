package storeio

import (
	"encoding/binary"
	"math/bits"
)

// CountAnd returns the exact cardinality of (a ∩ b) with zero output buffer
// and zero heap allocations (ideal for SELECT COUNT(*) WHERE a=X AND b=Y).
func CountAnd(a, b *RoaringView) uint64 {
	if a == nil || b == nil || a.chunkCount == 0 || b.chunkCount == 0 {
		return 0
	}
	var total uint64
	var efA, efB [vrpMaxArr]uint16
	var rawA, rawB [vrpMaxArr * 2]byte
	ia, ib := 0, 0
	na, nb := int(a.chunkCount), int(b.chunkCount)
	for ia < na && ib < nb {
		ka := binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:])
		kb := binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:])
		if ka < kb {
			ia++
			continue
		}
		if kb < ka {
			ib++
			continue
		}
		_, kindA, cardA, nA, dataA := a.chunkMeta(ia)
		_, kindB, cardB, nB, dataB := b.chunkMeta(ib)
		if kindA == RoaringEliasFano && kindB == RoaringEliasFano {
			total += uint64(efAndCount(dataA, int(cardA), dataB, int(cardB)))
			ia++
			ib++
			continue
		}
		iNA, iNB := int(nA), int(nB)
		if kindA == RoaringEliasFano {
			vals := efDecodeInto(efA[:], dataA, int(cardA))
			dataA = efToBytes(rawA[:0], vals)
			kindA = RoaringArray
			iNA = len(vals)
		}
		if kindB == RoaringEliasFano {
			vals := efDecodeInto(efB[:], dataB, int(cardB))
			dataB = efToBytes(rawB[:0], vals)
			kindB = RoaringArray
			iNB = len(vals)
		}
		total += uint64(containerAndCount(kindA, iNA, dataA, kindB, iNB, dataB))
		ia++
		ib++
	}
	return total
}

func containerAndCount(kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA > kB {
		kA, kB = kB, kA
		nA, nB = nB, nA
		dA, dB = dB, dA
	}
	switch {
	case kA == RoaringArray && kB == RoaringArray:
		return rpArrayAndCountU16(dA, nA, dB, nB)
	case kA == RoaringArray && kB == RoaringBitmap:
		cnt := 0
		for i := range nA {
			x := binary.LittleEndian.Uint16(dA[i*2:])
			cnt += int((dB[x>>3] >> (x & 7)) & 1)
		}
		return cnt
	case kA == RoaringArray && kB == RoaringRun:
		return arrayRunAndCount(dA, nA, dB, nB)
	case kA == RoaringBitmap && kB == RoaringBitmap:
		return rpBitmapAndCount(dA, dB)
	case kA == RoaringBitmap && kB == RoaringRun:
		return bitmapRunAndCount(dA, dB, nB)
	case kA == RoaringRun && kB == RoaringRun:
		return runRunAndCount(dA, nA, dB, nB)
	default:
		return 0
	}
}

func arrayRunAndCount(arr []byte, nA int, runs []byte, nR int) int {
	cnt, ir := 0, 0
	for ia := range nA {
		x := binary.LittleEndian.Uint16(arr[ia*2:])
		for ir < nR {
			rs := binary.LittleEndian.Uint16(runs[ir*4:])
			re := rs + binary.LittleEndian.Uint16(runs[ir*4+2:])
			if re < x {
				ir++
				continue
			}
			if rs <= x {
				cnt++
			}
			break
		}
		if ir >= nR {
			break
		}
	}
	return cnt
}

func bitmapRunAndCount(bmp []byte, runs []byte, nR int) int {
	cnt := 0
	for i := range nR {
		rs := uint32(binary.LittleEndian.Uint16(runs[i*4:]))
		re := rs + uint32(binary.LittleEndian.Uint16(runs[i*4+2:]))
		cnt += bitmapRangePopCount(bmp, rs, re)
	}
	return cnt
}

func bitmapRangePopCount(bmp []byte, s, e uint32) int {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		return bits.OnesCount64(binary.LittleEndian.Uint64(bmp[w0*8:]) & m0 & m1)
	}
	cnt := bits.OnesCount64(binary.LittleEndian.Uint64(bmp[w0*8:]) & m0)
	for wi := w0 + 1; wi < w1; wi++ {
		cnt += bits.OnesCount64(binary.LittleEndian.Uint64(bmp[wi*8:]))
	}
	cnt += bits.OnesCount64(binary.LittleEndian.Uint64(bmp[w1*8:]) & m1)
	return cnt
}

func runRunAndCount(a []byte, nA int, b []byte, nB int) int {
	cnt, ia, ib := 0, 0, 0
	for ia < nA && ib < nB {
		sa := uint32(binary.LittleEndian.Uint16(a[ia*4:]))
		ea := sa + uint32(binary.LittleEndian.Uint16(a[ia*4+2:]))
		sb := uint32(binary.LittleEndian.Uint16(b[ib*4:]))
		eb := sb + uint32(binary.LittleEndian.Uint16(b[ib*4+2:]))
		if sa <= eb && sb <= ea {
			lo := max(sa, sb)
			hi := min(ea, eb)
			cnt += int(hi - lo + 1)
		}
		if ea < eb {
			ia++
		} else {
			ib++
		}
	}
	return cnt
}

// AndInto writes the CRC32C-checked VRP1 encoding of (a ∩ b) into dst.
func AndInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	if sc == nil {
		sc = &RoaringScratch{}
	}
	sc.ensureBuilder()
	sc.dirBuf = sc.dirBuf[:0]
	sc.payloadBuf = sc.payloadBuf[:0]
	if a == nil || b == nil || a.chunkCount == 0 || b.chunkCount == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	var rawA, rawB [vrpMaxArr * 2]byte
	var chunks uint32
	var total uint64
	ia, ib := 0, 0
	na, nb := int(a.chunkCount), int(b.chunkCount)
	for ia < na && ib < nb {
		ka := binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:])
		kb := binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:])
		if ka < kb {
			ia++
			continue
		}
		if kb < ka {
			ib++
			continue
		}
		_, kA, cA, nA, dA := a.chunkMeta(ia)
		_, kB, cB, nB, dB := b.chunkMeta(ib)
		if kA == RoaringEliasFano && kB == RoaringEliasFano {
			valsA := efDecodeInto(sc.arrBuf[:], dA, int(cA))
			valsB := efDecodeInto(sc.arrBufB[:], dB, int(cB))
			out := intersectU16SlicesInto(sc.arrOut[:0], valsA, valsB)
			sc.arrOut = out
			if len(out) > 0 {
				sc.emitOptimalFromArray(ka, out)
				chunks++
				total += uint64(len(out))
			}
			ia++
			ib++
			continue
		}
		iNA, iNB := int(nA), int(nB)
		if kA == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBuf[:], dA, int(cA))
			dA = efToBytes(rawA[:0], vals)
			kA = RoaringArray
			iNA = len(vals)
		}
		if kB == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBufB[:], dB, int(cB))
			dB = efToBytes(rawB[:0], vals)
			kB = RoaringArray
			iNB = len(vals)
		}
		card := sc.emitContainerAnd(ka, kA, iNA, dA, kB, iNB, dB)
		if card > 0 {
			chunks++
			total += uint64(card)
		}
		ia++
		ib++
	}
	return finalizeVRP1(dst, chunks, total, sc.dirBuf, sc.payloadBuf), nil
}

// OrInto writes the CRC32C-checked VRP1 encoding of (a ∪ b) into dst.
func OrInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	if sc == nil {
		sc = &RoaringScratch{}
	}
	sc.ensureBuilder()
	sc.dirBuf = sc.dirBuf[:0]
	sc.payloadBuf = sc.payloadBuf[:0]
	var rawA, rawB [vrpMaxArr * 2]byte
	var chunks uint32
	var total uint64
	ia, ib := 0, 0
	na, nb := 0, 0
	if a != nil {
		na = int(a.chunkCount)
	}
	if b != nil {
		nb = int(b.chunkCount)
	}
	for ia < na || ib < nb {
		if ib >= nb || (ia < na && binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:]) < binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:])) {
			k, kind, card, elem, data := a.chunkMeta(ia)
			sc.copyContainer(k, kind, card, elem, data)
			chunks++
			total += uint64(card)
			ia++
			continue
		}
		if ia >= na || binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:]) < binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:]) {
			k, kind, card, elem, data := b.chunkMeta(ib)
			sc.copyContainer(k, kind, card, elem, data)
			chunks++
			total += uint64(card)
			ib++
			continue
		}
		ka, kA, cA, nA, dA := a.chunkMeta(ia)
		_, kB, cB, nB, dB := b.chunkMeta(ib)
		iNA, iNB := int(nA), int(nB)
		if kA == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBuf[:], dA, int(cA))
			dA = efToBytes(rawA[:0], vals)
			kA = RoaringArray
			iNA = len(vals)
		}
		if kB == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBufB[:], dB, int(cB))
			dB = efToBytes(rawB[:0], vals)
			kB = RoaringArray
			iNB = len(vals)
		}
		card := sc.emitContainerOr(ka, kA, iNA, dA, kB, iNB, dB)
		if card > 0 {
			chunks++
			total += uint64(card)
		}
		ia++
		ib++
	}
	return finalizeVRP1(dst, chunks, total, sc.dirBuf, sc.payloadBuf), nil
}

// AndNotInto writes the CRC32C-checked VRP1 encoding of (a \ b) into dst.
func AndNotInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	if sc == nil {
		sc = &RoaringScratch{}
	}
	sc.ensureBuilder()
	sc.dirBuf = sc.dirBuf[:0]
	sc.payloadBuf = sc.payloadBuf[:0]
	if a == nil || a.chunkCount == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	var rawA, rawB [vrpMaxArr * 2]byte
	var chunks uint32
	var total uint64
	ia, ib := 0, 0
	na, nb := int(a.chunkCount), 0
	if b != nil {
		nb = int(b.chunkCount)
	}
	for ia < na {
		ka, kA, cA, nA, dA := a.chunkMeta(ia)
		for ib < nb && binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:]) < ka {
			ib++
		}
		if ib >= nb || binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:]) > ka {
			sc.copyContainer(ka, kA, cA, nA, dA)
			chunks++
			total += uint64(cA)
			ia++
			continue
		}
		_, kB, cB, nB, dB := b.chunkMeta(ib)
		iNA, iNB := int(nA), int(nB)
		if kA == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBuf[:], dA, int(cA))
			dA = efToBytes(rawA[:0], vals)
			kA = RoaringArray
			iNA = len(vals)
		}
		if kB == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBufB[:], dB, int(cB))
			dB = efToBytes(rawB[:0], vals)
			kB = RoaringArray
			iNB = len(vals)
		}
		card := sc.emitContainerAndNot(ka, kA, iNA, dA, kB, iNB, dB)
		if card > 0 {
			chunks++
			total += uint64(card)
		}
		ia++
		ib++
	}
	return finalizeVRP1(dst, chunks, total, sc.dirBuf, sc.payloadBuf), nil
}

func (sc *RoaringScratch) copyContainer(key uint16, kind RoaringKind, card uint32, elemCount uint16, data []byte) {
	off := uint32(len(sc.payloadBuf))
	sc.payloadBuf = append(sc.payloadBuf, data...)
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, kind, uint16(card-1), elemCount, off)
}

func (sc *RoaringScratch) emitContainerAnd(key uint16, kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA > kB {
		kA, kB = kB, kA
		nA, nB = nB, nA
		dA, dB = dB, dA
	}
	switch {
	case kA == RoaringArray && kB == RoaringArray:
		out := rpArrayAndU16Into(sc.arrOut[:0], dA, nA, dB, nB)
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	case kA == RoaringArray && kB == RoaringBitmap:
		out := sc.arrOut[:0]
		for i := range nA {
			x := binary.LittleEndian.Uint16(dA[i*2:])
			if (dB[x>>3]>>(x&7))&1 != 0 {
				out = append(out, x)
			}
		}
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	case kA == RoaringArray && kB == RoaringRun:
		out := sc.arrOut[:0]
		ir := 0
		for i := range nA {
			x := binary.LittleEndian.Uint16(dA[i*2:])
			for ir < nB {
				rs := binary.LittleEndian.Uint16(dB[ir*4:])
				re := rs + binary.LittleEndian.Uint16(dB[ir*4+2:])
				if re < x {
					ir++
					continue
				}
				if rs <= x {
					out = append(out, x)
				}
				break
			}
			if ir >= nB {
				break
			}
		}
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	case kA == RoaringBitmap && kB == RoaringBitmap:
		card := rpBitmapAndInto(sc.bmpOut[:], dA, dB)
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	case kA == RoaringBitmap && kB == RoaringRun:
		clear(sc.bmpOut[:])
		card := 0
		for i := range nB {
			rs := uint32(binary.LittleEndian.Uint16(dB[i*4:]))
			re := rs + uint32(binary.LittleEndian.Uint16(dB[i*4+2:]))
			card += copyBitmapRange(sc.bmpOut[:], dA, rs, re)
		}
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	case kA == RoaringRun && kB == RoaringRun:
		runs := sc.runsOut[:0]
		card := 0
		ia, ib := 0, 0
		for ia < nA && ib < nB {
			sa := uint32(binary.LittleEndian.Uint16(dA[ia*4:]))
			ea := sa + uint32(binary.LittleEndian.Uint16(dA[ia*4+2:]))
			sb := uint32(binary.LittleEndian.Uint16(dB[ib*4:]))
			eb := sb + uint32(binary.LittleEndian.Uint16(dB[ib*4+2:]))
			if sa <= eb && sb <= ea {
				lo := max(sa, sb)
				hi := min(ea, eb)
				runs = append(runs, lo|((hi-lo)<<16))
				card += int(hi - lo + 1)
			}
			if ea < eb {
				ia++
			} else {
				ib++
			}
		}
		sc.runsOut = runs
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromRuns(key, runs, card)
		return card
	}
	return 0
}

func (sc *RoaringScratch) emitContainerOr(key uint16, kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA == RoaringBitmap && kB == RoaringBitmap {
		card := rpBitmapOrInto(sc.bmpOut[:], dA, dB)
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	}
	if kA == RoaringRun && kB == RoaringRun {
		runs := sc.runsOut[:0]
		card := 0
		ia, ib := 0, 0
		var curS, curE uint32
		hasCur := false
		push := func(s, e uint32) {
			if !hasCur {
				curS, curE, hasCur = s, e, true
				return
			}
			if s <= curE+1 {
				if e > curE {
					curE = e
				}
				return
			}
			runs = append(runs, curS|((curE-curS)<<16))
			card += int(curE - curS + 1)
			curS, curE = s, e
		}
		for ia < nA || ib < nB {
			var s, e uint32
			if ib >= nB || (ia < nA && binary.LittleEndian.Uint16(dA[ia*4:]) <= binary.LittleEndian.Uint16(dB[ib*4:])) {
				s = uint32(binary.LittleEndian.Uint16(dA[ia*4:]))
				e = s + uint32(binary.LittleEndian.Uint16(dA[ia*4+2:]))
				ia++
			} else {
				s = uint32(binary.LittleEndian.Uint16(dB[ib*4:]))
				e = s + uint32(binary.LittleEndian.Uint16(dB[ib*4+2:]))
				ib++
			}
			push(s, e)
		}
		if hasCur {
			runs = append(runs, curS|((curE-curS)<<16))
			card += int(curE - curS + 1)
		}
		sc.runsOut = runs
		sc.emitOptimalFromRuns(key, runs, card)
		return card
	}
	clear(sc.bmpOut[:])
	orIntoBitmap(sc.bmpOut[:], kA, nA, dA)
	orIntoBitmap(sc.bmpOut[:], kB, nB, dB)
	card := rpBitmapPopCount(sc.bmpOut[:])
	sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
	return card
}

func (sc *RoaringScratch) emitContainerAndNot(key uint16, kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA == RoaringBitmap && kB == RoaringBitmap {
		card := rpBitmapAndNotInto(sc.bmpOut[:], dA, dB)
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	}
	if kA == RoaringArray && kB == RoaringArray {
		out := sc.arrOut[:0]
		ia, ib := 0, 0
		for ia < nA {
			va := binary.LittleEndian.Uint16(dA[ia*2:])
			for ib < nB && binary.LittleEndian.Uint16(dB[ib*2:]) < va {
				ib++
			}
			if ib >= nB || binary.LittleEndian.Uint16(dB[ib*2:]) != va {
				out = append(out, va)
			}
			ia++
		}
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	}
	clear(sc.bmpOut[:])
	orIntoBitmap(sc.bmpOut[:], kA, nA, dA)
	andNotFromBitmap(sc.bmpOut[:], kB, nB, dB)
	card := rpBitmapPopCount(sc.bmpOut[:])
	if card == 0 {
		return 0
	}
	sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
	return card
}

func orIntoBitmap(dst []byte, k RoaringKind, n int, d []byte) {
	switch k {
	case RoaringBitmap:
		rpBitmapOrInto(dst, dst, d)
	case RoaringArray:
		for i := range n {
			x := binary.LittleEndian.Uint16(d[i*2:])
			dst[x>>3] |= 1 << (x & 7)
		}
	case RoaringRun:
		for i := range n {
			rs := uint32(binary.LittleEndian.Uint16(d[i*4:]))
			re := rs + uint32(binary.LittleEndian.Uint16(d[i*4+2:]))
			setBitmapRange(dst, rs, re)
		}
	}
}

func andNotFromBitmap(dst []byte, k RoaringKind, n int, d []byte) {
	switch k {
	case RoaringBitmap:
		rpBitmapAndNotInto(dst, dst, d)
	case RoaringArray:
		for i := range n {
			x := binary.LittleEndian.Uint16(d[i*2:])
			dst[x>>3] &^= 1 << (x & 7)
		}
	case RoaringRun:
		for i := range n {
			rs := uint32(binary.LittleEndian.Uint16(d[i*4:]))
			re := rs + uint32(binary.LittleEndian.Uint16(d[i*4+2:]))
			clearBitmapRange(dst, rs, re)
		}
	}
}

func setBitmapRange(dst []byte, s, e uint32) {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		v := binary.LittleEndian.Uint64(dst[w0*8:]) | (m0 & m1)
		binary.LittleEndian.PutUint64(dst[w0*8:], v)
		return
	}
	binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])|m0)
	for wi := w0 + 1; wi < w1; wi++ {
		binary.LittleEndian.PutUint64(dst[wi*8:], ^uint64(0))
	}
	binary.LittleEndian.PutUint64(dst[w1*8:], binary.LittleEndian.Uint64(dst[w1*8:])|m1)
}

func clearBitmapRange(dst []byte, s, e uint32) {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		v := binary.LittleEndian.Uint64(dst[w0*8:]) &^ (m0 & m1)
		binary.LittleEndian.PutUint64(dst[w0*8:], v)
		return
	}
	binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])&^m0)
	for wi := w0 + 1; wi < w1; wi++ {
		binary.LittleEndian.PutUint64(dst[wi*8:], 0)
	}
	binary.LittleEndian.PutUint64(dst[w1*8:], binary.LittleEndian.Uint64(dst[w1*8:])&^m1)
}

func copyBitmapRange(dst, src []byte, s, e uint32) int {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		v := binary.LittleEndian.Uint64(src[w0*8:]) & m0 & m1
		binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])|v)
		return bits.OnesCount64(v)
	}
	cnt := 0
	v := binary.LittleEndian.Uint64(src[w0*8:]) & m0
	binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])|v)
	cnt += bits.OnesCount64(v)
	for wi := w0 + 1; wi < w1; wi++ {
		w := binary.LittleEndian.Uint64(src[wi*8:])
		binary.LittleEndian.PutUint64(dst[wi*8:], w)
		cnt += bits.OnesCount64(w)
	}
	v = binary.LittleEndian.Uint64(src[w1*8:]) & m1
	binary.LittleEndian.PutUint64(dst[w1*8:], binary.LittleEndian.Uint64(dst[w1*8:])|v)
	cnt += bits.OnesCount64(v)
	return cnt
}

func (sc *RoaringScratch) emitOptimalFromArray(key uint16, vals []uint16) {
	card := len(vals)
	_, _, _, efBytes := efByteSizes(card, efLowBits(card))
	off := uint32(len(sc.payloadBuf))
	if efBytes < card*2 {
		sc.payloadBuf = efEncodeInto(sc.payloadBuf, vals)
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringEliasFano, uint16(card-1), 0, off)
		return
	}
	for _, v := range vals {
		sc.payloadBuf = binary.LittleEndian.AppendUint16(sc.payloadBuf, v)
	}
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringArray, uint16(card-1), uint16(card), off)
}

func (sc *RoaringScratch) emitOptimalFromRuns(key uint16, runs []uint32, card int) {
	runBytes := len(runs) * 4
	if card <= vrpMaxArr {
		_, _, _, efBytes := efByteSizes(card, efLowBits(card))
		best := min(card*2, vrpBmpBytes, efBytes)
		if best < runBytes {
			vals := sc.arrBuf[:0]
			for _, r := range runs {
				rs := uint16(r)
				rl := uint16(r >> 16)
				for k := uint16(0); k <= rl; k++ {
					vals = append(vals, rs+k)
					if rs+k == 0xffff {
						break
					}
				}
			}
			sc.arrBuf = vals
			sc.emitOptimalFromArray(key, vals)
			return
		}
	}
	if len(runs) <= vrpMaxRuns && runBytes <= vrpBmpBytes {
		off := uint32(len(sc.payloadBuf))
		for _, r := range runs {
			sc.payloadBuf = binary.LittleEndian.AppendUint32(sc.payloadBuf, r)
		}
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringRun, uint16(card-1), uint16(len(runs)), off)
		return
	}
	clear(sc.bmpOut[:])
	for _, r := range runs {
		rs := r & 0xffff
		re := rs + (r >> 16)
		setBitmapRange(sc.bmpOut[:], rs, re)
	}
	off := uint32(len(sc.payloadBuf))
	sc.payloadBuf = append(sc.payloadBuf, sc.bmpOut[:]...)
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringBitmap, uint16(card-1), 0, off)
}

func (sc *RoaringScratch) emitOptimalFromBitmap(key uint16, bmp []byte, card int) {
	if card <= vrpMaxArr {
		vals := sc.arrBuf[:0]
		for wi := range vrpBmpWords {
			w := binary.LittleEndian.Uint64(bmp[wi*8:])
			base := uint16(wi << 6)
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				vals = append(vals, base|uint16(tz))
				w &= w - 1
			}
		}
		sc.arrBuf = vals
		sc.emitOptimalFromArray(key, vals)
		return
	}
	off := uint32(len(sc.payloadBuf))
	sc.payloadBuf = append(sc.payloadBuf, bmp...)
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringBitmap, uint16(card-1), 0, off)
}
