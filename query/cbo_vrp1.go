package query

import (
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	sotaVRPHdrLen = 20
	sotaVRPDirLen = 12
	sotaVRPCRCLen = 4
)

func vrp1Parts(rv *storeio.RoaringView) (dir, payload []byte, chunks int) {
	if rv == nil {
		return nil, nil, 0
	}
	raw := rv.Raw()
	if len(raw) < sotaVRPHdrLen+sotaVRPCRCLen {
		return nil, nil, 0
	}
	cc := int(binary.LittleEndian.Uint32(raw[8:12]))
	dirEnd := sotaVRPHdrLen + cc*sotaVRPDirLen
	payEnd := len(raw) - sotaVRPCRCLen
	if cc <= 0 || dirEnd > payEnd {
		return nil, nil, 0
	}
	return raw[sotaVRPHdrLen:dirEnd], raw[dirEnd:payEnd], cc
}

func vrp1ChunkAt(dir, payload []byte, chunks, i int) (key uint16, kind storeio.RoaringKind, card, elemCount int, data []byte) {
	e := dir[i*sotaVRPDirLen : (i+1)*sotaVRPDirLen]
	key = binary.LittleEndian.Uint16(e[0:2])
	kind = storeio.RoaringKind(e[2])
	card = int(binary.LittleEndian.Uint16(e[4:6])) + 1
	elemCount = int(binary.LittleEndian.Uint16(e[6:8]))
	off := int(binary.LittleEndian.Uint32(e[8:12]))
	end := len(payload)
	if i+1 < chunks {
		end = int(binary.LittleEndian.Uint32(dir[(i+1)*sotaVRPDirLen+8 : (i+1)*sotaVRPDirLen+12]))
	}
	if off < 0 || end < off || end > len(payload) {
		return key, kind, 0, 0, nil
	}
	return key, kind, card, elemCount, payload[off:end]
}

func vrp1FindChunk(dir, payload []byte, chunks int, target uint16) (kind storeio.RoaringKind, card, elemCount int, data []byte, ok bool) {
	// Single-chunk fast path (covers all tables <= 65,536 rows in 1 compare!).
	if chunks == 1 {
		if binary.LittleEndian.Uint16(dir[0:2]) != target {
			return 0, 0, 0, nil, false
		}
		_, kind, card, elemCount, data = vrp1ChunkAt(dir, payload, 1, 0)
		return kind, card, elemCount, data, card > 0
	}
	lo, hi := 0, chunks
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		mk := binary.LittleEndian.Uint16(dir[mid*sotaVRPDirLen : mid*sotaVRPDirLen+2])
		if mk < target {
			lo = mid + 1
		} else if mk > target {
			hi = mid
		} else {
			_, kind, card, elemCount, data = vrp1ChunkAt(dir, payload, chunks, mid)
			return kind, card, elemCount, data, card > 0
		}
	}
	return 0, 0, 0, nil, false
}

func efDecodeFast(dst []uint16, data []byte, card int) []uint16 {
	if card <= 0 || card > len(dst) || len(data) < 4 {
		return dst[:0]
	}
	lowBits := uint(data[0])
	if lowBits > 16 {
		return dst[:0]
	}
	lowBytes := (card*int(lowBits) + 7) >> 3
	if 4+lowBytes > len(data) {
		return dst[:0]
	}
	lowData := data[4 : 4+lowBytes]
	highData := data[4+lowBytes:]
	loMask := uint64((1 << lowBits) - 1)
	out := dst[:card]
	ones := 0
	var bitPos uint64
	var lowBitOff uint64
	wi := 0
	nW := len(highData) >> 3
	for ones < card {
		var w uint64
		if wi < nW {
			w = binary.LittleEndian.Uint64(highData[wi*8:])
		} else if wi*8 < len(highData) {
			off := wi * 8
			for k := 0; off+k < len(highData); k++ {
				w |= uint64(highData[off+k]) << uint(k*8)
			}
		} else {
			break
		}
		for w != 0 && ones < card {
			tz := bits.TrailingZeros64(w)
			w &= w - 1
			hi := (bitPos + uint64(tz)) - uint64(ones)
			var lo uint64
			if lowBits > 0 {
				bo := int(lowBitOff >> 3)
				sh := uint(lowBitOff & 7)
				if bo+8 <= len(lowData) {
					lo = (binary.LittleEndian.Uint64(lowData[bo:]) >> sh) & loMask
				} else {
					var tmp uint64
					for k := 0; bo+k < len(lowData) && k < 8; k++ {
						tmp |= uint64(lowData[bo+k]) << uint(k*8)
					}
					lo = (tmp >> sh) & loMask
				}
				if sh+lowBits > 64 && bo+8 < len(lowData) {
					lo |= (uint64(lowData[bo+8]) << (64 - sh)) & loMask
				}
				lowBitOff += uint64(lowBits)
			}
			out[ones] = uint16((hi << lowBits) | lo)
			ones++
		}
		bitPos += 64
		wi++
	}
	return out[:ones]
}

func vrp1ScatterIntoWords(dst []uint64, kind storeio.RoaringKind, card, elemCount int, data []byte, efScratch *[4096]uint16, wCount int) {
	if kind == storeio.RoaringBitmap {
		if len(data) < wCount*8 {
			clear(dst[:wCount])
			return
		}
		for w := range wCount {
			dst[w] = binary.LittleEndian.Uint64(data[w*8:])
		}
		return
	}
	clear(dst[:wCount])
	maxBit := wCount * 64
	switch kind {
	case storeio.RoaringArray:
		if len(data) < elemCount*2 {
			return
		}
		for i := range elemCount {
			v := int(binary.LittleEndian.Uint16(data[i*2:]))
			if v < maxBit {
				dst[v>>6] |= uint64(1) << (uint(v) & 63)
			}
		}
	case storeio.RoaringRun:
		if len(data) < elemCount*4 {
			return
		}
		for i := range elemCount {
			s := int(binary.LittleEndian.Uint16(data[i*4:]))
			e := s + int(binary.LittleEndian.Uint16(data[i*4+2:]))
			setWordRange(dst[:wCount], s, e)
		}
	case storeio.RoaringEliasFano:
		vals := efDecodeFast(efScratch[:], data, card)
		for _, v := range vals {
			if int(v) < maxBit {
				dst[v>>6] |= uint64(1) << (v & 63)
			}
		}
	}
}

func setWordRange(words []uint64, s, e int) {
	if s > e || len(words) == 0 {
		return
	}
	sw, ew := s>>6, e>>6
	if sw >= len(words) {
		return
	}
	if ew >= len(words) {
		ew = len(words) - 1
		e = (ew << 6) | 63
	}
	loMask := ^uint64(0) << uint(s&63)
	hiMask := ^uint64(0) >> uint(63-(e&63))
	if sw == ew {
		words[sw] |= loMask & hiMask
		return
	}
	words[sw] |= loMask
	for w := sw + 1; w < ew; w++ {
		words[w] = ^uint64(0)
	}
	words[ew] |= hiMask
}

func popCountWords(words []uint64) uint64 {
	var total uint64
	i := 0
	for ; i+3 < len(words); i += 4 {
		total += uint64(bits.OnesCount64(words[i]) + bits.OnesCount64(words[i+1]) + bits.OnesCount64(words[i+2]) + bits.OnesCount64(words[i+3]))
	}
	for ; i < len(words); i++ {
		total += uint64(bits.OnesCount64(words[i]))
	}
	return total
}

func andWordsInto(dst, a, b []uint64) bool {
	var any uint64
	i := 0
	for ; i+3 < len(dst); i += 4 {
		w0 := a[i] & b[i]
		w1 := a[i+1] & b[i+1]
		w2 := a[i+2] & b[i+2]
		w3 := a[i+3] & b[i+3]
		dst[i], dst[i+1], dst[i+2], dst[i+3] = w0, w1, w2, w3
		any |= w0 | w1 | w2 | w3
	}
	for ; i < len(dst); i++ {
		w := a[i] & b[i]
		dst[i] = w
		any |= w
	}
	return any != 0
}

func andNotWordsInto(dst, a, b []uint64) bool {
	var any uint64
	i := 0
	for ; i+3 < len(dst); i += 4 {
		w0 := a[i] &^ b[i]
		w1 := a[i+1] &^ b[i+1]
		w2 := a[i+2] &^ b[i+2]
		w3 := a[i+3] &^ b[i+3]
		dst[i], dst[i+1], dst[i+2], dst[i+3] = w0, w1, w2, w3
		any |= w0 | w1 | w2 | w3
	}
	for ; i < len(dst); i++ {
		w := a[i] &^ b[i]
		dst[i] = w
		any |= w
	}
	return any != 0
}

func orWordsInto(dst, a, b []uint64) {
	i := 0
	for ; i+3 < len(dst); i += 4 {
		dst[i] = a[i] | b[i]
		dst[i+1] = a[i+1] | b[i+1]
		dst[i+2] = a[i+2] | b[i+2]
		dst[i+3] = a[i+3] | b[i+3]
	}
	for ; i < len(dst); i++ {
		dst[i] = a[i] | b[i]
	}
}

func efAndCountSameLowBits(dA []byte, cardA int, dB []byte, cardB int) int {
	if cardA <= 0 || cardB <= 0 || len(dA) < 4 || len(dB) < 4 {
		return 0
	}
	loBits := uint(dA[0])
	if loBits > 16 {
		return 0
	}
	loBytesA := (cardA*int(loBits) + 7) >> 3
	loBytesB := (cardB*int(loBits) + 7) >> 3
	if 4+loBytesA > len(dA) || 4+loBytesB > len(dB) {
		return 0
	}
	lowA := dA[4 : 4+loBytesA]
	highA := dA[4+loBytesA:]
	lowB := dB[4 : 4+loBytesB]
	highB := dB[4+loBytesB:]
	loMask := uint64((1 << loBits) - 1)
	lenHA, lenHB := len(highA), len(highB)
	lenLA, lenLB := len(lowA), len(lowB)

	loadHigh := func(h []byte, n, wi int) uint64 {
		off := wi * 8
		if off+8 <= n {
			return binary.LittleEndian.Uint64(h[off:])
		}
		var w uint64
		for k := 0; off+k < n; k++ {
			w |= uint64(h[off+k]) << uint(k*8)
		}
		return w
	}
	loadLow := func(l []byte, n int, idx int) uint64 {
		if loBits == 0 {
			return 0
		}
		bo := (idx * int(loBits)) >> 3
		sh := uint((idx * int(loBits)) & 7)
		var w uint64
		if bo+8 <= n {
			w = binary.LittleEndian.Uint64(l[bo:]) >> sh
		} else {
			for k := 0; bo+k < n && k < 8; k++ {
				w |= uint64(l[bo+k]) << uint(k*8)
			}
			w >>= sh
		}
		if sh+loBits > 64 && bo+8 < n {
			w |= uint64(l[bo+8]) << (64 - sh)
		}
		return w & loMask
	}

	var wiA, wiB int
	wA := loadHigh(highA, lenHA, 0)
	wB := loadHigh(highB, lenHB, 0)
	nextHiA := func() (int, bool) {
		for wA == 0 {
			wiA++
			if wiA*8 >= lenHA {
				return 0, false
			}
			wA = loadHigh(highA, lenHA, wiA)
		}
		tz := bits.TrailingZeros64(wA)
		wA &= wA - 1
		return wiA*64 + tz, true
	}
	nextHiB := func() (int, bool) {
		for wB == 0 {
			wiB++
			if wiB*8 >= lenHB {
				return 0, false
			}
			wB = loadHigh(highB, lenHB, wiB)
		}
		tz := bits.TrailingZeros64(wB)
		wB &= wB - 1
		return wiB*64 + tz, true
	}

	ia, ib, cnt := 0, 0, 0
	bpA, ok := nextHiA()
	if !ok {
		return 0
	}
	bpB, ok := nextHiB()
	if !ok {
		return 0
	}
	hiA := bpA - ia
	hiB := bpB - ib
	for {
		if hiA < hiB {
			ia++
			if ia >= cardA {
				return cnt
			}
			bpA, ok = nextHiA()
			if !ok {
				return cnt
			}
			hiA = bpA - ia
			continue
		}
		if hiB < hiA {
			ib++
			if ib >= cardB {
				return cnt
			}
			bpB, ok = nextHiB()
			if !ok {
				return cnt
			}
			hiB = bpB - ib
			continue
		}
		if loadLow(lowA, lenLA, ia) == loadLow(lowB, lenLB, ib) {
			cnt++
		}
		ia++
		ib++
		if ia >= cardA || ib >= cardB {
			return cnt
		}
		bpA, ok = nextHiA()
		if !ok {
			return cnt
		}
		bpB, ok = nextHiB()
		if !ok {
			return cnt
		}
		hiA = bpA - ia
		hiB = bpB - ib
	}
}

func vrp1ChunkAndCountFast(kA storeio.RoaringKind, cA, nA int, dA []byte, kB storeio.RoaringKind, cB, nB int, dB []byte, wCount int, sc *SOTACBOScratch) uint64 {
	if kA == storeio.RoaringBitmap && kB == storeio.RoaringBitmap && len(dA) >= wCount*8 && len(dB) >= wCount*8 && wCount > 0 {
		bA := dA[:wCount*8]
		bB := dB[:wCount*8]
		_ = bA[wCount*8-1]
		_ = bB[wCount*8-1]
		var cnt uint64
		i := 0
		for ; i+3 < wCount; i += 4 {
			o := i * 8
			cnt += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(bA[o:])&binary.LittleEndian.Uint64(bB[o:])) +
				bits.OnesCount64(binary.LittleEndian.Uint64(bA[o+8:])&binary.LittleEndian.Uint64(bB[o+8:])) +
				bits.OnesCount64(binary.LittleEndian.Uint64(bA[o+16:])&binary.LittleEndian.Uint64(bB[o+16:])) +
				bits.OnesCount64(binary.LittleEndian.Uint64(bA[o+24:])&binary.LittleEndian.Uint64(bB[o+24:])))
		}
		for ; i < wCount; i++ {
			o := i * 8
			cnt += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(bA[o:]) & binary.LittleEndian.Uint64(bB[o:])))
		}
		return cnt
	}
	if kA == storeio.RoaringEliasFano && kB == storeio.RoaringEliasFano {
		if len(dA) >= 4 && len(dB) >= 4 && dA[0] == dB[0] {
			return uint64(efAndCountSameLowBits(dA, cA, dB, cB))
		}
		va := efDecodeFast(sc.efTmpA[:], dA, cA)
		vb := efDecodeFast(sc.efTmpB[:], dB, cB)
		return uint64(intersectU16Count(va, vb))
	}
	// Normalize EF to Array using caller scratch (0 stack zeroing!).
	if kA == storeio.RoaringEliasFano {
		va := efDecodeFast(sc.efTmpA[:], dA, cA)
		if kB == storeio.RoaringBitmap {
			if len(dB) < wCount*8 {
				return 0
			}
			maxBit := wCount * 64
			var cnt uint64
			for _, v := range va {
				if int(v) < maxBit {
					cnt += (binary.LittleEndian.Uint64(dB[(v>>6)*8:]) >> (v & 63)) & 1
				}
			}
			return cnt
		}
		if kB == storeio.RoaringArray {
			if len(dB) < nB*2 {
				return 0
			}
			var cnt uint64
			i, j := 0, 0
			for i < len(va) && j < nB {
				a := va[i]
				b := binary.LittleEndian.Uint16(dB[j*2:])
				if a < b {
					i++
				} else if b < a {
					j++
				} else {
					cnt++
					i++
					j++
				}
			}
			return cnt
		}
	}
	if kB == storeio.RoaringEliasFano {
		return vrp1ChunkAndCountFast(kB, cB, nB, dB, kA, cA, nA, dA, wCount, sc)
	}
	if kA == storeio.RoaringArray && kB == storeio.RoaringBitmap {
		if len(dA) < nA*2 || len(dB) < wCount*8 {
			return 0
		}
		maxBit := wCount * 64
		var cnt uint64
		for i := range nA {
			v := binary.LittleEndian.Uint16(dA[i*2:])
			if int(v) < maxBit {
				cnt += (binary.LittleEndian.Uint64(dB[(v>>6)*8:]) >> (v & 63)) & 1
			}
		}
		return cnt
	}
	if kA == storeio.RoaringBitmap && kB == storeio.RoaringArray {
		return vrp1ChunkAndCountFast(kB, cB, nB, dB, kA, cA, nA, dA, wCount, sc)
	}
	if kA == storeio.RoaringArray && kB == storeio.RoaringArray {
		if len(dA) < nA*2 || len(dB) < nB*2 {
			return 0
		}
		var cnt uint64
		i, j := 0, 0
		for i < nA && j < nB {
			a := binary.LittleEndian.Uint16(dA[i*2:])
			b := binary.LittleEndian.Uint16(dB[j*2:])
			if a < b {
				i++
			} else if b < a {
				j++
			} else {
				cnt++
				i++
				j++
			}
		}
		return cnt
	}
	// General fallback: scatter both into wCount-word scratch and PopCount(AND).
	if wCount <= 0 {
		return 0
	}
	if wCount > len(sc.curWords) {
		wCount = len(sc.curWords)
	}
	vrp1ScatterIntoWords(sc.curWords[:wCount], kA, cA, nA, dA, &sc.efTmpA, wCount)
	vrp1ScatterIntoWords(sc.sliceWords[:wCount], kB, cB, nB, dB, &sc.efTmpB, wCount)
	var cnt uint64
	for w := range wCount {
		cnt += uint64(bits.OnesCount64(sc.curWords[w] & sc.sliceWords[w]))
	}
	return cnt
}

func intersectU16Count(a, b []uint16) int {
	i, j, cnt := 0, 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		if va < vb {
			i++
		} else if vb < va {
			j++
		} else {
			cnt++
			i++
			j++
		}
	}
	return cnt
}

func vrp1CountAndFast(a, b *storeio.RoaringView, totalRows uint64, sc *SOTACBOScratch) uint64 {
	if a == nil || b == nil {
		return 0
	}
	dirA, payA, cA := vrp1Parts(a)
	dirB, payB, cB := vrp1Parts(b)
	if cA == 0 || cB == 0 {
		return 0
	}
	var total uint64
	ia, ib := 0, 0
	for ia < cA && ib < cB {
		ka := binary.LittleEndian.Uint16(dirA[ia*sotaVRPDirLen:])
		kb := binary.LittleEndian.Uint16(dirB[ib*sotaVRPDirLen:])
		if ka < kb {
			ia++
			continue
		}
		if kb < ka {
			ib++
			continue
		}
		_, kindA, cardA, nA, dA := vrp1ChunkAt(dirA, payA, cA, ia)
		_, kindB, cardB, nB, dB := vrp1ChunkAt(dirB, payB, cB, ib)
		total += vrp1ChunkAndCountFast(kindA, cardA, nA, dA, kindB, cardB, nB, dB, chunkWordCount(ka, totalRows), sc)
		ia++
		ib++
	}
	return total
}

func vrp1CountAndManyFast(bms *[sotaMaxBMSlots]*storeio.RoaringView, bmCount int, order []int, totalRows uint64, sc *SOTACBOScratch) uint64 {
	if bmCount == 0 || len(order) == 0 {
		return 0
	}
	first := bms[order[0]]
	dir0, pay0, c0 := vrp1Parts(first)
	if c0 == 0 {
		return 0
	}
	type bmSliceParts struct {
		dir    []byte
		pay    []byte
		chunks int
	}
	var others [sotaMaxBMSlots]bmSliceParts
	nOthers := len(order) - 1
	for s := range nOthers {
		d, p, c := vrp1Parts(bms[order[s+1]])
		if c == 0 {
			return 0
		}
		others[s] = bmSliceParts{dir: d, pay: p, chunks: c}
	}
	var total uint64
	for ci := range c0 {
		key, k0, card0, n0, d0 := vrp1ChunkAt(dir0, pay0, c0, ci)
		wCount := chunkWordCount(key, totalRows)
		vrp1ScatterIntoWords(sc.curWords[:wCount], k0, card0, n0, d0, &sc.efTmpA, wCount)
		alive := true
		for s := range nOthers {
			o := &others[s]
			ks, cardS, nS, dataS, ok := vrp1FindChunk(o.dir, o.pay, o.chunks, key)
			if !ok {
				alive = false
				break
			}
			if ks == storeio.RoaringBitmap && len(dataS) >= wCount*8 {
				var any uint64
				for w := range wCount {
					v := sc.curWords[w] & binary.LittleEndian.Uint64(dataS[w*8:])
					sc.curWords[w] = v
					any |= v
				}
				if any == 0 {
					alive = false
					break
				}
			} else {
				vrp1ScatterIntoWords(sc.sliceWords[:wCount], ks, cardS, nS, dataS, &sc.efTmpB, wCount)
				if !andWordsInto(sc.curWords[:wCount], sc.curWords[:wCount], sc.sliceWords[:wCount]) {
					alive = false
					break
				}
			}
		}
		if alive {
			total += popCountWords(sc.curWords[:wCount])
		}
	}
	return total
}

func chunkWordCount(key uint16, totalRows uint64) int {
	base := uint64(key) << 16
	if base >= totalRows {
		return 1024
	}
	rem := totalRows - base
	if rem >= 65536 {
		return 1024
	}
	wc := int((rem + 63) >> 6)
	if wc < 1 {
		return 1
	}
	if wc > 1024 {
		return 1024
	}
	return wc
}
