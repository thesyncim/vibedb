package query

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (tbl *BSITableIndex) allLiveBSIWords(preds []CBOPredicate, colCount int, colIdx []int) bool {
	if colCount == 0 {
		return false
	}
	for i := range colCount {
		packed := colIdx[i]
		pi := packed >> 16
		ci := packed & 0xFFFF
		cb := &tbl.Columns[ci]
		if cb.BSI == nil {
			return false
		}
		switch preds[pi].Op {
		case CBOPredEq, CBOPredNEq, CBOPredLT, CBOPredLE, CBOPredGT, CBOPredGE, CBOPredBetween, CBOPredIsNotNull, CBOPredIsNull:
		default:
			return false
		}
	}
	return true
}

func bsiChunkFilterWordsBound(cur, sWords, out, tmp []uint64, bsi *storeio.BSIView, key uint16, bound uint64, bw int, ef *[4096]uint16, isGE bool) bool {
	if isGE && bound == 0 {
		return true
	}
	wCount := len(cur)
	clear(out)
	hasOut := false
	curAlive := true
	for b := bw - 1; b >= 0 && curAlive; b-- {
		sd, sp, scs := vrp1Parts(bsi.Slice(b))
		sk, sCard, sN, sData, ok := vrp1FindChunk(sd, sp, scs, key)
		bitSet := (bound>>uint(b))&1 != 0
		if isGE {
			if bitSet {
				if !ok {
					curAlive = false
					break
				}
				curAlive = applyChunkAnd(cur, sk, sCard, sN, sData, sWords, ef, wCount)
			} else if ok {
				vrp1ScatterIntoWords(sWords, sk, sCard, sN, sData, ef, wCount)
				if andWordsInto(tmp, cur, sWords) {
					orWordsInto(out, out, tmp)
					hasOut = true
				}
				curAlive = andNotWordsInto(cur, cur, sWords)
			}
			continue
		}
		if !bitSet {
			if ok {
				curAlive = applyChunkAndNot(cur, sk, sCard, sN, sData, sWords, ef, wCount)
			}
		} else if !ok {
			orWordsInto(out, out, cur)
			hasOut = true
			curAlive = false
			break
		} else {
			vrp1ScatterIntoWords(sWords, sk, sCard, sN, sData, ef, wCount)
			if andNotWordsInto(tmp, cur, sWords) {
				orWordsInto(out, out, tmp)
				hasOut = true
			}
			curAlive = andWordsInto(cur, cur, sWords)
		}
	}
	if curAlive {
		if hasOut {
			orWordsInto(cur, cur, out)
		}
		return true
	}
	if hasOut {
		copy(cur, out)
		return true
	}
	return false
}

func bsiChunkFilterWordsGE(cur, sWords, out, tmp []uint64, bsi *storeio.BSIView, key uint16, loU uint64, bw int, ef *[4096]uint16) bool {
	return bsiChunkFilterWordsBound(cur, sWords, out, tmp, bsi, key, loU, bw, ef, true)
}

func bsiChunkFilterWordsLE(cur, sWords, out, tmp []uint64, bsi *storeio.BSIView, key uint16, hiU uint64, bw int, ef *[4096]uint16) bool {
	return bsiChunkFilterWordsBound(cur, sWords, out, tmp, bsi, key, hiU, bw, ef, false)
}

func clearWordRange(words []uint64, s, e int) {
	if s > e || len(words) == 0 {
		return
	}
	if s < 0 {
		s = 0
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
		words[sw] &^= loMask & hiMask
		return
	}
	words[sw] &^= loMask
	for w := sw + 1; w < ew; w++ {
		words[w] = 0
	}
	words[ew] &^= hiMask
}

func anyNonZeroWords(words []uint64) bool {
	var any uint64
	i := 0
	for ; i+3 < len(words); i += 4 {
		any |= words[i] | words[i+1] | words[i+2] | words[i+3]
	}
	for ; i < len(words); i++ {
		any |= words[i]
	}
	return any != 0
}

func applyChunkAnd(cur []uint64, kind storeio.RoaringKind, card, elemCount int, data []byte, sWords []uint64, ef *[4096]uint16, wCount int) bool {
	if kind == storeio.RoaringBitmap && len(data) >= wCount*8 {
		var any uint64
		i := 0
		for ; i+3 < wCount; i += 4 {
			o := i * 8
			w0 := cur[i] & binary.LittleEndian.Uint64(data[o:])
			w1 := cur[i+1] & binary.LittleEndian.Uint64(data[o+8:])
			w2 := cur[i+2] & binary.LittleEndian.Uint64(data[o+16:])
			w3 := cur[i+3] & binary.LittleEndian.Uint64(data[o+24:])
			cur[i], cur[i+1], cur[i+2], cur[i+3] = w0, w1, w2, w3
			any |= w0 | w1 | w2 | w3
		}
		for ; i < wCount; i++ {
			w := cur[i] & binary.LittleEndian.Uint64(data[i*8:])
			cur[i] = w
			any |= w
		}
		return any != 0
	}
	if kind == storeio.RoaringRun && len(data) >= elemCount*4 {
		// In-place gap clearing eliminates sWords zeroing + full bitmap AND pass.
		prev := 0
		for i := range elemCount {
			s := int(binary.LittleEndian.Uint16(data[i*4:]))
			e := s + int(binary.LittleEndian.Uint16(data[i*4+2:]))
			if s > prev {
				clearWordRange(cur, prev, s-1)
			}
			prev = e + 1
		}
		maxBit := wCount*64 - 1
		if prev <= maxBit {
			clearWordRange(cur, prev, maxBit)
		}
		return anyNonZeroWords(cur)
	}
	vrp1ScatterIntoWords(sWords, kind, card, elemCount, data, ef, wCount)
	return andWordsInto(cur, cur, sWords)
}

func applyChunkAndNot(cur []uint64, kind storeio.RoaringKind, card, elemCount int, data []byte, sWords []uint64, ef *[4096]uint16, wCount int) bool {
	if kind == storeio.RoaringBitmap && len(data) >= wCount*8 {
		var any uint64
		i := 0
		for ; i+3 < wCount; i += 4 {
			o := i * 8
			w0 := cur[i] &^ binary.LittleEndian.Uint64(data[o:])
			w1 := cur[i+1] &^ binary.LittleEndian.Uint64(data[o+8:])
			w2 := cur[i+2] &^ binary.LittleEndian.Uint64(data[o+16:])
			w3 := cur[i+3] &^ binary.LittleEndian.Uint64(data[o+24:])
			cur[i], cur[i+1], cur[i+2], cur[i+3] = w0, w1, w2, w3
			any |= w0 | w1 | w2 | w3
		}
		for ; i < wCount; i++ {
			w := cur[i] &^ binary.LittleEndian.Uint64(data[i*8:])
			cur[i] = w
			any |= w
		}
		return any != 0
	}
	maxBit := wCount * 64
	switch kind {
	case storeio.RoaringRun:
		if len(data) < elemCount*4 {
			return anyNonZeroWords(cur)
		}
		for i := range elemCount {
			s := int(binary.LittleEndian.Uint16(data[i*4:]))
			e := s + int(binary.LittleEndian.Uint16(data[i*4+2:]))
			clearWordRange(cur, s, e)
		}
		return anyNonZeroWords(cur)
	case storeio.RoaringArray:
		if len(data) < elemCount*2 {
			return anyNonZeroWords(cur)
		}
		for i := range elemCount {
			v := int(binary.LittleEndian.Uint16(data[i*2:]))
			if v < maxBit {
				cur[v>>6] &^= uint64(1) << (uint(v) & 63)
			}
		}
		return anyNonZeroWords(cur)
	case storeio.RoaringEliasFano:
		vals := efDecodeFast(ef[:], data, card)
		for _, v := range vals {
			if int(v) < maxBit {
				cur[v>>6] &^= uint64(1) << (v & 63)
			}
		}
		return anyNonZeroWords(cur)
	}
	vrp1ScatterIntoWords(sWords, kind, card, elemCount, data, ef, wCount)
	return andNotWordsInto(cur, cur, sWords)
}

func bsiChunkFilterWordsEq(dst, sWords []uint64, bsi *storeio.BSIView, key uint16, u uint64, bw int, ef *[4096]uint16) bool {
	wCount := len(dst)
	for b := bw - 1; b >= 0; b-- {
		sd, sp, scs := vrp1Parts(bsi.Slice(b))
		sk, sCard, sN, sData, sOk := vrp1FindChunk(sd, sp, scs, key)
		if (u>>uint(b))&1 != 0 {
			if !sOk {
				return false
			}
			if !applyChunkAnd(dst, sk, sCard, sN, sData, sWords, ef, wCount) {
				return false
			}
		} else if sOk {
			if !applyChunkAndNot(dst, sk, sCard, sN, sData, sWords, ef, wCount) {
				return false
			}
		}
	}
	return true
}

func (tbl *BSITableIndex) evalLiveBSIWordPopCount(
	preds []CBOPredicate,
	bmCount int,
	bms *[sotaMaxBMSlots]*storeio.RoaringView,
	colCount int,
	colIdx []int,
	totalRows uint64,
	sc *SOTACBOScratch,
) (uint64, bool) {
	// Quick bound-check reject across all Eq/Range predicates before touching any chunk.
	for i := range colCount {
		packed := colIdx[i]
		p := preds[packed>>16]
		cb := &tbl.Columns[packed&0xFFFF]
		bsi := cb.BSI
		if bsi.NonNullCount() == 0 && p.Op != CBOPredIsNull {
			return 0, true
		}
		minV, maxV := bsi.MinBound(), bsi.MaxBound()
		switch p.Op {
		case CBOPredEq:
			t := int64FromOrderKey(p.Key, cb.Kind)
			if t < minV || t > maxV {
				return 0, true
			}
		case CBOPredLT:
			if int64FromOrderKey(p.Key, cb.Kind) <= minV {
				return 0, true
			}
		case CBOPredLE:
			if int64FromOrderKey(p.Key, cb.Kind) < minV {
				return 0, true
			}
		case CBOPredGT:
			if int64FromOrderKey(p.Key, cb.Kind) >= maxV {
				return 0, true
			}
		case CBOPredGE:
			if int64FromOrderKey(p.Key, cb.Kind) > maxV {
				return 0, true
			}
		case CBOPredBetween:
			lo := int64FromOrderKey(p.Key, cb.Kind)
			hi := int64FromOrderKey(p.KeyHi, cb.Kind)
			if lo > hi || lo > maxV || hi < minV {
				return 0, true
			}
		}
	}

	// Pick driver chunk list from the first pre-bound bitmap or first non-IsNull BSI EBM.
	var driverDir, driverPay []byte
	var driverChunks int
	if bmCount > 0 {
		driverDir, driverPay, driverChunks = vrp1Parts(bms[0])
	} else {
		driverIdx := -1
		for i := range colCount {
			if preds[colIdx[i]>>16].Op != CBOPredIsNull {
				driverIdx = i
				break
			}
		}
		if driverIdx < 0 {
			// Only IsNull predicates.
			if colCount == 1 {
				bsi := tbl.Columns[colIdx[0]&0xFFFF].BSI
				return totalRows - bsi.NonNullCount(), true
			}
			return 0, false
		}
		driverDir, driverPay, driverChunks = vrp1Parts(tbl.Columns[colIdx[driverIdx]&0xFFFF].BSI.EBM())
	}
	if driverChunks == 0 {
		return 0, true
	}

	var total uint64
	for ci := range driverChunks {
		key, k0, card0, n0, d0 := vrp1ChunkAt(driverDir, driverPay, driverChunks, ci)
		wCount := chunkWordCount(key, totalRows)
		cur := sc.curWords[:wCount]
		vrp1ScatterIntoWords(sc.curWords[:], k0, card0, n0, d0, &sc.efTmpA, wCount)
		alive := true

		// Apply any remaining pre-bound RoaringView bitmaps first.
		startBM := 0
		if bmCount > 0 {
			startBM = 1
		}
		for bi := startBM; bi < bmCount && alive; bi++ {
			bd, bp, bcs := vrp1Parts(bms[bi])
			bk, bCard, bN, bData, ok := vrp1FindChunk(bd, bp, bcs, key)
			if !ok {
				alive = false
				break
			}
			alive = applyChunkAnd(cur, bk, bCard, bN, bData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
		}

		// Evaluate every live BSI1 predicate directly on L1-resident cur[0:wCount].
		for i := range colCount {
			if !alive {
				break
			}
			packed := colIdx[i]
			p := preds[packed>>16]
			cb := &tbl.Columns[packed&0xFFFF]
			bsi := cb.BSI
			bw := bsi.BitWidth()
			minV, maxV := bsi.MinBound(), bsi.MaxBound()

			if p.Op == CBOPredIsNull {
				ed, ep, ecs := vrp1Parts(bsi.EBM())
				ek, eCard, eN, eData, ok := vrp1FindChunk(ed, ep, ecs, key)
				if ok {
					alive = applyChunkAndNot(cur, ek, eCard, eN, eData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
				}
				continue
			}

			// Intersect with BSI EBM (non-null rows).
			ed, ep, ecs := vrp1Parts(bsi.EBM())
			ek, eCard, eN, eData, ok := vrp1FindChunk(ed, ep, ecs, key)
			if !ok {
				alive = false
				break
			}
			alive = applyChunkAnd(cur, ek, eCard, eN, eData, sc.sliceWords[:wCount], &sc.efTmpB, wCount)
			if !alive || p.Op == CBOPredIsNotNull {
				continue
			}

			switch p.Op {
			case CBOPredEq:
				if bw == 0 {
					continue
				}
				u := uint64(int64FromOrderKey(p.Key, cb.Kind)) - uint64(minV)
				alive = bsiChunkFilterWordsEq(cur, sc.sliceWords[:wCount], bsi, key, u, bw, &sc.efTmpB)
			case CBOPredNEq:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t < minV || t > maxV {
					continue
				}
				if bw == 0 {
					alive = false
					continue
				}
				copy(sc.rangeOut[:wCount], cur)
				u := uint64(t) - uint64(minV)
				if bsiChunkFilterWordsEq(sc.rangeOut[:wCount], sc.sliceWords[:wCount], bsi, key, u, bw, &sc.efTmpB) {
					alive = andNotWordsInto(cur, cur, sc.rangeOut[:wCount])
				}
			case CBOPredGE:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t > minV {
					alive = bsiChunkFilterWordsGE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t)-uint64(minV), bw, &sc.efTmpB)
				}
			case CBOPredGT:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t >= minV {
					if t == math.MaxInt64 {
						alive = false
					} else {
						alive = bsiChunkFilterWordsGE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t+1)-uint64(minV), bw, &sc.efTmpB)
					}
				}
			case CBOPredLE:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t < maxV {
					alive = bsiChunkFilterWordsLE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t)-uint64(minV), bw, &sc.efTmpB)
				}
			case CBOPredLT:
				t := int64FromOrderKey(p.Key, cb.Kind)
				if t <= maxV {
					if t == math.MinInt64 {
						alive = false
					} else {
						alive = bsiChunkFilterWordsLE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(t-1)-uint64(minV), bw, &sc.efTmpB)
					}
				}
			case CBOPredBetween:
				lo := int64FromOrderKey(p.Key, cb.Kind)
				hi := int64FromOrderKey(p.KeyHi, cb.Kind)
				if lo > minV {
					alive = bsiChunkFilterWordsGE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(lo)-uint64(minV), bw, &sc.efTmpB)
				}
				if alive && hi < maxV {
					alive = bsiChunkFilterWordsLE(cur, sc.sliceWords[:wCount], sc.rangeOut[:wCount], sc.rangeTmp[:wCount], bsi, key, uint64(hi)-uint64(minV), bw, &sc.efTmpB)
				}
			}
		}
		if alive {
			total += popCountWords(cur)
		}
	}
	return total, true
}
