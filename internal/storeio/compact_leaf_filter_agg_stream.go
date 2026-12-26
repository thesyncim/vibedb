package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func aggStreamGroupOnRange(
	st *compactStreamView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	firstIdx int,
	groupMask uint32,
	base, count, surv int,
	fullLeaf bool,
	sc *LateMatScratch,
) bool {
	if count <= 0 {
		return true
	}
	// Single-spec shortcut when only one aggregate targets this column.
	if groupMask&(groupMask-1) == 0 {
		var mask leafSelMask
		if count <= 256 {
			mask.setAll(count)
			return aggStreamOnChunk(st, &specs[firstIdx], base, count, &mask, surv, fullLeaf, &acc[firstIdx], sc)
		}
	}

	// Fast fused FOR SIMD path for any contiguous range (128, 256, 512, ... rows).
	if st.kind == compactStreamFOR && st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && st.validIntegerFORData() {
		allInt := true
		needSum := false
		for gm := groupMask; gm != 0; {
			idx := bits.TrailingZeros32(gm)
			gm &= gm - 1
			switch specs[idx].Op {
			case LeafAggCount:
			case LeafAggSumInt:
				needSum = true
			case LeafAggMinInt, LeafAggMaxInt:
			default:
				allInt = false
			}
		}
		if allInt && (st.width == 0 || st.width == 8 || st.width == 16 || st.width == 32) {
			fBase := int64(binary.LittleEndian.Uint64(st.data))
			var sumD, mnD, mxD uint64
			switch st.width {
			case 0:
			case 8:
				sumD, mnD, mxD = sumMinMaxPacked8SIMD(st.data[8+base:8+base+count], count)
			case 16:
				sumD, mnD, mxD = sumMinMaxPacked16SIMD(st.data[8+base*2:8+(base+count)*2], count)
			case 32:
				sumD, mnD, mxD = sumMinMaxPacked32SIMD(st.data[8+base*4:8+(base+count)*4], count)
			}
			var finalSum int64
			if needSum {
				if sumD > math.MaxInt64 {
					return false
				}
				var good bool
				finalSum, good = checkedMulAddInt64(0, fBase, count)
				if !good {
					return false
				}
				finalSum, good = checkedAddInt64(finalSum, int64(sumD))
				if !good {
					return false
				}
			}
			minVal := int64(uint64(fBase) + mnD)
			maxVal := int64(uint64(fBase) + mxD)
			for gm := groupMask; gm != 0; {
				idx := bits.TrailingZeros32(gm)
				gm &= gm - 1
				switch specs[idx].Op {
				case LeafAggCount:
					acc[idx].Count += int64(count)
				case LeafAggSumInt:
					if !acc[idx].HasValue {
						acc[idx].HasValue = true
						acc[idx].IntVal = finalSum
					} else {
						s, good := checkedAddInt64(acc[idx].IntVal, finalSum)
						if !good {
							return false
						}
						acc[idx].IntVal = s
					}
				case LeafAggMinInt:
					if !acc[idx].HasValue || minVal < acc[idx].IntVal {
						acc[idx].HasValue = true
						acc[idx].IntVal = minVal
					}
				case LeafAggMaxInt:
					if !acc[idx].HasValue || maxVal > acc[idx].IntVal {
						acc[idx].HasValue = true
						acc[idx].IntVal = maxVal
					}
				}
			}
			return true
		}
	}

	// Full-range ALP DecimalFOR / DecimalDelta fused single-pass path.
	if st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		var mask leafSelMask
		if count <= 256 {
			mask.setAll(count)
			if aggALPDecimalGroupOnChunk(&sc.colCache.alp, specs, acc, groupMask, base, count, &mask, count, true, sc) {
				return true
			}
		} else {
			for b := base; b < base+count; b += 256 {
				n := min(256, base+count-b)
				mask.setAll(n)
				if !aggALPDecimalGroupOnChunk(&sc.colCache.alp, specs, acc, groupMask, b, n, &mask, n, true, sc) {
					goto fallbackChunks
				}
			}
			return true
		}
	}

fallbackChunks:
	// Process in 256-row chunks with fused per-column aggregation.
	for b := base; b < base+count; b += 256 {
		n := min(256, base+count-b)
		var mask leafSelMask
		mask.setAll(n)
		if !aggStreamGroupOnChunk(st, specs, acc, firstIdx, groupMask, b, n, &mask, n, sc) {
			return false
		}
	}
	return true
}

func aggStreamGroupOnChunk(
	st *compactStreamView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	firstIdx int,
	groupMask uint32,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	sc *LateMatScratch,
) bool {
	// Fused FOR masked integer group (single pass over surviving rows, zero per-row overflow checks for width<=32).
	if st.kind == compactStreamFOR && st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && st.validIntegerFORData() {
		allInt := true
		needSum := false
		for gm := groupMask; gm != 0; {
			idx := bits.TrailingZeros32(gm)
			gm &= gm - 1
			switch specs[idx].Op {
			case LeafAggCount, LeafAggMinInt, LeafAggMaxInt:
			case LeafAggSumInt:
				needSum = true
			default:
				allInt = false
			}
		}
		if allInt && st.width < 64 {
			fBase := int64(binary.LittleEndian.Uint64(st.data))
			width := int(st.width)
			packed := st.data[8:]
			if width == 0 {
				var finalSum int64
				if needSum {
					var good bool
					finalSum, good = checkedMulAddInt64(0, fBase, surv)
					if !good {
						return false
					}
				}
				return commitFORGroupAggs(specs, acc, groupMask, surv, fBase, fBase, finalSum, needSum)
			}
			safeSum := width <= 32
			var sumD uint64
			minD := uint64(math.MaxUint64)
			var maxD uint64
			var checkedSum int64
			hasVal := false
			aw := mask.activeWords()
			switch width {
			case 8:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						d := uint64(packed[off+bit])
						sumD += d
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
					}
				}
				hasVal = surv > 0
			case 16:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						p := (off + bit) * 2
						d := uint64(binary.LittleEndian.Uint16(packed[p : p+2]))
						sumD += d
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
					}
				}
				hasVal = surv > 0
			case 32:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						p := (off + bit) * 4
						d := uint64(binary.LittleEndian.Uint32(packed[p : p+4]))
						sumD += d
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
					}
				}
				hasVal = surv > 0
			default:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						d := compactReadBits(packed, (off+bit)*width, width)
						if needSum {
							if safeSum {
								sumD += d
							} else {
								iv := int64(uint64(fBase) + d)
								if !hasVal {
									checkedSum = iv
								} else {
									var good bool
									checkedSum, good = checkedAddInt64(checkedSum, iv)
									if !good {
										return false
									}
								}
							}
						}
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
						hasVal = true
					}
				}
			}
			if !hasVal {
				return true
			}
			var finalSum int64
			if needSum {
				if safeSum {
					if sumD > math.MaxInt64 {
						return false
					}
					var good bool
					finalSum, good = checkedMulAddInt64(0, fBase, surv)
					if !good {
						return false
					}
					finalSum, good = checkedAddInt64(finalSum, int64(sumD))
					if !good {
						return false
					}
				} else {
					finalSum = checkedSum
				}
			}
			return commitFORGroupAggs(specs, acc, groupMask, surv, int64(uint64(fBase)+minD), int64(uint64(fBase)+maxD), finalSum, needSum)
		}
	}

	// Fused ALP1 DecimalFOR / DecimalDelta masked group (O(N) sequential delta walk, block unpack, advancing exc cursor).
	if st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		if aggALPDecimalGroupOnChunk(&sc.colCache.alp, specs, acc, groupMask, base, chunkRows, mask, surv, surv == chunkRows, sc) {
			return true
		}
	}

	// Fused VCC1 CrossDelta / CrossFD group.
	if st.kind == compactStreamCrossDelta {
		if aggCrossDeltaGroupOnChunk(st, specs, acc, groupMask, base, chunkRows, mask, surv, sc) {
			return true
		}
	}
	if st.kind == compactStreamCrossFD {
		if aggCrossFDGroupOnChunk(st, specs, acc, groupMask, base, chunkRows, mask, surv, sc) {
			return true
		}
	}

	// Fallback: invoke single-agg path for each spec in groupMask.
	fullLeaf := base == 0 && chunkRows == st.count && surv == chunkRows
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		if !aggStreamOnChunk(st, &specs[idx], base, chunkRows, mask, surv, fullLeaf, &acc[idx], sc) {
			return false
		}
	}
	return true
}

func aggALPDecimalGroupOnChunk(
	alp *ALPView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	fullChunk bool,
	sc *LateMatScratch,
) bool {
	if alp.mode != ALPModeDecimalFOR && alp.mode != ALPModeDecimalDelta {
		return false
	}
	if surv == 0 {
		return true
	}
	var targetScale uint8
	scaleSet := false
	needSum, needMin, needMax := false, false, false
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		sp := &specs[idx]
		switch sp.Op {
		case LeafAggCount:
		case LeafAggSumDecimal:
			needSum = true
			if !scaleSet {
				targetScale = sp.Scale
				scaleSet = true
			} else if sp.Scale != targetScale {
				return false
			}
		case LeafAggMinDecimal:
			needMin = true
			if !scaleSet {
				targetScale = sp.Scale
				scaleSet = true
			} else if sp.Scale != targetScale {
				return false
			}
		case LeafAggMaxDecimal:
			needMax = true
			if !scaleSet {
				targetScale = sp.Scale
				scaleSet = true
			} else if sp.Scale != targetScale {
				return false
			}
		default:
			return false
		}
	}
	if !scaleSet {
		// Count-only group.
		for gm := groupMask; gm != 0; {
			idx := bits.TrailingZeros32(gm)
			gm &= gm - 1
			acc[idx].Count += int64(surv)
		}
		return true
	}
	if alp.scale > targetScale {
		return false
	}
	factor, ok := pow10Int64(int(targetScale - alp.scale))
	if !ok {
		return false
	}
	// Seek exception cursor to first exception >= base once per chunk.
	excAt := 0
	nextExc := uint32(math.MaxUint32)
	if alp.excCount > 0 {
		lo, hi := 0, alp.excCount
		target := uint32(base)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if alp.excPosAt(mid) < target {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		excAt = lo
		if excAt < alp.excCount {
			nextExc = alp.excPosAt(excAt)
		}
	}

	var rawSum int64
	var rawMin, rawMax int64
	rawHas := false
	var excSum int64
	var excMin, excMax int64
	excHas := false

	processRowVal := func(m int64) bool {
		if needSum {
			if !rawHas {
				rawSum = m
			} else {
				s, good := checkedAddInt64(rawSum, m)
				if !good {
					return false
				}
				rawSum = s
			}
		}
		if needMin && (!rawHas || m < rawMin) {
			rawMin = m
		}
		if needMax && (!rawHas || m > rawMax) {
			rawMax = m
		}
		rawHas = true
		return true
	}
	processExcRow := func(row int) bool {
		raw, err := alp.DecodeALPDecimalStringInto(sc.rawBuf[:0], row)
		if err != nil {
			return false
		}
		sc.rawBuf = raw
		m, good := parseDecimalAtScale(raw, targetScale)
		if !good {
			return false
		}
		if needSum {
			if !excHas {
				excSum = m
			} else {
				s, g := checkedAddInt64(excSum, m)
				if !g {
					return false
				}
				excSum = s
			}
		}
		if needMin && (!excHas || m < excMin) {
			excMin = m
		}
		if needMax && (!excHas || m > excMax) {
			excMax = m
		}
		excHas = true
		return true
	}

	var buf [264]int64
	w := int(alp.width)
	if alp.mode == ALPModeDecimalFOR {
		// Chunk rows are <= 256; unpack 8-aligned start covering [base, base+chunkRows).
		alignedStart := (base / 8) * 8
		skip := base - alignedStart
		total := skip + chunkRows
		if total <= len(buf) {
			at := (alignedStart / 8) * w
			bn := columnbatch.PackedByteLen(total, w)
			if at < 0 || bn < 0 || at+bn > len(alp.packed) {
				return false
			}
			columnbatch.UnpackFORInt64(buf[:total], alp.packed[at:at+bn], alp.base, w)
			vals := buf[skip:total]
			noExc := nextExc >= uint32(base+chunkRows)
			if fullChunk && noExc {
				for i := range chunkRows {
					if !processRowVal(vals[i]) {
						return false
					}
				}
			} else if noExc {
				aw := mask.activeWords()
				for wi := range aw {
					mw := mask.words[wi]
					off := wi * 64
					for mw != 0 {
						bit := bits.TrailingZeros64(mw)
						mw &= mw - 1
						if !processRowVal(vals[off+bit]) {
							return false
						}
					}
				}
			} else {
				aw := mask.activeWords()
				for wi := range aw {
					mw := mask.words[wi]
					off := wi * 64
					for mw != 0 {
						bit := bits.TrailingZeros64(mw)
						mw &= mw - 1
						local := off + bit
						row := uint32(base + local)
						for nextExc < row {
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
						}
						if row == nextExc {
							if !processExcRow(int(row)) {
								return false
							}
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
							continue
						}
						if !processRowVal(vals[local]) {
							return false
						}
					}
				}
			}
		} else {
			return false
		}
	} else {
		// ALPModeDecimalDelta: single forward pass over [0..base+chunkRows) in 256-row blocks.
		endRow := base + chunkRows
		running := alp.base
		if base == 0 {
			if nextExc == 0 {
				if mask.hasBit(0) {
					if !processExcRow(0) {
						return false
					}
				}
				excAt++
				if excAt < alp.excCount {
					nextExc = alp.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
			} else if mask.hasBit(0) {
				if !processRowVal(running) {
					return false
				}
			}
		}
		// Advance running state up to base-1 if base > 0 (using block unpack, zero per-row calls).
		for dStart := 0; dStart < base-1; dStart += len(buf) {
			n := min(len(buf), base-1-dStart)
			at := (dStart / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			if at < 0 || bn < 0 || at+bn > len(alp.packed) {
				return false
			}
			columnbatch.UnpackFORInt64(buf[:n], alp.packed[at:at+bn], alp.dBase, w)
			for i := range n {
				running += buf[i]
			}
		}
		// Decode chunk [max(base,1)..endRow) sequentially.
		startDelta := base - 1
		if startDelta < 0 {
			startDelta = 0
		}
		deltaCount := (endRow - 1) - startDelta
		if deltaCount > 0 {
			alignedStart := (startDelta / 8) * 8
			skip := startDelta - alignedStart
			total := skip + deltaCount
			if total <= len(buf) {
				at := (alignedStart / 8) * w
				bn := columnbatch.PackedByteLen(total, w)
				if at < 0 || bn < 0 || at+bn > len(alp.packed) {
					return false
				}
				columnbatch.UnpackFORInt64(buf[:total], alp.packed[at:at+bn], alp.dBase, w)
				deltas := buf[skip:total]
				noExc := nextExc >= uint32(endRow)
				if fullChunk && noExc {
					for i := range deltaCount {
						running += deltas[i]
						if !processRowVal(running) {
							return false
						}
					}
				} else if noExc {
					for i := range deltaCount {
						running += deltas[i]
						row := startDelta + i + 1
						local := row - base
						if mask.hasBit(local) {
							if !processRowVal(running) {
								return false
							}
						}
					}
				} else {
					for i := range deltaCount {
						running += deltas[i]
						row := uint32(startDelta + i + 1)
						local := int(row) - base
						if !mask.hasBit(local) {
							continue
						}
						for nextExc < row {
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
						}
						if row == nextExc {
							if !processExcRow(int(row)) {
								return false
							}
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
							continue
						}
						if !processRowVal(running) {
							return false
						}
					}
				}
			} else {
				return false
			}
		}
	}

	// Merge scaled raw values + already-scaled exception values into acc.
	var chunkSum, chunkMin, chunkMax int64
	chunkHas := false
	if rawHas {
		if needSum {
			s, good := checkedScaleInt64(rawSum, factor)
			if !good {
				return false
			}
			chunkSum = s
		}
		if needMin {
			m, good := checkedScaleInt64(rawMin, factor)
			if !good {
				return false
			}
			chunkMin = m
		}
		if needMax {
			m, good := checkedScaleInt64(rawMax, factor)
			if !good {
				return false
			}
			chunkMax = m
		}
		chunkHas = true
	}
	if excHas {
		if !chunkHas {
			chunkSum, chunkMin, chunkMax = excSum, excMin, excMax
			chunkHas = true
		} else {
			if needSum {
				s, good := checkedAddInt64(chunkSum, excSum)
				if !good {
					return false
				}
				chunkSum = s
			}
			if needMin && excMin < chunkMin {
				chunkMin = excMin
			}
			if needMax && excMax > chunkMax {
				chunkMax = excMax
			}
		}
	}
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		sp := &specs[idx]
		if sp.Op == LeafAggCount {
			acc[idx].Count += int64(surv)
			continue
		}
		acc[idx].Scale = targetScale
		if !chunkHas {
			continue
		}
		switch sp.Op {
		case LeafAggSumDecimal:
			if !acc[idx].HasValue {
				acc[idx].HasValue = true
				acc[idx].IntVal = chunkSum
			} else {
				s, good := checkedAddInt64(acc[idx].IntVal, chunkSum)
				if !good {
					return false
				}
				acc[idx].IntVal = s
			}
		case LeafAggMinDecimal:
			if !acc[idx].HasValue || chunkMin < acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = chunkMin
			}
		case LeafAggMaxDecimal:
			if !acc[idx].HasValue || chunkMax > acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = chunkMax
			}
		}
	}
	return true
}

func aggStreamOnChunk(
	st *compactStreamView,
	sp *LeafAggSpec,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	fullLeaf bool,
	acc *LeafAggAcc,
	sc *LateMatScratch,
) bool {
	// O(1) full-leaf shortcuts using compressed stream metadata.
	if fullLeaf {
		switch st.kind {
		case compactStreamPrefixInt:
			if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
				n := int64(st.count)
				switch sp.Op {
				case LeafAggCount:
					acc.Count += n
					return true
				case LeafAggMinInt, LeafAggMaxInt:
					if mn, mx, found, sup := st.countIntegerExtrema(); sup && found {
						if sp.Op == LeafAggMinInt {
							return aggAddInt(acc, mn, sp.Op)
						}
						return aggAddInt(acc, mx, sp.Op)
					}
				case LeafAggSumInt:
					if sum, ok := closedFormLinearSum(first, step, n); ok {
						return aggAddInt(acc, sum, sp.Op)
					}
					return false
				}
			}
		case compactStreamFOR:
			if st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && st.validIntegerFORData() {
				switch sp.Op {
				case LeafAggCount:
					acc.Count += int64(st.count)
					return true
				case LeafAggMinInt, LeafAggMaxInt:
					if mn, mx, found, sup := st.countIntegerExtrema(); sup && found {
						if sp.Op == LeafAggMinInt {
							return aggAddInt(acc, mn, sp.Op)
						}
						return aggAddInt(acc, mx, sp.Op)
					}
				case LeafAggSumInt:
					if st.width == 8 || st.width == 16 || st.width == 32 {
						fBase := int64(binary.LittleEndian.Uint64(st.data))
						var sumD uint64
						switch st.width {
						case 8:
							sumD, _, _ = sumMinMaxPacked8SIMD(st.data[8:], st.count)
						case 16:
							sumD, _, _ = sumMinMaxPacked16SIMD(st.data[8:], st.count)
						case 32:
							sumD, _, _ = sumMinMaxPacked32SIMD(st.data[8:], st.count)
						}
						if sumD > math.MaxInt64 {
							return false
						}
						cur := int64(0)
						if acc.HasValue {
							cur = acc.IntVal
						}
						baseTotal, ok := checkedMulAddInt64(cur, fBase, st.count)
						if !ok {
							return false
						}
						total, ok := checkedAddInt64(baseTotal, int64(sumD))
						if !ok {
							return false
						}
						acc.HasValue = true
						acc.IntVal = total
						return true
					}
				}
			}
		case compactStreamDictionary:
			if sp.Op == LeafAggCount && st.width == 1 && st.dictCount == 2 {
				e0, ok0 := st.dictionaryEntry(0)
				e1, ok1 := st.dictionaryEntry(1)
				if ok0 && ok1 {
					n0 := bytes.Equal(e0, []byte("null"))
					n1 := bytes.Equal(e1, []byte("null"))
					switch {
					case !n0 && !n1:
						acc.Count += int64(st.count)
					case n0 && n1:
					default:
						ones := int64(popcountBytesMasked(st.data, st.count))
						if n0 {
							acc.Count += ones
						} else {
							acc.Count += int64(st.count) - ones
						}
					}
					return true
				}
			}
		case compactStreamStructural:
			if openStructuralColumnInto(&sc.colCache, st.data, false) == nil && sc.colCache.kind == StructuralALP {
				alp := &sc.colCache.alp
				if (alp.mode == ALPModeDecimalFOR || alp.mode == ALPModeDecimalDelta) && alp.excCount == 0 && alp.scale <= sp.Scale {
					switch sp.Op {
					case LeafAggCount:
						acc.Count += int64(alp.rows)
						return true
					case LeafAggMinDecimal, LeafAggMaxDecimal:
						factor, ok := pow10Int64(int(sp.Scale - alp.scale))
						if ok {
							val := alp.minVal
							if sp.Op == LeafAggMaxDecimal {
								val = alp.maxVal
							}
							if scaled, ok := checkedScaleInt64(val, factor); ok {
								acc.Scale = sp.Scale
								return aggAddInt(acc, scaled, sp.Op)
							}
						}
						return false
					}
				}
			}
		}
	}

	// Fast integer streams (FOR / Delta / DeltaPack / bare PrefixInt / RankAffine).
	if sp.Op == LeafAggCount || sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt {
		switch st.kind {
		case compactStreamFOR:
			if st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && st.validIntegerFORData() {
				if sp.Op == LeafAggCount {
					acc.Count += int64(surv)
					return true
				}
				fBase := int64(binary.LittleEndian.Uint64(st.data))
				width := int(st.width)
				packed := st.data[8:]
				aw := mask.activeWords()
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						local := wi*64 + bit
						var iv int64
						if width == 0 {
							iv = fBase
						} else {
							iv = int64(uint64(fBase) + compactReadBits(packed, (base+local)*width, width))
						}
						if !aggAddInt(acc, iv, sp.Op) {
							return false
						}
					}
				}
				return true
			}
		case compactStreamDelta, compactStreamDeltaPack, compactStreamPrefixInt, compactStreamRankAffine:
			bare := st.kind == compactStreamDelta || st.kind == compactStreamDeltaPack ||
				(len(st.data) >= 2 && st.data[0]&1 == 0 && st.dictCount == 2 && len(st.dictDir) == 4 &&
					binary.LittleEndian.Uint32(st.dictDir) == 0 && len(st.dictData) == 0)
			if bare {
				if sp.Op == LeafAggCount {
					acc.Count += int64(surv)
					return true
				}
				aw := mask.activeWords()
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						local := wi*64 + bit
						iv, ok := compactStreamIntegerValue(st, base+local)
						if !ok || !aggAddInt(acc, iv, sp.Op) {
							return false
						}
					}
				}
				return true
			}
		}
	}

	// Fast ALP1 exact decimal stream (FOR & Delta, block unpack, advancing exc cursor).
	if (sp.Op == LeafAggCount || sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal) &&
		st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		alp := &sc.colCache.alp
		if sp.Op == LeafAggCount {
			acc.Count += int64(surv)
			return true
		}
		// Find slot index inside specs? Use single-element local slice wrapper.
		oneSpec := [1]LeafAggSpec{*sp}
		oneAcc := [1]LeafAggAcc{*acc}
		if aggALPDecimalGroupOnChunk(alp, oneSpec[:], oneAcc[:], 1, base, chunkRows, mask, surv, surv == chunkRows, sc) {
			*acc = oneAcc[0]
			return true
		}
	}

	// Fast 1-bit dictionary COUNT via word-wide POPCNT (zero row-by-row bit extraction!).
	if sp.Op == LeafAggCount && st.kind == compactStreamDictionary && st.width == 1 && st.dictCount == 2 && (base&63) == 0 {
		e0, ok0 := st.dictionaryEntry(0)
		e1, ok1 := st.dictionaryEntry(1)
		if ok0 && ok1 {
			n0 := bytes.Equal(e0, []byte("null"))
			n1 := bytes.Equal(e1, []byte("null"))
			switch {
			case !n0 && !n1:
				acc.Count += int64(surv)
			case n0 && n1:
			default:
				aw := mask.activeWords()
				baseByte := base >> 3
				for wi := range aw {
					w := mask.words[wi]
					if w == 0 {
						continue
					}
					off := baseByte + wi*8
					var dw uint64
					if off+8 <= len(st.data) {
						dw = binary.LittleEndian.Uint64(st.data[off : off+8])
					} else {
						for b := 0; off+b < len(st.data) && b < 8; b++ {
							dw |= uint64(st.data[off+b]) << uint(b*8)
						}
					}
					if !n0 {
						dw = ^dw
					}
					acc.Count += int64(bits.OnesCount64(w & dw))
				}
			}
			return true
		}
	}

	// Fast dictionary stream: pre-parse <=256 dictionary entries once per chunk.
	if st.kind == compactStreamDictionary && st.dictCount <= 256 {
		var isNonNull [256]bool
		var vals [256]int64
		for id := range st.dictCount {
			entry, ok := st.dictionaryEntry(id)
			if !ok {
				return false
			}
			if bytes.Equal(entry, []byte("null")) {
				continue
			}
			isNonNull[id] = true
			switch sp.Op {
			case LeafAggCount:
			case LeafAggSumInt, LeafAggMinInt, LeafAggMaxInt:
				iv, ok := CanonicalIntValue(entry)
				if !ok {
					return false
				}
				vals[id] = iv
			case LeafAggSumDecimal, LeafAggMinDecimal, LeafAggMaxDecimal:
				m, ok := parseDecimalAtScale(entry, sp.Scale)
				if !ok {
					return false
				}
				vals[id] = m
			default:
				return false
			}
		}
		if sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal {
			acc.Scale = sp.Scale
		}
		aw := mask.activeWords()
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				local := wi*64 + bit
				id := int(compactReadBits(st.data, (base+local)*int(st.width), int(st.width)))
				if id < 0 || id >= st.dictCount || id >= len(isNonNull) {
					return false
				}
				if !isNonNull[id] {
					continue
				}
				if sp.Op == LeafAggCount {
					acc.Count++
				} else if !aggAddInt(acc, vals[id], sp.Op) {
					return false
				}
			}
		}
		return true
	}

	// Generic masked stream row fallback.
	aw := mask.activeWords()
	for wi := range aw {
		w := mask.words[wi]
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			row := base + wi*64 + bit
			if !aggStreamRow(st, sp, row, acc, sc) {
				return false
			}
		}
	}
	return true
}

func aggStreamRow(st *compactStreamView, sp *LeafAggSpec, row int, acc *LeafAggAcc, sc *LateMatScratch) bool {
	if st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD {
		return vcc1AggStreamRow(st, sp, row, acc, sc)
	}
	if sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt {
		if iv, ok := compactStreamIntegerValue(st, row); ok {
			return aggAddInt(acc, iv, sp.Op)
		}
	}
	raw, ok := st.appendValue(sc.rawBuf[:0], row)
	if !ok {
		return false
	}
	sc.rawBuf = raw
	return aggRawValue(sp, raw, acc)
}
