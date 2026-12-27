package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// TimeBucketAggOp selects an aggregate computed by AggregateEncodedTimeBucketDict.
type TimeBucketAggOp uint8

const (
	TimeBucketAggCountStar TimeBucketAggOp = iota
	TimeBucketAggCountCol
	TimeBucketAggSum
	TimeBucketAggMin
	TimeBucketAggMax
	TimeBucketAggAvg
)

// TimeBucketAggSpec describes one aggregate column computed per (bucket, groupCode).
type TimeBucketAggSpec struct {
	Col int
	Op  TimeBucketAggOp
}

// TimeBucketAggState holds one aggregate accumulator for a (bucket, groupCode) group.
type TimeBucketAggState struct {
	ColType    ColType
	Scale      int8
	HasExtreme bool
	Count      int64
	SumI64     int64
	SumF64     float64
	MinI64     int64
	MaxI64     int64
	MinF64     float64
	MaxF64     float64
	Overflow   bool
}

// TimeBucketDictKey identifies one (bucket, groupCode) group inside a single stripe.
type TimeBucketDictKey struct {
	Bucket     int64
	GroupCode  uint32 // compact index into GroupBytesOff/Len or GroupI64 when !GroupNull && HasGroupCol
	BucketNull bool
	GroupNull  bool
}

// TimeBucketDictResult stores a single stripe's grouped aggregates plus only the
// distinct group dictionary values referenced by Keys (copied once per block).
type TimeBucketDictResult struct {
	HasGroupCol   bool
	GroupType     ColType
	GroupScale    int8
	Keys          []TimeBucketDictKey
	Aggs          []TimeBucketAggState // len == len(Keys) * len(specs)
	GroupBytesOff []uint32
	GroupBytesLen []uint32
	GroupArena    []byte
	GroupI64      []int64
	// Reusable internal scratch:
	tab            []uint32
	seenCode       []uint32 // maps original dict code -> compact code+1
	aggCols        []stripeColInfo
	aggI64Bufs     [][]int64
	aggF64Bufs     [][]float64
	aggConstI      []int64
	aggConstF      []float64
	aggMode        []uint8 // 0=none/allNull, 1=constI64, 2=constF64, 3=i64Buf, 4=f64Buf, 5=nullCheckOnly, 6=alpFusedInt
	aggALPMeta     []alpMeta
	aggALPExcPos   []int
	aggALPExcNext  []int
	alpIntSet      []uint8 // 1 when integer accumulator holds >=1 non-exception ALP mantissa
	hasCachedBk    bool
	cachedBk       int64
	cachedBkNull   bool
	cachedGen      uint32
	cachedCodeGen  [65]uint32
	cachedCodeSlot [65]uint32
}

func (r *TimeBucketDictResult) reset() {
	r.HasGroupCol = false
	r.GroupType = TypeDynamic
	r.GroupScale = 0
	r.Keys = r.Keys[:0]
	r.Aggs = r.Aggs[:0]
	r.GroupBytesOff = r.GroupBytesOff[:0]
	r.GroupBytesLen = r.GroupBytesLen[:0]
	r.GroupArena = r.GroupArena[:0]
	r.GroupI64 = r.GroupI64[:0]
	if len(r.tab) > 0 {
		clear(r.tab)
	}
	if len(r.seenCode) > 0 {
		clear(r.seenCode)
	}
	r.hasCachedBk = false
	r.cachedGen++
	if r.cachedGen == 0 {
		clear(r.cachedCodeGen[:])
		r.cachedGen = 1
	}
}

func (r *TimeBucketDictResult) findOrInsert(bucket int64, bucketNull bool, gCode uint32, gNull bool, nSpecs int) int {
	// Single-bucket direct array cache (handles up to 64 dict codes + NULL with 0 hashing!).
	if r.hasCachedBk && r.cachedBk == bucket && r.cachedBkNull == bucketNull {
		var ci int
		if gNull {
			ci = 64
		} else if gCode < 64 {
			ci = int(gCode)
		} else {
			ci = -1
		}
		if ci >= 0 && r.cachedCodeGen[ci] == r.cachedGen {
			return int(r.cachedCodeSlot[ci])
		}
	}

	keys := r.Keys
	tab := r.tab
	if len(tab) == 0 {
		tab = make([]uint32, 64)
		r.tab = tab
	} else if (len(keys)+1)*2 > len(tab) {
		newCap := len(tab) * 2
		tab = make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range keys {
			k := &keys[i]
			h := hashTBKey(k.Bucket, k.BucketNull, k.GroupCode, k.GroupNull) & mask
			for tab[h] != 0 {
				h = (h + 1) & mask
			}
			tab[h] = uint32(i + 1)
		}
		r.tab = tab
	}
	mask := uint64(len(tab) - 1)
	h := hashTBKey(bucket, bucketNull, gCode, gNull) & mask
	var idx int
	for {
		entry := tab[h]
		if entry == 0 {
			idx = len(keys)
			keys = append(keys, TimeBucketDictKey{
				Bucket:     bucket,
				GroupCode:  gCode,
				BucketNull: bucketNull,
				GroupNull:  gNull,
			})
			r.Keys = keys
			base := len(r.Aggs)
			need := base + nSpecs
			if cap(r.Aggs) >= need {
				r.Aggs = r.Aggs[:need]
				clear(r.Aggs[base:need])
			} else {
				newCap := max(cap(r.Aggs)*2, need, 64)
				grown := make([]TimeBucketAggState, need, newCap)
				copy(grown, r.Aggs)
				r.Aggs = grown
			}
			if cap(r.alpIntSet) >= need {
				r.alpIntSet = r.alpIntSet[:need]
				clear(r.alpIntSet[base:need])
			} else {
				newCap := max(cap(r.alpIntSet)*2, need, 64)
				grown := make([]uint8, need, newCap)
				copy(grown, r.alpIntSet)
				r.alpIntSet = grown
			}
			tab[h] = uint32(idx + 1)
			break
		}
		cand := int(entry - 1)
		k := &keys[cand]
		if k.Bucket == bucket && k.BucketNull == bucketNull && k.GroupCode == gCode && k.GroupNull == gNull {
			idx = cand
			break
		}
		h = (h + 1) & mask
	}

	if !r.hasCachedBk || r.cachedBk != bucket || r.cachedBkNull != bucketNull {
		r.hasCachedBk = true
		r.cachedBk = bucket
		r.cachedBkNull = bucketNull
		r.cachedGen++
		if r.cachedGen == 0 {
			clear(r.cachedCodeGen[:])
			r.cachedGen = 1
		}
	}
	var ci int
	if gNull {
		ci = 64
	} else if gCode < 64 {
		ci = int(gCode)
	} else {
		ci = -1
	}
	if ci >= 0 {
		r.cachedCodeGen[ci] = r.cachedGen
		r.cachedCodeSlot[ci] = uint32(idx)
	}
	return idx
}

func hashTBKey(bucket int64, bucketNull bool, gCode uint32, gNull bool) uint64 {
	var h uint64
	if bucketNull {
		h = 0x9e3779b97f4a7c15
	} else {
		h = uint64(bucket) * 0x9e3779b97f4a7c15
	}
	var g uint64
	if gNull {
		g = 0xbf58476d1ce4e5b9
	} else {
		g = (uint64(gCode) + 1) * 0x517cc1b727220a95
	}
	h ^= g
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

// AggregateEncodedTimeBucketDict aggregates GROUP BY (tsCol / bucketWidth)[*bucketWidth]
// (exact SQL truncation-toward-zero for positive bucketWidth) and optional groupCol
// (EncDict, EncRLE, EncConst, or EncAllNull) directly on compressed stripes.
//
// On EncDoD timestamps, any 64-row mini-block where minVal/bucketWidth == maxVal/bucketWidth
// skips delta-of-delta decoding completely. When groupCol is dict/RLE/const encoded,
// aggregation indexes directly by integer code and copies only referenced dictionary
// entries once per block.
//
// Returns (true, nil) when handled, (false, nil) to decline for fallback.
func AggregateEncodedTimeBucketDict(
	stripe []byte,
	tsCol int,
	bucketWidth int64,
	multiplyBack bool,
	groupCol int,
	aggSpecs []TimeBucketAggSpec,
	sel []uint32,
	hasSel bool,
	dst *TimeBucketDictResult,
	sc *CompressedOpScratch,
) (bool, error) {
	if bucketWidth <= 0 || dst == nil {
		return false, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	dst.reset()
	nSpecs := len(aggSpecs)

	// Locate all required columns with ONE header + CRC32C pass.
	var stackIdxs [16]int
	var stackInfos [16]stripeColInfo
	needCols := 1
	if groupCol >= 0 {
		needCols++
	}
	needCols += nSpecs
	var colIdxs []int
	var colInfos []stripeColInfo
	if needCols <= len(stackIdxs) {
		colIdxs = stackIdxs[:needCols]
		colInfos = stackInfos[:needCols]
	} else {
		colIdxs = make([]int, needCols)
		colInfos = make([]stripeColInfo, needCols)
	}
	colIdxs[0] = tsCol
	gSlot := -1
	pos := 1
	if groupCol >= 0 {
		gSlot = pos
		colIdxs[pos] = groupCol
		pos++
	}
	aggInfoBase := pos
	for i := 0; i < nSpecs; i++ {
		if aggSpecs[i].Op == TimeBucketAggCountStar {
			colIdxs[pos] = tsCol // dummy valid col index
		} else {
			colIdxs[pos] = aggSpecs[i].Col
		}
		pos++
	}
	if err := locateStripeColsMulti(stripe, colIdxs, colInfos); err != nil {
		return false, err
	}

	tci := &colInfos[0]
	if tci.colType != TypeInt64 {
		return false, nil
	}
	rows := tci.rows
	if rows == 0 || (hasSel && len(sel) == 0) {
		return true, nil
	}
	if hasSel {
		for i, r := range sel {
			if int(r) >= rows || (i > 0 && r < sel[i-1]) {
				return false, ErrBoundsExceeded
			}
		}
	}
	switch tci.enc {
	case EncDoD, EncRLE, EncConst, EncDeltaFOR, EncAllNull, EncRaw:
	default:
		return false, nil
	}

	// Prepare optional group column metadata & integer code array (zero string decoding!).
	hasGroup := groupCol >= 0
	var gci stripeColInfo
	var dv dictLikeView
	var gCodes []uint32
	gAllNull := false
	gConst := false
	if hasGroup {
		gci = colInfos[gSlot]
		dst.HasGroupCol = true
		dst.GroupType = gci.colType
		dst.GroupScale = gci.scale
		if gci.allNull || gci.enc == EncAllNull {
			gAllNull = true
		} else {
			var ok bool
			var err error
			dv, sc.dictOffs, ok, err = parseDictLikeMeta(&gci, sc.dictOffs)
			if err != nil {
				return false, err
			}
			if !ok {
				return false, nil
			}
			switch gci.enc {
			case EncConst:
				gConst = true
			case EncDict:
				bw, packed := dv.dictPacked()
				gCodes = sc.ensureU32(rows)
				unpackUint32(gCodes, packed, bw)
			case EncRLE:
				gCodes = sc.ensureU32(rows)
				row := 0
				off := 0
				for r := 0; r < dv.rleRuns; r++ {
					runLen := int(binary.LittleEndian.Uint16(dv.rleData[off : off+2]))
					code := uint32(binary.LittleEndian.Uint16(dv.rleData[off+2 : off+4]))
					off += 4
					if runLen == 0 || row+runLen > rows || code >= uint32(dv.dictCount) {
						return false, ErrCorruptStream
					}
					for i := row; i < row+runLen; i++ {
						gCodes[i] = code
					}
					row += runLen
				}
				if row != rows {
					return false, ErrCorruptStream
				}
			}
		}
	}

	// Prepare aggregate columns (decode numeric buffers once using reusable scratch).
	dst.aggCols = growScratch(dst.aggCols, nSpecs)
	dst.aggI64Bufs = growScratch(dst.aggI64Bufs, nSpecs)
	dst.aggF64Bufs = growScratch(dst.aggF64Bufs, nSpecs)
	dst.aggConstI = growScratch(dst.aggConstI, nSpecs)
	dst.aggConstF = growScratch(dst.aggConstF, nSpecs)
	dst.aggMode = growScratch(dst.aggMode, nSpecs)
	dst.aggALPMeta = growScratch(dst.aggALPMeta, nSpecs)
	dst.aggALPExcPos = growScratch(dst.aggALPExcPos, nSpecs)
	dst.aggALPExcNext = growScratch(dst.aggALPExcNext, nSpecs)
	dst.alpIntSet = dst.alpIntSet[:0]

	hasALPIntAgg := false
	allCountStar := true
	for i := 0; i < nSpecs; i++ {
		op := aggSpecs[i].Op
		if op == TimeBucketAggCountStar {
			dst.aggMode[i] = 0
			continue
		}
		allCountStar = false
		aci := colInfos[aggInfoBase+i]
		dst.aggCols[i] = aci
		if op == TimeBucketAggCountCol {
			if aci.allNull || aci.enc == EncAllNull {
				dst.aggMode[i] = 0
			} else {
				dst.aggMode[i] = 5
			}
			continue
		}
		if aci.allNull || aci.enc == EncAllNull {
			dst.aggMode[i] = 0
			continue
		}
		switch aci.colType {
		case TypeInt64, TypeDecimal:
			if aci.enc == EncConst {
				if len(aci.data) != 8 {
					return false, ErrCorruptStream
				}
				dst.aggConstI[i] = int64(binary.LittleEndian.Uint64(aci.data))
				dst.aggMode[i] = 1
			} else {
				buf := growScratch(dst.aggI64Bufs[i], rows)
				sc.wideCol.Reset()
				sc.wideCol.Type = aci.colType
				sc.wideCol.Scale = aci.scale
				sc.wideCol.I64 = buf
				if err := decodeInt64Column(&sc.wideBatch, &sc.wideCol, aci.enc, rows, aci.data); err != nil {
					return false, err
				}
				dst.aggI64Bufs[i] = sc.wideCol.I64
				dst.aggMode[i] = 3
			}
		case TypeFloat64:
			if aci.enc == EncConst {
				if len(aci.data) != 8 {
					return false, ErrCorruptStream
				}
				v := math.Float64frombits(binary.LittleEndian.Uint64(aci.data))
				if math.IsNaN(v) && (op == TimeBucketAggMin || op == TimeBucketAggMax) {
					return false, nil
				}
				dst.aggConstF[i] = v
				dst.aggMode[i] = 2
			} else if aci.enc == EncALP && (op == TimeBucketAggMin || op == TimeBucketAggMax || op == TimeBucketAggSum) {
				// Fused integer-domain EncALP aggregation: unpack mantissas directly
				// into int64 with zero per-row float64 conversion, converting ONCE per group!
				am, err := parseALPMeta(aci.data, rows)
				if err != nil {
					return false, err
				}
				buf := growScratch(dst.aggI64Bufs[i], rows)
				am.unpackMantissas(buf)
				dst.aggI64Bufs[i] = buf
				dst.aggALPMeta[i] = am
				dst.aggALPExcPos[i] = 0
				if am.excCount > 0 {
					dst.aggALPExcNext[i] = int(binary.LittleEndian.Uint32(am.excIdx[0:4]))
				} else {
					dst.aggALPExcNext[i] = rows
				}
				dst.aggMode[i] = 6
				hasALPIntAgg = true
			} else {
				buf := growScratch(dst.aggF64Bufs[i], rows)
				sc.wideCol.Reset()
				sc.wideCol.Type = TypeFloat64
				sc.wideCol.F64 = buf
				if err := decodeFloat64Column(&sc.wideBatch, &sc.wideCol, aci.enc, rows, aci.data); err != nil {
					return false, err
				}
				dst.aggF64Bufs[i] = sc.wideCol.F64
				dst.aggMode[i] = 4
			}
		default:
			return false, nil
		}
	}

	// Row accumulation helper.
	declined := false
	addRow := func(bucket int64, bucketNull bool, row int) {
		var gCode uint32
		gNull := false
		if hasGroup {
			if gAllNull || (gci.hasNulls && gci.isNull(row)) {
				gNull = true
			} else if !gConst {
				gCode = gCodes[row]
			}
		}
		gIdx := dst.findOrInsert(bucket, bucketNull, gCode, gNull, nSpecs)
		aggs := dst.Aggs[gIdx*nSpecs:]
		for i := 0; i < nSpecs; i++ {
			st := &aggs[i]
			op := aggSpecs[i].Op
			if op == TimeBucketAggCountStar {
				st.Count++
				continue
			}
			mode := dst.aggMode[i]
			if mode == 0 {
				continue
			}
			aci := &dst.aggCols[i]
			if aci.hasNulls && aci.isNull(row) {
				continue
			}
			if mode == 5 {
				st.Count++
				continue
			}
			switch mode {
			case 1, 3:
				var v int64
				if mode == 1 {
					v = dst.aggConstI[i]
				} else {
					v = dst.aggI64Bufs[i][row]
				}
				st.ColType = aci.colType
				st.Scale = aci.scale
				switch op {
				case TimeBucketAggSum, TimeBucketAggAvg:
					sum, overflow := addInt64Checked(st.SumI64, v)
					if overflow {
						st.Overflow = true
						declined = true
						return
					}
					st.SumI64 = sum
					st.Count++
				case TimeBucketAggMin, TimeBucketAggMax:
					if !st.HasExtreme {
						st.MinI64 = v
						st.MaxI64 = v
						st.HasExtreme = true
					} else if v < st.MinI64 {
						st.MinI64 = v
					} else if v > st.MaxI64 {
						st.MaxI64 = v
					}
					st.Count++
				}
			case 2, 4:
				var v float64
				if mode == 2 {
					v = dst.aggConstF[i]
				} else {
					v = dst.aggF64Bufs[i][row]
				}
				if math.IsNaN(v) && (op == TimeBucketAggMin || op == TimeBucketAggMax) {
					declined = true
					return
				}
				st.ColType = TypeFloat64
				switch op {
				case TimeBucketAggSum, TimeBucketAggAvg:
					st.SumF64 += v
					st.Count++
				case TimeBucketAggMin, TimeBucketAggMax:
					if !st.HasExtreme {
						st.MinF64 = v
						st.MaxF64 = v
						st.HasExtreme = true
					} else if v < st.MinF64 {
						st.MinF64 = v
					} else if v > st.MaxF64 {
						st.MaxF64 = v
					}
					st.Count++
				}
			case 6: // Fused integer-domain EncALP (row advances strictly ascending).
				am := &dst.aggALPMeta[i]
				excPos := dst.aggALPExcPos[i]
				excNext := dst.aggALPExcNext[i]
				if excPos < am.excCount {
					for excPos < am.excCount && excNext < row {
						excPos++
						if excPos < am.excCount {
							excNext = int(binary.LittleEndian.Uint32(am.excIdx[excPos*4 : excPos*4+4]))
						} else {
							excNext = rows
						}
					}
					if excPos < am.excCount && excNext == row {
						fv := math.Float64frombits(binary.LittleEndian.Uint64(am.excBits[excPos*8 : excPos*8+8]))
						excPos++
						if excPos < am.excCount {
							excNext = int(binary.LittleEndian.Uint32(am.excIdx[excPos*4 : excPos*4+4]))
						} else {
							excNext = rows
						}
						dst.aggALPExcPos[i] = excPos
						dst.aggALPExcNext[i] = excNext
						if math.IsNaN(fv) && (op == TimeBucketAggMin || op == TimeBucketAggMax) {
							declined = true
							return
						}
						st.ColType = TypeFloat64
						switch op {
						case TimeBucketAggSum:
							st.SumF64 += fv
							st.Count++
						case TimeBucketAggMin, TimeBucketAggMax:
							if !st.HasExtreme {
								st.MinF64 = fv
								st.MaxF64 = fv
								st.HasExtreme = true
							} else if fv < st.MinF64 {
								st.MinF64 = fv
							} else if fv > st.MaxF64 {
								st.MaxF64 = fv
							}
							st.Count++
						}
						continue
					}
					dst.aggALPExcPos[i] = excPos
					dst.aggALPExcNext[i] = excNext
				}
				m := dst.aggI64Bufs[i][row]
				slot := gIdx*nSpecs + i
				st.ColType = TypeFloat64
				switch op {
				case TimeBucketAggSum:
					sum, overflow := addInt64Checked(st.SumI64, m)
					if overflow || sum > alpMaxSafeMantissa || sum < alpMinSafeMantissa {
						declined = true
						return
					}
					st.SumI64 = sum
					dst.alpIntSet[slot] = 1
					st.Count++
				case TimeBucketAggMin, TimeBucketAggMax:
					if dst.alpIntSet[slot] == 0 {
						st.MinI64 = m
						st.MaxI64 = m
						dst.alpIntSet[slot] = 1
					} else if m < st.MinI64 {
						st.MinI64 = m
					} else if m > st.MaxI64 {
						st.MaxI64 = m
					}
					st.Count++
				}
			}
		}
	}

	// Fast bulk count-star addition for a whole mini-block or run when no group column (or const group).
	addBulkCountStar := func(bucket int64, bucketNull bool, cnt int64) {
		if cnt <= 0 {
			return
		}
		gNull := hasGroup && gAllNull
		gIdx := dst.findOrInsert(bucket, bucketNull, 0, gNull, nSpecs)
		aggs := dst.Aggs[gIdx*nSpecs:]
		for i := 0; i < nSpecs; i++ {
			aggs[i].Count += cnt
		}
	}
	canBulkCount := allCountStar && (!hasGroup || gAllNull || (gConst && !gci.hasNulls))

	switch tci.enc {
	case EncAllNull:
		if canBulkCount {
			if hasSel {
				addBulkCountStar(0, true, int64(len(sel)))
			} else {
				addBulkCountStar(0, true, int64(rows))
			}
		} else if hasSel {
			for _, r := range sel {
				addRow(0, true, int(r))
				if declined {
					return false, nil
				}
			}
		} else {
			for r := 0; r < rows; r++ {
				addRow(0, true, r)
				if declined {
					return false, nil
				}
			}
		}

	case EncConst:
		if len(tci.data) != 8 {
			return false, ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(tci.data))
		bk := v / bucketWidth
		if multiplyBack {
			bk *= bucketWidth
		}
		if canBulkCount && !tci.hasNulls {
			if hasSel {
				addBulkCountStar(bk, false, int64(len(sel)))
			} else {
				addBulkCountStar(bk, false, int64(rows))
			}
		} else if hasSel {
			for _, r := range sel {
				ri := int(r)
				if tci.hasNulls && tci.isNull(ri) {
					addRow(0, true, ri)
				} else {
					addRow(bk, false, ri)
				}
				if declined {
					return false, nil
				}
			}
		} else {
			for r := 0; r < rows; r++ {
				if tci.hasNulls && tci.isNull(r) {
					addRow(0, true, r)
				} else {
					addRow(bk, false, r)
				}
				if declined {
					return false, nil
				}
			}
		}

	case EncDoD:
		numBlocks, blocksStart, err := validateDoDHeader(tci.data, rows)
		if err != nil {
			return false, err
		}
		var tmp [dodMiniBlockRows]int64
		selPos := 0
		selLen := len(sel)
		for b := 0; b < numBlocks; b++ {
			rowStart := b << 6
			blockRows := min(rows-rowStart, dodMiniBlockRows)
			rowEnd := rowStart + blockRows
			selMask := ^uint64(0)
			if blockRows < 64 {
				selMask = (uint64(1) << uint(blockRows)) - 1
			}
			if hasSel {
				selMask = 0
				for selPos < selLen && int(sel[selPos]) < rowEnd {
					r := int(sel[selPos])
					if r >= rowStart {
						selMask |= uint64(1) << uint(r-rowStart)
					}
					selPos++
				}
				if selMask == 0 {
					continue
				}
			}
			blockData, err := dodBlockSlice(tci.data, numBlocks, blocksStart, b)
			if err != nil {
				return false, err
			}
			nullWord := tci.nullWord(b, blockRows)
			nullMask := selMask & nullWord
			validMask := selMask &^ nullWord
			if nullMask != 0 {
				if canBulkCount {
					addBulkCountStar(0, true, int64(bits.OnesCount64(nullMask)))
				} else {
					m := nullMask
					for m != 0 {
						bit := bits.TrailingZeros64(m)
						addRow(0, true, rowStart+bit)
						if declined {
							return false, nil
						}
						m &= m - 1
					}
				}
			}
			if validMask == 0 {
				continue
			}
			minVal := int64(binary.LittleEndian.Uint64(blockData[16:24]))
			maxVal := int64(binary.LittleEndian.Uint64(blockData[24:32]))
			if minVal > maxVal {
				return false, ErrCorruptStream
			}
			// For positive bucketWidth, Go's truncation-toward-zero division is
			// monotonic over ALL int64 (including negative timestamps).
			bMin := minVal / bucketWidth
			bMax := maxVal / bucketWidth
			if bMin == bMax {
				bk := bMin
				if multiplyBack {
					bk *= bucketWidth
				}
				if canBulkCount {
					addBulkCountStar(bk, false, int64(bits.OnesCount64(validMask)))
					continue
				}
				for validMask != 0 {
					bit := bits.TrailingZeros64(validMask)
					addRow(bk, false, rowStart+bit)
					if declined {
						return false, nil
					}
					validMask &= validMask - 1
				}
				continue
			}
			// Straddling mini-block: decode only this 64-row block.
			if _, _, err := decodeDoDBlock(blockData, blockRows, nullWord, tmp[:blockRows]); err != nil {
				return false, err
			}
			for validMask != 0 {
				bit := bits.TrailingZeros64(validMask)
				bk := tmp[bit] / bucketWidth
				if multiplyBack {
					bk *= bucketWidth
				}
				addRow(bk, false, rowStart+bit)
				if declined {
					return false, nil
				}
				validMask &= validMask - 1
			}
		}

	default: // EncRLE, EncDeltaFOR, EncRaw
		vals := sc.ensureI64(rows)
		sc.wideCol.Reset()
		sc.wideCol.Type = TypeInt64
		sc.wideCol.I64 = vals
		if err := decodeInt64Column(&sc.wideBatch, &sc.wideCol, tci.enc, rows, tci.data); err != nil {
			return false, err
		}
		if hasSel {
			for _, r := range sel {
				ri := int(r)
				if tci.hasNulls && tci.isNull(ri) {
					addRow(0, true, ri)
				} else {
					bk := vals[ri] / bucketWidth
					if multiplyBack {
						bk *= bucketWidth
					}
					addRow(bk, false, ri)
				}
				if declined {
					return false, nil
				}
			}
		} else {
			for r := 0; r < rows; r++ {
				if tci.hasNulls && tci.isNull(r) {
					addRow(0, true, r)
				} else {
					bk := vals[r] / bucketWidth
					if multiplyBack {
						bk *= bucketWidth
					}
					addRow(bk, false, r)
				}
				if declined {
					return false, nil
				}
			}
		}
	}

	// Convert fused integer-domain EncALP accumulators to float64 ONCE per group!
	if hasALPIntAgg && len(dst.Keys) > 0 {
		nGroups := len(dst.Keys)
		for i := 0; i < nSpecs; i++ {
			if dst.aggMode[i] != 6 {
				continue
			}
			am := &dst.aggALPMeta[i]
			op := aggSpecs[i].Op
			scale := alpPow10[am.exp]
			fac := alpPow10[am.fac]
			for g := 0; g < nGroups; g++ {
				slot := g*nSpecs + i
				if dst.alpIntSet[slot] == 0 {
					continue
				}
				st := &dst.Aggs[slot]
				switch op {
				case TimeBucketAggSum:
					st.SumF64 += float64(st.SumI64) * fac / scale
					st.SumI64 = 0
				case TimeBucketAggMin, TimeBucketAggMax:
					minF := float64(st.MinI64) * fac / scale
					maxF := float64(st.MaxI64) * fac / scale
					if !st.HasExtreme {
						st.MinF64 = minF
						st.MaxF64 = maxF
						st.HasExtreme = true
					} else {
						if minF < st.MinF64 {
							st.MinF64 = minF
						}
						if maxF > st.MaxF64 {
							st.MaxF64 = maxF
						}
					}
				}
			}
		}
	}

	// Copy ONLY referenced distinct group dictionary entries once per block.
	if hasGroup && !gAllNull && len(dst.Keys) > 0 {
		dst.seenCode = growScratch(dst.seenCode, dv.dictCount)
		clear(dst.seenCode)
		compactCount := uint32(0)
		for i := range dst.Keys {
			k := &dst.Keys[i]
			if k.GroupNull {
				continue
			}
			orig := k.GroupCode
			if orig >= uint32(dv.dictCount) {
				return false, ErrCorruptStream
			}
			mapped := dst.seenCode[orig]
			if mapped == 0 {
				compactCount++
				mapped = compactCount
				dst.seenCode[orig] = mapped
				if gci.colType == TypeBytes {
					b := dv.bytesAt(int(orig))
					dst.GroupBytesOff = append(dst.GroupBytesOff, uint32(len(dst.GroupArena)))
					dst.GroupBytesLen = append(dst.GroupBytesLen, uint32(len(b)))
					dst.GroupArena = append(dst.GroupArena, b...)
				} else {
					dst.GroupI64 = append(dst.GroupI64, dv.int64At(int(orig)))
				}
			}
			k.GroupCode = mapped - 1
		}
	}
	return true, nil
}
