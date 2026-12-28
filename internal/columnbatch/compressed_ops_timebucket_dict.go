package columnbatch

import (
	"encoding/binary"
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
	Overflow   bool
	Count      int64
	SumI64     int64
	SumF64     float64
	MinI64     int64
	MaxI64     int64
	MinF64     float64
	MaxF64     float64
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
	hasCachedBk   bool
	cachedBkNull  bool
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
	aggMode        []bucketMode
	aggALPMeta     []alpMeta
	aggALPExcPos   []int
	aggALPExcNext  []int
	alpIntSet      []uint8 // 1 when integer accumulator holds >=1 non-exception ALP mantissa
	cachedBk       int64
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

	// Resolve all required columns with one header and CRC pass.
	firstAgg := 1
	if groupCol >= 0 {
		firstAgg++
	}
	count := firstAgg + len(aggSpecs)
	var idxs [16]int
	var infos [16]stripeColInfo
	indices := growScratch(idxs[:], count)
	cols := growScratch(infos[:], count)
	indices[0] = tsCol
	if groupCol >= 0 {
		indices[1] = groupCol
	}
	for i, spec := range aggSpecs {
		idx := spec.Col
		if spec.Op == TimeBucketAggCountStar {
			idx = tsCol
		}
		indices[firstAgg+i] = idx
	}
	if err := locateStripeColsMulti(stripe, indices, cols); err != nil {
		return false, err
	}

	tci := &cols[0]
	if tci.colType != TypeInt64 {
		return false, nil
	}
	rows := tci.rows
	if rows == 0 || (hasSel && len(sel) == 0) {
		return true, nil
	}
	if !hasSel {
		sel = nil
	}
	if err := validateSelection(sel, rows); err != nil {
		return false, err
	}
	switch tci.enc {
	case EncDoD, EncRLE, EncConst, EncDeltaFOR, EncAllNull, EncRaw:
	default:
		return false, nil
	}

	scan := bucketScan{dst: dst, ts: tci, specs: aggSpecs, width: bucketWidth, multiply: multiplyBack}
	if groupCol >= 0 {
		scan.group = &cols[1]
		if ok, err := scan.prepareGroup(sc); !ok || err != nil {
			return false, err
		}
	}
	defer dst.releaseInputs()
	if ok, err := scan.prepareValues(cols[firstAgg:], sc); !ok || err != nil {
		return false, err
	}
	if ok, err := scan.accumulate(sel, sc); !ok || err != nil {
		return false, err
	}
	if scan.hasALP {
		dst.finishALP(aggSpecs)
	}
	if dst.HasGroupCol && !scan.groupNull && len(dst.Keys) > 0 {
		if err := dst.compactCodes(&scan.dict); err != nil {
			return false, err
		}
	}
	return true, nil
}

// bucketScan borrows one stripe and a selection for the duration of a scan.
// Only the referenced group values are copied to the result.
type bucketScan struct {
	dst                                    *TimeBucketDictResult
	ts, group                              *stripeColInfo
	specs                                  []TimeBucketAggSpec
	codes                                  []uint32
	dict                                   dictLikeView
	width                                  int64
	multiply, groupNull, bulkCount, hasALP bool
}

func (s *bucketScan) prepareGroup(sc *CompressedOpScratch) (bool, error) {
	ci := s.group
	s.dst.HasGroupCol = true
	s.dst.GroupType = ci.colType
	s.dst.GroupScale = ci.scale
	s.groupNull = ci.allNull || ci.enc == EncAllNull
	if s.groupNull {
		return true, nil
	}
	var ok bool
	var err error
	s.dict, sc.dictOffs, ok, err = ci.parseDictLikeMeta(sc.dictOffs)
	if !ok || err != nil {
		return false, err
	}
	if ci.enc == EncConst {
		return true, nil
	}
	s.codes = sc.ensureU32(ci.rows)
	if ci.enc == EncDict {
		bw, packed := s.dict.dictPacked()
		unpackUint32(s.codes, packed, bw)
		return true, nil
	}
	if err := s.dict.expandRuns(s.codes); err != nil {
		return false, err
	}
	return true, nil
}

func (dv *dictLikeView) expandRuns(codes []uint32) error {
	row := 0
	off := 0
	for r := 0; r < dv.rleRuns; r++ {
		runLen := int(binary.LittleEndian.Uint16(dv.rleData[off : off+2]))
		code := uint32(binary.LittleEndian.Uint16(dv.rleData[off+2 : off+4]))
		off += 4
		if runLen == 0 || row+runLen > len(codes) || code >= uint32(dv.dictCount) {
			return ErrCorruptStream
		}
		for i := row; i < row+runLen; i++ {
			codes[i] = code
		}
		row += runLen
	}
	if row != len(codes) {
		return ErrCorruptStream
	}

	return nil
}

func (dst *TimeBucketDictResult) compactCodes(dv *dictLikeView) error {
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
			return ErrCorruptStream
		}
		mapped := dst.seenCode[orig]
		if mapped == 0 {
			compactCount++
			mapped = compactCount
			dst.seenCode[orig] = mapped
			if dst.GroupType == TypeBytes {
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

	return nil
}

func (s *bucketScan) bucket(v int64) int64 {
	b := v / s.width
	if s.multiply {
		b *= s.width
	}
	return b
}

func (s *bucketScan) addCount(bucket int64, bucketNull bool, count int) {
	dst, n := s.dst, len(s.specs)
	idx := dst.findOrInsert(bucket, bucketNull, 0, s.groupNull, n)
	aggs := dst.Aggs[idx*n:]
	for i := range n {
		aggs[i].Count += int64(count)
	}
}

func (s *bucketScan) accumulate(sel []uint32, sc *CompressedOpScratch) (bool, error) {
	ts := s.ts
	n := ts.rows
	if sel != nil {
		n = len(sel)
	}
	var vals []int64
	var constant int64
	switch ts.enc {
	case EncDoD:
		return s.accumulateDoD(sel)
	case EncAllNull:
		if s.bulkCount {
			s.addCount(0, true, n)
			return true, nil
		}
	case EncConst:
		if len(ts.data) != 8 {
			return false, ErrCorruptStream
		}
		constant = s.bucket(int64(binary.LittleEndian.Uint64(ts.data)))
		if s.bulkCount && !ts.hasNulls {
			s.addCount(constant, false, n)
			return true, nil
		}
	default:
		col := Column{Type: TypeInt64, I64: sc.ensureI64(ts.rows)}
		if err := sc.wideBatch.decodeInt64Column(&col, ts.enc, ts.rows, ts.data); err != nil {
			return false, err
		}
		vals = col.I64
	}
	for i := range n {
		row := i
		if sel != nil {
			row = int(sel[i])
		}
		null := ts.enc == EncAllNull || (ts.hasNulls && ts.isNull(row))
		bk := constant
		if null {
			bk = 0
		} else if vals != nil {
			bk = s.bucket(vals[row])
		}
		if !s.addRow(bk, null, row) {
			return false, nil
		}
	}
	return true, nil
}

// A mask with one bucket only needs one table lookup for COUNT(*).
func (s *bucketScan) addMask(bucket int64, null bool, start int, mask uint64) bool {
	if s.bulkCount {
		s.addCount(bucket, null, bits.OnesCount64(mask))
		return true
	}
	for mask != 0 {
		if !s.addRow(bucket, null, start+bits.TrailingZeros64(mask)) {
			return false
		}
		mask &= mask - 1
	}
	return true
}

func (s *bucketScan) accumulateDoD(sel []uint32) (bool, error) {
	tci := s.ts
	rows := tci.rows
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
		if sel != nil {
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
		if nullMask != 0 && !s.addMask(0, true, rowStart, nullMask) {
			return false, nil
		}
		if validMask == 0 {
			continue
		}
		minVal := int64(binary.LittleEndian.Uint64(blockData[16:24]))
		maxVal := int64(binary.LittleEndian.Uint64(blockData[24:32]))
		if minVal > maxVal {
			return false, ErrCorruptStream
		}
		// Truncation toward zero is monotonic for positive widths, even for
		// blocks spanning negative and positive timestamps.
		lo, hi := s.bucket(minVal), s.bucket(maxVal)
		if lo == hi {
			if !s.addMask(lo, false, rowStart, validMask) {
				return false, nil
			}
			continue
		}
		// Straddling mini-block: decode only this 64-row block.
		if _, _, err := decodeDoDBlock(blockData, blockRows, nullWord, tmp[:blockRows]); err != nil {
			return false, err
		}
		for validMask != 0 {
			bit := bits.TrailingZeros64(validMask)
			if !s.addRow(s.bucket(tmp[bit]), false, rowStart+bit) {
				return false, nil
			}
			validMask &= validMask - 1
		}
	}

	return true, nil
}
