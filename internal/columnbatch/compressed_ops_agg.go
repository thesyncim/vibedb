package columnbatch

import (
	"encoding/binary"
	"math/bits"
)

// TimeBucketCount holds an aggregated count for a floor-divided time bucket.
type TimeBucketCount struct {
	Bucket int64
	Count  uint64
}

func floorDivInt64(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && (r < 0) != (b < 0) {
		q--
	}
	return q
}

func rebuildBucketTab(keys []int64, sz int) []uint64 {
	tab := make([]uint64, sz)
	mask := uint64(sz - 1)
	for i, k := range keys {
		h := CanonicalHash64Int64(k) & mask
		for tab[h] != 0 {
			h = (h + 1) & mask
		}
		tab[h] = uint64(i + 1)
	}
	return tab
}

func (sc *CompressedOpScratch) addBucketCount(bucket int64, delta uint64) {
	if delta == 0 {
		return
	}
	// Small bucket counts: linear scan is faster and 0 allocs.
	if len(sc.bucketKeys) < 64 {
		for i, k := range sc.bucketKeys {
			if k == bucket {
				sc.bucketCnts[i] += delta
				return
			}
		}
		sc.bucketKeys = append(sc.bucketKeys, bucket)
		sc.bucketCnts = append(sc.bucketCnts, delta)
		return
	}
	if len(sc.bucketTab) == 0 {
		sc.bucketTab = rebuildBucketTab(sc.bucketKeys, 256)
	} else if (len(sc.bucketKeys)+1)*2 > len(sc.bucketTab) {
		sc.bucketTab = rebuildBucketTab(sc.bucketKeys, len(sc.bucketTab)*2)
	}
	mask := uint64(len(sc.bucketTab) - 1)
	h := CanonicalHash64Int64(bucket) & mask
	for {
		slot := sc.bucketTab[h]
		if slot == 0 {
			idx := len(sc.bucketKeys)
			sc.bucketKeys = append(sc.bucketKeys, bucket)
			sc.bucketCnts = append(sc.bucketCnts, delta)
			sc.bucketTab[h] = uint64(idx + 1)
			return
		}
		idx := int(slot - 1)
		if sc.bucketKeys[idx] == bucket {
			sc.bucketCnts[idx] += delta
			return
		}
		h = (h + 1) & mask
	}
}

func sortBuckets(dst []TimeBucketCount) {
	// Insertion sort for small slices, heapsort for large (0 allocs).
	n := len(dst)
	if n <= 32 {
		for i := 1; i < n; i++ {
			k := dst[i]
			j := i - 1
			for j >= 0 && dst[j].Bucket > k.Bucket {
				dst[j+1] = dst[j]
				j--
			}
			dst[j+1] = k
		}
		return
	}
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := 2*root + 1
			if child >= hi {
				break
			}
			if child+1 < hi && dst[child].Bucket < dst[child+1].Bucket {
				child++
			}
			if dst[root].Bucket >= dst[child].Bucket {
				break
			}
			dst[root], dst[child] = dst[child], dst[root]
			root = child
		}
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		dst[0], dst[end] = dst[end], dst[0]
		siftDown(0, end)
	}
}

// AggregateEncodedTimeBuckets aggregates non-null timestamp counts into
// floor-divided buckets of size bucketWidth directly on encoded stripes.
// On EncDoD, when floorDiv(minVal, bucketWidth) == floorDiv(maxVal, bucketWidth),
// the mini-block's non-null count is added in O(1) without decoding timestamps!
func AggregateEncodedTimeBuckets(
	stripe []byte,
	colIdx int,
	bucketWidth int64,
	dst []TimeBucketCount,
	sc *CompressedOpScratch,
) ([]TimeBucketCount, bool, error) {
	dst = dst[:0]
	if bucketWidth <= 0 {
		return dst, false, ErrInvalidBatch
	}
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeInt64 && ci.colType != TypeDecimal {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	sc.bucketKeys = sc.bucketKeys[:0]
	sc.bucketCnts = sc.bucketCnts[:0]
	if len(sc.bucketTab) > 0 {
		clear(sc.bucketTab)
	}

	switch ci.enc {
	case EncConst:
		if len(ci.data) != 8 {
			return dst, false, ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(ci.data))
		var cnt uint64
		if !ci.hasNulls {
			cnt = uint64(ci.rows)
		} else {
			nw := NullWords(ci.rows)
			for w := 0; w < nw; w++ {
				br := min(ci.rows-(w<<6), 64)
				cnt += uint64(br - bits.OnesCount64(ci.nullWord(w, br)))
			}
		}
		if cnt > 0 {
			dst = append(dst, TimeBucketCount{Bucket: floorDivInt64(v, bucketWidth), Count: cnt})
		}
		return dst, true, nil

	case EncDoD:
		numBlocks, blocksStart, err := validateDoDHeader(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		var tmp [dodMiniBlockRows]int64
		for b := 0; b < numBlocks; b++ {
			blockData, err := dodBlockSlice(ci.data, numBlocks, blocksStart, b)
			if err != nil {
				return dst, false, err
			}
			rowStart := b << 6
			blockRows := min(ci.rows-rowStart, dodMiniBlockRows)
			nullWord := ci.nullWord(b, blockRows)
			validMask := ^uint64(0)
			if blockRows < 64 {
				validMask = (uint64(1) << uint(blockRows)) - 1
			}
			validMask &^= nullWord
			if validMask == 0 {
				continue
			}

			minVal := int64(binary.LittleEndian.Uint64(blockData[16:24]))
			maxVal := int64(binary.LittleEndian.Uint64(blockData[24:32]))
			if minVal > maxVal {
				return dst, false, ErrCorruptStream
			}
			bMin := floorDivInt64(minVal, bucketWidth)
			bMax := floorDivInt64(maxVal, bucketWidth)
			if bMin == bMax {
				// Entire mini-block maps to a single bucket: O(1) without decoding!
				sc.addBucketCount(bMin, uint64(bits.OnesCount64(validMask)))
				continue
			}
			if _, _, err := decodeDoDBlock(blockData, blockRows, nullWord, tmp[:blockRows]); err != nil {
				return dst, false, err
			}
			for validMask != 0 {
				bit := bits.TrailingZeros64(validMask)
				sc.addBucketCount(floorDivInt64(tmp[bit], bucketWidth), 1)
				validMask &= validMask - 1
			}
		}

	case EncRLE:
		runs := numericRunCount(ci.data, ci.rows)
		if runs == 0 {
			return dst, false, ErrCorruptStream
		}
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(ci.data[off : off+2]))
			v := int64(binary.LittleEndian.Uint64(ci.data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > ci.rows {
				return dst, false, ErrCorruptStream
			}
			cnt := ci.nonNullInRange(row, row+runLen)
			sc.addBucketCount(floorDivInt64(v, bucketWidth), cnt)
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}

	case EncDeltaFOR:
		vals := sc.ensureI64(ci.rows)
		var col Column
		col.I64 = vals
		if err := sc.wideBatch.decodeInt64Column(&col, EncDeltaFOR, ci.rows, ci.data); err != nil {
			return dst, false, err
		}
		for i := 0; i < ci.rows; i++ {
			if !ci.isNull(i) {
				sc.addBucketCount(floorDivInt64(vals[i], bucketWidth), 1)
			}
		}

	default:
		return dst, false, nil
	}

	for i := range sc.bucketKeys {
		dst = append(dst, TimeBucketCount{Bucket: sc.bucketKeys[i], Count: sc.bucketCnts[i]})
	}
	sortBuckets(dst)
	return dst, true, nil
}

// DictAggOp selects the aggregate computed by GroupByEncodedDict.
type DictAggOp uint8

const (
	DictAggCount DictAggOp = iota
	DictAggSumInt64
	DictAggMinInt64
	DictAggMaxInt64
	DictAggSumFloat64
	DictAggMinFloat64
	DictAggMaxFloat64
)

// DictGroupAgg holds the per-group aggregate indexed by an EncDict/EncRLE/EncConst code.
type DictGroupAgg struct {
	Code     uint32
	Count    uint64
	IntVal   int64
	FloatVal float64
}

// GroupByEncodedDict performs COUNT/SUM/MIN/MAX directly indexed by EncDict
// integer code, EncRLE runs (O(runs) for COUNT!), or EncConst (O(1)!) without
// decoding group-key strings.
func GroupByEncodedDict(
	stripe []byte,
	groupCol int,
	aggCol int,
	aggOp DictAggOp,
	dst []DictGroupAgg,
	sc *CompressedOpScratch,
) ([]DictGroupAgg, bool, error) {
	dst = dst[:0]
	gci, err := locateStripeCol(stripe, groupCol)
	if err != nil {
		return dst, false, err
	}
	if gci.colType != TypeBytes && gci.colType != TypeInt64 && gci.colType != TypeDecimal {
		return dst, false, nil
	}
	if gci.enc != EncDict && gci.enc != EncConst && !(gci.enc == EncRLE && gci.colType == TypeBytes) {
		return dst, false, nil
	}
	if gci.rows == 0 || gci.allNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}

	// A constant key always maps to code zero. Other encodings share the
	// same dictionary and run metadata as the compressed join operators.
	groups := dictGroups{key: &gci}
	dictCount := 1
	if gci.enc != EncConst {
		view, offs, ok, err := gci.parseDictLikeMeta(sc.dictOffs)
		sc.dictOffs = offs
		if err != nil || !ok {
			return dst, false, err
		}
		dictCount = view.dictCount
		if gci.enc == EncDict {
			bw, packed := view.dictPacked()
			groups.codes = sc.ensureU32(gci.rows)
			unpackUint32(groups.codes, packed, bw)
		} else {
			groups.runs = view.rleData
		}
	}

	sc.grpCounts = growScratch(sc.grpCounts, dictCount)
	clear(sc.grpCounts)
	groups.counts = sc.grpCounts
	var aci stripeColInfo
	if aggOp > DictAggMaxFloat64 {
		return dst, false, ErrInvalidBatch
	}
	if aggOp != DictAggCount || aggCol >= 0 {
		aci, err = locateStripeCol(stripe, aggCol)
		if err != nil {
			return dst, false, err
		}
	}
	switch aggOp {
	case DictAggSumInt64, DictAggMinInt64, DictAggMaxInt64:
		if aci.colType != TypeInt64 && aci.colType != TypeDecimal {
			return dst, false, nil
		}
	case DictAggSumFloat64, DictAggMinFloat64, DictAggMaxFloat64:
		if aci.colType != TypeFloat64 {
			return dst, false, nil
		}
	}
	if aci.allNull {
		return dst, true, nil
	}

	// For a constant integer, counts alone determine every aggregate.
	// Keep the constant and RLE paths independent of the number of rows.
	constInt := aci.enc == EncConst && !aci.hasNulls && gci.enc != EncDict &&
		aggOp >= DictAggSumInt64 && aggOp <= DictAggMaxInt64
	if aggOp == DictAggCount || constInt {
		var v int64
		if constInt {
			if len(aci.data) != 8 {
				return dst, false, ErrCorruptStream
			}
			v = int64(binary.LittleEndian.Uint64(aci.data))
		}
		if err := groups.count(&aci); err != nil {
			return dst, false, err
		}
		for d, count := range groups.counts {
			if count == 0 {
				continue
			}
			value := v
			if aggOp == DictAggSumInt64 {
				value *= int64(count)
			}
			dst = append(dst, DictGroupAgg{Code: uint32(d), Count: count, IntVal: value})
		}
		return dst, true, nil
	}

	ac := Column{Type: aci.colType, Rows: aci.rows}
	if aci.colType == TypeFloat64 {
		ac.F64 = sc.ensureF64(aci.rows)
		if err := sc.wideBatch.decodeFloat64Column(&ac, aci.enc, aci.rows, aci.data); err != nil {
			return dst, false, err
		}
		sc.grpF64 = growScratch(sc.grpF64, dictCount)
		acc := dictAccumulator[float64]{values: ac.F64, results: sc.grpF64, op: aggOp}
		if err := acc.aggregate(&groups, &aci); err != nil {
			return dst, false, err
		}
		for d, count := range groups.counts {
			if count != 0 {
				dst = append(dst, DictGroupAgg{Code: uint32(d), Count: count, FloatVal: sc.grpF64[d]})
			}
		}
	} else {
		ac.I64 = sc.ensureI64(aci.rows)
		if err := sc.wideBatch.decodeInt64Column(&ac, aci.enc, aci.rows, aci.data); err != nil {
			return dst, false, err
		}
		sc.grpI64 = growScratch(sc.grpI64, dictCount)
		acc := dictAccumulator[int64]{values: ac.I64, results: sc.grpI64, op: aggOp}
		if err := acc.aggregate(&groups, &aci); err != nil {
			return dst, false, err
		}
		for d, count := range groups.counts {
			if count != 0 {
				dst = append(dst, DictGroupAgg{Code: uint32(d), Count: count, IntVal: sc.grpI64[d]})
			}
		}
	}
	return dst, true, nil
}

type dictGroups struct {
	key    *stripeColInfo
	codes  []uint32
	runs   []byte
	counts []uint64
}

func (g *dictGroups) count(values *stripeColInfo) error {
	key := g.key
	countRange := func(start, end int) uint64 {
		if !values.hasNulls {
			return key.nonNullInRange(start, end)
		}
		var n uint64
		for i := start; i < end; i++ {
			if !key.isNull(i) && !values.isNull(i) {
				n++
			}
		}
		return n
	}
	switch key.enc {
	case EncConst:
		g.counts[0] = countRange(0, key.rows)
	case EncRLE:
		row := 0
		for off := 0; off < len(g.runs); off += 4 {
			end, code, err := g.runAt(off, row)
			if err != nil {
				return err
			}
			g.counts[code] += countRange(row, end)
			row = end
		}
		if row != key.rows {
			return ErrCorruptStream
		}
	case EncDict:
		for i, code := range g.codes {
			if key.isNull(i) || values.isNull(i) {
				continue
			}
			if code >= uint32(len(g.counts)) {
				return ErrCorruptStream
			}
			g.counts[code]++
		}
	}
	return nil
}

// parseRLEBytesMeta has already verified the stream contains whole runs.
func (g *dictGroups) runAt(off, row int) (int, uint32, error) {
	end := row + int(binary.LittleEndian.Uint16(g.runs[off:]))
	code := uint32(binary.LittleEndian.Uint16(g.runs[off+2:]))
	if end == row || end > g.key.rows || code >= uint32(len(g.counts)) {
		return 0, 0, ErrCorruptStream
	}
	return end, code, nil
}

type dictAccumulator[T int64 | float64] struct {
	values, results []T
	op              DictAggOp
}

// Start at the first non-null value. In particular, do not replace
// negative zero or a leading NaN with a synthetic initial value.
func (a *dictAccumulator[T]) combine(prev, v T, count uint64) T {
	if count == 0 {
		return v
	}
	switch a.op {
	case DictAggSumInt64, DictAggSumFloat64:
		return prev + v
	case DictAggMinInt64, DictAggMinFloat64:
		if v < prev {
			return v
		}
	case DictAggMaxInt64, DictAggMaxFloat64:
		if v > prev {
			return v
		}
	}
	return prev
}

func (a *dictAccumulator[T]) aggregate(g *dictGroups, values *stripeColInfo) error {
	vals, results := a.values, a.results
	key := g.key
	// Keep the accumulator local for an entire run of identical keys.
	addRun := func(code uint32, start, end int) {
		count, value := g.counts[code], results[code]
		for row := start; row < end; row++ {
			if key.isNull(row) || values.isNull(row) {
				continue
			}
			value = a.combine(value, vals[row], count)
			count++
		}
		g.counts[code], results[code] = count, value
	}
	switch key.enc {
	case EncConst:
		addRun(0, 0, key.rows)
	case EncRLE:
		row := 0
		for off := 0; off < len(g.runs); off += 4 {
			end, code, err := g.runAt(off, row)
			if err != nil {
				return err
			}
			addRun(code, row, end)
			row = end
		}
		if row != key.rows {
			return ErrCorruptStream
		}
	case EncDict:
		for i, code := range g.codes {
			if key.isNull(i) || values.isNull(i) {
				continue
			}
			if code >= uint32(len(g.counts)) {
				return ErrCorruptStream
			}
			results[code] = a.combine(results[code], vals[i], g.counts[code])
			g.counts[code]++
		}
	}
	return nil
}
