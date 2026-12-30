package query

import (
	"bytes"
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

const defaultMaxFreqDistinctKeys = 1 << 20

// joinFreqTable is a query-scoped, pointer-free (noscan) open-addressed table
// mapping canonical join keys to their exact selected build-side multiplicities.
type joinFreqTable struct {
	colType columnbatch.ColType
	scale   int8
	init    bool
	maxKeys int

	i64Keys  []int64
	strArena []byte
	strOff   []uint32
	strLen   []uint32
	hashes   []uint64
	counts   []uint64
	tab      []uint32 // 1-based slot table
}

func (t *joinFreqTable) reset() {
	t.colType = 0
	t.scale = 0
	t.init = false
	t.i64Keys = t.i64Keys[:0]
	t.strArena = t.strArena[:0]
	t.strOff = t.strOff[:0]
	t.strLen = t.strLen[:0]
	t.hashes = t.hashes[:0]
	t.counts = t.counts[:0]
	clear(t.tab)
}

func (t *joinFreqTable) keyCount() int { return len(t.counts) }

func (t *joinFreqTable) limit() int {
	if t.maxKeys > 0 {
		return t.maxKeys
	}
	return defaultMaxFreqDistinctKeys
}

func (t *joinFreqTable) bindType(ct columnbatch.ColType, scale int8) bool {
	if !t.init {
		t.colType = ct
		t.scale = scale
		t.init = true
		return true
	}
	return t.colType == ct && t.scale == scale
}

func (t *joinFreqTable) addI64(key int64, h uint64, count uint64) (ok bool) {
	if count == 0 {
		return true
	}
	slot, existing := probeOpenTable(&t.tab, len(t.counts), 32, h,
		func(i int) uint64 { return t.hashes[i] },
		func(i int) bool { return t.hashes[i] == h && t.i64Keys[i] == key },
	)
	if existing >= 0 {
		sum, carry := bits.Add64(t.counts[existing], count, 0)
		if carry != 0 || sum > math.MaxInt64 {
			return false
		}
		t.counts[existing] = sum
		return true
	}
	if len(t.counts) >= t.limit() || count > math.MaxInt64 {
		return false
	}
	idx := len(t.counts)
	t.i64Keys = append(t.i64Keys, key)
	t.hashes = append(t.hashes, h)
	t.counts = append(t.counts, count)
	t.tab[slot] = uint32(idx + 1)
	return true
}

func (t *joinFreqTable) addBytes(key []byte, h uint64, count uint64) (ok bool) {
	if count == 0 {
		return true
	}
	slot, existing := probeOpenTable(&t.tab, len(t.counts), 32, h,
		func(i int) uint64 { return t.hashes[i] },
		func(i int) bool {
			if t.hashes[i] != h {
				return false
			}
			off := t.strOff[i]
			ln := t.strLen[i]
			return bytes.Equal(t.strArena[off:off+ln], key)
		},
	)
	if existing >= 0 {
		sum, carry := bits.Add64(t.counts[existing], count, 0)
		if carry != 0 || sum > math.MaxInt64 {
			return false
		}
		t.counts[existing] = sum
		return true
	}
	if len(t.counts) >= t.limit() || count > math.MaxInt64 ||
		uint64(len(t.strArena))+uint64(len(key)) > math.MaxUint32 {
		return false
	}
	idx := len(t.counts)
	off := uint32(len(t.strArena))
	t.strArena = append(t.strArena, key...)
	t.strOff = append(t.strOff, off)
	t.strLen = append(t.strLen, uint32(len(key)))
	t.hashes = append(t.hashes, h)
	t.counts = append(t.counts, count)
	t.tab[slot] = uint32(idx + 1)
	return true
}

func (t *joinFreqTable) lookupI64(key int64, h uint64) uint64 {
	if len(t.counts) == 0 || len(t.tab) == 0 {
		return 0
	}
	mask := uint64(len(t.tab) - 1)
	slot := h & mask
	for {
		entry := t.tab[slot]
		if entry == 0 {
			return 0
		}
		idx := int(entry - 1)
		if t.hashes[idx] == h && t.i64Keys[idx] == key {
			return t.counts[idx]
		}
		slot = (slot + 1) & mask
	}
}

func (t *joinFreqTable) lookupBytes(key []byte, h uint64) uint64 {
	if len(t.counts) == 0 || len(t.tab) == 0 {
		return 0
	}
	mask := uint64(len(t.tab) - 1)
	slot := h & mask
	for {
		entry := t.tab[slot]
		if entry == 0 {
			return 0
		}
		idx := int(entry - 1)
		if t.hashes[idx] == h {
			off := t.strOff[idx]
			ln := t.strLen[idx]
			if bytes.Equal(t.strArena[off:off+ln], key) {
				return t.counts[idx]
			}
		}
		slot = (slot + 1) & mask
	}
}

func filterNonNullFreqRows(
	vs *columnbatch.VerifiedStripe,
	col int,
	rows int,
	sel []uint32,
	hasSel bool,
	sc *CompressedExecScratch,
	nullWordsBuf *[]uint64,
	nullSelBuf *[]uint32,
) (outSel []uint32, outHasSel, allSkipped, ok bool, err error) {
	_, _, hasNulls, allNull, _, layoutOK := vs.ColLayout(col)
	if !layoutOK {
		return nil, false, false, false, nil
	}
	if allNull {
		return nil, true, true, true, nil
	}
	if !hasNulls {
		return sel, hasSel, false, true, nil
	}
	// Avoid value decoding on FOR/ALP/DoD columns by inspecting only null words.
	var nullData []byte
	haveNullData := false
	if fv, fok := vs.RawFORCol(col); fok && fv.HasNulls {
		nullData, haveNullData = fv.NullData, true
	} else if av, aok := vs.RawALPCol(col); aok && av.HasNulls {
		nullData, haveNullData = av.NullData, true
	}
	filtered := (*nullSelBuf)[:0]
	if haveNullData {
		nw := columnbatch.DecodeNullWordsInto(*nullWordsBuf, nullData, rows)
		*nullWordsBuf = nw
		if len(nw) < columnbatch.NullWords(rows) {
			return nil, false, false, false, columnbatch.ErrCorruptStream
		}
		if hasSel {
			for _, r := range sel {
				ri := int(r)
				if ri < rows && (nw[ri>>6]>>(uint(ri)&63))&1 == 0 {
					filtered = append(filtered, r)
				}
			}
		} else {
			for r := range rows {
				if (nw[r>>6]>>(uint(r)&63))&1 == 0 {
					filtered = append(filtered, uint32(r))
				}
			}
		}
		*nullSelBuf = filtered
		return filtered, true, len(filtered) == 0, true, nil
	}
	batch := sc.ensureDecodeBatch()
	var singleCol [1]int
	singleCol[0] = col
	if !hasSel {
		for start := 0; start < rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, rows-start)
			if derr := vs.DecodeWideChunkWithScratchInto(batch, start, n, singleCol[:], &sc.opScratch); derr != nil {
				return nil, false, false, false, derr
			}
			c := &batch.Cols[0]
			for local := range n {
				if !c.IsNull(local) {
					filtered = append(filtered, uint32(start+local))
				}
			}
		}
	} else {
		si := 0
		for si < len(sel) {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, rows)
			if derr := vs.DecodeWideChunkWithScratchInto(batch, chunkStart, chunkEnd-chunkStart, singleCol[:], &sc.opScratch); derr != nil {
				return nil, false, false, false, derr
			}
			c := &batch.Cols[0]
			for si < len(sel) && int(sel[si]) < chunkEnd {
				if !c.IsNull(int(sel[si]) - chunkStart) {
					filtered = append(filtered, sel[si])
				}
				si++
			}
		}
	}
	*nullSelBuf = filtered
	return filtered, true, len(filtered) == 0, true, nil
}

func (j *compressedJoin) buildFreqDimensions(sc *CompressedExecScratch) (handled bool, err error) {
	dim := j.coord
	dim.freq.reset()
	preds := j.spec.DimPreds
	needResCols := len(preds) > 0
	for _, snap := range j.spec.DimSnaps {
		if snap == nil || snap.Len() == 0 {
			continue
		}
		declined := false
		scanErr := snap.ScanColumnarRawStripesInto(&dim.dimRawScan, func(v *durable.ColumnarRawBlockView) error {
			if skip, _ := canSkipBlock(v.SkipMeta(), preds); skip {
				return nil
			}
			stripe, merr := v.MaterializeStripeInto(dim.dimStripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				dim.dimStripeBuf = stripe
			}
			if verr := openStripeOnce(sc, stripe); verr != nil {
				return verr
			}
			vs := &sc.verified
			sel, hasSel, residual, _, merr := evalStripePreds(vs, v.Rows(), preds, sc)
			if merr != nil {
				return merr
			}
			if hasSel && len(sel) == 0 {
				return nil
			}
			if len(residual) > 0 && needResCols {
				// Filter surviving build rows by residual predicates BEFORE merging into freqTable.
				filtered := dim.freqSel[:0]
				rows := v.Rows()
				batch := sc.ensureDecodeBatch()
				if !hasSel {
					for start := 0; start < rows; start += columnbatch.MaxBatchRows {
						n := min(columnbatch.MaxBatchRows, rows-start)
						if derr := vs.DecodeWideChunkWithScratchInto(batch, start, n, dim.dimCols, &sc.opScratch); derr != nil {
							return derr
						}
						for r := range n {
							if evalResidualRow(batch, r, dim.dimCols, residual) {
								filtered = append(filtered, uint32(start+r))
							}
						}
					}
				} else {
					si := 0
					for si < len(sel) {
						chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
						chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, rows)
						if derr := vs.DecodeWideChunkWithScratchInto(batch, chunkStart, chunkEnd-chunkStart, dim.dimCols, &sc.opScratch); derr != nil {
							return derr
						}
						for si < len(sel) && int(sel[si]) < chunkEnd {
							r := int(sel[si]) - chunkStart
							if evalResidualRow(batch, r, dim.dimCols, residual) {
								filtered = append(filtered, sel[si])
							}
							si++
						}
					}
				}
				dim.freqSel = filtered
				if len(filtered) == 0 {
					return nil
				}
				sel = filtered
				hasSel = true
			}
			if j.hasFreqCountCol && j.freqCountSide == 1 {
				var skipAll, okNull bool
				sel, hasSel, skipAll, okNull, merr = filterNonNullFreqRows(vs, j.freqCountCol, v.Rows(), sel, hasSel, sc, &dim.freqNullWords, &dim.freqNullSel)
				if merr != nil {
					return merr
				}
				if !okNull {
					declined = true
					return errColumnarNeedFallback
				}
				if skipAll {
					return nil
				}
			}
			ok, ferr := vs.AccumulateDictCodeFreq(j.spec.DimCol, sel, hasSel, &dim.freqView, &sc.opScratch)
			if ferr != nil {
				return ferr
			}
			if !ok {
				// Small or unique dimension keys (e.g. EncPlain/EncFSST/EncDeltaFOR)
				// may not be dict-encoded; decode only the join-key column for
				// surviving dim rows to populate the frequency table.
				singleCol := [1]int{j.spec.DimCol}
				rows := v.Rows()
				batch := sc.ensureDecodeBatch()
				addRow := func(c *columnbatch.Column, local int) bool {
					if c.IsNull(local) {
						return true
					}
					switch c.Type {
					case columnbatch.TypeBytes:
						b := c.Bytes(local)
						return dim.freq.addBytes(b, columnbatch.CanonicalHash64(b), 1)
					case columnbatch.TypeInt64, columnbatch.TypeDecimal:
						iv := c.I64[local]
						return dim.freq.addI64(iv, columnbatch.CanonicalHash64Int64(iv), 1)
					default:
						return false
					}
				}
				if !hasSel {
					for start := 0; start < rows; start += columnbatch.MaxBatchRows {
						n := min(columnbatch.MaxBatchRows, rows-start)
						if derr := vs.DecodeWideChunkWithScratchInto(batch, start, n, singleCol[:], &sc.opScratch); derr != nil {
							return derr
						}
						c := &batch.Cols[0]
						if c.Type != columnbatch.TypeBytes && c.Type != columnbatch.TypeInt64 && c.Type != columnbatch.TypeDecimal {
							declined = true
							return errColumnarNeedFallback
						}
						if !dim.freq.bindType(c.Type, c.Scale) {
							declined = true
							return errColumnarNeedFallback
						}
						for r := range n {
							if !addRow(c, r) {
								declined = true
								return errColumnarNeedFallback
							}
						}
					}
				} else {
					si := 0
					for si < len(sel) {
						chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
						chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, rows)
						if derr := vs.DecodeWideChunkWithScratchInto(batch, chunkStart, chunkEnd-chunkStart, singleCol[:], &sc.opScratch); derr != nil {
							return derr
						}
						c := &batch.Cols[0]
						if c.Type != columnbatch.TypeBytes && c.Type != columnbatch.TypeInt64 && c.Type != columnbatch.TypeDecimal {
							declined = true
							return errColumnarNeedFallback
						}
						if !dim.freq.bindType(c.Type, c.Scale) {
							declined = true
							return errColumnarNeedFallback
						}
						for si < len(sel) && int(sel[si]) < chunkEnd {
							if !addRow(c, int(sel[si])-chunkStart) {
								declined = true
								return errColumnarNeedFallback
							}
							si++
						}
					}
				}
				return nil
			}
			if len(dim.freqView.Touched) == 0 {
				return nil
			}
			if !dim.freq.bindType(dim.freqView.ColType, dim.freqView.Scale) {
				declined = true
				return errColumnarNeedFallback
			}
			if dim.freqView.ColType == columnbatch.TypeBytes {
				for _, code := range dim.freqView.Touched {
					cnt := dim.freqView.Counts[code]
					if !dim.freq.addBytes(dim.freqView.BytesAt(code), dim.freqView.HashAt(code), cnt) {
						declined = true
						return errColumnarNeedFallback
					}
				}
			} else {
				for _, code := range dim.freqView.Touched {
					cnt := dim.freqView.Counts[code]
					if !dim.freq.addI64(dim.freqView.Int64At(code), dim.freqView.HashAt(code), cnt) {
						declined = true
						return errColumnarNeedFallback
					}
				}
			}
			return nil
		})
		if declined {
			dim.freq.reset()
			return false, nil
		}
		if scanErr != nil {
			dim.freq.reset()
			return false, scanErr
		}
	}
	return true, nil
}

func (j *compressedJoin) probeFreq(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	if len(residual) > 0 {
		return errColumnarNeedFallback
	}
	if rows == 0 || (hasSel && len(sel) == 0) {
		return nil
	}
	sc := j.workers[worker]
	w := &sc.join
	freq := &j.coord.freq
	if freq.keyCount() == 0 {
		return nil
	}
	if j.hasFreqCountCol && j.freqCountSide == 0 {
		var skipAll, okNull bool
		var ferr error
		sel, hasSel, skipAll, okNull, ferr = filterNonNullFreqRows(vs, j.freqCountCol, rows, sel, hasSel, sc, &w.freqNullWords, &w.freqNullSel)
		if ferr != nil {
			return ferr
		}
		if !okNull {
			return errColumnarNeedFallback
		}
		if skipAll {
			return nil
		}
	}
	ok, err := vs.OpenDictLikeView(j.spec.FactCol, &w.probeDict, &sc.opScratch)
	if err != nil {
		return err
	}
	if !ok {
		return errColumnarNeedFallback
	}
	if w.probeDict.DictCount() == 0 {
		return nil
	}
	if w.probeDict.ColType != freq.colType || w.probeDict.Scale != freq.scale {
		return errColumnarNeedFallback
	}
	dc := w.probeDict.DictCount()
	w.probeCodeFreq = resize(w.probeCodeFreq, dc)
	if freq.colType == columnbatch.TypeBytes {
		for d := range dc {
			u := uint32(d)
			w.probeCodeFreq[d] = freq.lookupBytes(w.probeDict.BytesAt(u), w.probeDict.HashAt(u))
		}
	} else {
		for d := range dc {
			u := uint32(d)
			w.probeCodeFreq[d] = freq.lookupI64(w.probeDict.Int64At(u), w.probeDict.HashAt(u))
		}
	}
	stripeTotal, overflow, ok, err := vs.SumTranslatedDictFreq(j.spec.FactCol, sel, hasSel, w.probeCodeFreq, &sc.opScratch)
	if err != nil {
		return err
	}
	if !ok || overflow || stripeTotal > math.MaxInt64 {
		return errColumnarNeedFallback
	}
	for k := range w.single {
		if _, okAdd := checkedAddInt64(w.single[k].count, int64(stripeTotal)); !okAdd {
			return errColumnarNeedFallback
		}
		w.single[k].count += int64(stripeTotal)
	}
	w.freqFastPath++
	return nil
}

func (j *compressedJoin) probeFreqGrouped(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	if len(residual) > 0 {
		return errColumnarNeedFallback
	}
	if rows == 0 || (hasSel && len(sel) == 0) {
		return nil
	}
	sc := j.workers[worker]
	w := &sc.join
	freq := &j.coord.freq
	if freq.keyCount() == 0 {
		return nil
	}
	ok, err := vs.AccumulateDictCodeFreq(j.spec.FactCol, sel, hasSel, &w.probeFreqView, &sc.opScratch)
	if err != nil {
		return err
	}
	if !ok {
		return errColumnarNeedFallback
	}
	if len(w.probeFreqView.Touched) == 0 {
		return nil
	}
	if w.probeFreqView.ColType != freq.colType || w.probeFreqView.Scale != freq.scale {
		return errColumnarNeedFallback
	}
	isBytes := freq.colType == columnbatch.TypeBytes
	for _, code := range w.probeFreqView.Touched {
		var bf uint64
		if isBytes {
			bf = freq.lookupBytes(w.probeFreqView.BytesAt(code), w.probeFreqView.HashAt(code))
		} else {
			bf = freq.lookupI64(w.probeFreqView.Int64At(code), w.probeFreqView.HashAt(code))
		}
		if bf == 0 {
			continue
		}
		hi, lo := bits.Mul64(bf, w.probeFreqView.Counts[code])
		if hi != 0 || lo > math.MaxInt64 {
			return errColumnarNeedFallback
		}
		origArena := len(w.arena)
		var kv columnarGroupKeyVal
		kv.typ = freq.colType
		kv.scale = freq.scale
		if isBytes {
			kb := w.probeFreqView.BytesAt(code)
			kv.strOff = origArena
			kv.strLen = len(kb)
			w.arena = append(w.arena, kb...)
		} else {
			kv.i64 = w.probeFreqView.Int64At(code)
		}
		h := hashJoinKeyVal(kv, w.arena)
		gIdx, inserted := joinFindOrInsertGroup(&w.groups, &w.groupAggs, &w.groupTab, w.arena, nil, w.arena, kv, h, j.spec.Outputs)
		if !inserted && isBytes {
			w.arena = w.arena[:origArena]
		}
		aggs := w.groupAggs[w.groups[gIdx].aggStart:]
		add := int64(lo)
		for k, out := range j.spec.Outputs {
			if out.Kind == JoinOutputGroupKey {
				continue
			}
			if _, okAdd := checkedAddInt64(aggs[k].count, add); !okAdd {
				return errColumnarNeedFallback
			}
			aggs[k].count += add
		}
	}
	w.freqFastPath++
	return nil
}

// checkedMulAddInt64 computes sum + val*weight in exact signed 128-bit
// arithmetic and reports false if the result overflows int64.
func checkedMulAddInt64(sum, val int64, weight uint64) (int64, bool) {
	if weight == 0 || val == 0 {
		return sum, true
	}
	if weight == 1 {
		return checkedAddInt64(sum, val)
	}
	neg := val < 0
	mag := uint64(val)
	if neg {
		mag = uint64(^val) + 1
	}
	hi, lo := bits.Mul64(mag, weight)
	var sHi uint64
	if sum < 0 {
		sHi = ^uint64(0)
	}
	sLo := uint64(sum)
	var rLo, rHi uint64
	if neg {
		var borrow uint64
		rLo, borrow = bits.Sub64(sLo, lo, 0)
		rHi, _ = bits.Sub64(sHi, hi, borrow)
	} else {
		var carry uint64
		rLo, carry = bits.Add64(sLo, lo, 0)
		rHi, _ = bits.Add64(sHi, hi, carry)
	}
	sign := uint64(int64(rLo) >> 63)
	if rHi != sign {
		return 0, false
	}
	return int64(rLo), true
}

func (j *compressedJoin) probeFreqWeighted(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	if len(residual) > 0 {
		return errColumnarNeedFallback
	}
	if rows == 0 || (hasSel && len(sel) == 0) {
		return nil
	}
	sc := j.workers[worker]
	w := &sc.join
	freq := &j.coord.freq
	if freq.keyCount() == 0 {
		return nil
	}
	ok, err := vs.OpenDictLikeView(j.spec.FactCol, &w.probeDict, &sc.opScratch)
	if err != nil {
		return err
	}
	if !ok {
		return errColumnarNeedFallback
	}
	dc := w.probeDict.DictCount()
	if dc == 0 {
		return nil
	}
	if w.probeDict.ColType != freq.colType || w.probeDict.Scale != freq.scale {
		return errColumnarNeedFallback
	}
	w.probeCodeFreq = resize(w.probeCodeFreq, dc)
	if freq.colType == columnbatch.TypeBytes {
		for d := range dc {
			u := uint32(d)
			w.probeCodeFreq[d] = freq.lookupBytes(w.probeDict.BytesAt(u), w.probeDict.HashAt(u))
		}
	} else {
		for d := range dc {
			u := uint32(d)
			w.probeCodeFreq[d] = freq.lookupI64(w.probeDict.Int64At(u), w.probeDict.HashAt(u))
		}
	}
	mRows, mWeights, checked, mOK, merr := vs.ExtractFactJoinWeightsInto(j.spec.FactCol, sel, hasSel, w.probeCodeFreq, w.wMatchedRows, w.wMatchedWeights, &sc.opScratch)
	w.wMatchedRows = mRows
	w.wMatchedWeights = mWeights
	if merr != nil {
		return merr
	}
	if !mOK {
		return errColumnarNeedFallback
	}
	if checked > uint64(dc) {
		w.dictEntriesEval += checked
	} else {
		w.dictEntriesEval += uint64(dc)
	}
	if len(mRows) == 0 {
		w.freqFastPath++
		return nil
	}

	outputs := j.spec.Outputs
	nOut := len(outputs)
	grouped := j.spec.Grouped

	var (
		gView    columnbatch.DictLikeView
		gCodes   []uint32
		gNulls   []uint8
		gHasNull bool
		nullSlot uint32
		numSlots = 1
	)
	if grouped {
		gCol := j.spec.GroupCol
		if j.spec.GroupSide == 1 {
			gCol = j.spec.FactCol
		}
		var gOK bool
		gView, gCodes, gNulls, gHasNull, gOK, err = vs.GatherDictLikeCodesInto(gCol, mRows, w.wGroupCodes, w.wGroupNulls, &sc.opScratch)
		w.wGroupCodes = gCodes
		w.wGroupNulls = gNulls
		if err != nil {
			return err
		}
		if !gOK {
			return errColumnarNeedFallback
		}
		numSlots = gView.DictCount()
		nullSlot = uint32(numSlots)
		if gHasNull {
			numSlots++
		}
		if numSlots == 0 {
			return nil
		}
	}

	// Initialize O(1) generation-stamped local accumulators.
	w.wLocalGen++
	if w.wLocalGen == 0 {
		clear(w.wLocalSeen)
		w.wLocalGen = 1
	}
	gen := w.wLocalGen
	w.wLocalSeen = resize(w.wLocalSeen, numSlots)
	w.wLocalAggs = resize(w.wLocalAggs, numSlots*nOut)
	w.wLocalTouched = w.wLocalTouched[:0]
	localAggs := w.wLocalAggs
	seen := w.wLocalSeen

	initSlot := func(s uint32) {
		if seen[s] == gen {
			return
		}
		seen[s] = gen
		w.wLocalTouched = append(w.wLocalTouched, s)
		base := int(s) * nOut
		for k := range nOut {
			localAggs[base+k].reset(joinAggKindToQuery(outputs[k].Kind))
		}
	}
	if !grouped {
		initSlot(0)
	}
	if err := j.accumulateWeightedMeasures(sc, vs, mRows, mWeights, grouped, gCodes, gNulls, gHasNull, nullSlot, initSlot); err != nil {
		return err
	}
	if err := j.mergeWeightedLocalGroups(w, grouped, &gView, gHasNull, nullSlot); err != nil {
		return err
	}
	w.freqFastPath++
	return nil
}

func (j *compressedJoin) accumulateWeightedMeasures(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	mRows []uint32,
	mWeights []uint64,
	grouped bool,
	gCodes []uint32,
	gNulls []uint8,
	gHasNull bool,
	nullSlot uint32,
	initSlot func(uint32),
) error {
	w := &sc.join
	outputs := j.spec.Outputs
	nOut := len(outputs)
	localAggs := w.wLocalAggs

	// First pass: accumulate COUNT(*) and COUNT(joinKey) in one cache-hot loop
	// (matched join rows are guaranteed non-NULL on the join key).
	needCountPass := false
	for k := range outputs {
		if outputs[k].Kind == JoinOutputCountStar || (outputs[k].Kind == JoinOutputCountCol && j.isJoinKeyCol(outputs[k].Side, outputs[k].Col)) {
			needCountPass = true
			break
		}
	}
	if needCountPass {
		for i, wt := range mWeights {
			if wt > math.MaxInt64 {
				return errColumnarNeedFallback
			}
			var slot uint32
			if grouped {
				if gHasNull && gNulls[i] != 0 {
					slot = nullSlot
				} else {
					slot = gCodes[i]
				}
				initSlot(slot)
			}
			base := int(slot) * nOut
			add := int64(wt)
			for k := range outputs {
				if outputs[k].Kind == JoinOutputCountStar || (outputs[k].Kind == JoinOutputCountCol && j.isJoinKeyCol(outputs[k].Side, outputs[k].Col)) {
					next, okAdd := checkedAddInt64(localAggs[base+k].count, add)
					if !okAdd {
						return errColumnarNeedFallback
					}
					localAggs[base+k].count = next
				}
			}
		}
	} else if grouped {
		for i := range mRows {
			slot := gCodes[i]
			if gHasNull && gNulls[i] != 0 {
				slot = nullSlot
			}
			initSlot(slot)
		}
	}

	// Second pass: accumulate measure & non-key COUNT(col) columns one column
	// at a time, caching the last gathered column across SUM/AVG/MIN/MAX.
	lastGatheredCol := -1
	var lastGatheredType columnbatch.ColType
	var lastHasNull bool
	var lastNulls []uint8
	var lastI64 []int64
	var lastF64 []float64
	var err error

	for outIdx, out := range outputs {
		if out.Kind == JoinOutputGroupKey || out.Kind == JoinOutputCountStar {
			continue
		}
		if out.Kind == JoinOutputCountCol && j.isJoinKeyCol(out.Side, out.Col) {
			continue
		}
		physCol := out.Col
		if physCol != lastGatheredCol {
			ct := vs.ColType(physCol)
			switch ct {
			case columnbatch.TypeInt64:
				var unpacked uint64
				var gOK bool
				lastI64, lastNulls, lastHasNull, unpacked, gOK, err = vs.GatherEncodedInt64Into(physCol, mRows, w.wMeasureI64, w.wMeasureNulls, &sc.opScratch)
				w.wMeasureI64 = lastI64
				w.wMeasureNulls = lastNulls
				if err != nil {
					return err
				}
				if !gOK {
					return errColumnarNeedFallback
				}
				w.numericUnpacked += unpacked
				lastGatheredCol = physCol
				lastGatheredType = ct
			case columnbatch.TypeFloat64:
				var unpacked uint64
				var gOK bool
				lastF64, lastNulls, lastHasNull, unpacked, gOK, err = vs.GatherEncodedFloat64Into(physCol, mRows, w.wMeasureF64, w.wMeasureNulls, &sc.opScratch)
				w.wMeasureF64 = lastF64
				w.wMeasureNulls = lastNulls
				if err != nil {
					return err
				}
				if !gOK {
					return errColumnarNeedFallback
				}
				w.numericUnpacked += unpacked
				lastGatheredCol = physCol
				lastGatheredType = ct
			default:
				if out.Kind != JoinOutputCountCol {
					return errColumnarNeedFallback
				}
				var mCodes []uint32
				var gOK bool
				_, mCodes, lastNulls, lastHasNull, gOK, err = vs.GatherDictLikeCodesInto(physCol, mRows, w.wMeasureCodes, w.wMeasureNulls, &sc.opScratch)
				w.wMeasureCodes = mCodes
				w.wMeasureNulls = lastNulls
				if err != nil {
					return err
				}
				if !gOK {
					return errColumnarNeedFallback
				}
				lastGatheredCol = physCol
				lastGatheredType = ct
			}
		}

		for i, wt := range mWeights {
			if lastHasNull && lastNulls[i] != 0 {
				continue
			}
			if wt > math.MaxInt64 {
				return errColumnarNeedFallback
			}
			var slot uint32
			if grouped {
				if gHasNull && gNulls[i] != 0 {
					slot = nullSlot
				} else {
					slot = gCodes[i]
				}
			}
			st := &localAggs[int(slot)*nOut+outIdx]
			add := int64(wt)
			switch out.Kind {
			case JoinOutputCountCol:
				next, okAdd := checkedAddInt64(st.count, add)
				if !okAdd {
					return errColumnarNeedFallback
				}
				st.count = next
			case JoinOutputSum, JoinOutputAvg:
				if lastGatheredType == columnbatch.TypeInt64 {
					st.colType = columnbatch.TypeInt64
					total, okMul := checkedMulAddInt64(st.sumI64, lastI64[i], wt)
					if !okMul {
						return errColumnarNeedFallback
					}
					next, okAdd := checkedAddInt64(st.count, add)
					if !okAdd {
						return errColumnarNeedFallback
					}
					st.sumI64 = total
					st.count = next
				} else {
					st.colType = columnbatch.TypeFloat64
					v := lastF64[i]
					prod := v * float64(wt)
					if math.IsInf(prod, 0) && !math.IsInf(v, 0) {
						return errColumnarNeedFallback
					}
					sum, okF := checkedAddFloat64(st.sumF64, prod)
					if !okF {
						return errColumnarNeedFallback
					}
					next, okAdd := checkedAddInt64(st.count, add)
					if !okAdd {
						return errColumnarNeedFallback
					}
					st.sumF64 = sum
					st.count = next
				}
			case JoinOutputMin, JoinOutputMax:
				if lastGatheredType == columnbatch.TypeInt64 {
					st.colType = columnbatch.TypeInt64
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, lastI64[i], lastI64[i])
				} else {
					st.colType = columnbatch.TypeFloat64
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, lastF64[i], lastF64[i])
				}
				next, okAdd := checkedAddInt64(st.count, add)
				if !okAdd {
					return errColumnarNeedFallback
				}
				st.count = next
			}
		}
	}
	return nil
}

func (j *compressedJoin) mergeWeightedLocalGroups(
	w *joinExecScratch,
	grouped bool,
	gView *columnbatch.DictLikeView,
	gHasNull bool,
	nullSlot uint32,
) error {
	outputs := j.spec.Outputs
	nOut := len(outputs)
	localAggs := w.wLocalAggs
	if !grouped {
		for k := range outputs {
			if !w.single[k].merge(&localAggs[k]) {
				return errColumnarNeedFallback
			}
		}
		return nil
	}

	isBytes := gView.ColType == columnbatch.TypeBytes
	for _, slot := range w.wLocalTouched {
		origArena := len(w.arena)
		var kv columnarGroupKeyVal
		if gHasNull && slot == nullSlot {
			kv = columnarGroupKeyVal{isNull: true, typ: gView.ColType, scale: gView.Scale}
		} else if isBytes {
			kb := gView.BytesAt(slot)
			kv = columnarGroupKeyVal{typ: gView.ColType, scale: gView.Scale, strOff: origArena, strLen: len(kb)}
			w.arena = append(w.arena, kb...)
		} else {
			kv = columnarGroupKeyVal{typ: gView.ColType, scale: gView.Scale, i64: gView.Int64At(slot)}
		}
		h := hashJoinKeyVal(kv, w.arena)
		gIdx, inserted := joinFindOrInsertGroup(&w.groups, &w.groupAggs, &w.groupTab, w.arena, nil, w.arena, kv, h, outputs)
		if !inserted && isBytes && !(gHasNull && slot == nullSlot) {
			w.arena = w.arena[:origArena]
		}
		dst := w.groupAggs[w.groups[gIdx].aggStart:]
		src := localAggs[int(slot)*nOut : (int(slot)+1)*nOut]
		for k, out := range outputs {
			if out.Kind == JoinOutputGroupKey {
				continue
			}
			if !dst[k].merge(&src[k]) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}
