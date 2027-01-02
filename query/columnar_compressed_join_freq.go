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

func (t *joinFreqTable) addI64(key int64, h uint64, count uint64) bool {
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

func (t *joinFreqTable) addBytes(key []byte, h uint64, count uint64) bool {
	if count == 0 {
		return true
	}
	slot, existing := probeOpenTable(&t.tab, len(t.counts), 32, h,
		func(i int) uint64 { return t.hashes[i] },
		func(i int) bool {
			if t.hashes[i] != h {
				return false
			}
			off, ln := t.strOff[i], t.strLen[i]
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
			off, ln := t.strOff[idx], t.strLen[idx]
			if bytes.Equal(t.strArena[off:off+ln], key) {
				return t.counts[idx]
			}
		}
		slot = (slot + 1) & mask
	}
}

func filterNonNullFreqRows(
	vs *columnbatch.VerifiedStripe,
	col, rows int,
	sel []uint32,
	hasSel bool,
	sc *CompressedExecScratch,
	nullWordsBuf *[]uint64,
	nullSelBuf *[]uint32,
	fullColsDecoded *uint64,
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
				if ri := int(r); ri < rows && (nw[ri>>6]>>(uint(ri)&63))&1 == 0 {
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
	singleCol := [1]int{col}
	if fullColsDecoded != nil {
		*fullColsDecoded++
	}
	err = visitStripeRows(vs, rows, sel, hasSel, batch, singleCol[:], &sc.opScratch, func(b *columnbatch.Batch, rowIdx, local int) bool {
		if !b.Cols[0].IsNull(local) {
			filtered = append(filtered, uint32(rowIdx))
		}
		return true
	})
	if err != nil {
		return nil, false, false, false, err
	}
	*nullSelBuf = filtered
	return filtered, true, len(filtered) == 0, true, nil
}

// visitStripeRows decodes cols in <= MaxBatchRows chunks covering either all
// rows or only chunks touched by sel, invoking fn for each visited row.
func visitStripeRows(
	vs *columnbatch.VerifiedStripe,
	rows int,
	sel []uint32,
	hasSel bool,
	batch *columnbatch.Batch,
	cols []int,
	opScratch *columnbatch.CompressedOpScratch,
	fn func(b *columnbatch.Batch, rowIdx, local int) bool,
) error {
	if !hasSel {
		for start := 0; start < rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, rows-start)
			if err := vs.DecodeWideChunkWithScratchInto(batch, start, n, cols, opScratch); err != nil {
				return err
			}
			for r := range n {
				if !fn(batch, start+r, r) {
					return nil
				}
			}
		}
		return nil
	}
	si := 0
	for si < len(sel) {
		chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
		chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, rows)
		if err := vs.DecodeWideChunkWithScratchInto(batch, chunkStart, chunkEnd-chunkStart, cols, opScratch); err != nil {
			return err
		}
		for si < len(sel) && int(sel[si]) < chunkEnd {
			rowIdx := int(sel[si])
			if !fn(batch, rowIdx, rowIdx-chunkStart) {
				return nil
			}
			si++
		}
	}
	return nil
}

func (j *compressedJoin) filterFreqDimResidual(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	sel []uint32,
	hasSel bool,
	residual []CompressedPredicate,
) ([]uint32, error) {
	dim := j.coord
	filtered := dim.freqSel[:0]
	batch := sc.ensureDecodeBatch()
	dim.buildFullColsDecoded += uint64(len(dim.dimCols))
	err := visitStripeRows(vs, rows, sel, hasSel, batch, dim.dimCols, &sc.opScratch, func(b *columnbatch.Batch, rowIdx, local int) bool {
		if evalResidualRow(b, local, dim.dimCols, residual) {
			filtered = append(filtered, uint32(rowIdx))
		}
		return true
	})
	dim.freqSel = filtered
	return filtered, err
}

func (j *compressedJoin) addFreqDimNonDict(
	sc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	rows int,
	sel []uint32,
	hasSel bool,
) (declined bool, err error) {
	dim := j.coord
	singleCol := [1]int{j.spec.DimCol}
	batch := dim.ensureFreqKeyBatch()
	dim.buildFullColsDecoded++
	err = visitStripeRows(vs, rows, sel, hasSel, batch, singleCol[:], &sc.opScratch, func(b *columnbatch.Batch, _, local int) bool {
		c := &b.Cols[0]
		if c.Type != columnbatch.TypeBytes && c.Type != columnbatch.TypeInt64 && c.Type != columnbatch.TypeDecimal {
			declined = true
			return false
		}
		if !dim.freq.bindType(c.Type, c.Scale) {
			declined = true
			return false
		}
		if c.IsNull(local) {
			return true
		}
		var ok bool
		if c.Type == columnbatch.TypeBytes {
			kb := c.Bytes(local)
			ok = dim.freq.addBytes(kb, columnbatch.CanonicalHash64(kb), 1)
		} else {
			iv := c.I64[local]
			ok = dim.freq.addI64(iv, columnbatch.CanonicalHash64Int64(iv), 1)
		}
		if !ok {
			declined = true
			return false
		}
		return true
	})
	return declined, err
}

func (j *compressedJoin) addFreqDimDictView() bool {
	dim := j.coord
	if len(dim.freqView.Touched) == 0 {
		return true
	}
	if !dim.freq.bindType(dim.freqView.ColType, dim.freqView.Scale) {
		return false
	}
	if dim.freqView.ColType == columnbatch.TypeBytes {
		for _, code := range dim.freqView.Touched {
			if !dim.freq.addBytes(dim.freqView.BytesAt(code), dim.freqView.HashAt(code), dim.freqView.Counts[code]) {
				return false
			}
		}
		return true
	}
	for _, code := range dim.freqView.Touched {
		if !dim.freq.addI64(dim.freqView.Int64At(code), dim.freqView.HashAt(code), dim.freqView.Counts[code]) {
			return false
		}
	}
	return true
}

func (j *compressedJoin) buildFreqDimensions(sc *CompressedExecScratch) (handled bool, err error) {
	j.setDimVerifyCols(sc)
	defer sc.clearVerifyCols()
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
			defer sc.releaseStripe()
			vs := &sc.verified
			sel, hasSel, residual, _, merr := evalStripePreds(vs, v.Rows(), preds, sc)
			if merr != nil || (hasSel && len(sel) == 0) {
				return merr
			}
			if len(residual) > 0 && needResCols {
				sel, merr = j.filterFreqDimResidual(sc, vs, v.Rows(), sel, hasSel, residual)
				if merr != nil || len(sel) == 0 {
					return merr
				}
				hasSel = true
			}
			if j.hasFreqCountCol && j.freqCountSide == 1 {
				var skipAll, okNull bool
				sel, hasSel, skipAll, okNull, merr = filterNonNullFreqRows(vs, j.freqCountCol, v.Rows(), sel, hasSel, sc, &dim.freqNullWords, &dim.freqNullSel, &dim.buildFullColsDecoded)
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
				var dec bool
				if dec, ferr = j.addFreqDimNonDict(sc, vs, v.Rows(), sel, hasSel); ferr != nil {
					return ferr
				}
				if dec {
					declined = true
					return errColumnarNeedFallback
				}
				return nil
			}
			if !j.addFreqDimDictView() {
				declined = true
				return errColumnarNeedFallback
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

func (j *compressedJoin) probeFreqSparse(sc *CompressedExecScratch, vs *columnbatch.VerifiedStripe, sel []uint32) error {
	w := &sc.join
	freq := &j.coord.freq
	okF, ferr := vs.AccumulateDictCodeFreq(j.spec.FactCol, sel, true, &w.probeFreqView, &sc.opScratch)
	if ferr != nil {
		return ferr
	}
	if !okF {
		return errColumnarNeedFallback
	}
	if len(w.probeFreqView.Touched) == 0 {
		w.freqFastPath++
		return nil
	}
	if w.probeFreqView.ColType != freq.colType || w.probeFreqView.Scale != freq.scale {
		return errColumnarNeedFallback
	}
	var stripeTotal uint64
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
		sum, carry := bits.Add64(stripeTotal, lo, 0)
		if carry != 0 || sum > math.MaxInt64 {
			return errColumnarNeedFallback
		}
		stripeTotal = sum
	}
	w.dictEntriesEval += uint64(len(w.probeFreqView.Touched))
	if !addSingleCount(w.single, int64(stripeTotal)) {
		return errColumnarNeedFallback
	}
	w.freqFastPath++
	return nil
}

func addSingleCount(single []columnarAggState, add int64) bool {
	for k := range single {
		next, ok := checkedAddInt64(single[k].count, add)
		if !ok {
			return false
		}
		single[k].count = next
	}
	return true
}

func (j *compressedJoin) probeFreq(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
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
		sel, hasSel, skipAll, okNull, ferr = filterNonNullFreqRows(vs, j.freqCountCol, rows, sel, hasSel, sc, &w.freqNullWords, &w.freqNullSel, &w.fullColsDecoded)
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
	if hasSel && len(sel) < 256 {
		if err := j.probeFreqSparse(sc, vs, sel); err != errColumnarNeedFallback {
			return err
		}
	}
	ok, err := j.openFactDictView(sc, vs, freq, false)
	if err != nil {
		return err
	}
	if !ok {
		return errColumnarNeedFallback
	}
	if w.probeDict.DictCount() == 0 {
		return nil
	}
	touched, sparse, tOK, terr := j.translateFactJoinCodes(vs, sc, w, freq, sel, hasSel)
	if terr != nil {
		return terr
	}
	if !tOK {
		return errColumnarNeedFallback
	}
	stripeTotal, overflow, ok, err := vs.SumTranslatedDictFreq(j.spec.FactCol, sel, hasSel, w.probeCodeFreq, &sc.opScratch)
	if sparse {
		for _, c := range touched {
			w.probeCodeFreq[c] = 0
		}
	}
	if err != nil {
		return err
	}
	if !ok || overflow || stripeTotal > math.MaxInt64 || !addSingleCount(w.single, int64(stripeTotal)) {
		return errColumnarNeedFallback
	}
	w.freqFastPath++
	return nil
}

func (j *compressedJoin) openFactDictView(sc *CompressedExecScratch, vs *columnbatch.VerifiedStripe, freq *joinFreqTable, allowEmptyFreq bool) (bool, error) {
	w := &sc.join
	ok, err := vs.OpenDictLikeView(j.spec.FactCol, &w.probeDict, &sc.opScratch)
	if err != nil || !ok {
		return false, err
	}
	if w.probeDict.DictCount() == 0 {
		return true, nil
	}
	if (!allowEmptyFreq || freq.keyCount() > 0) && (w.probeDict.ColType != freq.colType || w.probeDict.Scale != freq.scale) {
		return false, nil
	}
	return true, nil
}

func (j *compressedJoin) probeFreqGrouped(worker, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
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
		var kb []byte
		var iv int64
		if isBytes {
			kb = w.probeFreqView.BytesAt(code)
		} else {
			iv = w.probeFreqView.Int64At(code)
		}
		gIdx := j.findOrInsertScalarOrBytesGroup(w, freq.colType, freq.scale, false, kb, iv)
		aggs := w.groupAggs[w.groups[gIdx].aggStart:]
		add := int64(lo)
		for k, out := range j.spec.Outputs {
			if out.Kind == JoinOutputGroupKey {
				continue
			}
			next, okAdd := checkedAddInt64(aggs[k].count, add)
			if !okAdd {
				return errColumnarNeedFallback
			}
			aggs[k].count = next
		}
	}
	w.freqFastPath++
	return nil
}

func (j *compressedJoin) findOrInsertScalarOrBytesGroup(
	w *joinExecScratch,
	ct columnbatch.ColType,
	scale int8,
	isNull bool,
	kb []byte,
	iv int64,
) int {
	origArena := len(w.arena)
	kv := columnarGroupKeyVal{isNull: isNull, typ: ct, scale: scale, i64: iv}
	isBytes := ct == columnbatch.TypeBytes && !isNull
	if isBytes {
		kv.strOff = origArena
		kv.strLen = len(kb)
		w.arena = append(w.arena, kb...)
	}
	h := hashJoinKeyVal(kv, w.arena)
	gIdx, inserted := joinFindOrInsertGroup(&w.groups, &w.groupAggs, &w.groupTab, w.arena, nil, w.arena, kv, h, j.spec.Outputs)
	if !inserted && isBytes {
		w.arena = w.arena[:origArena]
	}
	return gIdx
}

func (j *compressedJoin) translateFactJoinCodes(
	vs *columnbatch.VerifiedStripe,
	sc *CompressedExecScratch,
	w *joinExecScratch,
	freq *joinFreqTable,
	sel []uint32,
	hasSel bool,
) (touched []uint32, sparse, ok bool, err error) {
	dc := w.probeDict.DictCount()
	w.probeCodeFreq = resize(w.probeCodeFreq, dc)
	lookup := func(u uint32) uint64 {
		if freq.colType == columnbatch.TypeBytes {
			return freq.lookupBytes(w.probeDict.BytesAt(u), w.probeDict.HashAt(u))
		}
		return freq.lookupI64(w.probeDict.Int64At(u), w.probeDict.HashAt(u))
	}
	if hasSel && shouldSparseDictTranslate(len(sel), dc) {
		if w.probeCodeFreqDirtyLen > 0 {
			clear(w.probeCodeFreq[:min(cap(w.probeCodeFreq), w.probeCodeFreqDirtyLen)])
			w.probeCodeFreqDirtyLen = 0
		}
		touched, ok, err = vs.CollectTouchedDictCodes(j.spec.FactCol, sel, w.wTouchedJoinCodes, &sc.opScratch)
		w.wTouchedJoinCodes = touched
		if err != nil || !ok {
			return touched, false, ok, err
		}
		for _, u := range touched {
			w.probeCodeFreq[u] = lookup(u)
		}
		w.dictEntriesEval += uint64(len(touched))
		return touched, true, true, nil
	}
	for d := range dc {
		w.probeCodeFreq[d] = lookup(uint32(d))
	}
	if dc > w.probeCodeFreqDirtyLen {
		w.probeCodeFreqDirtyLen = dc
	}
	w.dictEntriesEval += uint64(dc)
	return nil, false, true, nil
}
