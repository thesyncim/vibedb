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
			sel, hasSel, residual, _, merr := evalStripePreds(stripe, v.Rows(), preds, sc)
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
						if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(batch, stripe, start, n, dim.dimCols, &sc.opScratch); derr != nil {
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
						if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(batch, stripe, chunkStart, chunkEnd-chunkStart, dim.dimCols, &sc.opScratch); derr != nil {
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
			if verr := columnbatch.OpenVerifiedStripe(stripe, &sc.verified); verr != nil {
				return verr
			}
			ok, ferr := sc.verified.AccumulateDictCodeFreq(j.spec.DimCol, sel, hasSel, &dim.freqView, &sc.opScratch)
			if ferr != nil {
				return ferr
			}
			if !ok {
				declined = true
				return errColumnarNeedFallback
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

func (j *compressedJoin) probeFreq(worker int, rows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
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
	if err := columnbatch.OpenVerifiedStripe(stripe, &sc.verified); err != nil {
		return err
	}
	ok, err := sc.verified.OpenDictLikeView(j.spec.FactCol, &w.probeDict, &sc.opScratch)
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
	stripeTotal, overflow, ok, err := sc.verified.SumTranslatedDictFreq(j.spec.FactCol, sel, hasSel, w.probeCodeFreq, &sc.opScratch)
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
