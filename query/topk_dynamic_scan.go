package query

import (
	"math"

	"github.com/thesyncim/vibedb/internal/colview"
)

type topKIntEntry struct {
	key   int64
	rowID uint32
	valid bool
}

type topKFltEntry struct {
	key   float64
	rowID uint32
	valid bool
}

type topKTxtEntry struct {
	code  uint32
	rowID uint32
	valid bool
	bytes []byte
}

// DynamicTopKScanner executes Top-K queries over colview columns with dynamic
// threshold tightening and zone-map block skipping. Instances are NOT safe for
// concurrent use by multiple goroutines; give each worker its own scanner while
// sharing immutable ZoneMapIndex values.
type DynamicTopKScanner struct {
	order   []uint32
	intHeap []topKIntEntry
	fltHeap []topKFltEntry
	txtHeap []topKTxtEntry
}

func (s *DynamicTopKScanner) initOrder(nBlocks int) []uint32 {
	if cap(s.order) < nBlocks {
		s.order = make([]uint32, nBlocks)
	} else {
		s.order = s.order[:nBlocks]
	}
	for i := range nBlocks {
		s.order[i] = uint32(i)
	}
	return s.order
}

func validateTopKInputs(col colview.ColView, zm *ZoneMapIndex) error {
	if zm == nil {
		return ErrTopKInvalidZoneMap
	}
	if err := col.Validate(); err != nil {
		return err
	}
	if zm.Kind != col.Kind || zm.RowCount != col.RowCount {
		return ErrTopKInvalidZoneMap
	}
	if col.RowCount > 0 && len(zm.Blocks) == 0 {
		return ErrTopKInvalidZoneMap
	}
	return nil
}

// Scan dispatches to ScanInt64, ScanFloat64, or ScanDictText based on col.Kind.
func (s *DynamicTopKScanner) Scan(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	switch col.Kind {
	case colview.ColInt64:
		return s.ScanInt64(dst, col, zm, k, spec)
	case colview.ColFloat64:
		return s.ScanFloat64(dst, col, zm, k, spec)
	case colview.ColDictText:
		return s.ScanDictText(dst, col, zm, k, spec)
	default:
		return dst[:0], TopKStats{}, ErrTopKUnsupportedKind
	}
}

// ScanInt64 returns the top k rowIDs of col ordered according to spec,
// overwriting dst[:0] with zero heap allocations once scanner/dst are warm.
func (s *DynamicTopKScanner) ScanInt64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	if err := validateTopKInputs(col, zm); err != nil {
		return dst[:0], TopKStats{}, err
	}
	if col.Kind != colview.ColInt64 {
		return dst[:0], TopKStats{}, ErrTopKInvalidZoneMap
	}
	blocks := zm.Blocks
	stats := TopKStats{TotalBlocks: len(blocks)}
	if k <= 0 || col.RowCount == 0 {
		stats.BlocksSkipped = len(blocks)
		stats.EarlyStopped = len(blocks) > 0 && k <= 0
		return dst[:0], stats, nil
	}
	if k > col.RowCount {
		k = col.RowCount
	}
	order := s.initOrder(len(blocks))
	heapifyBlocksInt(order, blocks, spec)

	if cap(s.intHeap) < k {
		s.intHeap = make([]topKIntEntry, 0, k)
	} else {
		s.intHeap = s.intHeap[:0]
	}
	h := s.intHeap
	vals := col.Ints[:col.RowCount]
	nulls := col.Nulls
	hasNullBM := len(nulls) > 0

	for len(order) > 0 {
		bIdx := order[0]
		z := blocks[bIdx]
		if len(h) == k && !intBlockCanBeat(z, h[0], spec) {
			stats.BlocksSkipped += len(order)
			stats.EarlyStopped = true
			break
		}
		last := len(order) - 1
		order[0] = order[last]
		order = order[:last]
		if len(order) > 1 {
			siftDownBlockInt(order, 0, blocks, spec)
		}
		stats.BlocksVisited++
		start := int(z.Start)
		end := int(z.End)
		stats.RowsScanned += end - start

		if !hasNullBM || !z.HasNull {
			r := start
			if len(h) < k {
				for ; r < end && len(h) < k; r++ {
					h = append(h, topKIntEntry{key: vals[r], rowID: uint32(r), valid: true})
					siftUpInt(h, len(h)-1, spec)
					stats.RowsAccepted++
				}
			}
			if r < end {
				cut := h[0]
				cutKey, cutRow, cutValid := cut.key, cut.rowID, cut.valid
				if !cutValid && !spec.NullsLast {
					// All k slots hold NULLs under NULLS FIRST; no non-null row can beat them.
					continue
				}
				if spec.Desc && spec.TieBreakAsc {
					for ; r < end; r++ {
						v := vals[r]
						if cutValid {
							if v < cutKey || (v == cutKey && uint32(r) >= cutRow) {
								continue
							}
						}
						h[0] = topKIntEntry{key: v, rowID: uint32(r), valid: true}
						siftDownInt(h, 0, spec)
						cut = h[0]
						cutKey, cutRow, cutValid = cut.key, cut.rowID, cut.valid
						stats.RowsAccepted++
					}
				} else if spec.Desc {
					for ; r < end; r++ {
						v := vals[r]
						if cutValid {
							if v < cutKey || (v == cutKey && uint32(r) <= cutRow) {
								continue
							}
						}
						h[0] = topKIntEntry{key: v, rowID: uint32(r), valid: true}
						siftDownInt(h, 0, spec)
						cut = h[0]
						cutKey, cutRow, cutValid = cut.key, cut.rowID, cut.valid
						stats.RowsAccepted++
					}
				} else if spec.TieBreakAsc {
					for ; r < end; r++ {
						v := vals[r]
						if cutValid {
							if v > cutKey || (v == cutKey && uint32(r) >= cutRow) {
								continue
							}
						}
						h[0] = topKIntEntry{key: v, rowID: uint32(r), valid: true}
						siftDownInt(h, 0, spec)
						cut = h[0]
						cutKey, cutRow, cutValid = cut.key, cut.rowID, cut.valid
						stats.RowsAccepted++
					}
				} else {
					for ; r < end; r++ {
						v := vals[r]
						if cutValid {
							if v > cutKey || (v == cutKey && uint32(r) <= cutRow) {
								continue
							}
						}
						h[0] = topKIntEntry{key: v, rowID: uint32(r), valid: true}
						siftDownInt(h, 0, spec)
						cut = h[0]
						cutKey, cutRow, cutValid = cut.key, cut.rowID, cut.valid
						stats.RowsAccepted++
					}
				}
			}
		} else {
			for r := start; r < end; r++ {
				isNull := colview.IsNullBit(nulls, r)
				var v int64
				if !isNull {
					v = vals[r]
				}
				cand := topKIntEntry{key: v, rowID: uint32(r), valid: !isNull}
				if len(h) == k {
					if !intOutranks(cand, h[0], spec) {
						continue
					}
					h[0] = cand
					siftDownInt(h, 0, spec)
					stats.RowsAccepted++
				} else {
					h = append(h, cand)
					siftUpInt(h, len(h)-1, spec)
					stats.RowsAccepted++
				}
			}
		}
	}

	s.intHeap = h
	dst = drainIntRowIDs(dst, h, spec)
	return dst, stats, nil
}

// ScanFloat64 returns the top k rowIDs of col ordered according to spec with
// exact PostgreSQL NaN > +Inf semantics and zero warm allocations.
func (s *DynamicTopKScanner) ScanFloat64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	if err := validateTopKInputs(col, zm); err != nil {
		return dst[:0], TopKStats{}, err
	}
	if col.Kind != colview.ColFloat64 {
		return dst[:0], TopKStats{}, ErrTopKInvalidZoneMap
	}
	blocks := zm.Blocks
	stats := TopKStats{TotalBlocks: len(blocks)}
	if k <= 0 || col.RowCount == 0 {
		stats.BlocksSkipped = len(blocks)
		stats.EarlyStopped = len(blocks) > 0 && k <= 0
		return dst[:0], stats, nil
	}
	if k > col.RowCount {
		k = col.RowCount
	}
	order := s.initOrder(len(blocks))
	heapifyBlocksFlt(order, blocks, spec)

	if cap(s.fltHeap) < k {
		s.fltHeap = make([]topKFltEntry, 0, k)
	} else {
		s.fltHeap = s.fltHeap[:0]
	}
	h := s.fltHeap
	vals := col.Floats[:col.RowCount]
	nulls := col.Nulls
	hasNullBM := len(nulls) > 0

	for len(order) > 0 {
		bIdx := order[0]
		z := blocks[bIdx]
		if len(h) == k && !fltBlockCanBeat(z, h[0], spec) {
			stats.BlocksSkipped += len(order)
			stats.EarlyStopped = true
			break
		}
		last := len(order) - 1
		order[0] = order[last]
		order = order[:last]
		if len(order) > 1 {
			siftDownBlockFlt(order, 0, blocks, spec)
		}
		stats.BlocksVisited++
		start := int(z.Start)
		end := int(z.End)
		stats.RowsScanned += end - start

		noNull := !hasNullBM || !z.HasNull
		if noNull {
			r := start
			if len(h) < k {
				for ; r < end && len(h) < k; r++ {
					h = append(h, topKFltEntry{key: vals[r], rowID: uint32(r), valid: true})
					siftUpFlt(h, len(h)-1, spec)
					stats.RowsAccepted++
				}
			}
			if r < end {
				cut := h[0]
				cutKey, cutRow, cutValid := cut.key, cut.rowID, cut.valid
				cutNaN := cutValid && math.IsNaN(cutKey)
				if !cutValid && !spec.NullsLast {
					continue
				}
				for ; r < end; r++ {
					v := vals[r]
					if cutValid && !cutNaN {
						if spec.Desc {
							if v < cutKey {
								continue
							}
							if v == cutKey {
								if spec.TieBreakAsc {
									if uint32(r) >= cutRow {
										continue
									}
								} else if uint32(r) <= cutRow {
									continue
								}
							}
						} else {
							if v > cutKey {
								continue
							}
							if v == cutKey {
								if spec.TieBreakAsc {
									if uint32(r) >= cutRow {
										continue
									}
								} else if uint32(r) <= cutRow {
									continue
								}
							}
						}
					}
					cand := topKFltEntry{key: v, rowID: uint32(r), valid: true}
					if !fltOutranks(cand, cut, spec) {
						continue
					}
					h[0] = cand
					siftDownFlt(h, 0, spec)
					cut = h[0]
					cutKey, cutRow, cutValid = cut.key, cut.rowID, cut.valid
					cutNaN = cutValid && math.IsNaN(cutKey)
					stats.RowsAccepted++
				}
			}
		} else {
			for r := start; r < end; r++ {
				isNull := colview.IsNullBit(nulls, r)
				var v float64
				if !isNull {
					v = vals[r]
				}
				cand := topKFltEntry{key: v, rowID: uint32(r), valid: !isNull}
				if len(h) == k {
					if !fltOutranks(cand, h[0], spec) {
						continue
					}
					h[0] = cand
					siftDownFlt(h, 0, spec)
					stats.RowsAccepted++
				} else {
					h = append(h, cand)
					siftUpFlt(h, len(h)-1, spec)
					stats.RowsAccepted++
				}
			}
		}
	}

	s.fltHeap = h
	dst = drainFltRowIDs(dst, h, spec)
	return dst, stats, nil
}

// ScanDictText returns the top k rowIDs of a ColDictText column ordered
// lexicographically according to spec with zero warm allocations.
func (s *DynamicTopKScanner) ScanDictText(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	if err := validateTopKInputs(col, zm); err != nil {
		return dst[:0], TopKStats{}, err
	}
	if col.Kind != colview.ColDictText {
		return dst[:0], TopKStats{}, ErrTopKInvalidZoneMap
	}
	blocks := zm.Blocks
	stats := TopKStats{TotalBlocks: len(blocks)}
	if k <= 0 || col.RowCount == 0 {
		stats.BlocksSkipped = len(blocks)
		stats.EarlyStopped = len(blocks) > 0 && k <= 0
		return dst[:0], stats, nil
	}
	if k > col.RowCount {
		k = col.RowCount
	}
	dict := col.Dict
	dictSorted := zm.DictSorted && len(dict) == len(zm.Dict)
	if !dictSorted && len(dict) > 0 && len(zm.Dict) == 0 {
		dictSorted = isDictLexSorted(dict)
	}
	order := s.initOrder(len(blocks))
	heapifyBlocksTxt(order, blocks, spec, dictSorted)

	if cap(s.txtHeap) < k {
		s.txtHeap = make([]topKTxtEntry, 0, k)
	} else {
		s.txtHeap = s.txtHeap[:0]
	}
	h := s.txtHeap
	codes := col.DictCodes[:col.RowCount]
	nulls := col.Nulls
	hasNullBM := len(nulls) > 0

	for len(order) > 0 {
		bIdx := order[0]
		z := blocks[bIdx]
		if len(h) == k && !txtBlockCanBeat(z, h[0], spec, dictSorted) {
			stats.BlocksSkipped += len(order)
			stats.EarlyStopped = true
			break
		}
		last := len(order) - 1
		order[0] = order[last]
		order = order[:last]
		if len(order) > 1 {
			siftDownBlockTxt(order, 0, blocks, spec, dictSorted)
		}
		stats.BlocksVisited++
		start := int(z.Start)
		end := int(z.End)
		stats.RowsScanned += end - start

		noNull := !hasNullBM || !z.HasNull
		for r := start; r < end; r++ {
			isNull := !noNull && colview.IsNullBit(nulls, r)
			var c uint32
			var b []byte
			if !isNull {
				c = codes[r]
				if uint64(c) >= uint64(len(dict)) {
					return dst[:0], stats, colview.ErrInvalidShape
				}
				if !dictSorted {
					b = dict[c]
				}
			}
			cand := topKTxtEntry{code: c, rowID: uint32(r), valid: !isNull, bytes: b}
			if len(h) == k {
				if !txtOutranks(cand, h[0], spec, dictSorted) {
					continue
				}
				h[0] = cand
				siftDownTxt(h, 0, spec, dictSorted)
				stats.RowsAccepted++
			} else {
				h = append(h, cand)
				siftUpTxt(h, len(h)-1, spec, dictSorted)
				stats.RowsAccepted++
			}
		}
	}

	s.txtHeap = h
	dst = drainTxtRowIDs(dst, h, spec, dictSorted)
	return dst, stats, nil
}

// ScanAndMaterialize runs dynamic Top-K over orderCol and late-materializes
// ONLY the K winning rowIDs across payloadCols. Caller owns rowIDDst and
// payloadDst (one slice per entry in payloadCols) for 0 allocs/op warm.
func (s *DynamicTopKScanner) ScanAndMaterialize(
	rowIDDst []uint32,
	table colview.TableView,
	orderCol int,
	zm *ZoneMapIndex,
	payloadCols []int,
	payloadDst [][]TopKResultRow,
	k int,
	spec OrderSpec,
) ([]uint32, [][]TopKResultRow, TopKStats, error) {
	col, ok := table.Col(orderCol)
	if !ok {
		return rowIDDst[:0], payloadDst, TopKStats{}, ErrTopKInvalidPayload
	}
	if len(payloadDst) < len(payloadCols) {
		grown := make([][]TopKResultRow, len(payloadCols))
		copy(grown, payloadDst)
		payloadDst = grown
	}
	for i, pc := range payloadCols {
		if pc < 0 || pc >= table.NumCols() {
			return rowIDDst[:0], payloadDst, TopKStats{}, ErrTopKInvalidPayload
		}
		if cap(payloadDst[i]) < max(k, 0) && k > 0 {
			payloadDst[i] = make([]TopKResultRow, 0, k)
		} else {
			payloadDst[i] = payloadDst[i][:0]
		}
	}

	rowIDs, stats, err := s.Scan(rowIDDst, col, zm, k, spec)
	if err != nil {
		return rowIDs[:0], payloadDst, stats, err
	}
	n := len(rowIDs)
	for i, pc := range payloadCols {
		pCol, _ := table.Col(pc)
		out := payloadDst[i][:n]
		switch pCol.Kind {
		case colview.ColInt64:
			for j, rid := range rowIDs {
				v, valid := pCol.Int64(int(rid))
				out[j] = TopKResultRow{RowID: rid, Valid: valid, IntVal: v}
			}
		case colview.ColFloat64:
			for j, rid := range rowIDs {
				v, valid := pCol.Float64(int(rid))
				out[j] = TopKResultRow{RowID: rid, Valid: valid, FltVal: v}
			}
		case colview.ColBool:
			for j, rid := range rowIDs {
				v, valid := pCol.Bool(int(rid))
				out[j] = TopKResultRow{RowID: rid, Valid: valid, BoolVal: v}
			}
		case colview.ColDictText:
			for j, rid := range rowIDs {
				v, valid := pCol.DictBytes(int(rid))
				out[j] = TopKResultRow{RowID: rid, Valid: valid, TextVal: v}
			}
		default:
			return rowIDs, payloadDst, stats, ErrTopKUnsupportedKind
		}
		payloadDst[i] = out
	}
	return rowIDs, payloadDst, stats, nil
}
