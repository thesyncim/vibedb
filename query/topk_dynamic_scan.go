package query

import (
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

func (s *DynamicTopKScanner) prepareTopKScan(col colview.ColView, zm *ZoneMapIndex, kind colview.ColKind, k int) (order []uint32, stats TopKStats, effK int, done bool, err error) {
	if err := validateTopKInputs(col, zm); err != nil {
		return nil, TopKStats{}, 0, true, err
	}
	if col.Kind != kind {
		return nil, TopKStats{}, 0, true, ErrTopKInvalidZoneMap
	}
	stats = TopKStats{TotalBlocks: len(zm.Blocks)}
	if k <= 0 || col.RowCount == 0 {
		stats.BlocksSkipped = len(zm.Blocks)
		stats.EarlyStopped = len(zm.Blocks) > 0 && k <= 0
		return nil, stats, 0, true, nil
	}
	if k > col.RowCount {
		k = col.RowCount
	}
	return s.initOrder(len(zm.Blocks)), stats, k, false, nil
}

type topKNumScanOps[E any, T any] struct {
	heap     []E
	vals     []T
	make     func(key T, rowID uint32, valid bool) E
	isValid  func(e E) bool
	outranks func(a, b E, spec OrderSpec) bool
	canBeat  func(z BlockZoneMap, cut E, spec OrderSpec) bool
	heapify  func(order []uint32, blocks []BlockZoneMap, spec OrderSpec)
	siftBlk  func(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec)
	siftUp   func(h []E, i int, spec OrderSpec)
	siftDown func(h []E, i int, spec OrderSpec)
	drain    func(dst []uint32, h []E, spec OrderSpec) []uint32
	skipZero bool
}

func scanTopKNumeric[E any, T any](
	s *DynamicTopKScanner,
	dst []uint32,
	col colview.ColView,
	zm *ZoneMapIndex,
	kind colview.ColKind,
	k int,
	spec OrderSpec,
	ops topKNumScanOps[E, T],
) ([]uint32, []E, TopKStats, error) {
	order, stats, k, done, err := s.prepareTopKScan(col, zm, kind, k)
	if done {
		return dst[:0], ops.heap, stats, err
	}
	blocks := zm.Blocks
	ops.heapify(order, blocks, spec)

	h := ops.heap
	if cap(h) < k {
		h = make([]E, 0, k)
	} else {
		h = h[:0]
	}
	nulls := col.Nulls
	hasNullBM := len(nulls) > 0

	for len(order) > 0 {
		z := blocks[order[0]]
		if len(h) == k && !ops.canBeat(z, h[0], spec) {
			stats.BlocksSkipped += len(order)
			stats.EarlyStopped = true
			break
		}
		last := len(order) - 1
		order[0] = order[last]
		order = order[:last]
		if len(order) > 1 {
			ops.siftBlk(order, 0, blocks, spec)
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start

		if !hasNullBM || !z.HasNull {
			r := start
			for ; r < end && len(h) < k; r++ {
				h = append(h, ops.make(ops.vals[r], uint32(r), true))
				ops.siftUp(h, len(h)-1, spec)
				stats.RowsAccepted++
			}
			if r < end {
				cut := h[0]
				if !ops.isValid(cut) && !spec.NullsLast {
					continue
				}
				for ; r < end; r++ {
					cand := ops.make(ops.vals[r], uint32(r), true)
					if (!ops.skipZero || ops.isValid(cut)) && !ops.outranks(cand, cut, spec) {
						continue
					}
					h[0] = cand
					ops.siftDown(h, 0, spec)
					cut = h[0]
					stats.RowsAccepted++
				}
			}
		} else {
			for r := start; r < end; r++ {
				isNull := colview.IsNullBit(nulls, r)
				var v T
				if !isNull {
					v = ops.vals[r]
				}
				cand := ops.make(v, uint32(r), !isNull)
				if len(h) == k {
					if !ops.outranks(cand, h[0], spec) {
						continue
					}
					h[0] = cand
					ops.siftDown(h, 0, spec)
				} else {
					h = append(h, cand)
					ops.siftUp(h, len(h)-1, spec)
				}
				stats.RowsAccepted++
			}
		}
	}
	return ops.drain(dst, h, spec), h, stats, nil
}

// ScanInt64 returns the top k rowIDs of col ordered according to spec,
// overwriting dst[:0] with zero heap allocations once scanner/dst are warm.
func (s *DynamicTopKScanner) ScanInt64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	out, h, stats, err := scanTopKNumeric(s, dst, col, zm, colview.ColInt64, k, spec, topKNumScanOps[topKIntEntry, int64]{
		heap: s.intHeap,
		vals: col.Ints[:min(len(col.Ints), col.RowCount)],
		make: func(key int64, rowID uint32, valid bool) topKIntEntry {
			return topKIntEntry{key: key, rowID: rowID, valid: valid}
		},
		isValid:  func(e topKIntEntry) bool { return e.valid },
		outranks: intOutranks,
		canBeat:  intBlockCanBeat,
		heapify:  heapifyBlocksInt,
		siftBlk:  siftDownBlockInt,
		siftUp:   siftUpInt,
		siftDown: siftDownInt,
		drain:    drainIntRowIDs,
		skipZero: true,
	})
	s.intHeap = h
	return out, stats, err
}

// ScanFloat64 returns the top k rowIDs of col ordered according to spec with
// exact PostgreSQL NaN > +Inf semantics and zero warm allocations.
func (s *DynamicTopKScanner) ScanFloat64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	out, h, stats, err := scanTopKNumeric(s, dst, col, zm, colview.ColFloat64, k, spec, topKNumScanOps[topKFltEntry, float64]{
		heap: s.fltHeap,
		vals: col.Floats[:min(len(col.Floats), col.RowCount)],
		make: func(key float64, rowID uint32, valid bool) topKFltEntry {
			return topKFltEntry{key: key, rowID: rowID, valid: valid}
		},
		isValid:  func(e topKFltEntry) bool { return e.valid },
		outranks: fltOutranks,
		canBeat:  fltBlockCanBeat,
		heapify:  heapifyBlocksFlt,
		siftBlk:  siftDownBlockFlt,
		siftUp:   siftUpFlt,
		siftDown: siftDownFlt,
		drain:    drainFltRowIDs,
	})
	s.fltHeap = h
	return out, stats, err
}

// ScanDictText returns the top k rowIDs of a ColDictText column ordered
// lexicographically according to spec with zero warm allocations.
func (s *DynamicTopKScanner) ScanDictText(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	order, stats, k, done, err := s.prepareTopKScan(col, zm, colview.ColDictText, k)
	if done {
		return dst[:0], stats, err
	}
	blocks := zm.Blocks
	dict := col.Dict
	dictSorted := zm.DictSorted && len(dict) == len(zm.Dict)
	if !dictSorted && len(dict) > 0 && len(zm.Dict) == 0 {
		dictSorted = isDictLexSorted(dict)
	}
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
		z := blocks[order[0]]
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
		start, end := int(z.Start), int(z.End)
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
			} else {
				h = append(h, cand)
				siftUpTxt(h, len(h)-1, spec, dictSorted)
			}
			stats.RowsAccepted++
		}
	}

	s.txtHeap = h
	return drainTxtRowIDs(dst, h, spec, dictSorted), stats, nil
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
