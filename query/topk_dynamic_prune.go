package query

// Dynamic threshold-propagating, zone-map block-skipping Top-K engine over
// colview columns. Zero unsafe, zero warm allocations, exact PG16 ordering
// (ASC/DESC, NULLS FIRST/LAST, -0.0 == +0.0, NaN > +Inf, rowID tie-break).

import (
	"bytes"
	"cmp"
	"errors"
	"math"

	"github.com/thesyncim/vibecodec/colview"
)

const defaultTopKBlockSize = 1024

var (
	ErrTopKInvalidZoneMap  = errors.New("query: dynamic top-k zone map mismatch")
	ErrTopKUnsupportedKind = errors.New("query: dynamic top-k unsupported column kind")
	ErrTopKInvalidPayload  = errors.New("query: dynamic top-k invalid payload column")
)

// BlockZoneMap stores exact per-block [min, max] bounds and null/NaN metadata
// for a contiguous row range [Start, End) of a single column.
type BlockZoneMap struct {
	Start        uint32
	End          uint32
	NonNullCount uint32
	HasNull      bool
	HasNaN       bool
	HasNonNaN    bool
	MinInt       int64
	MaxInt       int64
	MinFlt       float64
	MaxFlt       float64
	MinBytes     []byte
	MaxBytes     []byte
	MinCode      uint32
	MaxCode      uint32
}

// ZoneMapIndex holds immutable per-block bounds for a colview.ColView.
type ZoneMapIndex struct {
	BlockSize  int
	RowCount   int
	Kind       colview.ColKind
	DictSorted bool
	Blocks     []BlockZoneMap
	Dict       [][]byte
}

// TopKStats reports block-skipping and scan telemetry.
type TopKStats struct {
	TotalBlocks   int
	BlocksVisited int
	BlocksSkipped int
	RowsScanned   int
	RowsAccepted  int
	EarlyStopped  bool
}

// SkipRate returns the fraction of blocks skipped in [0, 1].
func (s TopKStats) SkipRate() float64 {
	if s.TotalBlocks <= 0 {
		return 0
	}
	return float64(s.BlocksSkipped) / float64(s.TotalBlocks)
}

// TopKResultRow holds a single late-materialized value for a winning rowID.
type TopKResultRow struct {
	RowID   uint32
	Valid   bool
	IntVal  int64
	FltVal  float64
	BoolVal bool
	TextVal []byte
}

// BuildZoneMapIndex constructs a ZoneMapIndex for col.
func BuildZoneMapIndex(col colview.ColView, blockSize int) (ZoneMapIndex, error) {
	var idx ZoneMapIndex
	if err := BuildZoneMapIndexInto(&idx, col, blockSize); err != nil {
		return ZoneMapIndex{}, err
	}
	return idx, nil
}

// BuildZoneMapIndexInto rebuilds dst in place reusing its Blocks slice.
func BuildZoneMapIndexInto(dst *ZoneMapIndex, col colview.ColView, blockSize int) error {
	if err := col.Validate(); err != nil {
		return err
	}
	if col.Kind != colview.ColInt64 && col.Kind != colview.ColFloat64 && col.Kind != colview.ColDictText {
		return ErrTopKUnsupportedKind
	}
	if blockSize <= 0 {
		blockSize = defaultTopKBlockSize
	}
	nBlocks := 0
	if col.RowCount > 0 {
		nBlocks = (col.RowCount-1)/blockSize + 1
	}
	dst.Blocks = resizeFileProjection(dst.Blocks, nBlocks)
	dst.BlockSize, dst.RowCount, dst.Kind = blockSize, col.RowCount, col.Kind
	dst.Dict, dst.DictSorted = nil, false

	switch col.Kind {
	case colview.ColInt64:
		indexZoneMapNumeric(dst, col.Ints, col.Nulls, nil, func(z *BlockZoneMap, lo, hi int64) { z.MinInt, z.MaxInt = lo, hi })
	case colview.ColFloat64:
		indexZoneMapNumeric(dst, col.Floats, col.Nulls, math.IsNaN, func(z *BlockZoneMap, lo, hi float64) { z.MinFlt, z.MaxFlt = lo, hi })
	case colview.ColDictText:
		return dst.indexText(col)
	}
	return nil
}

func indexZoneMapNumeric[T int64 | float64](dst *ZoneMapIndex, vals []T, nulls []uint64, isNaN func(T) bool, set func(*BlockZoneMap, T, T)) {
	nRows, bs, hasNull := dst.RowCount, dst.BlockSize, len(nulls) > 0
	vals = vals[:nRows]
	for b := range dst.Blocks {
		start, end := b*bs, min(b*bs+bs, nRows)
		z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
		var lo, hi T
		first := true
		for r := start; r < end; r++ {
			if hasNull && colview.IsNullBit(nulls, r) {
				z.HasNull = true
				continue
			}
			v := vals[r]
			z.NonNullCount++
			if isNaN != nil && isNaN(v) {
				z.HasNaN = true
				continue
			}
			if first {
				lo, hi, z.HasNonNaN, first = v, v, true, false
			} else if v < lo {
				lo = v
			} else if v > hi {
				hi = v
			}
		}
		if z.HasNonNaN {
			set(&z, lo, hi)
		}
		dst.Blocks[b] = z
	}
}

func (dst *ZoneMapIndex) indexText(col colview.ColView) error {
	nRows, bs, hasNull := dst.RowCount, dst.BlockSize, len(col.Nulls) > 0
	codes, dict := col.DictCodes[:nRows], col.Dict
	dictSorted := isDictLexSorted(dict)
	dst.Dict, dst.DictSorted = dict, dictSorted
	for b := range dst.Blocks {
		start, end := b*bs, min(b*bs+bs, nRows)
		z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
		first := true
		for r := start; r < end; r++ {
			if hasNull && colview.IsNullBit(col.Nulls, r) {
				z.HasNull = true
				continue
			}
			c := codes[r]
			if uint64(c) >= uint64(len(dict)) {
				return colview.ErrInvalidShape
			}
			s := dict[c]
			z.NonNullCount++
			if first {
				z.MinCode, z.MaxCode, z.MinBytes, z.MaxBytes, z.HasNonNaN, first = c, c, s, s, true, false
				continue
			}
			if (dictSorted && c < z.MinCode) || (!dictSorted && bytes.Compare(s, z.MinBytes) < 0) {
				z.MinCode, z.MinBytes = c, s
			} else if (dictSorted && c > z.MaxCode) || (!dictSorted && bytes.Compare(s, z.MaxBytes) > 0) {
				z.MaxCode, z.MaxBytes = c, s
			}
		}
		dst.Blocks[b] = z
	}
	return nil
}

func isDictLexSorted(dict [][]byte) bool {
	for i := 1; i < len(dict); i++ {
		if bytes.Compare(dict[i-1], dict[i]) >= 0 {
			return false
		}
	}
	return true
}

func cmpFloatPG(a, b float64) int {
	aNaN, bNaN := math.IsNaN(a), math.IsNaN(b)
	switch {
	case aNaN && bNaN:
		return 0
	case aNaN:
		return 1
	case bNaN:
		return -1
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func bestBlockRowID(z BlockZoneMap, asc bool) uint32 {
	if asc {
		return z.Start
	}
	return z.End - 1
}

func tieRowIDOutranks(z BlockZoneMap, worstID uint32, asc bool) bool {
	if asc {
		return z.Start < worstID
	}
	return z.End-1 > worstID
}

func blockBestIsNull(z BlockZoneMap, nullsLast bool) bool {
	if !nullsLast {
		return z.HasNull
	}
	return z.NonNullCount == 0
}

func blockBestFloat(z BlockZoneMap, desc bool) float64 {
	if desc {
		if z.HasNaN {
			return math.NaN()
		}
		return z.MaxFlt
	}
	if z.HasNonNaN {
		return z.MinFlt
	}
	return math.NaN()
}

func topKOutranks(aValid, bValid bool, aRowID, bRowID uint32, spec OrderSpec, keyCmp int) bool {
	if aValid != bValid {
		return aValid == spec.NullsLast
	}
	if aValid && keyCmp != 0 {
		return (keyCmp < 0) != spec.Desc
	}
	return (aRowID < bRowID) == spec.TieBreakAsc
}

func topKBlockBetter(a, b BlockZoneMap, spec OrderSpec, keyCmp int) bool {
	aNull, bNull := blockBestIsNull(a, spec.NullsLast), blockBestIsNull(b, spec.NullsLast)
	if aNull != bNull {
		return aNull != spec.NullsLast
	}
	if !aNull && keyCmp != 0 {
		return (keyCmp < 0) != spec.Desc
	}
	return (bestBlockRowID(a, spec.TieBreakAsc) < bestBlockRowID(b, spec.TieBreakAsc)) == spec.TieBreakAsc
}

func topKBlockCanBeat(z BlockZoneMap, worstValid bool, worstRowID uint32, spec OrderSpec, keyCmp int) bool {
	if !worstValid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worstRowID, spec.TieBreakAsc)
		}
		return z.NonNullCount > 0 || tieRowIDOutranks(z, worstRowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	if keyCmp != 0 {
		return (keyCmp < 0) != spec.Desc
	}
	return tieRowIDOutranks(z, worstRowID, spec.TieBreakAsc)
}

func blockKeyCmp(a, b BlockZoneMap, kind colview.ColKind, desc, dictSorted bool) int {
	switch kind {
	case colview.ColInt64:
		if desc {
			return cmp.Compare(a.MaxInt, b.MaxInt)
		}
		return cmp.Compare(a.MinInt, b.MinInt)
	case colview.ColFloat64:
		return cmpFloatPG(blockBestFloat(a, desc), blockBestFloat(b, desc))
	default:
		if dictSorted {
			if desc {
				return cmp.Compare(a.MaxCode, b.MaxCode)
			}
			return cmp.Compare(a.MinCode, b.MinCode)
		}
		if desc {
			return bytes.Compare(a.MaxBytes, b.MaxBytes)
		}
		return bytes.Compare(a.MinBytes, b.MinBytes)
	}
}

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

func intOutranks(a, b topKIntEntry, spec OrderSpec) bool {
	return topKOutranks(a.valid, b.valid, a.rowID, b.rowID, spec, cmp.Compare(a.key, b.key))
}
func fltOutranks(a, b topKFltEntry, spec OrderSpec) bool {
	return topKOutranks(a.valid, b.valid, a.rowID, b.rowID, spec, cmpFloatPG(a.key, b.key))
}
func txtOutranks(a, b topKTxtEntry, spec OrderSpec, dictSorted bool) bool {
	var c int
	if a.valid && b.valid {
		if dictSorted {
			c = cmp.Compare(a.code, b.code)
		} else {
			c = bytes.Compare(a.bytes, b.bytes)
		}
	}
	return topKOutranks(a.valid, b.valid, a.rowID, b.rowID, spec, c)
}

func siftUpInt(h []topKIntEntry, i int, spec OrderSpec) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !intOutranks(h[p], item, spec) {
			break
		}
		h[i], i = h[p], p
	}
	h[i] = item
}

func siftDownInt(h []topKIntEntry, i int, spec OrderSpec) {
	n, item := len(h), h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && intOutranks(h[worst], h[r], spec) {
			worst = r
		}
		if !intOutranks(item, h[worst], spec) {
			break
		}
		h[i], i = h[worst], worst
	}
	h[i] = item
}

func drainIntRowIDs(dst []uint32, h []topKIntEntry, spec OrderSpec) []uint32 {
	n := len(h)
	dst = resize(dst, n)
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0], h = h[last], h[:last]
		if len(h) > 1 {
			siftDownInt(h, 0, spec)
		}
	}
	return dst
}

func siftUpFlt(h []topKFltEntry, i int, spec OrderSpec) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !fltOutranks(h[p], item, spec) {
			break
		}
		h[i], i = h[p], p
	}
	h[i] = item
}

func siftDownFlt(h []topKFltEntry, i int, spec OrderSpec) {
	n, item := len(h), h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && fltOutranks(h[worst], h[r], spec) {
			worst = r
		}
		if !fltOutranks(item, h[worst], spec) {
			break
		}
		h[i], i = h[worst], worst
	}
	h[i] = item
}

func drainFltRowIDs(dst []uint32, h []topKFltEntry, spec OrderSpec) []uint32 {
	n := len(h)
	dst = resize(dst, n)
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0], h = h[last], h[:last]
		if len(h) > 1 {
			siftDownFlt(h, 0, spec)
		}
	}
	return dst
}

func siftUpTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !txtOutranks(h[p], item, spec, dictSorted) {
			break
		}
		h[i], i = h[p], p
	}
	h[i] = item
}

func siftDownTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	n, item := len(h), h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && txtOutranks(h[worst], h[r], spec, dictSorted) {
			worst = r
		}
		if !txtOutranks(item, h[worst], spec, dictSorted) {
			break
		}
		h[i], i = h[worst], worst
	}
	h[i] = item
}

func drainTxtRowIDs(dst []uint32, h []topKTxtEntry, spec OrderSpec, dictSorted bool) []uint32 {
	n := len(h)
	dst = resize(dst, n)
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0], h = h[last], h[:last]
		if len(h) > 1 {
			siftDownTxt(h, 0, spec, dictSorted)
		}
	}
	return dst
}

// DynamicTopKScanner executes Top-K queries over colview columns with dynamic
// threshold tightening and zone-map block skipping.
type DynamicTopKScanner struct {
	order   []uint32
	intHeap []topKIntEntry
	fltHeap []topKFltEntry
	txtHeap []topKTxtEntry
}

func (s *DynamicTopKScanner) initBlockHeap(blocks []BlockZoneMap, kind colview.ColKind, spec OrderSpec, dictSorted bool) []uint32 {
	n := len(blocks)
	if cap(s.order) < n {
		s.order = make([]uint32, n)
	} else {
		s.order = s.order[:n]
	}
	order := s.order
	for i := range n {
		order[i] = uint32(i)
	}
	sift := func(i int) { siftDownBlock(order, i, blocks, kind, spec, dictSorted) }
	for i := n/2 - 1; i >= 0; i-- {
		sift(i)
	}
	return order
}

func siftDownBlock(order []uint32, i int, blocks []BlockZoneMap, kind colview.ColKind, spec OrderSpec, dictSorted bool) {
	n, idx, z := len(order), order[i], blocks[order[i]]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best, bestIdx, bestZ := l, order[l], blocks[order[l]]
		if r := l + 1; r < n {
			rIdx := order[r]
			if rZ := blocks[rIdx]; topKBlockBetter(rZ, bestZ, spec, blockKeyCmp(rZ, bestZ, kind, spec.Desc, dictSorted)) {
				best, bestIdx, bestZ = r, rIdx, rZ
			}
		}
		if !topKBlockBetter(bestZ, z, spec, blockKeyCmp(bestZ, z, kind, spec.Desc, dictSorted)) {
			break
		}
		order[i], i = bestIdx, best
	}
	order[i] = idx
}

func (s *DynamicTopKScanner) prepareScanSpec(col colview.ColView, zm *ZoneMapIndex, kind colview.ColKind, k int, spec OrderSpec, dictSorted bool) ([]uint32, TopKStats, int, bool, error) {
	if zm == nil {
		return nil, TopKStats{}, 0, true, ErrTopKInvalidZoneMap
	}
	if err := col.Validate(); err != nil {
		return nil, TopKStats{}, 0, true, err
	}
	if zm.Kind != col.Kind || col.Kind != kind || zm.RowCount != col.RowCount || (col.RowCount > 0 && len(zm.Blocks) == 0) {
		return nil, TopKStats{}, 0, true, ErrTopKInvalidZoneMap
	}
	stats := TopKStats{TotalBlocks: len(zm.Blocks)}
	if k <= 0 || col.RowCount == 0 {
		stats.BlocksSkipped, stats.EarlyStopped = len(zm.Blocks), len(zm.Blocks) > 0 && k <= 0
		return nil, stats, 0, true, nil
	}
	return s.initBlockHeap(zm.Blocks, kind, spec, dictSorted), stats, min(k, col.RowCount), false, nil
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

// ScanInt64 returns the top k rowIDs of col ordered according to spec (0 allocs warm).
func (s *DynamicTopKScanner) ScanInt64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	order, stats, k, done, err := s.prepareScanSpec(col, zm, colview.ColInt64, k, spec, false)
	if done {
		return dst[:0], stats, err
	}
	blocks, vals, nulls, hasNull := zm.Blocks, col.Ints[:min(len(col.Ints), col.RowCount)], col.Nulls, len(col.Nulls) > 0
	h := s.intHeap
	if cap(h) < k {
		h = make([]topKIntEntry, 0, k)
	} else {
		h = h[:0]
	}
	for len(order) > 0 {
		z := blocks[order[0]]
		if len(h) == k {
			c := cmp.Compare(z.MinInt, h[0].key)
			if spec.Desc {
				c = cmp.Compare(z.MaxInt, h[0].key)
			}
			if !topKBlockCanBeat(z, h[0].valid, h[0].rowID, spec, c) {
				stats.BlocksSkipped += len(order)
				stats.EarlyStopped = true
				break
			}
		}
		last := len(order) - 1
		order[0], order = order[last], order[:last]
		if len(order) > 1 {
			siftDownBlock(order, 0, blocks, colview.ColInt64, spec, false)
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		noNull := !hasNull || !z.HasNull
		for r := start; r < end; r++ {
			var cand topKIntEntry
			if noNull || !colview.IsNullBit(nulls, r) {
				cand = topKIntEntry{key: vals[r], rowID: uint32(r), valid: true}
			} else {
				cand = topKIntEntry{rowID: uint32(r)}
			}
			if len(h) < k {
				h = append(h, cand)
				siftUpInt(h, len(h)-1, spec)
				stats.RowsAccepted++
			} else if intOutranks(cand, h[0], spec) {
				h[0] = cand
				siftDownInt(h, 0, spec)
				stats.RowsAccepted++
			}
		}
	}
	s.intHeap = h
	return drainIntRowIDs(dst, h, spec), stats, nil
}

// ScanFloat64 returns the top k rowIDs of col with PG16 NaN > +Inf semantics (0 allocs warm).
func (s *DynamicTopKScanner) ScanFloat64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	order, stats, k, done, err := s.prepareScanSpec(col, zm, colview.ColFloat64, k, spec, false)
	if done {
		return dst[:0], stats, err
	}
	blocks, vals, nulls, hasNull := zm.Blocks, col.Floats[:min(len(col.Floats), col.RowCount)], col.Nulls, len(col.Nulls) > 0
	h := s.fltHeap
	if cap(h) < k {
		h = make([]topKFltEntry, 0, k)
	} else {
		h = h[:0]
	}
	for len(order) > 0 {
		z := blocks[order[0]]
		if len(h) == k && !topKBlockCanBeat(z, h[0].valid, h[0].rowID, spec, cmpFloatPG(blockBestFloat(z, spec.Desc), h[0].key)) {
			stats.BlocksSkipped += len(order)
			stats.EarlyStopped = true
			break
		}
		last := len(order) - 1
		order[0], order = order[last], order[:last]
		if len(order) > 1 {
			siftDownBlock(order, 0, blocks, colview.ColFloat64, spec, false)
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		noNull := !hasNull || !z.HasNull
		for r := start; r < end; r++ {
			var cand topKFltEntry
			if noNull || !colview.IsNullBit(nulls, r) {
				cand = topKFltEntry{key: vals[r], rowID: uint32(r), valid: true}
			} else {
				cand = topKFltEntry{rowID: uint32(r)}
			}
			if len(h) < k {
				h = append(h, cand)
				siftUpFlt(h, len(h)-1, spec)
				stats.RowsAccepted++
			} else if fltOutranks(cand, h[0], spec) {
				h[0] = cand
				siftDownFlt(h, 0, spec)
				stats.RowsAccepted++
			}
		}
	}
	s.fltHeap = h
	return drainFltRowIDs(dst, h, spec), stats, nil
}

// ScanDictText returns the top k rowIDs of a ColDictText column (0 allocs warm).
func (s *DynamicTopKScanner) ScanDictText(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	if zm == nil {
		return dst[:0], TopKStats{}, ErrTopKInvalidZoneMap
	}
	dict := col.Dict
	dictSorted := zm.DictSorted && len(dict) == len(zm.Dict)
	if !dictSorted && len(dict) > 0 && len(zm.Dict) == 0 {
		dictSorted = isDictLexSorted(dict)
	}
	order, stats, k, done, err := s.prepareScanSpec(col, zm, colview.ColDictText, k, spec, dictSorted)
	if done {
		return dst[:0], stats, err
	}
	blocks, codes, nulls, hasNull := zm.Blocks, col.DictCodes[:col.RowCount], col.Nulls, len(col.Nulls) > 0
	h := s.txtHeap
	if cap(h) < k {
		h = make([]topKTxtEntry, 0, k)
	} else {
		h = h[:0]
	}
	for len(order) > 0 {
		z := blocks[order[0]]
		if len(h) == k {
			var c int
			if dictSorted {
				if spec.Desc {
					c = cmp.Compare(z.MaxCode, h[0].code)
				} else {
					c = cmp.Compare(z.MinCode, h[0].code)
				}
			} else if spec.Desc {
				c = bytes.Compare(z.MaxBytes, h[0].bytes)
			} else {
				c = bytes.Compare(z.MinBytes, h[0].bytes)
			}
			if !topKBlockCanBeat(z, h[0].valid, h[0].rowID, spec, c) {
				stats.BlocksSkipped += len(order)
				stats.EarlyStopped = true
				break
			}
		}
		last := len(order) - 1
		order[0], order = order[last], order[:last]
		if len(order) > 1 {
			siftDownBlock(order, 0, blocks, colview.ColDictText, spec, dictSorted)
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		noNull := !hasNull || !z.HasNull
		for r := start; r < end; r++ {
			var cand topKTxtEntry
			if noNull || !colview.IsNullBit(nulls, r) {
				c := codes[r]
				if uint64(c) >= uint64(len(dict)) {
					return dst[:0], stats, colview.ErrInvalidShape
				}
				var b []byte
				if !dictSorted {
					b = dict[c]
				}
				cand = topKTxtEntry{code: c, rowID: uint32(r), valid: true, bytes: b}
			} else {
				cand = topKTxtEntry{rowID: uint32(r)}
			}
			if len(h) < k {
				h = append(h, cand)
				siftUpTxt(h, len(h)-1, spec, dictSorted)
				stats.RowsAccepted++
			} else if txtOutranks(cand, h[0], spec, dictSorted) {
				h[0] = cand
				siftDownTxt(h, 0, spec, dictSorted)
				stats.RowsAccepted++
			}
		}
	}
	s.txtHeap = h
	return drainTxtRowIDs(dst, h, spec, dictSorted), stats, nil
}

// ScanAndMaterialize runs dynamic Top-K and late-materializes winning rows.
func (s *DynamicTopKScanner) ScanAndMaterialize(
	rowIDDst []uint32, table colview.TableView, orderCol int, zm *ZoneMapIndex,
	payloadCols []int, payloadDst [][]TopKResultRow, k int, spec OrderSpec,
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
		for j, rid := range rowIDs {
			r := int(rid)
			switch pCol.Kind {
			case colview.ColInt64:
				v, ok := pCol.Int64(r)
				out[j] = TopKResultRow{RowID: rid, Valid: ok, IntVal: v}
			case colview.ColFloat64:
				v, ok := pCol.Float64(r)
				out[j] = TopKResultRow{RowID: rid, Valid: ok, FltVal: v}
			case colview.ColBool:
				v, ok := pCol.Bool(r)
				out[j] = TopKResultRow{RowID: rid, Valid: ok, BoolVal: v}
			case colview.ColDictText:
				v, ok := pCol.DictBytes(r)
				out[j] = TopKResultRow{RowID: rid, Valid: ok, TextVal: v}
			default:
				return rowIDs, payloadDst, stats, ErrTopKUnsupportedKind
			}
		}
		payloadDst[i] = out
	}
	return rowIDs, payloadDst, stats, nil
}
