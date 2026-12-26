package query

// Dynamic threshold-propagating, zone-map block-skipping Top-K engine over
// internal/colview columns.
//
// Design invariants:
//   - Zero unsafe, zero background goroutines, zero mutable hot-path maps.
//   - Warm scans allocate 0 B/op (0 allocs/op) when reusing DynamicTopKScanner
//     and caller-owned output slices.
//   - Exact PostgreSQL 16 ordering parity across ASC/DESC, NULLS FIRST/LAST,
//     IEEE-754 -0.0 == +0.0, PostgreSQL NaN > +Inf semantics, and tie-breaking
//     by rowID (ASC or DESC).
//   - Blocks are organized in a bottom-up O(B) priority heap ordered by each
//     block's best possible row (rank bound + best tie-break rowID). The first
//     time the best remaining block cannot outrank the K-th heap threshold,
//     every remaining block is skipped immediately in O(1).
//   - Payload columns are late-materialized strictly for the K winning rowIDs.

import (
	"bytes"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/colview"
)

const defaultTopKBlockSize = 1024

var (
	// ErrTopKInvalidZoneMap reports a nil, empty, or mismatched ZoneMapIndex.
	ErrTopKInvalidZoneMap = errors.New("query: dynamic top-k zone map mismatch")
	// ErrTopKUnsupportedKind reports a column kind not supported by DynamicTopKScanner.
	ErrTopKUnsupportedKind = errors.New("query: dynamic top-k unsupported column kind")
	// ErrTopKInvalidPayload reports an out-of-bounds payload column or mismatched shape.
	ErrTopKInvalidPayload = errors.New("query: dynamic top-k invalid payload column")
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

	MinInt int64
	MaxInt int64

	MinFlt float64
	MaxFlt float64

	// For ColDictText: MinBytes/MaxBytes alias col.Dict entries (zero copy).
	// When the index has DictSorted == true, MinCode/MaxCode allow single-cycle
	// integer bound comparisons.
	MinBytes []byte
	MaxBytes []byte
	MinCode  uint32
	MaxCode  uint32
}

// ZoneMapIndex holds immutable per-block bounds for a colview.ColView.
// Once constructed, it is safe for concurrent read-only use by multiple
// DynamicTopKScanner instances.
type ZoneMapIndex struct {
	BlockSize  int
	RowCount   int
	Kind       colview.ColKind
	DictSorted bool
	Blocks     []BlockZoneMap
	Dict       [][]byte
}

// TopKStats reports block-skipping and scan telemetry for a DynamicTopKScanner call.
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
// TextVal aliases the source column dictionary (zero copy).
type TopKResultRow struct {
	RowID   uint32
	Valid   bool
	IntVal  int64
	FltVal  float64
	BoolVal bool
	TextVal []byte
}

// BuildZoneMapIndex constructs a ZoneMapIndex for col using blockSize rows per
// block (defaults to 1024 when blockSize <= 0).
func BuildZoneMapIndex(col colview.ColView, blockSize int) (ZoneMapIndex, error) {
	var idx ZoneMapIndex
	if err := BuildZoneMapIndexInto(&idx, col, blockSize); err != nil {
		return ZoneMapIndex{}, err
	}
	return idx, nil
}

// BuildZoneMapIndexInto rebuilds dst in place reusing its Blocks slice when
// capacity permits.
func BuildZoneMapIndexInto(dst *ZoneMapIndex, col colview.ColView, blockSize int) error {
	if err := col.Validate(); err != nil {
		return err
	}
	switch col.Kind {
	case colview.ColInt64, colview.ColFloat64, colview.ColDictText:
	default:
		return ErrTopKUnsupportedKind
	}
	if blockSize <= 0 {
		blockSize = defaultTopKBlockSize
	}
	nRows := col.RowCount
	nBlocks := 0
	if nRows > 0 {
		nBlocks = (nRows-1)/blockSize + 1
	}
	if cap(dst.Blocks) < nBlocks {
		dst.Blocks = make([]BlockZoneMap, nBlocks)
	} else {
		dst.Blocks = dst.Blocks[:nBlocks]
	}
	dst.BlockSize = blockSize
	dst.RowCount = nRows
	dst.Kind = col.Kind
	dst.Dict = nil
	dst.DictSorted = false

	hasNullBitmap := len(col.Nulls) > 0
	switch col.Kind {
	case colview.ColInt64:
		vals := col.Ints[:nRows]
		for b := range nBlocks {
			start := b * blockSize
			end := min(start+blockSize, nRows)
			z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
			first := true
			for r := start; r < end; r++ {
				if hasNullBitmap && colview.IsNullBit(col.Nulls, r) {
					z.HasNull = true
					continue
				}
				v := vals[r]
				z.NonNullCount++
				if first {
					z.MinInt = v
					z.MaxInt = v
					z.HasNonNaN = true
					first = false
					continue
				}
				if v < z.MinInt {
					z.MinInt = v
				} else if v > z.MaxInt {
					z.MaxInt = v
				}
			}
			dst.Blocks[b] = z
		}

	case colview.ColFloat64:
		vals := col.Floats[:nRows]
		for b := range nBlocks {
			start := b * blockSize
			end := min(start+blockSize, nRows)
			z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
			first := true
			for r := start; r < end; r++ {
				if hasNullBitmap && colview.IsNullBit(col.Nulls, r) {
					z.HasNull = true
					continue
				}
				v := vals[r]
				z.NonNullCount++
				if math.IsNaN(v) {
					z.HasNaN = true
					continue
				}
				if first {
					z.MinFlt = v
					z.MaxFlt = v
					z.HasNonNaN = true
					first = false
					continue
				}
				if v < z.MinFlt {
					z.MinFlt = v
				} else if v > z.MaxFlt {
					z.MaxFlt = v
				}
			}
			dst.Blocks[b] = z
		}

	case colview.ColDictText:
		codes := col.DictCodes[:nRows]
		dict := col.Dict
		dst.Dict = dict
		dictSorted := isDictLexSorted(dict)
		dst.DictSorted = dictSorted
		for b := range nBlocks {
			start := b * blockSize
			end := min(start+blockSize, nRows)
			z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
			first := true
			for r := start; r < end; r++ {
				if hasNullBitmap && colview.IsNullBit(col.Nulls, r) {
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
					z.MinCode = c
					z.MaxCode = c
					z.MinBytes = s
					z.MaxBytes = s
					z.HasNonNaN = true
					first = false
					continue
				}
				if dictSorted {
					if c < z.MinCode {
						z.MinCode = c
						z.MinBytes = s
					} else if c > z.MaxCode {
						z.MaxCode = c
						z.MaxBytes = s
					}
				} else {
					if bytes.Compare(s, z.MinBytes) < 0 {
						z.MinCode = c
						z.MinBytes = s
					} else if bytes.Compare(s, z.MaxBytes) > 0 {
						z.MaxCode = c
						z.MaxBytes = s
					}
				}
			}
			dst.Blocks[b] = z
		}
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

// cmpFloatPG compares two float64 values using PostgreSQL total order:
// NaN > +Inf > finite > -Inf, all NaNs equal, and -0.0 == +0.0.
func cmpFloatPG(a, b float64) int {
	aNaN := math.IsNaN(a)
	bNaN := math.IsNaN(b)
	if aNaN {
		if bNaN {
			return 0
		}
		return 1
	}
	if bNaN {
		return -1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func bestBlockRowID(z BlockZoneMap, tieBreakAsc bool) uint32 {
	if tieBreakAsc {
		return z.Start
	}
	return z.End - 1
}

// tieRowIDOutranks reports whether block z's best possible rowID can beat worstID.
func tieRowIDOutranks(z BlockZoneMap, worstID uint32, tieBreakAsc bool) bool {
	if tieBreakAsc {
		return z.Start < worstID
	}
	return z.End-1 > worstID
}

// blockClass returns the coarse nullability ranking class of block z's best
// possible row under spec: 0 = best (NULL when NULLS FIRST, non-NULL when
// NULLS LAST), 1 = middle, 2 = all-null under NULLS LAST (worst).
func blockBestIsNull(z BlockZoneMap, nullsLast bool) bool {
	if !nullsLast {
		return z.HasNull
	}
	return z.NonNullCount == 0
}

func cmpNullClass(aNull, bNull, nullsLast bool) int {
	if aNull == bNull {
		return 0
	}
	if nullsLast {
		if !aNull {
			return -1
		}
		return 1
	}
	if aNull {
		return -1
	}
	return 1
}

func cmpTieRowID(aID, bID uint32, tieBreakAsc bool) int {
	if aID == bID {
		return 0
	}
	if tieBreakAsc {
		if aID < bID {
			return -1
		}
		return 1
	}
	if aID > bID {
		return -1
	}
	return 1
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

// --- int64 ordering & heap helpers ---

func intOutranks(a, b topKIntEntry, spec OrderSpec) bool {
	if a.valid != b.valid {
		if spec.NullsLast {
			return a.valid
		}
		return !a.valid
	}
	if a.valid && a.key != b.key {
		if spec.Desc {
			return a.key > b.key
		}
		return a.key < b.key
	}
	if spec.TieBreakAsc {
		return a.rowID < b.rowID
	}
	return a.rowID > b.rowID
}

func intBlockBetter(a, b BlockZoneMap, spec OrderSpec) bool {
	aNull := blockBestIsNull(a, spec.NullsLast)
	bNull := blockBestIsNull(b, spec.NullsLast)
	if c := cmpNullClass(aNull, bNull, spec.NullsLast); c != 0 {
		return c < 0
	}
	if !aNull {
		var av, bv int64
		if spec.Desc {
			av, bv = a.MaxInt, b.MaxInt
		} else {
			av, bv = a.MinInt, b.MinInt
		}
		if av != bv {
			if spec.Desc {
				return av > bv
			}
			return av < bv
		}
	}
	return cmpTieRowID(bestBlockRowID(a, spec.TieBreakAsc), bestBlockRowID(b, spec.TieBreakAsc), spec.TieBreakAsc) < 0
}

func intBlockCanBeat(z BlockZoneMap, worst topKIntEntry, spec OrderSpec) bool {
	if !worst.valid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
		}
		if z.NonNullCount > 0 {
			return true
		}
		return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	if spec.Desc {
		if z.MaxInt > worst.key {
			return true
		}
		if z.MaxInt < worst.key {
			return false
		}
	} else {
		if z.MinInt < worst.key {
			return true
		}
		if z.MinInt > worst.key {
			return false
		}
	}
	return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
}

func heapifyBlocksInt(order []uint32, blocks []BlockZoneMap, spec OrderSpec) {
	for i := len(order)/2 - 1; i >= 0; i-- {
		siftDownBlockInt(order, i, blocks, spec)
	}
}

func siftDownBlockInt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec) {
	n := len(order)
	idx := order[i]
	z := blocks[idx]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best := l
		bestIdx := order[l]
		bestZ := blocks[bestIdx]
		if r := l + 1; r < n {
			rIdx := order[r]
			rZ := blocks[rIdx]
			if intBlockBetter(rZ, bestZ, spec) {
				best = r
				bestIdx = rIdx
				bestZ = rZ
			}
		}
		if !intBlockBetter(bestZ, z, spec) {
			break
		}
		order[i] = bestIdx
		i = best
	}
	order[i] = idx
}

func siftUpInt(h []topKIntEntry, i int, spec OrderSpec) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !intOutranks(h[p], item, spec) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func siftDownInt(h []topKIntEntry, i int, spec OrderSpec) {
	n := len(h)
	item := h[i]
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
		h[i] = h[worst]
		i = worst
	}
	h[i] = item
}

func drainIntRowIDs(dst []uint32, h []topKIntEntry, spec OrderSpec) []uint32 {
	n := len(h)
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownInt(h, 0, spec)
		}
	}
	return dst
}

// --- float64 (PG16 NaN > +Inf) ordering & heap helpers ---

func fltOutranks(a, b topKFltEntry, spec OrderSpec) bool {
	if a.valid != b.valid {
		if spec.NullsLast {
			return a.valid
		}
		return !a.valid
	}
	if a.valid {
		if c := cmpFloatPG(a.key, b.key); c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	if spec.TieBreakAsc {
		return a.rowID < b.rowID
	}
	return a.rowID > b.rowID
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

func fltBlockBetter(a, b BlockZoneMap, spec OrderSpec) bool {
	aNull := blockBestIsNull(a, spec.NullsLast)
	bNull := blockBestIsNull(b, spec.NullsLast)
	if c := cmpNullClass(aNull, bNull, spec.NullsLast); c != 0 {
		return c < 0
	}
	if !aNull {
		if c := cmpFloatPG(blockBestFloat(a, spec.Desc), blockBestFloat(b, spec.Desc)); c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	return cmpTieRowID(bestBlockRowID(a, spec.TieBreakAsc), bestBlockRowID(b, spec.TieBreakAsc), spec.TieBreakAsc) < 0
}

func fltBlockCanBeat(z BlockZoneMap, worst topKFltEntry, spec OrderSpec) bool {
	if !worst.valid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
		}
		if z.NonNullCount > 0 {
			return true
		}
		return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	c := cmpFloatPG(blockBestFloat(z, spec.Desc), worst.key)
	if spec.Desc {
		if c > 0 {
			return true
		}
		if c < 0 {
			return false
		}
	} else {
		if c < 0 {
			return true
		}
		if c > 0 {
			return false
		}
	}
	return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
}

func heapifyBlocksFlt(order []uint32, blocks []BlockZoneMap, spec OrderSpec) {
	for i := len(order)/2 - 1; i >= 0; i-- {
		siftDownBlockFlt(order, i, blocks, spec)
	}
}

func siftDownBlockFlt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec) {
	n := len(order)
	idx := order[i]
	z := blocks[idx]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best := l
		bestIdx := order[l]
		bestZ := blocks[bestIdx]
		if r := l + 1; r < n {
			rIdx := order[r]
			rZ := blocks[rIdx]
			if fltBlockBetter(rZ, bestZ, spec) {
				best = r
				bestIdx = rIdx
				bestZ = rZ
			}
		}
		if !fltBlockBetter(bestZ, z, spec) {
			break
		}
		order[i] = bestIdx
		i = best
	}
	order[i] = idx
}

func siftUpFlt(h []topKFltEntry, i int, spec OrderSpec) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !fltOutranks(h[p], item, spec) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func siftDownFlt(h []topKFltEntry, i int, spec OrderSpec) {
	n := len(h)
	item := h[i]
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
		h[i] = h[worst]
		i = worst
	}
	h[i] = item
}

func drainFltRowIDs(dst []uint32, h []topKFltEntry, spec OrderSpec) []uint32 {
	n := len(h)
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownFlt(h, 0, spec)
		}
	}
	return dst
}

// --- dict text ordering & heap helpers ---

func txtOutranks(a, b topKTxtEntry, spec OrderSpec, dictSorted bool) bool {
	if a.valid != b.valid {
		if spec.NullsLast {
			return a.valid
		}
		return !a.valid
	}
	if a.valid {
		var c int
		if dictSorted {
			if a.code < b.code {
				c = -1
			} else if a.code > b.code {
				c = 1
			}
		} else {
			c = bytes.Compare(a.bytes, b.bytes)
		}
		if c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	if spec.TieBreakAsc {
		return a.rowID < b.rowID
	}
	return a.rowID > b.rowID
}

func txtBlockBetter(a, b BlockZoneMap, spec OrderSpec, dictSorted bool) bool {
	aNull := blockBestIsNull(a, spec.NullsLast)
	bNull := blockBestIsNull(b, spec.NullsLast)
	if c := cmpNullClass(aNull, bNull, spec.NullsLast); c != 0 {
		return c < 0
	}
	if !aNull {
		var c int
		if dictSorted {
			var ac, bc uint32
			if spec.Desc {
				ac, bc = a.MaxCode, b.MaxCode
			} else {
				ac, bc = a.MinCode, b.MinCode
			}
			if ac < bc {
				c = -1
			} else if ac > bc {
				c = 1
			}
		} else {
			if spec.Desc {
				c = bytes.Compare(a.MaxBytes, b.MaxBytes)
			} else {
				c = bytes.Compare(a.MinBytes, b.MinBytes)
			}
		}
		if c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	return cmpTieRowID(bestBlockRowID(a, spec.TieBreakAsc), bestBlockRowID(b, spec.TieBreakAsc), spec.TieBreakAsc) < 0
}

func txtBlockCanBeat(z BlockZoneMap, worst topKTxtEntry, spec OrderSpec, dictSorted bool) bool {
	if !worst.valid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
		}
		if z.NonNullCount > 0 {
			return true
		}
		return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	var c int
	if dictSorted {
		var zc uint32
		if spec.Desc {
			zc = z.MaxCode
		} else {
			zc = z.MinCode
		}
		if zc < worst.code {
			c = -1
		} else if zc > worst.code {
			c = 1
		}
	} else {
		if spec.Desc {
			c = bytes.Compare(z.MaxBytes, worst.bytes)
		} else {
			c = bytes.Compare(z.MinBytes, worst.bytes)
		}
	}
	if spec.Desc {
		if c > 0 {
			return true
		}
		if c < 0 {
			return false
		}
	} else {
		if c < 0 {
			return true
		}
		if c > 0 {
			return false
		}
	}
	return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
}

func heapifyBlocksTxt(order []uint32, blocks []BlockZoneMap, spec OrderSpec, dictSorted bool) {
	for i := len(order)/2 - 1; i >= 0; i-- {
		siftDownBlockTxt(order, i, blocks, spec, dictSorted)
	}
}

func siftDownBlockTxt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec, dictSorted bool) {
	n := len(order)
	idx := order[i]
	z := blocks[idx]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best := l
		bestIdx := order[l]
		bestZ := blocks[bestIdx]
		if r := l + 1; r < n {
			rIdx := order[r]
			rZ := blocks[rIdx]
			if txtBlockBetter(rZ, bestZ, spec, dictSorted) {
				best = r
				bestIdx = rIdx
				bestZ = rZ
			}
		}
		if !txtBlockBetter(bestZ, z, spec, dictSorted) {
			break
		}
		order[i] = bestIdx
		i = best
	}
	order[i] = idx
}

func siftUpTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !txtOutranks(h[p], item, spec, dictSorted) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func siftDownTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	n := len(h)
	item := h[i]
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
		h[i] = h[worst]
		i = worst
	}
	h[i] = item
}

func drainTxtRowIDs(dst []uint32, h []topKTxtEntry, spec OrderSpec, dictSorted bool) []uint32 {
	n := len(h)
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownTxt(h, 0, spec, dictSorted)
		}
	}
	return dst
}
