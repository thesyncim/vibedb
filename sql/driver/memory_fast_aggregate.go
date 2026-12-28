package driver

import (
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/query"
)

// GroupSums returns the group sum slice populated by the last SinkGroupCodeSum call.
func (e *MemoryFastExecutor) GroupSums() []int64 { return e.gSums }

// GroupCounts returns the group count slice populated by the last SinkGroupCodeSum call.
func (e *MemoryFastExecutor) GroupCounts() []uint64 { return e.gCnts }

// GroupByRadixInto computes exact COUNT/SUM/MIN/MAX per distinct keyCol value
// directly over tbl's columnar pages via pipe.FastRadixGroupSumInto (256-way
// L1-WCB carry-free SWAR Swiss-tag table). Rows where either keyCol or valCol
// is flagged NULL in the optional masks are excluded. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) GroupByRadixInto(
	tbl *tempTable,
	keyCol, valCol int,
	keyNulls, valNulls []uint64,
) ([]pipe.GroupAgg, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return nil, ErrMemoryFastUnsupported
	}
	m := &tbl.rows
	if m.count == 0 {
		e.radix.Groups = e.radix.Groups[:0]
		return e.radix.Groups, nil
	}
	var ok bool
	e.keysBuf, ok = m.decodeInt64ColumnInto(keyCol, e.keysBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	e.valsBuf, ok = m.decodeInt64ColumnInto(valCol, e.valsBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	keys, vals := e.keysBuf, e.valsBuf
	if len(keyNulls) > 0 || len(valNulls) > 0 {
		out := 0
		for i := range m.count {
			if isRowNull(keyNulls, i) || isRowNull(valNulls, i) {
				continue
			}
			keys[out] = keys[i]
			vals[out] = vals[i]
			out++
		}
		keys, vals = keys[:out], vals[:out]
	}
	return pipe.FastRadixGroupSumInto(keys, vals, &e.radix), nil
}

// GroupByRadixViewInto computes exact COUNT/SUM/MIN/MAX per distinct keyCol
// value over a colview.TableView without copying when neither column has a null
// bitmap (and without mutating caller slices when nulls are present). Allocates
// 0 B/op warm.
func (e *MemoryFastExecutor) GroupByRadixViewInto(
	view colview.TableView,
	keyCol, valCol int,
) ([]pipe.GroupAgg, error) {
	if view.Len() == 0 {
		if view.NumCols() == 0 {
			return nil, ErrMemoryFastUnsupported
		}
		e.radix.Groups = e.radix.Groups[:0]
		return e.radix.Groups, nil
	}
	keys, ok := view.Int64Slice(keyCol)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	vals, ok := view.Int64Slice(valCol)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	keyNulls := view.NullBitmap(keyCol)
	valNulls := view.NullBitmap(valCol)
	if len(keyNulls) > 0 || len(valNulls) > 0 {
		n := view.Len()
		e.keysBuf = growI64(e.keysBuf, n)
		e.valsBuf = growI64(e.valsBuf, n)
		out := 0
		for i := range n {
			if isRowNull(keyNulls, i) || isRowNull(valNulls, i) {
				continue
			}
			e.keysBuf[out] = keys[i]
			e.valsBuf[out] = vals[i]
			out++
		}
		keys, vals = e.keysBuf[:out], e.valsBuf[:out]
	}
	return pipe.FastRadixGroupSumInto(keys, vals, &e.radix), nil
}

// ApproxCountDistinct estimates COUNT(DISTINCT col) over tbl using query.HLL16K.
// For integer columns it hashes int64 values directly; for dictionary-encoded
// text columns it tracks seen dictionary codes and hashes each distinct string
// once. Rows flagged NULL in nulls are skipped. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) ApproxCountDistinct(tbl *tempTable, col int, nulls []uint64) (uint64, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return 0, ErrMemoryFastUnsupported
	}
	m := &tbl.rows
	d := m.columns
	if col < 0 || col >= len(d.fields) {
		return 0, ErrMemoryFastUnsupported
	}
	e.hll.Reset()
	if m.count == 0 {
		return 0, nil
	}
	f := &d.fields[col]
	if f.text != nil {
		codes, ok := m.decodeInt64ColumnInto(col, e.valsBuf)
		if !ok {
			return 0, ErrMemoryFastUnsupported
		}
		e.valsBuf = codes
		var seen [256]bool
		dict := f.text.values
		hasNull := len(nulls) > 0
		for i, c := range codes {
			if hasNull && isRowNull(nulls, i) {
				continue
			}
			ci := uint8(c)
			if seen[ci] {
				continue
			}
			seen[ci] = true
			if int(ci) < len(dict) {
				e.hll.AddBytes(dict[ci].Payload())
			}
		}
		return e.hll.Estimate(), nil
	}
	vals, ok := m.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return 0, ErrMemoryFastUnsupported
	}
	e.valsBuf = vals
	return e.approxCountDistinctInt64(vals, nulls), nil
}

// ApproxCountDistinctView estimates COUNT(DISTINCT col) directly over a
// colview.TableView (ColInt64 or ColDictText) with 0 B/op warm.
func (e *MemoryFastExecutor) ApproxCountDistinctView(view colview.TableView, col int) (uint64, error) {
	kind := view.Kind(col)
	if kind == colview.ColInvalid {
		return 0, ErrMemoryFastUnsupported
	}
	e.hll.Reset()
	n := view.Len()
	if n == 0 {
		return 0, nil
	}
	nulls := view.NullBitmap(col)
	switch kind {
	case colview.ColInt64:
		vals, ok := view.Int64Slice(col)
		if !ok {
			return 0, ErrMemoryFastUnsupported
		}
		return e.approxCountDistinctInt64(vals, nulls), nil
	case colview.ColDictText:
		for i := range n {
			if b, ok := view.DictBytes(col, i); ok {
				e.hll.AddBytes(b)
			}
		}
		return e.hll.Estimate(), nil
	default:
		return 0, ErrMemoryFastUnsupported
	}
}

func (e *MemoryFastExecutor) approxCountDistinctInt64(vals []int64, nulls []uint64) uint64 {
	if len(nulls) == 0 {
		for _, v := range vals {
			e.hll.AddUint64(uint64(v))
		}
	} else {
		for i, v := range vals {
			if !isRowNull(nulls, i) {
				e.hll.AddUint64(uint64(v))
			}
		}
	}
	return e.hll.Estimate()
}

// PercentileCont estimates PERCENTILE_CONT(q) over integer column col of tbl
// using query.DDSketch (relative error <= 1%). Rows flagged NULL in nulls are
// skipped. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) PercentileCont(tbl *tempTable, col int, nulls []uint64, q float64) (float64, bool, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return 0, false, ErrMemoryFastUnsupported
	}
	if q < 0 || q > 1 || math.IsNaN(q) {
		return 0, false, errors.New("vibedb: quantile must be in [0, 1]")
	}
	m := &tbl.rows
	d := m.columns
	if col < 0 || col >= len(d.fields) || d.fields[col].text != nil {
		return 0, false, ErrMemoryFastUnsupported
	}
	e.dd.Reset()
	if m.count == 0 {
		return 0, false, nil
	}
	vals, ok := m.decodeInt64ColumnInto(col, e.valsBuf)
	if !ok {
		return 0, false, ErrMemoryFastUnsupported
	}
	e.valsBuf = vals
	v, ok := e.percentileContInt64(vals, nulls, q)
	return v, ok, nil
}

// PercentileContView estimates PERCENTILE_CONT(q) directly over a ColInt64
// column in a colview.TableView with 0 B/op warm.
func (e *MemoryFastExecutor) PercentileContView(view colview.TableView, col int, q float64) (float64, bool, error) {
	if q < 0 || q > 1 || math.IsNaN(q) {
		return 0, false, errors.New("vibedb: quantile must be in [0, 1]")
	}
	vals, ok := view.Int64Slice(col)
	if !ok {
		return 0, false, ErrMemoryFastUnsupported
	}
	e.dd.Reset()
	if len(vals) == 0 {
		return 0, false, nil
	}
	v, ok := e.percentileContInt64(vals, view.NullBitmap(col), q)
	return v, ok, nil
}

func (e *MemoryFastExecutor) percentileContInt64(vals []int64, nulls []uint64, q float64) (float64, bool) {
	if len(nulls) == 0 {
		for _, v := range vals {
			e.dd.Add(float64(v))
		}
	} else {
		for i, v := range vals {
			if !isRowNull(nulls, i) {
				e.dd.Add(float64(v))
			}
		}
	}
	return e.dd.Quantile(q)
}

// ASOFJoinInto runs an O(N + M) two-pointer ASOF LEFT JOIN directly over two
// sorted in-memory columnar tables via query.ASOFJoinInto. Passing -1 for
// leftPartCol/rightPartCol performs a single-partition join. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) ASOFJoinInto(
	left *tempTable, leftPartCol, leftTSCol int,
	right *tempTable, rightPartCol, rightTSCol int,
	dir query.ASOFDirection, tolerance int64,
) ([]int32, error) {
	if left == nil || right == nil || left.rows.columns == nil || right.rows.columns == nil {
		return nil, ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = left.rows.decodeInt64ColumnInto(leftTSCol, e.valsBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	e.rTSBuf, ok = right.rows.decodeInt64ColumnInto(rightTSCol, e.rTSBuf)
	if !ok {
		return nil, ErrMemoryFastUnsupported
	}
	var lPart, rPart []uint64
	if leftPartCol >= 0 && rightPartCol >= 0 {
		e.keysBuf, ok = left.rows.decodeInt64ColumnInto(leftPartCol, e.keysBuf)
		if !ok {
			return nil, ErrMemoryFastUnsupported
		}
		e.partBuf = growU64(e.partBuf, len(e.keysBuf))
		for i, v := range e.keysBuf {
			e.partBuf[i] = uint64(v)
		}
		lPart = e.partBuf

		e.keysBuf, ok = right.rows.decodeInt64ColumnInto(rightPartCol, e.keysBuf)
		if !ok {
			return nil, ErrMemoryFastUnsupported
		}
		e.rPartBuf = growU64(e.rPartBuf, len(e.keysBuf))
		for i, v := range e.keysBuf {
			e.rPartBuf[i] = uint64(v)
		}
		rPart = e.rPartBuf
	}
	e.asofOut = query.ASOFJoinInto(lPart, e.valsBuf, rPart, e.rTSBuf, dir, tolerance, e.asofOut)
	return e.asofOut, nil
}

// SlidingMinMaxInto computes exact trailing sliding-window MIN and MAX over
// [max(0, i-width+1), i] on column valCol of tbl using query.SlidingMinMaxInto
// (O(1) amortized Lemire monotonic deque). Allocates 0 B/op warm.
func (e *MemoryFastExecutor) SlidingMinMaxInto(tbl *tempTable, valCol, width int) ([]int64, []int64, error) {
	if tbl == nil || tbl.rows.columns == nil {
		return nil, nil, ErrMemoryFastUnsupported
	}
	var ok bool
	e.valsBuf, ok = tbl.rows.decodeInt64ColumnInto(valCol, e.valsBuf)
	if !ok {
		return nil, nil, ErrMemoryFastUnsupported
	}
	n := len(e.valsBuf)
	e.minOut = growI64(e.minOut, n)
	e.maxOut = growI64(e.maxOut, n)
	e.minOut, e.maxOut = query.SlidingMinMaxInto(e.valsBuf, width, e.minOut, e.maxOut, &e.winScratch)
	return e.minOut, e.maxOut, nil
}

// SlidingMinMaxViewInto computes exact trailing sliding-window MIN and MAX
// directly over a ColInt64 column in a colview.TableView (0 B/op warm).
func (e *MemoryFastExecutor) SlidingMinMaxViewInto(view colview.TableView, valCol, width int) ([]int64, []int64, error) {
	vals, ok := view.Int64Slice(valCol)
	if !ok {
		return nil, nil, ErrMemoryFastUnsupported
	}
	n := len(vals)
	e.minOut = growI64(e.minOut, n)
	e.maxOut = growI64(e.maxOut, n)
	e.minOut, e.maxOut = query.SlidingMinMaxInto(vals, width, e.minOut, e.maxOut, &e.winScratch)
	return e.minOut, e.maxOut, nil
}
