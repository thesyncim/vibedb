package query

import (
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// columnBatchScratch holds the lazily-allocated SIMD execution buffers for a
// Workspace. Keeping it behind a single pointer avoids growing joinBinding and
// non-columnbatch Workspaces while retaining 0 allocs/op on warm reuse.
type columnBatchScratch struct {
	denseCols []denseIntColumn
	sel       []uint16
}

func (ctx *execCtx) ensureCB() *columnBatchScratch {
	if ctx.cb == nil {
		ctx.cb = &columnBatchScratch{}
	}
	return ctx.cb
}

func (ctx *execCtx) denseColsSlice() []denseIntColumn {
	if ctx.cb == nil {
		return nil
	}
	return ctx.cb.denseCols
}

func (ctx *execCtx) invalidateDenseCol(c int) {
	if ctx.cb != nil && c < len(ctx.cb.denseCols) {
		ctx.cb.denseCols[c].valid = false
	}
}

// denseIntColumn holds a GC-invisible flat int64 column representation
// (zero Go pointers per row) suitable for zero-copy chunked views into
// internal/columnbatch SIMD kernels.
type denseIntColumn struct {
	i64      []int64
	nulls    []uint64
	rows     int
	hasNulls bool
	valid    bool
}

func (d *denseIntColumn) reset() {
	d.i64 = d.i64[:0]
	d.nulls = d.nulls[:0]
	d.rows = 0
	d.hasNulls = false
	d.valid = false
}

func (d *denseIntColumn) viewChunk(cb *columnbatch.Column, lo, hi int) {
	if d.hasNulls {
		cb.ViewInt64(d.i64[lo:hi], d.nulls[lo>>6:columnbatch.NullWords(hi)], true)
		return
	}
	cb.ViewInt64(d.i64[lo:hi], nil, false)
}

func (d *denseIntColumn) isNull(row int) bool {
	if !d.hasNulls {
		return false
	}
	return (d.nulls[row>>6]>>(uint(row)&63))&1 != 0
}

func (d *denseIntColumn) materializeScalars(dst []scalar) []scalar {
	vals := resize(dst, d.rows)
	if !d.hasNulls {
		for i, v := range d.i64[:d.rows] {
			vals[i] = scalar{kind: kindNumber, isInt: true, ival: v}
		}
		return vals
	}
	for i, v := range d.i64[:d.rows] {
		if (d.nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			vals[i] = scalar{}
		} else {
			vals[i] = scalar{kind: kindNumber, isInt: true, ival: v}
		}
	}
	return vals
}

// compactOnto gathers the surviving ascending row indices in selected in-place.
func (d *denseIntColumn) compactOnto(selected []int) {
	n := len(selected)
	if !d.hasNulls {
		for i, row := range selected {
			d.i64[i] = d.i64[row]
		}
		d.i64 = d.i64[:n]
		d.rows = n
		return
	}
	anyNull := false
	for i, row := range selected {
		d.i64[i] = d.i64[row]
		bit := (d.nulls[row>>6] >> (uint(row) & 63)) & 1
		if bit != 0 {
			d.nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			anyNull = true
		} else {
			d.nulls[i>>6] &^= uint64(1) << (uint(i) & 63)
		}
	}
	nw := columnbatch.NullWords(n)
	if nw > 0 && (n&63) != 0 {
		d.nulls[nw-1] &= (uint64(1) << uint(n&63)) - 1
	}
	d.i64 = d.i64[:n]
	d.nulls = d.nulls[:nw]
	d.rows = n
	d.hasNulls = anyNull
}

// evalDense evaluates p at a single row index using denseCols when
// p.canColumnBatchFilter(denseCols, 0) is true.
func (p *compiledPredicate) evalDense(denseCols []denseIntColumn, row int) bool {
	switch p.kind {
	case predCmp:
		d := &denseCols[p.col]
		if d.isNull(row) {
			return false
		}
		v := d.i64[row]
		t := p.lit.ival
		switch p.op {
		case Eq:
			return v == t
		case Ne:
			return v != t
		case Lt:
			return v < t
		case Le:
			return v <= t
		case Gt:
			return v > t
		case Ge:
			return v >= t
		default:
			return false
		}
	case predIsNull:
		return denseCols[p.col].isNull(row)
	case predNot:
		return !denseCols[p.kids[0].col].isNull(row)
	case predAnd:
		for i := range p.kids {
			if !p.kids[i].evalDense(denseCols, row) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (nc *numColumn) reset() {
	clear(nc.vals)
	nc.vals = nc.vals[:0]
	nc.i64 = nc.i64[:0]
	nc.nulls = nc.nulls[:0]
	nc.rows = 0
	nc.hasNulls = false
	nc.denseInt = false
}

func (nc *numColumn) scalarAt(row int) scalar {
	if !nc.denseInt {
		return nc.vals[row]
	}
	if nc.hasNulls && (nc.nulls[row>>6]>>(uint(row)&63))&1 != 0 {
		return scalar{}
	}
	return scalar{kind: kindNumber, isInt: true, ival: nc.i64[row]}
}

func (nc *numColumn) materializeScalars() {
	if !nc.denseInt {
		return
	}
	vals := resize(nc.vals, nc.rows)
	if !nc.hasNulls {
		for i, v := range nc.i64[:nc.rows] {
			vals[i] = scalar{kind: kindNumber, isInt: true, ival: v}
		}
	} else {
		for i, v := range nc.i64[:nc.rows] {
			if (nc.nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				vals[i] = scalar{}
			} else {
				vals[i] = scalar{kind: kindNumber, isInt: true, ival: v}
			}
		}
	}
	nc.vals = vals
	nc.denseInt = false
}

func (nc *numColumn) viewChunk(cb *columnbatch.Column, lo, hi int) {
	if nc.hasNulls {
		cb.ViewInt64(nc.i64[lo:hi], nc.nulls[lo>>6:columnbatch.NullWords(hi)], true)
		return
	}
	cb.ViewInt64(nc.i64[lo:hi], nil, false)
}

// numericRawsDense extracts numeric values from raws into a GC-invisible flat
// int64 + null-bitset layout when every numeric cell in the span is a plain
// int64 (excluding "-0" so exact source spelling is preserved for MIN/MAX).
// If any cell is a non-int64 number (decimal, exponent, bigint, or "-0"), it
// falls back seamlessly to the exact scalar slice representation.
func numericRawsDense(dst numColumn, raws []vibejson.RawValue) numColumn {
	n := len(raws)
	if n == 0 {
		dst.vals = dst.vals[:0]
		dst.i64 = dst.i64[:0]
		dst.nulls = dst.nulls[:0]
		dst.rows = 0
		dst.hasNulls = false
		dst.denseInt = true
		return dst
	}
	i64 := resize(dst.i64, n)
	nulls := dst.nulls
	hasNulls := false

	for i, r := range raws {
		if r.Kind() == document.Number {
			if integer, ok := r.Int64(); ok && !(integer == 0 && len(r.Bytes()) > 1) {
				i64[i] = integer
				continue
			}
			// Non-int64 numeric token encountered: fall back to exact scalar slice.
			return numericRawsFallback(dst, raws, i64, nulls, hasNulls, i)
		}
		if !hasNulls {
			nw := columnbatch.NullWords(n)
			nulls = resize(nulls, nw)
			clear(nulls)
			hasNulls = true
		}
		nulls[i>>6] |= uint64(1) << (uint(i) & 63)
		i64[i] = 0
	}

	dst.vals = dst.vals[:0]
	dst.i64 = i64
	dst.nulls = nulls
	dst.rows = n
	dst.hasNulls = hasNulls
	dst.denseInt = true
	return dst
}

func numericRawsDenseCancelable(dst numColumn, raws []vibejson.RawValue, cancel *CancelFlag) (numColumn, error) {
	if cancel == nil {
		return numericRawsDense(dst, raws), nil
	}
	n := len(raws)
	if n == 0 {
		dst.vals = dst.vals[:0]
		dst.i64 = dst.i64[:0]
		dst.nulls = dst.nulls[:0]
		dst.rows = 0
		dst.hasNulls = false
		dst.denseInt = true
		return dst, cancellationError(cancel)
	}
	i64 := resize(dst.i64, n)
	nulls := dst.nulls
	hasNulls := false

	for i, r := range raws {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			dst.vals = dst.vals[:0]
			dst.i64 = i64[:0]
			dst.nulls = nulls[:0]
			dst.rows = 0
			dst.hasNulls = false
			dst.denseInt = false
			return dst, err
		}
		if r.Kind() == document.Number {
			if integer, ok := r.Int64(); ok && !(integer == 0 && len(r.Bytes()) > 1) {
				i64[i] = integer
				continue
			}
			return numericRawsFallbackCancelable(dst, raws, i64, nulls, hasNulls, i, cancel)
		}
		if !hasNulls {
			nw := columnbatch.NullWords(n)
			nulls = resize(nulls, nw)
			clear(nulls)
			hasNulls = true
		}
		nulls[i>>6] |= uint64(1) << (uint(i) & 63)
		i64[i] = 0
	}
	if err := cancellationError(cancel); err != nil {
		dst.vals = dst.vals[:0]
		dst.i64 = i64[:0]
		dst.nulls = nulls[:0]
		dst.rows = 0
		dst.hasNulls = false
		dst.denseInt = false
		return dst, err
	}
	dst.vals = dst.vals[:0]
	dst.i64 = i64
	dst.nulls = nulls
	dst.rows = n
	dst.hasNulls = hasNulls
	dst.denseInt = true
	return dst, nil
}

func numericRawsFallback(
	dst numColumn,
	raws []vibejson.RawValue,
	i64 []int64,
	nulls []uint64,
	hasNulls bool,
	split int,
) numColumn {
	n := len(raws)
	vals := resize(dst.vals, n)
	for j := 0; j < split; j++ {
		if hasNulls && (nulls[j>>6]>>(uint(j)&63))&1 != 0 {
			vals[j] = scalar{}
		} else {
			raw := raws[j].Bytes()
			vals[j] = scalar{kind: kindNumber, num: raw, raw: raw, isInt: true, ival: i64[j]}
		}
	}
	for j := split; j < n; j++ {
		r := raws[j]
		if r.Kind() == document.Number {
			raw := r.Bytes()
			value := scalar{kind: kindNumber, num: raw, raw: raw}
			if integer, ok := r.Int64(); ok {
				value.isInt, value.ival = true, integer
			}
			vals[j] = value
		} else {
			vals[j] = scalar{}
		}
	}
	dst.vals = vals
	dst.i64 = i64[:0]
	dst.nulls = nulls[:0]
	dst.rows = n
	dst.hasNulls = false
	dst.denseInt = false
	return dst
}

func numericRawsFallbackCancelable(
	dst numColumn,
	raws []vibejson.RawValue,
	i64 []int64,
	nulls []uint64,
	hasNulls bool,
	split int,
	cancel *CancelFlag,
) (numColumn, error) {
	n := len(raws)
	vals := resize(dst.vals, n)
	for j := 0; j < split; j++ {
		if hasNulls && (nulls[j>>6]>>(uint(j)&63))&1 != 0 {
			vals[j] = scalar{}
		} else {
			raw := raws[j].Bytes()
			vals[j] = scalar{kind: kindNumber, num: raw, raw: raw, isInt: true, ival: i64[j]}
		}
	}
	for j := split; j < n; j++ {
		if err := cancellationCheckpoint(cancel, j); err != nil {
			clear(vals)
			dst.vals = vals[:0]
			dst.i64 = i64[:0]
			dst.nulls = nulls[:0]
			dst.rows = 0
			dst.hasNulls = false
			dst.denseInt = false
			return dst, err
		}
		r := raws[j]
		if r.Kind() == document.Number {
			raw := r.Bytes()
			value := scalar{kind: kindNumber, num: raw, raw: raw}
			if integer, ok := r.Int64(); ok {
				value.isInt, value.ival = true, integer
			}
			vals[j] = value
		} else {
			vals[j] = scalar{}
		}
	}
	if err := cancellationError(cancel); err != nil {
		clear(vals)
		dst.vals = vals[:0]
		dst.i64 = i64[:0]
		dst.nulls = nulls[:0]
		dst.rows = 0
		dst.hasNulls = false
		dst.denseInt = false
		return dst, err
	}
	dst.vals = vals
	dst.i64 = i64[:0]
	dst.nulls = nulls[:0]
	dst.rows = n
	dst.hasNulls = false
	dst.denseInt = false
	return dst, nil
}

// --- Vectorized dense int64 filter classification & SIMD evaluation ---------

func columnBatchCompareOp(op Op) (columnbatch.CompareOp, bool) {
	switch op {
	case Eq:
		return columnbatch.OpEQ, true
	case Ne:
		return columnbatch.OpNE, true
	case Lt:
		return columnbatch.OpLT, true
	case Le:
		return columnbatch.OpLE, true
	case Gt:
		return columnbatch.OpGT, true
	case Ge:
		return columnbatch.OpGE, true
	default:
		return 0, false
	}
}

// isColumnBatchShape reports whether p's boolean structure is supported by the
// columnbatch SIMD selection-vector filter (int64 comparisons, IS NULL,
// IS NOT NULL, and conjunctions thereof).
func (p *compiledPredicate) isColumnBatchShape() bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predCmp:
		if p.lit.kind != kindNumber || !p.lit.isInt {
			return false
		}
		_, ok := columnBatchCompareOp(p.op)
		return ok
	case predIsNull:
		return true
	case predNot:
		return len(p.kids) == 1 && p.kids[0].kind == predIsNull
	case predAnd:
		for i := range p.kids {
			if !p.kids[i].isColumnBatchShape() {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (p *compiledPredicate) referencesCol(col int) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predCmp, predIsNull:
		return p.col == col
	case predNot:
		return len(p.kids) == 1 && p.kids[0].referencesCol(col)
	case predAnd:
		for i := range p.kids {
			if p.kids[i].referencesCol(col) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (p *compiledPredicate) canColumnBatchFilter(denseCols []denseIntColumn, lo int) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predCmp:
		if p.lit.kind != kindNumber || !p.lit.isInt {
			return false
		}
		if _, ok := columnBatchCompareOp(p.op); !ok {
			return false
		}
		if p.col < 0 || p.col >= len(denseCols) || !denseCols[p.col].valid {
			return false
		}
		return !denseCols[p.col].hasNulls || (lo&63) == 0
	case predIsNull:
		if p.col < 0 || p.col >= len(denseCols) || !denseCols[p.col].valid {
			return false
		}
		return !denseCols[p.col].hasNulls || (lo&63) == 0
	case predNot:
		if len(p.kids) != 1 || p.kids[0].kind != predIsNull {
			return false
		}
		col := p.kids[0].col
		if col < 0 || col >= len(denseCols) || !denseCols[col].valid {
			return false
		}
		return !denseCols[col].hasNulls || (lo&63) == 0
	case predAnd:
		for i := range p.kids {
			if !p.kids[i].canColumnBatchFilter(denseCols, lo) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// columnBatchValueColMode reports whether value column c should be populated
// into ctx.denseCols[c] during classifyColumns, and whether writing the
// 88-byte/row scalar slice ctx.values[c] can be skipped when every cell is a
// plain int64 or NULL.
func (p *plan) columnBatchValueColMode(c int) (populateDense, skipScalar bool) {
	if p == nil || p.requiresSQLDomainScan() || len(p.joins) != 0 || len(p.marks) != 0 {
		return false, false
	}
	inFilter := p.where != nil && p.where.isColumnBatchShape() && p.where.referencesCol(c)
	inCount := false
	if p.singleRow {
		for _, col := range p.columns {
			if col.agg == aggCount && col.value == c {
				inCount = true
				break
			}
		}
	}
	if !inFilter && !inCount {
		return false, false
	}
	// Check whether any downstream consumer still reads ctx.values[c].
	for _, gc := range p.groupCols {
		if gc == c {
			return true, false
		}
	}
	for _, o := range p.order {
		if o.value == c {
			return true, false
		}
	}
	for _, col := range p.columns {
		if col.value == c {
			if col.agg == aggNone {
				return true, false
			}
			if col.agg == aggCount && !p.singleRow {
				return true, false
			}
		}
	}
	return true, true
}

// classifyDenseIntColumn attempts to classify raws into a GC-invisible flat
// int64 + null bitset. It succeeds only when every row is either a plain int64
// or NULL/absent, guaranteeing exact SQL and cross-type comparison semantics.
func classifyDenseIntColumn(
	dst denseIntColumn,
	raws []vibejson.RawValue,
	cancel *CancelFlag,
) (denseIntColumn, bool, error) {
	n := len(raws)
	if n == 0 {
		dst.i64 = dst.i64[:0]
		dst.nulls = dst.nulls[:0]
		dst.rows = 0
		dst.hasNulls = false
		dst.valid = true
		return dst, true, cancellationError(cancel)
	}
	i64 := resize(dst.i64, n)
	nulls := dst.nulls
	hasNulls := false

	if cancel == nil {
		for i, r := range raws {
			b := r.Bytes()
			if len(b) == 0 || r.Kind() == document.Null {
				if !hasNulls {
					nw := columnbatch.NullWords(n)
					nulls = resize(nulls, nw)
					clear(nulls)
					hasNulls = true
				}
				nulls[i>>6] |= uint64(1) << (uint(i) & 63)
				i64[i] = 0
				continue
			}
			if r.Kind() == document.Number {
				if integer, ok := r.Int64(); ok {
					i64[i] = integer
					continue
				}
			}
			dst.i64 = i64[:0]
			dst.nulls = nulls[:0]
			dst.rows = 0
			dst.hasNulls = false
			dst.valid = false
			return dst, false, nil
		}
	} else {
		for i, r := range raws {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				dst.i64 = i64[:0]
				dst.nulls = nulls[:0]
				dst.rows = 0
				dst.hasNulls = false
				dst.valid = false
				return dst, false, err
			}
			b := r.Bytes()
			if len(b) == 0 || r.Kind() == document.Null {
				if !hasNulls {
					nw := columnbatch.NullWords(n)
					nulls = resize(nulls, nw)
					clear(nulls)
					hasNulls = true
				}
				nulls[i>>6] |= uint64(1) << (uint(i) & 63)
				i64[i] = 0
				continue
			}
			if r.Kind() == document.Number {
				if integer, ok := r.Int64(); ok {
					i64[i] = integer
					continue
				}
			}
			dst.i64 = i64[:0]
			dst.nulls = nulls[:0]
			dst.rows = 0
			dst.hasNulls = false
			dst.valid = false
			return dst, false, nil
		}
		if err := cancellationError(cancel); err != nil {
			dst.i64 = i64[:0]
			dst.nulls = nulls[:0]
			dst.rows = 0
			dst.hasNulls = false
			dst.valid = false
			return dst, false, err
		}
	}

	dst.i64 = i64
	dst.nulls = nulls
	dst.rows = n
	dst.hasNulls = hasNulls
	dst.valid = true
	return dst, true, nil
}

// evalColumnBatchChunk evaluates p over [lo, hi) (with hi-lo <= MaxBatchRows)
// using columnbatch SIMD selection-vector kernels.
func (p *compiledPredicate) evalColumnBatchChunk(
	denseCols []denseIntColumn,
	lo, hi int,
	selIn, selOut []uint16,
) []uint16 {
	switch p.kind {
	case predCmp:
		op, _ := columnBatchCompareOp(p.op)
		var cbCol columnbatch.Column
		denseCols[p.col].viewChunk(&cbCol, lo, hi)
		return columnbatch.FilterInt64(op, &cbCol, p.lit.ival, selIn, selOut)
	case predIsNull:
		var cbCol columnbatch.Column
		denseCols[p.col].viewChunk(&cbCol, lo, hi)
		return columnbatch.FilterIsNull(&cbCol, selIn, selOut)
	case predNot:
		var cbCol columnbatch.Column
		denseCols[p.kids[0].col].viewChunk(&cbCol, lo, hi)
		return columnbatch.FilterNotNull(&cbCol, selIn, selOut)
	case predAnd:
		if len(p.kids) == 0 {
			if selIn != nil {
				selOut = append(selOut[:0], selIn...)
				return selOut
			}
			n := hi - lo
			if cap(selOut) < n {
				selOut = make([]uint16, n)
			} else {
				selOut = selOut[:n]
			}
			for i := 0; i < n; i++ {
				selOut[i] = uint16(i)
			}
			return selOut
		}
		sel := p.kids[0].evalColumnBatchChunk(denseCols, lo, hi, selIn, selOut)
		for i := 1; i < len(p.kids); i++ {
			if len(sel) == 0 {
				return sel
			}
			sel = p.kids[i].evalColumnBatchChunk(denseCols, lo, hi, sel, sel)
		}
		return sel
	default:
		return selOut[:0]
	}
}

// selectSpanColumnBatch evaluates p over [lo, hi) using internal/columnbatch
// SIMD kernels in L1-resident MaxBatchRows (4096) chunks, appending matching
// global row indices into dst with zero allocations on a warm Workspace.
func (p *compiledPredicate) selectSpanColumnBatch(
	dst []int,
	ctx *execCtx,
	lo, hi int,
) ([]int, bool) {
	denseCols := ctx.denseColsSlice()
	if !p.canColumnBatchFilter(denseCols, lo) {
		return dst, false
	}
	cb := ctx.ensureCB()
	if cap(cb.sel) < columnbatch.MaxBatchRows {
		cb.sel = make([]uint16, 0, columnbatch.MaxBatchRows)
	}
	for chunkLo := lo; chunkLo < hi; chunkLo += columnbatch.MaxBatchRows {
		chunkHi := min(chunkLo+columnbatch.MaxBatchRows, hi)
		sel := p.evalColumnBatchChunk(denseCols, chunkLo, chunkHi, nil, cb.sel[:0])
		cb.sel = sel
		if len(sel) == 0 {
			continue
		}
		base := len(dst)
		need := base + len(sel)
		if cap(dst) < need {
			grown := make([]int, need)
			copy(grown, dst)
			dst = grown
		} else {
			dst = dst[:need]
		}
		out := dst[base:need:need]
		for i, r := range sel {
			out[i] = chunkLo + int(r)
		}
	}
	return dst, true
}

// countSpanColumnBatch counts rows in [lo, hi) matching p using internal/columnbatch
// SIMD kernels without building an intermediate []int selection vector.
func (p *compiledPredicate) countSpanColumnBatch(
	ctx *execCtx,
	lo, hi int,
	cancel *CancelFlag,
) (int, bool, error) {
	denseCols := ctx.denseColsSlice()
	if !p.canColumnBatchFilter(denseCols, lo) {
		return 0, false, nil
	}
	cb := ctx.ensureCB()
	if cap(cb.sel) < columnbatch.MaxBatchRows {
		cb.sel = make([]uint16, 0, columnbatch.MaxBatchRows)
	}
	total := 0
	for chunkLo := lo; chunkLo < hi; chunkLo += columnbatch.MaxBatchRows {
		if err := cancellationError(cancel); err != nil {
			return 0, true, err
		}
		chunkHi := min(chunkLo+columnbatch.MaxBatchRows, hi)
		sel := p.evalColumnBatchChunk(denseCols, chunkLo, chunkHi, nil, cb.sel[:0])
		cb.sel = sel
		total += len(sel)
	}
	if err := cancellationError(cancel); err != nil {
		return 0, true, err
	}
	return total, true, nil
}

// canParallelColumnBatchFilter reports whether a parallel filter phase can
// classify every filter column into per-worker GC-invisible denseIntColumns
// and evaluate WHERE with SIMD columnbatch kernels without materializing the
// shared 88-byte/row scalar columns.
func (p *plan) canParallelColumnBatchFilter() bool {
	if p == nil || p.where == nil || !p.where.isColumnBatchShape() {
		return false
	}
	if p.requiresSQLDomainScan() || len(p.joins) != 0 || len(p.marks) != 0 || len(p.filterCols) == 0 {
		return false
	}
	for _, c := range p.filterCols {
		populate, skipScalar := p.columnBatchValueColMode(c)
		if !populate || !skipScalar {
			return false
		}
		for _, col := range p.columns {
			if col.value == c {
				return false
			}
		}
	}
	return true
}

func (p *plan) isFilteredCountStar() bool {
	if p == nil || !p.singleRow || p.grouped || p.where == nil ||
		p.requiresSQLDomainScan() || len(p.joins) != 0 || len(p.marks) != 0 ||
		len(p.lateCols) != 0 || len(p.numPaths) != 0 || len(p.columns) == 0 {
		return false
	}
	for _, col := range p.columns {
		if col.agg != aggCount || col.value >= 0 {
			return false
		}
	}
	return true
}

func (p *plan) emitCountStarResult(dst *Result, count int) error {
	if p.hasLimit && p.limit == 0 {
		return prepareResult(dst, p, 0)
	}
	if err := prepareResult(dst, p, 1); err != nil {
		return err
	}
	cell := Cell{kind: TypeNumber, flag: cellInteger, word: uint64(count)}
	for c := range p.columns {
		if err := dst.admitResultCell(cell); err != nil {
			return err
		}
		dst.Columns[c].Cells[0] = cell
	}
	return nil
}

// --- Vectorized SIMD single-row aggregation ---------------------------------

// selectionShape reports whether selected is strictly ascending within
// [0, rows) and whether it covers every row [0, rows) densely.
func selectionShape(selected []int, rows int) (dense, strictlyAscending bool) {
	if len(selected) == 0 {
		return rows == 0, true
	}
	prev := selected[0]
	if prev < 0 || prev >= rows {
		return false, false
	}
	for i := 1; i < len(selected); i++ {
		cur := selected[i]
		if cur <= prev || cur >= rows {
			return false, false
		}
		prev = cur
	}
	return len(selected) == rows, true
}

// accumulateColumnBatch reduces all single-row aggregates in p over selected
// using internal/columnbatch SIMD kernels (SumInt64, MinMaxInt64, CountNonNull)
// for dense int64 columns, with exact overflow fallback to arbitrary-precision
// decimalSum and scalar fallback for non-int64 / mixed columns.
func (p *plan) accumulateColumnBatch(
	accs []aggAcc,
	ctx *execCtx,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	w *Workspace,
) error {
	rowCount := len(selected)
	strictlyAscending := true
	if dense {
		rowCount = ctx.rows
	} else {
		var isDense bool
		isDense, strictlyAscending = selectionShape(selected, ctx.rows)
		if isDense {
			dense = true
			rowCount = ctx.rows
		}
	}
	if rowCount == 0 {
		return nil
	}
	cancel := w.cancel
	var cbSel *[]uint16
	if !dense && strictlyAscending {
		cb := ctx.ensureCB()
		if cap(cb.sel) < columnbatch.MaxBatchRows {
			cb.sel = make([]uint16, 0, columnbatch.MaxBatchRows)
		}
		cbSel = &cb.sel
	}
	denseCols := ctx.denseColsSlice()

	for c, col := range p.columns {
		switch col.agg {
		case aggCount:
			if col.value < 0 {
				accs[c].count += rowCount
				continue
			}
			hasDense := col.value < len(denseCols) && denseCols[col.value].valid
			if hasDense && (dense || strictlyAscending) {
				count, ok, err := countNonNullColumnBatch(&denseCols[col.value], selected, dense, cbSel, cancel)
				if err != nil {
					return err
				}
				if ok {
					accs[c].count += count
					continue
				}
			}
			if hasDense {
				d := &denseCols[col.value]
				if dense {
					for row := 0; row < rowCount; row++ {
						if err := cancellationCheckpoint(cancel, row); err != nil {
							return err
						}
						if !d.isNull(row) {
							accs[c].count++
						}
					}
				} else {
					for i, row := range selected {
						if err := cancellationCheckpoint(cancel, i); err != nil {
							return err
						}
						if !d.isNull(row) {
							accs[c].count++
						}
					}
				}
				continue
			}
			vals := ctx.values[col.value]
			if dense {
				for row := 0; row < rowCount; row++ {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return err
					}
					if vals[row].kind != kindNull {
						accs[c].count++
					}
				}
			} else {
				for i, row := range selected {
					if err := cancellationCheckpoint(cancel, i); err != nil {
						return err
					}
					if vals[row].kind != kindNull {
						accs[c].count++
					}
				}
			}

		case aggSum, aggAvg:
			nc := &ctx.nums[col.num]
			if col.argType.IsFloat() {
				if err := sumFloatColumn(&accs[c], nc, selected, dense, rowCount, cancel); err != nil {
					return err
				}
				continue
			}
			if nc.denseInt && (dense || strictlyAscending) {
				ok, err := sumInt64ColumnBatch(&accs[c], nc, selected, dense, budget, cbSel, cancel)
				if err != nil {
					return err
				}
				if ok {
					continue
				}
			}
			if dense {
				for row := 0; row < rowCount; row++ {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return err
					}
					value := nc.scalarAt(row)
					if value.kind != kindNumber {
						continue
					}
					if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
						return err
					}
				}
			} else {
				for i, row := range selected {
					if err := cancellationCheckpoint(cancel, i); err != nil {
						return err
					}
					value := nc.scalarAt(row)
					if value.kind != kindNumber {
						continue
					}
					if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
						return err
					}
				}
			}

		case aggMin, aggMax:
			if col.num < 0 {
				if err := foldTextExtremes(&accs[c], col, ctx, selected, dense, rowCount, budget, cancel); err != nil {
					return err
				}
				continue
			}
			nc := &ctx.nums[col.num]
			if nc.denseInt && (dense || strictlyAscending) {
				ok, err := minMaxInt64ColumnBatch(&accs[c], col.agg, nc, selected, dense, budget, cbSel, cancel)
				if err != nil {
					return err
				}
				if ok {
					continue
				}
			}
			if dense {
				for row := 0; row < rowCount; row++ {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return err
					}
					value := nc.scalarAt(row)
					if value.kind != kindNumber {
						continue
					}
					if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
						return err
					}
				}
			} else {
				for i, row := range selected {
					if err := cancellationCheckpoint(cancel, i); err != nil {
						return err
					}
					value := nc.scalarAt(row)
					if value.kind != kindNumber {
						continue
					}
					if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
						return err
					}
				}
			}
		}
	}
	return w.checkCanceled()
}

// foldTextExtremes folds a typed text, date/time or interval MIN or MAX
// over the batch's selected rows.
func foldTextExtremes(
	acc *aggAcc,
	col planColumn,
	ctx *execCtx,
	selected []int,
	dense bool,
	rowCount int,
	budget *aggregateBudget,
	cancel *CancelFlag,
) error {
	if col.value < 0 {
		return nil
	}
	if denseCols := ctx.denseColsSlice(); col.value < len(denseCols) && denseCols[col.value].valid {
		return nil // a dense int64 column holds no strings
	}
	vals := ctx.values[col.value]
	order := ExtremeOrderOf(col.argType)
	fold := func(i, row int) error {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return err
		}
		if vals[row].kind != kindString {
			return nil
		}
		return acc.foldExtreme(col.agg, order, vals[row], 1, budget)
	}
	if dense {
		for row := 0; row < rowCount; row++ {
			if err := fold(row, row); err != nil {
				return err
			}
		}
		return nil
	}
	for i, row := range selected {
		if err := fold(i, row); err != nil {
			return err
		}
	}
	return nil
}

func countNonNullColumnBatch(
	d *denseIntColumn,
	selected []int,
	dense bool,
	cbSel *[]uint16,
	cancel *CancelFlag,
) (int, bool, error) {
	var total int
	var cbCol columnbatch.Column
	if dense {
		for lo := 0; lo < d.rows; lo += columnbatch.MaxBatchRows {
			if err := cancellationError(cancel); err != nil {
				return 0, true, err
			}
			hi := min(lo+columnbatch.MaxBatchRows, d.rows)
			d.viewChunk(&cbCol, lo, hi)
			total += int(columnbatch.CountNonNull(&cbCol, nil))
		}
		return total, true, nil
	}
	pos := 0
	for lo := 0; lo < d.rows && pos < len(selected); lo += columnbatch.MaxBatchRows {
		if err := cancellationError(cancel); err != nil {
			return 0, true, err
		}
		hi := min(lo+columnbatch.MaxBatchRows, d.rows)
		if selected[pos] < lo {
			return 0, false, nil
		}
		if selected[pos] >= hi {
			continue
		}
		chunkSel := (*cbSel)[:0]
		for pos < len(selected) {
			r := selected[pos]
			if r < lo {
				return 0, false, nil
			}
			if r >= hi {
				break
			}
			chunkSel = append(chunkSel, uint16(r-lo))
			pos++
		}
		*cbSel = chunkSel
		d.viewChunk(&cbCol, lo, hi)
		if len(chunkSel) == hi-lo {
			total += int(columnbatch.CountNonNull(&cbCol, nil))
		} else {
			total += int(columnbatch.CountNonNull(&cbCol, chunkSel))
		}
	}
	if pos != len(selected) {
		return 0, false, nil
	}
	return total, true, nil
}

// sumFloatColumn folds a float8 SUM or AVG over a batch in row order, in
// double precision (aggAcc.accumulateFloat).
func sumFloatColumn(acc *aggAcc, nc *numColumn, selected []int, dense bool, rowCount int, cancel *CancelFlag) error {
	if dense {
		for row := 0; row < rowCount; row++ {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return err
			}
			if value := nc.scalarAt(row); value.kind == kindNumber {
				if err := acc.accumulateFloat(value); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for i, row := range selected {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return err
		}
		if value := nc.scalarAt(row); value.kind == kindNumber {
			if err := acc.accumulateFloat(value); err != nil {
				return err
			}
		}
	}
	return nil
}

func sumInt64ColumnBatch(
	acc *aggAcc,
	nc *numColumn,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	cbSel *[]uint16,
	cancel *CancelFlag,
) (bool, error) {
	var cbCol columnbatch.Column
	if dense {
		for lo := 0; lo < nc.rows; lo += columnbatch.MaxBatchRows {
			if err := cancellationError(cancel); err != nil {
				return true, err
			}
			hi := min(lo+columnbatch.MaxBatchRows, nc.rows)
			nc.viewChunk(&cbCol, lo, hi)
			chunkSum, chunkCount, overflow := columnbatch.SumInt64(&cbCol, nil)
			if !overflow {
				if chunkCount > 0 {
					if err := acc.addInt64Chunk(chunkSum, int(chunkCount), budget); err != nil {
						return true, err
					}
				}
				continue
			}
			if err := acc.accumulateInt64ChunkExact(&cbCol, nil, budget); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	pos := 0
	for lo := 0; lo < nc.rows && pos < len(selected); lo += columnbatch.MaxBatchRows {
		if err := cancellationError(cancel); err != nil {
			return true, err
		}
		hi := min(lo+columnbatch.MaxBatchRows, nc.rows)
		if selected[pos] < lo {
			return false, nil
		}
		if selected[pos] >= hi {
			continue
		}
		chunkSel := (*cbSel)[:0]
		for pos < len(selected) {
			r := selected[pos]
			if r < lo {
				return false, nil
			}
			if r >= hi {
				break
			}
			chunkSel = append(chunkSel, uint16(r-lo))
			pos++
		}
		*cbSel = chunkSel
		nc.viewChunk(&cbCol, lo, hi)
		var selArg []uint16
		if len(chunkSel) != hi-lo {
			selArg = chunkSel
		}
		chunkSum, chunkCount, overflow := columnbatch.SumInt64(&cbCol, selArg)
		if !overflow {
			if chunkCount > 0 {
				if err := acc.addInt64Chunk(chunkSum, int(chunkCount), budget); err != nil {
					return true, err
				}
			}
			continue
		}
		if err := acc.accumulateInt64ChunkExact(&cbCol, selArg, budget); err != nil {
			return true, err
		}
	}
	if pos != len(selected) {
		return false, nil
	}
	return true, nil
}

func (a *aggAcc) addInt64Chunk(chunkSum int64, chunkCount int, b *aggregateBudget) error {
	if a.flags&aggFlagOverflow == 0 {
		if err := a.lease.reserve(b, aggregateAccBaseBytes+8*32); err != nil {
			return err
		}
		if a.flags&aggFlagInlineSum == 0 {
			a.flags |= aggFlagInlineSum
			a.smallCoeff = chunkSum
			a.smallScale = 0
			a.numN += chunkCount
			return nil
		}
		if a.smallScale >= 0 {
			if current, ok := multiplyPow10Int64(a.smallCoeff, a.smallScale); ok {
				if sum, sumOK := checkedAddInt64(current, chunkSum); sumOK {
					a.smallCoeff = sum
					a.smallScale = 0
					a.numN += chunkCount
					return nil
				}
			}
		} else if sum, scale, ok := addSmallDecimals(a.smallCoeff, a.smallScale, chunkSum, 0); ok {
			a.smallCoeff = sum
			a.smallScale = scale
			a.numN += chunkCount
			return nil
		}
	}
	var intBuf [24]byte
	val := scalar{
		kind:  kindNumber,
		isInt: true,
		ival:  chunkSum,
		num:   strconv.AppendInt(intBuf[:0], chunkSum, 10),
	}
	n, err := a.number(b)
	if err != nil {
		return err
	}
	if err := n.sum.add(val, &a.lease, b); err != nil {
		return err
	}
	n.n += chunkCount
	return nil
}

func (a *aggAcc) accumulateInt64ChunkExact(
	col *columnbatch.Column,
	sel []uint16,
	b *aggregateBudget,
) error {
	var intBuf [24]byte
	vals := col.I64[:col.Rows]
	hasNulls := col.HasNulls()
	nulls := col.Nulls
	n, err := a.number(b)
	if err != nil {
		return err
	}
	if sel == nil {
		for i, v := range vals {
			if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				continue
			}
			val := scalar{
				kind:  kindNumber,
				isInt: true,
				ival:  v,
				num:   strconv.AppendInt(intBuf[:0], v, 10),
			}
			if err := n.sum.add(val, &a.lease, b); err != nil {
				return err
			}
			n.n++
		}
		return nil
	}
	for _, r := range sel {
		if hasNulls && (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		v := vals[r]
		val := scalar{
			kind:  kindNumber,
			isInt: true,
			ival:  v,
			num:   strconv.AppendInt(intBuf[:0], v, 10),
		}
		if err := n.sum.add(val, &a.lease, b); err != nil {
			return err
		}
		n.n++
	}
	return nil
}

func minMaxInt64ColumnBatch(
	acc *aggAcc,
	kind aggKind,
	nc *numColumn,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	cbSel *[]uint16,
	cancel *CancelFlag,
) (bool, error) {
	var cbCol columnbatch.Column
	var found bool
	var extreme int64
	var totalCount int

	if dense {
		for lo := 0; lo < nc.rows; lo += columnbatch.MaxBatchRows {
			if err := cancellationError(cancel); err != nil {
				return true, err
			}
			hi := min(lo+columnbatch.MaxBatchRows, nc.rows)
			nc.viewChunk(&cbCol, lo, hi)
			cMin, cMax, cCount := columnbatch.MinMaxInt64(&cbCol, nil)
			if cCount == 0 {
				continue
			}
			cand := cMin
			if kind == aggMax {
				cand = cMax
			}
			if !found || (kind == aggMin && cand < extreme) || (kind == aggMax && cand > extreme) {
				extreme = cand
				found = true
			}
			totalCount += int(cCount)
		}
	} else {
		pos := 0
		for lo := 0; lo < nc.rows && pos < len(selected); lo += columnbatch.MaxBatchRows {
			if err := cancellationError(cancel); err != nil {
				return true, err
			}
			hi := min(lo+columnbatch.MaxBatchRows, nc.rows)
			if selected[pos] < lo {
				return false, nil
			}
			if selected[pos] >= hi {
				continue
			}
			chunkSel := (*cbSel)[:0]
			for pos < len(selected) {
				r := selected[pos]
				if r < lo {
					return false, nil
				}
				if r >= hi {
					break
				}
				chunkSel = append(chunkSel, uint16(r-lo))
				pos++
			}
			*cbSel = chunkSel
			nc.viewChunk(&cbCol, lo, hi)
			var selArg []uint16
			if len(chunkSel) != hi-lo {
				selArg = chunkSel
			}
			cMin, cMax, cCount := columnbatch.MinMaxInt64(&cbCol, selArg)
			if cCount == 0 {
				continue
			}
			cand := cMin
			if kind == aggMax {
				cand = cMax
			}
			if !found || (kind == aggMin && cand < extreme) || (kind == aggMax && cand > extreme) {
				extreme = cand
				found = true
			}
			totalCount += int(cCount)
		}
		if pos != len(selected) {
			return false, nil
		}
	}

	if !found {
		return true, nil
	}
	if acc.flags&aggFlagOverflow == 0 {
		if err := acc.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
			return true, err
		}
		if acc.flags&aggFlagInlineExtreme == 0 ||
			(kind == aggMin && extreme < acc.smallCoeff) ||
			(kind == aggMax && extreme > acc.smallCoeff) {
			acc.smallCoeff = extreme
			acc.flags |= aggFlagInlineExtreme
		}
		acc.numN += totalCount
		return true, nil
	}
	n, err := acc.number(budget)
	if err != nil {
		return true, err
	}
	cand := scalar{kind: kindNumber, isInt: true, ival: extreme}
	if n.n == 0 ||
		(kind == aggMin && compareScalar(cand, n.extreme) < 0) ||
		(kind == aggMax && compareScalar(cand, n.extreme) > 0) {
		n.owned = strconv.AppendInt(n.owned[:0], extreme, 10)
		cand.num = n.owned
		cand.raw = n.owned
		n.extreme = cand
	}
	n.n += totalCount
	return true, nil
}
