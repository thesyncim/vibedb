package query

import (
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
	return materializeIntScalars(dst, d.i64[:d.rows], d.nulls, d.hasNulls)
}

func materializeIntScalars(dst []scalar, values []int64, nulls []uint64, hasNulls bool) []scalar {
	vals := resize(dst, len(values))
	if !hasNulls {
		for i, v := range values {
			vals[i] = scalar{kind: kindNumber, isInt: true, ival: v}
		}
		return vals
	}
	for i, v := range values {
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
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
	nc.vals = materializeIntScalars(nc.vals, nc.i64[:nc.rows], nc.nulls, nc.hasNulls)
	nc.denseInt = false
}

func (nc *numColumn) viewChunk(cb *columnbatch.Column, lo, hi int) {
	if nc.hasNulls {
		cb.ViewInt64(nc.i64[lo:hi], nc.nulls[lo>>6:columnbatch.NullWords(hi)], true)
		return
	}
	cb.ViewInt64(nc.i64[lo:hi], nil, false)
}

// rawScanEnd keeps cancellation checks out of the per-value loop. With a
// flag, stop at the next checkpoint even if a scalar fallback starts mid-block.
func rawScanEnd(start, rows int, cancel *CancelFlag) int {
	if cancel == nil {
		return rows
	}
	return min(rows, (start|cancellationCheckMask)+1)
}

// numericRawsCancelable keeps plain integers in a dense column. A decimal,
// exponent, out-of-range integer or negative zero needs the original spelling
// for exact aggregates, including MIN and MAX.
func numericRawsCancelable(dst numColumn, raws []vibejson.RawValue, cancel *CancelFlag) (numColumn, error) {
	n := len(raws)
	dst.vals = dst.vals[:0]
	dst.i64 = resize(dst.i64[:0], n)
	dst.nulls = dst.nulls[:0]
	dst.rows = n
	dst.hasNulls = false
	dst.denseInt = true
	if n == 0 {
		return dst, cancel.err()
	}
	for start := 0; start < n; {
		if err := cancel.err(); err != nil {
			dst.reset()
			return dst, err
		}
		end := rawScanEnd(start, n, cancel)
		for i := start; i < end; i++ {
			r := raws[i]
			if r.Kind() == document.Number {
				if integer, ok := r.Int64(); ok && !(integer == 0 && len(r.Bytes()) > 1) {
					dst.i64[i] = integer
					continue
				}
				return numericRawsFallback(dst, raws, i, cancel)
			}
			if !dst.hasNulls {
				dst.nulls = resize(dst.nulls, columnbatch.NullWords(n))
				clear(dst.nulls)
				dst.hasNulls = true
			}
			dst.nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			dst.i64[i] = 0
		}
		start = end
	}
	if err := cancel.err(); err != nil {
		dst.reset()
		return dst, err
	}
	return dst, nil
}

// numericRawsFallback reuses the already parsed prefix, then reads the rest
// of the column as exact scalars. Non-numeric cells count as nulls here.
func numericRawsFallback(dst numColumn, raws []vibejson.RawValue, split int, cancel *CancelFlag) (numColumn, error) {
	dst.vals = resize(dst.vals, len(raws))
	for i := range split {
		if dst.hasNulls && (dst.nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			dst.vals[i] = scalar{}
		} else {
			raw := raws[i].Bytes()
			dst.vals[i] = scalar{kind: kindNumber, num: raw, raw: raw, isInt: true, ival: dst.i64[i]}
		}
	}
	for start := split; start < len(raws); {
		if err := cancel.checkpoint(start); err != nil {
			dst.reset()
			return dst, err
		}
		end := rawScanEnd(start, len(raws), cancel)
		for i := start; i < end; i++ {
			r := raws[i]
			if r.Kind() != document.Number {
				dst.vals[i] = scalar{}
				continue
			}
			raw := r.Bytes()
			value := scalar{kind: kindNumber, num: raw, raw: raw}
			if integer, ok := r.Int64(); ok {
				value.isInt, value.ival = true, integer
			}
			dst.vals[i] = value
		}
		start = end
	}
	if err := cancel.err(); err != nil {
		dst.reset()
		return dst, err
	}
	dst.i64 = dst.i64[:0]
	dst.nulls = dst.nulls[:0]
	dst.hasNulls = false
	dst.denseInt = false
	return dst, nil
}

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

// restoreFilterScalars fills in a skipped integer column if another
// conjunct forced scalar evaluation. A nil cols covers the entire file batch.
func (ctx *execCtx) restoreFilterScalars(where *compiledPredicate, cols []int) {
	dense := ctx.denseColsSlice()
	if !where.isColumnBatchShape() || where.canColumnBatchFilter(dense, 0) {
		return
	}
	n := len(cols)
	if cols == nil {
		n = len(ctx.values)
	}
	for i := range n {
		col := i
		if cols != nil {
			col = cols[i]
		}
		if col < len(dense) && dense[col].valid && len(ctx.values[col]) == 0 && where.readsColumn(col) {
			ctx.values[col] = dense[col].materializeScalars(ctx.values[col])
		}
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
	inFilter := p.where.isColumnBatchShape() && p.where.readsColumn(c)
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
	dst.reset()
	dst.valid = true
	if n == 0 {
		return dst, true, cancel.err()
	}
	dst.i64 = resize(dst.i64, n)
	dst.rows = n
	for start := 0; start < n; {
		if err := cancel.err(); err != nil {
			dst.reset()
			return dst, false, err
		}
		end := rawScanEnd(start, n, cancel)
		for i := start; i < end; i++ {
			r := raws[i]
			kind := r.Kind()
			if len(r.Bytes()) == 0 || kind == document.Null {
				if !dst.hasNulls {
					dst.nulls = resize(dst.nulls, columnbatch.NullWords(n))
					clear(dst.nulls)
					dst.hasNulls = true
				}
				dst.nulls[i>>6] |= uint64(1) << (uint(i) & 63)
				dst.i64[i] = 0
				continue
			}
			if kind == document.Number {
				if integer, ok := r.Int64(); ok {
					dst.i64[i] = integer
					continue
				}
			}
			dst.reset()
			return dst, false, nil
		}
		start = end
	}
	if err := cancel.err(); err != nil {
		dst.reset()
		return dst, false, err
	}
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
		if err := cancel.err(); err != nil {
			return 0, true, err
		}
		chunkHi := min(chunkLo+columnbatch.MaxBatchRows, hi)
		sel := p.evalColumnBatchChunk(denseCols, chunkLo, chunkHi, nil, cb.sel[:0])
		cb.sel = sel
		total += len(sel)
	}
	if err := cancel.err(); err != nil {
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
		return dst.prepare(p, 0)
	}
	if err := dst.prepare(p, 1); err != nil {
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
