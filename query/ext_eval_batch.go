package query

import (
	"math"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
)

type batchColPlan struct {
	isBatch   bool
	depCol    int32
	depColB   int32
	batchKind string
	fn        BatchCustomFunc
}

func (r *statementScalar) planBatchCustomCols(customFuncs CustomFuncProvider, plans []batchColPlan) (hasBatch, ok bool) {
	for outIdx, root := range r.outputs {
		if root < 0 || int(root) >= len(r.nodes) {
			return false, false
		}
		node := &r.nodes[root]
		switch node.kind {
		case statementScalarDependency:
			plans[outIdx] = batchColPlan{depCol: node.dependency}
		case statementScalarFunc:
			cf, found := customFuncs.LookupCustomFunc(node.funcName)
			if !found {
				return false, false
			}
			bf, found := cf.(BatchCustomFunc)
			if !found {
				return false, false
			}
			bk := bf.BatchKind()
			switch bk {
			case "i64", "f64", "f32", "bytes":
				if len(node.funcArgs) != 1 {
					return false, false
				}
				argNode := &r.nodes[node.funcArgs[0]]
				if argNode.kind != statementScalarDependency {
					return false, false
				}
				plans[outIdx] = batchColPlan{
					isBatch:   true,
					depCol:    argNode.dependency,
					batchKind: bk,
					fn:        bf,
				}
				hasBatch = true
			case "i64_binary":
				if len(node.funcArgs) != 2 {
					return false, false
				}
				argA := &r.nodes[node.funcArgs[0]]
				argB := &r.nodes[node.funcArgs[1]]
				if argA.kind != statementScalarDependency || argB.kind != statementScalarDependency {
					return false, false
				}
				plans[outIdx] = batchColPlan{
					isBatch:   true,
					depCol:    argA.dependency,
					depColB:   argB.dependency,
					batchKind: bk,
					fn:        bf,
				}
				hasBatch = true
			default:
				return false, false
			}
		default:
			return false, false
		}
	}
	return hasBatch, true
}

// tryExecuteBatchCustomFuncs executes simple projection lists containing one or
// more vectorized BatchCustomFunc calls (e.g. TinyGo WASM SIMD batch kernels)
// over the entire selected column batch in a single zero-alloc pass.
func (r *statementScalar) tryExecuteBatchCustomFuncs(
	s *Statement,
	result *Result,
	rows, startRow int,
	hasPredicate bool,
	sel []int,
	options ExecOptions,
) (bool, error) {
	customFuncs := r.customFuncProvider()
	if customFuncs == nil || rows == 0 || len(r.outputs) == 0 {
		return false, nil
	}
	var planStack [16]batchColPlan
	var plans []batchColPlan
	if len(r.outputs) <= len(planStack) {
		plans = planStack[:len(r.outputs)]
	} else {
		plans = make([]batchColPlan, len(r.outputs))
	}
	hasBatch, ok := r.planBatchCustomCols(customFuncs, plans)
	if !ok || !hasBatch {
		return false, nil
	}

	st := r.ensureExtState()
	totalCells := len(r.outputs) * rows
	if cap(st.staged) < totalCells {
		st.staged = make([]Cell, totalCells)
	} else {
		st.staged = st.staged[:totalCells]
	}
	r.resultArena.reset()

	for outIdx, p := range plans {
		if err := options.Cancel.err(); err != nil {
			return true, err
		}
		dstCells := st.staged[outIdx*rows : (outIdx+1)*rows]
		handled, err := r.execBatchCustomCol(p, result, st, dstCells, rows, startRow, hasPredicate, sel)
		if !handled || err != nil {
			return handled, err
		}
	}

	// Publish staged cells into result.Columns.
	for outIdx := range r.outputs {
		cells := resize(result.Columns[outIdx].Cells, rows)
		copy(cells, st.staged[outIdx*rows:(outIdx+1)*rows])
		result.Columns[outIdx].Cells = cells
		result.Columns[outIdx].Header = s.names[outIdx]
	}
	for column := len(r.outputs); column < len(result.Columns); column++ {
		cells := result.Columns[column].Cells
		clear(cells)
		result.Columns[column] = ResultColumn{Cells: cells[:0]}
	}
	result.Columns = result.Columns[:len(r.outputs)]
	result.RowCount = rows
	return true, nil
}

func (r *statementScalar) execBatchCustomCol(
	p batchColPlan,
	result *Result,
	st *extEvalState,
	dstCells []Cell,
	rows, startRow int,
	hasPredicate bool,
	sel []int,
) (bool, error) {
	rowOf := func(i int) int {
		if hasPredicate {
			return sel[i]
		}
		return startRow + i
	}
	if !p.isBatch {
		srcCells := result.Columns[p.depCol].Cells
		for i := range rows {
			cell := srcCells[rowOf(i)]
			if err := result.admitResultCell(cell); err != nil {
				return true, err
			}
			dstCells[i] = cell
		}
		return true, nil
	}

	if cap(st.nulls) < rows {
		st.nulls = make([]bool, rows)
	} else {
		st.nulls = st.nulls[:rows]
		clear(st.nulls)
	}
	strict := p.fn.Strict()
	emitFloat := func(f float64, i int) error {
		if (strict && st.nulls[i]) || math.IsNaN(f) || math.IsInf(f, 0) {
			dstCells[i] = nullCell()
			return nil
		}
		if f == 0 {
			f = 0
		}
		cell := Cell{kind: TypeNumber, word: math.Float64bits(f)}
		if err := result.admitResultCell(cell); err != nil {
			return err
		}
		dstCells[i] = cell
		return nil
	}
	emitInt := func(v int64, i int) error {
		if strict && st.nulls[i] {
			dstCells[i] = nullCell()
			return nil
		}
		cell := Cell{kind: TypeNumber, flag: cellInteger, word: uint64(v)}
		if err := result.admitResultCell(cell); err != nil {
			return err
		}
		dstCells[i] = cell
		return nil
	}

	switch p.batchKind {
	case "i64":
		st.inI64 = resize(st.inI64, rows)
		st.outI64 = resize(st.outI64, rows)
		srcCells := result.Columns[p.depCol].Cells
		for i := range rows {
			c := srcCells[rowOf(i)]
			if c.IsNull() {
				st.nulls[i], st.inI64[i] = true, 0
				continue
			}
			v, ok := cellExtractInt64(c)
			if !ok {
				return false, nil
			}
			st.inI64[i] = v
		}
		if err := p.fn.EvalI64Batch(st.inI64, st.outI64); err != nil {
			return true, err
		}
		for i := range rows {
			if err := emitInt(st.outI64[i], i); err != nil {
				return true, err
			}
		}
	case "f64":
		st.inF64 = resize(st.inF64, rows)
		st.outF64 = resize(st.outF64, rows)
		srcCells := result.Columns[p.depCol].Cells
		for i := range rows {
			c := srcCells[rowOf(i)]
			if c.IsNull() {
				st.nulls[i], st.inF64[i] = true, 0
				continue
			}
			v, ok := cellExtractFloat64(c)
			if !ok {
				return false, nil
			}
			st.inF64[i] = v
		}
		if err := p.fn.EvalF64Batch(st.inF64, st.outF64); err != nil {
			return true, err
		}
		for i := range rows {
			if err := emitFloat(st.outF64[i], i); err != nil {
				return true, err
			}
		}
	case "f32":
		st.inF32 = resize(st.inF32, rows)
		st.outF32 = resize(st.outF32, rows)
		srcCells := result.Columns[p.depCol].Cells
		for i := range rows {
			c := srcCells[rowOf(i)]
			if c.IsNull() {
				st.nulls[i], st.inF32[i] = true, 0
				continue
			}
			v, ok := cellExtractFloat64(c)
			if !ok {
				return false, nil
			}
			st.inF32[i] = float32(v)
		}
		if err := p.fn.EvalF32Batch(st.inF32, st.outF32); err != nil {
			return true, err
		}
		for i := range rows {
			if err := emitFloat(float64(st.outF32[i]), i); err != nil {
				return true, err
			}
		}
	case "i64_binary":
		st.inI64 = resize(st.inI64, rows)
		st.inI64B = resize(st.inI64B, rows)
		st.outI64 = resize(st.outI64, rows)
		srcA := result.Columns[p.depCol].Cells
		srcB := result.Columns[p.depColB].Cells
		for i := range rows {
			sr := rowOf(i)
			ca, cb := srcA[sr], srcB[sr]
			if ca.IsNull() || cb.IsNull() {
				st.nulls[i], st.inI64[i], st.inI64B[i] = true, 0, 0
				continue
			}
			va, okA := cellExtractInt64(ca)
			vb, okB := cellExtractInt64(cb)
			if !okA || !okB {
				return false, nil
			}
			st.inI64[i], st.inI64B[i] = va, vb
		}
		if err := p.fn.EvalI64BinaryBatch(st.inI64, st.inI64B, st.outI64); err != nil {
			return true, err
		}
		for i := range rows {
			if err := emitInt(st.outI64[i], i); err != nil {
				return true, err
			}
		}
	case "bytes":
		return r.execBatchCustomBytes(p, result, st, dstCells, rows, startRow, hasPredicate, sel, strict)
	}
	return true, nil
}

func (r *statementScalar) execBatchCustomBytes(
	p batchColPlan,
	result *Result,
	st *extEvalState,
	dstCells []Cell,
	rows, startRow int,
	hasPredicate bool,
	sel []int,
	strict bool,
) (bool, error) {
	srcCells := result.Columns[p.depCol].Cells
	const chunkSize = 256
	for base := 0; base < rows; base += chunkSize {
		n := min(rows-base, chunkSize)
		st.inBytes = st.inBytes[:0]
		if cap(st.inOffsets) < n+1 {
			st.inOffsets = make([]uint32, n+1)
			st.dstOffsets = make([]uint32, n+1)
		} else {
			st.inOffsets = st.inOffsets[:n+1]
			st.dstOffsets = st.dstOffsets[:n+1]
		}
		for i := range n {
			srcRow := startRow + base + i
			if hasPredicate {
				srcRow = sel[base+i]
			}
			st.inOffsets[i] = uint32(len(st.inBytes))
			c := srcCells[srcRow]
			if c.IsNull() {
				st.nulls[base+i] = true
				continue
			}
			if c.kind != TypeString {
				return false, nil
			}
			st.inBytes = append(st.inBytes, c.text...)
		}
		st.inOffsets[n] = uint32(len(st.inBytes))
		needDst := max(len(st.inBytes)*2, 1024)
		if cap(st.dstBytes) < needDst {
			st.dstBytes = make([]byte, needDst)
		} else {
			st.dstBytes = st.dstBytes[:needDst]
		}
		outData, outOffs, err := p.fn.EvalBytesBatch(st.inBytes, st.inOffsets, st.dstBytes, st.dstOffsets)
		if err != nil {
			// Fall back cleanly to row-by-row evaluation if a single chunk exceeds guest scratch.
			return false, nil
		}
		for i := range n {
			if strict && st.nulls[base+i] {
				dstCells[base+i] = nullCell()
				continue
			}
			sVal := byteview.String(outData[outOffs[i]:outOffs[i+1]])
			text := r.resultArena.appendString(sVal)
			raw := r.resultArena.appendJSONString(sVal)
			cell := Cell{kind: TypeString, text: text, raw: raw}
			if err := result.admitResultCell(cell); err != nil {
				return true, err
			}
			dstCells[base+i] = cell
		}
	}
	return true, nil
}

func cellExtractInt64(c Cell) (int64, bool) {
	if c.kind != TypeNumber {
		return 0, false
	}
	if v, ok := c.Int64(); ok {
		return v, true
	}
	if len(c.raw) > 0 {
		if v, err := strconv.ParseInt(byteview.String(c.raw), 10, 64); err == nil {
			return v, true
		}
	}
	return 0, false
}

func cellExtractFloat64(c Cell) (float64, bool) {
	if c.kind != TypeNumber {
		return 0, false
	}
	if v, ok := c.Int64(); ok {
		return float64(v), true
	}
	if len(c.raw) > 0 {
		if f, err := strconv.ParseFloat(byteview.String(c.raw), 64); err == nil {
			return f, true
		}
	}
	var buf [64]byte
	raw := c.AppendJSON(buf[:0])
	if f, err := strconv.ParseFloat(byteview.String(raw), 64); err == nil {
		return f, true
	}
	return 0, false
}
