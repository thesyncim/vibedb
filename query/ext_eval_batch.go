package query

import (
	"math"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
)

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

	type colPlan struct {
		isBatch   bool
		depCol    int32
		depColB   int32
		batchKind string
		fn        BatchCustomFunc
	}
	var planStack [16]colPlan
	var plans []colPlan
	if len(r.outputs) <= len(planStack) {
		plans = planStack[:len(r.outputs)]
	} else {
		plans = make([]colPlan, len(r.outputs))
	}

	hasBatch := false
	for outIdx, root := range r.outputs {
		if root < 0 || int(root) >= len(r.nodes) {
			return false, nil
		}
		node := &r.nodes[root]
		switch node.kind {
		case statementScalarDependency:
			plans[outIdx] = colPlan{depCol: node.dependency}
		case statementScalarFunc:
			cf, ok := customFuncs.LookupCustomFunc(node.funcName)
			if !ok {
				return false, nil
			}
			bf, ok := cf.(BatchCustomFunc)
			if !ok {
				return false, nil
			}
			bk := bf.BatchKind()
			if bk == "" {
				return false, nil
			}
			switch bk {
			case "i64", "f64", "f32", "bytes":
				if len(node.funcArgs) != 1 {
					return false, nil
				}
				argNode := &r.nodes[node.funcArgs[0]]
				if argNode.kind != statementScalarDependency {
					return false, nil
				}
				plans[outIdx] = colPlan{
					isBatch:   true,
					depCol:    argNode.dependency,
					batchKind: bk,
					fn:        bf,
				}
				hasBatch = true
			case "i64_binary":
				if len(node.funcArgs) != 2 {
					return false, nil
				}
				argA := &r.nodes[node.funcArgs[0]]
				argB := &r.nodes[node.funcArgs[1]]
				if argA.kind != statementScalarDependency || argB.kind != statementScalarDependency {
					return false, nil
				}
				plans[outIdx] = colPlan{
					isBatch:   true,
					depCol:    argA.dependency,
					depColB:   argB.dependency,
					batchKind: bk,
					fn:        bf,
				}
				hasBatch = true
			default:
				return false, nil
			}
		default:
			return false, nil
		}
	}
	if !hasBatch {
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
		dstOff := outIdx * rows
		dstCells := st.staged[dstOff : dstOff+rows]

		if !p.isBatch {
			srcCells := result.Columns[p.depCol].Cells
			for i := 0; i < rows; i++ {
				srcRow := startRow + i
				if hasPredicate {
					srcRow = sel[i]
				}
				cell := srcCells[srcRow]
				if err := result.admitResultCell(cell); err != nil {
					return true, err
				}
				dstCells[i] = cell
			}
			continue
		}

		if cap(st.nulls) < rows {
			st.nulls = make([]bool, rows)
		} else {
			st.nulls = st.nulls[:rows]
			clear(st.nulls)
		}
		strict := p.fn.Strict()

		switch p.batchKind {
		case "i64":
			if cap(st.inI64) < rows {
				st.inI64 = make([]int64, rows)
				st.outI64 = make([]int64, rows)
			} else {
				st.inI64 = st.inI64[:rows]
				st.outI64 = st.outI64[:rows]
			}
			srcCells := result.Columns[p.depCol].Cells
			for i := 0; i < rows; i++ {
				srcRow := startRow + i
				if hasPredicate {
					srcRow = sel[i]
				}
				c := srcCells[srcRow]
				if c.IsNull() {
					st.nulls[i] = true
					st.inI64[i] = 0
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
			for i := 0; i < rows; i++ {
				if strict && st.nulls[i] {
					dstCells[i] = nullCell()
					continue
				}
				cell := Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.outI64[i])}
				if err := result.admitResultCell(cell); err != nil {
					return true, err
				}
				dstCells[i] = cell
			}

		case "f64":
			if cap(st.inF64) < rows {
				st.inF64 = make([]float64, rows)
				st.outF64 = make([]float64, rows)
			} else {
				st.inF64 = st.inF64[:rows]
				st.outF64 = st.outF64[:rows]
			}
			srcCells := result.Columns[p.depCol].Cells
			for i := 0; i < rows; i++ {
				srcRow := startRow + i
				if hasPredicate {
					srcRow = sel[i]
				}
				c := srcCells[srcRow]
				if c.IsNull() {
					st.nulls[i] = true
					st.inF64[i] = 0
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
			for i := 0; i < rows; i++ {
				if strict && st.nulls[i] {
					dstCells[i] = nullCell()
					continue
				}
				f := st.outF64[i]
				if math.IsNaN(f) || math.IsInf(f, 0) {
					dstCells[i] = nullCell()
					continue
				}
				if f == 0 {
					f = 0
				}
				cell := Cell{kind: TypeNumber, word: math.Float64bits(f)}
				if err := result.admitResultCell(cell); err != nil {
					return true, err
				}
				dstCells[i] = cell
			}

		case "f32":
			if cap(st.inF32) < rows {
				st.inF32 = make([]float32, rows)
				st.outF32 = make([]float32, rows)
			} else {
				st.inF32 = st.inF32[:rows]
				st.outF32 = st.outF32[:rows]
			}
			srcCells := result.Columns[p.depCol].Cells
			for i := 0; i < rows; i++ {
				srcRow := startRow + i
				if hasPredicate {
					srcRow = sel[i]
				}
				c := srcCells[srcRow]
				if c.IsNull() {
					st.nulls[i] = true
					st.inF32[i] = 0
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
			for i := 0; i < rows; i++ {
				if strict && st.nulls[i] {
					dstCells[i] = nullCell()
					continue
				}
				f := float64(st.outF32[i])
				if math.IsNaN(f) || math.IsInf(f, 0) {
					dstCells[i] = nullCell()
					continue
				}
				if f == 0 {
					f = 0
				}
				cell := Cell{kind: TypeNumber, word: math.Float64bits(f)}
				if err := result.admitResultCell(cell); err != nil {
					return true, err
				}
				dstCells[i] = cell
			}

		case "i64_binary":
			if cap(st.inI64) < rows {
				st.inI64 = make([]int64, rows)
				st.inI64B = make([]int64, rows)
				st.outI64 = make([]int64, rows)
			} else {
				st.inI64 = st.inI64[:rows]
				st.inI64B = st.inI64B[:rows]
				st.outI64 = st.outI64[:rows]
			}
			srcA := result.Columns[p.depCol].Cells
			srcB := result.Columns[p.depColB].Cells
			for i := 0; i < rows; i++ {
				srcRow := startRow + i
				if hasPredicate {
					srcRow = sel[i]
				}
				ca, cb := srcA[srcRow], srcB[srcRow]
				if ca.IsNull() || cb.IsNull() {
					st.nulls[i] = true
					st.inI64[i] = 0
					st.inI64B[i] = 0
					continue
				}
				va, okA := cellExtractInt64(ca)
				vb, okB := cellExtractInt64(cb)
				if !okA || !okB {
					return false, nil
				}
				st.inI64[i] = va
				st.inI64B[i] = vb
			}
			if err := p.fn.EvalI64BinaryBatch(st.inI64, st.inI64B, st.outI64); err != nil {
				return true, err
			}
			for i := 0; i < rows; i++ {
				if strict && st.nulls[i] {
					dstCells[i] = nullCell()
					continue
				}
				cell := Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.outI64[i])}
				if err := result.admitResultCell(cell); err != nil {
					return true, err
				}
				dstCells[i] = cell
			}

		case "bytes":
			srcCells := result.Columns[p.depCol].Cells
			const chunkSize = 256
			for base := 0; base < rows; base += chunkSize {
				n := rows - base
				if n > chunkSize {
					n = chunkSize
				}
				st.inBytes = st.inBytes[:0]
				if cap(st.inOffsets) < n+1 {
					st.inOffsets = make([]uint32, n+1)
					st.dstOffsets = make([]uint32, n+1)
				} else {
					st.inOffsets = st.inOffsets[:n+1]
					st.dstOffsets = st.dstOffsets[:n+1]
				}
				for i := 0; i < n; i++ {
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
				for i := 0; i < n; i++ {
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
