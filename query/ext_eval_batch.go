package query

import (
	"fmt"
	"math"
	"strconv"

	ext "github.com/thesyncim/vibedb-ext"
	extplan "github.com/thesyncim/vibedb-ext/plan"
	"github.com/thesyncim/vibejson/x/byteview"
)

type batchColPlan struct {
	dep  int32
	args []int32
	fn   ext.Kernel
}

// Match scalar lookup precedence. A live graph needs the statement binding
// and is evaluated only in the scalar executor.
func (r *statementScalar) batchFunction(name string) ext.Kernel {
	if mgr := r.extManager(); mgr != nil {
		if _, ok := mgr.LookupScalar(name); ok {
			if def, ok := mgr.LookupBatch(name); ok {
				fn, _ := def.Func.(ext.Kernel)
				return fn
			}
			return nil
		}
	}
	if cf := r.customFuncProvider(); cf != nil {
		fn, _ := cf.LookupCustomFunc(name)
		if p, ok := fn.(*extplan.Program); ok && p.GraphName() != "" {
			return nil
		}
		bf, _ := fn.(ext.Kernel)
		return bf
	}
	return nil
}

func (r *statementScalar) planBatchCustomCols(plans []batchColPlan) bool {
	hasBatch := false
	for i, root := range r.outputs {
		if root < 0 || int(root) >= len(r.state.Nodes) {
			return false
		}
		node := &r.state.Nodes[root]
		switch node.Kind {
		case statementScalarDependency:
			plans[i] = batchColPlan{dep: node.Dependency}
		case statementScalarFunc:
			fn := r.batchFunction(node.FuncName)
			if fn == nil || fn.Arity() != len(node.FuncArgs) {
				return false
			}
			for j, id := range node.FuncArgs {
				if r.state.Nodes[id].Kind != statementScalarDependency {
					return false
				}
				switch fn.InputKind(j) {
				case ext.KindInt64, ext.KindFloat64, ext.KindBool, ext.KindText:
				default:
					return false
				}
			}
			switch fn.ReturnKind() {
			case ext.KindInt64, ext.KindFloat64, ext.KindBool, ext.KindText:
			default:
				return false
			}
			plans[i] = batchColPlan{args: node.FuncArgs, fn: fn}
			hasBatch = true
		default:
			return false
		}
	}
	return hasBatch
}

// Stage output before publishing it. A later projection may read any of
// the original inputs, including one overwritten by an earlier projection.
func (r *statementScalar) tryExecuteBatchCustomFuncs(
	s *Statement,
	result *Result,
	rows, startRow int,
	hasPredicate bool,
	sel []int,
	options ExecOptions,
	budget *intermediateBudget,
) (bool, error) {
	if len(r.outputs) == 0 {
		return false, nil
	}
	var planStack [16]batchColPlan
	var plans []batchColPlan
	if len(r.outputs) <= len(planStack) {
		plans = planStack[:len(r.outputs)]
	} else {
		plans = make([]batchColPlan, len(r.outputs))
	}
	if !r.planBatchCustomCols(plans) {
		return false, nil
	}

	// selectPredicateRows returns strictly increasing source indexes.
	// Publishing a completed chunk cannot overwrite a later input row.
	const chunk = 1024
	width := min(rows, chunk)
	totalCells := len(r.outputs) * width
	charge := saturatedProduct(int64(totalCells), scalarCellBytes)
	if err := budget.reserve("extension output staging", charge); err != nil {
		return true, err
	}
	defer budget.release(charge)
	st := r.ensureExtState()
	if cap(st.staged) < totalCells {
		st.staged = make([]Cell, totalCells)
	} else {
		st.staged = st.staged[:totalCells]
	}
	r.resultArena.enableOffHeap()
	r.resultArena.reset()

	for base := 0; base < rows; base += chunk {
		if err := options.Cancel.err(); err != nil {
			return true, err
		}
		n := min(chunk, rows-base)
		rowOf := func(i int) int {
			if hasPredicate {
				return sel[base+i]
			}
			return startRow + base + i
		}
		for j, p := range plans {
			dst := st.staged[j*width:][:n]
			if p.fn == nil {
				src := result.Columns[p.dep].Cells
				for i := range n {
					dst[i] = src[rowOf(i)]
				}
			} else {
				st.batchInputs = resize(st.batchInputs, len(p.args))
				for k, id := range p.args {
					src := result.Columns[r.state.Nodes[id].Dependency].Cells
					if err := packInput(&st.batchInputs[k], p.fn.InputKind(k), src, n, rowOf); err != nil {
						return true, err
					}
				}
				if err := p.fn.EvalBatch(n, st.batchInputs, &st.batchOutput); err != nil {
					return true, err
				}
				if err := r.unpackOutput(dst, p.fn.ReturnKind(), &st.batchOutput); err != nil {
					return true, err
				}
			}
			for _, cell := range dst {
				if err := result.admitResultCell(cell); err != nil {
					return true, err
				}
			}
		}
		for j := range r.outputs {
			copy(result.Columns[j].Cells[base:base+n], st.staged[j*width:][:n])
		}
	}
	for outIdx := range r.outputs {
		result.Columns[outIdx].Cells = result.Columns[outIdx].Cells[:rows]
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

func packInput(c *ext.BatchColumn, kind ext.Kind, src []Cell, n int, rowOf func(int) int) error {
	c.Kind = kind
	c.Nulls = c.Nulls[:0]
	switch kind {
	case ext.KindInt64:
		c.Int64 = resize(c.Int64, n)
	case ext.KindFloat64:
		c.Float64 = resize(c.Float64, n)
	case ext.KindBool:
		c.Bool = resize(c.Bool, n)
	case ext.KindText:
		c.Bytes = c.Bytes[:0]
		c.Offsets = resize(c.Offsets, n+1)
		c.Offsets[0] = 0
	}
	for i := range n {
		cell := src[rowOf(i)]
		if cell.IsNull() {
			if len(c.Nulls) == 0 {
				c.Nulls = resize(c.Nulls, n)
				clear(c.Nulls)
			}
			c.Nulls[i] = true
			if kind == ext.KindText {
				c.Offsets[i+1] = int32(len(c.Bytes))
			}
			continue
		}
		var ok bool
		switch kind {
		case ext.KindInt64:
			c.Int64[i], ok = cellExtractInt64(cell)
		case ext.KindFloat64:
			c.Float64[i], ok = cell.Float64()
		case ext.KindBool:
			c.Bool[i], ok = CellBool(&cell)
		case ext.KindText:
			ok = cell.kind == TypeString && len(cell.text) <= math.MaxInt32-len(c.Bytes)
			if ok {
				c.Bytes = append(c.Bytes, cell.text...)
				c.Offsets[i+1] = int32(len(c.Bytes))
			}
		}
		if !ok {
			return fmt.Errorf("%w: expected %s input", ErrScalarType, kind)
		}
	}
	return nil
}

func (r *statementScalar) unpackOutput(dst []Cell, kind ext.Kind, out *ext.BatchOutput) error {
	n := len(dst)
	if out.Kind != kind || len(out.Nulls) != 0 && len(out.Nulls) < n ||
		kind == ext.KindInt64 && len(out.Int64) < n || kind == ext.KindFloat64 && len(out.Float64) < n ||
		kind == ext.KindBool && len(out.Bool) < n || kind == ext.KindText && len(out.Offsets) <= n {
		return fmt.Errorf("%w: invalid extension batch shape", ErrScalarType)
	}
	for i := range dst {
		if len(out.Nulls) > 0 && out.Nulls[i] {
			dst[i] = nullCell()
			continue
		}
		switch kind {
		case ext.KindInt64:
			dst[i] = Int64Cell(out.Int64[i])
		case ext.KindFloat64:
			f := out.Float64[i]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				dst[i] = nullCell()
				continue
			}
			if f == 0 {
				f = 0
			}
			dst[i] = Cell{kind: TypeNumber, word: math.Float64bits(f)}
		case ext.KindBool:
			dst[i] = BoolCell(out.Bool[i])
		case ext.KindText:
			lo, hi := out.Offsets[i], out.Offsets[i+1]
			if lo < 0 || lo > hi || int(hi) > len(out.Bytes) {
				return fmt.Errorf("%w: invalid text offsets", ErrScalarType)
			}
			v := byteview.String(out.Bytes[lo:hi])
			dst[i] = Cell{kind: TypeString, text: r.resultArena.appendString(v), raw: r.resultArena.appendJSONString(v)}
		}
	}
	return nil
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
