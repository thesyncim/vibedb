package query

import (
	"fmt"
	"math"

	ext "github.com/thesyncim/vibedb-ext"
	extplan "github.com/thesyncim/vibedb-ext/plan"
	"github.com/thesyncim/vibejson/x/byteview"
)

type batchColPlan struct {
	dep   int32
	reuse uint32
	stage int // one-based scratch slot, zero writes the result in place
	args  []int32
	fn    ext.Kernel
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

// Plan in projection order. Each argument slot owns a typed input buffer.
// Reuse that buffer until its dependency or type changes. The first use of
// each slot always packs it again, including at the next chunk boundary.
func (r *statementScalar) planBatchCustomCols(plans []batchColPlan) (stages, arity int, ok bool) {
	type input struct {
		dep  int32
		kind ext.Kind
	}
	var slots [32]input // one bit per reusable slot in batchColPlan.reuse
	// An output can go straight to its destination unless a later projection
	// still needs the original cells there. A packed input is already a copy.
	read := func(dep int32, column int) {
		if int(dep) < column && plans[dep].stage == 0 {
			stages++
			plans[dep].stage = stages
		}
	}
	hasBatch := false
	for i, root := range r.outputs {
		if root < 0 || int(root) >= len(r.state.Nodes) {
			return 0, 0, false
		}
		node := &r.state.Nodes[root]
		switch node.Kind {
		case statementScalarDependency:
			plans[i] = batchColPlan{dep: node.Dependency}
			read(node.Dependency, i)
		case statementScalarFunc:
			fn := r.batchFunction(node.FuncName)
			if fn == nil || fn.Arity() != len(node.FuncArgs) {
				return 0, 0, false
			}
			switch fn.ReturnKind() {
			case ext.KindInt64, ext.KindFloat64, ext.KindBool, ext.KindText:
			default:
				return 0, 0, false
			}
			var reuse uint32
			for j, id := range node.FuncArgs {
				arg := &r.state.Nodes[id]
				if arg.Kind != statementScalarDependency {
					return 0, 0, false
				}
				key := input{arg.Dependency, fn.InputKind(j)}
				switch key.kind {
				case ext.KindInt64, ext.KindFloat64, ext.KindBool, ext.KindText:
				default:
					return 0, 0, false
				}
				if j < len(slots) {
					if slots[j] == key {
						reuse |= 1 << j
						continue
					}
					slots[j] = key
				}
				read(key.dep, i)
			}
			plans[i] = batchColPlan{args: node.FuncArgs, fn: fn, reuse: reuse}
			arity = max(arity, len(node.FuncArgs))
			hasBatch = true
		default:
			return 0, 0, false
		}
	}
	return stages, arity, hasBatch
}

const batchStageBytes = 1 << 20

func (r *statementScalar) tryExecuteBatchCustomFuncs(
	s *Statement,
	result *Result,
	rows, startRow int,
	hasPredicate bool,
	sel []int,
	options ExecOptions,
	budget *intermediateBudget,
) (bool, error) {
	if len(r.outputs) == 0 || rows == 0 {
		return false, nil
	}
	var stack [16]batchColPlan
	var plans []batchColPlan
	if len(r.outputs) <= len(stack) {
		plans = stack[:len(r.outputs)]
	} else {
		// Prepared statements own the storage, never the resolved callbacks.
		st := r.ensureExtState()
		st.widePlans = resizeSlice(st.widePlans, len(r.outputs))
		plans = st.widePlans
		defer clear(plans)
	}
	stages, arity, ok := r.planBatchCustomCols(plans)
	if !ok {
		return false, nil
	}
	st := r.ensureExtState()
	width := min(rows, 1024)
	if stages != 0 {
		// Fit overlapping projections in the retained workspace. Wide statements
		// process smaller chunks instead of allocating a new slab on every run.
		width = min(width, max(1, int(batchStageBytes/scalarCellBytes)/stages))
		charge := saturatedProduct(int64(stages)*int64(width), scalarCellBytes)
		if err := budget.reserve("extension output staging", charge); err != nil {
			return true, err
		}
		defer budget.release(charge)
		st.staged = resizeSlice(st.staged, stages*width)
	}
	st.batchInputs = resizeSlice(st.batchInputs, arity)

	// Selected source indexes are strictly increasing. Writing an output
	// chunk cannot clobber any source row needed by a subsequent chunk.
	for base := 0; base < rows; base += width {
		if err := options.Cancel.err(); err != nil {
			return true, err
		}
		n := min(width, rows-base)
		var selected []int
		if hasPredicate {
			selected = sel[base : base+n]
		}
		for j := range plans {
			p := &plans[j]
			dst := result.Columns[j].Cells[base : base+n]
			if p.stage != 0 {
				dst = st.staged[(p.stage-1)*width:][:n]
			}
			if p.fn == nil {
				src := result.Columns[p.dep].Cells
				if selected == nil {
					copy(dst, src[startRow+base:startRow+base+n])
				} else {
					for i, row := range selected {
						dst[i] = src[row]
					}
				}
				for _, cell := range dst {
					if err := result.admitResultCell(cell); err != nil {
						return true, err
					}
				}
			} else {
				inputs := st.batchInputs[:len(p.args):len(p.args)]
				for k, id := range p.args {
					if p.reuse&(1<<k) != 0 {
						continue
					}
					src := result.Columns[r.state.Nodes[id].Dependency].Cells
					if err := packBatchInput(&inputs[k], p.fn.InputKind(k), src, startRow+base, n, selected); err != nil {
						return true, err
					}
				}
				if err := p.fn.EvalBatch(n, inputs, &st.batchOutput); err != nil {
					return true, err
				}
				if err := options.Cancel.err(); err != nil {
					return true, err
				}
				if err := result.unpackBatchOutput(dst, p.fn.ReturnKind(), &st.batchOutput); err != nil {
					return true, err
				}
			}
		}
		if stages != 0 {
			for j := range plans {
				if slot := plans[j].stage; slot != 0 {
					copy(result.Columns[j].Cells[base:base+n], st.staged[(slot-1)*width:][:n])
				}
			}
		}
	}
	r.finishScalarOutputs(s, result, rows)
	return true, nil
}

func (r *Result) unpackBatchOutput(dst []Cell, kind ext.Kind, out *ext.BatchOutput) error {
	n := len(dst)
	if out.Kind != kind || len(out.Nulls) != 0 && len(out.Nulls) < n ||
		kind == ext.KindInt64 && len(out.Int64) < n || kind == ext.KindFloat64 && len(out.Float64) < n ||
		kind == ext.KindBool && len(out.Bool) < n || kind == ext.KindText && len(out.Offsets) <= n {
		return fmt.Errorf("%w: invalid extension batch shape", ErrScalarType)
	}
	for i := range dst {
		switch {
		case len(out.Nulls) > 0 && out.Nulls[i]:
			dst[i] = nullCell()
		case kind == ext.KindInt64:
			dst[i] = Int64Cell(out.Int64[i])
		case kind == ext.KindFloat64:
			f := out.Float64[i]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				dst[i] = nullCell()
			} else {
				if f == 0 {
					f = 0
				}
				dst[i] = Cell{kind: TypeNumber, word: math.Float64bits(f)}
			}
		case kind == ext.KindBool:
			dst[i] = BoolCell(out.Bool[i])
		case kind == ext.KindText:
			lo, hi := out.Offsets[i], out.Offsets[i+1]
			if lo < 0 || lo > hi || int(hi) > len(out.Bytes) {
				return fmt.Errorf("%w: invalid text offsets", ErrScalarType)
			}
			// A different Exec may use this statement while these bytes remain live.
			data := out.Bytes[lo:hi]
			v := byteview.String(data)
			if isSimpleJSONText(data) {
				if err := r.admitResultBytes(int64(len(data)) + 2); err != nil {
					return err
				}
				dst[i] = QuotedStringCell(r.fileData.appendQuotedSimple(v))
				continue
			}
			raw := r.fileData.appendJSONString(v)
			if err := r.admitResultBytes(int64(len(v)) + int64(len(raw))); err != nil {
				return err
			}
			dst[i] = Cell{kind: TypeString, text: r.fileData.appendString(v), raw: raw}
			continue
		}
		if err := r.admitResultCell(dst[i]); err != nil {
			return err
		}
	}
	return nil
}
