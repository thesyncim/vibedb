package query

import (
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
)

type benchmarkBatchProvider struct{ fn ext.Kernel }

func (p benchmarkBatchProvider) LookupCustomFunc(name string) (CustomFunc, bool) {
	return p.fn, name == "project"
}

// BenchmarkExtensionBatch times projection and statement cleanup, including
// restoring the input overwritten by output zero. All outputs read that input.
func BenchmarkExtensionBatch(b *testing.B) {
	for _, tc := range []struct {
		name                  string
		rows, outputs, stride int
		text                  bool
	}{
		{"dense", 1024, 1, 1, false},
		{"selected", 1024, 1, 2, false},
		{"shared", 1024, 8, 1, false},
		{"wide-short", 32, 24, 1, false},
		{"wide", 1024, 24, 1, false},
		{"text", 1024, 2, 1, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			fn := ext.Int64Kernel(func(x int64) int64 { return 3*x + 7 })
			input := make([]Cell, tc.rows*tc.stride)
			if tc.text {
				fn = ext.TextPredicate(func(s []byte) bool { return len(s) > 0 && s[0] == 'a' })
				values := [...]Cell{QuotedStringCell([]byte(`"apple"`)), QuotedStringCell([]byte(`"pear"`))}
				for i := range input {
					input[i] = values[i%2]
				}
			} else {
				for i := range input {
					input[i] = Int64Cell(int64(i))
				}
			}
			var sel []int
			if tc.stride > 1 {
				sel = make([]int, tc.rows)
				for i := range sel {
					sel[i] = i * tc.stride
				}
			}
			stmt := Statement{names: make([]string, tc.outputs)}
			r := statementScalar{outputs: make([]int32, tc.outputs)}
			r.deps = make([]statementScalarDependencySpec, 1)
			r.ensureExtState().customFuncs = benchmarkBatchProvider{fn}
			state := r.ensureState()
			state.Nodes = make([]statementScalarNode, tc.outputs+1)
			state.Nodes[0].Kind = statementScalarDependency
			res := Result{Columns: make([]ResultColumn, tc.outputs)}
			for i := range r.outputs {
				state.Nodes[i+1] = statementScalarNode{Kind: statementScalarFunc, FuncName: "project", FuncArgs: []int32{0}}
				r.outputs[i] = int32(i + 1)
				res.Columns[i].Cells = make([]Cell, tc.rows)
			}
			res.Columns[0].Cells = make([]Cell, len(input))
			budget := intermediateBudget{limit: DefaultIntermediateBytes}
			run := func() {
				res.beginResultBudget(DefaultResultRows, DefaultResultBytes)
				res.RowCount = len(input)
				res.Columns[0].Cells = res.Columns[0].Cells[:len(input)]
				copy(res.Columns[0].Cells, input)
				ok, err := r.tryExecuteBatchCustomFuncs(&stmt, &res, tc.rows, 0, sel != nil, sel, ExecOptions{}, &budget)
				if err != nil || !ok {
					b.Fatalf("batch execution handled=%t err=%v", ok, err)
				}
				r.clearValues()
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
			if budget.used != 0 || res.RowCount != tc.rows || len(res.Columns) != tc.outputs {
				b.Fatal("incorrect shape or unreleased budget")
			}
			for _, col := range res.Columns {
				for i, cell := range col.Cells {
					if tc.text {
						if got, ok := CellBool(&cell); !ok || got != (i%2 == 0) {
							b.Fatalf("bad text predicate at row %d", i)
						}
					} else if got, ok := cell.Int64(); !ok || got != int64(3*i*tc.stride+7) {
						b.Fatalf("bad projection at row %d", i)
					}
				}
			}
		})
	}
}
