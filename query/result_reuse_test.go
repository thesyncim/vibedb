package query

import (
	"math"
	"testing"
)

func TestResultReuseScrubsFullCapacityAndEnforcesCap(t *testing.T) {
	columns := make([]ResultColumn, 2, 3)
	all := columns[:cap(columns)]
	for i := range all {
		all[i] = ResultColumn{Header: "borrowed", Cells: make([]Cell, 1, 3)}
		cells := all[i].Cells[:cap(all[i].Cells)]
		for j := range cells {
			cells[j] = Cell{raw: []byte("borrowed cell")}
		}
	}
	var fileData byteSlabArena
	fileData.resetExact(32)
	fileData.alloc(20)
	result := Result{Columns: columns, RowCount: 1, fileData: fileData, rootIntermediate: &intermediateBudget{}, resultBytesUsed: 99}
	size := result.ReuseCapacityBytes()
	want := 3*resultColumnBytes + 9*resultCellBytes + 32
	if size != want {
		t.Fatalf("capacity=%d want %d", size, want)
	}
	result.ResetForReuse(size)
	if len(result.Columns) != 0 || result.RowCount != 0 || result.RetainedBytes() != 0 || result.rootIntermediate != nil || result.ReuseCapacityBytes() != size {
		t.Fatal("reset lost capacity or retained execution state")
	}
	for _, col := range result.Columns[:cap(result.Columns)] {
		if col.Header != "" || len(col.Cells) != 0 {
			t.Fatal("retained borrowed metadata")
		}
		for _, cell := range col.Cells[:cap(col.Cells)] {
			if cell.raw != nil {
				t.Fatal("retained borrowed cell past length")
			}
		}
	}
	result.ResetForReuse(size - 1)
	if result.ReuseCapacityBytes() != 0 || result.Columns != nil || result.fileData.cap() != 0 || result.fileData.SlabCount() != 0 {
		t.Fatal("oversized result retained")
	}
}

func TestCellStringFastPaths(t *testing.T) {
	cases := []struct {
		cell Cell
		want string
	}{
		{cell: NullCell(), want: "null"},
		{cell: Cell{kind: TypeNull}, want: "null"},
		{cell: Cell{kind: TypeBool, flag: cellTrue}, want: "true"},
		{cell: Cell{kind: TypeBool}, want: "false"},
		{cell: Cell{kind: TypeBool, raw: trueBytes}, want: "true"},
		{cell: Cell{kind: TypeBool, raw: falseBytes}, want: "false"},
		{cell: Cell{kind: TypeNumber, flag: cellInteger, word: 42}, want: "42"},
		{cell: Cell{kind: TypeNumber, word: math.Float64bits(3.5)}, want: "3.5"},
		{cell: Cell{kind: TypeString, text: "abc"}, want: `"abc"`},
	}
	for i, tc := range cases {
		if got := tc.cell.String(); got != tc.want {
			t.Fatalf("case %d: got %q, want %q", i, got, tc.want)
		}
	}
}

func BenchmarkCellString(b *testing.B) {
	cases := []struct {
		name string
		cell Cell
	}{
		{name: "Int", cell: Cell{kind: TypeNumber, flag: cellInteger, word: 1234567890}},
		{name: "Float", cell: Cell{kind: TypeNumber, word: math.Float64bits(3.141592653589793)}},
		{name: "Bool", cell: Cell{kind: TypeBool, flag: cellTrue}},
		{name: "Null", cell: NullCell()},
		{name: "ShortString", cell: Cell{kind: TypeString, text: "tenant_alpha"}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink string
			for i := 0; i < b.N; i++ {
				sink = tc.cell.String()
			}
			_ = sink
		})
	}
}
