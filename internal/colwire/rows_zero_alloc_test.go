package colwire

import (
	"fmt"
	"reflect"
	"testing"
)

func TestRowsSelectAndDropZeroAllocsWarm(t *testing.T) {
	src := NewRows(4, 16)
	for i := range 16 {
		src.AppendRow(
			mustCell(t, fmt.Sprint(i)),
			mustCell(t, `"row"`),
			mustCell(t, fmt.Sprint(i*10)),
			mustCell(t, fmt.Sprint(i*100)),
		)
	}
	positions := []int{15, 3, 7, 0, 11, 2, 14, 1}

	// Verify exact parity of SelectInto vs Select.
	wantSel := src.Select(positions)
	var gotSel Rows
	gotSel.SelectInto(&src, positions)
	if gotSel.Len() != wantSel.Len() || gotSel.Columns() != wantSel.Columns() {
		t.Fatalf("SelectInto shape mismatch: got (%d,%d) want (%d,%d)", gotSel.Len(), gotSel.Columns(), wantSel.Len(), wantSel.Columns())
	}
	for row := range wantSel.Len() {
		for col := range wantSel.Columns() {
			if !reflect.DeepEqual(gotSel.Cell(row, col), wantSel.Cell(row, col)) {
				t.Fatalf("SelectInto (%d,%d) mismatch", row, col)
			}
		}
	}

	// Warm zero-alloc gate on SelectInto.
	if allocs := testing.AllocsPerRun(200, func() {
		gotSel.SelectInto(&src, positions)
	}); allocs != 0 {
		t.Fatalf("SelectInto allocs=%v, want 0", allocs)
	}

	// Verify DropColumn(0), DropColumn(last), and DropColumnInto parity + 0 allocs warm.
	var dropDst Rows
	for _, col := range []int{0, 1, 2, 3} {
		want := src.DropColumn(col)
		dropDst.DropColumnInto(&src, col)
		if dropDst.Len() != want.Len() || dropDst.Columns() != want.Columns() {
			t.Fatalf("DropColumnInto(%d) shape mismatch", col)
		}
		for row := range want.Len() {
			for c := range want.Columns() {
				if !reflect.DeepEqual(dropDst.Cell(row, c), want.Cell(row, c)) {
					t.Fatalf("DropColumnInto(%d) cell (%d,%d) mismatch", col, row, c)
				}
			}
		}
		// Ensure full-slice isolation for DropColumn(0) and DropColumn(last).
		if col == 0 || col == 3 {
			if allocs := testing.AllocsPerRun(200, func() {
				d := src.DropColumn(col)
				if d.Columns() != 3 {
					t.Fatal("bad cols")
				}
			}); allocs != 0 {
				t.Fatalf("DropColumn(%d) allocs=%v, want 0", col, allocs)
			}
		}
		if allocs := testing.AllocsPerRun(200, func() {
			dropDst.DropColumnInto(&src, col)
		}); allocs != 0 {
			t.Fatalf("DropColumnInto(%d) allocs=%v, want 0", col, allocs)
		}
	}

	// Verify safe in-place DropColumnInto (r == src).
	inplace := src.Clone()
	wantMid := src.DropColumn(1)
	inplace.DropColumnInto(&inplace, 1)
	if inplace.Columns() != wantMid.Columns() || inplace.Len() != wantMid.Len() {
		t.Fatal("in-place DropColumnInto shape mismatch")
	}
	for row := range wantMid.Len() {
		for c := range wantMid.Columns() {
			if !reflect.DeepEqual(inplace.Cell(row, c), wantMid.Cell(row, c)) {
				t.Fatalf("in-place DropColumnInto cell (%d,%d) mismatch", row, c)
			}
		}
	}
}

func BenchmarkRowsSelectAndDrop(b *testing.B) {
	src := NewRows(4, 128)
	positions := make([]int, 128)
	for i := range 128 {
		src.AppendRow(
			mustCell(b, fmt.Sprint(i)),
			mustCell(b, `"doc"`),
			mustCell(b, fmt.Sprint(i*2)),
			mustCell(b, fmt.Sprint(i*3)),
		)
		positions[i] = 127 - i
	}
	b.Run("SelectAlloc", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out := src.Select(positions)
			if out.Len() != 128 {
				b.Fatal("bad")
			}
		}
	})
	var dst Rows
	dst.SelectInto(&src, positions)
	b.Run("SelectInto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst.SelectInto(&src, positions)
		}
	})
	b.Run("DropMiddleAlloc", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out := src.DropColumn(1)
			if out.Columns() != 3 {
				b.Fatal("bad")
			}
		}
	})
	b.Run("DropLastZeroAlloc", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out := src.DropColumn(3)
			if out.Columns() != 3 {
				b.Fatal("bad")
			}
		}
	})
	var dropDst Rows
	dropDst.DropColumnInto(&src, 1)
	b.Run("DropMiddleInto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dropDst.DropColumnInto(&src, 1)
		}
	})
}
