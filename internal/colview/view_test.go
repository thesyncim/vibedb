package colview

import (
	"bytes"
	"errors"
	"testing"
)

func TestColViewAccessorsAndNulls(t *testing.T) {
	ints := []int64{10, 20, 30, 40}
	floats := []float64{1.5, 2.5, 3.5, 4.5}
	bools := []bool{true, false, true, false}
	dict := [][]byte{[]byte("alpha"), []byte("beta")}
	codes := []uint32{0, 1, 0, 99} // row 3 has out-of-range dict code
	nulls := []uint64{1 << 1}      // row 1 is NULL

	cols := []ColView{
		{Name: "id", Kind: ColInt64, RowCount: 4, Ints: ints, Nulls: nulls},
		{Name: "score", Kind: ColFloat64, RowCount: 4, Floats: floats},
		{Name: "active", Kind: ColBool, RowCount: 4, Bools: bools, Nulls: nulls},
		{Name: "tag", Kind: ColDictText, RowCount: 4, DictCodes: codes, Dict: dict},
	}
	tv := NewTableView(cols, 4)
	if err := tv.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	if tv.Len() != 4 || tv.NumCols() != 4 {
		t.Fatalf("unexpected shape: rows=%d cols=%d", tv.Len(), tv.NumCols())
	}
	if got := tv.FindCol("score"); got != 1 {
		t.Fatalf("FindCol(score)=%d, want 1", got)
	}
	if got := tv.FindCol("missing"); got != -1 {
		t.Fatalf("FindCol(missing)=%d, want -1", got)
	}
	if tv.Kind(0) != ColInt64 || tv.Kind(1) != ColFloat64 || tv.Kind(2) != ColBool || tv.Kind(3) != ColDictText || tv.Kind(9) != ColInvalid {
		t.Fatalf("unexpected kinds")
	}
	if tv.Kind(0).String() != "int64" || tv.Kind(1).String() != "float64" || tv.Kind(2).String() != "bool" || tv.Kind(3).String() != "dict_text" || ColInvalid.String() != "invalid" {
		t.Fatalf("unexpected kind strings")
	}
	if tv.ColName(2) != "active" || tv.ColName(-1) != "" || tv.ColName(4) != "" {
		t.Fatalf("unexpected ColName results")
	}
	if !tv.IsNull(0, 1) || tv.IsNull(0, 0) || !tv.IsNull(0, -1) || !tv.IsNull(0, 4) || !tv.IsNull(9, 0) {
		t.Fatalf("unexpected IsNull results")
	}
	if !HasAnyNull(tv.NullBitmap(0), 4) || HasAnyNull(tv.NullBitmap(1), 4) || HasAnyNull([]uint64{1 << 4}, 4) {
		t.Fatalf("unexpected HasAnyNull results")
	}
	if v, ok := tv.Int64(0, 0); !ok || v != 10 {
		t.Fatalf("Int64(0,0)=(%d,%v), want (10,true)", v, ok)
	}
	if _, ok := tv.Int64(0, 1); ok {
		t.Fatalf("Int64(0,1) should be null")
	}
	if _, ok := tv.Int64(1, 0); ok {
		t.Fatalf("Int64 on float col should fail")
	}
	if v, ok := tv.Float64(1, 2); !ok || v != 3.5 {
		t.Fatalf("Float64(1,2)=(%v,%v), want (3.5,true)", v, ok)
	}
	if v, ok := tv.Bool(2, 0); !ok || !v {
		t.Fatalf("Bool(2,0)=(%v,%v), want (true,true)", v, ok)
	}
	if _, ok := tv.Bool(2, 1); ok {
		t.Fatalf("Bool(2,1) should be null")
	}
	if b, ok := tv.DictBytes(3, 1); !ok || !bytes.Equal(b, []byte("beta")) {
		t.Fatalf("DictBytes(3,1)=(%q,%v), want (beta,true)", b, ok)
	}
	if _, ok := tv.DictBytes(3, 3); ok {
		t.Fatalf("out-of-range dict code must fail closed")
	}
	if s, ok := tv.Int64Slice(0); !ok || len(s) != 4 || s[3] != 40 {
		t.Fatalf("Int64Slice(0) unexpected: %v %v", s, ok)
	}
	if s, ok := tv.Float64Slice(1); !ok || len(s) != 4 || s[0] != 1.5 {
		t.Fatalf("Float64Slice(1) unexpected: %v %v", s, ok)
	}
	if s, ok := tv.BoolSlice(2); !ok || len(s) != 4 || !s[2] {
		t.Fatalf("BoolSlice(2) unexpected: %v %v", s, ok)
	}
	if _, ok := tv.Int64Slice(1); ok {
		t.Fatalf("mismatched Int64Slice must return false")
	}
}

func TestColViewValidateErrors(t *testing.T) {
	if err := (ColView{Kind: ColInvalid, RowCount: 0}).Validate(); !errors.Is(err, ErrInvalidKind) {
		t.Fatalf("got %v, want ErrInvalidKind", err)
	}
	if err := (ColView{Kind: ColInt64, RowCount: -1}).Validate(); !errors.Is(err, ErrInvalidShape) {
		t.Fatalf("got %v, want ErrInvalidShape", err)
	}
	if err := (ColView{Kind: ColInt64, RowCount: 4, Ints: make([]int64, 3)}).Validate(); !errors.Is(err, ErrInvalidShape) {
		t.Fatalf("got %v, want ErrInvalidShape", err)
	}
	if err := (ColView{Kind: ColInt64, RowCount: 65, Ints: make([]int64, 65), Nulls: make([]uint64, 1)}).Validate(); !errors.Is(err, ErrInvalidNullBitmap) {
		t.Fatalf("got %v, want ErrInvalidNullBitmap", err)
	}
	tv := NewTableView([]ColView{{Kind: ColInt64, RowCount: 2, Ints: make([]int64, 2)}}, 3)
	if err := tv.Validate(); !errors.Is(err, ErrInvalidShape) {
		t.Fatalf("got %v, want ErrInvalidShape", err)
	}
	if NullBitmapWords(0) != 0 || NullBitmapWords(1) != 1 || NullBitmapWords(64) != 1 || NullBitmapWords(65) != 2 {
		t.Fatalf("unexpected NullBitmapWords results")
	}
}

func TestColViewZeroAllocWarm(t *testing.T) {
	ints := make([]int64, 256)
	for i := range ints {
		ints[i] = int64(i * 3)
	}
	cols := [1]ColView{{Name: "v", Kind: ColInt64, RowCount: len(ints), Ints: ints}}
	tv := NewTableView(cols[:], len(ints))
	var r TableReader = tv

	var sink int64
	allocsTV := testing.AllocsPerRun(1000, func() {
		var sum int64
		for i := range tv.Len() {
			if v, ok := tv.Int64(0, i); ok {
				sum += v
			}
		}
		sink = sum
	})
	allocsReader := testing.AllocsPerRun(1000, func() {
		var sum int64
		for i := range r.Len() {
			if v, ok := r.Int64(0, i); ok {
				sum += v
			}
		}
		sink = sum
	})
	if allocsTV != 0 || allocsReader != 0 || sink == 0 {
		t.Fatalf("expected 0 allocs warm (tv=%v reader=%v sink=%d)", allocsTV, allocsReader, sink)
	}
}

func BenchmarkColViewInt64Scan(b *testing.B) {
	ints := make([]int64, 1024)
	for i := range ints {
		ints[i] = int64(i)
	}
	cols := [1]ColView{{Name: "v", Kind: ColInt64, RowCount: len(ints), Ints: ints}}
	tv := NewTableView(cols[:], len(ints))
	b.ReportAllocs()
	var sink int64
	for b.Loop() {
		var sum int64
		for i := range tv.Len() {
			if v, ok := tv.Int64(0, i); ok {
				sum += v
			}
		}
		sink = sum
	}
	_ = sink
}
