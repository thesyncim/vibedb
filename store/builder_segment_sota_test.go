package store

import (
	"slices"
	"testing"
)

func TestSegmentPostingsAppendWhereExistsZeroAllocsAndParity(t *testing.T) {
	seg := Segment{ShapeTapes: true, Postings: true}
	for range 256 {
		if _, err := seg.Append([]byte(`{"kind":"a","tenant":"t1","n":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	// Promote ordinal 0 via Builder's retroactive promotion path.
	seg.postings.promoteShapeDoc(seg.ShapeTapeRefAt(1).Rec, 0)
	got := seg.AppendWhereExists(make([]int, 0, 512), "kind")
	if len(got) != 256 {
		t.Fatalf("WhereExists len = %d, want 256", len(got))
	}
	if !slices.IsSorted(got) {
		t.Fatal("WhereExists result not sorted")
	}
	dst := make([]int, 0, 512)
	if n := testing.AllocsPerRun(50, func() {
		dst = seg.AppendWhereExists(dst[:0], "kind")
		if len(dst) != 256 {
			t.Fatalf("got %d", len(dst))
		}
	}); n != 0 {
		t.Fatalf("AppendWhereExists allocs/run = %.2f, want 0", n)
	}
}

func TestNormalizeWriteTablesTwoTablesZeroAllocs(t *testing.T) {
	db := &Database{}
	tb, err := db.CreateTable("b", Options{})
	if err != nil {
		t.Fatal(err)
	}
	ta, err := db.CreateTable("a", Options{})
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]*Table, 0, 4)
	in := []*Table{tb, ta}
	if n := testing.AllocsPerRun(100, func() {
		out, err := orderTxnTableRefs(dst[:0], in)
		if err != nil || len(out) != 2 || out[0] != ta || out[1] != tb {
			t.Fatalf("orderTxnTableRefs = %v, %v", out, err)
		}
	}); n != 0 {
		t.Fatalf("orderTxnTableRefs(2) allocs/run = %.2f, want 0", n)
	}
}
