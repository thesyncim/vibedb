package columnbatch

import "testing"

func TestPooledSelectionLifetime(t *testing.T) {
	b := GetBatch()
	if b.Sel != nil {
		t.Fatal("unexpected selection storage")
	}
	b.Rows = 4
	selection := [2]uint16{1, 3}
	b.SetSel(selection[:])
	if b.NumActiveRows() != 2 || &b.ActiveSel()[0] != &selection[0] {
		t.Fatal("selection was not borrowed")
	}
	b.ClearSel()
	if b.NumActiveRows() != 4 || b.ActiveSel() != nil || b.Sel != nil {
		t.Fatal("selection still active")
	}
	b.SetSel(selection[:])
	b.Reset()
	if b.Sel != nil {
		t.Fatal("reset retained selection")
	}
	b.SetSel(selection[:])
	PutBatch(b)
	next := GetBatch()
	defer PutBatch(next)
	if next.Sel != nil || next.HasSel || next.Rows != 0 {
		t.Fatal("selection escaped to next user")
	}
}

func BenchmarkColdColumnarBatch(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		batch := batchPool.New().(*Batch)
		if batch.NumActiveRows() != 0 {
			b.Fatal("nonempty batch")
		}
	}
}
