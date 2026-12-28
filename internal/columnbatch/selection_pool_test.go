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
		batch := new(Batch)
		if batch.NumActiveRows() != 0 {
			b.Fatal("nonempty batch")
		}
	}
}

func TestBatchPoolDetachesHiddenViews(t *testing.T) {
	b := Batch{Cols: make([]Column, 3), Rows: 2}
	b.SetSel([]uint16{1})
	b.Cols[0].I64 = make([]int64, 2, 8)
	b.Cols[1].Name = "borrowed"
	b.Cols[1].ViewInt64(make([]int64, 2, 8), make([]uint64, 1, 4), true)
	b.Cols[2].ViewFloat64(make([]float64, 2, 8), nil, false)
	if cap(b.Cols[1].I64) != 2 || cap(b.Cols[1].Nulls) != 1 || cap(b.Cols[2].F64) != 2 {
		t.Fatal("views expose adjacent storage")
	}
	b.Cols = b.Cols[:1]
	if !b.resetForPool() || b.Sel != nil || b.HasSel || b.Rows != 0 || cap(b.Cols) != 3 {
		t.Fatal("unexpected batch reset")
	}
	cols := b.Cols[:3]
	if cols[1].Name != "" || cols[1].Nulls != nil || cols[1].I64 != nil || cols[2].F64 != nil {
		t.Fatal("pool retained hidden borrowed data")
	}
	if len(cols[0].I64) != 0 || cap(cols[0].I64) != 8 {
		t.Fatal("pool discarded a small owned buffer")
	}
	cols[2].Arena = make([]byte, batchPoolMaxBytes+1)
	b.resetForPool()
	if b.Cols != nil {
		t.Fatal("pool retained an oversized batch")
	}
}

func TestStripeEncoderPoolBoundsNestedScratch(t *testing.T) {
	large := make([]byte, stripeEncoderPoolMaxCap+1)
	e := StripeEncoder{
		fsst: &fsstEncoderScratch{sample: large},
		tpl: &tplEncoderScratch{
			slotI64: make([]int64, 1, 8),
			subEnc:  StripeEncoder{rawScratch: large},
			resCol:  Column{Arena: large},
		},
	}
	e.tpl.iCol.I64 = e.tpl.slotI64
	if !e.resetForPool() || e.fsst.sample != nil || e.tpl.resCol.Arena != nil || e.tpl.subEnc.rawScratch != nil {
		t.Fatal("pool retained oversized nested scratch")
	}
	if e.tpl.iCol.I64 != nil || len(e.tpl.slotI64) != 0 || cap(e.tpl.slotI64) != 8 {
		t.Fatal("template slot alias survived reset or its owner was discarded")
	}
}

func TestDecodeDetachesColumnView(t *testing.T) {
	vals := []int64{12, 13}
	nulls := []uint64{2}
	dst := Batch{Cols: make([]Column, 1)}
	dst.Cols[0].ViewInt64(vals, nulls, true)
	var src Batch
	src.ResetSchema(ColSpec{Type: TypeInt64})
	src.Cols[0].AppendInt64(8)
	src.Cols[0].AppendInt64(9)
	src.Rows = 2
	stripe, err := EncodeBatch(nil, &src)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeBatchInto(&dst, stripe); err != nil {
		t.Fatal(err)
	}
	if vals[0] != 12 || vals[1] != 13 || nulls[0] != 2 || dst.Cols[0].I64[0] != 8 {
		t.Fatal("decode reused a borrowed view")
	}
}
