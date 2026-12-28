package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

type lane30fSinkVisitor struct {
	rows int
	sum  int64
}

func (v *lane30fSinkVisitor) VisitFieldBlock(block *FieldBlock, first, last int) bool {
	for r := first; r < last; r++ {
		v.sum += block.Value(0, r).IntVal
		v.rows++
	}
	return true
}

func (v *lane30fSinkVisitor) VisitFields(fields []PointFieldValue) bool {
	v.sum += fields[0].IntVal
	v.rows++
	return true
}

func lane30fBuildRangeTable(tb testing.TB, n int, skipIndexes []string) *Table {
	tb.Helper()
	f, err := os.Create(filepath.Join(tb.TempDir(), "lane30f.vjc"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = f.Close() })
	src := &store.Table{}
	for i := range n {
		k := fmt.Appendf(nil, "r%06d", i)
		doc := fmt.Appendf(nil, `{"id":%d,"group":%d,"score":%d,"msg":"item_%06d","version":0}`, i, i%20, (i*17)%10000, i)
		if _, err := src.Put(k, doc); err != nil {
			tb.Fatal(err)
		}
	}
	opts := Options{
		Durability:  DurabilityAsyncVisible,
		SkipIndexes: skipIndexes,
	}
	if _, err := CreateFromPrimary(src, f, opts); err != nil {
		tb.Fatal(err)
	}
	tbl, err := Open(f, opts)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })
	return tbl
}

func lane30fAllLiveMasks(tb testing.TB, tbl *Table, snap *Snapshot) []store.Mask {
	tb.Helper()
	router := snap.primaryRouter
	n := router.Len()
	var masks []store.Mask
	for rank := range n {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			continue
		}
		lease, err := router.AcquireLeaf(tbl.cache, route)
		if err != nil {
			tb.Fatal(err)
		}
		stripe, ok := lease.CompactPrimaryStripe(snap.state.root.StoreID, route.Bucket)
		if !ok {
			lease.Release()
			continue
		}
		var words [4]uint64
		for r := range stripe.Len() {
			if slot, ok := stripe.PostingSlot(r); ok {
				words[slot>>6] |= uint64(1) << (slot & 63)
			}
		}
		lease.Release()
		for q := range 4 {
			masks = append(masks, store.Mask{
				Chunk: uint32(route.Bucket)<<2 | uint32(q),
				Bits:  words[q],
			})
		}
	}
	return masks
}

func BenchmarkLane30FRangeProjectCleanMultiLeaf(b *testing.B) {
	tbl := lane30fBuildRangeTable(b, 32768, nil)
	low, high := []byte("r002000"), []byte("r030000")
	keys := []string{"id", "version"}
	var scratch FieldRangeScratch
	var sink lane30fSinkVisitor
	if !tbl.ProjectRangeFields(low, high, -1, keys, &scratch, &sink) || sink.rows != 28000 {
		b.Fatalf("warmup rows=%d, want 28000", sink.rows)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sink.rows, sink.sum = 0, 0
		if !tbl.ProjectRangeFields(low, high, -1, keys, &scratch, &sink) {
			b.Fatal("ProjectRangeFields declined")
		}
	}
}

func BenchmarkLane30FRangeProjectCleanSmallLimit(b *testing.B) {
	tbl := lane30fBuildRangeTable(b, 32768, nil)
	low, high := []byte("r002000"), []byte("r030000")
	keys := []string{"id", "version"}
	var scratch FieldRangeScratch
	var sink lane30fSinkVisitor
	if !tbl.ProjectRangeFields(low, high, 10, keys, &scratch, &sink) || sink.rows != 10 {
		b.Fatalf("warmup rows=%d, want 10", sink.rows)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sink.rows, sink.sum = 0, 0
		if !tbl.ProjectRangeFields(low, high, 10, keys, &scratch, &sink) {
			b.Fatal("ProjectRangeFields declined")
		}
	}
}

func lane30fBuildIndexedTable(tb testing.TB, n int) *Table {
	tb.Helper()
	f, err := os.Create(filepath.Join(tb.TempDir(), "lane30f_idx.vjc"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = f.Close() })
	src := &store.Table{}
	for i := range n {
		k := fmt.Appendf(nil, "r%06d", i)
		doc := fmt.Appendf(nil, `{"id":%d,"group":%d,"score":%d,"msg":"item_%06d","version":0}`, i, i%20, (i*17)%10000, i)
		if _, err := src.Put(k, doc); err != nil {
			tb.Fatal(err)
		}
	}
	opts := primaryExactOverlayTestOptions("/group")
	opts.Durability = DurabilityAsyncVisible
	if _, err := CreateFromPrimary(src, f, opts); err != nil {
		tb.Fatal(err)
	}
	tbl, err := Open(f, opts)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })
	return tbl
}

func BenchmarkLane30FMaskProjectBoundedAndZeroMasks(b *testing.B) {
	tbl := lane30fBuildIndexedTable(b, 32768)
	snap, err := tbl.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	allMasks := lane30fAllLiveMasks(b, tbl, snap)
	// Keep 1 set bit on every 4th mask, zero out the rest so zero-mask buckets exist.
	masks := make([]store.Mask, len(allMasks))
	copy(masks, allMasks)
	for i := range masks {
		if i%8 == 0 && masks[i].Bits != 0 {
			masks[i].Bits = masks[i].Bits & -masks[i].Bits
		} else {
			masks[i].Bits = 0
		}
	}
	lower, upper := []byte("r008000"), []byte("r024000")
	keys := []string{"id", "score"}
	var sc storeio.MaskProjectScratch
	var rawScratch []byte
	batchRows := 0
	onBatch := func(s *storeio.MaskProjectScratch) error {
		batchRows += s.RowCount()
		return nil
	}
	onRaw := func(_, _ []byte) error { return nil }
	rawScratch, err = snap.VisitMasksProjectedBounds(masks, keys, lower, upper, false, false, &sc, rawScratch, onBatch, onRaw)
	if err != nil {
		b.Fatal(err)
	}
	if batchRows == 0 {
		b.Fatal("expected projected rows > 0")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		batchRows = 0
		rawScratch, err = snap.VisitMasksProjectedBounds(masks, keys, lower, upper, false, false, &sc, rawScratch, onBatch, onRaw)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane30FDataSkippingScan(b *testing.B) {
	tbl := lane30fBuildRangeTable(b, 32768, []string{"/id"})
	snap, err := tbl.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	idx, err := vibejson.BuildIndex([]byte(`30000`), make([]vibejson.IndexEntry, 1))
	if err != nil {
		b.Fatal(err)
	}
	var filter DataSkippingFilter
	ok, err := snap.CompileDataSkippingFilter(&filter, []DataSkippingPredicate{
		{Path: "/id", Op: DataSkippingGreaterEqual, Value: idx},
	})
	if err != nil || !ok {
		b.Fatalf("compile ok=%v err=%v", ok, err)
	}
	var scratch []byte
	seen := 0
	fn := func(_, _ []byte) error {
		seen++
		return nil
	}
	scratch, err = snap.RangeDataSkippingRawBuffer(&filter, scratch, fn)
	if err != nil {
		b.Fatal(err)
	}
	if seen == 0 || seen >= 32768 || filter.Metrics().Stripes == 0 {
		b.Fatalf("unexpected skip metrics: seen=%d metrics=%+v", seen, filter.Metrics())
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		seen = 0
		scratch, err = snap.RangeDataSkippingRawBuffer(&filter, scratch, fn)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane30FDataSkippingCompileTextFromJSON(b *testing.B) {
	tbl := lane30fBuildRangeTable(b, 128, []string{"/msg"})
	snap, err := tbl.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	val, err := vibejson.BuildIndex([]byte(`"%item_0001%"`), make([]vibejson.IndexEntry, 1))
	if err != nil {
		b.Fatal(err)
	}
	preds := []DataSkippingPredicate{
		{Path: "/msg", Op: DataSkippingLike, Value: val},
	}
	var filter DataSkippingFilter
	if _, err := snap.CompileDataSkippingFilter(&filter, preds); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := snap.CompileDataSkippingFilter(&filter, preds); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane30FLateMatGroupByNoBenchAlloc(b *testing.B) {
	const rows = 262144
	_, snap := buildParallelLateMatTable(b, rows)
	gbQ := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("amount"), Op: storeio.LeafPredRangeInt, IntLo: 1000, LoIncl: true, IntHi: 100000, HiIncl: true},
		},
	}
	groupKey := storeio.LeafGroupKey{Key: []byte("country")}
	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggSumInt, Key: []byte("amount")},
		{Op: storeio.LeafAggMinInt, Key: []byte("amount")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("amount")},
	}
	var gs DurableGroupByScratch
	defer gs.Close()
	for _, w := range []int{1, 8} {
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			if _, _, err := snap.ExecuteLateMatGroupByWorkers(gbQ, groupKey, specs, &gs, w); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, _, err := snap.ExecuteLateMatGroupByWorkers(gbQ, groupKey, specs, &gs, w); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestLane30FZeroAllocTextCompileAndBounds(t *testing.T) {
	tbl := lane30fBuildRangeTable(t, 128, []string{"/msg"})
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	val, err := vibejson.BuildIndex([]byte(`"%item_0001%"`), make([]vibejson.IndexEntry, 1))
	if err != nil {
		t.Fatal(err)
	}
	preds := []DataSkippingPredicate{
		{Path: "/msg", Op: DataSkippingLike, Value: val},
	}
	var filter DataSkippingFilter
	if _, err := snap.CompileDataSkippingFilter(&filter, preds); err != nil {
		t.Fatal(err)
	}
	if got := alloctest.PerRun(100, func() {
		if _, err := snap.CompileDataSkippingFilter(&filter, preds); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Fatalf("CompileDataSkippingFilter text-from-JSON allocs = %v, want 0", got)
	}
}
