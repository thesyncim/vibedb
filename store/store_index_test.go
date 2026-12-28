package store

import (
	"fmt"
	"runtime"
	"testing"
)

func buildBenchIndexTable(tb testing.TB, docs, chunkDocs, cardinality int) *Table {
	tb.Helper()
	builder, err := NewBuilder(Options{ChunkDocuments: chunkDocs})
	if err != nil {
		tb.Fatal(err)
	}
	for i := range docs {
		key := fmt.Sprintf("k%06d", i)
		val := fmt.Sprintf(`{"v":%d,"body":"alpha beta gamma doc%d"}`, i%cardinality, i%cardinality)
		if err := builder.Append([]byte(key), []byte(val)); err != nil {
			tb.Fatal(err)
		}
	}
	tbl, err := builder.Build()
	if err != nil {
		tb.Fatal(err)
	}
	return tbl
}

func BenchmarkStoreIndexBackfillFull(b *testing.B) {
	for _, tc := range []struct {
		name        string
		docs        int
		cardinality int
	}{
		{name: "high_card_4096", docs: 8192, cardinality: 4096},
		{name: "low_card_16", docs: 8192, cardinality: 16},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tbl := buildBenchIndexTable(b, tc.docs, 64, tc.cardinality)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				_ = tbl.DropIndex("v")
				if _, err := tbl.CreateIndex(IndexDefinition{Name: "v", Paths: []string{"/v"}}); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				info, err := tbl.BackfillIndex("v", 0)
				if err != nil {
					b.Fatal(err)
				}
				if info.State != IndexReady {
					b.Fatalf("state = %v, want IndexReady", info.State)
				}
			}
		})
	}
}

func BenchmarkStoreIndexBackfillChunked(b *testing.B) {
	for _, tc := range []struct {
		name        string
		docs        int
		cardinality int
		step        int
	}{
		{name: "high_card_4096_step16", docs: 8192, cardinality: 4096, step: 16},
		{name: "low_card_16_step16", docs: 8192, cardinality: 16, step: 16},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tbl := buildBenchIndexTable(b, tc.docs, 64, tc.cardinality)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				_ = tbl.DropIndex("v")
				if _, err := tbl.CreateIndex(IndexDefinition{Name: "v", Paths: []string{"/v"}}); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				for {
					info, err := tbl.BackfillIndex("v", tc.step)
					if err != nil {
						b.Fatal(err)
					}
					if info.State == IndexReady {
						break
					}
				}
			}
		})
	}
}

func BenchmarkStorePackedIndexFoldFromRoot(b *testing.B) {
	tbl := buildBenchIndexTable(b, 8192, 64, 2048)
	if _, err := tbl.CreateIndex(IndexDefinition{Name: "v", Paths: []string{"/v"}}); err != nil {
		b.Fatal(err)
	}
	// Backfill all but 1 chunk so b.root holds the complete posting HAMT.
	info, err := tbl.BackfillIndex("v", int(tbl.state.Load().ChunkCount)-1)
	if err != nil || info.State != IndexBuilding {
		b.Fatalf("setup backfill: info=%+v err=%v", info, err)
	}
	idx := tbl.indexByNameLocked("v")
	if idx == nil || idx.root == nil {
		b.Fatal("expected populated transient root")
	}
	root := idx.root
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		packed, err := root.packIndex()
		if err != nil {
			b.Fatal(err)
		}
		storePackedIndexSink ^= packed.fingerprints
		runtime.SetFinalizer(packed, nil)
		packed.release()
	}
}

func BenchmarkStoreIndexTinSegments(b *testing.B) {
	for _, segs := range []int{1, 4} {
		b.Run(fmt.Sprintf("segs=%d", segs), func(b *testing.B) {
			tbl := buildBenchIndexTable(b, 4096, 64, 256)
			if _, err := tbl.CreateIndex(IndexDefinition{Name: "body", Paths: []string{"/body"}, Kind: IndexTin}); err != nil {
				b.Fatal(err)
			}
			snap, _ := tbl.Snapshot()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				tbl.mu.Lock()
				clear(tbl.tinSegCache)
				tbl.tinSegCache = tbl.tinSegCache[:0]
				tbl.mu.Unlock()
				b.StartTimer()
				got, err := tbl.TinSegments(snap, "body", segs)
				if err != nil {
					b.Fatal(err)
				}
				storePackedIndexSink ^= uint64(len(got))
			}
		})
	}
}

func BenchmarkStoreIndexTinForPathHit(b *testing.B) {
	tbl := buildBenchIndexTable(b, 2048, 64, 128)
	if _, err := tbl.CreateIndex(IndexDefinition{Name: "body", Paths: []string{"/body"}, Kind: IndexTin}); err != nil {
		b.Fatal(err)
	}
	snap, _ := tbl.Snapshot()
	if _, err := tbl.TinIndexForPath(snap, "/body"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ix, err := tbl.TinIndexForPath(snap, "/body")
		if err != nil || ix == nil {
			b.Fatalf("TinIndexForPath: %v", err)
		}
	}
}

func BenchmarkStoreIndexTinSegmentsForPathHit(b *testing.B) {
	tbl := buildBenchIndexTable(b, 2048, 64, 128)
	if _, err := tbl.CreateIndex(IndexDefinition{Name: "body", Paths: []string{"/body"}, Kind: IndexTin}); err != nil {
		b.Fatal(err)
	}
	snap, _ := tbl.Snapshot()
	if _, err := tbl.TinSegmentsForPath(snap, "/body", 1); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		segs, err := tbl.TinSegmentsForPath(snap, "/body", 1)
		if err != nil || len(segs) != 1 {
			b.Fatalf("TinSegmentsForPath: %v", err)
		}
	}
}

func TestStoreIndexFlatBackfillMatchesReference(t *testing.T) {
	for _, tc := range []struct {
		name        string
		docs        int
		cardinality int
		step        int
	}{
		{name: "full_high_card", docs: 4096, cardinality: 2048, step: 0},
		{name: "full_low_card", docs: 4096, cardinality: 8, step: 0},
		{name: "chunked_high_card", docs: 4096, cardinality: 2048, step: 7},
		{name: "chunked_low_card", docs: 4096, cardinality: 8, step: 7},
		{name: "wide_posting_gt64_chunks", docs: 4608, cardinality: 1, step: 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := buildBenchIndexTable(t, tc.docs, 64, tc.cardinality)
			if _, err := tbl.CreateIndex(IndexDefinition{Name: "v", Paths: []string{"/v"}}); err != nil {
				t.Fatal(err)
			}
			for {
				info, err := tbl.BackfillIndex("v", tc.step)
				if err != nil {
					t.Fatal(err)
				}
				if info.State == IndexReady {
					break
				}
			}
			snap, _ := tbl.Snapshot()
			idx, ok := snap.exactIndex("v")
			if !ok || idx.base == nil || idx.root != nil {
				t.Fatalf("expected packed base with nil root, got base=%v root=%v", idx.base != nil, idx.root != nil)
			}
			var got []string
			total := 0
			for v := range tc.cardinality {
				needle := fmt.Appendf(nil, "%d", v)
				var err error
				got, err = snap.AppendIndexRawKeys(got[:0], "v", needle)
				if err != nil {
					t.Fatalf("lookup %d: %v", v, err)
				}
				want := tc.docs / tc.cardinality
				if len(got) != want {
					t.Fatalf("value %d count = %d, want %d", v, len(got), want)
				}
				for i := 1; i < len(got); i++ {
					if got[i-1] >= got[i] {
						t.Fatalf("value %d keys not sorted at %d: %q >= %q", v, i, got[i-1], got[i])
					}
				}
				total += len(got)
			}
			if total != tc.docs {
				t.Fatalf("total indexed = %d, want %d", total, tc.docs)
			}
		})
	}
}

func TestStoreIndexPackedFromRootMatchesPendingMap(t *testing.T) {
	tbl := buildBenchIndexTable(t, 5120, 64, 16)
	if _, err := tbl.CreateIndex(IndexDefinition{Name: "v", Paths: []string{"/v"}}); err != nil {
		t.Fatal(err)
	}
	info, err := tbl.BackfillIndex("v", int(tbl.state.Load().ChunkCount)-1)
	if err != nil || info.State != IndexBuilding {
		t.Fatalf("setup backfill: info=%+v err=%v", info, err)
	}
	root := tbl.indexByNameLocked("v").root
	ref, err := newStorePackedIndex(root.pending())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		runtime.SetFinalizer(ref, nil)
		ref.release()
	}()
	got, err := root.packIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		runtime.SetFinalizer(got, nil)
		got.release()
	}()
	if len(got.refs) != len(ref.refs) || got.chunkWords != ref.chunkWords || got.candidateRows != ref.candidateRows {
		t.Fatalf("mismatch refs=%d/%d words=%d/%d rows=%d/%d",
			len(got.refs), len(ref.refs), got.chunkWords, ref.chunkWords, got.candidateRows, ref.candidateRows)
	}
	for i := range ref.refs {
		if got.refs[i].hash != ref.refs[i].hash {
			t.Fatalf("ref[%d].hash = %#x, want %#x", i, got.refs[i].hash, ref.refs[i].hash)
		}
		var a, b []storeIndexChunkMask
		ref.each(ref.refs[i].hash, func(c uint32, m uint64) bool {
			a = append(a, storeIndexChunkMask{chunk: c, mask: m})
			return true
		})
		got.each(got.refs[i].hash, func(c uint32, m uint64) bool {
			b = append(b, storeIndexChunkMask{chunk: c, mask: m})
			return true
		})
		if len(a) != len(b) {
			t.Fatalf("hash %#x len = %d, want %d", ref.refs[i].hash, len(b), len(a))
		}
		for j := range a {
			if a[j] != b[j] {
				t.Fatalf("hash %#x[%d] = %+v, want %+v", ref.refs[i].hash, j, b[j], a[j])
			}
		}
	}
}

func TestStoreIndexHotPathsZeroAllocs(t *testing.T) {
	tbl := buildBenchIndexTable(t, 2048, 64, 128)
	if _, err := tbl.CreateIndex(IndexDefinition{Name: "v", Paths: []string{"/v"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.BackfillIndex("v", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.CreateIndex(IndexDefinition{Name: "body", Paths: []string{"/body"}, Kind: IndexTin}); err != nil {
		t.Fatal(err)
	}
	snap, _ := tbl.Snapshot()
	if _, err := tbl.TinIndexForPath(snap, "/body"); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.TinSegmentsForPath(snap, "/body", 1); err != nil {
		t.Fatal(err)
	}
	needle := []byte("7")
	dst := make([]string, 0, 32)
	var err error
	dst, err = snap.AppendIndexRawKeys(dst[:0], "v", needle)
	if err != nil || len(dst) != 16 {
		t.Fatalf("warmup lookup = (%d, %v)", len(dst), err)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		dst, err = snap.AppendIndexRawKeys(dst[:0], "v", needle)
		if err != nil || len(dst) != 16 {
			panic("unexpected lookup result")
		}
	}); allocs != 0 {
		t.Fatalf("AppendIndexRawKeys allocs = %g, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		ix, err := tbl.TinIndexForPath(snap, "/body")
		if err != nil || ix == nil {
			panic("unexpected tin lookup")
		}
	}); allocs != 0 {
		t.Fatalf("TinIndexForPath hit allocs = %g, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		segs, err := tbl.TinSegmentsForPath(snap, "/body", 1)
		if err != nil || len(segs) != 1 {
			panic("unexpected tin segments lookup")
		}
	}); allocs != 0 {
		t.Fatalf("TinSegmentsForPath hit allocs = %g, want 0", allocs)
	}
}

func TestStoreIndexTinSegmentsSingleAndMultiMatch(t *testing.T) {
	tbl := buildBenchIndexTable(t, 1024, 64, 64)
	if _, err := tbl.CreateIndex(IndexDefinition{Name: "body", Paths: []string{"/body"}, Kind: IndexTin}); err != nil {
		t.Fatal(err)
	}
	snap, _ := tbl.Snapshot()
	s1, err := tbl.TinSegmentsForPath(snap, "/body", 1)
	if err != nil || len(s1) != 1 {
		t.Fatalf("segs=1: len=%d err=%v", len(s1), err)
	}
	s4, err := tbl.TinSegmentsForPath(snap, "/body", 4)
	if err != nil || len(s4) != 4 {
		t.Fatalf("segs=4: len=%d err=%v", len(s4), err)
	}
	single, err := tbl.TinIndexForPath(snap, "/body")
	if err != nil {
		t.Fatal(err)
	}
	if s1[0].Docs() != single.Docs() {
		t.Fatalf("segs=1 docs=%d != single=%d", s1[0].Docs(), single.Docs())
	}
	sum := 0
	for _, seg := range s4 {
		sum += seg.Docs()
	}
	if sum != single.Docs() {
		t.Fatalf("segs=4 sum docs=%d != single=%d", sum, single.Docs())
	}
	if _, err := tbl.TinSegmentsForPath(snap, "/body", 0); err == nil {
		t.Fatal("expected error for n=0")
	}
}
