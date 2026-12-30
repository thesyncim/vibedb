//go:build !noext

package driver

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDriverRCUZeroAllocs(t *testing.T) {
	rr := newRangeRegistry()
	re := &rangeIndexEntry{meta: rangeIndexMeta{Kind: "gist", Table: "orders", Name: "idx_orders_span", RangeColumn: "/span"}}
	rr.addEntry(re)

	hr := newHNSWRegistry()
	he := &hnswIndexEntry{meta: hnswIndexMeta{Table: "docs", Name: "idx_docs_vec", ColumnPath: "/vec"}}
	hr.addEntryLocked(he)

	pr := newPGFTSRegistry()
	pe := &pgftsIndexEntry{meta: pgftsIndexMeta{Table: "posts", Name: "idx_posts_fts", ColumnPath: "/body"}}
	pr.addEntry(pe)

	ctx := context.Background()
	rbac := NewMemoryRBACStore()
	if _, err := rbac.SaveCAS(ctx, 0, RBACCatalogSnapshot{Generation: 1}); err != nil {
		t.Fatalf("rbac SaveCAS: %v", err)
	}
	emptyRBAC := NewMemoryRBACStore()
	emptyRR := newRangeRegistry()
	emptyHR := newHNSWRegistry()
	emptyPR := newPGFTSRegistry()

	if a := testing.AllocsPerRun(100, func() {
		if !rr.hasIndexName("idx_orders_span") || !rr.hasTableEntries("orders") {
			t.Fatal("range miss")
		}
		if rr.tableEntries("orders").len() != 1 || rr.lookupGiST("orders", "/span") != re {
			t.Fatal("range lookup mismatch")
		}
		if emptyRR.hasTableEntries("orders") {
			t.Fatal("empty range hit")
		}
		if !hr.hasTableIndexes("docs") || hr.tableEntries("docs").len() != 1 || hr.lookupForQuery("docs", "/vec", 0) != he {
			t.Fatal("hnsw lookup mismatch")
		}
		if emptyHR.hasTableIndexes("docs") {
			t.Fatal("empty hnsw hit")
		}
		if !pr.hasIndexName("idx_posts_fts") || !pr.hasTableIndexes("posts") || pr.tableEntries("posts").len() != 1 || pr.lookup("posts", "/body") != pe {
			t.Fatal("pgfts lookup mismatch")
		}
		if emptyPR.hasTableIndexes("posts") {
			t.Fatal("empty pgfts hit")
		}
		if g, err := rbac.Generation(ctx); err != nil || g != 1 {
			t.Fatalf("rbac gen=%d err=%v", g, err)
		}
		if g, err := emptyRBAC.Generation(ctx); err != nil || g != 0 {
			t.Fatalf("empty rbac gen=%d err=%v", g, err)
		}
	}); a != 0 {
		t.Fatalf("Driver RCU warm lookups allocated %.2f times, want 0", a)
	}
}

func TestDriverRCUConcurrentStress(t *testing.T) {
	rr := newRangeRegistry()
	hr := newHNSWRegistry()
	pr := newPGFTSRegistry()
	rbac := NewMemoryRBACStore()

	var done atomic.Bool
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				_ = rr.hasTableEntries("orders")
				_ = rr.tableEntries("orders")
				_ = rr.lookupGiST("orders", "/span")
				_ = hr.hasTableIndexes("docs")
				_ = hr.tableEntries("docs")
				_ = hr.lookupForQuery("docs", "/vec", 0)
				_ = pr.hasTableIndexes("posts")
				_ = pr.tableEntries("posts")
				_ = pr.lookup("posts", "/body")
				_, _ = rbac.Generation(context.Background())
				_, _ = rbac.Load(context.Background())
			}
		}()
	}
	for i := range 100 {
		re := &rangeIndexEntry{meta: rangeIndexMeta{Kind: "gist", Table: "orders", Name: "idx_r", RangeColumn: "/span"}}
		rr.addEntry(re)
		rr.removeByKey(rangeRegistryKey(re.meta))

		he := &hnswIndexEntry{meta: hnswIndexMeta{Table: "docs", Name: "idx_h", ColumnPath: "/vec"}}
		hr.addEntryLocked(he)
		hr.removeEntryLocked("idx_h")

		pe := &pgftsIndexEntry{meta: pgftsIndexMeta{Table: "posts", Name: "idx_p", ColumnPath: "/body"}}
		pr.addEntry(pe)
		pr.removeEntry("idx_p")

		if _, err := rbac.SaveCAS(context.Background(), uint64(i), RBACCatalogSnapshot{Generation: uint64(i + 1)}); err != nil {
			t.Fatalf("rbac SaveCAS %d: %v", i, err)
		}
	}
	done.Store(true)
	wg.Wait()
}

func BenchmarkDriverRCURegistriesParallel(b *testing.B) {
	rr := newRangeRegistry()
	rr.addEntry(&rangeIndexEntry{meta: rangeIndexMeta{Kind: "gist", Table: "orders", Name: "idx_r", RangeColumn: "/span"}})
	hr := newHNSWRegistry()
	hr.addEntryLocked(&hnswIndexEntry{meta: hnswIndexMeta{Table: "docs", Name: "idx_h", ColumnPath: "/vec"}})
	pr := newPGFTSRegistry()
	pr.addEntry(&pgftsIndexEntry{meta: pgftsIndexMeta{Table: "posts", Name: "idx_p", ColumnPath: "/body"}})
	ctx := context.Background()
	rbac := NewMemoryRBACStore()
	if _, err := rbac.SaveCAS(ctx, 0, RBACCatalogSnapshot{Generation: 1}); err != nil {
		b.Fatalf("rbac SaveCAS: %v", err)
	}

	b.Run("Range/LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				rr.mu.RLock()
				sink += rr.tableEntriesLocked("orders").len()
				rr.mu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Range/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				sink += rr.tableEntries("orders").len()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("HNSW/LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				hr.mu.RLock()
				sink += hr.tableEntriesLocked("docs").len()
				hr.mu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("HNSW/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				sink += hr.tableEntries("docs").len()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("PGFTS/LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				pr.mu.RLock()
				sink += pr.tableEntriesLocked("posts").len()
				pr.mu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("PGFTS/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				sink += pr.tableEntries("posts").len()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("RBACGen/LegacyRWMutex", func(b *testing.B) {
		var legacyMu sync.RWMutex
		legacySnap, _ := rbac.Load(ctx)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			for pb.Next() {
				legacyMu.RLock()
				sink += legacySnap.Generation + 1
				legacyMu.RUnlock()
			}
			_ = sink
		})
	})
	b.Run("RBACGen/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			for pb.Next() {
				g, _ := rbac.Generation(ctx)
				sink += g + 1
			}
			_ = sink
		})
	})
}
