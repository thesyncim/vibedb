//go:build !noext

package driver

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
)

func TestDriverRCU2ZeroAllocs(t *testing.T) {
	var db database
	db.installSequence("orders_id_seq", sequence.State{
		Start: 1, Increment: 1, MinValue: 1, MaxValue: 1_000_000, Cache: 1,
	})
	var emptyDB database

	var pc procedureCatalog
	proc := Procedure{spec: sqlfunc.FuncSpec{Name: "do_work"}}
	pc.snap.Store(buildProcedureSnap([]Procedure{proc}, 1))
	pc.generation.Store(1)

	tr := newTrgmRegistry()
	te := &trgmIndexEntry{meta: trgmIndexMeta{Table: "docs", Name: "idx_docs_trgm", ColumnPath: "/body"}}
	tr.addEntry(te)
	emptyTR := newTrgmRegistry()

	sr := newSparseRegistry()
	se := &sparseIndexEntry{meta: sparseIndexMeta{Table: "docs", Name: "idx_docs_sparse", ColumnPath: "/vec"}}
	sr.addEntry(se)
	emptySR := newSparseRegistry()

	if a := testing.AllocsPerRun(100, func() {
		if db.sequence("orders_id_seq") == nil {
			t.Fatal("sequence miss")
		}
		if emptyDB.sequence("orders_id_seq") != nil {
			t.Fatal("empty sequence hit")
		}
		gotProc, gen, ok := pc.lookup("do_work")
		if !ok || gen != 1 || gotProc == nil || gotProc.spec.Name != proc.spec.Name {
			t.Fatalf("procedure lookup mismatch: ok=%v gen=%d", ok, gen)
		}
		if !tr.hasIndexName("idx_docs_trgm") || !tr.hasTableIndexes("docs") || tr.tableEntries("docs").len() != 1 || tr.lookup("docs", "/body") != te {
			t.Fatal("trgm lookup mismatch")
		}
		if emptyTR.hasTableIndexes("docs") {
			t.Fatal("empty trgm hit")
		}
		if !sr.hasIndexName("idx_docs_sparse") || !sr.hasTableIndexes("docs") || sr.tableEntries("docs").len() != 1 || sr.lookup("docs", "/vec") != se {
			t.Fatal("sparse lookup mismatch")
		}
		if emptySR.hasTableIndexes("docs") {
			t.Fatal("empty sparse hit")
		}
	}); a != 0 {
		t.Fatalf("Driver RCU2 warm lookups allocated %.2f times, want 0", a)
	}
}

func TestDriverRCU2ConcurrentStress(t *testing.T) {
	var db database
	db.installSequence("s0", sequence.State{
		Start: 1, Increment: 1, MinValue: 1, MaxValue: 1_000_000, Cache: 1,
	})
	var pc procedureCatalog
	pc.snap.Store(buildProcedureSnap([]Procedure{{spec: sqlfunc.FuncSpec{Name: "p"}}}, 1))
	pc.generation.Store(1)

	tr := newTrgmRegistry()
	sr := newSparseRegistry()

	var done atomic.Bool
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				_ = db.sequence("s0")
				_, _, _ = pc.lookup("p")
				_ = tr.hasTableIndexes("docs")
				_ = tr.tableEntries("docs")
				_ = tr.lookup("docs", "/body")
				_ = sr.hasTableIndexes("docs")
				_ = sr.tableEntries("docs")
				_ = sr.lookup("docs", "/vec")
			}
		}()
	}
	for i := range 100 {
		db.installSequence("s0", sequence.State{
			Start: 1, Increment: 1, MinValue: 1, MaxValue: 1_000_000, Cache: 1, Version: uint64(i + 1),
		})
		_ = db.retireSequences([]string{"s0"})

		next := []Procedure{{spec: sqlfunc.FuncSpec{Name: "p"}}}
		pc.mu.Lock()
		nextGen := pc.generation.Load() + 1
		pc.snap.Store(buildProcedureSnap(next, nextGen))
		pc.generation.Store(nextGen)
		pc.mu.Unlock()

		te := &trgmIndexEntry{meta: trgmIndexMeta{Table: "docs", Name: "idx_t", ColumnPath: "/body"}}
		tr.addEntry(te)
		tr.removeEntry("idx_t")

		se := &sparseIndexEntry{meta: sparseIndexMeta{Table: "docs", Name: "idx_s", ColumnPath: "/vec"}}
		sr.addEntry(se)
		sr.removeEntry("idx_s")
	}
	done.Store(true)
	wg.Wait()
}

func BenchmarkDriverRCU2RegistriesParallel(b *testing.B) {
	var db database
	db.installSequence("orders_id_seq", sequence.State{
		Start: 1, Increment: 1, MinValue: 1, MaxValue: 1_000_000, Cache: 1,
	})
	var pc procedureCatalog
	legacyProc := &Procedure{spec: sqlfunc.FuncSpec{Name: "do_work"}}
	legacyProcs := map[string]*Procedure{"do_work": legacyProc}
	pc.snap.Store(buildProcedureSnap([]Procedure{*legacyProc}, 1))
	pc.generation.Store(1)

	tr := newTrgmRegistry()
	tr.addEntry(&trgmIndexEntry{meta: trgmIndexMeta{Table: "docs", Name: "idx_t", ColumnPath: "/body"}})
	sr := newSparseRegistry()
	sr.addEntry(&sparseIndexEntry{meta: sparseIndexMeta{Table: "docs", Name: "idx_s", ColumnPath: "/vec"}})

	b.Run("Sequence/LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				db.seqMu.RLock()
				if v, _ := db.sequences.GetString("orders_id_seq"); v != nil {
					sink++
				}
				db.seqMu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Sequence/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				if db.sequence("orders_id_seq") != nil {
					sink++
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Procedure/LegacyMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				pc.mu.Lock()
				if legacyProcs["do_work"] != nil {
					sink++
				}
				_ = pc.generation.Load()
				pc.mu.Unlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Procedure/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				if def, _, ok := pc.lookup("do_work"); ok && def != nil {
					sink++
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Trgm/LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				tr.mu.RLock()
				sink += tr.tableEntriesLocked("docs").len()
				tr.mu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Trgm/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				sink += tr.tableEntries("docs").len()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Sparse/LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				sr.mu.RLock()
				sink += sr.tableEntriesLocked("docs").len()
				sr.mu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
	b.Run("Sparse/RCU", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int
			iters := 0
			for pb.Next() {
				iters++
				sink += sr.tableEntries("docs").len()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
}
