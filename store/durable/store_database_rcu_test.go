package durable

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestDatabaseRCUZeroAllocsAndStress(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := OpenDatabase(dir, DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const tables = 16
	names := make([]string, tables)
	for i := range tables {
		names[i] = fmt.Sprintf("tbl_%02d", i)
		if _, err := db.CreateTable(names[i], Options{}); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
	}
	// Warm gates: all 0 allocs/run warm.
	var namesDst [tables]string
	if a := alloctest.PerRun(100, func() {
		if _, ok := db.Table(names[7]); !ok {
			t.Fatal("Table miss")
		}
		if _, ok := db.Table("missing"); ok {
			t.Fatal("unexpected hit")
		}
		if db.Len() != tables {
			t.Fatal("bad Len")
		}
		if db.CloseCompleted() {
			t.Fatal("unexpected CloseCompleted")
		}
		got := db.Names(namesDst[:0])
		if len(got) != tables {
			t.Fatal("bad Names len")
		}
		_ = db.lookupTxnLog()
	}); a != 0 {
		_ = db.Close()
		t.Fatalf("Database RCU reads allocated %v times warm, want 0", a)
	}

	// Concurrent 16-goroutine lookup/All/Len + DDL (CreateTable/DropTable) stress.
	var done atomic.Bool
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			i := g
			for !done.Load() {
				i++
				_, _ = db.Table(names[i%tables])
				_, _ = db.Table("dynamic_tbl")
				_ = db.Len()
				_ = db.CloseCompleted()
				db.All(func(name string, _ *Table) bool { return name != "" })
				_ = db.lookupTxnLog()
			}
		}()
	}
	for round := range 5 {
		if _, err := db.CreateTable("dynamic_tbl", Options{}); err != nil {
			done.Store(true)
			wg.Wait()
			_ = db.Close()
			t.Fatalf("round %d CreateTable: %v", round, err)
		}
		if err := db.DropTable("dynamic_tbl"); err != nil {
			done.Store(true)
			wg.Wait()
			_ = db.Close()
			t.Fatalf("round %d DropTable: %v", round, err)
		}
	}
	done.Store(true)
	wg.Wait()

	// Exercise sharded TxnLog registry attach/lookup/detach.
	fakeLog := &TxnLog{}
	db.attachTxnLog(fakeLog)
	if got := db.lookupTxnLog(); got != fakeLog {
		_ = db.detachTxnLog()
		_ = db.Close()
		t.Fatalf("lookupTxnLog got %v, want %v", got, fakeLog)
	}
	if got := db.detachTxnLog(); got != fakeLog {
		_ = db.Close()
		t.Fatalf("detachTxnLog got %v, want %v", got, fakeLog)
	}
	if got := db.lookupTxnLog(); got != nil {
		_ = db.Close()
		t.Fatalf("expected nil after detach, got %v", got)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if !db.CloseCompleted() {
		t.Fatal("expected CloseCompleted after Close")
	}
	if _, ok := db.Table(names[0]); ok {
		t.Fatal("expected Table false after Close")
	}
}

func BenchmarkDatabaseTableLookupParallel(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "db")
	db, err := OpenDatabase(dir, DatabaseOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	const tables = 16
	names := make([]string, tables)
	for i := range tables {
		names[i] = fmt.Sprintf("tbl_%02d", i)
		if _, err := db.CreateTable(names[i], Options{}); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := int(seq.Add(1))
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i++
				db.mu.RLock()
				if db.state == databaseOpen {
					if idx, ok := db.collectionIdx.GetString(names[i%tables]); ok && !db.entries[idx].isDeleting() {
						sink++
					}
				}
				db.mu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("RCUTable", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := int(seq.Add(1))
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i++
				if _, ok := db.Table(names[i%tables]); ok {
					sink++
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("TxnRegistryLookup/LegacyMutex", func(b *testing.B) {
		mu := new(sync.Mutex)
		m := map[*Database]*TxnLog{db: {}}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				mu.Lock()
				if m[db] != nil {
					sink++
				}
				mu.Unlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("TxnRegistryLookup/RCUSharded", func(b *testing.B) {
		fake := &TxnLog{}
		db.attachTxnLog(fake)
		defer db.detachTxnLog()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				if db.lookupTxnLog() != nil {
					sink++
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
}
