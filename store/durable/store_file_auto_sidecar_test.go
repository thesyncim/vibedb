package durable

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func seedAutoSidecarTable(t testing.TB, tbl *Table, rows int) {
	t.Helper()
	countries := []string{"BR", "DE", "FR", "GB", "JP", "US"}
	statuses := []string{"ok", "ok_fast", "warn", "err"}
	rng := rand.New(rand.NewPCG(101, 202))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := at; i < end; i++ {
				doc := fmt.Appendf(nil,
					`{"id":%d,"amount":%d,"score":%d,"country":%q,"status":%q}`,
					i, 10+rng.IntN(1000), rng.IntN(100000),
					countries[i%len(countries)], statuses[i%len(statuses)],
				)
				if err := b.Put(fmt.Appendf(nil, "k%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAutoSidecarLifecycleAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "auto.vjc")
	sidePath := dbPath + AutoSidecarSuffix

	f, err := os.Create(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	// 1. Below AutoSidecarMinRows: Flush must create zero sidecar overhead.
	seedAutoSidecarTable(t, tbl, 128)
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sidePath); !os.IsNotExist(err) {
		t.Fatalf("small table unexpectedly created sidecar: err=%v", err)
	}
	if tbl.AutoSidecarBundle() != nil {
		t.Fatal("small table unexpectedly attached AutoSidecarBundle")
	}

	// 2. Grow past AutoSidecarMinRows (4096 rows): unpromoted pure-OLTP table
	// must NOT spawn a background worker or create a .vsb1 sidecar on Flush.
	seedAutoSidecarTable(t, tbl, 4096)
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	if tbl.isOLAPActive() {
		t.Fatal("unpromoted OLTP table must stay OLAP-inactive after Flush")
	}
	if _, ok := autoSidecarWorkers.Load(tbl); ok {
		t.Fatal("unpromoted OLTP table unexpectedly allocated autoSidecarWorker")
	}
	if _, err := os.Stat(sidePath); !os.IsNotExist(err) {
		t.Fatalf("unpromoted OLTP table unexpectedly created sidecar: err=%v", err)
	}

	// 2b. Promote to OLAP: Flush now schedules async debounced refresh.
	tbl.PromoteOLAP()
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	tbl.waitAutoSidecarIdle()
	if _, err := os.Stat(sidePath); err != nil {
		t.Fatalf("expected auto sidecar at %s: %v", sidePath, err)
	}
	sb := tbl.AutoSidecarBundle()
	if sb == nil || sb.Int == nil || sb.Dict == nil || sb.Zone == nil {
		t.Fatalf("expected full auto sidecar bundle (Int+Dict+Zone), got %+v", sb)
	}
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	if got := snap.AutoSidecarBundle(); got != sb {
		snap.Close()
		t.Fatalf("Snapshot.AutoSidecarBundle mismatch: got %p want %p", got, sb)
	}
	// Warm lookup must allocate 0 times.
	if a := alloctest.PerRun(50, func() {
		if snap.AutoSidecarBundle() == nil {
			t.Fatal("nil AutoSidecarBundle")
		}
	}); a != 0 {
		snap.Close()
		t.Fatalf("Snapshot.AutoSidecarBundle allocated %.2f times, want 0", a)
	}
	snap.Close()

	// Verify close hook fires before Munmap.
	var detachedID [16]byte
	tbl.RegisterCloseHook(func(id [16]byte) {
		detachedID = id
	})
	wantID := tbl.storeID
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if detachedID != wantID {
		t.Fatalf("close hook StoreID=%x want %x", detachedID, wantID)
	}

	// 3. Reopen: zero-rebuild mmap auto-load on Open.
	f2, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl2, err := Open(f2, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = f2.Close()
		t.Fatal(err)
	}
	if tbl2.AutoSidecarBundle() == nil {
		_ = tbl2.Close()
		_ = f2.Close()
		t.Fatal("expected Open to auto mmap-load matching .vsb1 sidecar")
	}

	// Concurrent readers + RefreshAutoSidecar race stress.
	var wg sync.WaitGroup
	done := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					var s Snapshot
					if err := tbl2.SnapshotInto(&s); err != nil {
						return
					}
					_ = s.AutoSidecarBundle()
					_ = s.Close()
				}
			}
		}()
	}
	for range 3 {
		if _, err := tbl2.RefreshAutoSidecar(); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("RefreshAutoSidecar: %v", err)
		}
	}
	close(done)
	wg.Wait()

	// 4. Corrupt sidecar: Open must silently fail closed (nil bundle), Flush recovers.
	if err := tbl2.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f2.Close()
	raw, err := os.ReadFile(sidePath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/2] ^= 0xff
	if err := os.WriteFile(sidePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	f3, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl3, err := Open(f3, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = f3.Close()
		t.Fatalf("Open must succeed on corrupt .vsb1 sidecar: %v", err)
	}
	if tbl3.AutoSidecarBundle() != nil {
		_ = tbl3.Close()
		_ = f3.Close()
		t.Fatal("expected nil AutoSidecarBundle on corrupt .vsb1")
	}
	if err := tbl3.Flush(); err != nil {
		_ = tbl3.Close()
		_ = f3.Close()
		t.Fatal(err)
	}
	tbl3.waitAutoSidecarIdle()
	if tbl3.AutoSidecarBundle() == nil {
		_ = tbl3.Close()
		_ = f3.Close()
		t.Fatal("expected Flush to rebuild and attach valid .vsb1 after corruption")
	}

	// 5. Stale sidecar: mutate table without flushing sidecar, verify fail-closed Open.
	// Save current valid sidecar bytes, mutate + flush, then restore old stale sidecar.
	oldSide, err := os.ReadFile(sidePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl3.Update(func(b *WriteBatch) error {
		return b.Put([]byte("k999999"), []byte(`{"id":999999,"amount":42,"score":1,"country":"US","status":"ok"}`))
	}); err != nil {
		t.Fatal(err)
	}
	if err := tbl3.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := tbl3.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f3.Close()
	if err := os.WriteFile(sidePath, oldSide, 0o600); err != nil {
		t.Fatal(err)
	}
	f4, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f4.Close()
	tbl4, err := Open(f4, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatalf("Open must succeed on stale .vsb1 sidecar: %v", err)
	}
	defer tbl4.Close()
	if tbl4.AutoSidecarBundle() != nil {
		t.Fatal("expected nil AutoSidecarBundle on stale .vsb1")
	}
}

func TestAutoSidecarAsyncCoalescingAndNoLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "coalesce.vjc")
	f, err := os.Create(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	seedAutoSidecarTable(t, tbl, 2048)
	tbl.PromoteOLAP()

	// Burst of back-to-back Flush calls must stay non-blocking and coalesce into
	// a single background worker goroutine with zero leaks after Close.
	for i := range 8 {
		if err := tbl.Update(func(b *WriteBatch) error {
			return b.Put(fmt.Appendf(nil, "burst-%d", i), fmt.Appendf(nil, `{"id":%d,"amount":%d,"score":%d,"country":"US","status":"ok"}`, 10000+i, 100+i, i))
		}); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatal(err)
		}
	}
	if err := tbl.Close(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	if _, ok := autoSidecarWorkers.Load(tbl); ok {
		t.Fatal("autoSidecarWorkers entry leaked after Table.Close")
	}
	if _, err := os.Stat(dbPath + AutoSidecarSuffix); err != nil {
		t.Fatalf("expected sidecar persisted on Close drain: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseGoroutines && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseGoroutines {
		t.Fatalf("goroutines leaked after Close: got %d want <= %d", got, baseGoroutines)
	}
}

func BenchmarkAutoSidecarReopen(b *testing.B) {
	dir := b.TempDir()
	dbPath := filepath.Join(dir, "bench.vjc")
	sidePath := dbPath + AutoSidecarSuffix
	f, err := os.Create(dbPath)
	if err != nil {
		b.Fatal(err)
	}
	tbl, err := Create(f, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		b.Fatal(err)
	}
	seedAutoSidecarTable(b, tbl, 8192)
	tbl.PromoteOLAP()
	if err := tbl.Flush(); err != nil {
		b.Fatal(err)
	}
	tbl.waitAutoSidecarIdle()
	_ = tbl.Close()
	_ = f.Close()

	b.Run("Reopen_MmapVSB1", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rf, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			rt, err := Open(rf, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
			if err != nil {
				_ = rf.Close()
				b.Fatal(err)
			}
			if rt.AutoSidecarBundle() == nil {
				b.Fatal("expected auto-loaded sidecar")
			}
			_ = rt.Close()
			_ = rf.Close()
		}
	})

	b.Run("Reopen_NoSidecar_PlusRebuild", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = os.Remove(sidePath)
			rf, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			rt, err := Open(rf, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
			if err != nil {
				_ = rf.Close()
				b.Fatal(err)
			}
			if _, err := rt.RefreshAutoSidecar(); err != nil {
				b.Fatal(err)
			}
			_ = rt.Close()
			_ = rf.Close()
		}
	})
}
