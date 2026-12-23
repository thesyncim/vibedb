package durable

import (
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
)

func TestEpochOCCBasicAndRYW(t *testing.T) {
	tbl := NewEpochOCCTable(64)
	rw := NewTxReadWriteSet(8)

	// Insert + read-your-own-writes.
	tbl.Put(rw, 1, 100)
	tbl.Put(rw, 0, 77)
	if v, ok := tbl.Read(rw, 1); !ok || v != 100 {
		t.Fatalf("RYW Read(1) = (%d,%v), want (100,true)", v, ok)
	}
	if v, ok := tbl.Read(rw, 0); !ok || v != 77 {
		t.Fatalf("RYW Read(0) = (%d,%v), want (77,true)", v, ok)
	}
	// Overwrite same key within transaction.
	tbl.Put(rw, 1, 150)
	tid1, err := tbl.Commit(rw)
	if err != nil || tid1 == 0 {
		t.Fatalf("Commit1 failed: tid=%d err=%v", tid1, err)
	}
	if tbl.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", tbl.Len())
	}

	// Delete + RYW + re-insert advances TID monotonically.
	rw.Reset()
	tbl.Delete(rw, 1)
	if _, ok := tbl.Read(rw, 1); ok {
		t.Fatal("expected deleted key 1 invisible to RYW")
	}
	tid2, err := tbl.Commit(rw)
	if err != nil || tid2 <= tid1 {
		t.Fatalf("Commit2 failed or non-monotonic: tid1=%d tid2=%d err=%v", tid1, tid2, err)
	}
	if tbl.Len() != 1 {
		t.Fatalf("Len() after delete = %d, want 1", tbl.Len())
	}

	// Read deleted key must miss; re-insert must advance TID again.
	rw.Reset()
	if _, ok := tbl.Read(rw, 1); ok {
		t.Fatal("expected miss on deleted key 1")
	}
	tbl.AdvanceEpoch()
	tbl.Put(rw, 1, 200)
	tid3, err := tbl.Commit(rw)
	if err != nil || tid3 <= tid2 {
		t.Fatalf("Commit3 failed or non-monotonic: tid2=%d tid3=%d err=%v", tid2, tid3, err)
	}
	if epochTIDEpoch(tid3) != tbl.Epoch() {
		t.Fatalf("expected commit epoch %d, got %d", tbl.Epoch(), epochTIDEpoch(tid3))
	}
}

func TestEpochOCCLostUpdate(t *testing.T) {
	tbl := NewEpochOCCTable(32)
	seed := NewTxReadWriteSet(4)
	tbl.Put(seed, 10, 50)
	if _, err := tbl.Commit(seed); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	tx1 := NewTxReadWriteSet(4)
	tx2 := NewTxReadWriteSet(4)
	v1, ok1 := tbl.Read(tx1, 10)
	v2, ok2 := tbl.Read(tx2, 10)
	if !ok1 || !ok2 || v1 != 50 || v2 != 50 {
		t.Fatalf("unexpected initial reads: (%d,%v) (%d,%v)", v1, ok1, v2, ok2)
	}
	tbl.Put(tx1, 10, v1+1)
	tbl.Put(tx2, 10, v2+10)

	if _, err := tbl.Commit(tx1); err != nil {
		t.Fatalf("tx1 should commit: %v", err)
	}
	if _, err := tbl.Commit(tx2); !errors.Is(err, ErrEpochOCCConflict) {
		t.Fatalf("tx2 should abort with conflict, got %v", err)
	}

	check := NewTxReadWriteSet(4)
	if v, ok := tbl.Read(check, 10); !ok || v != 51 {
		t.Fatalf("final value = (%d,%v), want (51,true)", v, ok)
	}
}

func TestEpochOCCWriteSkew(t *testing.T) {
	tbl := NewEpochOCCTable(32)
	seed := NewTxReadWriteSet(4)
	tbl.Put(seed, 1, 1) // x = 1
	tbl.Put(seed, 2, 1) // y = 1
	if _, err := tbl.Commit(seed); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	tx1 := NewTxReadWriteSet(4)
	tx2 := NewTxReadWriteSet(4)

	// Both observe x + y == 2 and attempt to zero out different rows.
	x1, _ := tbl.Read(tx1, 1)
	y1, _ := tbl.Read(tx1, 2)
	if x1+y1 < 2 {
		t.Fatalf("tx1 precondition violated")
	}
	tbl.Put(tx1, 1, 0)

	x2, _ := tbl.Read(tx2, 1)
	y2, _ := tbl.Read(tx2, 2)
	if x2+y2 < 2 {
		t.Fatalf("tx2 precondition violated")
	}
	tbl.Put(tx2, 2, 0)

	if _, err := tbl.Commit(tx1); err != nil {
		t.Fatalf("tx1 should commit: %v", err)
	}
	if _, err := tbl.Commit(tx2); !errors.Is(err, ErrEpochOCCConflict) {
		t.Fatalf("write-skew tx2 MUST abort with conflict, got %v", err)
	}

	check := NewTxReadWriteSet(4)
	x, _ := tbl.Read(check, 1)
	y, _ := tbl.Read(check, 2)
	if x+y < 1 {
		t.Fatalf("write-skew invariant broken: x=%d y=%d", x, y)
	}
}

func TestEpochOCCPhantomDetection(t *testing.T) {
	tbl := NewEpochOCCTable(64)
	seed := NewTxReadWriteSet(4)
	tbl.Put(seed, 5, 50)
	if _, err := tbl.Commit(seed); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// tx1 scans [10, 20] (empty) and intends to insert summary key 99.
	tx1 := NewTxReadWriteSet(8)
	count := 0
	tbl.Scan(tx1, 10, 20, func(_, _ uint64) bool {
		count++
		return true
	})
	if count != 0 {
		t.Fatalf("expected empty scan, got %d", count)
	}
	tbl.Put(tx1, 99, 0)

	// tx2 concurrently inserts phantom key 15 into [10, 20] and commits.
	tx2 := NewTxReadWriteSet(4)
	tbl.Put(tx2, 15, 150)
	if _, err := tbl.Commit(tx2); err != nil {
		t.Fatalf("tx2 should commit: %v", err)
	}

	// tx1 MUST abort because a phantom entered its scanned range.
	if _, err := tbl.Commit(tx1); !errors.Is(err, ErrEpochOCCConflict) {
		t.Fatalf("phantom tx1 MUST abort with conflict, got %v", err)
	}
}

func TestEpochOCCDuplicateConcurrentInsert(t *testing.T) {
	tbl := NewEpochOCCTable(128)
	const workers = 16
	const targetKey = uint64(4242)

	var wins atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for id := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rw := NewTxReadWriteSet(4)
			<-start
			if _, found := tbl.Read(rw, targetKey); found {
				return
			}
			tbl.Put(rw, targetKey, uint64(id+1))
			if _, err := tbl.Commit(rw); err == nil {
				wins.Add(1)
			}
		}(id)
	}
	close(start)
	wg.Wait()

	if wins.Load() != 1 {
		t.Fatalf("expected exactly 1 winning concurrent insert, got %d", wins.Load())
	}
	if tbl.Len() != 1 {
		t.Fatalf("expected exactly 1 live row, got %d", tbl.Len())
	}
}

func TestEpochOCCDeadlockFreedomAndStress(t *testing.T) {
	const numAccounts = 32
	const initialBal = uint64(1000)
	const expectedTotal = numAccounts * initialBal

	tbl := NewEpochOCCTable(128)
	seed := NewTxReadWriteSet(numAccounts)
	for i := range numAccounts {
		tbl.Put(seed, uint64(i), initialBal)
	}
	if _, err := tbl.Commit(seed); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	const workers = 16
	const iters = 400
	var committed atomic.Int64
	var aborted atomic.Int64
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(seed+1), 0x0cc2026))
			rw := NewTxReadWriteSet(8)
			for i := range iters {
				if seed == 0 && i%50 == 0 {
					tbl.AdvanceEpoch()
				}
				a := uint64(rng.IntN(numAccounts))
				b := uint64(rng.IntN(numAccounts))
				if a == b {
					b = (b + 1) % numAccounts
				}
				rw.Reset()
				ba, okA := tbl.Read(rw, a)
				bb, okB := tbl.Read(rw, b)
				if !okA || !okB {
					t.Errorf("missing account a=%d(%v) b=%d(%v)", a, okA, b, okB)
					return
				}
				if i%4 == 0 {
					// Read-only transaction.
					if _, err := tbl.Commit(rw); err != nil {
						aborted.Add(1)
					} else {
						committed.Add(1)
					}
					continue
				}
				amt := uint64(1 + rng.IntN(5))
				if ba < amt {
					continue
				}
				tbl.Put(rw, a, ba-amt)
				tbl.Put(rw, b, bb+amt)
				if _, err := tbl.Commit(rw); err != nil {
					aborted.Add(1)
				} else {
					committed.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()

	check := NewTxReadWriteSet(numAccounts)
	var sum uint64
	for i := range numAccounts {
		v, ok := tbl.Read(check, uint64(i))
		if !ok {
			t.Fatalf("missing account %d", i)
		}
		sum += v
	}
	if sum != expectedTotal {
		t.Fatalf("balance conservation violated: got %d, want %d", sum, expectedTotal)
	}
	if committed.Load() == 0 {
		t.Fatal("expected committed transactions > 0")
	}
}

func TestEpochOCCZeroAllocsWarm(t *testing.T) {
	tbl := NewEpochOCCTable(128)
	rw := NewTxReadWriteSet(8)
	for i := range uint64(32) {
		tbl.Put(rw, i, i*10)
	}
	if _, err := tbl.Commit(rw); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	if a := testing.AllocsPerRun(500, func() {
		rw.Reset()
		v, ok := tbl.Read(rw, 7)
		if !ok || v != 70 {
			t.Fatalf("Read(7) = (%d,%v)", v, ok)
		}
		if _, err := tbl.Commit(rw); err != nil {
			t.Fatalf("read commit: %v", err)
		}
	}); a != 0 {
		t.Fatalf("read-only warm allocs=%.2f, want 0", a)
	}

	if a := testing.AllocsPerRun(500, func() {
		rw.Reset()
		v, ok := tbl.Read(rw, 7)
		if !ok {
			t.Fatal("missing key 7")
		}
		tbl.Put(rw, 7, v)
		if _, err := tbl.Commit(rw); err != nil {
			t.Fatalf("rmw commit: %v", err)
		}
	}); a != 0 {
		t.Fatalf("read-modify-write warm allocs=%.2f, want 0", a)
	}
}

type rwLockKV struct {
	mu   sync.RWMutex
	data map[uint64]uint64
}

func BenchmarkEpochOCCReadOnlyParallel(b *testing.B) {
	const numKeys = 1024
	tbl := NewEpochOCCTable(numKeys * 2)
	seed := NewTxReadWriteSet(numKeys)
	for i := range uint64(numKeys) {
		tbl.Put(seed, i, i*3)
		if len(seed.writes) == 64 {
			if _, err := tbl.Commit(seed); err != nil {
				b.Fatalf("seed: %v", err)
			}
			seed.Reset()
		}
	}
	if len(seed.writes) > 0 {
		if _, err := tbl.Commit(seed); err != nil {
			b.Fatalf("seed final: %v", err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		rw := NewTxReadWriteSet(8)
		var x uint64
		for pb.Next() {
			rw.Reset()
			tbl.Read(rw, x&(numKeys-1))
			tbl.Read(rw, (x+17)&(numKeys-1))
			_, _ = tbl.Commit(rw)
			x++
		}
	})
}

func BenchmarkRWLockReadOnlyParallel(b *testing.B) {
	const numKeys = 1024
	kv := &rwLockKV{data: make(map[uint64]uint64, numKeys)}
	for i := range uint64(numKeys) {
		kv.data[i] = i * 3
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var x uint64
		for pb.Next() {
			kv.mu.RLock()
			_ = kv.data[x&(numKeys-1)]
			_ = kv.data[(x+17)&(numKeys-1)]
			kv.mu.RUnlock()
			x++
		}
	})
}

func BenchmarkEpochOCCMixedParallel(b *testing.B) {
	const numKeys = 1024
	tbl := NewEpochOCCTable(numKeys * 2)
	seed := NewTxReadWriteSet(64)
	for i := range uint64(numKeys) {
		tbl.Put(seed, i, i*3)
		if len(seed.writes) == 64 {
			if _, err := tbl.Commit(seed); err != nil {
				b.Fatalf("seed: %v", err)
			}
			seed.Reset()
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		rw := NewTxReadWriteSet(8)
		var x uint64
		for pb.Next() {
			rw.Reset()
			k1 := x & (numKeys - 1)
			k2 := (x + 17) & (numKeys - 1)
			v1, _ := tbl.Read(rw, k1)
			if x&31 == 0 {
				tbl.Put(rw, k2, v1+1)
			} else {
				_, _ = tbl.Read(rw, k2)
			}
			_, _ = tbl.Commit(rw)
			x++
		}
	})
}

func BenchmarkRWLockMixedParallel(b *testing.B) {
	const numKeys = 1024
	kv := &rwLockKV{data: make(map[uint64]uint64, numKeys)}
	for i := range uint64(numKeys) {
		kv.data[i] = i * 3
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var x uint64
		for pb.Next() {
			k1 := x & (numKeys - 1)
			k2 := (x + 17) & (numKeys - 1)
			if x&31 == 0 {
				kv.mu.Lock()
				kv.data[k2] = kv.data[k1] + 1
				kv.mu.Unlock()
			} else {
				kv.mu.RLock()
				_ = kv.data[k1]
				_ = kv.data[k2]
				kv.mu.RUnlock()
			}
			x++
		}
	})
}
