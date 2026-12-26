package controllerlease

import (
	"crypto/sha256"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestControllerLeaseHotPathsZeroAlloc(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	elector, err := NewElector(store, Config{
		Key:      "vibedb/controller/split",
		Holder:   "frontend-1",
		LeaseTTL: 10 * time.Second,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	ok, epoch, err := elector.Step(ctx)
	if err != nil || !ok || epoch != 1 {
		t.Fatalf("Step = (%v, %d, %v)", ok, epoch, err)
	}

	if allocs := testing.AllocsPerRun(1000, func() {
		ep, held := elector.Lease()
		if !held || ep != 1 {
			panic("expected held lease")
		}
	}); allocs != 0 {
		t.Fatalf("Elector.Lease allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if err := elector.VerifyEpoch(1); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("Elector.VerifyEpoch allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		st := elector.Status()
		if !st.Leader || st.Epoch != 1 {
			panic("expected leader status")
		}
	}); allocs != 0 {
		t.Fatalf("Elector.Status allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		rec, exists, rerr := store.Read(ctx, "vibedb/controller/split")
		if rerr != nil || !exists || rec.Epoch != 1 {
			panic("expected lease record")
		}
	}); allocs != 0 {
		t.Fatalf("MemoryStore.Read allocs = %v, want 0", allocs)
	}
	var dstRec LeaseRecord
	if allocs := testing.AllocsPerRun(1000, func() {
		exists, rerr := store.ReadInto(ctx, "vibedb/controller/split", &dstRec)
		if rerr != nil || !exists || dstRec.Epoch != 1 {
			panic("expected lease record")
		}
	}); allocs != 0 {
		t.Fatalf("MemoryStore.ReadInto allocs = %v, want 0", allocs)
	}
	binBuf := make([]byte, 0, 19+maxHolderBytes)
	if allocs := testing.AllocsPerRun(1000, func() {
		var exists bool
		var rerr error
		binBuf, exists, rerr = store.ReadBinaryInto(ctx, "vibedb/controller/split", binBuf[:0])
		if rerr != nil || !exists || len(binBuf) == 0 {
			panic("expected binary lease record")
		}
	}); allocs != 0 {
		t.Fatalf("MemoryStore.ReadBinaryInto allocs = %v, want 0", allocs)
	}
	recBuf := make([]LeaseRecord, 0, 4)
	if allocs := testing.AllocsPerRun(1000, func() {
		recBuf = store.AppendRecords(recBuf[:0])
		if len(recBuf) != 1 || recBuf[0].Epoch != 1 {
			panic("expected appended lease record")
		}
	}); allocs != 0 {
		t.Fatalf("MemoryStore.AppendRecords allocs = %v, want 0", allocs)
	}

	rec := LeaseRecord{Holder: "frontend-1", Epoch: 7, ExpiresAtUnixNano: clock.Now().UnixNano() + 1e9}
	buf := make([]byte, 0, 19+maxHolderBytes+sha256.Size)
	if allocs := testing.AllocsPerRun(1000, func() {
		var aerr error
		buf, aerr = rec.AppendBinary(buf[:0])
		if aerr != nil {
			panic(aerr)
		}
	}); allocs != 0 {
		t.Fatalf("LeaseRecord.AppendBinary allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		var aerr error
		buf, aerr = appendCheckedLease(buf[:0], rec)
		if aerr != nil {
			panic(aerr)
		}
	}); allocs != 0 {
		t.Fatalf("appendCheckedLease allocs = %v, want 0", allocs)
	}
}

func TestControllerLeaseConcurrentStress(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	clock := newFakeClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	elector, err := NewElector(store, Config{
		Key:      "vibedb/controller/split",
		Holder:   "frontend-1",
		LeaseTTL: 10 * time.Second,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				ep, held := elector.Lease()
				if held {
					_ = elector.VerifyEpoch(ep)
				}
				_ = elector.Status()
				_, _, _ = store.Read(ctx, "vibedb/controller/split")
			}
		}()
	}

	for i := range 200 {
		if _, _, err := elector.Step(ctx); err != nil {
			t.Fatalf("Step %d: %v", i, err)
		}
		if i%3 == 0 {
			if err := elector.Release(ctx); err != nil {
				t.Fatalf("Release %d: %v", i, err)
			}
		}
	}
	stop.Store(true)
	wg.Wait()
}

func BenchmarkElectorVerifyEpochParallel(b *testing.B) {
	ctx := b.Context()
	store := NewMemoryStore()
	now := time.Now()
	elector, err := NewElector(store, Config{
		Key:      "vibedb/controller/split",
		Holder:   "frontend-1",
		LeaseTTL: time.Hour,
		Clock:    func() time.Time { return now },
	})
	if err != nil {
		b.Fatal(err)
	}
	if ok, epoch, err := elector.Step(ctx); err != nil || !ok || epoch != 1 {
		b.Fatalf("Step = (%v, %d, %v)", ok, epoch, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := elector.VerifyEpoch(1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkMemoryStoreReadParallel(b *testing.B) {
	ctx := b.Context()
	store := NewMemoryStore()
	rec := LeaseRecord{Holder: "frontend-1", Epoch: 1, ExpiresAtUnixNano: time.Now().Add(time.Hour).UnixNano()}
	if ok, _, err := store.CompareAndSwap(ctx, "vibedb/controller/split", nil, rec); err != nil || !ok {
		b.Fatalf("CAS = (%v, %v)", ok, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			got, exists, err := store.Read(ctx, "vibedb/controller/split")
			if err != nil || !exists || got.Epoch != 1 {
				b.Error("unexpected read")
				return
			}
		}
	})
}
