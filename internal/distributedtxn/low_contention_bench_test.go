package distributedtxn

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestMemoryDecisionStorePutZeroAlloc(t *testing.T) {
	store := NewMemoryDecisionStore()
	store.SetMaxResolved(256)
	ctx := context.Background()
	ts := hlc.Timestamp{WallTime: 100, Logical: 1}
	participants := []uint64{1, 2, 3}
	// Pre-populate shard buckets so warmup measures steady-state PutDecision.
	for i := uint64(1); i <= 256; i++ {
		if err := store.PutDecision(ctx, DecisionRecord{
			TxnID: i, Status: TxnDecisionPending, CommitTS: ts, Participants: participants,
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.PutDecision(ctx, DecisionRecord{
			TxnID: i, Status: TxnDecisionCommitted, CommitTS: ts, Participants: participants,
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.MarkDecisionResolved(ctx, i); err != nil {
			t.Fatal(err)
		}
	}
	var seq uint64 = 1000
	allocs := testing.AllocsPerRun(200, func() {
		seq++
		if err := store.PutDecision(ctx, DecisionRecord{
			TxnID: seq, Status: TxnDecisionPending, CommitTS: ts, Participants: participants,
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.PutDecision(ctx, DecisionRecord{
			TxnID: seq, Status: TxnDecisionCommitted, CommitTS: ts, Participants: participants,
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.MarkDecisionResolved(ctx, seq); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("MemoryDecisionStore Put(pending)+Put(committed)+Resolve allocs/op = %.1f, want 0", allocs)
	}
}

func TestMemoryDecisionStoreGlobalEvictionAndOverflow(t *testing.T) {
	store := NewMemoryDecisionStore()
	store.SetMaxResolved(32)
	ctx := context.Background()
	ts := hlc.Timestamp{WallTime: 10, Logical: 1}
	big := make([]uint64, 40) // exceeds 64-byte inline cap -> exercises overflow map
	for i := range big {
		big[i] = uint64(i + 1)
	}
	for id := uint64(1); id <= 100; id++ {
		parts := []uint64{1, 2}
		if id%7 == 0 {
			parts = big
		}
		if err := store.PutDecision(ctx, DecisionRecord{TxnID: id, Status: TxnDecisionCommitted, CommitTS: ts, Participants: parts}); err != nil {
			t.Fatal(err)
		}
		if err := store.MarkDecisionResolved(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if got := store.Len(); got > 32 {
		t.Fatalf("Len() = %d, want <= 32", got)
	}
	// Verify overflow entry reads back accurately before eviction.
	if err := store.PutDecision(ctx, DecisionRecord{TxnID: 999, Status: TxnDecisionCommitted, CommitTS: ts, Participants: big}); err != nil {
		t.Fatal(err)
	}
	rec, ok, err := store.GetDecision(ctx, 999)
	if err != nil || !ok || len(rec.Participants) != len(big) {
		t.Fatalf("overflow GetDecision = (%+v, %v, %v), want %d participants", rec, ok, err, len(big))
	}
}

func TestMemoryParticipantStoreLockTableStress(t *testing.T) {
	store := NewMemoryParticipantStore()
	ctx := context.Background()
	ts := hlc.Timestamp{WallTime: 100, Logical: 1}
	var wg sync.WaitGroup
	var errCount atomic.Int64
	keys := make([][]byte, 64)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("row-%03d", i))
	}
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				txnID := uint64(id*10000 + i + 1)
				k := keys[(id*7+i)%len(keys)]
				res, err := store.AcquireRowLocks(ctx, 1, txnID, ts, RowLockAcquireRequest{
					Keys:     [][]byte{k},
					Strength: RowLockStrengthUpdate,
					WaitMode: RowLockWaitSkipLocked,
					LeaseTTL: 5 * time.Second,
				})
				if err != nil {
					errCount.Add(1)
					continue
				}
				if res.AcquiredCount > 0 {
					if _, err := store.VerifyRowLocks(ctx, 1, txnID, [][]byte{k}); err != nil {
						errCount.Add(1)
					}
					if err := store.ReleaseRowLocks(ctx, 1, txnID, [][]byte{k}); err != nil {
						errCount.Add(1)
					}
				}
			}
		}(g)
	}
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("unexpected errors during row-lock stress: %d", errCount.Load())
	}
	lt := store.getLockTable(store.getGroup(1))
	if lt == nil || lt.active.Load() != 0 {
		t.Fatalf("leaked active row-lock slots after stress: %v", lt)
	}
}

func BenchmarkMemoryDecisionStoreParallel(b *testing.B) {
	store := NewMemoryDecisionStore()
	store.SetMaxResolved(DefaultMaxResolvedDecisions)
	ctx := context.Background()
	ts := hlc.Timestamp{WallTime: 100, Logical: 1}
	participants := []uint64{1, 2, 3}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := seq.Add(1)
			if err := store.PutDecision(ctx, DecisionRecord{
				TxnID: id, Status: TxnDecisionPending, CommitTS: ts, Participants: participants,
			}); err != nil {
				b.Fatal(err)
			}
			if err := store.PutDecision(ctx, DecisionRecord{
				TxnID: id, Status: TxnDecisionCommitted, CommitTS: ts, Participants: participants,
			}); err != nil {
				b.Fatal(err)
			}
			if _, _, err := store.GetDecision(ctx, id); err != nil {
				b.Fatal(err)
			}
			if err := store.MarkDecisionResolved(ctx, id); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMemoryDecisionStoreGCPause(b *testing.B) {
	store := NewMemoryDecisionStore()
	store.SetMaxResolved(DefaultMaxResolvedDecisions)
	ctx := context.Background()
	ts := hlc.Timestamp{WallTime: 100, Logical: 1}
	participants := []uint64{1, 2, 3}
	for id := uint64(1); id <= DefaultMaxResolvedDecisions; id++ {
		if err := store.PutDecision(ctx, DecisionRecord{
			TxnID: id, Status: TxnDecisionCommitted, CommitTS: ts, Participants: participants,
		}); err != nil {
			b.Fatal(err)
		}
		if err := store.MarkDecisionResolved(ctx, id); err != nil {
			b.Fatal(err)
		}
	}
	runtime.GC()
	var total time.Duration
	b.ResetTimer()
	for range b.N {
		start := time.Now()
		runtime.GC()
		total += time.Since(start)
	}
	b.ReportMetric(float64(total.Microseconds())/float64(b.N), "gc-us/op")
}

func BenchmarkMemoryRowLockParallel(b *testing.B) {
	store := NewMemoryParticipantStore()
	ctx := context.Background()
	ts := hlc.Timestamp{WallTime: 100, Logical: 1}
	const numKeys = 256
	keys := make([][][]byte, numKeys)
	for i := range numKeys {
		keys[i] = [][]byte{[]byte(fmt.Sprintf("k%04d", i))}
	}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := seq.Add(1)
			k := keys[id&(numKeys-1)]
			if _, err := store.AcquireRowLocks(ctx, 1, id, ts, RowLockAcquireRequest{
				Keys:     k,
				Strength: RowLockStrengthUpdate,
				WaitMode: RowLockWaitSkipLocked,
				LeaseTTL: 5 * time.Second,
			}); err != nil {
				b.Fatal(err)
			}
			if err := store.ReleaseRowLocks(ctx, 1, id, k); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMemoryGroupLookupParallel(b *testing.B) {
	store := NewMemoryParticipantStore()
	for g := uint64(1); g <= 16; g++ {
		store.getOrCreateGroup(g)
	}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := (seq.Add(1) & 15) + 1
			if store.getGroup(id) == nil {
				b.Fatal("missing group")
			}
		}
	})
}
