package executionpin

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func testPinWithSeed(seed uint64) PinID {
	var p PinID
	binary.LittleEndian.PutUint64(p[0:8], seed*0x9e3779b97f4a7c15+1)
	binary.LittleEndian.PutUint64(p[8:16], seed*0xbf58476d1ce4e5b9+7)
	p[31] = byte(seed | 1)
	return p
}

func TestExecutionPinHotPathsZeroAlloc(t *testing.T) {
	acquire := testAcquire()
	auth1, cmd1 := testDigest(20), testDigest(21)
	acq := Apply(Record{}, false, acquire, 10, testClock(10), auth1, cmd1)
	rec := acq.Record
	lease, ok := rec.LeaseCertificate()
	if !ok {
		t.Fatal("missing lease cert")
	}
	acqCert, _ := rec.AcquireCertificate()
	acqDigest, err := AcquireCertificateDigest(acqCert)
	if err != nil {
		t.Fatal(err)
	}
	acqComp, err := CompletionFromRecord(OperationAcquire, rec)
	if err != nil {
		t.Fatal(err)
	}

	release := acquire
	release.Operation = OperationRelease
	release.ExpectedController, release.ExpectedControllerEpoch = rec.Controller, rec.ControllerEpoch
	release.ExpectedLeaseRevision = rec.LeaseRevision
	release.ExpectedLeaseExpiry = rec.LeaseExpiry
	release.NextController, release.NextControllerEpoch, release.NextLeaseExpiry = ID{}, 0, 0
	release.PrepareTerminalDigest = testDigest(31)
	release.AcquireCertificateDigest = acqDigest
	relAuth := testDigest(26)
	relRec := Apply(rec, true, release, 17, testClock(17), relAuth, testDigest(27)).Record
	relComp, err := CompletionFromRecord(OperationRelease, relRec)
	if err != nil {
		t.Fatal(err)
	}
	compBuf := make([]byte, 0, CompletionBytes)
	compRaw, err := AppendCompletion(compBuf, relComp)
	if err != nil {
		t.Fatal(err)
	}

	clock := testClock(11)
	if allocs := testing.AllocsPerRun(500, func() {
		if err := ValidateSideEffectFence(lease, rec, 11, clock); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("ValidateSideEffectFence allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if _, err := CompletionFromRecord(OperationRelease, relRec); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("CompletionFromRecord allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		var appendErr error
		compBuf, appendErr = AppendCompletion(compBuf[:0], relComp)
		if appendErr != nil {
			panic(appendErr)
		}
	}); allocs != 0 {
		t.Fatalf("AppendCompletion allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if _, err := OpenCompletion(compRaw); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("OpenCompletion allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if err := ValidateAcquirePair(acquire, acqComp, auth1); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("ValidateAcquirePair allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if err := ValidateReleasePair(release, relComp, relAuth); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("ValidateReleasePair allocs = %v, want 0", allocs)
	}
}

func TestLeaseTrackerZeroAllocAndLeakDefense(t *testing.T) {
	tracker := NewLeaseTracker(64)
	pin := testPinWithSeed(1)
	ctrl := testID(7)

	if allocs := testing.AllocsPerRun(1000, func() {
		h, err := tracker.Acquire(pin, ctrl, 1, 1000)
		if err != nil {
			panic(err)
		}
		if err := tracker.Renew(h, 2000); err != nil {
			panic(err)
		}
		if !tracker.Release(h) {
			panic("release failed")
		}
		_ = tracker.Metrics()
	}); allocs != 0 {
		t.Fatalf("LeaseTracker steady-state allocs = %v, want 0", allocs)
	}

	// Panic safety: panicking inside WithScopedLease MUST release the pin and
	// record PanicCleaned before propagating the panic.
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		_ = tracker.WithScopedLease(context.Background(), pin, ctrl, 2, 5000, func(context.Context, LeaseHandle) error {
			panic("caller crashed")
		})
	}()
	if !panicked {
		t.Fatal("expected panic to propagate")
	}
	if m := tracker.Metrics(); m.Active != 0 || m.PanicCleaned != 1 {
		t.Fatalf("after panic cleanup metrics = %+v", m)
	}

	// Pre-canceled context: refuses acquisition and records CanceledCleaned.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tracker.WithScopedLease(canceledCtx, pin, ctrl, 3, 5000, func(context.Context, LeaseHandle) error {
		t.Fatal("callback should not run on canceled context")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
	}

	// Mid-flight cancellation: releases lease cleanly.
	midCtx, midCancel := context.WithCancel(context.Background())
	if err := tracker.WithScopedLease(midCtx, pin, ctrl, 4, 5000, func(ctx context.Context, _ LeaseHandle) error {
		midCancel()
		return ctx.Err()
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-flight cancel err = %v", err)
	}
	if m := tracker.Metrics(); m.Active != 0 || m.CanceledCleaned != 2 {
		t.Fatalf("after cancel metrics = %+v", m)
	}

	// Expired leak reaping + generation ABA defense + panicking reap callback.
	h1, err := tracker.Acquire(testPinWithSeed(10), ctrl, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := tracker.Acquire(testPinWithSeed(11), ctrl, 1, 500)
	if err != nil {
		t.Fatal(err)
	}
	var reapedPins atomic.Int64
	reaped := tracker.ReapExpired(200, func(PinID, ID, uint64) {
		reapedPins.Add(1)
		panic("bad reap observer")
	})
	if reaped != 1 || reapedPins.Load() != 1 {
		t.Fatalf("reaped = %d callback=%d, want 1", reaped, reapedPins.Load())
	}
	// Stale release on reaped handle must return false and never touch newer incarnation.
	h1New, err := tracker.Acquire(testPinWithSeed(10), ctrl, 2, 900)
	if err != nil {
		t.Fatalf("re-acquire after reap failed: %v", err)
	}
	if tracker.Release(h1) {
		t.Fatal("stale release released newer incarnation")
	}
	if !tracker.Release(h1New) || !tracker.Release(h2) {
		t.Fatal("valid releases failed")
	}
	if m := tracker.Metrics(); m.Active != 0 || m.ExpiredReaped != 1 || m.StaleReleases != 1 {
		t.Fatalf("final metrics = %+v", m)
	}
}

func TestLeaseTrackerCompactionAndConcurrentStress(t *testing.T) {
	tracker := NewLeaseTracker(64)
	ctrl := testID(9)
	// Churn 500 distinct pins to trigger multiple in-place tombstone compactions.
	for i := uint64(1); i <= 500; i++ {
		h, err := tracker.Acquire(testPinWithSeed(i), ctrl, 1, 10_000+i)
		if err != nil {
			t.Fatalf("churn %d acquire: %v", i, err)
		}
		if !tracker.Release(h) {
			t.Fatalf("churn %d release failed", i)
		}
	}
	if tracker.Metrics().Active != 0 {
		t.Fatalf("leaked active after churn: %+v", tracker.Metrics())
	}

	// 32-goroutine concurrent stress with acquire/renew/release/reap.
	var wg sync.WaitGroup
	for g := range 32 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 100 {
				p := testPinWithSeed(uint64(id*1000 + i + 10000))
				h, err := tracker.Acquire(p, ctrl, uint64(id+1), uint64(1000+i))
				if err != nil {
					continue
				}
				_ = tracker.Renew(h, uint64(2000+i))
				tracker.Release(h)
			}
		}(g)
	}
	wg.Wait()
	tracker.ReapExpired(^uint64(0), nil)
	if m := tracker.Metrics(); m.Active != 0 {
		t.Fatalf("leaked active after stress: %+v", m)
	}
}

func TestLeaseTrackerShardedQuotaExactness(t *testing.T) {
	const capActive = 64
	tracker := NewLeaseTracker(capActive)
	ctrl := testID(5)
	handles := make([]LeaseHandle, 0, capActive)
	for i := uint64(1); i <= capActive; i++ {
		h, err := tracker.Acquire(testPinWithSeed(i), ctrl, 1, 10_000+i)
		if err != nil {
			t.Fatalf("acquire %d/%d failed: %v", i, capActive, err)
		}
		handles = append(handles, h)
	}
	if _, err := tracker.Acquire(testPinWithSeed(capActive+1), ctrl, 1, 20_000); !errors.Is(err, ErrLeaseTableFull) {
		t.Fatalf("acquire past exact capacity = %v, want ErrLeaseTableFull", err)
	}
	if m := tracker.Metrics(); m.Active != capActive || m.CapacityRejected != 1 {
		t.Fatalf("metrics at cap = %+v", m)
	}
	// Release all and confirm zero leaked slots and full reuse.
	for _, h := range handles {
		if !tracker.Release(h) {
			t.Fatal("release failed")
		}
	}
	if m := tracker.Metrics(); m.Active != 0 {
		t.Fatalf("metrics after release = %+v", m)
	}
	for i := uint64(1); i <= capActive; i++ {
		h, err := tracker.Acquire(testPinWithSeed(1000+i), ctrl, 2, 30_000+i)
		if err != nil {
			t.Fatalf("re-acquire %d/%d failed: %v", i, capActive, err)
		}
		if !tracker.Release(h) {
			t.Fatal("re-release failed")
		}
	}
}

func BenchmarkLeaseTrackerAcquireRenewRelease(b *testing.B) {
	tracker := NewLeaseTracker(256)
	pin := testPinWithSeed(42)
	ctrl := testID(3)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		h, err := tracker.Acquire(pin, ctrl, 1, 1000)
		if err != nil {
			b.Fatal(err)
		}
		if err := tracker.Renew(h, 2000); err != nil {
			b.Fatal(err)
		}
		if !tracker.Release(h) {
			b.Fatal("release failed")
		}
	}
}

func BenchmarkLeaseTrackerAcquireRenewReleaseParallel(b *testing.B) {
	tracker := NewLeaseTracker(1024)
	ctrl := testID(3)
	var nextSeed atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		pin := testPinWithSeed(nextSeed.Add(1) * 2654435761)
		for pb.Next() {
			h, err := tracker.Acquire(pin, ctrl, 1, 1000)
			if err != nil {
				b.Error(err)
				return
			}
			if err := tracker.Renew(h, 2000); err != nil {
				b.Error(err)
				return
			}
			if !tracker.Release(h) {
				b.Error("release failed")
				return
			}
		}
	})
}
