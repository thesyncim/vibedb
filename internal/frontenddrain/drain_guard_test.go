package frontenddrain

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestFixedFrameCodecsZeroAlloc(t *testing.T) {
	req, cut := preparedAckCutReadTestRequest(t)
	reqBuf := make([]byte, 0, PreparedAckCutReadRequestBytes)
	rawReq, ok := req.AppendMarshal(reqBuf)
	if !ok || len(rawReq) != PreparedAckCutReadRequestBytes {
		t.Fatalf("AppendMarshal req failed: len=%d ok=%v", len(rawReq), ok)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		var appendOK bool
		reqBuf, appendOK = req.AppendMarshal(reqBuf[:0])
		if !appendOK {
			panic("append failed")
		}
		if _, err := OpenPreparedAckCutReadRequest(reqBuf); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("PreparedAckCutReadRequest roundtrip allocs = %v, want 0", allocs)
	}

	floor := cut.ReadFloor()
	floor.DirectoryRevision++
	moved := PreparedAckCutReadMovedResponse{
		Operation: req.Operation, RequirePrepared: req.RequirePrepared,
		Nonce: req.Nonce, DrainID: req.DrainID, GrantDigest: req.GrantDigest,
		ReceiverNode: req.ReceiverNode, ReceiverIncarnation: req.ReceiverIncarnation,
		ReceiverServiceKeyDigest: req.ReceiverServiceKeyDigest,
		ReceiverNodeRevision:     req.ReceiverNodeRevision, SourceFloor: floor,
		SourceCutDigest: [32]byte{77},
	}
	movedBuf := make([]byte, 0, PreparedAckCutReadMovedResponseBytes)
	if allocs := testing.AllocsPerRun(1000, func() {
		var err error
		movedBuf, err = moved.AppendMarshal(movedBuf[:0])
		if err != nil {
			panic(err)
		}
		if _, err := OpenPreparedAckCutReadMovedResponse(movedBuf, req); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("PreparedAckCutReadMovedResponse roundtrip allocs = %v, want 0", allocs)
	}

	ackResp := PreparedAckResponse{
		Nonce: req.Nonce, DrainID: req.DrainID, GrantDigest: req.GrantDigest,
		ReceiverNode: req.ReceiverNode, ReceiverIncarnation: req.ReceiverIncarnation,
		ReceiverServiceKeyDigest: req.ReceiverServiceKeyDigest,
		ReceiverNodeRevision:     req.ReceiverNodeRevision,
		DirectoryRevision:        cut.DirectoryRevision, DirectoryDigest: cut.DirectoryDigest,
		CatalogGeneration: cut.CatalogGeneration, CatalogHeadDigest: cut.CatalogHeadDigest,
		ServiceDirectoryRevision: cut.ServiceDirectoryRevision,
		ServiceDirectoryDigest:   cut.ServiceDirectoryDigestValue(),
		AppliedRevision:          29,
		SourceCutDigest:          cut.Digest(),
	}
	ackBuf := make([]byte, 0, PreparedAckResponseBytes)
	if allocs := testing.AllocsPerRun(1000, func() {
		ackBuf = ackResp.AppendMarshal(ackBuf[:0])
	}); allocs != 0 {
		t.Fatalf("PreparedAckResponse.AppendMarshal allocs = %v, want 0", allocs)
	}
}

func TestDrainCoordinatorZeroAllocPanicCancelAndStallRecovery(t *testing.T) {
	coord := NewDrainCoordinator()
	if allocs := testing.AllocsPerRun(1000, func() {
		lease, err := coord.AdmitSession()
		if err != nil {
			panic(err)
		}
		if !lease.Release() || lease.Release() {
			panic("bad release")
		}
	}); allocs != 0 {
		t.Fatalf("DrainCoordinator steady-state allocs = %v, want 0", allocs)
	}

	drainID := [32]byte{1, 2, 3}
	if allocs := testing.AllocsPerRun(500, func() {
		if err := coord.StartDrain(drainID); err != nil {
			panic(err)
		}
		if err := coord.WaitDrain(context.Background(), drainID, time.Second); err != nil {
			panic(err)
		}
		if err := coord.AbortDrain(drainID); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("DrainCoordinator zero-session drain allocs = %v, want 0", allocs)
	}

	// Panic cleanup inside WithSession.
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		_ = coord.WithSession(context.Background(), func(context.Context) error {
			panic("frontend handler crash")
		})
	}()
	if !panicked || coord.ActiveSessions() != 0 {
		t.Fatalf("panic cleanup failed: panicked=%v active=%d", panicked, coord.ActiveSessions())
	}

	// Canceled context before admission.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := coord.WithSession(cctx, func(context.Context) error {
		t.Fatal("ran on canceled context")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v", err)
	}

	// Stalled drain bounded deadline + abort recovery.
	leaked, err := coord.AdmitSession()
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.StartDrain(drainID); err != nil {
		t.Fatal(err)
	}
	if err := coord.StartDrain([32]byte{9}); !errors.Is(err, ErrDrainAlreadyStarted) {
		t.Fatalf("competing StartDrain = %v, want ErrDrainAlreadyStarted", err)
	}
	if _, err := coord.AdmitSession(); !errors.Is(err, ErrDrainInProgress) {
		t.Fatalf("session during drain = %v, want ErrDrainInProgress", err)
	}
	waitErr := coord.WaitDrain(context.Background(), drainID, 15*time.Millisecond)
	var timeoutErr *DrainTimeoutError
	if !errors.Is(waitErr, ErrDrainTimedOut) || !errors.Is(waitErr, context.DeadlineExceeded) || !errors.As(waitErr, &timeoutErr) || timeoutErr.ActiveSessions != 1 {
		t.Fatalf("stalled drain err = %#v", waitErr)
	}

	// Abort the stalled drain -> admission resumes cleanly.
	if err := coord.AbortDrain(drainID); err != nil {
		t.Fatal(err)
	}
	if s, err := coord.AdmitSession(); err != nil {
		t.Fatalf("admission did not resume after AbortDrain: %v", err)
	} else {
		s.Release()
	}

	// Now drain again and release the held session concurrently.
	drainID2 := [32]byte{4, 5, 6}
	if err := coord.StartDrain(drainID2); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(5 * time.Millisecond)
		leaked.Release()
	}()
	if err := coord.WaitDrain(context.Background(), drainID2, time.Second); err != nil {
		t.Fatalf("WaitDrain after release = %v", err)
	}
	if m := coord.Metrics(); m.State != CoordinatorDrained || m.ActiveSessions != 0 || m.PanicCleanups != 1 || m.DrainsStalled != 1 || m.DrainsAborted < 1 {
		t.Fatalf("unexpected metrics = %+v", m)
	}
}

func TestDrainCoordinatorConcurrentStress(t *testing.T) {
	coord := NewDrainCoordinator()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if l, err := coord.AdmitSession(); err == nil {
					l.Release()
				}
			}
		}()
	}
	for i := range 20 {
		id := [32]byte{byte(i + 1)}
		if err := coord.StartDrain(id); err != nil {
			t.Fatalf("StartDrain: %v", err)
		}
		if err := coord.WaitDrain(context.Background(), id, 2*time.Second); err != nil {
			t.Fatalf("WaitDrain: %v", err)
		}
		if err := coord.AbortDrain(id); err != nil {
			t.Fatalf("AbortDrain: %v", err)
		}
	}
	close(stop)
	wg.Wait()
	if coord.ActiveSessions() != 0 {
		t.Fatalf("leaked sessions = %d", coord.ActiveSessions())
	}
}

func BenchmarkDrainCoordinatorAdmitRelease(b *testing.B) {
	coord := NewDrainCoordinator()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		lease, err := coord.AdmitSession()
		if err != nil {
			b.Fatal(err)
		}
		lease.Release()
	}
}

func BenchmarkDrainCoordinatorAdmitReleaseParallel64(b *testing.B) {
	coord := NewDrainCoordinator()
	b.ReportAllocs()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			lease, err := coord.AdmitSession()
			if err != nil {
				b.Error(err)
				return
			}
			lease.Release()
		}
	})
}
