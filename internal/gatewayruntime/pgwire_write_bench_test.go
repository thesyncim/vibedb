package gatewayruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/store/durable"
)

func benchUpdateQuery() gateway.Query {
	return gateway.Query{
		SQL:    "UPDATE bench SET score=score+1 WHERE id=?",
		Params: []shardservice.Param{shardservice.StringBytesParam([]byte("key-0001"))},
	}
}

func runPostgresTableWritersDirectBench(b *testing.B, clients int, simulatedRaftDelay time.Duration) {
	s := &directPoolService{}
	if simulatedRaftDelay > 0 {
		s.execute = func(ctx context.Context, _ durableExecBatchIdentity, _ []gateway.Query, _ *gateway.DurableSQLDirectPlan) (durableExecBatchExecuteResult, error) {
			timer := time.NewTimer(simulatedRaftDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return durableExecBatchExecuteResult{}, ctx.Err()
			case <-timer.C:
			}
			return durableExecBatchExecuteResult{Direct: true, Result: &gateway.Result{RowsAffected: 1}}, nil
		}
	}
	w, err := openPostgresTableWriters(filepath.Join(b.TempDir(), "outbox"), directPoolAuthority, s)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			b.Error(err)
		}
	}()

	// Warm up table lane, gate, and issuer grant for all slots.
	q := benchUpdateQuery()
	for i := 0; i < postgresDirectLanes; i++ {
		if _, err := w.Write(b.Context(), directPoolAuthority, q); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	if clients <= 1 {
		for i := 0; i < b.N; i++ {
			if _, err := w.Write(b.Context(), directPoolAuthority, q); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		return
	}

	var next atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, clients)
	wg.Add(clients)
	for c := 0; c < clients; c++ {
		go func() {
			defer wg.Done()
			localQ := benchUpdateQuery()
			for {
				idx := next.Add(1)
				if idx > int64(b.N) {
					return
				}
				if _, err := w.Write(b.Context(), directPoolAuthority, localQ); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	select {
	case err := <-errCh:
		b.Fatal(err)
	default:
	}
}

func BenchmarkPostgresTableWritersDirect_InMem_C1(b *testing.B) {
	runPostgresTableWritersDirectBench(b, 1, 0)
}

func BenchmarkPostgresTableWritersDirect_InMem_C8(b *testing.B) {
	runPostgresTableWritersDirectBench(b, 8, 0)
}

func BenchmarkPostgresTableWritersDirect_Raft200us_C1(b *testing.B) {
	runPostgresTableWritersDirectBench(b, 1, 200*time.Microsecond)
}

func BenchmarkPostgresTableWritersDirect_Raft200us_C8(b *testing.B) {
	runPostgresTableWritersDirectBench(b, 8, 200*time.Microsecond)
}

func TestPostgreSQLTableGateConcurrentStress(t *testing.T) {
	var g postgresTableGate
	var activeReaders atomic.Int64
	var activeWriters atomic.Int64

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	// 16 concurrent shared readers
	for r := 0; r < 16; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				if err := g.acquireShared(ctx); err != nil {
					t.Errorf("acquireShared: %v", err)
					return
				}
				if activeWriters.Load() != 0 {
					t.Errorf("shared reader entered while exclusive writer active")
				}
				activeReaders.Add(1)
				if activeWriters.Load() != 0 {
					t.Errorf("exclusive writer entered while shared reader active")
				}
				activeReaders.Add(-1)
				g.releaseShared()
			}
		}()
	}
	// 4 concurrent exclusive writers
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if err := g.acquireExclusive(ctx); err != nil {
					t.Errorf("acquireExclusive: %v", err)
					return
				}
				if activeReaders.Load() != 0 {
					t.Errorf("exclusive writer entered while readers active")
				}
				if prev := activeWriters.Add(1); prev != 1 {
					t.Errorf("multiple exclusive writers active: %d", prev)
				}
				activeWriters.Add(-1)
				g.releaseExclusive()
			}
		}()
	}
	// Cancelled contexts must never wedge the gate.
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if err := g.acquireShared(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquireShared=%v", err)
	}
	if err := g.acquireExclusive(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquireExclusive=%v", err)
	}
	wg.Wait()
	if got := g.state.Load(); got != 0 {
		t.Fatalf("gate state leaked after stress: 0x%x", got)
	}
}

func TestPostgreSQLTableWritersCacheAndZeroFsyncSteadyState(t *testing.T) {
	s := &directPoolService{}
	base := filepath.Join(t.TempDir(), "outbox")
	w, err := openPostgresTableWriters(base, directPoolAuthority, s)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	// Invalid / non-DML SQL must never be cached and must fail cleanly.
	for _, badSQL := range []string{"SELECT * FROM bench", "NOT VALID SQL", ""} {
		if _, err := w.Write(t.Context(), directPoolAuthority, gateway.Query{SQL: badSQL}); err == nil {
			t.Fatalf("expected error for %q", badSQL)
		}
	}

	// Warm up table creation (creates bench journal once).
	q := benchUpdateQuery()
	if _, err := w.Write(t.Context(), directPoolAuthority, q); err != nil {
		t.Fatal(err)
	}

	// Snapshot .direct reservation file info; 1,000 steady-state C8 writes must do 0 fsyncs/rewrites.
	directPath := base + ".direct"
	beforeInfo, err := os.Stat(directPath)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for c := 0; c < 8; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localQ := benchUpdateQuery()
			for i := 0; i < 125; i++ {
				if _, err := w.Write(t.Context(), directPoolAuthority, localQ); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
	afterInfo, err := os.Stat(directPath)
	if err != nil {
		t.Fatal(err)
	}
	if !beforeInfo.ModTime().Equal(afterInfo.ModTime()) || beforeInfo.Size() != afterInfo.Size() {
		t.Fatalf("direct reservation file changed during steady-state writes: before=%v/%d after=%v/%d",
			beforeInfo.ModTime(), beforeInfo.Size(), afterInfo.ModTime(), afterInfo.Size())
	}
	// Verify legacy lane remained clean (needsDrain == false).
	w.mu.Lock()
	var lane *postgresDurableWriter
	if idx, ok := w.lookupTableLocked("bench"); ok {
		lane = w.tablePairs[idx].lane
	}
	w.mu.Unlock()
	if lane == nil || lane.needsDrain.Load() {
		t.Fatalf("expected clean bench lane with needsDrain=false, got lane=%v needsDrain=%v", lane != nil, lane != nil && lane.needsDrain.Load())
	}
}

func TestPostgreSQLTableWritersDrainPreviousFlagTransitions(t *testing.T) {
	base := filepath.Join(t.TempDir(), "outbox")
	s := &legacyAndDirectService{postgresTableServiceStub: postgresTableServiceStub{blocked: "documents"}}
	legacy, err := openPostgresDurableWriter(base, directPoolAuthority, &s.postgresTableServiceStub, "documents")
	if err != nil {
		t.Fatal(err)
	}
	if legacy.needsDrain.Load() {
		t.Fatal("fresh empty writer should not need drain")
	}
	if _, err := legacy.Write(t.Context(), directPoolAuthority, gateway.Query{SQL: "INSERT INTO documents (id) VALUES ('1')"}); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("expected unknown outcome, got %v", err)
	}
	if !legacy.needsDrain.Load() {
		t.Fatal("writer with pending unresolved query must set needsDrain=true")
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	w, err := openPostgresTableWriters(base, directPoolAuthority, s)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	docIdx, docOK := w.lookupTableLocked("documents")
	if !docOK || !w.tablePairs[docIdx].lane.needsDrain.Load() {
		t.Fatal("reopened writer with pending query must set needsDrain=true")
	}
	if _, err := w.Write(t.Context(), directPoolAuthority, gateway.Query{SQL: "UPDATE documents SET n=n+1 WHERE id='2'"}); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("direct write must be blocked by pending legacy write, got %v", err)
	}
	s.mu.Lock()
	s.blocked = ""
	s.mu.Unlock()
	if _, err := w.Write(t.Context(), directPoolAuthority, gateway.Query{SQL: "UPDATE documents SET n=n+1 WHERE id='2'"}); err != nil {
		t.Fatalf("expected recovery + direct write success, got %v", err)
	}
	if w.tablePairs[docIdx].lane.needsDrain.Load() {
		t.Fatal("needsDrain must be cleared after legacy pending write resolves")
	}
}

func TestPostgreSQLTableGateMidWaitCancellations(t *testing.T) {
	// 1. Multiple queued exclusive writers (g.waiting > 1): cancelling one must
	// not lose wakeups for the remaining exclusive writer, nor leak writerBit.
	var g postgresTableGate
	if err := g.acquireShared(t.Context()); err != nil {
		t.Fatal(err)
	}
	w1Ctx, w1Cancel := context.WithCancel(t.Context())
	w1Done := make(chan error, 1)
	go func() {
		w1Done <- g.acquireExclusive(w1Ctx)
	}()
	w2Done := make(chan error, 1)
	go func() {
		err := g.acquireExclusive(t.Context())
		if err == nil {
			g.releaseExclusive()
		}
		w2Done <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		g.mu.Lock()
		n := g.waiting
		g.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 2 waiting exclusive writers, got %d", n)
		}
		time.Sleep(time.Millisecond)
	}
	// Queue a shared reader behind the waiting exclusive writers.
	rDone := make(chan error, 1)
	go func() {
		err := g.acquireShared(t.Context())
		if err == nil {
			g.releaseShared()
		}
		rDone <- err
	}()
	// Cancel w1 while w2 is still queued; w1 must return Canceled, w2 must wait.
	w1Cancel()
	if err := <-w1Done; !errors.Is(err, context.Canceled) {
		t.Fatalf("w1=%v, want context.Canceled", err)
	}
	// Release the initial shared reader: w2 must acquire & release, then rDone must acquire & release.
	g.releaseShared()
	select {
	case err := <-w2Done:
		if err != nil {
			t.Fatalf("w2=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("w2 lost wakeup after w1 canceled")
	}
	select {
	case err := <-rDone:
		if err != nil {
			t.Fatalf("rDone=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shared reader lost wakeup after w2 released")
	}
	if got := g.state.Load(); got != 0 {
		t.Fatalf("gate state leaked after multi-writer cancel: 0x%x", got)
	}

	// 2. High-contention mixed readers/writers with active mid-wait cancellations.
	var activeReaders, activeWriters atomic.Int64
	var wg sync.WaitGroup
	for r := 0; r < 12; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(10+((id+i)%50))*time.Microsecond)
				err := g.acquireShared(ctx)
				cancel()
				if err != nil {
					if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
						t.Errorf("unexpected shared error: %v", err)
					}
					continue
				}
				if activeWriters.Load() != 0 {
					t.Errorf("shared reader entered while writer active")
				}
				activeReaders.Add(1)
				if activeWriters.Load() != 0 {
					t.Errorf("writer entered while shared reader active")
				}
				activeReaders.Add(-1)
				g.releaseShared()
			}
		}(r)
	}
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(10+((id+i)%50))*time.Microsecond)
				err := g.acquireExclusive(ctx)
				cancel()
				if err != nil {
					if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
						t.Errorf("unexpected exclusive error: %v", err)
					}
					continue
				}
				if activeReaders.Load() != 0 {
					t.Errorf("writer entered while readers active")
				}
				if prev := activeWriters.Add(1); prev != 1 {
					t.Errorf("multiple writers active: %d", prev)
				}
				activeWriters.Add(-1)
				g.releaseExclusive()
			}
		}(w)
	}
	wg.Wait()
	if got := g.state.Load(); got != 0 {
		t.Fatalf("gate state leaked after cancellation storm: 0x%x", got)
	}
}
