package exchange

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestMailboxDeadlineExpiryReleasesQueuedMemory(t *testing.T) {
	spec := testSpec()
	spec.DeadlineUnixNano = time.Now().Add(25 * time.Millisecond).UnixNano()
	box := newMailbox(spec)

	payload := bytes.Repeat([]byte("z"), 32)
	if err := box.Push(context.Background(), Batch{
		Producer: 0, Sequence: 0, Rows: 2, Data: payload,
	}); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if st := box.Statistics(); st.QueuedBatches != 1 || st.QueuedBytes != 32 {
		t.Fatalf("pre-expiry stats = %+v, want 1 batch / 32 bytes", st)
	}

	time.Sleep(35 * time.Millisecond)

	// Observing expiry via Err() (before Cancel/Reap) must drop queued batches immediately.
	if err := box.Err(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Err() = %v, want DeadlineExceeded", err)
	}
	st := box.Statistics()
	if st.QueuedBatches != 0 || st.QueuedRows != 0 || st.QueuedBytes != 0 {
		t.Fatalf("post-expiry stats = %+v, want zero queued ownership", st)
	}
	box.mu.Lock()
	for i, b := range box.queue {
		if b.Data != nil {
			box.mu.Unlock()
			t.Fatalf("queue slot %d still retains Batch.Data after deadline expiry", i)
		}
	}
	box.mu.Unlock()
}

func TestMailboxCancelBroadcastsToManyWaiters(t *testing.T) {
	const numProducers = 16
	spec := testSpec()
	spec.Producers = numProducers
	spec.QueuedBatches = 1
	spec.ProducerBatches = 1
	spec.BufferedRows = 16
	spec.BufferedBytes = 1024
	spec.TotalRows = 1024
	spec.TotalBytes = 65536
	box := newMailbox(spec)

	// Fill the single queue slot with producer 0.
	if err := box.Push(context.Background(), Batch{
		Producer: 0, Sequence: 0, Rows: 1, Data: []byte("full"),
	}); err != nil {
		t.Fatalf("initial Push: %v", err)
	}

	// Park 15 other producers on backpressure.
	errs := make(chan error, numProducers-1)
	var wg sync.WaitGroup
	for p := uint16(1); p < numProducers; p++ {
		wg.Add(1)
		go func(prod uint16) {
			defer wg.Done()
			errs <- box.Push(context.Background(), Batch{
				Producer: prod, Sequence: 0, Rows: 1, Data: []byte("wait"),
			})
		}(p)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		box.mu.Lock()
		pw := box.pushWaiters
		box.mu.Unlock()
		if pw == numProducers-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d producers to block (got %d)", numProducers-1, pw)
		}
		runtime.Gosched()
	}

	boom := errors.New("stage aborted")
	box.Cancel(boom)
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, boom) {
			t.Fatalf("blocked producer returned %v, want %v", err, boom)
		}
	}
	if st := box.Statistics(); st.QueuedBatches != 0 || st.QueuedBytes != 0 {
		t.Fatalf("stats after cancel = %+v, want zero", st)
	}
}
