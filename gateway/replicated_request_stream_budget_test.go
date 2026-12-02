package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// takeDurableRequestStreamBudget reserves everything but leave bytes and
// returns the reservation's release.
func takeDurableRequestStreamBudget(t *testing.T, leave int64) func() {
	t.Helper()
	durableRequestStreams.mu.Lock()
	if durableRequestStreams.head != nil || durableRequestStreams.free != durableRequestStreamBudgetBytes {
		durableRequestStreams.mu.Unlock()
		t.Fatalf("budget is in use: free=%d", durableRequestStreams.free)
	}
	taken := durableRequestStreams.free - leave
	durableRequestStreams.free = leave
	durableRequestStreams.mu.Unlock()
	return func() { durableRequestStreams.release(taken) }
}

func TestDurableRequestStreamDemandFollowsTheRequest(t *testing.T) {
	worstOwned := requestledger.MaxPlanPageBytes + durableRequestMaxTargetFrameBytes +
		replication.MaxCommandBytes + requestledger.MaxContinuationRecordBytes + (8 << 20)
	if durableRequestStreamSlotBytes < worstOwned {
		t.Fatalf("slot=%d cannot hold conservative owned bytes=%d", durableRequestStreamSlotBytes, worstOwned)
	}
	if durableRequestStreamSlotBytes > durableRequestStreamBudgetBytes {
		t.Fatalf("slot=%d exceeds budget=%d", durableRequestStreamSlotBytes, durableRequestStreamBudgetBytes)
	}
	small := durableRequestStreamDemand(4 << 10)
	if small >= int64(durableRequestStreamSlotBytes)/4 {
		t.Fatalf("a two-row request reserves %d of a %d worst case", small, durableRequestStreamSlotBytes)
	}
	if got := durableRequestStreamBudgetBytes / small; got < 32 {
		t.Fatalf("only %d small requests fit the budget", got)
	}
	if got := durableRequestStreamDemand(1 << 40); got != int64(durableRequestStreamSlotBytes) {
		t.Fatalf("an oversized bound reserves %d, want the worst case %d", got, durableRequestStreamSlotBytes)
	}
}

func TestDurableRequestStreamBudgetFastPathDoesNotAllocate(t *testing.T) {
	need := durableRequestStreamDemand(4 << 10)
	allocs := testing.AllocsPerRun(200, func() {
		grant, err := acquireDurableRequestStreamBytes(context.Background(), need)
		if err != nil {
			t.Fatal(err)
		}
		grant.Release()
	})
	if allocs != 0 {
		t.Fatalf("uncontended admission allocates %.1f per request", allocs)
	}
}

// Waiters are granted in arrival order: a small request that would fit does
// not pass a large one queued ahead of it.
func TestDurableRequestStreamBudgetIsFIFO(t *testing.T) {
	const small, large = 1 << 20, 8 << 20
	restore := takeDurableRequestStreamBudget(t, small)
	order := make(chan int64, 2)
	hold := make(chan struct{})
	waiting := func(need int64) {
		go func() {
			grant, err := acquireDurableRequestStreamBytes(t.Context(), need)
			if err != nil {
				order <- -1
				return
			}
			order <- need
			if need == large {
				<-hold
			}
			grant.Release()
		}()
	}
	waitQueued := func(n int) {
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			durableRequestStreams.mu.Lock()
			queued := 0
			for waiter := durableRequestStreams.head; waiter != nil; waiter = waiter.next {
				queued++
			}
			durableRequestStreams.mu.Unlock()
			if queued == n {
				return
			}
		}
		t.Fatalf("waiters never queued %d", n)
	}
	waiting(large)
	waitQueued(1)
	waiting(small)
	waitQueued(2)
	select {
	case got := <-order:
		t.Fatalf("a waiter passed the queue head: %d", got)
	case <-time.After(20 * time.Millisecond):
	}
	// Freeing exactly the head's need admits the head alone; the small
	// waiter is admitted only when the head releases.
	durableRequestStreams.release(large - small)
	if first := <-order; first != large {
		t.Fatalf("first grant %d; want the queue head %d", first, large)
	}
	select {
	case got := <-order:
		t.Fatalf("a waiter was granted beyond the free budget: %d", got)
	case <-time.After(20 * time.Millisecond):
	}
	close(hold)
	if second := <-order; second != small {
		t.Fatalf("second grant %d; want %d", second, small)
	}
	durableRequestStreams.mu.Lock()
	durableRequestStreams.free -= large - small
	durableRequestStreams.mu.Unlock()
	restore()
}

// A request that waits out its deadline is refused definitely, before its
// Create: SQLSTATE 53200, not a serialization failure and not an unknown
// outcome. Its departure lets the waiters behind it proceed.
func TestDurableRequestStreamBudgetDeadlineIsAResourceRefusal(t *testing.T) {
	const small, large = 1 << 20, 8 << 20
	restore := takeDurableRequestStreamBudget(t, small)
	defer restore()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	behind := make(chan error, 1)
	go func() {
		for {
			durableRequestStreams.mu.Lock()
			queued := durableRequestStreams.head != nil
			durableRequestStreams.mu.Unlock()
			if queued {
				break
			}
			time.Sleep(time.Millisecond)
		}
		grant, err := acquireDurableRequestStreamBytes(t.Context(), small)
		if err == nil {
			grant.Release()
		}
		behind <- err
	}()
	_, err := acquireDurableRequestStreamBytes(ctx, large)
	if !errors.Is(err, ErrDurableRequestBudget) {
		t.Fatalf("expired wait: %v", err)
	}
	if err := <-behind; err != nil {
		t.Fatalf("waiter behind an expired head: %v", err)
	}
	refused := wrapDistributedTxError(interactiveBudgetRefusal(err))
	var diagnostic interface{ SQLState() string }
	if !errors.As(refused, &diagnostic) || diagnostic.SQLState() != nodemem.SQLStateOutOfMemory {
		t.Fatalf("a COMMIT that never got execution memory: %v", refused)
	}
	if errors.Is(refused, ErrInteractiveCommitNotAdmitted) || errors.Is(refused, driver.ErrTransactionConflict) ||
		errors.Is(refused, durable.ErrCommitOutcomeUnknown) || !errors.Is(refused, ErrDurableSQLNotAdmitted) {
		t.Fatalf("a resource refusal reported as a serialization failure: %v", refused)
	}
}

// A caller's cancellation is not a resource refusal.
func TestDurableRequestStreamBudgetCancelStaysACancel(t *testing.T) {
	restore := takeDurableRequestStreamBudget(t, 0)
	defer restore()
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(10*time.Millisecond, cancel)
	_, err := acquireDurableRequestStreamBytes(ctx, 1<<20)
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrDurableRequestBudget) {
		t.Fatalf("cancelled wait: %v", err)
	}
}

// The wait queue is bounded: a request that finds it full is refused at once.
func TestDurableRequestStreamBudgetQueueIsBounded(t *testing.T) {
	restore := takeDurableRequestStreamBudget(t, 0)
	defer restore()
	durableRequestStreams.mu.Lock()
	durableRequestStreams.waiters = durableRequestStreamMaxWaiters
	durableRequestStreams.mu.Unlock()
	defer func() {
		durableRequestStreams.mu.Lock()
		durableRequestStreams.waiters = 0
		durableRequestStreams.mu.Unlock()
	}()
	started := time.Now()
	if _, err := acquireDurableRequestStreamBytes(t.Context(), 1<<20); !errors.Is(err, ErrDurableRequestBudget) {
		t.Fatalf("full queue: %v", err)
	}
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("a full queue made the request wait %v", waited)
	}
}

// A reservation is charged to the node memory plan's query share. While the
// share is full the request waits; at its deadline it is refused with 53200
// and returns its gateway bytes.
func TestDurableRequestStreamBudgetChargesTheNodeQueryShare(t *testing.T) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(1 << 30))
	nodemem.Install(ledger)
	defer nodemem.Install(nil)
	share := ledger.Share(nodemem.ShareQuery)
	need := durableRequestStreamDemand(4 << 10)
	grant, err := acquireDurableRequestStreamBytes(t.Context(), need)
	if err != nil {
		t.Fatal(err)
	}
	if share.Used() != need {
		t.Fatalf("query share charged %d, want %d", share.Used(), need)
	}
	grant.Release()
	if share.Used() != 0 {
		t.Fatalf("query share keeps %d after release", share.Used())
	}

	share.Add(share.Limit())
	defer share.Add(-share.Limit())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err := acquireDurableRequestStreamBytes(ctx, need); !errors.Is(err, ErrDurableRequestBudget) {
		t.Fatalf("full query share: %v", err)
	}
	durableRequestStreams.mu.Lock()
	free := durableRequestStreams.free
	durableRequestStreams.mu.Unlock()
	if free != durableRequestStreamBudgetBytes {
		t.Fatalf("a refused request kept %d gateway bytes", durableRequestStreamBudgetBytes-free)
	}
}
