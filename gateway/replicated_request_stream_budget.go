package gateway

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// durableRequestStreamSlack covers the per-wave command framing (headers,
// digests, route targets) a request's commands add to its mutation bytes.
const durableRequestStreamSlack = 256 << 10

// durableRequestStreamMaxWaiters bounds the requests queued for execution
// memory; one that finds the queue full is refused at once.
const durableRequestStreamMaxWaiters = 1024

// durableRequestNodeRetryCap bounds the pause between attempts to charge the
// node memory plan's query share.
const durableRequestNodeRetryCap = 16 * time.Millisecond

// ErrDurableRequestBudget refuses a request that could not reserve the
// gateway's request-execution memory before its deadline, or found the wait
// queue full. It is decided before the ledger Create, so nothing was
// admitted; the node is short of memory, not the request in conflict.
// PostgreSQL clients see SQLSTATE 53200 (out_of_memory): retry later.
var ErrDurableRequestBudget error = &durableSQLStateError{
	message: "gateway: no durable request execution memory before the deadline; nothing was written, retry later",
	state:   nodemem.SQLStateOutOfMemory,
}

// durableRequestStreamDemand is the execution memory of a request whose
// largest wave carries activeBytes of target payload: one plan page while it
// is read, the pending target, the wave command built from it, and the
// collected payload; the continuation it records; and framing. A request at
// the bound reserves the worst case.
func durableRequestStreamDemand(activeBytes uint64) int64 {
	if activeBytes > uint64(durableRequestStreamSlotBytes) {
		return int64(durableRequestStreamSlotBytes)
	}
	demand := uint64(requestledger.MaxPlanPageBytes) + uint64(requestledger.MaxContinuationRecordBytes) +
		durableRequestStreamSlack + 3*activeBytes
	if demand > uint64(durableRequestStreamSlotBytes) {
		demand = uint64(durableRequestStreamSlotBytes)
	}
	return int64(demand)
}

// durableRequestProgramDemand is the execution memory of a sealed program,
// from its contract's largest active payload.
func durableRequestProgramDemand(program DurableRequestLogicalProgram) int64 {
	return durableRequestStreamDemand(program.Contract.MaxActivePayloadBytes)
}

// durableRequestStreamGrant is one reservation; Release returns it.
type durableRequestStreamGrant struct {
	bytes int64
	node  *nodemem.Share
}

// Release returns the reservation. The zero grant releases nothing.
func (grant durableRequestStreamGrant) Release() {
	if grant.node != nil {
		grant.node.Release(grant.bytes)
	}
	if grant.bytes != 0 {
		durableRequestStreams.release(grant.bytes)
	}
}

// durableRequestStreamBudget is the gateway's request-execution memory. A
// request reserves its own demand; one that does not fit waits in arrival
// order, so a large request is not starved by small ones behind it.
type durableRequestStreamBudget struct {
	mu         sync.Mutex
	free       int64
	waiters    int
	head, tail *durableRequestStreamWaiter
}

type durableRequestStreamWaiter struct {
	need    int64
	granted bool
	next    *durableRequestStreamWaiter
	ready   chan struct{}
}

var durableRequestStreams = durableRequestStreamBudget{free: durableRequestStreamBudgetBytes}

var durableRequestStreamWaiters = memlife.NewPool(func() *durableRequestStreamWaiter {
	return &durableRequestStreamWaiter{ready: make(chan struct{}, 1)}
}, nil)

// durableRequestBudgetRefusal is the error of a reservation that ended
// unreserved: a caller's cancellation stays a cancellation; an expired
// deadline or a full queue is ErrDurableRequestBudget.
func durableRequestBudgetRefusal(ctx context.Context) error {
	if err := ctx.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return ErrDurableRequestBudget
}

// acquireDurableRequestStreamBytes reserves need bytes of the gateway budget
// and of the node memory plan's query share, waiting in arrival order until
// ctx ends. The uncontended path does not allocate.
func acquireDurableRequestStreamBytes(ctx context.Context, need int64) (durableRequestStreamGrant, error) {
	budget := &durableRequestStreams
	budget.mu.Lock()
	if budget.head == nil && budget.free >= need {
		budget.free -= need
		budget.mu.Unlock()
		return chargeDurableRequestNode(ctx, need)
	}
	if ctx.Err() != nil || budget.waiters >= durableRequestStreamMaxWaiters {
		budget.mu.Unlock()
		return durableRequestStreamGrant{}, durableRequestBudgetRefusal(ctx)
	}
	waiter := durableRequestStreamWaiters.Get()
	waiter.need, waiter.granted, waiter.next = need, false, nil
	if budget.tail == nil {
		budget.head = waiter
	} else {
		budget.tail.next = waiter
	}
	budget.tail = waiter
	budget.waiters++
	budget.mu.Unlock()
	select {
	case <-waiter.ready:
		durableRequestStreamWaiters.Put(waiter)
		return chargeDurableRequestNode(ctx, need)
	case <-ctx.Done():
	}
	budget.mu.Lock()
	if waiter.granted {
		budget.mu.Unlock()
		<-waiter.ready
		durableRequestStreamWaiters.Put(waiter)
		budget.release(need)
		return durableRequestStreamGrant{}, durableRequestBudgetRefusal(ctx)
	}
	var previous *durableRequestStreamWaiter
	for current := budget.head; current != nil; previous, current = current, current.next {
		if current == waiter {
			if previous == nil {
				budget.head = current.next
			} else {
				previous.next = current.next
			}
			if budget.tail == current {
				budget.tail = previous
			}
			budget.waiters--
			break
		}
	}
	waiter.next = nil
	// The departed waiter may have been the one blocking the queue head.
	budget.grantLocked()
	budget.mu.Unlock()
	durableRequestStreamWaiters.Put(waiter)
	return durableRequestStreamGrant{}, durableRequestBudgetRefusal(ctx)
}

// chargeDurableRequestNode charges a granted reservation to the node memory
// plan's query share when the process installed one, retrying until ctx ends
// while the share is full. A request that cannot be charged returns its
// budget bytes.
func chargeDurableRequestNode(ctx context.Context, need int64) (durableRequestStreamGrant, error) {
	ledger := nodemem.Installed()
	if ledger == nil {
		return durableRequestStreamGrant{bytes: need}, nil
	}
	share := ledger.Share(nodemem.ShareQuery)
	if share.TryReserve(need) {
		return durableRequestStreamGrant{bytes: need, node: share}, nil
	}
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
	for wait := time.Millisecond; ; wait = min(2*wait, durableRequestNodeRetryCap) {
		select {
		case <-ctx.Done():
			durableRequestStreams.release(need)
			return durableRequestStreamGrant{}, durableRequestBudgetRefusal(ctx)
		case <-timer.C:
		}
		if share.TryReserve(need) {
			return durableRequestStreamGrant{bytes: need, node: share}, nil
		}
		timer.Reset(wait)
	}
}

func (budget *durableRequestStreamBudget) release(bytes int64) {
	budget.mu.Lock()
	budget.free += bytes
	budget.grantLocked()
	budget.mu.Unlock()
}

func (budget *durableRequestStreamBudget) grantLocked() {
	for budget.head != nil && budget.head.need <= budget.free {
		waiter := budget.head
		budget.head = waiter.next
		if budget.head == nil {
			budget.tail = nil
		}
		waiter.next = nil
		budget.waiters--
		budget.free -= waiter.need
		waiter.granted = true
		waiter.ready <- struct{}{}
	}
}
