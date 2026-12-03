package gateway

import (
	"context"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// durableRequestPinRenewWorkers bounds the renewals in flight at once across
// the gateway. Renewals of different pins proceed in parallel; the per-pin
// session latch still serializes a renewal with the request's own pin work.
const durableRequestPinRenewWorkers = 16

// durableRequestPinRenewRetry paces a renewal whose round failed without
// proving the lease gone (no leader, outcome unknown). It is pacing only:
// the replicated clock decides whether the lease is still live.
const durableRequestPinRenewRetry = 50 * time.Millisecond

// durableRequestPinRenewer renews the execution-pin leases of the requests
// this gateway is driving, independent of which wave each request has in
// flight. It is one per gateway authority. Its state is one entry per held
// pin, bounded by the requests in flight; one scheduler goroutine and a fixed
// pool of workers run only while some pin is held, and stop when none is.
type durableRequestPinRenewer struct {
	renew func(context.Context, DurableRequestTypedExecutionContext) (executionpin.LeaseCertificate, error)
	now   func() int64

	mu sync.Mutex
	// idle is signalled whenever a renewal round finishes.
	idle    *sync.Cond
	holds   map[*DurableRequestPinHold]struct{}
	running bool
	wake    chan struct{}
	// renewals counts the renewal rounds the driver ran, for tests.
	renewals int
}

// DurableRequestPinHold is one request's claim on renewals of its pin. The
// request updates it with each lease it acquires and releases it when it no
// longer needs side-effect authority: at its terminal stage, or on return.
type DurableRequestPinHold struct {
	renewer *durableRequestPinRenewer

	// Guarded by renewer.mu.
	execution DurableRequestTypedExecutionContext
	due       int64 // local wall nanoseconds at which to try a renewal
	busy      bool
	released  bool
}

func newDurableRequestPinRenewer(
	renew func(context.Context, DurableRequestTypedExecutionContext) (executionpin.LeaseCertificate, error),
	now func() int64,
) *durableRequestPinRenewer {
	renewer := &durableRequestPinRenewer{
		renew: renew, now: now,
		holds: make(map[*DurableRequestPinHold]struct{}),
		wake:  make(chan struct{}, 1),
	}
	renewer.idle = sync.NewCond(&renewer.mu)
	return renewer
}

// HoldExecutionPin registers a request's pin for renewal. The returned hold
// is updated with each newer lease and released when the request is done.
func (authority *NativeDurableRequestExecutionPinAuthority) HoldExecutionPin() *DurableRequestPinHold {
	if authority == nil || authority.renewer == nil {
		return nil
	}
	return &DurableRequestPinHold{renewer: authority.renewer, released: true}
}

// Update records the lease the request currently holds. The next renewal is
// tried once the lease is within its renewal threshold, by the local clock; the renewal
// itself is judged on the replicated clock.
func (hold *DurableRequestPinHold) Update(execution DurableRequestTypedExecutionContext) {
	if hold == nil || !execution.ExecutionPinLease.Valid() {
		return
	}
	renewer := hold.renewer
	renewer.mu.Lock()
	hold.execution = execution
	hold.due = durableRequestPinRenewDue(execution.ExecutionPinLease)
	hold.released = false
	renewer.holds[hold] = struct{}{}
	start := !renewer.running
	renewer.running = true
	renewer.mu.Unlock()
	if start {
		go renewer.run()
	} else {
		renewer.signal()
	}
}

// Release stops renewals for this hold and waits for a renewal round already
// in flight, so the lease the caller reads next is the one its following
// commands must match.
func (hold *DurableRequestPinHold) Release() {
	if hold == nil {
		return
	}
	renewer := hold.renewer
	renewer.mu.Lock()
	hold.released = true
	delete(renewer.holds, hold)
	for hold.busy {
		renewer.idle.Wait()
	}
	renewer.mu.Unlock()
	renewer.signal()
}

// Fresh returns the newest lease this hold knows for the request's pin, when
// it is the same acquisition and epoch as current and, by the local clock
// hint, is not yet due for renewal. A wave may then skip its pin re-read: the
// side-effect fence still reads the pin before every side effect, and a lease
// that moved or lapsed sends the wave back through a full acquisition.
func (hold *DurableRequestPinHold) Fresh(current executionpin.LeaseCertificate) (executionpin.LeaseCertificate, bool) {
	if hold == nil || !current.Valid() {
		return executionpin.LeaseCertificate{}, false
	}
	renewer := hold.renewer
	renewer.mu.Lock()
	known := hold.execution.ExecutionPinLease
	released := hold.released
	renewer.mu.Unlock()
	lease := current
	if !released && known.Valid() && known.PinID == current.PinID &&
		known.AcquireCertificateDigest == current.AcquireCertificateDigest &&
		known.Controller == current.Controller && known.ControllerEpoch == current.ControllerEpoch &&
		known.Revision > current.Revision {
		lease = known
	}
	now := renewer.now()
	if released || now <= 0 || durableRequestPinNeedsRenewal(lease, hlc.Timestamp{WallTime: now}) {
		return executionpin.LeaseCertificate{}, false
	}
	return lease, true
}

// Renewed returns the lease this hold's last renewal installed when it is a
// later lease of current's acquisition, controller and epoch. The driver
// records the lease its Renew's own completion proof installed (or a leader
// read of the pin when no renewal was due). A wave fence admits it only when
// the fence's own pin read holds exactly that lease, so no second read is
// needed and a stale or foreign lease is never admitted.
func (hold *DurableRequestPinHold) Renewed(current executionpin.LeaseCertificate) (executionpin.LeaseCertificate, bool) {
	if hold == nil || hold.renewer == nil || !current.Valid() {
		return executionpin.LeaseCertificate{}, false
	}
	renewer := hold.renewer
	renewer.mu.Lock()
	known := hold.execution.ExecutionPinLease
	released := hold.released
	renewer.mu.Unlock()
	if released || !durableRequestPinRenewalOf(current, known) {
		return executionpin.LeaseCertificate{}, false
	}
	return known, true
}

func durableRequestPinRenewDue(lease executionpin.LeaseCertificate) int64 {
	within := durableRequestPinRenewThreshold(lease)
	if lease.LeaseExpiry <= within {
		return 0
	}
	due := lease.LeaseExpiry - within
	if due > uint64(1<<63-1) {
		return 1<<63 - 1
	}
	return int64(due)
}

func (renewer *durableRequestPinRenewer) signal() {
	select {
	case renewer.wake <- struct{}{}:
	default:
	}
}

// run schedules renewals until no pin is held. The timer only paces the
// next attempt; whether a lease needs renewing, and whether it is still
// live, is decided by the pin read and replicated apply.
func (renewer *durableRequestPinRenewer) run() {
	work := make(chan *DurableRequestPinHold)
	var workers sync.WaitGroup
	for range durableRequestPinRenewWorkers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for hold := range work {
				renewer.renewOne(hold)
			}
		}()
	}
	defer func() {
		close(work)
		workers.Wait()
	}()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		now := renewer.now()
		ready, next, held := renewer.collect(now)
		if !held {
			return
		}
		for _, hold := range ready {
			work <- hold
		}
		wait := time.Hour
		if next != 1<<63-1 {
			wait = time.Duration(next - now)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)
		select {
		case <-renewer.wake:
		case <-timer.C:
		}
	}
}

// collect marks the holds due at now busy and returns them, with the
// earliest later due time. held is false, and the scheduler stops, when no
// pin is held.
func (renewer *durableRequestPinRenewer) collect(now int64) (ready []*DurableRequestPinHold, next int64, held bool) {
	renewer.mu.Lock()
	defer renewer.mu.Unlock()
	next = 1<<63 - 1
	if len(renewer.holds) == 0 {
		renewer.running = false
		return nil, next, false
	}
	for hold := range renewer.holds {
		if hold.busy {
			continue
		}
		if hold.due <= now {
			hold.busy = true
			ready = append(ready, hold)
		} else if hold.due < next {
			next = hold.due
		}
	}
	return ready, next, true
}

// renewOne runs one renewal round for hold and schedules its next one.
func (renewer *durableRequestPinRenewer) renewOne(hold *DurableRequestPinHold) {
	renewer.mu.Lock()
	execution, released := hold.execution, hold.released
	renewer.renewals++
	renewer.mu.Unlock()
	var lease executionpin.LeaseCertificate
	var err error
	if !released {
		// One round is bounded by the renewal threshold of the lease it
		// renews, so a stuck round cannot outlive the remainder it is racing:
		// 2.5 s for the initial lease, 10 s for a renewed one.
		timeout := time.Duration(durableRequestPinRenewThreshold(execution.ExecutionPinLease))
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		lease, err = renewer.renew(ctx, execution)
		cancel()
	}
	renewer.mu.Lock()
	hold.busy = false
	renewer.idle.Broadcast()
	switch {
	case hold.released:
	case err == nil && lease.Valid():
		if lease.Revision >= hold.execution.ExecutionPinLease.Revision {
			hold.execution.ExecutionPinLease = lease
		}
		hold.due = durableRequestPinRenewDue(lease)
	case err == errDurableRequestPinNotHeld:
		// The lease is gone or lapsed: renewing cannot restore it. The
		// request's next pin acquisition recovers it, with a new epoch.
		delete(renewer.holds, hold)
	default:
		hold.due = renewer.now() + int64(durableRequestPinRenewRetry)
	}
	renewer.mu.Unlock()
	renewer.signal()
}
