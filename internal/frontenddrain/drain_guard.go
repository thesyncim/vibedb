package frontenddrain

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrDrainInProgress is returned by DrainCoordinator.AdmitSession when a
	// frontend drain has closed new session admission.
	ErrDrainInProgress = errors.New("frontenddrain: session admission rejected while frontend drain is in progress")
	// ErrDrainAlreadyStarted is returned when StartDrain is called while a
	// different drain is already active.
	ErrDrainAlreadyStarted = errors.New("frontenddrain: frontend drain already active")
	// ErrDrainTimedOut is returned when WaitDrain exceeds its bounded deadline
	// while frontend sessions remain unreleased.
	ErrDrainTimedOut = errors.New("frontenddrain: frontend drain stalled past deadline")
	// ErrDrainIDMismatch is returned when CompleteDrain or AbortDrain names a
	// drain ID that does not match the active drain.
	ErrDrainIDMismatch = errors.New("frontenddrain: drain ID does not match active drain")
)

// DrainTimeoutError reports a bounded frontend drain that exceeded its
// deadline with active sessions still holding leases.
type DrainTimeoutError struct {
	DrainID        [32]byte
	ActiveSessions uint64
	Elapsed        time.Duration
}

func (e *DrainTimeoutError) Error() string {
	return fmt.Sprintf("%v: %d active session(s) remained after %s", ErrDrainTimedOut, e.ActiveSessions, e.Elapsed)
}

func (e *DrainTimeoutError) Unwrap() []error {
	return []error{ErrDrainTimedOut, context.DeadlineExceeded}
}

// CoordinatorState describes the live lifecycle phase of a DrainCoordinator.
type CoordinatorState uint8

const (
	CoordinatorOpen CoordinatorState = iota
	CoordinatorDraining
	CoordinatorDrained
)

const (
	coordDrainingBit = uint64(1 << 63)
	coordWaiterBit   = uint64(1 << 62)
	coordActiveMask  = ^(coordDrainingBit | coordWaiterBit)
)

// SessionLease is a zero-allocation value handle representing one admitted
// frontend session or request. Release is idempotent.
type SessionLease struct {
	coord  *DrainCoordinator
	active bool
}

// Valid reports whether lease currently holds an admitted frontend slot.
func (l *SessionLease) Valid() bool { return l != nil && l.active && l.coord != nil }

// Release releases the frontend session slot exactly once.
func (l *SessionLease) Release() bool {
	if l == nil || !l.active || l.coord == nil {
		return false
	}
	l.active = false
	l.coord.releaseSession()
	return true
}

// DrainMetrics is a lock-free diagnostic snapshot of DrainCoordinator health.
type DrainMetrics struct {
	State               CoordinatorState
	ActiveSessions      uint64
	ActiveDrainID       [32]byte
	RejectedDraining    uint64
	DrainsStarted       uint64
	DrainsCompleted     uint64
	DrainsStalled       uint64
	DrainsCanceled      uint64
	DrainsAborted       uint64
	PanicCleanups       uint64
	CanceledBeforeAdmit uint64
}

// DrainCoordinator manages steady-state frontend session admission against
// bounded, leak-free frontend drains. Steady-state AdmitSession and Release
// perform a single atomic CAS with zero heap allocations.
type DrainCoordinator struct {
	// Hot lock-free admission word isolated on its own 128-byte cache line.
	state atomic.Uint64 // bit 63: draining, bit 62: waiter sleeping, bits 0..61: active sessions
	_     [120]byte

	mu            sync.Mutex
	activeDrainID [32]byte
	drained       bool
	waitCh        chan struct{}

	// Atomic diagnostic counters.
	coordState          atomic.Uint32
	rejectedDraining    atomic.Uint64
	drainsStarted       atomic.Uint64
	drainsCompleted     atomic.Uint64
	drainsStalled       atomic.Uint64
	drainsCanceled      atomic.Uint64
	drainsAborted       atomic.Uint64
	panicCleanups       atomic.Uint64
	canceledBeforeAdmit atomic.Uint64
}

// NewDrainCoordinator returns an open DrainCoordinator.
func NewDrainCoordinator() *DrainCoordinator { return &DrainCoordinator{} }

// AdmitSession acquires a frontend session slot if no drain is active.
// Steady-state calls perform zero allocations.
func (c *DrainCoordinator) AdmitSession() (SessionLease, error) {
	if c == nil {
		return SessionLease{}, nil
	}
	for {
		cur := c.state.Load()
		if cur&coordDrainingBit != 0 {
			c.rejectedDraining.Add(1)
			return SessionLease{}, ErrDrainInProgress
		}
		if cur&coordActiveMask == coordActiveMask {
			c.rejectedDraining.Add(1)
			return SessionLease{}, ErrDrainInProgress
		}
		if c.state.CompareAndSwap(cur, cur+1) {
			return SessionLease{coord: c, active: true}, nil
		}
	}
}

func (c *DrainCoordinator) releaseSession() {
	for {
		cur := c.state.Load()
		if cur&coordActiveMask == 0 {
			return
		}
		next := cur - 1
		if c.state.CompareAndSwap(cur, next) {
			if next == (coordDrainingBit | coordWaiterBit) {
				c.wakeWaiter()
			}
			return
		}
	}
}

func (c *DrainCoordinator) wakeWaiter() {
	c.mu.Lock()
	if c.waitCh != nil {
		close(c.waitCh)
		c.waitCh = nil
	}
	c.state.And(^coordWaiterBit)
	c.mu.Unlock()
}

// WithSession admits a frontend session, runs fn, and guarantees leak-free
// release on normal return, context cancellation, or panic (recording
// PanicCleanups before propagating the panic).
func (c *DrainCoordinator) WithSession(ctx context.Context, fn func(context.Context) error) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			if c != nil {
				c.canceledBeforeAdmit.Add(1)
			}
			return err
		}
	}
	lease, err := c.AdmitSession()
	if err != nil {
		return err
	}
	completed := false
	defer func() {
		if !completed {
			if lease.Release() && c != nil {
				c.panicCleanups.Add(1)
			}
			return
		}
		lease.Release()
	}()
	err = fn(ctx)
	completed = true
	return err
}

// StartDrain closes admission for drainID. Calling StartDrain with the same
// non-zero drainID while already draining is idempotent.
func (c *DrainCoordinator) StartDrain(drainID [32]byte) error {
	if c == nil || drainID == ([32]byte{}) {
		return ErrPreparedAckWire
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state.Load()&coordDrainingBit != 0 {
		if c.activeDrainID == drainID {
			return nil
		}
		return ErrDrainAlreadyStarted
	}
	c.activeDrainID = drainID
	c.drained = false
	for {
		cur := c.state.Load()
		if c.state.CompareAndSwap(cur, cur|coordDrainingBit) {
			break
		}
	}
	c.coordState.Store(uint32(CoordinatorDraining))
	c.drainsStarted.Add(1)
	return nil
}

// WaitDrain waits until all sessions admitted before StartDrain release,
// bounded by both ctx and maxWait (when maxWait > 0). Zero active sessions
// complete immediately with zero allocations.
func (c *DrainCoordinator) WaitDrain(ctx context.Context, drainID [32]byte, maxWait time.Duration) error {
	if c == nil || drainID == ([32]byte{}) {
		return ErrPreparedAckWire
	}
	c.mu.Lock()
	if c.state.Load()&coordDrainingBit == 0 || c.activeDrainID != drainID {
		c.mu.Unlock()
		return ErrDrainIDMismatch
	}
	if c.state.Load()&coordActiveMask == 0 {
		c.drained = true
		c.coordState.Store(uint32(CoordinatorDrained))
		c.drainsCompleted.Add(1)
		c.mu.Unlock()
		return nil
	}
	start := time.Now()
	var ch chan struct{}
	for {
		cur := c.state.Load()
		if cur&coordActiveMask == 0 {
			c.drained = true
			c.coordState.Store(uint32(CoordinatorDrained))
			c.drainsCompleted.Add(1)
			c.mu.Unlock()
			return nil
		}
		if ch == nil {
			ch = make(chan struct{})
			c.waitCh = ch
		}
		if c.state.CompareAndSwap(cur, cur|coordWaiterBit) {
			break
		}
	}
	c.mu.Unlock()

	cleanupWaiter := func() {
		c.mu.Lock()
		if c.waitCh == ch {
			c.waitCh = nil
			c.state.And(^coordWaiterBit)
		}
		c.mu.Unlock()
	}

	var timer *time.Timer
	var timerCh <-chan time.Time
	if maxWait > 0 {
		timer = time.NewTimer(maxWait)
		defer timer.Stop()
		timerCh = timer.C
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	select {
	case <-ch:
		cleanupWaiter()
		c.mu.Lock()
		if c.activeDrainID == drainID && c.state.Load()&coordDrainingBit != 0 && c.state.Load()&coordActiveMask == 0 {
			c.drained = true
			c.coordState.Store(uint32(CoordinatorDrained))
			c.drainsCompleted.Add(1)
			c.mu.Unlock()
			return nil
		}
		c.mu.Unlock()
		return ErrDrainIDMismatch
	case <-timerCh:
		cleanupWaiter()
		if c.state.Load()&coordActiveMask == 0 {
			c.mu.Lock()
			if c.activeDrainID == drainID && c.state.Load()&coordDrainingBit != 0 {
				c.drained = true
				c.coordState.Store(uint32(CoordinatorDrained))
				c.drainsCompleted.Add(1)
				c.mu.Unlock()
				return nil
			}
			c.mu.Unlock()
		}
		c.drainsStalled.Add(1)
		return &DrainTimeoutError{
			DrainID:        drainID,
			ActiveSessions: c.state.Load() & coordActiveMask,
			Elapsed:        time.Since(start),
		}
	case <-ctxDone:
		cleanupWaiter()
		if c.state.Load()&coordActiveMask == 0 {
			c.mu.Lock()
			if c.activeDrainID == drainID && c.state.Load()&coordDrainingBit != 0 {
				c.drained = true
				c.coordState.Store(uint32(CoordinatorDrained))
				c.drainsCompleted.Add(1)
				c.mu.Unlock()
				return nil
			}
			c.mu.Unlock()
		}
		c.drainsCanceled.Add(1)
		return ctx.Err()
	}
}

// AbortDrain rolls back an active or stalled drain matching drainID so normal
// frontend session admission resumes instead of wedging permanently.
func (c *DrainCoordinator) AbortDrain(drainID [32]byte) error {
	if c == nil || drainID == ([32]byte{}) {
		return ErrPreparedAckWire
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state.Load()&coordDrainingBit == 0 || c.activeDrainID != drainID {
		return ErrDrainIDMismatch
	}
	if c.waitCh != nil {
		close(c.waitCh)
		c.waitCh = nil
	}
	c.activeDrainID = [32]byte{}
	c.drained = false
	c.state.And(^(coordDrainingBit | coordWaiterBit))
	c.coordState.Store(uint32(CoordinatorOpen))
	c.drainsAborted.Add(1)
	return nil
}

// ActiveSessions returns the live admitted session count.
func (c *DrainCoordinator) ActiveSessions() uint64 {
	if c == nil {
		return 0
	}
	return c.state.Load() & coordActiveMask
}

// Metrics returns a detached diagnostic snapshot.
func (c *DrainCoordinator) Metrics() DrainMetrics {
	if c == nil {
		return DrainMetrics{}
	}
	c.mu.Lock()
	id := c.activeDrainID
	c.mu.Unlock()
	return DrainMetrics{
		State:               CoordinatorState(c.coordState.Load()),
		ActiveSessions:      c.state.Load() & coordActiveMask,
		ActiveDrainID:       id,
		RejectedDraining:    c.rejectedDraining.Load(),
		DrainsStarted:       c.drainsStarted.Load(),
		DrainsCompleted:     c.drainsCompleted.Load(),
		DrainsStalled:       c.drainsStalled.Load(),
		DrainsCanceled:      c.drainsCanceled.Load(),
		DrainsAborted:       c.drainsAborted.Load(),
		PanicCleanups:       c.panicCleanups.Load(),
		CanceledBeforeAdmit: c.canceledBeforeAdmit.Load(),
	}
}
