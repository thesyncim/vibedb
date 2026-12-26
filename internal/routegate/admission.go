package routegate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrDrainActive is returned by AdmissionGate.TryAcquireHold when an
	// exclusive topology drain is pending or active.
	ErrDrainActive = errors.New("routegate: admission rejected while exclusive drain is active")
	// ErrDrainAlreadyActive is returned when BeginDrain is called while
	// another drain is already in progress on the gate.
	ErrDrainAlreadyActive = errors.New("routegate: exclusive drain already active")
	// ErrDrainStalled is returned when WaitDrain exceeds its bounded deadline
	// while in-flight holds remain unreleased.
	ErrDrainStalled = errors.New("routegate: exclusive drain stalled past deadline")
)

// DrainStalledError reports a bounded drain that exceeded its deadline with
// unreleased holds still active.
type DrainStalledError struct {
	ActiveHolds uint64
	Elapsed     time.Duration
}

func (e *DrainStalledError) Error() string {
	return fmt.Sprintf("%v: %d active hold(s) remained after %s", ErrDrainStalled, e.ActiveHolds, e.Elapsed)
}

func (e *DrainStalledError) Unwrap() []error {
	return []error{ErrDrainStalled, context.DeadlineExceeded}
}

const (
	gateDrainingBit    = uint64(1 << 63)
	gateWaiterBit      = uint64(1 << 62)
	gateHoldMask       = ^(gateDrainingBit | gateWaiterBit)
	admissionShards    = 16
	admissionShardMask = admissionShards - 1
)

var (
	admissionShardIDs = [admissionShards]uint8{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	admissionPool     sync.Pool
	admissionAssign   atomic.Uint64
)

func pickAdmissionShard() uint8 {
	if v := admissionPool.Get(); v != nil {
		p := v.(*uint8)
		idx := *p
		admissionPool.Put(p)
		return idx
	}
	idx := uint8((admissionAssign.Add(1) - 1) & admissionShardMask)
	admissionPool.Put(&admissionShardIDs[idx])
	return idx
}

type admissionShard struct {
	state atomic.Uint64 // bit 63: draining, bit 62: waiter sleeping, bits 0..61: active holds
	_     [120]byte
}

// HoldToken represents one active read/write admission hold on an
// AdmissionGate. It is a stack value (zero heap allocations) whose Release
// method is idempotent so double-release cannot underflow active holds.
type HoldToken struct {
	gate   *AdmissionGate
	shard  uint8
	active bool
}

// Valid reports whether token currently holds an active admission slot.
func (t *HoldToken) Valid() bool { return t != nil && t.active && t.gate != nil }

// Release releases the admission hold exactly once. Subsequent calls are
// no-ops returning false.
func (t *HoldToken) Release() bool {
	if t == nil || !t.active || t.gate == nil {
		return false
	}
	t.active = false
	t.gate.releaseHold(t.shard)
	return true
}

// AdmissionMetrics is a lock-free diagnostic snapshot of AdmissionGate health.
type AdmissionMetrics struct {
	ActiveHolds           uint64
	Draining              bool
	RejectedDraining      uint64
	DrainsStarted         uint64
	DrainsCompleted       uint64
	DrainsStalled         uint64
	DrainsCanceled        uint64
	PanicCleanups         uint64
	CanceledBeforeAcquire uint64
}

// AdmissionGate coordinates steady-state shard read/write holds against
// bounded exclusive topology drains with zero heap allocations on steady-state
// acquire and release. Uncontended gates use shard 0 directly (single CAS, no
// pool call); once concurrent CAS contention is observed, admission switches
// permanently to 16 cache-line-padded shards via per-P hint pooling so 16-core
// callers scale without bouncing a shared cache line.
type AdmissionGate struct {
	shards [admissionShards]admissionShard

	// Read-mostly flags isolated from hot shard lines.
	draining atomic.Bool
	striped  atomic.Bool
	_        [126]byte

	drainMu sync.Mutex
	waitCh  chan struct{}

	// Diagnostic counters (separated from hot shard lines to prevent false
	// sharing with rejection/drain paths).
	rejectedDraining      atomic.Uint64
	drainsStarted         atomic.Uint64
	drainsCompleted       atomic.Uint64
	drainsStalled         atomic.Uint64
	drainsCanceled        atomic.Uint64
	panicCleanups         atomic.Uint64
	canceledBeforeAcquire atomic.Uint64
}

// NewAdmissionGate creates an open AdmissionGate.
func NewAdmissionGate() *AdmissionGate { return &AdmissionGate{} }

// TryAcquireHold acquires a read/write hold if no exclusive drain is active.
// Steady-state calls perform a single atomic CAS and allocate nothing.
func (g *AdmissionGate) TryAcquireHold() (HoldToken, error) {
	if g == nil {
		return HoldToken{}, nil
	}
	var shard uint8
	if g.striped.Load() {
		shard = pickAdmissionShard()
	} else {
		state := &g.shards[0].state
		cur := state.Load()
		if cur&gateDrainingBit != 0 || cur&gateHoldMask == gateHoldMask {
			g.rejectedDraining.Add(1)
			return HoldToken{}, ErrDrainActive
		}
		if state.CompareAndSwap(cur, cur+1) {
			return HoldToken{gate: g, shard: 0, active: true}, nil
		}
		// Observed real contention on shard 0; enable striping permanently.
		g.striped.Store(true)
		shard = pickAdmissionShard()
	}
	state := &g.shards[shard].state
	for {
		cur := state.Load()
		if cur&gateDrainingBit != 0 || cur&gateHoldMask == gateHoldMask {
			g.rejectedDraining.Add(1)
			return HoldToken{}, ErrDrainActive
		}
		if state.CompareAndSwap(cur, cur+1) {
			return HoldToken{gate: g, shard: shard, active: true}, nil
		}
	}
}

func (g *AdmissionGate) releaseHold(shard uint8) {
	state := &g.shards[shard].state
	for {
		cur := state.Load()
		if cur&gateHoldMask == 0 {
			return
		}
		next := cur - 1
		if state.CompareAndSwap(cur, next) {
			if next == (gateDrainingBit | gateWaiterBit) {
				g.wakeWaiter(shard)
			}
			return
		}
	}
}

func (g *AdmissionGate) wakeWaiter(shard uint8) {
	g.drainMu.Lock()
	g.shards[shard].state.And(^gateWaiterBit)
	if g.waitCh != nil {
		close(g.waitCh)
		g.waitCh = nil
	}
	g.drainMu.Unlock()
}

// WithHold acquires an admission hold, runs fn, and guarantees leak-free
// release even if ctx is canceled or fn panics (recording PanicCleanups before
// re-panicking).
func (g *AdmissionGate) WithHold(ctx context.Context, fn func(context.Context) error) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			if g != nil {
				g.canceledBeforeAcquire.Add(1)
			}
			return err
		}
	}
	tok, err := g.TryAcquireHold()
	if err != nil {
		return err
	}
	completed := false
	defer func() {
		if !completed {
			if tok.Release() && g != nil {
				g.panicCleanups.Add(1)
			}
			return
		}
		tok.Release()
	}()
	err = fn(ctx)
	completed = true
	return err
}

// BeginDrain atomically closes admission to new holds. Returns
// ErrDrainAlreadyActive if a drain is already in progress.
func (g *AdmissionGate) BeginDrain() error {
	if g == nil {
		return nil
	}
	if !g.draining.CompareAndSwap(false, true) {
		return ErrDrainAlreadyActive
	}
	for i := range g.shards {
		g.shards[i].state.Or(gateDrainingBit)
	}
	g.drainsStarted.Add(1)
	return nil
}

// WaitDrain waits for all active holds acquired before BeginDrain to release,
// bounded by both ctx and maxWait (when maxWait > 0). If active holds are
// already zero, WaitDrain returns nil immediately without allocating a channel
// or timer. On stall past maxWait, WaitDrain records DrainsStalled and returns
// *DrainStalledError (matching ErrDrainStalled and context.DeadlineExceeded).
func (g *AdmissionGate) WaitDrain(ctx context.Context, maxWait time.Duration) error {
	if g == nil {
		return nil
	}
	// Fast path: zero holds active across all shards, no allocations.
	if g.ActiveHolds() == 0 {
		g.drainsCompleted.Add(1)
		return nil
	}
	start := time.Now()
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

	for {
		g.drainMu.Lock()
		if !g.draining.Load() {
			g.drainMu.Unlock()
			holds := g.ActiveHolds()
			if holds == 0 {
				g.drainsCompleted.Add(1)
				return nil
			}
			g.drainsStalled.Add(1)
			return &DrainStalledError{
				ActiveHolds: holds,
				Elapsed:     time.Since(start),
			}
		}
		var ch chan struct{}
		armed := false
		for i := range g.shards {
			state := &g.shards[i].state
			for {
				cur := state.Load()
				if cur&gateHoldMask == 0 {
					break
				}
				if ch == nil {
					ch = make(chan struct{})
					g.waitCh = ch
				}
				if cur&gateWaiterBit != 0 || state.CompareAndSwap(cur, cur|gateWaiterBit) {
					armed = true
					break
				}
			}
		}
		if !armed {
			if g.waitCh == ch && ch != nil {
				g.waitCh = nil
			}
			g.drainMu.Unlock()
			g.drainsCompleted.Add(1)
			return nil
		}
		g.drainMu.Unlock()

		cleanupWaiter := func() {
			g.drainMu.Lock()
			if g.waitCh == ch {
				g.waitCh = nil
				for i := range g.shards {
					g.shards[i].state.And(^gateWaiterBit)
				}
			}
			g.drainMu.Unlock()
		}

		select {
		case <-ch:
			cleanupWaiter()
			if g.ActiveHolds() == 0 {
				g.drainsCompleted.Add(1)
				return nil
			}
			// Another shard still has active holds; re-arm and wait.
		case <-timerCh:
			cleanupWaiter()
			holds := g.ActiveHolds()
			if holds == 0 {
				g.drainsCompleted.Add(1)
				return nil
			}
			g.drainsStalled.Add(1)
			return &DrainStalledError{
				ActiveHolds: holds,
				Elapsed:     time.Since(start),
			}
		case <-ctxDone:
			cleanupWaiter()
			if g.ActiveHolds() == 0 {
				g.drainsCompleted.Add(1)
				return nil
			}
			g.drainsCanceled.Add(1)
			return ctx.Err()
		}
	}
}

// EndDrain clears the draining flag so normal read/write admission resumes.
// Call this after completing or aborting a stalled/canceled drain so the shard
// never remains permanently wedged.
func (g *AdmissionGate) EndDrain() {
	if g == nil {
		return
	}
	g.drainMu.Lock()
	if g.waitCh != nil {
		close(g.waitCh)
		g.waitCh = nil
	}
	for i := range g.shards {
		g.shards[i].state.And(^(gateDrainingBit | gateWaiterBit))
	}
	g.draining.Store(false)
	g.drainMu.Unlock()
}

// ActiveHolds returns the current number of active read/write holds.
func (g *AdmissionGate) ActiveHolds() uint64 {
	if g == nil {
		return 0
	}
	var total uint64
	for i := range g.shards {
		total += g.shards[i].state.Load() & gateHoldMask
	}
	return total
}

// Draining reports whether an exclusive drain is currently active.
func (g *AdmissionGate) Draining() bool {
	return g != nil && g.draining.Load()
}

// Metrics returns a lock-free, zero-allocation diagnostic snapshot.
func (g *AdmissionGate) Metrics() AdmissionMetrics {
	if g == nil {
		return AdmissionMetrics{}
	}
	return AdmissionMetrics{
		ActiveHolds:           g.ActiveHolds(),
		Draining:              g.draining.Load(),
		RejectedDraining:      g.rejectedDraining.Load(),
		DrainsStarted:         g.drainsStarted.Load(),
		DrainsCompleted:       g.drainsCompleted.Load(),
		DrainsStalled:         g.drainsStalled.Load(),
		DrainsCanceled:        g.drainsCanceled.Load(),
		PanicCleanups:         g.panicCleanups.Load(),
		CanceledBeforeAcquire: g.canceledBeforeAcquire.Load(),
	}
}
