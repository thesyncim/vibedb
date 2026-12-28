//go:build !nowasm

package wasmext

import (
	"context"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/cpuwait"
)

// PoolConfig configures an InstancePool.
type PoolConfig struct {
	// MaxInstances caps concurrent and cached instances (strictly bounding total
	// linear memory). Defaults to DefaultMaxInstances (16).
	MaxInstances int

	// Prewarm is the number of instances eagerly created during NewInstancePool
	// so even the very first hot call executes at 0 B/op, 0 allocs/op.
	Prewarm int
}

// PoolStats reports point-in-time pool telemetry.
type PoolStats struct {
	MaxInstances   int
	Created        int
	Idle           int
	InUse          int
	Acquires       uint64
	Quarantines    uint64
	DoubleReleases uint64
	Closed         bool
}

type poolSlot struct {
	_        cpu.CacheLinePad
	inst     atomic.Pointer[Instance]
	acquires atomic.Uint64
	_        cpu.CacheLinePad
}

// InstancePool manages a bounded, thread-safe pool of pre-allocated WebAssembly
// Instances with lock-free, zero-allocation Acquire/Release on the warm path,
// automatic poison quarantine & replacement after traps/cancellations, and
// deterministic instant teardown via Close and Drain.
type InstancePool struct {
	mod    *Module
	max    int
	closed atomic.Bool

	slots []poolSlot
	_     cpu.CacheLinePad

	mu      sync.Mutex
	cond    *sync.Cond
	created int
	waiters atomic.Int64

	live      atomic.Int64
	drained   chan struct{}
	drainOnce sync.Once

	coldAcquires   atomic.Uint64
	quarantines    atomic.Uint64
	doubleReleases atomic.Uint64
}

// NewInstancePool creates a bounded InstancePool for a compiled Module.
func NewInstancePool(ctx context.Context, mod *Module, cfg PoolConfig) (*InstancePool, error) {
	if mod == nil || mod.Closed() {
		return nil, ErrModuleClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	maxInst := cfg.MaxInstances
	if maxInst <= 0 {
		maxInst = DefaultMaxInstances
	}
	prewarm := cfg.Prewarm
	if prewarm < 0 {
		prewarm = 0
	}
	if prewarm > maxInst {
		prewarm = maxInst
	}

	p := &InstancePool{
		mod:     mod,
		max:     maxInst,
		slots:   make([]poolSlot, maxInst),
		drained: make(chan struct{}),
	}
	p.cond = sync.NewCond(&p.mu)

	for i := 0; i < prewarm; i++ {
		p.live.Add(1)
		inst, err := mod.NewInstance(ctx)
		if err != nil {
			p.live.Add(-1)
			p.Close()
			return nil, err
		}
		inst.pool = p
		inst.poolSlot = i
		inst.inPool.Store(true)
		p.slots[i].inst.Store(inst)
		p.created++
	}
	return p, nil
}

func (p *InstancePool) checkDrained() {
	if p.closed.Load() && p.live.Load() == 0 {
		p.drainOnce.Do(func() { close(p.drained) })
	}
}

func poolSlotHint(n int) int {
	var local int
	x := uint64(uintptr(unsafe.Pointer(&local)))
	return int(((x * 11400714819323198485) >> 32) % uint64(n))
}

func (p *InstancePool) tryPopSlot() (*Instance, int) {
	n := len(p.slots)
	start := poolSlotHint(n)
	for i := 0; i < n; i++ {
		idx := start + i
		if idx >= n {
			idx -= n
		}
		slot := &p.slots[idx]
		if inst := slot.inst.Load(); inst != nil && slot.inst.CompareAndSwap(inst, nil) {
			inst.poolSlot = idx
			inst.inPool.Store(false)
			return inst, idx
		}
	}
	return nil, -1
}

func (p *InstancePool) tryPushSlot(inst *Instance) int {
	n := len(p.slots)
	start := inst.poolSlot
	if start < 0 || start >= n {
		start = poolSlotHint(n)
	}
	for i := 0; i < n; i++ {
		idx := start + i
		if idx >= n {
			idx -= n
		}
		slot := &p.slots[idx]
		if slot.inst.Load() == nil && slot.inst.CompareAndSwap(nil, inst) {
			return idx
		}
	}
	return -1
}

// Acquire checks out a healthy, ready-to-run Instance from the pool.
// When a warm instance is available, Acquire performs zero locks and 0 heap allocations.
func (p *InstancePool) Acquire(ctx context.Context) (*Instance, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}
	if p.mod.Closed() {
		return nil, ErrModuleClosed
	}

	if inst, idx := p.tryPopSlot(); inst != nil {
		if p.closed.Load() {
			p.Release(inst)
			return nil, ErrPoolClosed
		}
		p.slots[idx].acquires.Add(1)
		return inst, nil
	}

	p.mu.Lock()
	for {
		if p.closed.Load() {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}
		if p.mod.Closed() {
			p.mu.Unlock()
			return nil, ErrModuleClosed
		}
		if inst, idx := p.tryPopSlot(); inst != nil {
			p.mu.Unlock()
			p.slots[idx].acquires.Add(1)
			return inst, nil
		}
		if p.created < p.max {
			p.created++
			p.live.Add(1)
			p.mu.Unlock()
			inst, err := p.mod.NewInstance(ctx)
			if err != nil {
				p.live.Add(-1)
				p.mu.Lock()
				p.created--
				if p.waiters.Load() > 0 {
					p.cond.Signal()
				}
				p.mu.Unlock()
				p.checkDrained()
				return nil, err
			}
			if p.closed.Load() || p.mod.Closed() {
				inst.Close(context.Background())
				p.live.Add(-1)
				p.mu.Lock()
				p.created--
				if p.waiters.Load() > 0 {
					p.cond.Broadcast()
				}
				p.mu.Unlock()
				p.checkDrained()
				if p.closed.Load() {
					return nil, ErrPoolClosed
				}
				return nil, ErrModuleClosed
			}
			inst.pool = p
			inst.poolSlot = poolSlotHint(len(p.slots))
			p.coldAcquires.Add(1)
			return inst, nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				p.mu.Unlock()
				return nil, err
			}
		}
		p.waiters.Add(1)
		// Re-check slots after publishing waiter so Release cannot miss our wakeup.
		if inst, idx := p.tryPopSlot(); inst != nil {
			p.waiters.Add(-1)
			p.mu.Unlock()
			p.slots[idx].acquires.Add(1)
			return inst, nil
		}
		var stopCancel func() bool
		if ctx != nil && ctx.Done() != nil {
			stopCancel = context.AfterFunc(ctx, func() {
				p.mu.Lock()
				p.cond.Broadcast()
				p.mu.Unlock()
			})
		}
		p.cond.Wait()
		if stopCancel != nil {
			stopCancel()
		}
		p.waiters.Add(-1)
		if ctx != nil {
			if err := ctx.Err(); err != nil && !p.closed.Load() {
				p.mu.Unlock()
				return nil, err
			}
		}
	}
}

// Release returns an Instance to the pool with zero locks and 0 allocations on
// the healthy warm path. If the instance was poisoned by a trap or canceled via
// context timeout, Release immediately destroys the tainted instance and frees
// its slot so subsequent callers get a fresh, clean sandbox. Double-releases
// and instances belonging to another pool are ignored safely.
func (p *InstancePool) Release(inst *Instance) {
	if inst == nil {
		return
	}
	if inst.pool != nil && inst.pool != p {
		return
	}
	if !inst.inPool.CompareAndSwap(false, true) {
		p.doubleReleases.Add(1)
		return
	}
	if p.closed.Load() || inst.Poisoned() {
		if inst.Poisoned() && !p.closed.Load() {
			p.quarantines.Add(1)
		}
		inst.Close(context.Background())
		p.live.Add(-1)
		p.mu.Lock()
		p.created--
		if p.waiters.Load() > 0 {
			p.cond.Signal()
		}
		p.mu.Unlock()
		p.checkDrained()
		return
	}

	if idx := p.tryPushSlot(inst); idx >= 0 {
		if p.closed.Load() {
			if stolen := p.slots[idx].inst.Swap(nil); stolen != nil {
				p.mu.Lock()
				p.created--
				p.mu.Unlock()
				stolen.Close(context.Background())
				p.live.Add(-1)
				p.checkDrained()
			}
			return
		}
		if p.waiters.Load() > 0 {
			p.mu.Lock()
			p.cond.Signal()
			p.mu.Unlock()
		}
		return
	}

	var backoff cpuwait.Backoff
	p.mu.Lock()
	for {
		if p.closed.Load() {
			p.created--
			p.mu.Unlock()
			inst.Close(context.Background())
			p.live.Add(-1)
			p.checkDrained()
			return
		}
		if idx := p.tryPushSlot(inst); idx >= 0 {
			if p.waiters.Load() > 0 {
				p.cond.Signal()
			}
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
		backoff.Spin()
		p.mu.Lock()
	}
}

// Close immediately closes all idle instances and wakes any waiting Acquire
// callers with ErrPoolClosed. Checked-out instances are destroyed upon Release.
func (p *InstancePool) Close() {
	if p.closed.Swap(true) {
		return
	}
	p.mu.Lock()
	var idle []*Instance
	for i := range p.slots {
		if inst := p.slots[i].inst.Swap(nil); inst != nil {
			idle = append(idle, inst)
		}
	}
	p.created -= len(idle)
	p.cond.Broadcast()
	p.mu.Unlock()

	bg := context.Background()
	for _, inst := range idle {
		inst.Close(bg)
		p.live.Add(-1)
	}
	p.checkDrained()
}

// Drain closes the pool and waits until every checked-out instance has been
// released and destroyed, or until ctx expires.
func (p *InstancePool) Drain(ctx context.Context) error {
	if p == nil {
		return nil
	}
	p.Close()
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-p.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats returns a point-in-time snapshot of pool state.
func (p *InstancePool) Stats() PoolStats {
	p.mu.Lock()
	idle := 0
	acquires := p.coldAcquires.Load()
	for i := range p.slots {
		if p.slots[i].inst.Load() != nil {
			idle++
		}
		acquires += p.slots[i].acquires.Load()
	}
	inUse := p.created - idle
	if inUse < 0 {
		inUse = 0
	}
	s := PoolStats{
		MaxInstances:   p.max,
		Created:        p.created,
		Idle:           idle,
		InUse:          inUse,
		Acquires:       acquires,
		Quarantines:    p.quarantines.Load(),
		DoubleReleases: p.doubleReleases.Load(),
		Closed:         p.closed.Load(),
	}
	p.mu.Unlock()
	return s
}
