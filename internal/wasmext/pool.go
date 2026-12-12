package wasmext

import (
	"context"
	"sync"
	"sync/atomic"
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
	MaxInstances int
	Created      int
	Idle         int
	Acquires     uint64
	Quarantines  uint64
}

// InstancePool manages a bounded, thread-safe pool of pre-allocated WebAssembly
// Instances with zero-allocation Acquire/Release on the warm path, automatic
// poison quarantine & replacement after traps/cancellations, and deterministic
// instant teardown via Close.
type InstancePool struct {
	mod    *Module
	max    int
	closed atomic.Bool

	mu      sync.Mutex
	cond    *sync.Cond
	free    []*Instance
	created int
	waiters int

	acquires    atomic.Uint64
	quarantines atomic.Uint64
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
		mod:  mod,
		max:  maxInst,
		free: make([]*Instance, 0, maxInst),
	}
	p.cond = sync.NewCond(&p.mu)

	for i := 0; i < prewarm; i++ {
		inst, err := mod.NewInstance(ctx)
		if err != nil {
			p.Close()
			return nil, err
		}
		p.free = append(p.free, inst)
		p.created++
	}
	return p, nil
}

// Acquire checks out a healthy, ready-to-run Instance from the pool.
// When a warm instance is available, Acquire performs 0 heap allocations.
func (p *InstancePool) Acquire(ctx context.Context) (*Instance, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}
	if p.mod.Closed() {
		return nil, ErrModuleClosed
	}

	p.mu.Lock()
	for {
		if p.closed.Load() {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}
		if n := len(p.free); n > 0 {
			inst := p.free[n-1]
			p.free[n-1] = nil
			p.free = p.free[:n-1]
			p.mu.Unlock()
			p.acquires.Add(1)
			return inst, nil
		}
		if p.created < p.max {
			p.created++
			p.mu.Unlock()
			inst, err := p.mod.NewInstance(ctx)
			if err != nil {
				p.mu.Lock()
				p.created--
				if p.waiters > 0 {
					p.cond.Signal()
				}
				p.mu.Unlock()
				return nil, err
			}
			p.acquires.Add(1)
			return inst, nil
		}
		p.waiters++
		p.cond.Wait()
		p.waiters--
	}
}

// Release returns an Instance to the pool with 0 allocations on the healthy path.
// If the instance was poisoned by a trap or canceled via context timeout,
// Release immediately destroys the tainted instance and frees its slot so
// subsequent callers get a fresh, clean sandbox.
func (p *InstancePool) Release(inst *Instance) {
	if inst == nil {
		return
	}
	if p.closed.Load() || inst.Poisoned() {
		if inst.Poisoned() && !p.closed.Load() {
			p.quarantines.Add(1)
		}
		inst.Close(context.Background())
		p.mu.Lock()
		p.created--
		if p.waiters > 0 {
			p.cond.Signal()
		}
		p.mu.Unlock()
		return
	}

	p.mu.Lock()
	if p.closed.Load() {
		p.created--
		p.mu.Unlock()
		inst.Close(context.Background())
		return
	}
	p.free = append(p.free, inst)
	if p.waiters > 0 {
		p.cond.Signal()
	}
	p.mu.Unlock()
}

// Close immediately closes all idle instances and wakes any waiting Acquire
// callers with ErrPoolClosed. Checked-out instances are destroyed upon Release.
func (p *InstancePool) Close() {
	if p.closed.Swap(true) {
		return
	}
	p.mu.Lock()
	idle := p.free
	p.free = nil
	p.created -= len(idle)
	p.cond.Broadcast()
	p.mu.Unlock()

	bg := context.Background()
	for _, inst := range idle {
		inst.Close(bg)
	}
}

// Stats returns a point-in-time snapshot of pool state.
func (p *InstancePool) Stats() PoolStats {
	p.mu.Lock()
	s := PoolStats{
		MaxInstances: p.max,
		Created:      p.created,
		Idle:         len(p.free),
		Acquires:     p.acquires.Load(),
		Quarantines:  p.quarantines.Load(),
	}
	p.mu.Unlock()
	return s
}
