package wasmext

import (
	"sync"
	"sync/atomic"
)

// PoolConfig configures an InstancePool.
type PoolConfig struct {
	// MaxInstances caps concurrent and cached instances (bounding total linear memory).
	// Defaults to DefaultMaxInstances (16).
	MaxInstances int

	// Prewarm is the number of instances eagerly created during NewInstancePool
	// so even the very first hot call runs with 0 B/op, 0 allocs/op.
	Prewarm int
}

// InstancePool manages a bounded, thread-safe pool of pre-allocated WebAssembly
// Instances with zero-allocation Acquire/Release on the warm path, automatic
// poison quarantine after traps, and deterministic instant teardown via Close.
type InstancePool struct {
	mod    *Module
	max    int
	closed atomic.Bool

	mu      sync.Mutex
	cond    *sync.Cond
	free    []*Instance
	created int
	waiters int

	// Telemetry counters (lock-free).
	acquires    atomic.Uint64
	quarantines atomic.Uint64
}

// NewInstancePool creates a bounded InstancePool for a compiled Module.
func NewInstancePool(mod *Module, cfg PoolConfig) (*InstancePool, error) {
	if mod == nil || mod.Closed() {
		return nil, ErrModuleClosed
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
		inst, err := mod.NewInstance()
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
// If MaxInstances are currently checked out, Acquire waits until one is
// released or the pool is closed.
func (p *InstancePool) Acquire() (*Instance, error) {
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
			inst, err := p.mod.NewInstance()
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
// If the instance was poisoned by a runtime trap (OOB, divide-by-zero, fuel
// exhaustion, unreachable, etc.), Release automatically quarantines and resets
// it (or destroys it if reset fails) so subsequent callers only ever observe a
// clean sandbox.
func (p *InstancePool) Release(inst *Instance) {
	if inst == nil {
		return
	}
	if p.closed.Load() || inst.closed {
		inst.Close()
		p.mu.Lock()
		p.created--
		if p.waiters > 0 {
			p.cond.Signal()
		}
		p.mu.Unlock()
		return
	}

	if inst.poisoned {
		p.quarantines.Add(1)
		if err := inst.Reset(); err != nil {
			inst.Close()
			p.mu.Lock()
			p.created--
			if p.waiters > 0 {
				p.cond.Signal()
			}
			p.mu.Unlock()
			return
		}
	}

	p.mu.Lock()
	if p.closed.Load() {
		p.created--
		p.mu.Unlock()
		inst.Close()
		return
	}
	p.free = append(p.free, inst)
	if p.waiters > 0 {
		p.cond.Signal()
	}
	p.mu.Unlock()
}

// Close immediately closes and releases all idle pooled instances and wakes
// any waiting Acquire callers with ErrPoolClosed. Checked-out instances are
// immediately destroyed upon Release.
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

	for _, inst := range idle {
		inst.Close()
	}
}

// Stats returns pool telemetry counters.
type PoolStats struct {
	MaxInstances int
	Created      int
	Idle         int
	Acquires     uint64
	Quarantines  uint64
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
