package scratchlease

import "sync"

// Elastic caches up to 64 idle buffers. Its zero value is empty. Do not
// copy it after first use. Callers retaining large or variable-size buffers
// should also enforce a byte budget.
//
// A single stack keeps both operations constant time and prevents a checkout
// racing with other callers from missing an idle buffer. No lock is held
// while using, clearing or allocating a buffer. The first eight slots are
// inline. The remaining pointer slots are allocated on the ninth idle return.
type Elastic[T any] struct {
	mu     sync.Mutex
	n      int
	inline [8]*T
	extra  *[56]*T
}

// Get takes an idle buffer or returns nil if the stack is empty.
func (p *Elastic[T]) Get() *T {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.n == 0 {
		return nil
	}
	p.n--
	slot := p.slot()
	v := *slot
	*slot = nil
	return v
}

// Put releases a detached buffer. It returns false for nil or a full stack.
func (p *Elastic[T]) Put(t *T) bool {
	if t == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.n == len(p.inline)+len(p.extra) {
		return false
	}
	if p.n == len(p.inline) && p.extra == nil {
		p.extra = new([56]*T)
	}
	*p.slot() = t
	p.n++
	return true
}

// slot returns the current stack slot under p.mu.
func (p *Elastic[T]) slot() **T {
	if p.n < len(p.inline) {
		return &p.inline[p.n]
	}
	return &p.extra[p.n-len(p.inline)]
}
