package nodemem

import (
	"math"
	"sync/atomic"
)

const (
	// Quantum is the granularity in which a statement charges the query
	// share. A budget's charged mark only moves in whole quanta, so the hot
	// admission path compares against a local mark and touches the shared
	// share at most once per Quantum of growth.
	Quantum = int64(32 << 10)
	// registerBytes is the reservation size from which a statement becomes a
	// shed candidate. Smaller statements never take the registry lock.
	registerBytes = int64(1 << 20)
)

// Reservation is one statement's charge against the query share. Its owner
// (a session or a pooled request frame) embeds it, calls Begin before the
// statement executes and Release after the statement's result is consumed
// or abandoned; Release returns every byte the statement charged, whatever
// the path. A zero Reservation is inactive and charges nothing.
//
// Budgets inside the statement charge through Raise with their own marks;
// the reservation sums them. A Reservation must not be copied after Begin.
type Reservation struct {
	ledger *Ledger
	epoch  uint64
	bytes  atomic.Int64
	shed   atomic.Bool

	// Guarded by ledger.mu.
	registered bool
	shedCharge int64
	prev, next *Reservation
}

// Begin starts a statement against l (nil: inactive). It must not be called
// while a previous statement on r is unreleased.
func (r *Reservation) Begin(l *Ledger) {
	r.ledger = l
	r.epoch++
	if r.epoch == 0 {
		r.epoch = 1
	}
	r.bytes.Store(0)
	r.shed.Store(false)
}

// Active reports whether r charges a ledger.
func (r *Reservation) Active() bool { return r != nil && r.ledger != nil }

// Epoch identifies the current statement; budgets reset their marks when it
// changes.
func (r *Reservation) Epoch() uint64 { return r.epoch }

// Bytes is the statement's current charge.
func (r *Reservation) Bytes() int64 {
	if r == nil {
		return 0
	}
	return r.bytes.Load()
}

// Shed reports whether the ledger cancelled this statement to shed memory.
func (r *Reservation) Shed() bool { return r != nil && r.shed.Load() }

// ShedSignal is the bit the ledger sets when it sheds this statement. The
// owner binds it into the statement's cancellation flag so execution stops at
// its next cooperative checkpoint.
func (r *Reservation) ShedSignal() *atomic.Bool { return &r.shed }

// Raise charges the query share so that *mark covers used bytes. mark is a
// budget's charged high-water for this statement; it only moves up, in whole
// quanta. Concurrent callers sharing one mark are safe. A statement already
// shed fails with ErrQueryShed instead of growing.
func (r *Reservation) Raise(mark *atomic.Int64, used int64) error {
	if r == nil || r.ledger == nil {
		return nil
	}
	l := r.ledger
	for {
		m := mark.Load()
		if used <= m {
			return nil
		}
		if r.shed.Load() {
			return ErrQueryShed
		}
		target := int64(math.MaxInt64)
		if used <= math.MaxInt64-Quantum {
			target = (used + Quantum - 1) / Quantum * Quantum
		}
		delta := target - m
		if !l.Query.tryCharge(delta) {
			return &QueryShareError{Requested: delta, Used: l.Query.Used(), Limit: l.Query.limit}
		}
		if !mark.CompareAndSwap(m, target) {
			l.Query.release(delta)
			continue
		}
		r.charged(delta)
		return nil
	}
}

// RaiseOwned is Raise for a mark owned by one goroutine (a budget that is
// never admitted concurrently). It avoids making the owning struct
// uncopyable.
func (r *Reservation) RaiseOwned(mark *int64, used int64) error {
	if r == nil || r.ledger == nil || used <= *mark {
		return nil
	}
	if r.shed.Load() {
		return ErrQueryShed
	}
	target := int64(math.MaxInt64)
	if used <= math.MaxInt64-Quantum {
		target = (used + Quantum - 1) / Quantum * Quantum
	}
	delta := target - *mark
	l := r.ledger
	if !l.Query.tryCharge(delta) {
		return &QueryShareError{Requested: delta, Used: l.Query.Used(), Limit: l.Query.limit}
	}
	*mark = target
	r.charged(delta)
	return nil
}

func (r *Reservation) charged(delta int64) {
	l := r.ledger
	total := r.bytes.Add(delta)
	if total >= registerBytes && total-delta < registerBytes {
		l.register(r)
	}
	if l.sample != nil {
		l.sample()
	}
}

// Release returns the statement's whole charge to the share and removes it
// from the shed registry. It is idempotent and leaves r inactive.
func (r *Reservation) Release() {
	if r == nil || r.ledger == nil {
		return
	}
	l := r.ledger
	charged := r.bytes.Swap(0)
	if charged >= registerBytes {
		l.unregister(r)
	}
	l.Query.release(charged)
	r.ledger = nil
}
