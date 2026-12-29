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
	Quantum     = int64(32 << 10)
	quantumMask = Quantum - 1
	// registerBytes is the reservation size from which a statement becomes a
	// shed candidate. Smaller statements never take a registry shard lock.
	registerBytes = int64(1 << 20)
)

const (
	regStateUnregistered uint32 = iota
	regStateRegistering
	regStateRegistered
	regStateReleased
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
	ledger   atomic.Pointer[Ledger]
	epoch    uint64
	bytes    atomic.Int64
	stripe   atomic.Int64
	direct   atomic.Int64
	shed     atomic.Bool
	regState atomic.Uint32

	// shard is assigned lazily from a P-local pool on first Begin and reused
	// across statements on the same Reservation, eliminating global counter
	// contention and cross-stripe skew on Raise/Release.
	shard         uint8
	shardAssigned bool

	// Guarded by ledger.regShards[shard].mu.
	registered bool
	shedCharge int64
	prev, next *Reservation
}

func (r *Reservation) ensureShard() uint8 {
	if !r.shardAssigned {
		r.shard = pickShard()
		r.shardAssigned = true
	}
	return r.shard
}

// Begin starts a statement against l (nil: inactive). If r was left active
// from a prior statement (for example after a recovered panic), Begin releases
// any leftover charge first so neither the query share nor the shed registry
// can leak.
func (r *Reservation) Begin(l *Ledger) {
	if r.ledger.Load() != nil {
		r.Release()
	}
	r.ensureShard()
	r.epoch++
	if r.epoch == 0 {
		r.epoch = 1
	}
	r.bytes.Store(0)
	r.stripe.Store(0)
	r.direct.Store(0)
	r.shed.Store(false)
	r.regState.Store(regStateUnregistered)
	r.ledger.Store(l)
}

// Active reports whether r charges a ledger.
func (r *Reservation) Active() bool { return r != nil && r.ledger.Load() != nil }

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

func roundUpQuantum(used int64) int64 {
	if used <= 0 {
		return 0
	}
	if used > math.MaxInt64-quantumMask {
		return math.MaxInt64
	}
	return (used + quantumMask) &^ quantumMask
}

// Raise charges the query share so that *mark covers used bytes. mark is a
// budget's charged high-water for this statement; it only moves up, in whole
// quanta. Concurrent callers sharing one mark are safe. A statement already
// shed fails with ErrQueryShed instead of growing.
func (r *Reservation) Raise(mark *atomic.Int64, used int64) error {
	if r == nil {
		return nil
	}
	l := r.ledger.Load()
	if l == nil {
		return nil
	}
	for {
		m := mark.Load()
		if used <= m {
			return nil
		}
		if r.shed.Load() {
			return ErrQueryShed
		}
		target := roundUpQuantum(used)
		delta := target - m
		ok, direct := l.Query.tryChargeStripeKind(delta, r.shard&creditShardMask, true)
		if !ok {
			return &QueryShareError{Requested: delta, Used: l.Query.Used(), Limit: l.Query.limit}
		}
		if !mark.CompareAndSwap(m, target) {
			l.Query.releaseStripeKind(delta, r.shard&creditShardMask, direct)
			continue
		}
		r.charged(l, delta, direct)
		return nil
	}
}

// RaiseOwned is Raise for a mark owned by one goroutine (a budget that is
// never admitted concurrently). It avoids making the owning struct
// uncopyable.
func (r *Reservation) RaiseOwned(mark *int64, used int64) error {
	if r == nil || used <= *mark {
		return nil
	}
	l := r.ledger.Load()
	if l == nil {
		return nil
	}
	if r.shed.Load() {
		return ErrQueryShed
	}
	target := roundUpQuantum(used)
	delta := target - *mark
	ok, direct := l.Query.tryChargeStripeKind(delta, r.shard&creditShardMask, true)
	if !ok {
		return &QueryShareError{Requested: delta, Used: l.Query.Used(), Limit: l.Query.limit}
	}
	*mark = target
	r.charged(l, delta, direct)
	return nil
}

func (r *Reservation) charged(l *Ledger, delta int64, direct bool) {
	if direct {
		r.direct.Add(delta)
	} else {
		r.stripe.Add(delta)
	}
	total := r.bytes.Add(delta)
	if r.regState.Load() == regStateReleased {
		// Release raced concurrently with this Raise: return any residual
		// charge immediately so the query share can never leak.
		idx := r.shard & creditShardMask
		if leakedDirect := r.direct.Swap(0); leakedDirect > 0 {
			l.Query.releaseStripeKind(leakedDirect, idx, true)
		}
		if leakedStripe := r.stripe.Swap(0); leakedStripe > 0 {
			l.Query.releaseStripeKind(leakedStripe, idx, false)
		}
		r.bytes.Store(0)
		return
	}
	if total >= registerBytes && r.regState.CompareAndSwap(regStateUnregistered, regStateRegistering) {
		l.register(r)
	}
	if l.sample != nil {
		l.sample()
	}
}

// Release returns the statement's whole charge to the share and removes it
// from the shed registry. It is idempotent, safe under concurrent calls, and
// leaves r inactive.
func (r *Reservation) Release() {
	if r == nil {
		return
	}
	l := r.ledger.Swap(nil)
	if l == nil {
		return
	}
	prev := r.regState.Swap(regStateReleased)
	_ = r.bytes.Swap(0)
	direct := r.direct.Swap(0)
	stripe := r.stripe.Swap(0)
	if prev == regStateRegistered {
		l.unregister(r)
	}
	idx := r.shard & creditShardMask
	if direct > 0 {
		l.Query.releaseStripeKind(direct, idx, true)
	}
	if stripe > 0 {
		l.Query.releaseStripeKind(stripe, idx, false)
	}
}
