package nodemem

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
)

// ErrQueryMemory is the sentinel of every query-share refusal.
var ErrQueryMemory = errors.New("vibedb: node query memory share exhausted")

// ErrConnectionMemory reports a PostgreSQL connection or session buffer
// allocation refused because the node connection memory share is full.
var ErrConnectionMemory error = &shareExhaustedError{
	msg: "vibedb: node connection memory share exhausted",
}

// ErrRaftMemory reports a Raft proposal admission refused because the node
// Raft memory share is full.
var ErrRaftMemory error = &shareExhaustedError{
	msg: "vibedb: node raft memory share exhausted",
}

type shareExhaustedError struct{ msg string }

func (e *shareExhaustedError) Error() string    { return e.msg }
func (e *shareExhaustedError) SQLState() string { return SQLStateOutOfMemory }

// ErrQueryShed reports a statement the node cancelled to shed memory after
// the process memory sample crossed the watermark. It does not wrap any query
// cancellation sentinel: it is a resource failure, not a client cancel, and
// is reported with SQLSTATE 53200 (out_of_memory).
var ErrQueryShed error = &shedError{}

type shedError struct{}

func (*shedError) Error() string {
	return "vibedb: statement cancelled to shed node memory: process memory crossed the node memory watermark"
}

// SQLState classifies the shed as out_of_memory.
func (*shedError) SQLState() string { return SQLStateOutOfMemory }

// SQLStateOutOfMemory is PostgreSQL's out_of_memory, in class 53
// (insufficient_resources).
const SQLStateOutOfMemory = "53200"

// QueryShareError reports a statement whose next reservation quantum does not
// fit the node query share.
type QueryShareError struct {
	Requested int64
	Used      int64
	Limit     int64
}

func (e *QueryShareError) Error() string {
	return fmt.Sprintf("vibedb: statement needs %d more bytes with %d of the node query memory share of %d reserved: %v",
		e.Requested, e.Used, e.Limit, ErrQueryMemory)
}

// Unwrap lets callers classify the error with errors.Is.
func (e *QueryShareError) Unwrap() error { return ErrQueryMemory }

// SQLState classifies the refusal as out_of_memory.
func (e *QueryShareError) SQLState() string { return SQLStateOutOfMemory }

// Share is one named share of the plan. Charge and release are single atomic
// operations; there is no lock.
type Share struct {
	limit   int64
	_       [56]byte
	used    atomic.Int64
	_       [56]byte
	refused atomic.Uint64
	// overShareLogged is the excess grant last written to the log (see
	// ReserveAtLeast); a new line is written only when it doubles.
	overShareLogged atomic.Int64
	logf            func(format string, args ...any)
	reclaimer       atomic.Pointer[func(int64) int64]
}

// SetReclaimer registers a best-effort clean-memory reclaimer invoked when the
// share or node memory is under pressure.
func (s *Share) SetReclaimer(fn func(targetBytes int64) int64) {
	if s == nil {
		return
	}
	if fn == nil {
		s.reclaimer.Store(nil)
		return
	}
	s.reclaimer.Store(&fn)
}

// Reclaim invokes the registered clean-memory reclaimer, returning the bytes
// reclaimed (0 when no reclaimer is registered).
func (s *Share) Reclaim(targetBytes int64) int64 {
	if s == nil || targetBytes <= 0 {
		return 0
	}
	if fn := s.reclaimer.Load(); fn != nil && *fn != nil {
		return (*fn)(targetBytes)
	}
	return 0
}

func (s *Share) init(limit uint64) {
	if limit > math.MaxInt64 {
		limit = math.MaxInt64
	}
	s.limit = int64(limit)
}

// Limit is the share's size in bytes.
func (s *Share) Limit() int64 { return s.limit }

// Used is the bytes currently charged (enforced shares) or reported (gauge
// shares).
func (s *Share) Used() int64 { return s.used.Load() }

// Refused counts refused reservations.
func (s *Share) Refused() uint64 { return s.refused.Load() }

// OverShare is how far the charge is above the share (0 when within it).
// Only the page-cache share can exceed its size: each collection is always
// granted its dirty-transaction minimum.
func (s *Share) OverShare() int64 { return max(s.used.Load()-s.limit, 0) }

// tryCharge charges n bytes if the result stays within the limit. It is a
// compare-and-swap loop, so the charge is never above the limit even
// transiently.
func (s *Share) tryCharge(n int64) bool {
	if n <= 0 {
		return true
	}
	for {
		used := s.used.Load()
		if n > s.limit-used {
			s.refused.Add(1)
			return false
		}
		if s.used.CompareAndSwap(used, used+n) {
			return true
		}
	}
}

func (s *Share) release(n int64) {
	if n > 0 {
		s.used.Add(-n)
	}
}

// ReserveAtLeast grants the largest amount in [minimum, want] that fits the
// share, and never less than minimum: when even minimum does not fit, it is
// granted anyway and the excess is recorded (OverShare, and one log
// line each time the excess doubles naming the bound that would cover
// it). It is the page-cache arena grant: opening a collection never fails
// because of the share, while everything above the minimum stays within it.
// Callers size their arena from the returned amount and return exactly that
// amount with Release.
func (s *Share) ReserveAtLeast(want, minimum int64) (int64, error) {
	if minimum < 0 || want < minimum {
		return 0, fmt.Errorf("nodemem: invalid reservation range [%d, %d]", minimum, want)
	}
	for {
		used := s.used.Load()
		grant := max(min(want, max(s.limit-used, 0)), minimum)
		if !s.used.CompareAndSwap(used, used+grant) {
			continue
		}
		if over := used + grant - s.limit; over > 0 {
			s.refused.Add(1)
			s.noteOverShare(over, used+grant)
		}
		return grant, nil
	}
}

func (s *Share) noteOverShare(over, charged int64) {
	for {
		logged := s.overShareLogged.Load()
		if over < 2*logged {
			return
		}
		if s.overShareLogged.CompareAndSwap(logged, over) {
			break
		}
	}
	if s.logf != nil {
		s.logf("memory plan: page-cache grants exceed the share by %d bytes (%d granted, share %d); "+
			"collections were opened at their dirty-transaction minimum (granted arena capacity, resident only as pages are cached); a bound of %d bytes covers them",
			over, charged, s.limit, BoundCovering(uint64(charged)))
	}
}

// TryReserve charges n bytes when the charge stays within the share and
// reports whether it did; a refusal is counted in Refused. Release returns the
// bytes.
func (s *Share) TryReserve(n int64) bool { return s.tryCharge(n) }

// Release returns bytes previously granted by ReserveAtLeast or TryReserve.
func (s *Share) Release(n int64) {
	if s != nil {
		s.release(n)
	}
}

// Add adjusts a reported share's gauge. Reported shares never refuse.
func (s *Share) Add(n int64) { s.used.Add(n) }

// Ledger is the process-wide reservation ledger for one plan.
type Ledger struct {
	plan   Plan
	shares [numShares]Share
	// Convenience views of shares; Share(id) reaches every share.
	PageCache, Query, Raft, Connections *Share

	// sample, when set before the ledger is shared, is invoked on the
	// reservation slow path so memory growth by admitted work drives the
	// process memory sample (and therefore shedding) even when no new
	// requests arrive. It must be cheap when the sample is fresh.
	sample func()

	mu          sync.Mutex
	head        *Reservation // registered reservations (>= registerBytes)
	pendingShed int64        // under mu: bytes of shed, unreleased reservations
	shedTarget  int64        // under mu: live charge shedding cancels down to

	shedding     atomic.Bool
	trips        atomic.Uint64
	shedQueries  atomic.Uint64
	shedBytes    atomic.Uint64
	lastObserved atomic.Uint64
}

// NewLedger builds the ledger for plan, or returns nil when the plan has no
// finite bound.
func NewLedger(plan Plan) *Ledger {
	if !plan.Finite() {
		return nil
	}
	l := &Ledger{plan: plan}
	for id := range l.shares {
		l.shares[id].init(plan.ShareBytes[id])
	}
	l.PageCache, l.Query = &l.shares[SharePageCache], &l.shares[ShareQuery]
	l.Raft, l.Connections = &l.shares[ShareRaft], &l.shares[ShareConnections]
	return l
}

// Share returns share id.
func (l *Ledger) Share(id ShareID) *Share { return &l.shares[id] }

// SetLogf installs the excess-grant log sink. Call it before the ledger is
// installed.
func (l *Ledger) SetLogf(logf func(format string, args ...any)) {
	if l != nil {
		for id := range l.shares {
			l.shares[id].logf = logf
		}
	}
}

// SetSampler installs the slow-path sampler. Call it before the ledger is
// installed or used by any reservation.
func (l *Ledger) SetSampler(sample func()) {
	if l != nil {
		l.sample = sample
	}
}

// Plan returns the plan the ledger enforces.
func (l *Ledger) Plan() Plan {
	if l == nil {
		return Plan{}
	}
	return l.plan
}

// Stats is a detached snapshot for metrics.
type Stats struct {
	Plan Plan
	// Charged, Refused, and OverShare are indexed by ShareID. Refused counts
	// refusals of the query share and grants past the share of the page-cache
	// share.
	Charged               [numShares]int64
	Refused               [numShares]uint64
	OverShare             [numShares]int64
	Shedding              bool
	ShedTrips             uint64
	ShedQueries           uint64
	ShedBytes             uint64
	LastObservedMemory    uint64
	RegisteredStatements  int
	PendingShedBytes      int64
	ReleaseThresholdBytes int64
	ShedTargetBytes       int64
}

// Stats returns the current charges and shed counters.
func (l *Ledger) Stats() Stats {
	if l == nil {
		return Stats{}
	}
	l.mu.Lock()
	registered := 0
	for r := l.head; r != nil; r = r.next {
		registered++
	}
	pending, target := l.pendingShed, l.shedTarget
	l.mu.Unlock()
	stats := Stats{
		Plan:      l.plan,
		Shedding:  l.shedding.Load(),
		ShedTrips: l.trips.Load(), ShedQueries: l.shedQueries.Load(), ShedBytes: l.shedBytes.Load(),
		LastObservedMemory:    l.lastObserved.Load(),
		RegisteredStatements:  registered,
		PendingShedBytes:      pending,
		ReleaseThresholdBytes: int64(l.plan.ReleaseBytes()),
		ShedTargetBytes:       target,
	}
	for id := range l.shares {
		stats.Charged[id] = l.shares[id].Used()
		stats.Refused[id] = l.shares[id].Refused()
		stats.OverShare[id] = l.shares[id].OverShare()
	}
	return stats
}

// Observe is called with every process memory sample. A sample above the
// trip level enters shedding; one below the clear level leaves it. Entering
// shedding fixes the release target: the smaller of the plan's release
// threshold (half the query share) and half the live query charge at the
// trip, so a trip caused by memory outside the query share still cancels the
// largest statements instead of finding the share already under threshold.
// While shedding, statements are cancelled largest-reservation-first until
// the live (not yet shed) charge is at or below that target. It returns the
// number of statements shed by this call.
func (l *Ledger) Observe(sample uint64) int {
	if l == nil {
		return 0
	}
	l.lastObserved.Store(sample)
	switch {
	case sample > l.plan.TripBytes():
		if !l.shedding.Load() {
			l.mu.Lock()
			if !l.shedding.Load() {
				l.shedTarget = min(int64(l.plan.ReleaseBytes()), (l.Query.Used()-l.pendingShed)/2)
				l.shedding.Store(true)
				l.trips.Add(1)
			}
			l.mu.Unlock()
		}
	case sample < l.plan.ClearBytes():
		l.shedding.Store(false)
		return 0
	}
	if !l.shedding.Load() {
		return 0
	}
	if sample > l.plan.ClearBytes() {
		l.PageCache.Reclaim(int64(sample - l.plan.ClearBytes()))
	}
	return l.shed()
}

func (l *Ledger) shed() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	shed := 0
	for l.Query.Used()-l.pendingShed > l.shedTarget {
		var victim *Reservation
		var victimBytes int64
		for r := l.head; r != nil; r = r.next {
			if r.shed.Load() {
				continue
			}
			if b := r.bytes.Load(); victim == nil || b > victimBytes {
				victim, victimBytes = r, b
			}
		}
		if victim == nil {
			break
		}
		victim.shed.Store(true)
		victim.shedCharge = victimBytes
		l.pendingShed += victimBytes
		l.shedQueries.Add(1)
		l.shedBytes.Add(uint64(victimBytes))
		shed++
	}
	return shed
}

func (l *Ledger) register(r *Reservation) {
	l.mu.Lock()
	if !r.registered {
		r.registered = true
		r.prev = nil
		r.next = l.head
		if l.head != nil {
			l.head.prev = r
		}
		l.head = r
	}
	l.mu.Unlock()
}

func (l *Ledger) unregister(r *Reservation) {
	l.mu.Lock()
	if r.registered {
		if r.prev != nil {
			r.prev.next = r.next
		} else {
			l.head = r.next
		}
		if r.next != nil {
			r.next.prev = r.prev
		}
		r.prev, r.next, r.registered = nil, nil, false
	}
	l.pendingShed -= r.shedCharge
	r.shedCharge = 0
	l.mu.Unlock()
}

var installed atomic.Pointer[Ledger]

// Install makes l the process ledger. Only command entry points call it,
// once, before serving; a nil l uninstalls.
func Install(l *Ledger) { installed.Store(l) }

// Installed returns the process ledger, or nil when the node has no finite
// bound or the code is running as an embedded library.
func Installed() *Ledger { return installed.Load() }
