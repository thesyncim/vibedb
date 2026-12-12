package nodemem

import (
	"errors"
	"fmt"
	"math"
	"runtime"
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

// Share is one named share of the plan. Charge and release are lock-free
// atomic operations; hot counters are isolated on separate 128-byte cache
// lines to eliminate false sharing on both x86-64 and arm64.
type Share struct {
	limit int64
	_     [120]byte
	used  atomic.Int64
	_     [120]byte

	refused atomic.Uint64
	// overShareLogged is the excess grant last written to the log (see
	// ReserveAtLeast); a new line is written only when it doubles.
	overShareLogged atomic.Int64
	reclaimedBytes  atomic.Uint64
	reclaimRuns     atomic.Uint64
	reclaiming      atomic.Bool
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
// reclaimed (0 when no reclaimer is registered or another reclamation is
// already in progress). Invocation is non-reentrant and panic-safe so
// emergency memory pressure never deadlocks or crashes the node.
func (s *Share) Reclaim(targetBytes int64) int64 {
	if s == nil || targetBytes <= 0 {
		return 0
	}
	fn := s.reclaimer.Load()
	if fn == nil || *fn == nil {
		return 0
	}
	if !s.reclaiming.CompareAndSwap(false, true) {
		return 0
	}
	reclaimed := s.invokeReclaimerSafe(*fn, targetBytes)
	if reclaimed > 0 {
		s.reclaimedBytes.Add(uint64(reclaimed))
	}
	s.reclaimRuns.Add(1)
	return reclaimed
}

func (s *Share) invokeReclaimerSafe(fn func(int64) int64, targetBytes int64) (reclaimed int64) {
	defer func() {
		if recover() != nil {
			reclaimed = 0
		}
		s.reclaiming.Store(false)
	}()
	return fn(targetBytes)
}

// ReclaimedBytes returns cumulative bytes reported freed by the share's reclaimer.
func (s *Share) ReclaimedBytes() uint64 {
	if s == nil {
		return 0
	}
	return s.reclaimedBytes.Load()
}

// ReclaimRuns returns the number of times the share's reclaimer was executed.
func (s *Share) ReclaimRuns() uint64 {
	if s == nil {
		return 0
	}
	return s.reclaimRuns.Load()
}

func (s *Share) init(limit uint64) {
	if limit > math.MaxInt64 {
		limit = math.MaxInt64
	}
	s.limit = int64(limit)
}

// Limit is the share's size in bytes.
func (s *Share) Limit() int64 {
	if s == nil {
		return 0
	}
	return s.limit
}

// Used is the bytes currently charged (enforced shares) or reported (gauge
// shares).
func (s *Share) Used() int64 {
	if s == nil {
		return 0
	}
	return s.used.Load()
}

// Refused counts refused reservations.
func (s *Share) Refused() uint64 {
	if s == nil {
		return 0
	}
	return s.refused.Load()
}

// OverShare is how far the charge is above the share (0 when within it).
// Only the page-cache share can exceed its size: each collection is always
// granted its dirty-transaction minimum.
func (s *Share) OverShare() int64 {
	if s == nil {
		return 0
	}
	return max(s.used.Load()-s.limit, 0)
}

// tryCharge charges n bytes if the result stays within the limit. It is a
// compare-and-swap loop, so the charge is never above the limit even
// transiently. The uncontended single-CAS path stays small enough to inline.
func (s *Share) tryCharge(n int64) bool {
	if s == nil || n <= 0 {
		return true
	}
	used := s.used.Load()
	if n <= s.limit-used && s.used.CompareAndSwap(used, used+n) {
		return true
	}
	return s.tryChargeSlow(n)
}

func (s *Share) tryChargeSlow(n int64) bool {
	limit := s.limit
	used := s.used.Load()
	for spins := 0; ; spins++ {
		if n > limit-used {
			s.refused.Add(1)
			return false
		}
		if s.used.CompareAndSwap(used, used+n) {
			return true
		}
		if spins >= 4 && spins&3 == 0 {
			runtime.Gosched()
		}
		used = s.used.Load()
	}
}

// tryChargeNoCount attempts to charge n bytes without bumping refused on
// failure; used by TryReserveOrReclaim before trying reclamation.
func (s *Share) tryChargeNoCount(n int64) bool {
	if s == nil || n <= 0 {
		return true
	}
	used := s.used.Load()
	if n <= s.limit-used && s.used.CompareAndSwap(used, used+n) {
		return true
	}
	return s.tryChargeNoCountSlow(n)
}

func (s *Share) tryChargeNoCountSlow(n int64) bool {
	limit := s.limit
	used := s.used.Load()
	for spins := 0; ; spins++ {
		if n > limit-used {
			return false
		}
		if s.used.CompareAndSwap(used, used+n) {
			return true
		}
		if spins >= 4 && spins&3 == 0 {
			runtime.Gosched()
		}
		used = s.used.Load()
	}
}

func (s *Share) release(n int64) {
	if s != nil && n > 0 {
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
	if s == nil {
		return want, nil
	}
	limit := s.limit
	for {
		used := s.used.Load()
		grant := max(min(want, max(limit-used, 0)), minimum)
		if !s.used.CompareAndSwap(used, used+grant) {
			continue
		}
		if over := used + grant - limit; over > 0 {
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

// TryReserveOrReclaim charges n bytes on the lock-free fast path; if the share
// is full and has a registered reclaimer, it invokes Reclaim(n) once
// (non-reentrantly and panic-safely) and retries before refusing.
func (s *Share) TryReserveOrReclaim(n int64) bool {
	if s == nil || n <= 0 {
		return true
	}
	if s.tryChargeNoCount(n) {
		return true
	}
	if s.reclaimer.Load() != nil {
		s.Reclaim(n)
	}
	return s.tryCharge(n)
}

// Release returns bytes previously granted by ReserveAtLeast or TryReserve.
func (s *Share) Release(n int64) {
	if s != nil {
		s.release(n)
	}
}

// Add adjusts a reported share's gauge. Reported shares never refuse.
func (s *Share) Add(n int64) {
	if s != nil {
		s.used.Add(n)
	}
}

const (
	registryShards    = 32
	registryShardMask = registryShards - 1
)

// registryShard is one cache-line-isolated doubly linked list of large
// (>= registerBytes) reservations. Sharding eliminates single-mutex contention
// across 32-64 concurrent query statements while keeping shedding exact via
// fixed-order shard locking (0..registryShards-1).
type registryShard struct {
	mu    sync.Mutex
	head  *Reservation
	count atomic.Int64
	_     [104]byte
}

// PressureCallback is notified on hysteretic memory pressure transitions
// outside all ledger locks.
type PressureCallback func(level PressureLevel, sample, bound uint64)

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

	// regShards distributes large-statement register/unregister across
	// independent mutexes. Lock ordering: shedMu -> regShards[0..15].mu.
	regShards [registryShards]registryShard

	_         [120]byte
	nextShard atomic.Uint64
	_         [120]byte

	pendingShed atomic.Int64
	shedTarget  atomic.Int64

	// shedMu serializes Observe pressure transitions and shed passes.
	shedMu sync.Mutex

	pressure         atomic.Uint32
	shedding         atomic.Bool
	trips            atomic.Uint64
	shedQueries      atomic.Uint64
	shedBytes        atomic.Uint64
	lastObserved     atomic.Uint64
	pressureCallback atomic.Pointer[PressureCallback]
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

// SetPressureCallback installs an optional callback invoked when the ledger
// transitions between PressureNormal, PressureSoft, and PressureCritical.
// Callbacks run outside all ledger locks and are panic-recovered.
func (l *Ledger) SetPressureCallback(cb PressureCallback) {
	if l == nil {
		return
	}
	if cb == nil {
		l.pressureCallback.Store(nil)
		return
	}
	l.pressureCallback.Store(&cb)
}

// PressureLevel returns the current hysteretic memory pressure level.
func (l *Ledger) PressureLevel() PressureLevel {
	if l == nil {
		return PressureNormal
	}
	return PressureLevel(l.pressure.Load())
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
	ReclaimedBytes        [numShares]uint64
	Pressure              PressureLevel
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

// Stats returns the current charges and shed counters. It is completely
// lock-free and performs zero allocations.
func (l *Ledger) Stats() Stats {
	if l == nil {
		return Stats{}
	}
	var registered int64
	for i := range l.regShards {
		registered += l.regShards[i].count.Load()
	}
	stats := Stats{
		Plan:                  l.plan,
		Pressure:              PressureLevel(l.pressure.Load()),
		Shedding:              l.shedding.Load(),
		ShedTrips:             l.trips.Load(),
		ShedQueries:           l.shedQueries.Load(),
		ShedBytes:             l.shedBytes.Load(),
		LastObservedMemory:    l.lastObserved.Load(),
		RegisteredStatements:  int(max(registered, 0)),
		PendingShedBytes:      l.pendingShed.Load(),
		ReleaseThresholdBytes: int64(l.plan.ReleaseBytes()),
		ShedTargetBytes:       l.shedTarget.Load(),
	}
	for id := range l.shares {
		stats.Charged[id] = l.shares[id].Used()
		stats.Refused[id] = l.shares[id].Refused()
		stats.OverShare[id] = l.shares[id].OverShare()
		stats.ReclaimedBytes[id] = l.shares[id].ReclaimedBytes()
	}
	return stats
}

// Observe is called with every process memory sample. A sample above the
// trip level enters critical pressure and shedding; one below the clear level
// leaves shedding. Between SoftTripBytes and TripBytes, Observe enters soft
// pressure (clearing below SoftClearBytes) and proactively invokes clean-memory
// reclamation on the page-cache share before shedding becomes necessary.
//
// Entering shedding fixes the release target: the smaller of the plan's release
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

	// Fast path: well below soft threshold and already normal.
	if sample < l.plan.SoftClearBytes() && PressureLevel(l.pressure.Load()) == PressureNormal {
		return 0
	}

	var (
		transitioned bool
		newLevel     PressureLevel
		shedding     bool
	)

	l.shedMu.Lock()
	prevLevel := PressureLevel(l.pressure.Load())
	switch {
	case sample > l.plan.TripBytes():
		if !l.shedding.Load() {
			live := max(l.Query.Used()-l.pendingShed.Load(), 0)
			l.shedTarget.Store(min(int64(l.plan.ReleaseBytes()), live/2))
			l.shedding.Store(true)
			l.trips.Add(1)
		}
		newLevel = PressureCritical
		shedding = true
	case sample < l.plan.ClearBytes():
		if l.shedding.Load() {
			l.shedding.Store(false)
			l.shedTarget.Store(0)
		}
		switch {
		case sample > l.plan.SoftTripBytes():
			newLevel = PressureSoft
		case sample < l.plan.SoftClearBytes():
			newLevel = PressureNormal
		default:
			if prevLevel >= PressureSoft {
				newLevel = PressureSoft
			} else {
				newLevel = PressureNormal
			}
		}
		shedding = false
	default:
		// Inside critical hysteresis band [ClearBytes, TripBytes].
		shedding = l.shedding.Load()
		if shedding {
			newLevel = PressureCritical
		} else if sample > l.plan.SoftTripBytes() || prevLevel >= PressureSoft {
			newLevel = PressureSoft
		} else {
			newLevel = PressureNormal
		}
	}
	if newLevel != prevLevel {
		l.pressure.Store(uint32(newLevel))
		transitioned = true
	}
	l.shedMu.Unlock()

	if transitioned {
		l.notifyPressure(newLevel, sample)
	}

	if !shedding {
		if newLevel == PressureSoft && sample > l.plan.SoftClearBytes() {
			deficit := clampUint64ToInt64(sample - l.plan.SoftClearBytes())
			l.PageCache.Reclaim(deficit)
		}
		return 0
	}

	// Critical pressure: reclaim clean page-cache memory first, then any other
	// registered share reclaimers when still above TripBytes, outside all locks.
	if sample > l.plan.ClearBytes() {
		deficit := clampUint64ToInt64(sample - l.plan.ClearBytes())
		reclaimed := l.PageCache.Reclaim(deficit)
		if sample > l.plan.TripBytes() && reclaimed < deficit {
			rem := deficit - reclaimed
			for id := range l.shares {
				if ShareID(id) == SharePageCache {
					continue
				}
				if got := l.shares[id].Reclaim(rem); got > 0 {
					rem -= got
					if rem <= 0 {
						break
					}
				}
			}
		}
	}
	return l.shed()
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func (l *Ledger) notifyPressure(level PressureLevel, sample uint64) {
	cb := l.pressureCallback.Load()
	if cb == nil || *cb == nil {
		return
	}
	defer func() { _ = recover() }()
	(*cb)(level, sample, l.plan.BoundBytes)
}

func (l *Ledger) shed() int {
	l.shedMu.Lock()
	defer l.shedMu.Unlock()
	if !l.shedding.Load() {
		return 0
	}
	// Acquire all registry shard locks in ascending order (deadlock-free
	// relative to register/unregister which lock at most one shard).
	for i := range l.regShards {
		l.regShards[i].mu.Lock()
	}
	defer func() {
		for i := registryShards - 1; i >= 0; i-- {
			l.regShards[i].mu.Unlock()
		}
	}()

	target := l.shedTarget.Load()
	shed := 0
	for l.Query.Used()-l.pendingShed.Load() > target {
		var victim *Reservation
		var victimBytes int64
		for i := range l.regShards {
			for r := l.regShards[i].head; r != nil; r = r.next {
				if r.shed.Load() {
					continue
				}
				b := r.bytes.Load()
				if b <= 0 {
					continue
				}
				if victim == nil || b > victimBytes {
					victim, victimBytes = r, b
				}
			}
		}
		if victim == nil {
			break
		}
		victim.shed.Store(true)
		victim.shedCharge = victimBytes
		l.pendingShed.Add(victimBytes)
		l.shedQueries.Add(1)
		l.shedBytes.Add(uint64(victimBytes))
		shed++
	}
	return shed
}

func (l *Ledger) register(r *Reservation) {
	var idx uint8
	if r.shardAssigned {
		idx = r.shard
	} else {
		idx = uint8(l.nextShard.Add(1) & registryShardMask)
		r.shard = idx
		r.shardAssigned = true
	}
	shard := &l.regShards[idx]
	shard.mu.Lock()
	// Transition registering -> registered under the shard lock so a concurrent
	// Release either sees registering (preventing insert here) or registered
	// (guaranteed happens-before on r.shard and serialized on shard.mu).
	if r.regState.CompareAndSwap(regStateRegistering, regStateRegistered) {
		r.registered = true
		r.prev = nil
		r.next = shard.head
		if shard.head != nil {
			shard.head.prev = r
		}
		shard.head = r
		shard.count.Add(1)
	}
	shard.mu.Unlock()
}

func (l *Ledger) unregister(r *Reservation) {
	shard := &l.regShards[r.shard]
	shard.mu.Lock()
	if r.registered {
		if r.prev != nil {
			r.prev.next = r.next
		} else {
			shard.head = r.next
		}
		if r.next != nil {
			r.next.prev = r.prev
		}
		r.prev, r.next, r.registered = nil, nil, false
		shard.count.Add(-1)
	}
	if r.shedCharge != 0 {
		l.pendingShed.Add(-r.shedCharge)
		r.shedCharge = 0
	}
	shard.mu.Unlock()
}

var installed atomic.Pointer[Ledger]

// Install makes l the process ledger. Only command entry points call it,
// once, before serving; a nil l uninstalls.
func Install(l *Ledger) { installed.Store(l) }

// Installed returns the process ledger, or nil when the node has no finite
// bound or the code is running as an embedded library.
func Installed() *Ledger { return installed.Load() }
