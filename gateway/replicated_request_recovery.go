package gateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// The durable request recovery driver settles requests whose client stopped
// retrying. A request's ledger head keeps its byte reservation, and a sealed
// request's prepared targets keep their intents, until the head is settled, so
// an abandoned request must be driven by someone other than its client.
//
// Each pass reads one bounded page of a ledger range's open-request index and
// acts only on entries that did not move between two consecutive reads of the
// same page by this driver. Acting means one of:
//
//   - a Sealed or Prepared head: DurableRequestService.Replay, the same
//     recovery a client retry runs. Every step is a revision CAS that resumes,
//     so the driver racing a live client or another driver converges on the one
//     outcome the sealed program dictates.
//   - a Planning head whose planning lease has expired by the ledger's
//     applied-index rule: ExpirePlanning, bounded CleanupPlanning chunks for
//     its appended pages, then RetireExpiredPlanning, which in one apply
//     deletes the head, settles the request as not executed and releases its
//     reservation. A Planning head has dispatched nothing, so this never
//     cancels work, and the head stays indexed until the retire, so a failed
//     step is found again by the next pass.
//   - an Expired head: the cleanup chunks and the retire.
//
// Nothing here reads a wall clock to decide anything. The pass interval and
// per-attempt deadline are pacing only; the observation map is not authority
// and losing it delays one pass.

const (
	// DefaultDurableRequestRecoveryPageSize bounds the entries one pass reads
	// from one ledger range, and so the head, pin and Replay work it can start.
	DefaultDurableRequestRecoveryPageSize = 64
	// DefaultDurableRequestRecoveryAttemptTimeout paces one attempt. Every
	// step it covers is a CAS that a later attempt resumes.
	DefaultDurableRequestRecoveryAttemptTimeout = 30 * time.Second
	durableRequestRecoveryDemandBuffer          = 16
)

// DurableRequestRecoveryTrigger names why a pass ran.
type DurableRequestRecoveryTrigger uint8

const (
	DurableRequestRecoveryBackground DurableRequestRecoveryTrigger = iota
	DurableRequestRecoveryCapacityDemand
	// DurableRequestRecoveryTopologyDemand: a topology controller found a
	// group it must change held by an open transaction
	// (source_transactions_active) and demanded a pass over every range.
	DurableRequestRecoveryTopologyDemand
	DurableRequestRecoveryTriggerCount
)

var durableRequestRecoveryTriggerLabels = [DurableRequestRecoveryTriggerCount]string{
	"background", "capacity_demand", "topology_barrier",
}

func (trigger DurableRequestRecoveryTrigger) String() string {
	if trigger >= DurableRequestRecoveryTriggerCount {
		return "invalid"
	}
	return durableRequestRecoveryTriggerLabels[trigger]
}

// DurableRequestRecoveryOutcome is the terminal an attempt reached.
type DurableRequestRecoveryOutcome uint8

const (
	DurableRequestRecoveryCommitted DurableRequestRecoveryOutcome = iota
	DurableRequestRecoveryAborted
	DurableRequestRecoveryExpired
	DurableRequestRecoveryOutcomeCount
)

var durableRequestRecoveryOutcomeLabels = [DurableRequestRecoveryOutcomeCount]string{
	"committed", "aborted", "expired",
}

func (outcome DurableRequestRecoveryOutcome) String() string {
	if outcome >= DurableRequestRecoveryOutcomeCount {
		return "invalid"
	}
	return durableRequestRecoveryOutcomeLabels[outcome]
}

// DurableRequestRecoveryWait is why an attempt stopped short of a terminal
// for a reason expected to clear by itself.
type DurableRequestRecoveryWait uint8

const (
	DurableRequestRecoveryWaitNone DurableRequestRecoveryWait = iota
	DurableRequestRecoveryWaitPinSession
	DurableRequestRecoveryWaitLedgerCapacity
	DurableRequestRecoveryWaitDeadline
	DurableRequestRecoveryWaitUnavailable
	DurableRequestRecoveryWaitUnresolved
	DurableRequestRecoveryWaitCount
)

var durableRequestRecoveryWaitLabels = [DurableRequestRecoveryWaitCount]string{
	"none", "pin_session_unavailable", "ledger_capacity", "deadline", "unavailable", "unresolved",
}

func (wait DurableRequestRecoveryWait) String() string {
	if wait >= DurableRequestRecoveryWaitCount {
		return "invalid"
	}
	return durableRequestRecoveryWaitLabels[wait]
}

// DurableRequestRecoveryClass is the one class of an attempt.
type DurableRequestRecoveryClass uint8

const (
	DurableRequestRecoveryResolved DurableRequestRecoveryClass = iota + 1
	DurableRequestRecoveryAdvanced
	DurableRequestRecoveryLive
	DurableRequestRecoveryWaiting
	DurableRequestRecoveryStuck
)

// DurableRequestRecoveryAttempt is one classified attempt. Exactly one of
// Outcome, Wait or Stall is meaningful, selected by Class.
type DurableRequestRecoveryAttempt struct {
	Class   DurableRequestRecoveryClass
	Outcome DurableRequestRecoveryOutcome
	Wait    DurableRequestRecoveryWait
	Stall   DurableRequestStallReason
}

// DurableRequestRecoveryHead is the part of a request's ledger state the driver
// needs. Phase is PhaseAcked once the request's tombstone exists.
type DurableRequestRecoveryHead struct {
	Found           bool
	Phase           requestledger.Phase
	Revision        uint64
	NextStepOrdinal uint64
	Applied         uint64
	PinDigest       requestledger.Digest
	NotExecuted     bool
}

// DurableRequestRecoveryRequests is the request authority the driver calls.
// DurableRequestService implements it.
type DurableRequestRecoveryRequests interface {
	Replay(context.Context, DurableRequestLedgerKey) (DurableRequestOutcome, bool, error)
	RecoveryHead(context.Context, DurableRequestLedgerKey) (DurableRequestRecoveryHead, error)
	SettleUnplanned(context.Context, DurableRequestLedgerKey, uint64) (DurableRequestRecoveryHead, error)
}

// DurableRequestRecoveryStuckAborter aborts a deterministically stalled
// PhaseSealed request when its coordinator has not committed, driving target
// abort-release and settling the ledger record as aborted so ledger
// reservations and target intents are released.
type DurableRequestRecoveryStuckAborter interface {
	AbortStuckRequest(
		ctx context.Context,
		key DurableRequestLedgerKey,
		reason DurableRequestStallReason,
	) (DurableRequestOutcome, bool, error)
}

var _ DurableRequestRecoveryStuckAborter = (*DurableRequestService)(nil)

// durableRequestLocalDriver reports the requests this process is driving
// itself; DurableRequestService implements it.
type durableRequestLocalDriver interface {
	DrivingLocally(DurableRequestLedgerKey) bool
}

var _ durableRequestLocalDriver = (*DurableRequestService)(nil)

// DurableRequestOpenRequestScanner pages a ledger range's open-request index.
// ReplicatedExecutor implements it.
type DurableRequestOpenRequestScanner interface {
	ScanOpenRequests(context.Context, ReplicatedRoute, ReplicatedOpenRequestScan) (ReplicatedOpenRequestScanResult, error)
}

// DurableRequestRecoveryPinReader point-reads one execution pin.
// ReplicatedExecutor implements it.
type DurableRequestRecoveryPinReader interface {
	ReadExecutionPin(context.Context, ReplicatedRoute, ReplicatedExecutionPinRead) (ReplicatedExecutionPinReadResult, error)
}

// DurableRequestRecoveryDemand carries a capacity refusal's ledger home, or a
// topology barrier's demand for every range, to the recovery driver.
// Signalling never blocks and never allocates; a full buffer drops the
// signal, and the next background pass covers the ranges anyway.
type DurableRequestRecoveryDemand struct {
	ch chan replication.Digest
	// topology holds at most one pending whole-topology demand. A data group
	// does not record which ledger range homes the request whose transaction
	// pins it, so a topology barrier demands every range.
	topology chan struct{}
}

// NewDurableRequestRecoveryDemand returns an empty demand channel pair.
func NewDurableRequestRecoveryDemand() DurableRequestRecoveryDemand {
	return DurableRequestRecoveryDemand{
		ch:       make(chan replication.Digest, durableRequestRecoveryDemandBuffer),
		topology: make(chan struct{}, 1),
	}
}

// DemandTopology asks for a pass over every ledger range on behalf of a
// topology change waiting on an open transaction. Repeated demands before the
// driver takes the first collapse into one.
func (demand *DurableRequestRecoveryDemand) DemandTopology() {
	if demand == nil || demand.topology == nil {
		return
	}
	select {
	case demand.topology <- struct{}{}:
	default:
	}
}

// TopologyDemands is the stream of whole-topology demands.
func (demand *DurableRequestRecoveryDemand) TopologyDemands() <-chan struct{} {
	if demand == nil {
		return nil
	}
	return demand.topology
}

func (demand *DurableRequestRecoveryDemand) demand(identity replication.Digest) {
	if demand == nil || demand.ch == nil {
		return
	}
	select {
	case demand.ch <- identity:
	default:
	}
}

// Demands is the stream of ledger range identities whose Create was refused
// for capacity.
func (demand *DurableRequestRecoveryDemand) Demands() <-chan replication.Digest {
	if demand == nil {
		return nil
	}
	return demand.ch
}

type DurableRequestRecoveryOptions struct {
	Topology *DurableRequestLedgerTopologyHolder
	Requests DurableRequestRecoveryRequests
	Scanner  DurableRequestOpenRequestScanner
	// Pins may be nil only where no request can hold an execution pin.
	Pins     DurableRequestRecoveryPinReader
	PageSize uint16
	// AttemptTimeout paces one attempt. RangeAttemptBudget bounds all the
	// attempts one pass makes on one ledger range, so one slow range cannot
	// starve the others; requests it leaves are attempted on a later pass.
	AttemptTimeout     time.Duration
	RangeAttemptBudget time.Duration
	// RoutingVersion names the routing and catalog state a stuck request is
	// judged against; a change makes every stuck request eligible again.
	RoutingVersion func() uint64
	// DisableAutoAbortStuck keeps deterministically stuck PhaseSealed requests
	// in state.stuck instead of automatically driving AbortStuckRequest.
	DisableAutoAbortStuck bool
	Logf                  func(string, ...any)
}

// DurableRequestRecoverySnapshot is a copy of the driver's counters. Stuck is
// indexed by DurableRequestStallReason.
type DurableRequestRecoverySnapshot struct {
	Passes       uint64
	Scanned      uint64
	Attempts     [DurableRequestRecoveryTriggerCount]uint64
	Resolved     [DurableRequestRecoveryOutcomeCount]uint64
	Advanced     uint64
	Live         uint64
	Waiting      [DurableRequestRecoveryWaitCount]uint64
	Stuck        [DurableRequestStallReasonCount]uint64
	StuckAborted [DurableRequestStallReasonCount]uint64
	OpenRequests uint64
	// SkippedLocal counts candidates not attempted because a call in this
	// process was driving them.
	SkippedLocal uint64
}

type durableRequestRecoveryPin struct {
	known, active   bool
	controllerEpoch uint64
	leaseRevision   uint64
	recoverable     bool
}

type durableRequestRecoveryObservation struct {
	revision, ordinal uint64
	phase             requestledger.Phase
	pin               durableRequestRecoveryPin
}

type durableRequestRecoveryStuck struct {
	revision, routing uint64
	reason            DurableRequestStallReason
	sweep             uint64
}

// durableRequestRecoveryRange is one ledger range's driver state. busy
// serializes passes over the range. A background pass that finds it busy
// skips it, since the running pass is already acting on it; a demanded pass
// that finds it busy leaves one pending demand, which the owning pass runs as
// soon as it releases the range.
type recoveryKV[V any] struct {
	key requestledger.RequestKey
	val V
}

type recoveryKeyTable[V any] struct {
	items []recoveryKV[V]
}

func (t *recoveryKeyTable[V]) len() int { return len(t.items) }

func (t *recoveryKeyTable[V]) get(key requestledger.RequestKey) (V, bool) {
	for i := range t.items {
		if t.items[i].key == key {
			return t.items[i].val, true
		}
	}
	var zero V
	return zero, false
}

func (t *recoveryKeyTable[V]) set(key requestledger.RequestKey, val V) {
	for i := range t.items {
		if t.items[i].key == key {
			t.items[i].val = val
			return
		}
	}
	t.items = append(t.items, recoveryKV[V]{key: key, val: val})
}

func (t *recoveryKeyTable[V]) delete(key requestledger.RequestKey) {
	for i := range t.items {
		if t.items[i].key == key {
			last := len(t.items) - 1
			t.items[i] = t.items[last]
			var zero recoveryKV[V]
			t.items[last] = zero
			t.items = t.items[:last]
			return
		}
	}
}

func (t *recoveryKeyTable[V]) clear() {
	clear(t.items)
	t.items = t.items[:0]
}

type durableRequestRecoveryRange struct {
	start, end requestledger.LedgerHome
	busy       bool
	// pendingDemand is the trigger of a demand that found the range busy;
	// DurableRequestRecoveryBackground when none is pending.
	pendingDemand DurableRequestRecoveryTrigger
	cursor        requestledger.RequestKey
	looked        bool
	observed      recoveryKeyTable[durableRequestRecoveryObservation]
	page          []durableRequestRecoveryCandidate
	stuck         recoveryKeyTable[durableRequestRecoveryStuck]
	waiting       recoveryKeyTable[uint64]
	sweeps        uint64
	swept         uint64
	lastSwept     uint64
}

// DurableRequestRecovery is the background driver. Pass and Demand may run
// concurrently; mu guards only driver state and is never held across a
// network call. Snapshot is safe concurrently with both.
type DurableRequestRecovery struct {
	options DurableRequestRecoveryOptions
	// now is the local wall clock in nanoseconds, a liveness hint only: on
	// an idle group whose replicated clock has not reached a pin's expiry it
	// decides when an attempt is worth proposing. Apply judges the takeover.
	now func() int64

	mu     sync.Mutex
	ranges bytemap.Table[*durableRequestRecoveryRange]

	passes, scanned, advanced, live, openRequests, skippedLocal atomic.Uint64
	attempts                                                    [DurableRequestRecoveryTriggerCount]atomic.Uint64
	resolved                                                    [DurableRequestRecoveryOutcomeCount]atomic.Uint64
	waiting                                                     [DurableRequestRecoveryWaitCount]atomic.Uint64
	stuckCount                                                  [DurableRequestStallReasonCount]atomic.Uint64
	stuckAborted                                                [DurableRequestStallReasonCount]atomic.Uint64
}

func NewDurableRequestRecovery(options DurableRequestRecoveryOptions) (*DurableRequestRecovery, error) {
	if options.Topology == nil || options.Requests == nil || options.Scanner == nil {
		return nil, ErrDurableRequest
	}
	if options.PageSize == 0 {
		options.PageSize = DefaultDurableRequestRecoveryPageSize
	}
	if options.AttemptTimeout <= 0 {
		options.AttemptTimeout = DefaultDurableRequestRecoveryAttemptTimeout
	}
	if options.RangeAttemptBudget <= 0 {
		options.RangeAttemptBudget = 2 * options.AttemptTimeout
	}
	if options.RoutingVersion == nil {
		topology := options.Topology
		options.RoutingVersion = func() uint64 {
			if current := topology.current.Load(); current != nil {
				return current.Generation
			}
			return 0
		}
	}
	if options.Logf == nil {
		options.Logf = func(string, ...any) {}
	}
	return &DurableRequestRecovery{
		options: options, now: durableRequestPinWallNow,
	}, nil
}

// Pass runs one bounded pass over every ledger range. It returns the joined
// scan errors; a range whose scan failed keeps its cursor and observations.
func (recovery *DurableRequestRecovery) Pass(ctx context.Context) error {
	return recovery.run(ctx, DurableRequestRecoveryBackground, nil)
}

// Demand runs one pass over the ledger range a capacity refusal named, under
// the same stall rule as a background pass.
func (recovery *DurableRequestRecovery) Demand(ctx context.Context, identity replication.Digest) error {
	return recovery.run(ctx, DurableRequestRecoveryCapacityDemand, &identity)
}

// DemandTopology runs one pass over every ledger range for a topology
// barrier. Like any pass it acts only on requests that held still between two
// reads of their page, so a barrier that persists demands again on its next
// controller pass and the second demand acts.
func (recovery *DurableRequestRecovery) DemandTopology(ctx context.Context) error {
	return recovery.run(ctx, DurableRequestRecoveryTopologyDemand, nil)
}

// AbortStuckRequest explicitly aborts and reclaims a deterministically stalled
// PhaseSealed request when its coordinator has not committed, clearing any
// tracked entry from state.stuck once settled.
func (recovery *DurableRequestRecovery) AbortStuckRequest(
	ctx context.Context,
	key DurableRequestLedgerKey,
	reason DurableRequestStallReason,
) (DurableRequestOutcome, bool, error) {
	if recovery == nil || ctx == nil || !validDurableRequestLedgerKey(key) || !reason.DeterministicPreCommit() {
		return DurableRequestOutcome{}, false, ErrDurableRequest
	}
	aborter, ok := recovery.options.Requests.(DurableRequestRecoveryStuckAborter)
	if !ok {
		return DurableRequestOutcome{}, false, ErrDurableRequestUnavailable
	}
	abortCtx, cancel := context.WithTimeout(withDurableRequestRecoveryAttempt(ctx), recovery.options.AttemptTimeout)
	outcome, found, err := aborter.AbortStuckRequest(abortCtx, key, reason)
	cancel()
	if err == nil && found {
		recovery.clearStuckKey(key.RequestKey)
		if outcome.Committed {
			recovery.resolved[DurableRequestRecoveryCommitted].Add(1)
		} else {
			recovery.stuckAborted[reason].Add(1)
			recovery.resolved[DurableRequestRecoveryAborted].Add(1)
		}
		return outcome, true, nil
	}
	if errors.Is(err, ErrDurableRequestExpired) {
		recovery.clearStuckKey(key.RequestKey)
		recovery.resolved[DurableRequestRecoveryExpired].Add(1)
	} else if errors.Is(err, ErrDurableRequestAcknowledged) {
		recovery.clearStuckKey(key.RequestKey)
	}
	return outcome, found, err
}

func (recovery *DurableRequestRecovery) clearStuckKey(key requestledger.RequestKey) {
	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	recovery.ranges.Iterate(func(_ []byte, state *durableRequestRecoveryRange) bool {
		if stuck, ok := state.stuck.get(key); ok {
			recovery.unstick(state, key, stuck)
		}
		return true
	})
}

func (recovery *DurableRequestRecovery) run(
	ctx context.Context,
	trigger DurableRequestRecoveryTrigger,
	only *replication.Digest,
) error {
	if recovery == nil || ctx == nil {
		return ErrDurableRequest
	}
	topology := recovery.options.Topology.snapshot()
	if topology == nil {
		return ErrDurableRequestUnavailable
	}
	recovery.passes.Add(1)
	if only == nil {
		recovery.forgetRemovedRanges(topology)
	}
	var joined error
	for index := range topology.Ranges {
		ledgerRange := &topology.Ranges[index]
		if only != nil && ledgerRange.Identity != *only {
			continue
		}
		if err := recovery.passRange(ctx, trigger, topology, ledgerRange); err != nil {
			joined = errors.Join(joined, err)
		}
		if ctx.Err() != nil {
			return errors.Join(joined, ctx.Err())
		}
	}
	return joined
}

func (recovery *DurableRequestRecovery) forgetRemovedRanges(topology *DurableRequestLedgerTopology) {
	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	if topology != recovery.options.Topology.current.Load() {
		return
	}
	recovery.ranges.Iterate(func(key []byte, state *durableRequestRecoveryRange) bool {
		var identity replication.Digest
		copy(identity[:], key)
		present := false
		for index := range topology.Ranges {
			if topology.Ranges[index].Identity == identity {
				present = true
				break
			}
		}
		if !present && !state.busy {
			for len(state.stuck.items) > 0 {
				e := state.stuck.items[0]
				recovery.unstick(state, e.key, e.val)
			}
			recovery.ranges.Delete(key)
			recovery.publishOpenRequestsLocked()
		}
		return true
	})
}

// claimRange marks the range busy, or reports false when another pass is on
// it; a demanded pass then leaves its demand pending for that pass.
func (recovery *DurableRequestRecovery) claimRange(
	topology *DurableRequestLedgerTopology,
	ledgerRange *DurableRequestLedgerRange,
	trigger DurableRequestRecoveryTrigger,
) (*durableRequestRecoveryRange, bool) {
	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	if topology != recovery.options.Topology.current.Load() {
		return nil, false
	}
	identity := ledgerRange.Identity
	state, _ := recovery.ranges.Get(identity[:])
	if state != nil && !state.busy && (state.start != ledgerRange.Start || state.end != ledgerRange.End) {
		for len(state.stuck.items) > 0 {
			e := state.stuck.items[0]
			recovery.unstick(state, e.key, e.val)
		}
		state = nil
	}
	if state == nil {
		state = &durableRequestRecoveryRange{start: ledgerRange.Start, end: ledgerRange.End}
		recovery.ranges.Put(identity[:], state)
	}
	if state.busy {
		if trigger != DurableRequestRecoveryBackground {
			state.pendingDemand = trigger
		}
		return nil, false
	}
	state.busy = true
	return state, true
}

// releaseRange frees the range and returns the trigger of a demand that
// arrived while it was busy, if any; the caller runs that demand next.
func (recovery *DurableRequestRecovery) releaseRange(
	state *durableRequestRecoveryRange,
) (DurableRequestRecoveryTrigger, bool) {
	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	state.busy = false
	demanded := state.pendingDemand
	state.pendingDemand = DurableRequestRecoveryBackground
	return demanded, demanded != DurableRequestRecoveryBackground
}
