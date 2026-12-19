package gateway

import (
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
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
type durableRequestRecoveryRange struct {
	start, end requestledger.LedgerHome
	busy       bool
	// pendingDemand is the trigger of a demand that found the range busy;
	// DurableRequestRecoveryBackground when none is pending.
	pendingDemand DurableRequestRecoveryTrigger
	cursor        requestledger.RequestKey
	looked        bool
	observed      map[requestledger.RequestKey]durableRequestRecoveryObservation
	page          []durableRequestRecoveryCandidate
	// stuck holds this range's stuck requests; a completed sweep drops the
	// ones it did not see, so it never outgrows the open requests.
	stuck map[requestledger.RequestKey]durableRequestRecoveryStuck
	// waiting holds requests whose last attempt stopped for a reason expected
	// to clear (typically its deadline). They are attempted after every other
	// candidate of a page, so they cannot spend a pass's budget ahead of
	// requests not yet attempted. Stamped with the sweep that last saw them
	// and pruned like stuck.
	waiting          map[requestledger.RequestKey]uint64
	sweeps           uint64
	swept, lastSwept uint64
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
	ranges map[replication.Digest]*durableRequestRecoveryRange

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
		ranges: make(map[replication.Digest]*durableRequestRecoveryRange),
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
	for _, state := range recovery.ranges {
		if stuck, ok := state.stuck[key]; ok {
			recovery.unstick(state, key, stuck)
		}
	}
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
	for identity, state := range recovery.ranges {
		present := false
		for index := range topology.Ranges {
			if topology.Ranges[index].Identity == identity {
				present = true
				break
			}
		}
		if !present && !state.busy {
			for key, stuck := range state.stuck {
				recovery.unstick(state, key, stuck)
			}
			delete(recovery.ranges, identity)
			recovery.publishOpenRequestsLocked()
		}
	}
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
	state := recovery.ranges[identity]
	if state != nil && !state.busy && (state.start != ledgerRange.Start || state.end != ledgerRange.End) {
		for key, stuck := range state.stuck {
			recovery.unstick(state, key, stuck)
		}
		state = nil
	}
	if state == nil {
		state = &durableRequestRecoveryRange{start: ledgerRange.Start, end: ledgerRange.End,
			stuck:   make(map[requestledger.RequestKey]durableRequestRecoveryStuck),
			waiting: make(map[requestledger.RequestKey]uint64),
		}
		recovery.ranges[identity] = state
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

type durableRequestRecoveryCandidate struct {
	observation       durableRequestRecoveryObservation
	eligible, waiting bool
}

func (recovery *DurableRequestRecovery) passRange(
	ctx context.Context,
	trigger DurableRequestRecoveryTrigger,
	topology *DurableRequestLedgerTopology,
	ledgerRange *DurableRequestLedgerRange,
) error {
	var joined error
	for {
		state, ok := recovery.claimRange(topology, ledgerRange, trigger)
		if !ok {
			// A pending demand can outlive a split. Rebind the retained
			// identity before touching its cursor, even for an old pass.
			current := recovery.options.Topology.current.Load()
			if current == nil {
				return errors.Join(joined, ErrDurableRequestUnavailable)
			}
			if current == topology || ctx.Err() != nil {
				return joined
			}
			topology = current
			id := ledgerRange.Identity
			ledgerRange = nil
			for i := range topology.Ranges {
				if topology.Ranges[i].Identity == id {
					ledgerRange = &topology.Ranges[i]
					break
				}
			}
			if ledgerRange == nil {
				return joined
			}
			continue
		}
		joined = errors.Join(joined, recovery.passClaimedRange(ctx, trigger, ledgerRange, state))
		demanded, pending := recovery.releaseRange(state)
		if !pending || ctx.Err() != nil {
			return joined
		}
		// A demand arrived while this pass held the range: honour it now
		// rather than at the next background tick.
		trigger = demanded
	}
}

func (recovery *DurableRequestRecovery) passClaimedRange(
	ctx context.Context,
	trigger DurableRequestRecoveryTrigger,
	ledgerRange *DurableRequestLedgerRange,
	state *durableRequestRecoveryRange,
) error {
	// Only this pass touches the range's cursor and observations while it is
	// busy, so they are read without the lock between the network calls below.
	page, err := recovery.options.Scanner.ScanOpenRequests(ctx, ledgerRange.Route, ReplicatedOpenRequestScan{
		RangeIdentity: requestledger.Digest(ledgerRange.Identity), After: state.cursor,
		Limit: recovery.options.PageSize, MinimumApplied: 1,
	})
	if err != nil {
		return err
	}
	// Empty ranges are the common case. No observation map, deadline or
	// participant work is needed to finish an idle sweep.
	if len(page.Requests) == 0 {
		recovery.mu.Lock()
		state.looked, state.observed, state.page, state.cursor = false, nil, nil, page.Next
		if page.Next == (requestledger.RequestKey{}) {
			recovery.finishSweepLocked(state)
		}
		recovery.mu.Unlock()
		return nil
	}
	recovery.scanned.Add(uint64(len(page.Requests)))
	routing := recovery.options.RoutingVersion()
	// Only the range owner touches page scratch. Borrow entries from the
	// scanner for this pass only. Store compact observation metadata by
	// position and keep just one keyed map between the two reads.
	if cap(state.page) < len(page.Requests) {
		state.page = make([]durableRequestRecoveryCandidate, len(page.Requests))
	}
	slots := state.page[:len(page.Requests)]
	clear(slots)
	haveWork := false
	for index, entry := range page.Requests {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		prior, seen := state.observed[entry.Key]
		observation := durableRequestRecoveryObservation{
			revision: entry.Revision, ordinal: entry.NextStepOrdinal, phase: entry.Phase,
		}
		if recovery.skipStuck(state, entry, routing) {
			slots[index].observation = observation
			continue
		}
		if entry.Phase == requestledger.PhaseSealed {
			observation.pin = recovery.observePin(ctx, ledgerRange, entry)
		}
		slots[index].observation = observation
		if !state.looked || !seen {
			continue
		}
		if prior.revision != observation.revision || prior.ordinal != observation.ordinal ||
			prior.phase != observation.phase || prior.pin.active != observation.pin.active ||
			prior.pin.controllerEpoch != observation.pin.controllerEpoch ||
			prior.pin.leaseRevision != observation.pin.leaseRevision {
			// Someone moved it between the two reads.
			recovery.live.Add(1)
			continue
		}
		if entry.Phase == requestledger.PhasePlanning && page.Applied < entry.PlanningLeaseExpiryIndex ||
			entry.Phase == requestledger.PhaseSealed && (!observation.pin.known || !observation.pin.recoverable) {
			continue
		}
		slots[index].eligible = true
		_, slots[index].waiting = state.waiting[entry.Key]
		haveWork = true
	}

	// Run previously waiting requests last. Record only the earliest
	// skipped position, even if a later request was already attempted.
	resume := len(slots)
	if !state.looked {
		resume = 0
	} else if haveWork {
		budget, cancel := context.WithTimeout(ctx, recovery.options.RangeAttemptBudget)
		defer cancel()
		for _, waiting := range [...]bool{false, true} {
			for i, candidate := range slots {
				if !candidate.eligible || candidate.waiting != waiting {
					continue
				}
				if budget.Err() != nil {
					resume = min(resume, i)
					break
				}
				entry := page.Requests[i]
				class := recovery.attempt(budget, trigger, state, entry, candidate.observation, routing, page.Applied)
				if class == DurableRequestRecoveryWaiting {
					state.waiting[entry.Key] = state.sweeps
				} else {
					delete(state.waiting, entry.Key)
				}
			}
		}
	}

	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	clear(state.observed)
	state.swept += uint64(resume)
	state.looked = resume < len(slots)
	if state.looked {
		if resume > 0 {
			state.cursor = page.Requests[resume-1].Key
		}
		if state.observed == nil {
			state.observed = make(map[requestledger.RequestKey]durableRequestRecoveryObservation, len(slots)-resume)
		}
		for i := resume; i < len(slots); i++ {
			state.observed[page.Requests[i].Key] = slots[i].observation
		}
		return nil
	}
	state.cursor = page.Next
	if page.Next == (requestledger.RequestKey{}) {
		recovery.finishSweepLocked(state)
	}
	return nil
}

// skipStuck reports whether entry is a stuck request not yet eligible again,
// and forgets it when its head or the routing state has changed.
func (recovery *DurableRequestRecovery) skipStuck(
	state *durableRequestRecoveryRange,
	entry requestledger.OpenRequest,
	routing uint64,
) bool {
	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	stuck, ok := state.stuck[entry.Key]
	if !ok {
		return false
	}
	if stuck.revision == entry.Revision && stuck.routing == routing {
		// Classified once; not retried until the head or the routing state
		// it was judged against changes.
		stuck.sweep = state.sweeps
		state.stuck[entry.Key] = stuck
		return true
	}
	recovery.unstick(state, entry.Key, stuck)
	return false
}

// observePin reads the request's execution pin, identified by the pin digest
// the scan entry carries. A read failure leaves the pin unknown, which never
// permits an attempt.
func (recovery *DurableRequestRecovery) observePin(
	ctx context.Context,
	ledgerRange *DurableRequestLedgerRange,
	entry requestledger.OpenRequest,
) durableRequestRecoveryPin {
	if recovery.options.Pins == nil {
		return durableRequestRecoveryPin{known: true, recoverable: true}
	}
	pinID, err := executionpin.DerivePinIDFromBindingDigest(executionpin.Digest(entry.PinDigest))
	if err != nil {
		return durableRequestRecoveryPin{}
	}
	read, err := recovery.options.Pins.ReadExecutionPin(ctx, ledgerRange.Route, ReplicatedExecutionPinRead{
		Pin: pinID, MinimumApplied: 1,
	})
	if err != nil {
		return durableRequestRecoveryPin{}
	}
	if !read.Found || read.Record.Status != executionpin.StatusActive {
		return durableRequestRecoveryPin{known: true, recoverable: true}
	}
	// The same predicate AcquireOrRecover uses before it proposes Recover: a
	// lease that is still live belongs to a controller that may be running.
	return durableRequestRecoveryPin{
		known: true, active: true,
		controllerEpoch: read.Record.ControllerEpoch, leaseRevision: read.Record.LeaseRevision,
		recoverable: durableRequestPinRecoverable(read.Record, read.CommitClock, recovery.now()),
	}
}

func (recovery *DurableRequestRecovery) attempt(
	ctx context.Context,
	trigger DurableRequestRecoveryTrigger,
	state *durableRequestRecoveryRange,
	entry requestledger.OpenRequest,
	observation durableRequestRecoveryObservation,
	routing, applied uint64,
) DurableRequestRecoveryClass {
	key, err := DurableRequestLedgerKeyFromOpenRequest(entry)
	if err != nil {
		return 0
	}
	if local, ok := recovery.options.Requests.(durableRequestLocalDriver); ok && local.DrivingLocally(key) {
		// A call in this process is driving the request: it is live, and
		// attempting it here would only race its own client.
		recovery.skippedLocal.Add(1)
		return 0
	}
	var class DurableRequestRecoveryAttempt
	switch entry.Phase {
	case requestledger.PhasePlanning, requestledger.PhaseExpired:
		if entry.Phase == requestledger.PhasePlanning && applied < entry.PlanningLeaseExpiryIndex {
			// The planning lease is live; its owner may still append pages.
			return 0
		}
		recovery.attempts[trigger].Add(1)
		attemptCtx, cancel := context.WithTimeout(ctx, recovery.options.AttemptTimeout)
		after, settleErr := recovery.options.Requests.SettleUnplanned(attemptCtx, key, entry.Revision)
		cancel()
		class = classifyDurableRequestUnplannedAttempt(observation, after, settleErr)
	case requestledger.PhaseSealed:
		if !observation.pin.known || !observation.pin.recoverable {
			return 0
		}
		recovery.attempts[trigger].Add(1)
		attemptCtx, cancel := context.WithTimeout(withDurableRequestRecoveryAttempt(ctx), recovery.options.AttemptTimeout)
		outcome, found, replayErr := recovery.options.Requests.Replay(attemptCtx, key)
		cancel()
		var after DurableRequestRecoveryHead
		var afterErr error
		if replayErr != nil && !errors.Is(replayErr, ErrDurableRequestExpired) &&
			!errors.Is(replayErr, ErrDurableRequestAcknowledged) {
			readCtx, cancelRead := context.WithTimeout(context.WithoutCancel(ctx), recovery.options.AttemptTimeout)
			after, afterErr = recovery.options.Requests.RecoveryHead(readCtx, key)
			cancelRead()
		}
		class = classifyDurableRequestReplayAttempt(observation, outcome, found, replayErr, after, afterErr)
		if class.Class == DurableRequestRecoveryStuck &&
			class.Stall.DeterministicPreCommit() &&
			!recovery.options.DisableAutoAbortStuck {
			if aborter, ok := recovery.options.Requests.(DurableRequestRecoveryStuckAborter); ok {
				stallReason := class.Stall
				abortCtx, cancelAbort := context.WithTimeout(withDurableRequestRecoveryAttempt(ctx), recovery.options.AttemptTimeout)
				abortOutcome, abortFound, abortErr := aborter.AbortStuckRequest(abortCtx, key, stallReason)
				cancelAbort()
				switch {
				case abortErr == nil && abortFound:
					recovery.mu.Lock()
					if prior, ok := state.stuck[entry.Key]; ok {
						recovery.unstick(state, entry.Key, prior)
					}
					recovery.mu.Unlock()
					if abortOutcome.Committed {
						class = DurableRequestRecoveryAttempt{
							Class:   DurableRequestRecoveryResolved,
							Outcome: DurableRequestRecoveryCommitted,
						}
					} else {
						recovery.stuckAborted[stallReason].Add(1)
						class = DurableRequestRecoveryAttempt{
							Class:   DurableRequestRecoveryResolved,
							Outcome: DurableRequestRecoveryAborted,
						}
					}
				case errors.Is(abortErr, ErrDurableRequestExpired):
					recovery.mu.Lock()
					if prior, ok := state.stuck[entry.Key]; ok {
						recovery.unstick(state, entry.Key, prior)
					}
					recovery.mu.Unlock()
					class = DurableRequestRecoveryAttempt{
						Class:   DurableRequestRecoveryResolved,
						Outcome: DurableRequestRecoveryExpired,
					}
				case errors.Is(abortErr, ErrDurableRequestAcknowledged):
					recovery.mu.Lock()
					if prior, ok := state.stuck[entry.Key]; ok {
						recovery.unstick(state, entry.Key, prior)
					}
					recovery.mu.Unlock()
					class = DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}
				case abortErr == nil || errors.Is(abortErr, ErrDurableRequestUnavailable) ||
					errors.Is(abortErr, ErrReplicatedLeader) || errors.Is(abortErr, ErrReplicatedRoute):
					// A missing head can have moved during a split. Resolution
					// can also wrap a transport failure in a route mismatch.
					// Recheck both reads even without a new catalog generation.
					class = DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitUnavailable}
				case abortErr != nil:
					// A temporary partition during cleanup must not park a
					// request until the next catalog generation.
					if retry := classifyDurableRequestRecoveryError(abortErr); retry.Class == DurableRequestRecoveryWaiting || retry.Class == DurableRequestRecoveryLive {
						class = retry
					}
				}
			}
		}
	default:
		return 0
	}
	recovery.record(state, entry, class, routing)
	return class.Class
}

func (recovery *DurableRequestRecovery) record(
	state *durableRequestRecoveryRange,
	entry requestledger.OpenRequest,
	class DurableRequestRecoveryAttempt,
	routing uint64,
) {
	switch class.Class {
	case DurableRequestRecoveryResolved:
		recovery.resolved[class.Outcome].Add(1)
	case DurableRequestRecoveryAdvanced:
		recovery.advanced.Add(1)
	case DurableRequestRecoveryLive:
		recovery.live.Add(1)
	case DurableRequestRecoveryWaiting:
		recovery.waiting[class.Wait].Add(1)
	case DurableRequestRecoveryStuck:
		recovery.mu.Lock()
		if prior, ok := state.stuck[entry.Key]; ok {
			recovery.unstick(state, entry.Key, prior)
		}
		state.stuck[entry.Key] = durableRequestRecoveryStuck{
			revision: entry.Revision, routing: routing, reason: class.Stall, sweep: state.sweeps,
		}
		recovery.stuckCount[class.Stall].Add(1)
		recovery.mu.Unlock()
		keyDigest, _ := requestledger.KeyDigest(entry.Key)
		recovery.options.Logf(
			"gateway: durable request recovery: request %s stuck (phase=%d wave=%d revision=%d reason=%s)",
			hex.EncodeToString(keyDigest[:8]), entry.Phase, entry.NextStepOrdinal, entry.Revision, class.Stall,
		)
	}
}

// unstick runs with mu held.
func (recovery *DurableRequestRecovery) unstick(
	state *durableRequestRecoveryRange,
	key requestledger.RequestKey,
	stuck durableRequestRecoveryStuck,
) {
	delete(state.stuck, key)
	recovery.stuckCount[stuck.reason].Add(^uint64(0))
}

// finishSweepLocked records the range's swept open-request count and forgets
// stuck requests the completed sweep did not see, keeping the set bounded by
// the open requests that exist.
func (recovery *DurableRequestRecovery) finishSweepLocked(state *durableRequestRecoveryRange) {
	state.lastSwept, state.swept = state.swept, 0
	for key, stuck := range state.stuck {
		if stuck.sweep < state.sweeps {
			recovery.unstick(state, key, stuck)
		}
	}
	for key, sweep := range state.waiting {
		if sweep < state.sweeps {
			delete(state.waiting, key)
		}
	}
	state.sweeps++
	recovery.publishOpenRequestsLocked()
}

// publishOpenRequestsLocked sums every range's last completed sweep.
func (recovery *DurableRequestRecovery) publishOpenRequestsLocked() {
	var open uint64
	for _, state := range recovery.ranges {
		open += state.lastSwept
	}
	recovery.openRequests.Store(open)
}

// observedEntries reports the largest observation map any range holds; it is
// bounded by the page size.
func (recovery *DurableRequestRecovery) observedEntries() int {
	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	largest := 0
	for _, state := range recovery.ranges {
		largest = max(largest, len(state.observed))
	}
	return largest
}

// Snapshot copies the counters.
func (recovery *DurableRequestRecovery) Snapshot() DurableRequestRecoverySnapshot {
	var snapshot DurableRequestRecoverySnapshot
	if recovery == nil {
		return snapshot
	}
	snapshot.Passes = recovery.passes.Load()
	snapshot.Scanned = recovery.scanned.Load()
	snapshot.Advanced = recovery.advanced.Load()
	snapshot.Live = recovery.live.Load()
	snapshot.OpenRequests = recovery.openRequests.Load()
	snapshot.SkippedLocal = recovery.skippedLocal.Load()
	for index := range snapshot.Attempts {
		snapshot.Attempts[index] = recovery.attempts[index].Load()
	}
	for index := range snapshot.Resolved {
		snapshot.Resolved[index] = recovery.resolved[index].Load()
	}
	for index := range snapshot.Waiting {
		snapshot.Waiting[index] = recovery.waiting[index].Load()
	}
	for index := range snapshot.Stuck {
		snapshot.Stuck[index] = recovery.stuckCount[index].Load()
	}
	for index := range snapshot.StuckAborted {
		snapshot.StuckAborted[index] = recovery.stuckAborted[index].Load()
	}
	return snapshot
}

// classifyDurableRequestReplayAttempt names one Replay attempt from the
// observation it acted on, Replay's own result, and one head read taken after
// a non-terminal return.
func classifyDurableRequestReplayAttempt(
	observed durableRequestRecoveryObservation,
	outcome DurableRequestOutcome,
	found bool,
	replayErr error,
	after DurableRequestRecoveryHead,
	afterErr error,
) DurableRequestRecoveryAttempt {
	switch {
	case replayErr == nil && found:
		if outcome.Committed {
			return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryResolved, Outcome: DurableRequestRecoveryCommitted}
		}
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryResolved, Outcome: DurableRequestRecoveryAborted}
	case errors.Is(replayErr, ErrDurableRequestExpired):
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryResolved, Outcome: DurableRequestRecoveryExpired}
	case replayErr == nil || errors.Is(replayErr, ErrDurableRequestAcknowledged) ||
		ClassifyDurableRequestStall(replayErr) == DurableRequestStallPinHeld:
		// The head is gone, its client already acknowledged a terminal, or a
		// live controller holds its execution pin: someone else has it.
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}
	}
	if afterErr == nil && (!after.Found || after.Revision > observed.revision) {
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryAdvanced}
	}
	return classifyDurableRequestRecoveryError(replayErr)
}

// classifyDurableRequestUnplannedAttempt names one expiry, cleanup or retire
// attempt.
func classifyDurableRequestUnplannedAttempt(
	observed durableRequestRecoveryObservation,
	after DurableRequestRecoveryHead,
	settleErr error,
) DurableRequestRecoveryAttempt {
	if after.NotExecuted {
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryResolved, Outcome: DurableRequestRecoveryExpired}
	}
	if after.Found && after.Revision > observed.revision {
		if after.Phase == requestledger.PhaseExpired {
			// Our expiry or cleanup chunks landed; the retire did not yet.
			return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryAdvanced}
		}
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}
	}
	if settleErr == nil {
		if !after.Found || after.Phase == requestledger.PhaseAcked {
			return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}
		}
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitUnresolved}
	}
	return classifyDurableRequestRecoveryError(settleErr)
}

func classifyDurableRequestRecoveryError(err error) DurableRequestRecoveryAttempt {
	switch reason := ClassifyDurableRequestStall(err); reason {
	case DurableRequestStallPinHeld:
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryLive}
	case DurableRequestStallPinSession:
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitPinSession}
	case DurableRequestStallLedgerCapacity:
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitLedgerCapacity}
	case DurableRequestStallNone:
	default:
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryStuck, Stall: reason}
		}
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled):
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitDeadline}
	case errors.Is(err, ErrDurableRequestUnavailable) || errors.Is(err, ErrReplicatedLeader) ||
		errors.Is(err, ErrReplicatedRoute):
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitUnavailable}
	default:
		return DurableRequestRecoveryAttempt{Class: DurableRequestRecoveryWaiting, Wait: DurableRequestRecoveryWaitUnresolved}
	}
}
