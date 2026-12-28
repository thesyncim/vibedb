package gateway

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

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
		state.looked, state.page, state.cursor = false, nil, page.Next
		state.observed.clear()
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
		prior, seen := state.observed.get(entry.Key)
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
		_, slots[index].waiting = state.waiting.get(entry.Key)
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
					state.waiting.set(entry.Key, state.sweeps)
				} else {
					state.waiting.delete(entry.Key)
				}
			}
		}
	}

	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	state.observed.clear()
	state.swept += uint64(resume)
	state.looked = resume < len(slots)
	if state.looked {
		if resume > 0 {
			state.cursor = page.Requests[resume-1].Key
		}
		for i := resume; i < len(slots); i++ {
			state.observed.set(page.Requests[i].Key, slots[i].observation)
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
	stuck, ok := state.stuck.get(entry.Key)
	if !ok {
		return false
	}
	if stuck.revision == entry.Revision && stuck.routing == routing {
		// Classified once; not retried until the head or the routing state
		// it was judged against changes.
		stuck.sweep = state.sweeps
		state.stuck.set(entry.Key, stuck)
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
					if prior, ok := state.stuck.get(entry.Key); ok {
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
					if prior, ok := state.stuck.get(entry.Key); ok {
						recovery.unstick(state, entry.Key, prior)
					}
					recovery.mu.Unlock()
					class = DurableRequestRecoveryAttempt{
						Class:   DurableRequestRecoveryResolved,
						Outcome: DurableRequestRecoveryExpired,
					}
				case errors.Is(abortErr, ErrDurableRequestAcknowledged):
					recovery.mu.Lock()
					if prior, ok := state.stuck.get(entry.Key); ok {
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
		if prior, ok := state.stuck.get(entry.Key); ok {
			recovery.unstick(state, entry.Key, prior)
		}
		state.stuck.set(entry.Key, durableRequestRecoveryStuck{
			revision: entry.Revision, routing: routing, reason: class.Stall, sweep: state.sweeps,
		})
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
	state.stuck.delete(key)
	recovery.stuckCount[stuck.reason].Add(^uint64(0))
}

// finishSweepLocked records the range's swept open-request count and forgets
// stuck requests the completed sweep did not see, keeping the set bounded by
// the open requests that exist.
func (recovery *DurableRequestRecovery) finishSweepLocked(state *durableRequestRecoveryRange) {
	state.lastSwept, state.swept = state.swept, 0
	for i := 0; i < len(state.stuck.items); {
		e := state.stuck.items[i]
		if e.val.sweep < state.sweeps {
			recovery.unstick(state, e.key, e.val)
			continue
		}
		i++
	}
	for i := 0; i < len(state.waiting.items); {
		e := state.waiting.items[i]
		if e.val < state.sweeps {
			state.waiting.delete(e.key)
			continue
		}
		i++
	}
	state.sweeps++
	recovery.publishOpenRequestsLocked()
}

// publishOpenRequestsLocked sums every range's last completed sweep.
func (recovery *DurableRequestRecovery) publishOpenRequestsLocked() {
	var open uint64
	recovery.ranges.Iterate(func(_ []byte, state *durableRequestRecoveryRange) bool {
		open += state.lastSwept
		return true
	})
	recovery.openRequests.Store(open)
}

// observedEntries reports the largest observation map any range holds; it is
// bounded by the page size.
func (recovery *DurableRequestRecovery) observedEntries() int {
	recovery.mu.Lock()
	defer recovery.mu.Unlock()
	largest := 0
	recovery.ranges.Iterate(func(_ []byte, state *durableRequestRecoveryRange) bool {
		largest = max(largest, state.observed.len())
		return true
	})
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
