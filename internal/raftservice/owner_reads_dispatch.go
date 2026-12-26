package raftservice

import (
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type readWaveTracker struct {
	concurrentUntil   time.Time
	lastSize          int
	lastUsedReadIndex bool
	timer             *time.Timer
	timerC            <-chan time.Time
	deadline          time.Time
	pending           []ownerRequest
}

func (t *readWaveTracker) stopTimer() {
	t.deadline = time.Time{}
	if t.timer != nil && t.timerC != nil {
		if !t.timer.Stop() {
			select {
			case <-t.timer.C:
			default:
			}
		}
		t.timerC = nil
	}
}

func (t *readWaveTracker) armTimer(now time.Time, d time.Duration) {
	if t.timerC != nil {
		return
	}
	t.deadline = now.Add(d)
	if t.timer == nil {
		t.timer = time.NewTimer(d)
	} else {
		t.timer.Reset(d)
	}
	t.timerC = t.timer.C
}

func (t *readWaveTracker) close() {
	if t.timer != nil {
		t.timer.Stop()
	}
}

func (t *readWaveTracker) readyToFlush(pendingReads int) bool {
	if len(t.pending) == 0 {
		return false
	}
	if pendingReads == 0 && t.timerC == nil {
		return true
	}
	return !t.deadline.IsZero() && !time.Now().Before(t.deadline)
}

func (t *readWaveTracker) collect(owner *Owner, first ownerRequest) (trailing ownerRequest, hasTrailing bool) {
	t.pending = append(t.pending, first)
	for len(t.pending) < 64 {
		select {
		case next := <-owner.ingress:
			if next.kind == requestReadLinear && !next.read.forceReadIndex && next.read.delivery != nil {
				t.pending = append(t.pending, next)
			} else {
				return next, true
			}
		default:
			return ownerRequest{}, false
		}
	}
	return ownerRequest{}, false
}

func (t *readWaveTracker) shouldFlush(owner *Owner, trailing ownerRequest, hasTrailing bool) bool {
	pendingCount := int(owner.pendingReadItems.Load())
	var now time.Time
	nowSet := false
	getNow := func() time.Time {
		if !nowSet {
			now = time.Now()
			nowSet = true
		}
		return now
	}
	if len(t.pending) >= 2 || pendingCount >= 2 {
		t.concurrentUntil = getNow().Add(20 * time.Millisecond)
	}
	switch {
	case len(t.pending) >= 32:
		return true
	case hasTrailing && trailing.kind != requestInbound && trailing.kind != requestReadAuthorityValidate:
		// Preserve ordering ahead of non-read / control / proposal requests.
		return true
	case !t.lastUsedReadIndex || t.concurrentUntil.IsZero():
		return true
	default:
		cur := getNow()
		if cur.After(t.concurrentUntil) {
			t.concurrentUntil = time.Time{}
			t.lastSize = 0
			return true
		}
		inFlight := len(owner.pendingReads) + owner.sharedReadWaiterCount
		available := pendingCount - inFlight
		target := available
		if len(owner.pendingReads) == 0 && t.lastSize > target {
			target = t.lastSize
		}
		if target < 2 && pendingCount >= 2 {
			target = 2
		}
		if target > 32 {
			target = 32
		}
		if target < 2 || len(t.pending) >= target {
			return true
		}
		t.armTimer(cur, 35*time.Microsecond)
		return false
	}
}

func (t *readWaveTracker) flush(owner *Owner, deferredReads *deferredReadIngress) {
	t.stopTimer()
	if len(t.pending) == 0 {
		return
	}
	// A flush admits nothing. A caller may reach here holding the next
	// non-read request, which it handles after the flush returns. Dequeuing
	// here would submit a later proposal ahead of that one, or park a later
	// control in ingressBarrier where the caller's own control then overwrites
	// it and it is never answered.
	if len(t.pending) > t.lastSize {
		t.lastSize = len(t.pending)
	}
	beforePending := len(owner.pendingReads)
	var releasedItems int
	var releasedBytes int64
	for _, r := range t.pending {
		if r.read.delivery.state.Load() == readDeliveryAbandoned {
			releasedItems++
			releasedBytes += r.bytes
			continue
		}
		err := owner.handle(r)
		if errors.Is(err, errOwnerReadDeferred) {
			deferredReads.retain(r)
		} else {
			releasedItems++
			releasedBytes += r.bytes
		}
	}
	t.lastUsedReadIndex = len(owner.pendingReads) > beforePending
	clear(t.pending)
	t.pending = t.pending[:0]
	if releasedItems > 0 {
		owner.releaseBatch(releasedItems, releasedBytes)
	}
}

func (owner *Owner) handleReadAuthorityValidate(request ownerRequest, reply *ownerReply) {
	member, found := owner.members[request.group]
	if !found || request.authorityGeneration == nil ||
		member.generation != request.authorityGeneration ||
		member.permit != request.authorityPermit ||
		!request.authorityPermit.valid(request.fence, request.authorityGeneration) ||
		!member.generation.active() ||
		!servingFenceMatchesIdentity(request.fence, member) {
		reply.err = ErrServingFence
		return
	}
	status, statusErr := owner.host.Status(request.group)
	if statusErr != nil {
		reply.err = statusErr
		return
	}
	if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.Term != request.fence.Term {
		reply.err = owner.notLeader(request.group, status)
		return
	}
	if authorityHost, ok := owner.host.(readAuthorityOwnerHost); ok {
		reply.err = authorityHost.ValidateReadAuthorityToken(
			request.group, request.authorityToken,
		)
	} else {
		reply.err = raftauthority.ErrPolicyDisabled
	}
}

// handleRead authorizes or enqueues one read request. It returns handled=true
// when the delivery has been retained by a barrier or parked list and must not
// be settled by the caller.
func (owner *Owner) handleRead(request ownerRequest, reply *ownerReply) (handled bool, err error) {
	member, found := owner.members[request.group]
	if !found || !servingFenceMatchesIdentity(request.read.fence, member) {
		reply.err = ErrServingFence
		return false, nil
	}
	var requestLedger RequestLedgerSource
	var executionPin ExecutionPinSource
	var routeGate RouteGateSource
	switch request.kind {
	case requestReadTransaction:
		if member.recovery == nil {
			reply.err = ErrServingFence
			return false, nil
		}
	case requestReadRequestLedger:
		var ok bool
		if requestLedger, ok = member.recovery.(RequestLedgerSource); !ok {
			reply.err = ErrServingFence
			return false, nil
		}
	case requestReadExecutionPin:
		var ok bool
		if executionPin, ok = member.recovery.(ExecutionPinSource); !ok {
			reply.err = ErrServingFence
			return false, nil
		}
	case requestReadRouteGate:
		var ok bool
		if routeGate, ok = member.recovery.(RouteGateSource); !ok {
			reply.err = ErrServingFence
			return false, nil
		}
	default:
		if member.read == nil {
			reply.err = ErrServingFence
			return false, nil
		}
	}
	if member.generation == nil || member.generation.isQuiescing() {
		reply.err = ErrServingFence
		return false, nil
	}
	status, statusErr := owner.host.Status(request.group)
	if statusErr != nil {
		reply.err = statusErr
		return false, nil
	}
	if status.MemberID != member.identity.MemberID {
		reply.err = ErrServingFence
		return false, nil
	}
	if status.Term != request.read.fence.Term {
		reply.err = owner.notLeader(request.group, status)
		return false, nil
	}
	serving := ServingState{Identity: member.identity, Command: member.command, Status: status}
	if request.read.authorize != nil && !request.read.authorize(serving) {
		reply.err = ErrServingAuthorization
		return false, nil
	}
	if request.kind == requestReadFollower {
		minApplied := request.read.minimumApplied
		if request.read.checkClosedTimestamp {
			// The replicated closure and Applied come from one published
			// cut: every write at or below the closure is applied there.
			// Also refuse a closure pushed more than MaxOffset ahead of
			// this replica's own wall clock (e.g., by a fast-skewed leader)
			// so ReadStale cannot trust a future-dated closure.
			if status.ClosedTimestamp.IsEmpty() ||
				owner.closedTimestampAheadOfWall(status.ClosedTimestamp) ||
				!request.read.readCut.IsEmpty() && !request.read.readCut.LessEq(status.ClosedTimestamp) {
				reply.err = ErrReadCutNotClosed
				return false, nil
			}
			if status.Applied > minApplied {
				minApplied = status.Applied
			}
		}
		if status.Applied < minApplied {
			// A follower that cannot serve the cut yet, whether it parks
			// or refuses the read, must not hold the group asleep.
			owner.wakeRefusingFollower(request.group, status)
			if request.read.waitApplied && request.read.delivery != nil {
				// A fenced generation can never grant the pin a settle
				// needs; refuse now exactly as the non-waiting path does.
				if !member.generation.active() {
					reply.err = ErrServingFence
					return false, nil
				}
				if owner.pendingReadSlotsFull() {
					reply.err = ErrIngressFull
					return false, nil
				}
				owner.parkFollowerRead(request.group, request.read.delivery, member, serving, minApplied)
				// Settled only by settleParkedReads or failParkedReads.
				return true, nil
			}
			reply.err = replicatedstate.ErrReadBehind
			return false, nil
		}
		if !member.generation.acquire() {
			reply.err = ErrServingFence
			return false, nil
		}
		reply.read = readAuthorization{
			source:         member.read,
			minimumApplied: minApplied,
			generation:     member.generation,
			state:          serving,
		}
		return false, nil
	}
	if status.LeaderID != member.identity.MemberID {
		reply.err = owner.notLeader(request.group, status)
		return false, nil
	}
	if request.read.staleReadDemand {
		owner.noteStaleReadDemand(request.group, status)
		// The demand path republished the member; continue from that cut
		// so no later store here can revert its clock-tick state.
		member = owner.members[request.group]
	}
	authorityTried := false
	if request.kind == requestReadLinear && request.read.authorityEligible &&
		!request.read.forceReadIndex && request.read.delivery != nil {
		if authority, usable, authorityErr, tried := owner.tryReadAuthority(
			request.group, request.read.minimumApplied, status, member, serving,
		); usable {
			if authorityErr != nil {
				reply.err = authorityErr
			} else {
				reply.read = authority
			}
			return false, nil
		} else {
			authorityTried = tried
		}
	}
	delivery := request.read.delivery
	delivery.source = member.read
	delivery.recovery = member.recovery
	delivery.requestLedger = requestLedger
	delivery.executionPin = executionPin
	delivery.routeGate = routeGate
	delivery.minimumApplied = request.read.minimumApplied
	delivery.generation = member.generation
	delivery.serving = serving
	if owner.pendingReadSlotsFull() {
		reply.err = ErrIngressFull
		return false, nil
	}
	if !delivery.contextSet {
		// The batch was frozen before the quorum round began. Requests
		// published later must issue another round, even if local leadership
		// and serving generation still appear unchanged.
		if !request.read.forceReadIndex {
			if shared, ok := owner.sharedReadBarrierFor(request.group, delivery.generation, delivery.admission, status.Term); ok {
				delivery.context = shared
				delivery.contextSet = true
				waiters := owner.sharedBarrierWaiters[shared]
				if waiters == nil {
					waiters = owner.acquireSharedBarrierSlice()
				}
				owner.sharedBarrierWaiters[shared] = append(waiters, delivery)
				owner.sharedReadWaiterCount++
				owner.metrics.observeReadIndexShared(request.group)
				return true, nil
			}
		}
		readCtx, contextErr := owner.nextReadContext(member.identity.NodeIncarnation)
		if contextErr != nil {
			reply.err = contextErr
			return false, nil
		}
		delivery.context = readCtx
		delivery.contextSet = true
	}
	// publish increments readAdmissionSequence atomically before enqueuing:
	// every eligible read has already been invoked and published before
	// the protocol can produce this proof.
	cutoff := owner.readAdmissionSequence.Load()
	if readErr := owner.host.ReadIndex(request.group, delivery.context[:]); readErr != nil {
		if errors.Is(readErr, raftmodel.ErrReadyPending) {
			// The event loop retains this exact request until the Host has
			// drained the pending Ready. Returning here deliberately bypasses
			// settlement; replying would turn ordinary async persistence into
			// a spurious user-visible availability failure.
			return true, errors.Join(errOwnerReadDeferred, readErr)
		}
		reply.err = readErr
		return false, nil
	}
	if authorityTried || request.read.authorityFallback {
		owner.metrics.observeAuthorityReadIndexFallback(request.group)
	}
	owner.pendingReads[delivery.context] = delivery
	// No later admitted read can use this proof when the primary is
	// already the newest admission. Avoid map churn on serial reads.
	if cutoff > delivery.admission {
		owner.setSharedReadBarrier(request.group, delivery.context, delivery.generation, cutoff, status.Term)
	}
	// The reply is settled only by the matching quorum barrier.
	return true, nil
}
