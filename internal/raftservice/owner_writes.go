package raftservice

import (
	"context"
	"errors"
	"runtime/trace"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replication"
)

type proposalWaveGroupState struct {
	concurrentUntil     time.Time
	maxConcurrent       int
	inFlight            int
	consecutiveTimeouts int
}

type proposalWaveGroupEntry struct {
	group raftmember.GroupKey
	state proposalWaveGroupState
}

const proposalWaveLinearCap = 16

type proposalWaveTracker struct {
	lastIdx  int
	states   []proposalWaveGroupEntry
	index    []int32 // open-addressed hash table: slot stores state index + 1, 0 = empty
	timer    *time.Timer
	timerC   <-chan time.Time
	deadline time.Time
}

func hashGroupKey(group raftmember.GroupKey) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, b := range group.GroupID {
		h ^= uint64(b)
		h *= prime64
	}
	for _, b := range group.ShardIncarnation {
		h ^= uint64(b)
		h *= prime64
	}
	h ^= group.TopologyRecoveryEpoch
	h *= prime64
	return h ^ (h >> 33)
}

func (t *proposalWaveTracker) growIndex() {
	capSize := max(len(t.index)*2, 64)
	for capSize < len(t.states)*2 {
		capSize <<= 1
	}
	t.index = make([]int32, capSize)
	mask := uint64(capSize - 1)
	for i := range t.states {
		slot := hashGroupKey(t.states[i].group) & mask
		for t.index[slot] != 0 {
			slot = (slot + 1) & mask
		}
		t.index[slot] = int32(i + 1)
	}
}

func (t *proposalWaveTracker) stateFor(group raftmember.GroupKey) *proposalWaveGroupState {
	if t.lastIdx < len(t.states) && t.states[t.lastIdx].group == group {
		return &t.states[t.lastIdx].state
	}
	if len(t.index) != 0 {
		mask := uint64(len(t.index) - 1)
		slot := hashGroupKey(group) & mask
		for {
			entry := t.index[slot]
			if entry == 0 {
				break
			}
			idx := int(entry - 1)
			if t.states[idx].group == group {
				t.lastIdx = idx
				return &t.states[idx].state
			}
			slot = (slot + 1) & mask
		}
	} else {
		for i := range t.states {
			if t.states[i].group == group {
				t.lastIdx = i
				return &t.states[i].state
			}
		}
	}
	idx := len(t.states)
	t.states = append(t.states, proposalWaveGroupEntry{group: group})
	if len(t.index) != 0 {
		if len(t.states)*2 > len(t.index) {
			t.growIndex()
		} else {
			mask := uint64(len(t.index) - 1)
			slot := hashGroupKey(group) & mask
			for t.index[slot] != 0 {
				slot = (slot + 1) & mask
			}
			t.index[slot] = int32(idx + 1)
		}
	} else if len(t.states) > proposalWaveLinearCap {
		t.growIndex()
	}
	t.lastIdx = idx
	return &t.states[idx].state
}

func (t *proposalWaveTracker) stopTimer() {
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

func (t *proposalWaveTracker) armTimer(now time.Time, d time.Duration) {
	newDeadline := now.Add(d)
	if t.timerC != nil {
		if !t.deadline.IsZero() && !newDeadline.Before(t.deadline) {
			return
		}
		t.stopTimer()
	}
	t.deadline = newDeadline
	if t.timer == nil {
		t.timer = time.NewTimer(d)
	} else {
		t.timer.Reset(d)
	}
	t.timerC = t.timer.C
}

func (t *proposalWaveTracker) expired(now time.Time) bool {
	return !t.deadline.IsZero() && !now.Before(t.deadline)
}

func (t *proposalWaveTracker) close() {
	if t.timer != nil {
		t.timer.Stop()
	}
}

func (t *proposalWaveTracker) evaluate(
	owner *Owner,
	collector *proposalIngressCollector,
	ingressBarrierPending bool,
	hasAsync bool,
	now time.Time,
) bool {
	if !collector.active() {
		return false
	}
	state := t.stateFor(collector.group)
	queued := len(collector.requests)
	// On a single-group lane, owner.pendingProposalCount is exact for this
	// group and captures concurrent callers that have already reserved
	// pending budget before their ingress send completes. On a multi-group
	// lane, isolate each group using its own queued + inFlight count so
	// activity or stalls on Group A never delay Group B.
	pending := queued + state.inFlight
	if owner.members.len <= 1 {
		if ownerPending := int(owner.pendingProposalCount.Load()); ownerPending > pending {
			pending = ownerPending
		}
	}
	if queued >= 2 || pending >= 2 {
		state.concurrentUntil = now.Add(20 * time.Millisecond)
		if pending > state.maxConcurrent {
			state.maxConcurrent = pending
		}
		if queued > state.maxConcurrent {
			state.maxConcurrent = queued
		}
	}
	if collector.full() || ingressBarrierPending || !hasAsync || state.concurrentUntil.IsZero() {
		return true
	}
	if now.After(state.concurrentUntil) {
		state.concurrentUntil = time.Time{}
		state.maxConcurrent = 0
		state.consecutiveTimeouts = 0
		return true
	}
	target := state.maxConcurrent
	if pending > target {
		target = pending
	}
	if target > cap(collector.requests) {
		target = cap(collector.requests)
	}
	if target < 2 || queued >= target {
		return true
	}
	inFlight := state.inFlight
	if owner.members.len <= 1 {
		ownerInFlight := int(owner.pendingProposalCount.Load()) - queued
		if ownerInFlight <= 0 {
			state.inFlight = 0
			inFlight = 0
		} else if ownerInFlight < inFlight {
			inFlight = ownerInFlight
		}
	} else if inFlight > 0 && owner.registry != nil && !owner.registry.GroupHasPendingProposals(collector.group) {
		state.inFlight = 0
		inFlight = 0
	}
	if inFlight > 0 {
		// A prior wave for this group is still replicating/fsyncing in
		// Raft. Keep this wave open non-blockingly so Host can commit/apply
		// the prior wave and its clients can return and merge into one full
		// wave.
		t.armTimer(now, 20*time.Millisecond)
	} else {
		// Nothing is in-flight in Raft for this group; wait up to 450us
		// non-blockingly for the remaining active clients to finish their
		// RPC/pgwire turn.
		t.armTimer(now, 450*time.Microsecond)
	}
	return false
}

func (t *proposalWaveTracker) recordFlush(owner *Owner, group raftmember.GroupKey, n int, timedOut bool) {
	state := t.stateFor(group)
	if n > state.maxConcurrent {
		state.maxConcurrent = n
	}
	if timedOut {
		if state.inFlight == 0 {
			state.consecutiveTimeouts++
			if state.consecutiveTimeouts >= 3 && n < state.maxConcurrent {
				state.maxConcurrent = n
				state.consecutiveTimeouts = 0
				if n <= 1 && (owner.members.len > 1 || owner.pendingProposalCount.Load() <= 1) {
					state.concurrentUntil = time.Time{}
					state.maxConcurrent = 0
				}
			}
		}
	} else {
		state.consecutiveTimeouts = 0
	}
}

func (owner *Owner) handleProposal(request ownerRequest, reply *ownerReply) {
	member, found := owner.members.get(request.group)
	if !found || !servingFenceMatchesIdentity(request.fence, member) {
		reply.err = ErrServingFence
		return
	}
	command, err := replication.OpenCommand(request.data)
	if err != nil {
		reply.err = err
		return
	}
	if replication.IsDataAuthority(command.AuthorityClass) &&
		!owner.dataEpochsMatchApplied(request.group, command) {
		// The applied binding has already moved. Refuse before enqueue so
		// a catalog that still names the previous ownership cannot become
		// an admitted unknown. The refusal is cleared once this proposal
		// carries the applied epochs.
		if member.state == memberProposalQuiesced {
			member.state = memberServing
			owner.storeOwnerMember(request.group, member)
		}
		reply.err = ErrServingFence
		return
	}
	if member.state == memberProposalQuiesced && replication.IsDataAuthority(command.AuthorityClass) {
		// Once the applied epochs have moved, a command that matches them
		// is the post-publish write and must be admitted. Until then, user
		// data stays out of the registry while topology still runs.
		if owner.memberEpochsLagApplied(request.group, member.command) ||
			owner.ownershipQuiesceSuperseded(request.group, &member) {
			member.state = memberServing
			owner.storeOwnerMember(request.group, member)
		} else {
			reply.err = raftserve.ErrProposalRefused
			return
		}
	}
	if !commandMatchesFence(command, request.fence) && !CatalogCommandReplayMatchesFence(command, request.fence) {
		reply.err = ErrServingFence
		return
	}
	status, err := owner.host.Status(request.group)
	if err != nil {
		reply.err = err
		return
	}
	reply.state = ServingState{
		Identity: member.identity,
		Command:  member.command,
		Status:   status,
	}
	if request.authorize != nil && !request.authorize(reply.state) {
		reply.err = ErrServingAuthorization
		return
	}
	if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.Term != request.fence.Term {
		reply.err = owner.notLeader(request.group, status)
		return
	}
	reply.waiter, reply.err = owner.registry.Enqueue(owner.host, request.group, request.data)
	if reply.err == nil {
		reply.waiter, reply.err = handoffProposalWaiter(request.delivery, reply.waiter)
	}
}

// Submit registers and proposes one already-canonical command. Cancellation
// after registry admission returns UnknownOutcomeError with an owned exact-byte
// retry payload.
func (owner *Owner) Submit(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) (Result, error) {
	return owner.submit(ctx, fence, command, false, nil)
}

// SubmitOwned transfers one exact-length, capacity-clamped command allocation
// into the synchronous serving path. It exists for the native server decoder,
// which already owns its frame and retains its request bytes for the duration
// of the call. Unlike Submit, an enqueue-time unknown does not copy retry bytes:
// the gateway retains the canonical request and owns retry identity.
func (owner *Owner) SubmitOwned(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) (Result, error) {
	return owner.submit(ctx, fence, command, true, nil)
}

// SubmitOwnedAuthorized fuses dynamic serving authorization with the exact
// serialized fence/status cut used to admit an owned proposal. The callback
// must not block or retain State.
func (owner *Owner) SubmitOwnedAuthorized(
	ctx context.Context,
	fence ServingFence,
	command []byte,
	authorize ProposalAuthorization,
) (Result, error) {
	if authorize == nil {
		return Result{}, ErrInvalidOwner
	}
	return owner.submit(ctx, fence, command, true, authorize)
}

func (owner *Owner) submit(
	ctx context.Context,
	fence ServingFence,
	command []byte,
	transfer bool,
	authorize ProposalAuthorization,
) (Result, error) {
	if len(command) == 0 || len(command) > replication.MaxCommandBytes {
		return Result{}, ErrInvalidOwner
	}
	if transfer && cap(command) != len(command) {
		return Result{}, ErrInvalidOwner
	}
	if ctx == nil {
		return Result{}, ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return Result{}, cause
	}
	if err := owner.reservePendingProposalForGroup(fence.Group, int64(len(command))); err != nil {
		return Result{}, err
	}
	defer owner.releasePendingProposalForGroup(fence.Group, int64(len(command)))
	// Exact-length allocation keeps the ingress byte charge equal to retained
	// capacity instead of relying on append growth-class rounding.
	owned := command
	if !transfer {
		owned = make([]byte, len(command))
		copy(owned, command)
	}
	admissionRegion := trace.StartRegion(ctx, "raft.proposal.admission")
	reply, err := owner.enqueueProposal(ctx, ownerRequest{
		kind: requestProposal, group: fence.Group, fence: fence, data: owned,
		bytes:     int64(cap(owned)),
		authorize: authorize,
	})
	admissionRegion.End()
	if err != nil {
		result := Result{State: reply.state}
		if errors.Is(err, ErrOutcomeUnknown) {
			if transfer {
				return result, err
			}
			return result, &UnknownOutcomeError{
				Command: append([]byte(nil), owned...), Cause: err,
			}
		}
		return result, err
	}
	waiter := reply.waiter
	commitRegion := trace.StartRegion(ctx, "raft.proposal.commit")
	outcome, waitErr := waiter.Wait(ctx)
	commitRegion.End()
	if waitErr != nil {
		waiter.Cancel()
		return Result{State: reply.state}, &UnknownOutcomeError{
			Command: owned[:len(owned):len(owned)], Cause: waitErr,
		}
	}
	completion := make([]byte, 0, outcome.CompletionBytes)
	var refusalBuf [raftmodel.MaxNormalApplyRefusalBytes]byte
	var returnDocsSlot *returnDocsPoolBuf
	var returnDocsDst []byte
	if n, has := waiter.HasReturnDocs(); has && n <= raftmodel.MaxNormalApplyReturnDocsBytes {
		returnDocsSlot = returnDocsBufPool.Get()
		returnDocsDst = returnDocsSlot.data[:0]
	}
	completion, refusal, returnDocs, taken, takeErr := waiter.TakeCompletionIntoWithSidecars(
		completion, refusalBuf[:0], returnDocsDst,
	)
	if takeErr != nil {
		if returnDocsSlot != nil {
			returnDocsBufPool.Put(returnDocsSlot)
		}
		waiter.Cancel()
		return Result{State: reply.state}, &UnknownOutcomeError{
			Command: owned[:len(owned):len(owned)], Cause: takeErr,
		}
	}
	if len(returnDocs) == 0 && returnDocsSlot != nil {
		returnDocsBufPool.Put(returnDocsSlot)
		returnDocsSlot = nil
	}
	result := Result{
		Outcome: taken, Completion: completion,
		Refusal: refusalBuf, RefusalLen: uint8(len(refusal)),
		ReturnDocs: returnDocs, returnDocsPool: returnDocsSlot,
		State: reply.state,
	}
	if outcomeErr := taken.Err(); outcomeErr != nil {
		switch taken.Code {
		case raftserve.OutcomeNotLeader, raftserve.OutcomeProposalAbandoned:
			// These infrastructure outcomes do not distinguish admission from
			// refusal and cannot prove that no peer committed the command.
			return result, &UnknownOutcomeError{
				Command: owned[:len(owned):len(owned)], Cause: outcomeErr,
			}
		}
		return result, outcomeErr
	}
	return result, nil
}

// reservePendingProposal runs before any command-sized allocation. The
// reservation stays charged across registry admission, Wait, completion take,
// cancellation, and exact unknown-outcome handoff.
func (owner *Owner) reservePendingProposal(bytes int64) error {
	return owner.reservePendingProposalForGroup(raftmember.GroupKey{}, bytes)
}

func (owner *Owner) reservePendingProposalForGroup(_ raftmember.GroupKey, bytes int64) error {
	if owner == nil || bytes <= 0 || bytes > owner.limits.MaxPendingProposalBytes {
		return ErrPendingProposalsFull
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.state != ownerRunning {
		return errors.Join(ErrOwnerClosed, owner.failure)
	}
	if owner.pendingProposalItems == owner.limits.MaxPendingProposalItems ||
		bytes > owner.limits.MaxPendingProposalBytes-owner.pendingProposalBytes {
		return ErrPendingProposalsFull
	}
	owner.pendingProposalItems++
	owner.pendingProposalBytes += bytes
	owner.pendingProposalCount.Add(1)
	return nil
}

func (owner *Owner) releasePendingProposal(bytes int64) {
	owner.releasePendingProposalForGroup(raftmember.GroupKey{}, bytes)
}

func (owner *Owner) releasePendingProposalForGroup(_ raftmember.GroupKey, bytes int64) {
	owner.mu.Lock()
	owner.pendingProposalItems--
	owner.pendingProposalBytes -= bytes
	owner.pendingProposalCount.Add(-1)
	owner.mu.Unlock()
}
