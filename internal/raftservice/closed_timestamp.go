package raftservice

import (
	"context"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"go.etcd.io/raft/v3"
)

// DefaultClosedTimestampEmitInterval paces the closed-timestamp barriers of
// one group whose commit index keeps advancing. It is pacing only and never a
// safety parameter: an active group's closed timestamp trails its leader's
// clock by about one interval plus one quorum round, and a group pays at most
// one barrier round per interval. A ReadStale staleness bound must be at least
// this interval plus the maximum clock offset to be servable without leader
// contact.
const DefaultClosedTimestampEmitInterval = 200 * time.Millisecond

// ClosedTimestampPropagationConfig configures leader-driven closed-timestamp
// emission on an Owner. A leader emits only what a quorum barrier proved; see
// maybeEmitClosedTimestamp.
type ClosedTimestampPropagationConfig struct {
	// Clock supplies the leader's Hybrid Logical Clock and is advanced by
	// received closed timestamps. Setting Clock to nil disables emission;
	// received updates are still applied.
	Clock *hlc.Clock
	// EmitInterval is the minimum HLC wall-time interval between two barriers
	// of the same group. Zero selects DefaultClosedTimestampEmitInterval.
	EmitInterval time.Duration
	// MinPendingWriteTS optionally reports the earliest uncommitted write
	// timestamp tracked outside the Owner's proposal registry. When non-empty,
	// closedTS is clamped strictly below it. Shipped binaries leave it nil:
	// replicated state carries no HLC, prepared intents are replicated state
	// whose reads fail closed, and in-flight proposals are already clamped by
	// pendingWriteTS.
	MinPendingWriteTS func(raftmember.GroupKey) hlc.Timestamp
}

type closedTimestampPropagator struct {
	clock             *hlc.Clock
	emitInterval      time.Duration
	minPendingWriteTS func(raftmember.GroupKey) hlc.Timestamp
}

func newClosedTimestampPropagator(cfg ClosedTimestampPropagationConfig) (*closedTimestampPropagator, error) {
	if cfg.Clock == nil {
		return nil, nil
	}
	if cfg.EmitInterval < 0 {
		return nil, ErrInvalidOwner
	}
	interval := cfg.EmitInterval
	if interval == 0 {
		interval = DefaultClosedTimestampEmitInterval
	}
	return &closedTimestampPropagator{
		clock: cfg.Clock, emitInterval: interval, minPendingWriteTS: cfg.MinPendingWriteTS,
	}, nil
}

// closedTimestampEmission is the leader half of one group's closed-timestamp
// state. At most one barrier is in flight per group. Every field belongs to
// term; a term change discards all of it.
type closedTimestampEmission struct {
	term uint64
	// covered is the highest commit index an earlier barrier of term already
	// proved. Emission is armed only while commit exceeds it or demand is set,
	// so an idle group issues nothing and its closed timestamp freezes.
	covered uint64
	// issuedWall paces barriers by EmitInterval.
	issuedWall int64
	// demand is set when a ReadStale read for this group had to fall back to
	// the leader. It arms exactly one barrier issued after the demand, so a
	// demand arriving while a barrier is in flight outlives that barrier; the
	// group then re-quiesces.
	demand bool
	// The in-flight barrier: its ReadIndex context, the candidate
	// min(t0, pending-write cap) captured before it was issued, and the
	// commit index at issue.
	inflight     bool
	context      [16]byte
	candidate    hlc.Timestamp
	issuedCommit uint64
}

// closedTimestampSlot is the receiver's single latest-wins update that cannot
// be applied yet: the local replica has not applied MinimumApplied, or has not
// yet learned Term or its leader. It is re-evaluated after every completed Host
// turn of the group (where parked follower reads settle) and discarded once the
// local term moves past it or the sender is not the known leader.
type closedTimestampSlot struct {
	from    uint64
	message raftmember.ClosedTimestampMessage
}

func (member ownerMember) closedTimestampWork() bool {
	return member.closedEmit.inflight || member.closedEmit.demand || member.closedSlot.message.Present()
}

// storeClosedTimestampMember publishes member and keeps closedTimestampWork
// equal to the number of members with an in-flight barrier, a demand, or a
// parked update. had is member.closedTimestampWork() before the mutation.
func (owner *Owner) storeClosedTimestampMember(group raftmember.GroupKey, had bool, member ownerMember) {
	if has := member.closedTimestampWork(); has != had {
		if has {
			owner.closedTimestampWork++
		} else {
			owner.closedTimestampWork--
		}
	}
	owner.storeOwnerMember(group, member)
}

// resetClosedTimestamp clears every closed-timestamp field of member as one
// unit and withdraws the group's tracker entry. The caller stores or deletes
// member afterwards.
func (owner *Owner) resetClosedTimestamp(group raftmember.GroupKey, member *ownerMember) {
	if member.closedTimestampWork() {
		owner.closedTimestampWork--
	}
	owner.removeClosedTimestamp(group)
	member.closedTimestamp = hlc.Timestamp{}
	member.closedApplied = 0
	member.pendingWriteTS = hlc.Timestamp{}
	member.pendingWriteTerm = 0
	member.closedEmit = closedTimestampEmission{}
	member.closedSlot = closedTimestampSlot{}
}

// BindClosedTimestampPropagation configures (or disables, when cfg.Clock == nil)
// leader-driven closed-timestamp emission on this Owner. It is safe to call
// before or after Run starts.
func (owner *Owner) BindClosedTimestampPropagation(cfg ClosedTimestampPropagationConfig) error {
	if owner == nil {
		return ErrInvalidOwner
	}
	prop, err := newClosedTimestampPropagator(cfg)
	if err != nil {
		return err
	}
	owner.closedTSPropagator.Store(prop)
	return nil
}

// maybeEmitClosedTimestamp issues one closed-timestamp quorum barrier for an
// armed leader group. It never blocks and allocates nothing in the owner;
// when the group is not armed it issues nothing at all.
//
// Soundness. The leader reads t0 = clock.Now() and the pending-write cap
// before issuing an ordinary ReadIndex barrier, and emits
// {Term, ClosedTS = min(t0, cap), MinimumApplied = I} only when that barrier
// succeeds at index I in Term:
//   - a quorum acknowledged this leader in Term after t0, so any other leader
//     was elected after t0 (its quorum intersects this one in a voter that
//     acknowledged Term first) and acknowledged nothing before t0;
//   - etcd raft answers a ReadIndex only once an entry of the current term is
//     committed, so every entry committed in an earlier term is at <= I;
//   - this leader's own writes admitted at or below the cap are committed at
//     <= I, and every later admission reads a clock value > t0.
//
// Hence every write acknowledged before ClosedTS is at an index <= I. No
// assumption about ticks, step-down timing or lease length is involved; a
// partitioned stale leader simply never completes the barrier. Clock offset
// only loosens the user-visible freshness bound to staleness plus the maximum
// offset; it cannot make a read miss a write acknowledged before ClosedTS.
//
// Arming keeps idle quiescence intact: a barrier is issued only when commit
// advanced past what an earlier barrier of this term proved, or a stale read
// demanded one. A valid read-authority token proves the same quorum
// acknowledgement and could replace this round; that is the obvious seam for
// a later optimisation and is deliberately not taken here.
func (owner *Owner) maybeEmitClosedTimestamp(group raftmember.GroupKey) {
	prop := owner.closedTSPropagator.Load()
	if prop == nil {
		return
	}
	member, found := owner.members[group]
	if !found || member.state != memberServing || member.generation == nil || !member.generation.active() {
		return
	}
	status, err := owner.host.Status(group)
	if err != nil {
		return
	}
	had := member.closedTimestampWork()
	if status.MemberID != member.identity.MemberID ||
		status.LeaderID != member.identity.MemberID ||
		status.RaftState != raft.StateLeader ||
		status.LeadTransferee != 0 ||
		status.Term == 0 ||
		status.Commit == 0 {
		changed := false
		if member.pendingWriteTerm != 0 && member.pendingWriteTerm != status.Term {
			member.pendingWriteTS = hlc.Timestamp{}
			member.pendingWriteTerm = 0
			changed = true
		}
		if member.closedEmit != (closedTimestampEmission{}) {
			// A lost or transferring leadership must not emit; an outcome of
			// the abandoned barrier no longer matches any context.
			member.closedEmit = closedTimestampEmission{}
			changed = true
		}
		if changed {
			owner.storeClosedTimestampMember(group, had, member)
		}
		return
	}
	emit := member.closedEmit
	if emit.term != status.Term {
		emit = closedTimestampEmission{term: status.Term}
		if member.pendingWriteTerm != status.Term {
			member.pendingWriteTS = hlc.Timestamp{}
			member.pendingWriteTerm = 0
		}
		member.closedEmit = emit
		owner.storeClosedTimestampMember(group, had, member)
		had = member.closedTimestampWork()
	}
	if emit.inflight || (status.Commit <= emit.covered && !emit.demand) {
		return
	}
	now := prop.clock.Now()
	if emit.issuedWall != 0 && now.WallTime-emit.issuedWall < int64(prop.emitInterval) {
		return
	}
	candidate := now
	hasPending := owner.registry != nil && owner.registry.GroupHasPendingProposals(group)
	if !hasPending {
		if !member.pendingWriteTS.IsEmpty() || member.pendingWriteTerm != 0 {
			member.pendingWriteTS = hlc.Timestamp{}
			member.pendingWriteTerm = 0
		}
	} else {
		// A proposal pending at t0 without a recorded admission time in this
		// term may carry any timestamp: fail closed until it drains.
		if member.pendingWriteTS.IsEmpty() || member.pendingWriteTerm != status.Term {
			return
		}
		capTS := member.pendingWriteTS.Prev()
		if capTS.IsEmpty() {
			return
		}
		if !candidate.LessEq(capTS) {
			candidate = capTS
		}
	}
	if prop.minPendingWriteTS != nil {
		if extTS := prop.minPendingWriteTS(group); !extTS.IsEmpty() {
			capTS := extTS.Prev()
			if capTS.IsEmpty() {
				return
			}
			if !candidate.LessEq(capTS) {
				candidate = capTS
			}
		}
	}
	if candidate.IsEmpty() || candidate.LessEq(member.closedTimestamp) {
		// Nothing newer is provable yet. Stay armed: a later turn may advance.
		return
	}
	if owner.readSequence == ^uint64(0) {
		return
	}
	owner.readSequence++
	// The context is handed to the Host through an interface, so it lives in
	// owner-held scratch rather than escaping a stack array per barrier.
	putReadContext(&owner.closedTimestampContext, member.identity.NodeIncarnation, owner.readSequence)
	if err := owner.host.ReadIndex(group, owner.closedTimestampContext[:]); err != nil {
		// ErrReadyPending, a pending-read bound or a racing step-down: issue
		// nothing and stay armed. No reply, no stop.
		return
	}
	emit.inflight, emit.context, emit.candidate = true, owner.closedTimestampContext, candidate
	emit.issuedCommit, emit.issuedWall, emit.demand = status.Commit, now.WallTime, false
	member.closedEmit = emit
	owner.storeClosedTimestampMember(group, had, member)
}

// finishClosedTimestampBarrier completes the group's in-flight barrier when
// one of outcomes carries its context. Only a successful outcome in the
// barrier's own term emits; any failure (leadership lost, stale read) emits
// nothing and leaves the last emission, which stays valid, untouched. The only
// returned error is the transport's exact closed sentinel.
func (owner *Owner) finishClosedTimestampBarrier(group raftmember.GroupKey, outcomes []raftmodel.ReadOutcome) error {
	member, found := owner.members[group]
	if !found || !member.closedEmit.inflight {
		return nil
	}
	for index := range outcomes {
		outcome := &outcomes[index]
		if len(outcome.Barrier.Context) != len(member.closedEmit.context) ||
			[16]byte(outcome.Barrier.Context) != member.closedEmit.context {
			continue
		}
		had := member.closedTimestampWork()
		emit := member.closedEmit
		emit.inflight = false
		emit.context = [16]byte{}
		if outcome.Err != nil || outcome.Barrier.Term != emit.term || outcome.Barrier.Index == 0 ||
			member.state != memberServing || !member.generation.active() {
			member.closedEmit = emit
			owner.storeClosedTimestampMember(group, had, member)
			return nil
		}
		// A nil outcome also certifies that the local reader publication
		// reached Barrier.Index, so the leader's own watermark is servable.
		message := raftmember.ClosedTimestampMessage{
			Term: emit.term, ClosedTS: emit.candidate, MinimumApplied: outcome.Barrier.Index,
		}
		emit.covered = max(emit.covered, emit.issuedCommit, outcome.Barrier.Index)
		member.closedEmit = emit
		owner.advanceLocalClosedTimestamp(group, &member, message.ClosedTS, message.MinimumApplied)
		owner.storeClosedTimestampMember(group, had, member)
		return owner.publishClosedTimestamp(group, member.identity.MemberID, message)
	}
	return nil
}

// advanceLocalClosedTimestamp monotonically raises member's watermark. The
// applied floor only ever grows, so a pair read later is conservative.
func (owner *Owner) advanceLocalClosedTimestamp(
	group raftmember.GroupKey, member *ownerMember, closedTS hlc.Timestamp, applied uint64,
) bool {
	if closedTS.LessEq(member.closedTimestamp) {
		return false
	}
	member.closedTimestamp = closedTS
	if applied > member.closedApplied {
		member.closedApplied = applied
	}
	if tracker := owner.closedTimestamps.Load(); tracker != nil {
		tracker.Advance(ClosedTimestampGroupID(group), closedTS)
	}
	return true
}

// publishClosedTimestamp offers message to every other current voter and
// learner of the group. The transport encodes synchronously and never blocks;
// a refused frame (backpressure, roster churn, retired peer, any other error)
// is dropped because the next emission or a stale-read demand supersedes it.
// Only the exact closed-transport sentinel is returned, so the owner keeps its
// existing shutdown handling. Nothing here stops the owner.
func (owner *Owner) publishClosedTimestamp(
	group raftmember.GroupKey, self uint64, message raftmember.ClosedTimestampMessage,
) error {
	if owner.outbound == nil {
		return nil
	}
	publication, err := owner.host.Publication(group)
	if err != nil || publication.ConfState == nil {
		return nil
	}
	for _, members := range [2][]uint64{publication.ConfState.Voters, publication.ConfState.Learners} {
		for _, to := range members {
			if to == self || to == 0 {
				continue
			}
			if err := owner.outbound.Send(raftmember.OutboundMessage{
				Group: group, From: self, To: to, ClosedTimestamp: message,
			}); err == rafttransport.ErrTransportClosed {
				return err
			}
		}
	}
	return nil
}

// noteStaleReadDemand arms one closed-timestamp barrier for a leader group
// whose frozen closed timestamp could not serve a ReadStale read, and tries to
// issue it immediately: a group served through a read authority may issue no
// ReadIndex and see no tick, so waiting for one could wait forever. A failed
// attempt stays armed and is retried after the next completed Host turn.
//
// The demanded barrier reads its candidate after the demand. An in-flight
// barrier read its candidate earlier, possibly below the demanding read's
// cut, so it does not answer the demand: the demand stays armed across it and
// issues one follow-up barrier once it completes. Demands arriving meanwhile
// coalesce into that one barrier.
func (owner *Owner) noteStaleReadDemand(group raftmember.GroupKey, term uint64) {
	if owner.closedTSPropagator.Load() == nil {
		return
	}
	member, found := owner.members[group]
	if !found || (member.closedEmit.term == term && member.closedEmit.demand) {
		// An armed, not yet issued barrier of this term already answers it.
		return
	}
	had := member.closedTimestampWork()
	if member.closedEmit.term != term {
		member.closedEmit = closedTimestampEmission{term: term}
	}
	member.closedEmit.demand = true
	owner.storeClosedTimestampMember(group, had, member)
	owner.maybeEmitClosedTimestamp(group)
}

// receiveClosedTimestamp handles one authenticated closed-timestamp frame.
// Every refusal is silent: the frame is dropped and the peer stream stays up,
// because closing it would wake every group through the disconnect path and
// defeat quiescence.
func (owner *Owner) receiveClosedTimestamp(group raftmember.GroupKey, from uint64, message raftmember.ClosedTimestampMessage) {
	member, found := owner.members[group]
	if !found || from == 0 || !message.Valid() {
		return
	}
	had := member.closedTimestampWork()
	slot := member.closedSlot
	if !slot.message.Present() || slot.message.Term < message.Term ||
		(slot.message.Term == message.Term && slot.message.ClosedTS.Less(message.ClosedTS)) {
		slot = closedTimestampSlot{from: from, message: message}
	}
	member.closedSlot = slot
	owner.settleClosedTimestampSlot(group, had, member)
}

// settleClosedTimestampSlot evaluates the parked update against the current
// local status and either applies it, keeps it, or discards it.
func (owner *Owner) settleClosedTimestampSlot(group raftmember.GroupKey, had bool, member ownerMember) {
	slot := member.closedSlot
	if !slot.message.Present() {
		if had != member.closedTimestampWork() {
			owner.storeClosedTimestampMember(group, had, member)
		}
		return
	}
	keep := false
	status, err := owner.host.Status(group)
	switch {
	case err != nil || member.state == memberRetiring || member.generation == nil ||
		!member.generation.active() || status.MemberID != member.identity.MemberID:
	case slot.message.Term < status.Term:
		// The local term moved past the update: its sender is no longer the
		// leader whose acknowledgement it reports.
	case slot.message.Term > status.Term || status.LeaderID == 0:
		keep = true
	case status.LeaderID != slot.from:
		// Only the leader this replica knows for Term may advance it.
	case status.Applied < slot.message.MinimumApplied:
		keep = true
	default:
		owner.applyClosedTimestampFromLeader(group, &member, slot.message.ClosedTS, slot.message.MinimumApplied)
	}
	if !keep {
		member.closedSlot = closedTimestampSlot{}
	}
	owner.storeClosedTimestampMember(group, had, member)
}

// applyClosedTimestampFromLeader advances the follower watermark and pulls the
// local clock up to it. A timestamp beyond the clock's maximum offset is
// refused, so a skewed leader cannot drag reads past this replica's own bound.
func (owner *Owner) applyClosedTimestampFromLeader(
	group raftmember.GroupKey, member *ownerMember, closedTS hlc.Timestamp, applied uint64,
) bool {
	if closedTS.LessEq(member.closedTimestamp) {
		return false
	}
	if prop := owner.closedTSPropagator.Load(); prop != nil && prop.clock != nil &&
		prop.clock.Peek().Less(closedTS) {
		if _, err := prop.clock.Update(closedTS); err != nil {
			return false
		}
	}
	return owner.advanceLocalClosedTimestamp(group, member, closedTS, applied)
}

// observeClosedTimestampTurn runs after every completed Host turn that either
// advanced commit/apply or touched a group with closed-timestamp work.
func (owner *Owner) observeClosedTimestampTurn(group raftmember.GroupKey, outcomes []raftmodel.ReadOutcome) error {
	if owner.closedTimestampWork != 0 {
		if len(outcomes) != 0 {
			if err := owner.finishClosedTimestampBarrier(group, outcomes); err != nil {
				return err
			}
		}
		if member, found := owner.members[group]; found && member.closedSlot.message.Present() {
			owner.settleClosedTimestampSlot(group, true, member)
		}
	}
	owner.maybeEmitClosedTimestamp(group)
	return nil
}

// maybeEmitActiveClosedTimestamps offers emission only to non-quiescent
// groups, so idle quiescent ranges incur zero wakeups or churn.
func (owner *Owner) maybeEmitActiveClosedTimestamps() {
	if owner.closedTSPropagator.Load() == nil {
		return
	}
	qHost, hasQuiescence := owner.host.(idleQuiescenceHost)
	for _, group := range owner.groups {
		if hasQuiescence {
			quiescent, err := qHost.IsIdleQuiescent(group)
			if err != nil || quiescent {
				continue
			}
		}
		owner.maybeEmitClosedTimestamp(group)
	}
}

// BindClosedTimestampTracker binds tracker to every execution lane owner.
// Lanes are fixed at construction and every later-installed group is placed
// on one of them, so a single binding covers groups added after startup.
func (owners *ExecutionOwners) BindClosedTimestampTracker(tracker *hlc.ClosedTimestampTracker) {
	if owners == nil {
		return
	}
	for _, owner := range owners.owners {
		owner.BindClosedTimestampTracker(tracker)
	}
}

// BindClosedTimestampPropagation configures closed-timestamp emission on
// every execution lane owner. Like the tracker binding it covers groups
// installed on a lane later, because emission state is per lane, not per
// group registration.
func (owners *ExecutionOwners) BindClosedTimestampPropagation(cfg ClosedTimestampPropagationConfig) error {
	if owners == nil {
		return ErrInvalidOwner
	}
	prop, err := newClosedTimestampPropagator(cfg)
	if err != nil {
		return err
	}
	for _, owner := range owners.owners {
		owner.closedTSPropagator.Store(prop)
	}
	return nil
}

// ClosedTimestampTracker returns the tracker bound to every lane, or nil when
// any lane has none or lanes disagree. A native server without its own tracker
// reads this one.
func (owners *ExecutionOwners) ClosedTimestampTracker() *hlc.ClosedTimestampTracker {
	if owners == nil || len(owners.owners) == 0 {
		return nil
	}
	tracker := owners.owners[0].ClosedTimestampTracker()
	for _, owner := range owners.owners[1:] {
		if owner.ClosedTimestampTracker() != tracker {
			return nil
		}
	}
	return tracker
}

// ClosedTimestampEmissionBound reports whether every lane emits closed
// timestamps. Without emission every ReadStale read falls back to its leader.
func (owners *ExecutionOwners) ClosedTimestampEmissionBound() bool {
	if owners == nil || len(owners.owners) == 0 {
		return false
	}
	for _, owner := range owners.owners {
		if owner.closedTSPropagator.Load() == nil {
			return false
		}
	}
	return true
}

// AdvanceClosedTimestamp forwards to the owning lane for group.
func (owners *ExecutionOwners) AdvanceClosedTimestamp(
	ctx context.Context,
	group raftmember.GroupKey,
	closedTS hlc.Timestamp,
	minimumApplied uint64,
) (bool, error) {
	route, err := owners.ownerRoute(group)
	if err != nil {
		return false, err
	}
	return route.owner.AdvanceClosedTimestamp(ctx, group, closedTS, minimumApplied)
}
