package raftmember

import (
	"errors"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// LeaderTransferAbortTicks bounds how long an admitted transfer may hold
// this leader's proposals. RawNode drops every proposal while a transfer is
// pending and gives up on its own only after a full election timeout. A
// transfer to a proven target completes within one MsgTimeoutNow delivery, one
// vote round trip and the transferee's durable term write, which is well under
// one heartbeat interval on a healthy group. Five heartbeat intervals (half the
// election timeout) tolerate a transferee that misses several heartbeats to a
// pause; after that the Runtime aborts the transfer and resumes proposing.
const LeaderTransferAbortTicks = raftmodel.ElectionTick / 2

var (
	// ErrLeaderTransferTargetUnproven refuses a transfer admission until this
	// leader can prove that the target and a quorum hold no read-authority
	// promise that would make them drop the target's election.
	ErrLeaderTransferTargetUnproven = errors.New("raftmember: leader transfer target is not yet proven electable")
	// ErrLeaderTransferNotEffective is the outcome of an admitted transfer
	// that this leader aborted at LeaderTransferAbortTicks, or that RawNode
	// abandoned, with this member still leading the same term.
	ErrLeaderTransferNotEffective = errors.New("raftmember: leader transfer did not take effect")
)

// LeaderTransferResult is the settled outcome of one admitted transfer.
type LeaderTransferResult uint8

const (
	// LeaderTransferCompleted: this member left the leadership of the guard's
	// term (a higher term or another leader was observed).
	LeaderTransferCompleted LeaderTransferResult = iota + 1
	// LeaderTransferNotEffective: this member still leads the guard's term
	// and has resumed proposing.
	LeaderTransferNotEffective
)

func (result LeaderTransferResult) String() string {
	switch result {
	case LeaderTransferCompleted:
		return "completed"
	case LeaderTransferNotEffective:
		return "not_effective"
	default:
		return "unsettled"
	}
}

// LeaderTransferOutcome is the last settled admitted transfer. Ticks counts
// the leader ticks it stayed pending in RawNode.
type LeaderTransferOutcome struct {
	Result LeaderTransferResult
	Ticks  uint32
	guard  LeaderTransferGuard
}

// Member is the leader the guard was prepared on.
func (guard LeaderTransferGuard) Member() uint64 { return guard.memberID }

// Term is the leadership term the guard was prepared in.
func (guard LeaderTransferGuard) Term() uint64 { return guard.term }

// Target is the voter the guard hands leadership to.
func (guard LeaderTransferGuard) Target() uint64 { return guard.target }

// LeaderTransferStats are cumulative per-Runtime transfer counters.
type LeaderTransferStats struct {
	Admitted     uint64
	Completed    uint64
	NotEffective uint64
	// Unproven counts readiness checks refused because the target or a
	// quorum was not yet proven electable.
	Unproven uint64
}

// LeaderTransferOutcomeFor returns the settled outcome of the admitted
// transfer that guard names. settled is false while RawNode still holds it.
// A guard that is neither that pending transfer nor the last settled one
// (never admitted, or from another Runtime instance) is ErrLeaderTransferGuard.
func (runtime *Runtime) LeaderTransferOutcomeFor(guard LeaderTransferGuard) (LeaderTransferOutcome, bool, error) {
	if err := runtime.checkLeaderTransferUsable(); err != nil {
		return LeaderTransferOutcome{}, false, err
	}
	runtime.refreshLeaderTransfer()
	if outcome := runtime.leaderTransferOutcome; outcome.Result != 0 && outcome.guard == guard {
		return outcome, true, nil
	}
	if state := runtime.leaderTransfer; state != nil && state.phase == leaderTransferRaftPending &&
		runtime.matchesLeaderTransfer(state, guard) {
		return LeaderTransferOutcome{}, false, nil
	}
	return LeaderTransferOutcome{}, false, ErrLeaderTransferGuard
}

// LeaderTransferStats returns the cumulative transfer counters.
func (runtime *Runtime) LeaderTransferStats() LeaderTransferStats {
	if runtime == nil {
		return LeaderTransferStats{}
	}
	return runtime.leaderTransferStats
}

// LeaderTransferHoldsProposals reports an admitted transfer that RawNode has
// not settled. RawNode drops proposals in that state; the caller keeps them
// queued instead, and they enter Raft once the transfer is aborted within
// LeaderTransferAbortTicks. After the transfer completed it keeps holding them
// until this member learns the new leader, so they are answered as not-leader
// with that leader named rather than with no leader known; the same tick bound
// applies.
func (runtime *Runtime) LeaderTransferHoldsProposals() bool {
	if runtime == nil || runtime.node == nil || runtime.state.isStoppingOrClosed() {
		return false
	}
	runtime.refreshLeaderTransfer()
	if runtime.leaderTransfer != nil && runtime.leaderTransfer.phase == leaderTransferRaftPending {
		return true
	}
	handoff := &runtime.leaderTransferHandoff
	if !handoff.active {
		return false
	}
	status := runtime.node.Status()
	if status.Lead != raft.None || status.GetTerm() > handoff.term+1 ||
		handoff.ticks >= LeaderTransferAbortTicks {
		handoff.active = false
		return false
	}
	return true
}

// leaderTransferHandoff follows a completed transfer from its old leader until
// that member learns who leads the transferee's term.
type leaderTransferHandoff struct {
	// term is the transfer's term; the transferee campaigns at term+1.
	term   uint64
	ticks  uint32
	active bool
}

func (runtime *Runtime) settleLeaderTransfer(state *leaderTransferState, result LeaderTransferResult) {
	runtime.leaderTransferOutcome = LeaderTransferOutcome{Result: result, Ticks: state.pendingTicks, guard: state.guard}
	switch result {
	case LeaderTransferCompleted:
		runtime.leaderTransferStats.Completed++
		runtime.leaderTransferHandoff = leaderTransferHandoff{term: state.guard.term, active: true}
	case LeaderTransferNotEffective:
		runtime.leaderTransferStats.NotEffective++
		// A MsgTimeoutNow still in flight starts the target's election when
		// it arrives. Grant no fresh read-authority promise for one election
		// timeout: a promise would refuse that election's votes, and the
		// stranded candidate's higher term would then depose this leader
		// with no successor until the promise lapsed.
		runtime.transferRoundHoldoffTicks = raftmodel.ElectionTick
	}
	runtime.leaderTransfer = nil
}

// tickLeaderTransfer bounds an admitted transfer: at LeaderTransferAbortTicks
// leader ticks it aborts the RawNode handoff, so this leader proposes again.
// It also counts the handoff hold and the post-abort round holdoff.
func (runtime *Runtime) tickLeaderTransfer() error {
	if runtime.leaderTransferHandoff.active {
		runtime.leaderTransferHandoff.ticks++
	}
	if runtime.transferRoundHoldoffTicks != 0 {
		runtime.transferRoundHoldoffTicks--
	}
	runtime.refreshLeaderTransfer()
	state := runtime.leaderTransfer
	if state == nil || state.phase != leaderTransferRaftPending {
		return nil
	}
	state.pendingTicks++
	if state.pendingTicks < LeaderTransferAbortTicks {
		return nil
	}
	aborted, err := runtime.node.AbortLeaderTransfer()
	if errors.Is(err, raftmodel.ErrReadyPending) {
		// This turn's input window is full; the next tick aborts. Failing
		// the tick here would make the Host retry a tick RawNode already took.
		return nil
	}
	if err != nil {
		return err
	}
	if aborted {
		runtime.settleLeaderTransfer(state, LeaderTransferNotEffective)
	}
	return nil
}

// transferEvidenceVoters bounds the per-voter evidence a leader keeps; a
// group has at most three voters plus one joining target, and a joint
// configuration adds the outgoing set.
const transferEvidenceVoters = 8

// transferVoterEvidence is what this leader knows, in its own authority clock,
// about the latest moment voter member could have granted it a promise in the
// evidence term.
type transferVoterEvidence struct {
	member uint64
	// heardAt is when this leader first heard from member in the term. Any
	// promise member made to an earlier holder was granted before member
	// learned this term, so before it sent that message.
	heardAt time.Duration
	heard   bool
	// requestNonce/requestAt name the latest read-authority request drained
	// to member in this term; grantAt is when its grant (or a newer one)
	// arrived, or zero while it is unanswered.
	requestNonce uint64
	requestAt    time.Duration
	grantAt      time.Duration
	granted      bool
}

type transferEvidence struct {
	term   uint64
	voters [transferEvidenceVoters]transferVoterEvidence
	count  int
}

// voter returns member's evidence for term, starting a new term's evidence
// when term moved. create adds member; when every slot is in use, a slot of a
// member that conf no longer names (a removed source, a learner that left) is
// reused, so a leader that runs many moves in one term keeps proving targets.
func (evidence *transferEvidence) voter(
	member, term uint64, create bool, conf *pb.ConfState,
) *transferVoterEvidence {
	if evidence.term != term {
		*evidence = transferEvidence{term: term}
	}
	for index := 0; index < evidence.count; index++ {
		if evidence.voters[index].member == member {
			return &evidence.voters[index]
		}
	}
	if !create {
		return nil
	}
	if evidence.count < len(evidence.voters) {
		evidence.voters[evidence.count] = transferVoterEvidence{member: member}
		evidence.count++
		return &evidence.voters[evidence.count-1]
	}
	for index := range evidence.voters {
		if !confNamesMember(conf, evidence.voters[index].member) {
			evidence.voters[index] = transferVoterEvidence{member: member}
			return &evidence.voters[index]
		}
	}
	return nil
}

func confNamesMember(conf *pb.ConfState, member uint64) bool {
	if conf == nil {
		return true
	}
	return slices.Contains(conf.GetVoters(), member) || slices.Contains(conf.GetVotersOutgoing(), member) ||
		slices.Contains(conf.GetLearners(), member) || slices.Contains(conf.GetLearnersNext(), member)
}

func (runtime *Runtime) transferVoter(member, term uint64, create bool) *transferVoterEvidence {
	return runtime.transferEvidence.voter(member, term, create, runtime.node.Published().ConfState)
}

func (runtime *Runtime) transferEvidenceClock() (time.Duration, bool) {
	state := runtime.authority
	if state == nil || state.promise == nil || state.clock == nil {
		return 0, false
	}
	now, err := state.clock.Now()
	return now, err == nil
}

// observeTransferPeer records the first message from a peer in the current
// term. A zero from records nothing.
func (runtime *Runtime) observeTransferPeer(from, messageTerm uint64) {
	if runtime.authority == nil || from == 0 || from == runtime.identity.MemberID {
		return
	}
	if evidence := &runtime.transferEvidence; evidence.term == messageTerm {
		if voter := evidence.voter(from, messageTerm, false, nil); voter != nil && voter.heard {
			return
		}
	}
	term := runtime.node.Status().GetTerm()
	if messageTerm != term {
		return
	}
	voter := runtime.transferVoter(from, term, true)
	if voter == nil || voter.heard {
		return
	}
	if now, ok := runtime.transferEvidenceClock(); ok {
		voter.heardAt, voter.heard = now, true
	}
}

// observeTransferAuthorityRequest records a request leaving this leader.
func (runtime *Runtime) observeTransferAuthorityRequest(outbound OutboundMessage) {
	message := outbound.Authority
	if message == nil || message.Kind != raftauthority.MessageRequest ||
		message.Request.Holder != runtime.identity.MemberID ||
		message.Request.Term != runtime.node.Status().GetTerm() {
		return
	}
	voter := runtime.transferVoter(outbound.To, message.Request.Term, true)
	now, ok := runtime.transferEvidenceClock()
	if voter == nil || !ok || message.Request.Nonce < voter.requestNonce {
		return
	}
	voter.requestNonce, voter.requestAt = message.Request.Nonce, now
	voter.grantAt, voter.granted = 0, false
}

// observeTransferAuthorityGrant records a grant for this holder, whether or
// not a current round still accepts it: the voter's promise exists either way.
func (runtime *Runtime) observeTransferAuthorityGrant(source uint64, message *raftauthority.Message) {
	if message == nil || message.Kind != raftauthority.MessageGrant ||
		message.Request.Holder != runtime.identity.MemberID || message.Grant.Voter != source ||
		message.Request.Term != runtime.node.Status().GetTerm() {
		return
	}
	voter := runtime.transferVoter(source, message.Request.Term, true)
	now, ok := runtime.transferEvidenceClock()
	if voter == nil || !ok || message.Request.Nonce < voter.requestNonce {
		return
	}
	voter.grantAt, voter.granted = now, true
}

// transferVoterElectable reports whether member provably holds no live
// promise at now: no promise to an earlier holder (heard in this term) and
// none to this leader (its latest request answered). quarantine is the
// longest local promise expressed in this leader's clock. A request whose
// grant never arrived is covered only while it was delivered within one
// quarantine of being sent; past that, the bounded abort is the backstop.
func (evidence *transferEvidence) electable(member uint64, now, quarantine time.Duration) bool {
	at, ok := evidence.electableAt(member, quarantine)
	return ok && now >= at
}

// electableAt is the instant, on this leader's clock, from which member is
// proven to hold no promise while no new request reaches it. ok is false for
// a member not yet heard in the evidence term.
func (evidence *transferEvidence) electableAt(member uint64, quarantine time.Duration) (time.Duration, bool) {
	for index := 0; index < evidence.count; index++ {
		voter := &evidence.voters[index]
		if voter.member != member {
			continue
		}
		if !voter.heard {
			return 0, false
		}
		latest := voter.heardAt
		switch {
		case voter.requestNonce == 0:
		case voter.granted:
			latest = max(latest, voter.grantAt)
		default:
			latest = max(latest, voter.requestAt+quarantine)
		}
		return latest + quarantine, true
	}
	return 0, false
}

// holdRoundsForCanceledTransfer runs when a prepared transfer is canceled
// before admission after read authority held it back, typically because its
// caller's deadline passed first. A new read-authority round would collect
// fresh grants and restart that wait for the caller's retry. No round starts
// until one quarantine after every voter of the configuration is proven, so a
// retry that arrives within a quarantine of that instant finds them proven;
// the hold never exceeds two quarantines from the cancel.
func (runtime *Runtime) holdRoundsForCanceledTransfer() {
	state := runtime.authority
	if state == nil || state.promise == nil || state.clock == nil {
		return
	}
	quarantine, err := state.policy.QuarantineDuration()
	if err != nil {
		return
	}
	now, err := state.clock.Now()
	if err != nil {
		return
	}
	term := runtime.node.Status().GetTerm()
	if runtime.transferEvidence.term != term {
		return
	}
	until := now
	conf := runtime.node.Published().ConfState
	for _, voters := range [...][]uint64{conf.GetVoters(), conf.GetVotersOutgoing()} {
		for _, voter := range voters {
			if voter == runtime.identity.MemberID {
				continue
			}
			if at, ok := runtime.transferEvidence.electableAt(voter, quarantine); ok {
				until = max(until, at)
			}
		}
	}
	runtime.transferRoundHoldoff = min(until+quarantine, now+2*quarantine)
	runtime.transferRoundHoldoffTerm = term
}

// transferRoundsHeld reports a round holdoff after an aborted or a canceled
// transfer; the round starters refuse with ErrAuthorityTransferPending, as
// during a transfer, and reads take ReadIndex.
func (runtime *Runtime) transferRoundsHeld() bool {
	if runtime.transferRoundHoldoffTicks != 0 {
		return true
	}
	if runtime.transferRoundHoldoff == 0 {
		return false
	}
	if runtime.transferRoundHoldoffTerm != runtime.node.Status().GetTerm() {
		runtime.transferRoundHoldoff = 0
		return false
	}
	now, err := runtime.authority.clock.Now()
	if err != nil || now >= runtime.transferRoundHoldoff {
		// A clock fault is reported by the round starter's own clock read.
		runtime.transferRoundHoldoff = 0
		return false
	}
	return true
}

// proveLeaderTransferTarget checks, where the transfer is executed, that the
// target can take over now: it is replicating, recently active, has every
// committed entry (RawNode sends it the uncommitted tail and MsgTimeoutNow in
// one round trip), and neither it nor enough voters to elect it hold a
// read-authority promise that would drop its MsgTimeoutNow or its vote
// requests. This leader's own promise is checked separately by the election
// gate.
func (runtime *Runtime) proveLeaderTransferTarget(target uint64) error {
	progress, found := runtime.node.Progress(target)
	if !found || progress.Learner || !progress.RecentActive || progress.PendingSnapshot != 0 ||
		progress.State != tracker.StateReplicate.String() ||
		progress.Match < runtime.node.Status().GetCommit() {
		runtime.leaderTransferStats.Unproven++
		return ErrLeaderTransferTargetUnproven
	}
	state := runtime.authority
	if state == nil || state.promise == nil {
		return nil
	}
	quarantine, err := state.policy.QuarantineDuration()
	if errors.Is(err, raftauthority.ErrPolicyDisabled) {
		return nil
	}
	if err != nil {
		return err
	}
	now, err := state.clock.Now()
	if err != nil {
		return err
	}
	term := runtime.node.Status().GetTerm()
	if runtime.transferEvidence.term != term ||
		!runtime.transferEvidence.electable(target, now, quarantine) {
		runtime.leaderTransferStats.Unproven++
		return ErrLeaderTransferTargetUnproven
	}
	conf := runtime.node.Published().ConfState
	if !runtime.transferQuorumElectable(conf.GetVoters(), target, now, quarantine) ||
		!runtime.transferQuorumElectable(conf.GetVotersOutgoing(), target, now, quarantine) {
		runtime.leaderTransferStats.Unproven++
		return ErrLeaderTransferTargetUnproven
	}
	return nil
}

// transferQuorumElectable counts this leader (its own promise is gated by the
// caller), the target, and every provably electable voter of one majority
// configuration. An empty configuration (no outgoing half) is satisfied.
func (runtime *Runtime) transferQuorumElectable(voters []uint64, target uint64, now, quarantine time.Duration) bool {
	if len(voters) == 0 {
		return true
	}
	votes := 0
	for _, voter := range voters {
		if voter == runtime.identity.MemberID || voter == target ||
			runtime.transferEvidence.electable(voter, now, quarantine) {
			votes++
		}
	}
	return votes > len(voters)/2
}

// refreshLeaderTransferOutcome settles an admitted transfer from RawNode's
// status: a term or role change completes it; a same-term leader with no
// transferee means RawNode abandoned it.
func (runtime *Runtime) refreshLeaderTransferOutcome(state *leaderTransferState, status raft.BasicStatus) bool {
	if state.phase != leaderTransferRaftPending {
		return false
	}
	if status.GetTerm() != state.guard.term || status.ID != state.guard.memberID ||
		status.Lead != state.guard.memberID || status.RaftState != raft.StateLeader {
		runtime.settleLeaderTransfer(state, LeaderTransferCompleted)
		return true
	}
	if status.LeadTransferee == raft.None {
		runtime.settleLeaderTransfer(state, LeaderTransferNotEffective)
		return true
	}
	return false
}
