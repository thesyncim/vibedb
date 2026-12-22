package multiraft

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	// DefaultIdleQuiescenceTicks is the default number of consecutive idle
	// logical ticks before a fully caught-up group enters idle quiescence and
	// stops receiving periodic tick fanout.
	DefaultIdleQuiescenceTicks = 2 * raftmodel.ElectionTick
)

// NewBootIncarnation draws one nonzero random boot incarnation. A node draws
// it once per process and shares it with every Host it runs; it is never
// persisted, so a restarted process can never match a marker from before the
// restart.
func NewBootIncarnation() uint64 {
	var buf [8]byte
	for {
		if _, err := rand.Read(buf[:]); err != nil {
			panic("multiraft: boot incarnation: " + err.Error())
		}
		if value := binary.BigEndian.Uint64(buf[:]); value != 0 {
			return value
		}
	}
}

// BootIncarnation reports the boot incarnation bound into this Host's markers.
func (host *Host) BootIncarnation() uint64 {
	if host == nil {
		return 0
	}
	return host.incarnation
}

func resolveIdleQuiescenceTicks(configured int) int {
	if configured <= 0 {
		return DefaultIdleQuiescenceTicks
	}
	return configured
}

// HasActiveGroups reports whether at least one live group on this Host is not
// idle-quiescent. It is lock-free and safe to call concurrently with the Host
// owner (for example from ExecutionOwners.fanoutTicks).
func (host *Host) HasActiveGroups() bool {
	return host != nil && host.activeGroupCount.Load() > 0
}

// IdleQuiescentCount reports the number of groups currently in idle quiescence.
func (host *Host) IdleQuiescentCount() int {
	if host == nil {
		return 0
	}
	return host.quiescentGroups
}

// IsIdleQuiescent reports whether one group is currently in idle quiescence.
func (host *Host) IsIdleQuiescent(key raftmember.GroupKey) (bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return false, err
	}
	return group.idleQuiescent, nil
}

// WakeGroup immediately un-quiesces an idle group and schedules it for
// execution on the next RunOne turn.
func (host *Host) WakeGroup(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing || group.schemaQuiesced {
		return ErrGroupBusy
	}
	host.recordActivity(group)
	host.wake(group)
	return nil
}

// WakeIfQuiescent wakes key only when it is quiesced, and reports whether it
// did. On an awake group it does nothing and records no activity, so a stream
// of refused requests wakes a group at most once per quiescence entry: the
// first wake ends the entry. A woken follower probes its agreed leader first.
func (host *Host) WakeIfQuiescent(key raftmember.GroupKey) (bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return false, err
	}
	if !group.idleQuiescent || group.schemaQuiescing || group.schemaQuiesced {
		return false, nil
	}
	host.recordActivity(group)
	host.wake(group)
	return true, nil
}

// WakeAll immediately un-quiesces every live group on this Host and resets
// idle tick counters so followers cannot falsely quiesce while detecting a
// peer disconnect or leader crash.
func (host *Host) WakeAll() int {
	if host == nil || host.closed {
		return 0
	}
	woken := 0
	for _, group := range host.order {
		if group == nil || group.runtime == nil || group.failure != nil ||
			group.retiring || group.schemaQuiescing || group.schemaQuiesced {
			continue
		}
		wasQuiescent := group.idleQuiescent
		host.recordActivity(group)
		if wasQuiescent {
			host.wake(group)
			woken++
		}
	}
	return woken
}

// QuiescentMatch selects quiesced groups to wake. It receives the group, the
// leader member the group agreed to quiesce under (the local member on a
// quiesced leader) and the group's applied configuration, borrowed for the
// call only. An implementation resolving members to nodes must report true
// when a member is not mapped: a group is never left asleep because a
// mapping is missing.
type QuiescentMatch func(key raftmember.GroupKey, leader uint64, conf *pb.ConfState) bool

// WakeQuiescentGroups wakes every quiesced group for which match reports
// true and returns how many it woke. Awake groups are untouched; they are
// already ticking.
func (host *Host) WakeQuiescentGroups(match QuiescentMatch) int {
	if host == nil || host.closed || match == nil || host.quiescentGroups == 0 {
		return 0
	}
	woken := 0
	for _, group := range host.order {
		if group == nil || !group.idleQuiescent || group.runtime == nil || group.failure != nil ||
			group.retiring || group.schemaQuiescing || group.schemaQuiesced {
			continue
		}
		var conf *pb.ConfState
		if pub, err := group.runtime.Publication(); err == nil {
			conf = pub.ConfState
		}
		if !match(group.key, group.agreement.agreed.Leader, conf) {
			continue
		}
		// recordActivity probes the leader of a woken follower.
		host.recordActivity(group)
		host.wake(group)
		woken++
	}
	return woken
}

// probeLeader sends the leader a woken follower agreed with one plain
// empty-context MsgHeartbeatResp. A woken follower probes before it can
// campaign: if the leader is alive and still quiesced, the unmarked response
// wakes it and its heartbeats reach every follower before an election
// timeout, so a false liveness lapse cannot depose it. A leader that is
// really gone never answers, and the follower's election proceeds within the
// normal bound. etcd raft steps a heartbeat response idempotently (it marks
// the peer active and at most resends an append). The probe is best effort:
// a full outbox drops it, and the follower's pre-vote still wakes the leader.
func (host *Host) probeLeader(group *groupState, agreed raftmember.QuiescenceMarker) {
	if !agreed.Valid() || group.runtime == nil || !host.memberOfCurrentConfig(group) {
		return
	}
	term, from, to := agreed.Term, group.memberID, agreed.Leader
	_ = host.enqueueOutbound(group, raftmember.OutboundMessage{
		Group: group.key, From: from, To: to,
		Message: &pb.Message{Type: pb.MsgHeartbeatResp.Enum(), From: &from, To: &to, Term: &term},
	})
}

// memberOfCurrentConfig reports whether this member is a voter or learner in
// the group's applied configuration. A member that has been removed must not
// probe: the leader no longer tracks it.
func (host *Host) memberOfCurrentConfig(group *groupState) bool {
	pub, err := group.runtime.Publication()
	if err != nil || pub.ConfState == nil {
		return false
	}
	return slices.Contains(pub.ConfState.GetVoters(), group.memberID) ||
		slices.Contains(pub.ConfState.GetLearners(), group.memberID)
}

// RequestTickActive offers one logical tick to every active (non-quiescent)
// group on this Host in O(active) time and zero allocations. Idle-quiescent
// groups and groups whose bounded tick queue is full are skipped without error,
// matching Owner's nonblocking pulse-offer semantics.
func (host *Host) RequestTickActive() (ticked int, skipped int, err error) {
	if host == nil || host.closed {
		return 0, 0, ErrHostClosed
	}
	if len(host.activeOrder) == 0 {
		return 0, host.quiescentGroups, nil
	}
	for _, group := range host.activeOrder {
		if group == nil || group.runtime == nil || group.retiring ||
			group.schemaQuiescing || group.schemaQuiesced || group.idleQuiescent {
			skipped++
			continue
		}
		if group.failure != nil {
			return ticked, skipped, errors.Join(ErrGroupFaulted, group.failure)
		}
		if group.ticks >= host.limits.MaxPendingTicks {
			skipped++
			continue
		}
		if host.admitInput(group, 0) != nil {
			skipped++
			continue
		}
		group.ticks++
		host.chargeInput(group, 0)
		host.wake(group)
		ticked++
	}
	skipped += host.quiescentGroups
	return ticked, skipped, nil
}

func (host *Host) addToActive(group *groupState) {
	if host == nil || group == nil || group.activeIdx >= 0 {
		return
	}
	group.activeIdx = len(host.activeOrder)
	host.activeOrder = append(host.activeOrder, group)
	host.activeGroupCount.Store(int32(len(host.activeOrder)))
}

func (host *Host) removeFromActive(group *groupState) {
	if host == nil || group == nil || group.activeIdx < 0 {
		return
	}
	idx := group.activeIdx
	last := len(host.activeOrder) - 1
	if idx != last {
		swapped := host.activeOrder[last]
		host.activeOrder[idx] = swapped
		if swapped != nil {
			swapped.activeIdx = idx
		}
	}
	host.activeOrder[last] = nil
	host.activeOrder = host.activeOrder[:last]
	group.activeIdx = -1
	host.activeGroupCount.Store(int32(len(host.activeOrder)))
}

func (host *Host) recordActivity(group *groupState) {
	if host == nil || group == nil {
		return
	}
	group.idleTicks = 0
	var agreed raftmember.QuiescenceMarker
	if group.agreement != nil {
		agreed = group.agreement.agreed
	}
	clearQuiescenceAgreement(group)
	if group.idleQuiescent {
		// A woken follower probes its agreed leader before it can grant a
		// vote or campaign, whatever woke it: a node event, a pre-vote or
		// vote, any other inbound message or local input. A live quiesced
		// leader wakes on the probe and heartbeats the follower inside its
		// lease, so one lost probe or one flaky link cannot depose it.
		if agreed.Leader != group.memberID {
			host.probeLeader(group, agreed)
		}
		group.idleQuiescent = false
		if host.quiescentGroups > 0 {
			host.quiescentGroups--
		}
		if group.runtime != nil && group.failure == nil && !group.retiring && !group.schemaQuiesced {
			host.addToActive(group)
		}
	}
}

func clearQuiescenceAgreement(group *groupState) {
	if group.agreement == nil {
		return
	}
	group.agreement.offer = raftmember.QuiescenceMarker{}
	group.agreement.acked = group.agreement.acked[:0]
	group.agreement.agreed = raftmember.QuiescenceMarker{}
	group.agreement.offered = raftmember.QuiescenceMarker{}
}

// quiescenceKeepalive classifies one inbound message before it is queued. It
// returns true for traffic that keeps an agreement as it is and must not count
// as group activity:
//
//   - on a quiesced group, only a heartbeat or response carrying exactly the
//     agreed marker (a leader that has not yet seen every echo keeps offering
//     it, and an echo can trail the leader's entry);
//   - on a leader offering a marker, a response echoing exactly that offer,
//     which is also recorded as that voter's acknowledgement;
//   - on an awake group, a same-term heartbeat from the known leader or a
//     same-term heartbeat response, as before agreement existed.
//
// Everything else wakes a quiesced group: a plain heartbeat (the leader
// withdrew its offer), a ReadIndex heartbeat, a marker that differs in any
// field, including the leader's boot incarnation, and every other message.
func (host *Host) quiescenceKeepalive(
	group *groupState,
	message *pb.Message,
	marker raftmember.QuiescenceMarker,
) bool {
	if group == nil || !raftmember.CarriesQuiescence(message) {
		return false
	}
	if group.idleQuiescent {
		return marker.Present() && marker == group.agreement.agreed && message.GetTerm() == marker.Term
	}
	if message.GetType() == pb.MsgHeartbeatResp && !marker.Present() {
		// A voter that answers without the echo no longer holds the offer.
		// The offer is withdrawn, so the next one takes a new epoch and a
		// duplicate of the voter's earlier echo cannot count again.
		if slices.Contains(group.agreement.acked, message.GetFrom()) {
			group.agreement.offer = raftmember.QuiescenceMarker{}
			group.agreement.acked = group.agreement.acked[:0]
		}
	}
	if message.GetType() == pb.MsgHeartbeatResp && marker.Present() {
		offer, digest := group.agreement.offer, marker.Digest
		marker.Digest = raftmodel.ReplicaDigest{}
		if !offer.Present() || marker != offer || message.GetTerm() != offer.Term {
			return false
		}
		if runtime, ok := group.runtime.(digestRuntime); ok {
			runtime.ObserveIdleDigest(message.GetFrom(), offer.Term, offer.Commit, digest)
		}
		if !slices.Contains(group.agreement.acked, message.GetFrom()) {
			group.agreement.acked = append(group.agreement.acked, message.GetFrom())
		}
		return true
	}
	if group.idleLastTerm == 0 || message.GetTerm() != group.idleLastTerm {
		return false
	}
	switch message.GetType() {
	case pb.MsgHeartbeat:
		return group.idleLastLeader != 0 &&
			message.GetFrom() == group.idleLastLeader &&
			message.GetCommit() <= group.idleLastCommit
	default:
		return true
	}
}

// digestRuntime compares replicas of an idle group; see raftmodel.
type digestRuntime interface {
	DigestAt(index uint64) (raftmodel.ReplicaDigest, bool)
	ObserveIdleDigest(member, term, index uint64, digest raftmodel.ReplicaDigest)
	ObserveDivergence(changed func(*raftmodel.ReplicaDivergence))
	DigestStatus() raftmodel.ReplicaDigestStatus
}

var _ digestRuntime = (*raftmember.Runtime)(nil)

// outboundQuiescence returns the marker the Host stamps beside one outbound
// message, or the zero marker. Only agreement-phase heartbeats carry one: the
// leader's current offer on its empty-context heartbeats, and the agreed
// marker on a quiesced follower's response to that leader.
func (host *Host) outboundQuiescence(group *groupState, message *pb.Message) raftmember.QuiescenceMarker {
	if group == nil || !raftmember.CarriesQuiescence(message) {
		return raftmember.QuiescenceMarker{}
	}
	switch message.GetType() {
	case pb.MsgHeartbeat:
		offer := group.agreement.offer
		if offer.Present() && message.GetTerm() == offer.Term && message.GetFrom() == offer.Leader {
			return offer
		}
	case pb.MsgHeartbeatResp:
		agreed := group.agreement.agreed
		if group.idleQuiescent && agreed.Present() && message.GetTerm() == agreed.Term &&
			message.GetTo() == agreed.Leader {
			if runtime, ok := group.runtime.(digestRuntime); ok {
				agreed.Digest, _ = runtime.DigestAt(agreed.Commit)
			}
			return agreed
		}
	}
	return raftmember.QuiescenceMarker{}
}

// quiescenceBlocked reports host-side work or Runtime state that forbids any
// agreement, on either side.
func (host *Host) quiescenceBlocked(group *groupState) bool {
	if host == nil || group == nil ||
		group.runtime == nil || group.failure != nil || group.retiring ||
		group.schemaQuiescing || group.schemaQuiesced || group.schemaTransitionFenced {
		return true
	}
	if group.items != 0 || group.messages.len() != 0 || group.proposals.len() != 0 ||
		group.ticks != 0 || group.campaigns != 0 || group.lateJoinUsed ||
		group.trackedLeaderTerm != 0 || group.idleReadIndexPending != 0 {
		return true
	}
	if group.runtime.HasPendingResultSettlement() {
		return true
	}
	if transferRuntime, ok := group.runtime.(interface{ LeaderTransferPending() bool }); ok &&
		transferRuntime.LeaderTransferPending() {
		return true
	}
	if authPending, ok := group.runtime.(authorityOutboundPendingRuntime); ok &&
		authPending.AuthorityOutboundPending() {
		return true
	}
	if gated, ok := group.runtime.(applyGatedRuntime); ok && gated.ApplyGated() {
		return true
	}
	if windowRuntime, ok := group.runtime.(proposalWindowRuntime); ok {
		if open, _, _ := windowRuntime.NormalProposalWindow(); open {
			return true
		}
	}
	return false
}

// stablePublication reports whether the applied publication equals commit
// and its configuration is a single stable voter set.
func stablePublication(runtime memberRuntime, commit uint64) (*pb.ConfState, bool) {
	pub, err := runtime.Publication()
	if err != nil || pub.ConfState == nil || pub.Applied != commit {
		return nil, false
	}
	if len(pub.ConfState.VotersOutgoing) != 0 || len(pub.ConfState.LearnersNext) != 0 ||
		pub.ConfState.GetAutoLeave() {
		return nil, false
	}
	return pub.ConfState, true
}

// agreeQuiescence runs on a follower right after it stepped a heartbeat that
// carried marker. The follower agrees, stops ticking and echoes the marker
// only when every field matches its own state exactly and nothing else is
// pending. Otherwise it stays awake; its plain response tells the leader the
// offer was not accepted, and the leader keeps heartbeating.
func (host *Host) agreeQuiescence(group *groupState, marker raftmember.QuiescenceMarker, from uint64) {
	if group.idleQuiescent || !marker.Valid() || from != marker.Leader ||
		host.quiescenceBlocked(group) {
		return
	}
	status, err := group.runtime.Status()
	if err != nil || status.RaftState != raft.StateFollower || status.MemberID == marker.Leader ||
		status.Term != marker.Term || status.LeaderID != marker.Leader ||
		status.LeadTransferee != 0 || status.Commit != marker.Commit ||
		status.Applied != marker.Commit {
		return
	}
	if _, ok := stablePublication(group.runtime, marker.Commit); !ok {
		return
	}
	group.agreement.offer = raftmember.QuiescenceMarker{}
	group.agreement.acked = group.agreement.acked[:0]
	host.enterQuiescence(group, marker)
}

func (host *Host) enterQuiescence(group *groupState, marker raftmember.QuiescenceMarker) {
	group.agreement.agreed = marker
	group.idleQuiescent = true
	host.quiescentGroups++
	host.quiesceEntries.Add(1)
	host.removeFromActive(group)
}

// QuiescenceEntries reports how many times any group on this Host entered
// quiescence. It is safe to call concurrently with the Host owner.
func (host *Host) QuiescenceEntries() uint64 {
	if host == nil {
		return 0
	}
	return host.quiesceEntries.Load()
}

func (host *Host) noteIdleTick(group *groupState) {
	if host == nil || group == nil {
		return
	}
	group.idleTicks++
	if group.idleTicks == 1 && group.runtime != nil {
		if status, err := group.runtime.Status(); err == nil {
			if group.idleReadIndexPending != 0 &&
				(status.Term != group.idleReadIndexTerm || status.LeaderID != group.idleReadIndexLeader) {
				group.idleReadIndexPending = 0
				group.idleReadIndexTerm = 0
				group.idleReadIndexLeader = 0
			}
			group.idleLastTerm = status.Term
			group.idleLastLeader = status.LeaderID
			group.idleLastCommit = status.Commit
			group.idleLastApplied = status.Applied
		}
	}
}

// maybeEnterIdleQuiescence runs when a group has no runnable input. Only a
// leader starts an agreement: once it has been idle for the threshold with
// every peer caught up, it offers the exact marker (term, commit, itself, its
// boot incarnation, a new offer epoch) beside its heartbeats and keeps
// ticking. It stops ticking
// only after every other voter has echoed that same marker; any change of the
// tuple or any activity withdraws the offer and discards the echoes. A
// follower never quiesces on its own; it agrees in agreeQuiescence.
func (host *Host) maybeEnterIdleQuiescence(group *groupState) {
	if host == nil || group == nil || group.idleQuiescent {
		return
	}
	if group.idleTicks < host.quiescenceTicks {
		return
	}
	if group.idleReadIndexPending != 0 && group.runtime != nil {
		if status, err := group.runtime.Status(); err == nil &&
			(status.Term != group.idleReadIndexTerm || status.LeaderID != group.idleReadIndexLeader) {
			group.idleReadIndexPending = 0
			group.idleReadIndexTerm = 0
			group.idleReadIndexLeader = 0
		}
	}
	if host.quiescenceBlocked(group) {
		return
	}
	status, err := group.runtime.Status()
	if err != nil {
		return
	}
	if status.Term == 0 || status.LeaderID == 0 || status.LeadTransferee != 0 ||
		status.Commit == 0 || status.Applied != status.Commit ||
		status.Term != group.idleLastTerm || status.LeaderID != group.idleLastLeader ||
		status.Commit != group.idleLastCommit || status.Applied != group.idleLastApplied {
		group.idleTicks = 0
		group.agreement.offer = raftmember.QuiescenceMarker{}
		group.agreement.acked = group.agreement.acked[:0]
		group.idleLastTerm = status.Term
		group.idleLastLeader = status.LeaderID
		group.idleLastCommit = status.Commit
		group.idleLastApplied = status.Applied
		return
	}
	if status.RaftState != raft.StateLeader || status.LeaderID != status.MemberID {
		return
	}
	confState, ok := stablePublication(group.runtime, status.Commit)
	if !ok {
		return
	}
	for _, peerID := range confState.Voters {
		if !leaderPeerQuiescent(group.runtime, status.MemberID, peerID, status.Commit) {
			return
		}
	}
	for _, peerID := range confState.Learners {
		if !leaderPeerQuiescent(group.runtime, status.MemberID, peerID, status.Commit) {
			return
		}
	}
	offer := raftmember.QuiescenceMarker{
		Term: status.Term, Commit: status.Commit, Leader: status.MemberID,
		Incarnation: host.incarnation, Epoch: group.agreement.offer.Epoch,
	}
	if group.agreement.offer != offer || !offer.Valid() {
		// A new offer, including one repeating an earlier tuple after a wake,
		// takes a new epoch, so an echo from an earlier round never counts.
		host.offerEpoch++
		offer.Epoch = host.offerEpoch
		group.agreement.offer = offer
		group.agreement.acked = group.agreement.acked[:0]
	}
	for _, voter := range confState.Voters {
		if voter != status.MemberID && !slices.Contains(group.agreement.acked, voter) {
			return
		}
	}
	group.agreement.offer = raftmember.QuiescenceMarker{}
	group.agreement.acked = group.agreement.acked[:0]
	// A read-authority round is left as it is. A quiesced leader serves lease
	// reads while that round is valid; renewal is read-driven and its request
	// wakes the group (EnsureReadAuthorityRound), so a lease is never extended
	// while the group is asleep.
	host.enterQuiescence(group, offer)
}

func leaderPeerQuiescent(runtime memberRuntime, selfID, peerID, commit uint64) bool {
	prog, found, err := runtime.Progress(peerID)
	if err != nil || !found {
		return false
	}
	if prog.Match != commit || prog.PendingSnapshot != 0 || prog.InflightCount != 0 {
		return false
	}
	if peerID != selfID && !prog.RecentActive {
		return false
	}
	return true
}
