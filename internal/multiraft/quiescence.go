package multiraft

import (
	"errors"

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

	// IdleQuiescenceDisabled disables idle-group quiescence when configured via
	// Limits.IdleQuiescenceTicks or SetIdleQuiescenceTicks.
	IdleQuiescenceDisabled = -1

	// followerQuiescenceMargin is the minimum number of leader-silent ticks
	// beyond HeartbeatTick a follower must observe before entering idle
	// quiescence, proving the leader has stopped emitting MsgHeartbeat even
	// under asymmetric tick clocks.
	followerQuiescenceMargin = 2
)

func resolveIdleQuiescenceTicks(configured int) int {
	if configured < 0 {
		return 0
	}
	if configured == 0 {
		return DefaultIdleQuiescenceTicks
	}
	return configured
}

// SetIdleQuiescenceTicks updates the Host's idle quiescence threshold. Zero
// selects DefaultIdleQuiescenceTicks; negative values disable idle quiescence
// and immediately wake any currently idle-quiescent groups.
func (host *Host) SetIdleQuiescenceTicks(ticks int) {
	if host == nil {
		return
	}
	host.quiescenceTicks = resolveIdleQuiescenceTicks(ticks)
	if host.quiescenceTicks <= 0 {
		for _, group := range host.order {
			if group != nil && group.idleQuiescent {
				host.recordActivity(group)
			}
		}
	}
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
	if group.idleQuiescent {
		group.idleQuiescent = false
		group.idleAwaitHeartbeat = true
		if host.quiescentGroups > 0 {
			host.quiescentGroups--
		}
		if group.runtime != nil && group.failure == nil && !group.retiring && !group.schemaQuiesced {
			host.addToActive(group)
		}
	}
}

func isIdleKeepaliveMessage(group *groupState, msg *pb.Message) bool {
	if group == nil || msg == nil || group.idleLastTerm == 0 {
		return false
	}
	if len(msg.GetContext()) != 0 || msg.GetTerm() != group.idleLastTerm {
		return false
	}
	switch msg.GetType() {
	case pb.MsgHeartbeat:
		return group.idleLastLeader != 0 &&
			msg.GetFrom() == group.idleLastLeader &&
			msg.GetCommit() <= group.idleLastCommit
	case pb.MsgHeartbeatResp:
		return true
	default:
		return false
	}
}

func (host *Host) noteIdleTick(group *groupState) {
	if host == nil || group == nil || host.quiescenceTicks <= 0 {
		return
	}
	group.idleTicks++
	group.idleHeartbeatAge++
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

func (host *Host) maybeEnterIdleQuiescence(group *groupState) {
	if host == nil || host.quiescenceTicks <= 0 || group == nil || group.idleQuiescent {
		return
	}
	if group.idleTicks < host.quiescenceTicks {
		return
	}
	if group.runtime == nil || group.failure != nil || group.retiring ||
		group.schemaQuiescing || group.schemaQuiesced || group.schemaTransitionFenced {
		return
	}
	if group.items != 0 || group.messages.len() != 0 || group.proposals.len() != 0 ||
		group.ticks != 0 || group.campaigns != 0 || group.lateJoinUsed ||
		group.trackedLeaderTerm != 0 {
		return
	}
	if group.runtime.HasPendingResultSettlement() {
		return
	}
	if transferRuntime, ok := group.runtime.(interface{ LeaderTransferPending() bool }); ok &&
		transferRuntime.LeaderTransferPending() {
		return
	}
	if authPending, ok := group.runtime.(authorityOutboundPendingRuntime); ok &&
		authPending.AuthorityOutboundPending() {
		return
	}
	if windowRuntime, ok := group.runtime.(proposalWindowRuntime); ok {
		if open, _, _ := windowRuntime.NormalProposalWindow(); open {
			return
		}
	}
	status, err := group.runtime.Status()
	if err != nil {
		return
	}
	if group.idleReadIndexPending != 0 {
		if status.Term != group.idleReadIndexTerm || status.LeaderID != group.idleReadIndexLeader {
			group.idleReadIndexPending = 0
			group.idleReadIndexTerm = 0
			group.idleReadIndexLeader = 0
		} else {
			return
		}
	}
	if status.Term == 0 || status.LeaderID == 0 || status.LeadTransferee != 0 ||
		status.Commit == 0 || status.Applied != status.Commit {
		group.idleTicks = 0
		group.idleLastTerm = status.Term
		group.idleLastLeader = status.LeaderID
		group.idleLastCommit = status.Commit
		group.idleLastApplied = status.Applied
		return
	}
	if status.Term != group.idleLastTerm || status.LeaderID != group.idleLastLeader ||
		status.Commit != group.idleLastCommit || status.Applied != group.idleLastApplied {
		group.idleTicks = 0
		group.idleLastTerm = status.Term
		group.idleLastLeader = status.LeaderID
		group.idleLastCommit = status.Commit
		group.idleLastApplied = status.Applied
		return
	}
	pub, err := group.runtime.Publication()
	if err != nil || pub.ConfState == nil || pub.Applied != status.Commit {
		return
	}
	if len(pub.ConfState.VotersOutgoing) != 0 || len(pub.ConfState.LearnersNext) != 0 {
		return
	}
	switch status.RaftState {
	case raft.StateLeader:
		if status.LeaderID != status.MemberID {
			return
		}
		for _, peerID := range pub.ConfState.Voters {
			if !leaderPeerQuiescent(group.runtime, status.MemberID, peerID, status.Commit) {
				return
			}
		}
		for _, peerID := range pub.ConfState.Learners {
			if !leaderPeerQuiescent(group.runtime, status.MemberID, peerID, status.Commit) {
				return
			}
		}
	case raft.StateFollower:
		if status.LeaderID == status.MemberID {
			return
		}
		// Wait until the leader has stopped emitting periodic MsgHeartbeat
		// (idleHeartbeatAge >= HeartbeatTick + followerQuiescenceMargin) so a
		// faster-ticking follower never quiesces ahead of the leader and then
		// gets woken/reset by a trailing heartbeat into a MsgPreVote loop.
		// Simultaneously bound idleHeartbeatAge strictly below ElectionTick so
		// a partitioned follower (or one that never heard from the leader)
		// cannot falsely quiesce instead of running an election.
		//
		// A follower woken from quiescence must first hear a fresh leader
		// keepalive. Its heartbeat age survives the wake, so with a small
		// quiescence threshold the age can still be inside the window when
		// idleTicks refills, and the follower would re-quiesce on the same
		// silence before its election timer fires. If the leader is gone,
		// nothing would wake it again.
		if group.idleAwaitHeartbeat {
			return
		}
		minHeartbeatAge := raftmodel.HeartbeatTick + followerQuiescenceMargin
		maxHeartbeatAge := max(minHeartbeatAge, raftmodel.ElectionTick-2)
		if group.idleHeartbeatAge < minHeartbeatAge || group.idleHeartbeatAge > maxHeartbeatAge {
			return
		}
	default:
		return
	}

	group.idleQuiescent = true
	host.quiescentGroups++
	host.removeFromActive(group)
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
