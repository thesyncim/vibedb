package multiraft

import (
	"errors"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/pkg/hlc"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// ExecutionLane is a narrow single-owner view of one lane. Group-addressed
// methods reject keys assigned to another lane, so ingress cannot accidentally
// cross owner loops. Close retires only this lane; ExecutionLanes.Close remains
// the aggregate shutdown and settlement boundary.
type ExecutionLane struct {
	set   *ExecutionLanes
	index int
}

// OwnerLane returns the single-owner capability for index.
func (set *ExecutionLanes) OwnerLane(index int) (*ExecutionLane, error) {
	if set == nil || index < 0 || index >= len(set.lanes) {
		return nil, ErrExecutionLane
	}
	return &ExecutionLane{set: set, index: index}, nil
}

func (lane *ExecutionLane) accepts(key raftmember.GroupKey) error {
	if lane == nil || lane.set == nil {
		return ErrExecutionLane
	}
	index, err := lane.set.Lane(key)
	if err != nil || index != lane.index {
		return ErrExecutionLane
	}
	return nil
}

func (lane *ExecutionLane) valid() bool {
	return lane != nil && lane.set != nil && lane.index >= 0 && lane.index < len(lane.set.lanes)
}

func (lane *ExecutionLane) lockHostInt(op func(*Host) int) int {
	if !lane.valid() {
		return 0
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() != executionLanesOpen {
		return 0
	}
	return op(entry.host)
}

func laneDo(lane *ExecutionLane, key raftmember.GroupKey, op func(*ExecutionLanes, raftmember.GroupKey) error) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return op(lane.set, key)
}

func laneVal[T any](lane *ExecutionLane, key raftmember.GroupKey, op func(*ExecutionLanes, raftmember.GroupKey) (T, error)) (T, error) {
	if err := lane.accepts(key); err != nil {
		var zero T
		return zero, err
	}
	return op(lane.set, key)
}

func lanePair[T, U any](lane *ExecutionLane, key raftmember.GroupKey, op func(*ExecutionLanes, raftmember.GroupKey) (T, U, error)) (T, U, error) {
	if err := lane.accepts(key); err != nil {
		var zt T
		var zu U
		return zt, zu, err
	}
	return op(lane.set, key)
}

func (lane *ExecutionLane) AdoptMessage(key raftmember.GroupKey, message *pb.Message) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.AdoptMessage(k, message) })
}

func (lane *ExecutionLane) AdoptMarkedMessage(key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.AdoptMarkedMessage(k, message, marker) })
}

func (lane *ExecutionLane) AdoptRecyclableHeartbeat(key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker, release func()) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error {
		return s.AdoptRecyclableHeartbeat(k, message, marker, release)
	})
}

func (lane *ExecutionLane) AdoptAuthorityMessage(key raftmember.GroupKey, message *raftauthority.Message) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.AdoptAuthorityMessage(k, message) })
}

func (lane *ExecutionLane) AdoptAuthenticatedAuthorityMessage(key raftmember.GroupKey, source uint64, message *raftauthority.Message) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error {
		return s.AdoptAuthenticatedAuthorityMessage(k, source, message)
	})
}

func (lane *ExecutionLane) StartReadAuthorityRound(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).StartReadAuthorityRound)
}

func (lane *ExecutionLane) EnsureReadAuthorityRound(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).EnsureReadAuthorityRound)
}

func (lane *ExecutionLane) ReadAuthorityToken(key raftmember.GroupKey) (raftauthority.AuthorityToken, error) {
	return laneVal(lane, key, (*ExecutionLanes).ReadAuthorityToken)
}

func (lane *ExecutionLane) ValidateReadAuthorityToken(key raftmember.GroupKey, token raftauthority.AuthorityToken) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error {
		return s.ValidateReadAuthorityToken(k, token)
	})
}

func (lane *ExecutionLane) EnqueueTrackedProposal(key raftmember.GroupKey, data []byte, token ProposalToken) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error {
		return s.EnqueueTrackedProposal(k, data, token)
	})
}

func (lane *ExecutionLane) EnqueueProposal(key raftmember.GroupKey, data []byte) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.EnqueueProposal(k, data) })
}

func (lane *ExecutionLane) ProposeConfChange(key raftmember.GroupKey, change pb.ConfChangeI) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.ProposeConfChange(k, change) })
}

func (lane *ExecutionLane) ProposeControl(key raftmember.GroupKey, data []byte) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.ProposeControl(k, data) })
}

func (lane *ExecutionLane) ProposeClockTick(key raftmember.GroupKey) (hlc.Timestamp, error) {
	return laneVal(lane, key, (*ExecutionLanes).ProposeClockTick)
}

func (lane *ExecutionLane) ReadIndex(key raftmember.GroupKey, context []byte) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.ReadIndex(k, context) })
}

func (lane *ExecutionLane) PrepareLeaderTransfer(key raftmember.GroupKey, transferee uint64) (raftmember.LeaderTransferGuard, error) {
	return laneVal(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) (raftmember.LeaderTransferGuard, error) {
		return s.PrepareLeaderTransfer(k, transferee)
	})
}

func (lane *ExecutionLane) CheckLeaderTransferReady(key raftmember.GroupKey, guard raftmember.LeaderTransferGuard) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.CheckLeaderTransferReady(k, guard) })
}

func (lane *ExecutionLane) TransferLeader(key raftmember.GroupKey, guard raftmember.LeaderTransferGuard) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.TransferLeader(k, guard) })
}

func (lane *ExecutionLane) CancelLeaderTransfer(key raftmember.GroupKey, guard raftmember.LeaderTransferGuard) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error { return s.CancelLeaderTransfer(k, guard) })
}

func (lane *ExecutionLane) LeaderTransferOutcome(key raftmember.GroupKey, guard raftmember.LeaderTransferGuard) (raftmember.LeaderTransferOutcome, bool, error) {
	return lanePair(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) (raftmember.LeaderTransferOutcome, bool, error) {
		return s.LeaderTransferOutcome(k, guard)
	})
}

func (lane *ExecutionLane) RequestTick(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).RequestTick)
}

func (lane *ExecutionLane) HasActiveGroups() bool {
	return lane.valid() && lane.set.state.Load() == executionLanesOpen &&
		lane.set.lanes[lane.index].host.HasActiveGroups()
}

func (lane *ExecutionLane) RequestTickActive() (int, int, error) {
	if lane == nil || lane.set == nil {
		return 0, 0, ErrHostClosed
	}
	return lane.set.requestTickActiveLane(lane.index)
}

func (lane *ExecutionLane) WakeGroup(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).WakeGroup)
}

func (lane *ExecutionLane) WakeIfQuiescent(key raftmember.GroupKey) (bool, error) {
	return laneVal(lane, key, (*ExecutionLanes).WakeIfQuiescent)
}

func (lane *ExecutionLane) WakeAll() int { return lane.lockHostInt((*Host).WakeAll) }

// QuiescenceEntries reports this lane Host's entries into quiescence without
// taking the lane lock.
func (lane *ExecutionLane) QuiescenceEntries() uint64 {
	if !lane.valid() {
		return 0
	}
	return lane.set.lanes[lane.index].host.QuiescenceEntries()
}

func (lane *ExecutionLane) WakeQuiescentGroups(match QuiescentMatch) int {
	return lane.lockHostInt(func(host *Host) int { return host.WakeQuiescentGroups(match) })
}

func (lane *ExecutionLane) IsIdleQuiescent(key raftmember.GroupKey) (bool, error) {
	return laneVal(lane, key, (*ExecutionLanes).IsIdleQuiescent)
}

func (lane *ExecutionLane) IdleQuiescentCount() int {
	return lane.lockHostInt((*Host).IdleQuiescentCount)
}

func (lane *ExecutionLane) RequestCampaign(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).RequestCampaign)
}

func (lane *ExecutionLane) Publication(key raftmember.GroupKey) (raftmodel.Publication, error) {
	return laneVal(lane, key, (*ExecutionLanes).Publication)
}

func (lane *ExecutionLane) ConfigurationReplay(key raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error) {
	return laneVal(lane, key, (*ExecutionLanes).ConfigurationReplay)
}

func (lane *ExecutionLane) Status(key raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	return laneVal(lane, key, (*ExecutionLanes).Status)
}

func (lane *ExecutionLane) Progress(key raftmember.GroupKey, memberID uint64) (raftmodel.MemberProgress, bool, error) {
	return lanePair(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) (raftmodel.MemberProgress, bool, error) {
		return s.Progress(k, memberID)
	})
}

func (lane *ExecutionLane) DurablePromotion(key raftmember.GroupKey, memberID uint64) (raftmember.DurablePromotionProof, bool, error) {
	return lanePair(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) (raftmember.DurablePromotionProof, bool, error) {
		return s.DurablePromotion(k, memberID)
	})
}

func (lane *ExecutionLane) SnapshotState(key raftmember.GroupKey) (replicatedstate.State, error) {
	return laneVal(lane, key, (*ExecutionLanes).SnapshotState)
}

func (lane *ExecutionLane) SnapshotAuthorizationFence(key raftmember.GroupKey) (replicatedstate.SnapshotFence, error) {
	return laneVal(lane, key, (*ExecutionLanes).SnapshotAuthorizationFence)
}

func (lane *ExecutionLane) PublishedLogicalEpochs(key raftmember.GroupKey) (uint64, uint64, uint64, uint64, uint64, uint64, bool) {
	if err := lane.accepts(key); err != nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	return lane.set.PublishedLogicalEpochs(key)
}

func (lane *ExecutionLane) SnapshotBaseCertificate(key raftmember.GroupKey) (replicatedstate.SnapshotBaseCertificate, error) {
	return laneVal(lane, key, (*ExecutionLanes).SnapshotBaseCertificate)
}

func (lane *ExecutionLane) Remove(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).Remove)
}

func (lane *ExecutionLane) QuiesceSQLGeneration(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).QuiesceSQLGeneration)
}

func (lane *ExecutionLane) FenceCommittedSchemaGeneration(key raftmember.GroupKey) error {
	return laneDo(lane, key, (*ExecutionLanes).FenceCommittedSchemaGeneration)
}

func (lane *ExecutionLane) ObserveSchemaTransition(key raftmember.GroupKey, command []byte) (uint64, bool, error) {
	return lanePair(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) (uint64, bool, error) {
		return s.ObserveSchemaTransition(k, command)
	})
}

func (lane *ExecutionLane) InstallSQLGeneration(
	key raftmember.GroupKey, database *sqldriver.Database, apply *clusterdriver.ReplicatedApply,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
) error {
	return laneDo(lane, key, func(s *ExecutionLanes, k raftmember.GroupKey) error {
		return s.InstallSQLGeneration(k, database, apply, expectedSQL, expectedApply)
	})
}

// Add transfers a Runtime to this exact deterministic lane. It exists for
// serialized live group adoption; callers cannot use a lane handle to place a
// group on a different owner.
func (lane *ExecutionLane) Add(runtime *raftmember.Runtime) error {
	if lane == nil || lane.set == nil || runtime == nil {
		return ErrGroupNotFound
	}
	index, err := lane.set.Lane(runtime.Identity().Group)
	if err != nil || index != lane.index {
		return errors.Join(ErrGroupNotFound, err)
	}
	return lane.set.Add(runtime)
}

func (lane *ExecutionLane) RunOne() (Progress, bool, error) {
	if lane == nil || lane.set == nil {
		return Progress{}, false, ErrExecutionLane
	}
	return lane.set.RunOne(lane.index)
}

// AsyncNotify exposes this lane's append-completion edge to its sole Owner.
// Each ExecutionLane wraps exactly one Host, so forwarding the Host channel
// preserves the same coalesced SPSC wakeup used by a standalone Host.
func (lane *ExecutionLane) AsyncNotify() <-chan struct{} {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return nil
	}
	return lane.set.lanes[lane.index].host.AsyncNotify()
}

// WakePipelined drains this lane's completed groups after an append worker edge.
// The Owner is the serialized caller, but retain the lane lock so the wrapper
// has the same synchronization contract as every other ExecutionLane method.
func (lane *ExecutionLane) WakePipelined() {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() == executionLanesOpen {
		entry.host.WakePipelined()
	}
}

func (lane *ExecutionLane) PopOutbound() (raftmember.OutboundMessage, bool) {
	if lane == nil || lane.set == nil {
		return raftmember.OutboundMessage{}, false
	}
	message, ok, _ := lane.set.PopOutbound(lane.index)
	return message, ok
}

func (lane *ExecutionLane) routeMesh(item laneMeshMessage) (bool, error) {
	if lane == nil || lane.set == nil || lane.set.mesh == nil {
		return false, ErrExecutionLane
	}
	toLane, err := lane.set.Lane(item.key)
	if err != nil {
		return false, err
	}
	if lane.set.state.Load() != executionLanesOpen {
		return false, ErrHostClosed
	}
	return lane.set.mesh.Send(lane.index, toLane, item), nil
}

// RouteWake delivers a lock-free cross-lane wake signal for key through the
// N×N coremesh.Mesh without acquiring the target lane's lock.
func (lane *ExecutionLane) RouteWake(key raftmember.GroupKey) (bool, error) {
	return lane.routeMesh(laneMeshMessage{kind: laneMeshMessageWake, key: key})
}

// RouteTick delivers a lock-free cross-lane tick request for key through the
// N×N coremesh.Mesh without acquiring the target lane's lock.
func (lane *ExecutionLane) RouteTick(key raftmember.GroupKey) (bool, error) {
	return lane.routeMesh(laneMeshMessage{kind: laneMeshMessageTick, key: key})
}

// RouteCampaign delivers a lock-free cross-lane campaign request for key
// through the N×N coremesh.Mesh without acquiring the target lane's lock.
func (lane *ExecutionLane) RouteCampaign(key raftmember.GroupKey) (bool, error) {
	return lane.routeMesh(laneMeshMessage{kind: laneMeshMessageCampaign, key: key})
}

// RouteMessage hands off a detached Raft message (and optional quiescence
// marker) to key's owning lane through the N×N coremesh.Mesh without acquiring
// the target lane's lock. Ownership transfers only when sent is true and err
// is nil.
func (lane *ExecutionLane) RouteMessage(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker,
) (bool, error) {
	return lane.routeMesh(laneMeshMessage{
		kind: laneMeshMessageRaft, key: key, msg: message, marker: marker,
	})
}

// SetSleeping updates this lane's sleep hint in the cross-lane mesh so
// cross-lane sends wake AsyncNotify only while this lane is parked. Callers
// should re-check MeshPending() == 0 after SetSleeping(true).
func (lane *ExecutionLane) SetSleeping(sleeping bool) {
	if lane == nil || lane.set == nil || lane.set.mesh == nil {
		return
	}
	lane.set.mesh.SetSleeping(lane.index, sleeping)
}

// MeshPending returns the count of cross-lane mesh messages awaiting this lane.
func (lane *ExecutionLane) MeshPending() uint32 {
	if lane == nil || lane.set == nil || lane.set.mesh == nil {
		return 0
	}
	return lane.set.mesh.Pending(lane.index)
}

func (lane *ExecutionLane) Close() error {
	if lane == nil || lane.set == nil {
		return nil
	}
	l := &lane.set.lanes[lane.index]
	l.mu.Lock()
	defer l.mu.Unlock()
	l.invalidateAllReadAuthorityLocked()
	err := l.host.Close()
	l.syncSnapshotLocked()
	l.syncReadAuthorityTableLocked()
	return err
}
