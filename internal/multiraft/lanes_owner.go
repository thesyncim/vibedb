package multiraft

import (
	"errors"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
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

func (lane *ExecutionLane) AdoptMessage(key raftmember.GroupKey, message *pb.Message) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptMessage(key, message)
}

func (lane *ExecutionLane) AdoptMarkedMessage(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptMarkedMessage(key, message, marker)
}

func (lane *ExecutionLane) AdoptRecyclableHeartbeat(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker, release func(),
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptRecyclableHeartbeat(key, message, marker, release)
}

func (lane *ExecutionLane) AdoptAuthorityMessage(
	key raftmember.GroupKey,
	message *raftauthority.Message,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptAuthorityMessage(key, message)
}

func (lane *ExecutionLane) AdoptAuthenticatedAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptAuthenticatedAuthorityMessage(key, source, message)
}

func (lane *ExecutionLane) StartReadAuthorityRound(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.StartReadAuthorityRound(key)
}

func (lane *ExecutionLane) EnsureReadAuthorityRound(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.EnsureReadAuthorityRound(key)
}

func (lane *ExecutionLane) ReadAuthorityToken(
	key raftmember.GroupKey,
) (raftauthority.AuthorityToken, error) {
	if err := lane.accepts(key); err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	return lane.set.ReadAuthorityToken(key)
}

func (lane *ExecutionLane) ValidateReadAuthorityToken(
	key raftmember.GroupKey, token raftauthority.AuthorityToken,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ValidateReadAuthorityToken(key, token)
}

func (lane *ExecutionLane) EnqueueTrackedProposal(key raftmember.GroupKey, data []byte, token ProposalToken) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.EnqueueTrackedProposal(key, data, token)
}

func (lane *ExecutionLane) EnqueueProposal(key raftmember.GroupKey, data []byte) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.EnqueueProposal(key, data)
}

func (lane *ExecutionLane) ProposeConfChange(key raftmember.GroupKey, change pb.ConfChangeI) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ProposeConfChange(key, change)
}

func (lane *ExecutionLane) ProposeControl(key raftmember.GroupKey, data []byte) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ProposeControl(key, data)
}

func (lane *ExecutionLane) ProposeClockTick(key raftmember.GroupKey) (hlc.Timestamp, error) {
	if err := lane.accepts(key); err != nil {
		return hlc.Timestamp{}, err
	}
	return lane.set.ProposeClockTick(key)
}

func (lane *ExecutionLane) ReadIndex(key raftmember.GroupKey, context []byte) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ReadIndex(key, context)
}

func (lane *ExecutionLane) PrepareLeaderTransfer(
	key raftmember.GroupKey, transferee uint64,
) (raftmember.LeaderTransferGuard, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	return lane.set.PrepareLeaderTransfer(key, transferee)
}

func (lane *ExecutionLane) CheckLeaderTransferReady(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.CheckLeaderTransferReady(key, guard)
}

func (lane *ExecutionLane) TransferLeader(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.TransferLeader(key, guard)
}

func (lane *ExecutionLane) CancelLeaderTransfer(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.CancelLeaderTransfer(key, guard)
}

func (lane *ExecutionLane) LeaderTransferOutcome(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) (raftmember.LeaderTransferOutcome, bool, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.LeaderTransferOutcome{}, false, err
	}
	return lane.set.LeaderTransferOutcome(key, guard)
}

func (lane *ExecutionLane) RequestTick(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.RequestTick(key)
}

func (lane *ExecutionLane) HasActiveGroups() bool {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return false
	}
	if lane.set.state.Load() != executionLanesOpen {
		return false
	}
	return lane.set.lanes[lane.index].host.HasActiveGroups()
}

func (lane *ExecutionLane) RequestTickActive() (int, int, error) {
	if lane == nil || lane.set == nil {
		return 0, 0, ErrHostClosed
	}
	return lane.set.requestTickActiveLane(lane.index)
}

func (lane *ExecutionLane) WakeGroup(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.WakeGroup(key)
}

func (lane *ExecutionLane) WakeIfQuiescent(key raftmember.GroupKey) (bool, error) {
	if err := lane.accepts(key); err != nil {
		return false, err
	}
	return lane.set.WakeIfQuiescent(key)
}

func (lane *ExecutionLane) WakeAll() int {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() != executionLanesOpen {
		return 0
	}
	return entry.host.WakeAll()
}

// QuiescenceEntries reports this lane Host's entries into quiescence without
// taking the lane lock.
func (lane *ExecutionLane) QuiescenceEntries() uint64 {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	return lane.set.lanes[lane.index].host.QuiescenceEntries()
}

func (lane *ExecutionLane) WakeQuiescentGroups(match QuiescentMatch) int {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() != executionLanesOpen {
		return 0
	}
	return entry.host.WakeQuiescentGroups(match)
}

func (lane *ExecutionLane) IsIdleQuiescent(key raftmember.GroupKey) (bool, error) {
	if err := lane.accepts(key); err != nil {
		return false, err
	}
	return lane.set.IsIdleQuiescent(key)
}

func (lane *ExecutionLane) IdleQuiescentCount() int {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() != executionLanesOpen {
		return 0
	}
	return entry.host.IdleQuiescentCount()
}

func (lane *ExecutionLane) RequestCampaign(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.RequestCampaign(key)
}

func (lane *ExecutionLane) Publication(key raftmember.GroupKey) (raftmodel.Publication, error) {
	if err := lane.accepts(key); err != nil {
		return raftmodel.Publication{}, err
	}
	return lane.set.Publication(key)
}

func (lane *ExecutionLane) ConfigurationReplay(key raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error) {
	if err := lane.accepts(key); err != nil {
		return nil, err
	}
	return lane.set.ConfigurationReplay(key)
}

func (lane *ExecutionLane) Status(key raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.RuntimeStatus{}, err
	}
	return lane.set.Status(key)
}

func (lane *ExecutionLane) Progress(key raftmember.GroupKey, memberID uint64) (raftmodel.MemberProgress, bool, error) {
	if err := lane.accepts(key); err != nil {
		return raftmodel.MemberProgress{}, false, err
	}
	return lane.set.Progress(key, memberID)
}

func (lane *ExecutionLane) DurablePromotion(key raftmember.GroupKey, memberID uint64) (raftmember.DurablePromotionProof, bool, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.DurablePromotionProof{}, false, err
	}
	return lane.set.DurablePromotion(key, memberID)
}

func (lane *ExecutionLane) SnapshotState(key raftmember.GroupKey) (replicatedstate.State, error) {
	if err := lane.accepts(key); err != nil {
		return replicatedstate.State{}, err
	}
	return lane.set.SnapshotState(key)
}

func (lane *ExecutionLane) SnapshotAuthorizationFence(key raftmember.GroupKey) (replicatedstate.SnapshotFence, error) {
	if err := lane.accepts(key); err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	return lane.set.SnapshotAuthorizationFence(key)
}

func (lane *ExecutionLane) PublishedLogicalEpochs(key raftmember.GroupKey) (uint64, uint64, uint64, uint64, uint64, uint64, bool) {
	if err := lane.accepts(key); err != nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	return lane.set.PublishedLogicalEpochs(key)
}

func (lane *ExecutionLane) SnapshotBaseCertificate(key raftmember.GroupKey) (replicatedstate.SnapshotBaseCertificate, error) {
	if err := lane.accepts(key); err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	return lane.set.SnapshotBaseCertificate(key)
}

func (lane *ExecutionLane) Remove(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.Remove(key)
}

func (lane *ExecutionLane) QuiesceSQLGeneration(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.QuiesceSQLGeneration(key)
}

func (lane *ExecutionLane) FenceCommittedSchemaGeneration(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.FenceCommittedSchemaGeneration(key)
}

func (lane *ExecutionLane) ObserveSchemaTransition(
	key raftmember.GroupKey, command []byte,
) (uint64, bool, error) {
	if err := lane.accepts(key); err != nil {
		return 0, false, err
	}
	return lane.set.ObserveSchemaTransition(key, command)
}

func (lane *ExecutionLane) InstallSQLGeneration(
	key raftmember.GroupKey, database *sqldriver.Database, apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.InstallSQLGeneration(key, database, apply, expectedSQL, expectedApply)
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
