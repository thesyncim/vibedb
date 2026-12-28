package multiraft

import (
	"errors"
	"sync"
	"sync/atomic"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/internal/coremesh"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const AbsoluteMaxExecutionLanes = 64

const (
	executionLanesOpen uint32 = iota
	executionLanesClosing
	executionLanesClosed
)

var (
	ErrInvalidExecutionLanes = errors.New("multiraft: invalid execution lane count")
	ErrExecutionLane         = errors.New("multiraft: invalid execution lane")
)

// laneCounters fits inside executionLane's 256-byte stride. On supported
// amd64/arm64 targets with cache lines no larger than 128 bytes, the 192-byte
// gap between adjacent counter regions prevents false sharing even when the
// backing allocation itself is not cache-line aligned.
type laneCounters struct {
	calls      atomic.Uint64
	rejected   atomic.Uint64
	progressed atomic.Uint64
	failures   atomic.Uint64
	_          [32]byte
}

type executionLane struct {
	mu                sync.RWMutex
	host              *Host
	counters          laneCounters
	snapshotRev       uint64
	readAuthorityRev  uint64
	_                 [16]byte
	snapshot          atomic.Pointer[laneGroupSnapshot]
	readAuthoritySnap atomic.Pointer[laneReadAuthoritySnapshot]
	_                 [112]byte
}

const defaultLaneMeshCap = 16

type laneMeshMessageKind uint8

const (
	laneMeshMessageNone laneMeshMessageKind = iota
	laneMeshMessageWake
	laneMeshMessageTick
	laneMeshMessageCampaign
	laneMeshMessageRaft
)

type laneMeshMessage struct {
	kind   laneMeshMessageKind
	key    raftmember.GroupKey
	msg    *pb.Message
	marker raftmember.QuiescenceMarker
}

// ExecutionLanes routes each group to one immutable single-owner Host lane.
// Different lanes may execute concurrently; operations for one group remain
// serialized by its lane and retain Host's exact Raft/Ready ordering. Limits
// are per lane: worst-case aggregate retained input is
// lane-count*MaxQueueBytes and aggregate retained outbox data is
// lane-count*MaxOutboxBytes, in addition to bounded per-lane structure/runtime
// ownership.
type ExecutionLanes struct {
	closeMu sync.Mutex
	state   atomic.Uint32
	lanes   []executionLane
	mesh    *coremesh.Mesh[laneMeshMessage]
}

// Count returns the immutable number of execution lanes.
func (set *ExecutionLanes) Count() int {
	if set == nil {
		return 0
	}
	return len(set.lanes)
}

// ExecutionLaneStats is an allocation-free snapshot when supplied through
// StatsInto with sufficient destination capacity. Queue and outbox bytes are
// exact retained payload charges; structural Host/runtime memory is excluded.
// A concurrent StatsInto is a per-lane exact vector cut in lane order, not one
// globally atomic instant: work may progress on lanes not currently locked.
type ExecutionLaneStats struct {
	Lane        int
	Groups      int
	Runnable    int
	QueueItems  int
	QueueBytes  int64
	OutboxItems int
	OutboxBytes int64
	Calls       uint64
	Rejected    uint64
	Progressed  uint64
	Failures    uint64
}

// NewExecutionLanes constructs non-serving lanes with identical independent
// per-lane limits. Count must be a power of two so routing is one stable mask.
// Every lane independently enforces MaxGroupBytes and aggregate MaxQueueBytes.
func NewExecutionLanes(count int, limits Limits) (*ExecutionLanes, error) {
	limits = sharedBootIncarnation(limits)
	return newExecutionLanes(count, func() (*Host, error) { return NewHost(limits) })
}

// sharedBootIncarnation makes every lane of one node bind the same boot
// incarnation into its quiescence markers.
func sharedBootIncarnation(limits Limits) Limits {
	if limits.BootIncarnation == 0 {
		limits.BootIncarnation = NewBootIncarnation()
	}
	return limits
}

// NewExecutionLanesWithServingSinks constructs serving lanes sharing one set
// of concurrency-safe lifecycle sinks. Callbacks may run concurrently across
// lanes and must not re-enter ExecutionLanes.
func NewExecutionLanesWithServingSinks(
	count int,
	limits Limits,
	sinks ServingSinks,
) (*ExecutionLanes, error) {
	limits = sharedBootIncarnation(limits)
	return newExecutionLanes(count, func() (*Host, error) {
		return NewHostWithServingSinks(limits, sinks)
	})
}

func newExecutionLanes(count int, build func() (*Host, error)) (*ExecutionLanes, error) {
	if count <= 0 || count > AbsoluteMaxExecutionLanes || count&(count-1) != 0 || build == nil {
		return nil, ErrInvalidExecutionLanes
	}
	set := &ExecutionLanes{lanes: make([]executionLane, count)}
	for index := range set.lanes {
		host, err := build()
		if err != nil {
			for prior := 0; prior < index; prior++ {
				_ = set.lanes[prior].host.Close()
			}
			return nil, err
		}
		set.lanes[index].host = host
		set.lanes[index].syncSnapshotLocked()
		set.lanes[index].syncReadAuthorityTableLocked()
	}
	set.mesh = coremesh.NewMesh[laneMeshMessage](count, defaultLaneMeshCap, func(toCore int) {
		select {
		case set.lanes[toCore].host.asyncNotify <- struct{}{}:
		default:
		}
	})
	return set, nil
}

// Lane returns the deterministic immutable lane for key.
func (set *ExecutionLanes) Lane(key raftmember.GroupKey) (int, error) {
	if set == nil || len(set.lanes) == 0 || key == (raftmember.GroupKey{}) {
		return 0, ErrExecutionLane
	}
	return int(groupLaneHash(key) & uint64(len(set.lanes)-1)), nil
}

func groupLaneHash(key raftmember.GroupKey) uint64 {
	const offset = uint64(1469598103934665603)
	const prime = uint64(1099511628211)
	hash := offset
	mix := func(bytes *[16]byte) {
		for _, value := range bytes {
			hash ^= uint64(value)
			hash *= prime
		}
	}
	mix(&key.ClusterID)
	mix(&key.ClusterIncarnation)
	for shift := uint(0); shift < 64; shift += 8 {
		hash ^= uint64(byte(key.TopologyRecoveryEpoch >> shift))
		hash *= prime
	}
	mix(&key.ShardIncarnation)
	mix(&key.GroupID)
	return hash
}

func (set *ExecutionLanes) laneFor(key raftmember.GroupKey) (*executionLane, error) {
	index, err := set.Lane(key)
	if err != nil {
		return nil, err
	}
	if set.state.Load() != executionLanesOpen {
		return nil, ErrHostClosed
	}
	return &set.lanes[index], nil
}

// lockGroup accounts for one call and rechecks shutdown after taking the
// lane lock. On success the caller owns lane.mu. Mutations that must first
// invalidate the group's read authority use withGroup instead.
func (set *ExecutionLanes) lockGroup(key raftmember.GroupKey) (*executionLane, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return nil, err
	}
	lane.mu.Lock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		lane.mu.Unlock()
		return nil, ErrHostClosed
	}
	return lane, nil
}

func (set *ExecutionLanes) addRuntime(runtime memberRuntime) error {
	if runtime == nil {
		return ErrGroupNotFound
	}
	lane, err := set.lockGroup(runtime.Identity().Group)
	if err != nil {
		return err
	}
	defer lane.mu.Unlock()
	err = lane.host.addRuntime(runtime)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	lane.syncSnapshotLocked()
	lane.syncReadAuthorityTableLocked()
	return err
}

// BindEntryClock binds clock to every lane's Host, so every hosted Runtime and
// every Runtime added later stamps its leader entries from clock.
func (set *ExecutionLanes) BindEntryClock(clock *hlc.Clock) error {
	if set == nil {
		return ErrHostClosed
	}
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		err := lane.host.BindEntryClock(clock)
		lane.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// Add transfers runtime ownership to its deterministic lane only on success.
func (set *ExecutionLanes) Add(runtime *raftmember.Runtime) error {
	if runtime == nil {
		return ErrGroupNotFound
	}
	return set.addRuntime(runtime)
}

func (set *ExecutionLanes) withGroup(
	key raftmember.GroupKey,
	operation func(*Host) error,
) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.invalidateReadAuthorityGroupLocked(key)
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return ErrHostClosed
	}
	err = operation(lane.host)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	lane.syncSnapshotLocked()
	lane.refreshReadAuthorityGroupLocked(key)
	return err
}

// withGroupQueued executes a queue-only Host operation that cannot alter any
// Runtime's leadership, term, authority token, or group membership, leaving
// readAuthoritySnap intact for both key and all sibling groups.
func (set *ExecutionLanes) withGroupQueued(
	key raftmember.GroupKey,
	operation func(*Host) error,
) error {
	lane, err := set.lockGroup(key)
	if err != nil {
		return err
	}
	defer lane.mu.Unlock()
	err = operation(lane.host)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return err
}

func (set *ExecutionLanes) Remove(key raftmember.GroupKey) error {
	return set.withGroup(key, func(host *Host) error { return host.Remove(key) })
}

func (set *ExecutionLanes) QuiesceSQLGeneration(key raftmember.GroupKey) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.invalidateReadAuthorityGroupLocked(key)
	if set.state.Load() != executionLanesOpen {
		return ErrHostClosed
	}
	err = lane.host.QuiesceSQLGeneration(key)
	lane.syncSnapshotLocked()
	lane.syncReadAuthorityTableLocked()
	return err
}

func (set *ExecutionLanes) FenceCommittedSchemaGeneration(key raftmember.GroupKey) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	return lane.host.FenceCommittedSchemaGeneration(key)
}

func (set *ExecutionLanes) ObserveSchemaTransition(
	key raftmember.GroupKey, command []byte,
) (uint64, bool, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return 0, false, err
	}
	return lane.host.ObserveSchemaTransition(key, command)
}

func (set *ExecutionLanes) InstallSQLGeneration(
	key raftmember.GroupKey, database *sqldriver.Database, apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.invalidateReadAuthorityGroupLocked(key)
	if set.state.Load() != executionLanesOpen {
		return ErrHostClosed
	}
	err = lane.host.InstallSQLGeneration(key, database, apply, expectedSQL, expectedApply)
	lane.syncSnapshotLocked()
	lane.refreshReadAuthorityGroupLocked(key)
	return err
}

func (set *ExecutionLanes) EnqueueMessage(key raftmember.GroupKey, message *pb.Message) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.EnqueueMessage(key, message) })
}

func (set *ExecutionLanes) AdoptMessage(key raftmember.GroupKey, message *pb.Message) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.AdoptMessage(key, message) })
}

func (set *ExecutionLanes) AdoptMarkedMessage(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker,
) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.AdoptMarkedMessage(key, message, marker) })
}

func (set *ExecutionLanes) AdoptRecyclableHeartbeat(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker, release func(),
) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.AdoptRecyclableHeartbeat(key, message, marker, release) })
}

// BootIncarnation reports the boot incarnation every lane binds into its
// quiescence markers.
func (set *ExecutionLanes) BootIncarnation() uint64 {
	if set == nil || len(set.lanes) == 0 || set.lanes[0].host == nil {
		return 0
	}
	return set.lanes[0].host.BootIncarnation()
}

func (set *ExecutionLanes) AdoptAuthorityMessage(
	key raftmember.GroupKey,
	message *raftauthority.Message,
) error {
	return set.withGroupQueued(key, func(host *Host) error {
		return host.AdoptAuthorityMessage(key, message)
	})
}

func (set *ExecutionLanes) AdoptAuthenticatedAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	return set.withGroupQueued(key, func(host *Host) error {
		return host.AdoptAuthenticatedAuthorityMessage(key, source, message)
	})
}

func (set *ExecutionLanes) EnqueueProposal(key raftmember.GroupKey, data []byte) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.EnqueueProposal(key, data) })
}

func (set *ExecutionLanes) EnqueueTrackedProposal(
	key raftmember.GroupKey,
	data []byte,
	token ProposalToken,
) error {
	return set.withGroupQueued(key, func(host *Host) error {
		return host.EnqueueTrackedProposal(key, data, token)
	})
}

func (set *ExecutionLanes) ProposeConfChange(key raftmember.GroupKey, change pb.ConfChangeI) error {
	return set.withGroup(key, func(host *Host) error { return host.ProposeConfChange(key, change) })
}

func (set *ExecutionLanes) ProposeControl(key raftmember.GroupKey, data []byte) error {
	return set.withGroup(key, func(host *Host) error { return host.ProposeControl(key, data) })
}

func (set *ExecutionLanes) ProposeClockTick(key raftmember.GroupKey) (hlc.Timestamp, error) {
	var stamp hlc.Timestamp
	err := set.withGroup(key, func(host *Host) error {
		var tickErr error
		stamp, tickErr = host.ProposeClockTick(key)
		return tickErr
	})
	return stamp, err
}

func (set *ExecutionLanes) ReadIndex(key raftmember.GroupKey, context []byte) error {
	return set.withGroup(key, func(host *Host) error { return host.ReadIndex(key, context) })
}

func (set *ExecutionLanes) PrepareLeaderTransfer(
	key raftmember.GroupKey, transferee uint64,
) (raftmember.LeaderTransferGuard, error) {
	var guard raftmember.LeaderTransferGuard
	err := set.withGroup(key, func(host *Host) error {
		var err error
		guard, err = host.PrepareLeaderTransfer(key, transferee)
		return err
	})
	return guard, err
}

func (set *ExecutionLanes) CheckLeaderTransferReady(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	return set.withGroup(key, func(host *Host) error {
		return host.CheckLeaderTransferReady(key, guard)
	})
}

func (set *ExecutionLanes) TransferLeader(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	return set.withGroup(key, func(host *Host) error { return host.TransferLeader(key, guard) })
}

func (set *ExecutionLanes) CancelLeaderTransfer(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	return set.withGroup(key, func(host *Host) error { return host.CancelLeaderTransfer(key, guard) })
}

func (set *ExecutionLanes) LeaderTransferOutcome(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) (raftmember.LeaderTransferOutcome, bool, error) {
	var (
		outcome raftmember.LeaderTransferOutcome
		settled bool
	)
	err := set.withGroup(key, func(host *Host) error {
		var err error
		outcome, settled, err = host.LeaderTransferOutcome(key, guard)
		return err
	})
	return outcome, settled, err
}

func (set *ExecutionLanes) RequestTick(key raftmember.GroupKey) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.RequestTick(key) })
}

func (set *ExecutionLanes) HasActiveGroups() bool {
	if set == nil || set.state.Load() != executionLanesOpen {
		return false
	}
	for index := range set.lanes {
		if set.lanes[index].host.HasActiveGroups() {
			return true
		}
	}
	return false
}

func (set *ExecutionLanes) requestTickActiveLane(laneIndex int) (int, int, error) {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0, 0, ErrHostClosed
	}
	if laneIndex < 0 || laneIndex >= len(set.lanes) {
		return 0, 0, ErrExecutionLane
	}
	lane := &set.lanes[laneIndex]
	if !lane.host.HasActiveGroups() {
		return 0, 0, nil
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return 0, 0, ErrHostClosed
	}
	ticked, skipped, err := lane.host.RequestTickActive()
	if err != nil {
		lane.counters.failures.Add(1)
	}
	return ticked, skipped, err
}

func (set *ExecutionLanes) WakeGroup(key raftmember.GroupKey) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.WakeGroup(key) })
}

// WakeIfQuiescent wakes key only when it is quiesced and reports whether it
// did. An awake group costs one lane lock and nothing else.
func (set *ExecutionLanes) WakeIfQuiescent(key raftmember.GroupKey) (bool, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return false, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	if set.state.Load() != executionLanesOpen {
		return false, ErrHostClosed
	}
	woke, err := lane.host.WakeIfQuiescent(key)
	if woke {
		lane.syncSnapshotLocked()
	}
	return woke, err
}

func (set *ExecutionLanes) WakeAll() int {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0
	}
	total := 0
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			total += lane.host.WakeAll()
		}
		lane.mu.Unlock()
	}
	return total
}

// WakeQuiescentGroups applies Host.WakeQuiescentGroups to every lane.
func (set *ExecutionLanes) WakeQuiescentGroups(match QuiescentMatch) int {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0
	}
	total := 0
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			total += lane.host.WakeQuiescentGroups(match)
		}
		lane.mu.Unlock()
	}
	return total
}

func (set *ExecutionLanes) IsIdleQuiescent(key raftmember.GroupKey) (bool, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return false, err
	}
	defer lane.mu.Unlock()
	quiescent, err := lane.host.IsIdleQuiescent(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return quiescent, err
}

func (set *ExecutionLanes) IdleQuiescentCount() int {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0
	}
	total := 0
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			total += lane.host.IdleQuiescentCount()
		}
		lane.mu.Unlock()
	}
	return total
}

func (set *ExecutionLanes) RequestCampaign(key raftmember.GroupKey) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.RequestCampaign(key) })
}

func (set *ExecutionLanes) Publication(key raftmember.GroupKey) (raftmodel.Publication, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return raftmodel.Publication{}, err
	}
	defer lane.mu.Unlock()
	result, err := lane.host.Publication(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

// ConfigurationReplay serializes capability acquisition with the owning lane.
// Entry verification through the returned capability does not acquire the lane.
func (set *ExecutionLanes) ConfigurationReplay(key raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return nil, err
	}
	defer lane.mu.Unlock()
	result, err := lane.host.ConfigurationReplay(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) SnapshotState(key raftmember.GroupKey) (replicatedstate.State, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return replicatedstate.State{}, err
	}
	defer lane.mu.Unlock()
	result, err := lane.host.SnapshotState(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) SnapshotAuthorizationFence(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotFence, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	defer lane.mu.Unlock()
	result, err := lane.host.SnapshotAuthorizationFence(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) SnapshotBaseCertificate(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotBaseCertificate, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	defer lane.mu.Unlock()
	result, err := lane.host.SnapshotBaseCertificate(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) Status(key raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return raftmember.RuntimeStatus{}, err
	}
	defer lane.mu.Unlock()
	result, err := lane.host.Status(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) Progress(
	key raftmember.GroupKey,
	memberID uint64,
) (raftmodel.MemberProgress, bool, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return raftmodel.MemberProgress{}, false, err
	}
	defer lane.mu.Unlock()
	result, found, err := lane.host.Progress(key, memberID)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, found, err
}

func (set *ExecutionLanes) DurablePromotion(
	key raftmember.GroupKey,
	memberID uint64,
) (raftmember.DurablePromotionProof, bool, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return raftmember.DurablePromotionProof{}, false, err
	}
	defer lane.mu.Unlock()
	result, found, err := lane.host.DurablePromotion(key, memberID)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, found, err
}

func (set *ExecutionLanes) drainMeshLocked(index int) {
	if set.mesh == nil || set.mesh.Pending(index) == 0 {
		return
	}
	lane := &set.lanes[index]
	set.mesh.Drain(index, func(_ int, item laneMeshMessage) {
		var err error
		switch item.kind {
		case laneMeshMessageWake:
			err = lane.host.WakeGroup(item.key)
		case laneMeshMessageTick:
			err = lane.host.RequestTick(item.key)
		case laneMeshMessageCampaign:
			err = lane.host.RequestCampaign(item.key)
		case laneMeshMessageRaft:
			err = lane.host.AdoptMarkedMessage(item.key, item.msg, item.marker)
		}
		if err != nil {
			lane.counters.rejected.Add(1)
		}
	})
}

// RunOne executes one bounded Host turn on lane. Callers may dedicate one
// goroutine per lane or invoke distinct lane indices concurrently.
func (set *ExecutionLanes) RunOne(index int) (Progress, bool, error) {
	if set == nil || index < 0 || index >= len(set.lanes) {
		return Progress{}, false, ErrExecutionLane
	}
	lane := &set.lanes[index]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return Progress{}, false, ErrHostClosed
	}
	set.drainMeshLocked(index)
	progress, done, err := lane.host.runOneForLane(lane)
	if done {
		lane.syncGroupEpochsLocked(progress.Group)
		lane.counters.progressed.Add(1)
	} else {
		lane.syncSnapshotLocked()
		lane.syncReadAuthorityTableLocked()
	}
	if err != nil {
		lane.counters.failures.Add(1)
	}
	return progress, done, err
}

// PopOutbound transfers one message from a specific lane. Per-lane outboxes
// intentionally avoid a cross-core global queue and its head-of-line blocking.
func (set *ExecutionLanes) PopOutbound(index int) (raftmember.OutboundMessage, bool, error) {
	if set == nil || index < 0 || index >= len(set.lanes) {
		return raftmember.OutboundMessage{}, false, ErrExecutionLane
	}
	lane := &set.lanes[index]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return raftmember.OutboundMessage{}, false, ErrHostClosed
	}
	message, ok := lane.host.PopOutbound()
	return message, ok, nil
}

// StatsInto appends one exact snapshot per lane in lane order. Under concurrent
// work the returned slice is an exact per-lane vector cut, not a globally
// atomic snapshot across lanes. Reusing capacity for every lane allocates no
// memory.
func (set *ExecutionLanes) StatsInto(dst []ExecutionLaneStats) []ExecutionLaneStats {
	if set == nil {
		return dst
	}
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		host := lane.host
		stats := ExecutionLaneStats{Lane: index,
			Calls: lane.counters.calls.Load(), Rejected: lane.counters.rejected.Load(),
			Progressed: lane.counters.progressed.Load(), Failures: lane.counters.failures.Load()}
		if host != nil {
			stats.Groups, stats.Runnable = len(host.groups), host.runnableLen()
			stats.QueueItems, stats.QueueBytes = host.queueItems, host.queueBytes
			stats.OutboxItems, stats.OutboxBytes = host.outbox.len(), host.outboxBytes
		}
		lane.mu.Unlock()
		dst = append(dst, stats)
	}
	return dst
}

// Close atomically stops new admission and locks every lane in ascending order.
// Its first close attempt performs a read-only all-lane settlement preflight;
// any pending settlement restores the open state with no Runtime, queue, or
// lane mutation so RunOne can retry it. After a successful preflight, queues
// and Runtimes close in lane order. A failed Runtime close leaves the set in
// closing state, remains owned, and is retried by a later Close call.
func (set *ExecutionLanes) Close() error {
	if set == nil {
		return nil
	}
	set.closeMu.Lock()
	defer set.closeMu.Unlock()
	state := set.state.Load()
	if state == executionLanesClosed {
		return nil
	}
	firstAttempt := state == executionLanesOpen
	if firstAttempt {
		set.state.Store(executionLanesClosing)
	}
	for index := range set.lanes {
		set.lanes[index].mu.Lock()
	}
	defer func() {
		for index := len(set.lanes) - 1; index >= 0; index-- {
			set.lanes[index].mu.Unlock()
		}
	}()
	if firstAttempt {
		for index := range set.lanes {
			host := set.lanes[index].host
			if host != nil && host.hasPendingResultSettlement() {
				set.state.Store(executionLanesOpen)
				return errors.Join(ErrGroupBusy, raftmember.ErrResultSettlementPending)
			}
		}
	}
	var joined error
	for index := range set.lanes {
		if set.mesh != nil {
			set.mesh.Drain(index, nil)
		}
		lane := &set.lanes[index]
		lane.invalidateAllReadAuthorityLocked()
		if lane.host != nil {
			joined = errors.Join(joined, lane.host.Close())
			lane.syncSnapshotLocked()
			lane.syncReadAuthorityTableLocked()
		}
	}
	if joined == nil {
		set.state.Store(executionLanesClosed)
	}
	return joined
}
