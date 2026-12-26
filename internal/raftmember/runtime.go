package raftmember

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	// ErrRuntimeClosed reports use after Runtime ownership has begun closing.
	ErrRuntimeClosed = errors.New("raftmember: runtime is closed")
	// ErrRuntimeFailed marks a deterministic terminal Runtime invariant failure.
	ErrRuntimeFailed = errors.New("raftmember: runtime failed")
	// ErrRuntimeOwnership reports a WAL, database, or apply claim that cannot be
	// transferred into one exclusive Runtime owner.
	ErrRuntimeOwnership = errors.New("raftmember: runtime ownership mismatch")
	// ErrSchemaGenerationSwap reports an invalid or non-quiescent live SQL
	// generation replacement attempt.
	ErrSchemaGenerationSwap = errors.New("raftmember: schema generation swap refused")
	// ErrResultSettlementRequired reports a result-bearing apply that cannot
	// begin because no synchronous settlement sink was provided.
	ErrResultSettlementRequired = errors.New("raftmember: applied result settlement sink is required")
	// ErrResultSettlementPending reports a published applied range whose result
	// sink has not yet acknowledged every entry.
	ErrResultSettlementPending = errors.New("raftmember: applied result settlement is pending")
	// ErrResultSettlementRejected marks a retryable settlement sink failure. The
	// Runtime retains the exact applied range and performs no later Node work.
	ErrResultSettlementRejected = errors.New("raftmember: applied result settlement rejected")
	// ErrRetryableResultSettlement identifies the sole sink error class that may
	// retry the identical applied range. Every unwrapped sink error is terminal.
	ErrRetryableResultSettlement = errors.New("raftmember: retryable applied result settlement")
	// ErrReadyWorkspaceRequired reports a result-bearing apply that cannot begin
	// without the caller-owned bounded batch workspace.
	ErrReadyWorkspaceRequired = errors.New("raftmember: Ready workspace is required")
	// errOutboundRejected marks an error returned by the caller's Ready message
	// sink. Only this class is retryable at the same message position.
	errOutboundRejected = errors.New("raftmember: outbound sink rejected message")
	// ErrLeaderTransferAlreadyPrepared reports that a transfer guard is already
	// retained for this Runtime. The owner must either retry that guard or
	// cancel it before preparing a different target.
	ErrLeaderTransferAlreadyPrepared = errors.New("raftmember: leader transfer is already prepared")
	// ErrLeaderTransferInProgress reports a guard that has already been
	// consumed by RawNode. Its cancellation window has ended; callers must
	// observe the ordinary Raft status until the handoff settles.
	ErrLeaderTransferInProgress = errors.New("raftmember: leader transfer is in progress")
	// ErrLeaderTransferGuard reports an unknown, stale, or foreign guard. Guard
	// identity includes the Runtime incarnation and a monotonic local sequence,
	// preventing an old request from cancelling or admitting a successor.
	ErrLeaderTransferGuard = errors.New("raftmember: invalid leader transfer guard")
)

// GroupKey is the portable logical identity used to select one local member.
// It deliberately excludes member-local StoreID and SQL LogID coordinates.
type GroupKey struct {
	ClusterID             [16]byte
	ClusterIncarnation    [16]byte
	TopologyRecoveryEpoch uint64
	ShardIncarnation      [16]byte
	GroupID               [16]byte
}

// RuntimeIdentity is a detached description of one adopted local member.
type RuntimeIdentity struct {
	Group                GroupKey
	Distribution         string
	Shard                string
	AllocationGeneration uint64
	MemberID             uint64
	StoreID              [16]byte
	NodeIncarnation      uint64
	// RelationManifestDigest is the exact portable relation contract opened by
	// the adopted apply machine. Unlike the bound SQL catalog digest, it omits
	// replica-local storage identities. Serving registration must use this
	// digest so every replica advertises the same command grammar.
	RelationManifestDigest [32]byte
}

// AppliedSourceOwner is the exact fixed-width identity of one Runtime whose
// published apply batches may settle local serving attempts. Distribution and
// shard labels are deliberately excluded: the sealed allocation generation,
// member store, and node incarnation are the ABA-resistant ownership boundary.
type AppliedSourceOwner struct {
	Group                GroupKey
	AllocationGeneration uint64
	MemberID             uint64
	StoreID              [16]byte
	NodeIncarnation      uint64
}

// AppliedSourceToken is a registry-minted, fixed-width capability for one
// AppliedSourceOwner claim. RegistryID fences different registries while
// OwnerEpoch prevents same-registry release/reclaim ABA.
type AppliedSourceToken struct {
	RegistryID uint64
	OwnerEpoch uint64
}

// AppliedSourceOwner returns the exact serving ownership identity.
func (identity RuntimeIdentity) AppliedSourceOwner() AppliedSourceOwner {
	return AppliedSourceOwner{
		Group: identity.Group, AllocationGeneration: identity.AllocationGeneration,
		MemberID: identity.MemberID, StoreID: identity.StoreID,
		NodeIncarnation: identity.NodeIncarnation,
	}
}

// OutboundMessage is borrowed only for the duration of the DriveReady callback.
// A caller retaining it must clone Message before returning. Exactly one of
// Message and Authority is set. Quiescence is present only beside an
// empty-context MsgHeartbeat or MsgHeartbeatResp.
type OutboundMessage struct {
	Group     GroupKey
	From      uint64
	To        uint64
	Message   *pb.Message
	Authority *raftauthority.Message
	// Quiescence is the zero marker unless one rides beside the heartbeat.
	// It is a value so stamping it during an agreement allocates nothing.
	Quiescence QuiescenceMarker
	// HeartbeatSlot is set only by the host after it detaches the message.
	HeartbeatSlot *raftmodel.HeartbeatSlot
	AuthoritySlot *raftauthority.MessageSlot
}

// QuiescenceMarker is the exact tuple an idle group agrees to quiesce under.
// The leader offers it beside its heartbeats; a follower that matches every
// field echoes it beside its heartbeat response, and the leader stops ticking
// only after every voter has echoed the tuple it currently offers. Incarnation
// is the leader process's boot incarnation, drawn once per process and never
// persisted, so an echo or offer from before a restart never matches. Epoch
// numbers the leader's offers for the group within that process: every new
// offer, including one that repeats an earlier tuple after a wake, takes a
// new epoch, so an echo from an earlier round never completes a later one. It
// is carried beside the Raft message because the heartbeat context belongs to
// etcd's read-only path. The zero value (Term == 0) means absent.
type QuiescenceMarker struct {
	Term        uint64
	Commit      uint64
	Leader      uint64
	Incarnation uint64
	Epoch       uint64
}

// QuiescenceMarkerBytes is the fixed wire width of a present marker.
const QuiescenceMarkerBytes = 40

// Present reports whether a marker is carried.
func (marker QuiescenceMarker) Present() bool { return marker.Term != 0 }

// Valid reports whether every field is in its canonical nonzero domain.
func (marker QuiescenceMarker) Valid() bool {
	return marker.Term != 0 && marker.Commit != 0 && marker.Leader != 0 && marker.Incarnation != 0 &&
		marker.Epoch != 0
}

// CarriesQuiescence reports whether message may carry a quiescence marker: an
// empty-context heartbeat or heartbeat response. A ReadIndex heartbeat (with a
// context) never carries one.
func CarriesQuiescence(message *pb.Message) bool {
	if message == nil || len(message.GetContext()) != 0 {
		return false
	}
	switch message.GetType() {
	case pb.MsgHeartbeat, pb.MsgHeartbeatResp:
		return true
	default:
		return false
	}
}

// ReadyWorkspace is zero-value scratch for one serialized DriveReady lane. A
// scheduler should reuse one workspace across all of its Runtime groups.
type ReadyWorkspace struct {
	// SendReadHeartbeat lets a pipelined capture transfer the first
	// immediate ReadIndex heartbeat to a nonblocking, detaching sink.
	SendReadHeartbeat bool
	normal            raftmodel.NormalApplyBatchWorkspace
}

// DriveKind identifies the single Ready lifecycle operation performed by one
// DriveReady call. DriveIdle means no Ready was available and no work occurred.
type DriveKind uint8

const (
	DriveIdle DriveKind = iota
	DriveCaptured
	DrivePersisted
	DriveMessage
	DriveMessagesFinished
	DriveSnapshotFinished
	DriveEntry
	DriveNormalBatch
	DriveEntriesFinished
	DriveReadState
	DriveReadStatesFinished
	DriveAdvanced
)

// DriveResult reports one bounded synchronous Ready micro-step. ReadOutcomes
// is present only for DriveReadStatesFinished; ownership of the slice and its
// detached contexts transfers to the caller.
type DriveResult struct {
	Kind         DriveKind
	ReadyID      uint64
	ReadOutcomes []raftmodel.ReadOutcome
	Applied      AppliedBatch
	// ProposalCount and ProposalBytes report the normal proposals admitted
	// into the Ready captured by this result. They are detached diagnostics;
	// they are zero for every non-capture step.
	ProposalCount int
	ProposalBytes int64
}

// Progressed reports whether DriveReady performed one lifecycle operation.
func (result DriveResult) Progressed() bool { return result.Kind != DriveIdle }

// RuntimeStatus is a detached allocation-free control-plane view. It is
// evidence only; serving authority still requires topology ownership fences.
type RuntimeStatus struct {
	MemberID          uint64
	LeaderID          uint64
	Term              uint64
	Commit            uint64
	Applied           uint64
	CheckpointApplied uint64
	LeadTransferee    uint64
	RaftState         raft.StateType
	// CommitClock is the replicated commit clock at Applied.
	CommitClock hlc.Timestamp
	// ClosedTimestamp is the replicated closed timestamp at Applied.
	ClosedTimestamp hlc.Timestamp
}

// Runtime exclusively owns one exact WAL, bound SQL database, opaque apply
// claim, and synchronous Raft Node. It is deliberately not safe for concurrent
// use; a single scheduler must serialize every method.
//
// Runtime is a non-serving kernel. Proposal success means only local core
// admission. It does not certify leadership, commit, apply, or a client result.
type Runtime struct {
	// memory is the node ledger this group's baseline and inflight proposal
	// buffers are reserved against, from construction until Close completes.
	memory                 *nodemem.Ledger
	memoryBaseGrant        int64
	proposalMemoryReserved int64
	wal                    *raftstore.Store
	stable                 runtimeStableStore
	database               *sqldriver.Database
	apply                  *sqldriver.ReplicatedApply
	node                   *raftmodel.Node
	identity               RuntimeIdentity
	walGeneration          *walGenerationDriver
	nodeCheckpoint         *nodeCheckpointDriver
	schemaWALResume        *WALGenerationDriverOptions
	pipelined              *pipelinedRuntime
	nodePersistence        *NodeRuntimePersistence

	proposalBatchEntries   int
	proposalBatchBytes     int64
	promotionScan          durablePromotionScan
	configurationReplay    *runtimeConfigurationReplay
	authority              *runtimeAuthority
	leaderTransfer         *leaderTransferState
	leaderTransferSequence uint64
	leaderTransferOutcome  LeaderTransferOutcome
	leaderTransferStats    LeaderTransferStats
	leaderTransferHandoff  leaderTransferHandoff
	transferEvidence       transferEvidence
	failure                error
	state                  runtimeLifecycleState

	// transferRoundHoldoff (authority clock, in transferRoundHoldoffTerm) and
	// transferRoundHoldoffTicks keep read-authority rounds from starting after
	// a canceled or an aborted transfer; see transferRoundsHeld.
	transferRoundHoldoff      time.Duration
	transferRoundHoldoffTerm  uint64
	transferRoundHoldoffTicks uint32

	// applyGate excludes the lane from the SQL apply owner while a WAL
	// maintenance worker holds (or is about to take) its lock. Only the lane
	// closes it; the capture worker reopens it when its seal releases the
	// lock, and the lane reopens it when a settlement completes. Every lane
	// path into apply checks it with one atomic load.
	applyGate atomic.Bool
	// walFrozen marks the settlement window: Raft reads a frozen view, the
	// append lane holds persistence, and the lane does not touch the store.
	walFrozen bool
	// gated caches the published values reported while applyGate is closed.
	gated struct {
		checkpointApplied uint64
		epochs            [6]uint64
		epochsOK          bool
	}
}

type runtimeLifecycleState uint8

const (
	runtimeActive runtimeLifecycleState = iota
	runtimeSchemaQuiesced
	runtimeStopping
	runtimeClosed
)

func (s runtimeLifecycleState) isStoppingOrClosed() bool {
	return s >= runtimeStopping
}

type runtimeStableStore interface {
	raftmodel.StableStore
	LogBounds() (last, commit uint64, err error)
}

// Identity returns a detached immutable Runtime identity.
func (runtime *Runtime) Identity() RuntimeIdentity {
	if runtime == nil {
		return RuntimeIdentity{}
	}
	result := runtime.identity
	result.Distribution = strings.Clone(result.Distribution)
	result.Shard = strings.Clone(result.Shard)
	return result
}

// Failure returns the stable terminal invariant failure, if any.
func (runtime *Runtime) Failure() error {
	if runtime == nil || runtime.state.isStoppingOrClosed() || runtime.node == nil {
		return ErrRuntimeClosed
	}
	if runtime.failure != nil {
		return runtime.failure
	}
	if runtime.node != nil && runtime.node.Phase() == raftmodel.PhaseFailed {
		return runtime.node.Failure()
	}
	return nil
}

func (runtime *Runtime) stableStore() runtimeStableStore {
	if runtime == nil {
		return nil
	}
	if runtime.stable != nil {
		return runtime.stable
	}
	return runtime.wal
}

func (runtime *Runtime) checkUsable() error {
	if runtime == nil || runtime.state.isStoppingOrClosed() || runtime.node == nil ||
		runtime.stableStore() == nil || runtime.apply == nil || runtime.database == nil {
		return ErrRuntimeClosed
	}
	if runtime.failure != nil {
		return runtime.failure
	}
	if runtime.node.Phase() == raftmodel.PhaseFailed {
		return runtime.fail(runtime.node.Failure())
	}
	return nil
}

// checkLeaderTransferUsable is the narrower lifecycle fence used by
// pre-admission cancellation. Cancellation only releases the in-memory guard;
// it does not inspect or mutate SQL state, so it remains valid while a Runtime
// is temporarily quiesced for a schema-generation swap.
func (runtime *Runtime) checkLeaderTransferUsable() error {
	if runtime == nil || runtime.state.isStoppingOrClosed() || runtime.node == nil ||
		runtime.stableStore() == nil {
		return ErrRuntimeClosed
	}
	if runtime.failure != nil {
		return runtime.failure
	}
	if runtime.node.Phase() == raftmodel.PhaseFailed {
		return runtime.fail(runtime.node.Failure())
	}
	return nil
}

// QuiesceSQLGeneration fences every later Runtime operation, proves the Raft
// node has no pending Ready/read/settlement work, and releases only the SQL
// generation. WAL, RawNode, member incarnation, and replication progress stay
// owned by Runtime for an exact target-generation install.
func (runtime *Runtime) QuiesceSQLGeneration() error {
	if runtime == nil || runtime.state != runtimeActive || runtime.failure != nil ||
		runtime.node == nil || runtime.stableStore() == nil || runtime.database == nil {
		return ErrSchemaGenerationSwap
	}
	runtime.refreshLeaderTransfer()
	if runtime.leaderTransfer != nil &&
		runtime.leaderTransfer.phase == leaderTransferRaftPending {
		// Once RawNode accepted the handoff, protocol status owns its terminal
		// edge. Do not remove SQL handles underneath that admitted lifecycle;
		// Host will retry quiescence after the transfer settles or times out.
		return ErrSchemaGenerationSwap
	}
	if runtime.apply != nil {
		if runtime.pipelined != nil && !runtime.pipelined.schemaSwapQuiescent() {
			return ErrSchemaGenerationSwap
		}
		if err := runtime.node.ReplaceStateMachine(runtime.apply); err != nil {
			return errors.Join(ErrSchemaGenerationSwap, err)
		}
		if driver := runtime.walGeneration; driver != nil {
			if driver.settling() {
				return ErrSchemaGenerationSwap
			}
			runtime.stopWALGeneration()
			resume := &WALGenerationDriverOptions{
				IntervalTicks: driver.interval, Key: driver.key, OnError: driver.onError,
			}
			resume.Key.Wrapped = append([]byte(nil), driver.key.Wrapped...)
			runtime.schemaWALResume = resume
			clear(driver.key.Material[:])
			clear(driver.key.Wrapped)
			runtime.walGeneration = nil
		}
		// A node checkpoint can still retain the old apply handle after Raft
		// becomes idle. Drain that group's capture/submission before closing SQL;
		// the shared coordinator stays alive for every other group and the target.
		if err := runtime.nodeCheckpoint.stopAndWait(runtime.nodePersistence); err != nil {
			return errors.Join(ErrSchemaGenerationSwap, err)
		}
		if err := runtime.apply.Close(); err != nil {
			return errors.Join(ErrSchemaGenerationSwap, err)
		}
		runtime.apply = nil
	}
	if err := runtime.database.Close(); err != nil {
		return errors.Join(ErrSchemaGenerationSwap, err)
	}
	runtime.database = nil
	runtime.state = runtimeSchemaQuiesced
	return nil
}

func (runtime *Runtime) ObserveSchemaTransition(command []byte) (uint64, bool, error) {
	if err := runtime.checkUsable(); err != nil {
		return 0, false, err
	}
	if runtime.applyGate.Load() {
		return 0, false, ErrWALMaintenanceInProgress
	}
	return runtime.apply.ObserveReplicatedSchemaTransition(command)
}

// InstallSQLGeneration atomically replaces the quiesced local state-machine
// handle at the identical durable Raft publication. The exact catalog and
// apply identities are checked before Node publication; failure leaves Runtime
// quiesced and serving-fenced for a retry or process recovery.
func (runtime *Runtime) InstallSQLGeneration(
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	if runtime == nil || runtime.state != runtimeSchemaQuiesced || runtime.failure != nil ||
		runtime.node == nil || runtime.stableStore() == nil ||
		runtime.apply != nil || runtime.database != nil || database == nil || apply == nil {
		return ErrSchemaGenerationSwap
	}
	runtime.refreshLeaderTransfer()
	if runtime.leaderTransfer != nil {
		// A quiesced SQL generation cannot be installed underneath either a
		// pre-admission guard or an admitted RawNode handoff. The owner must
		// cancel the former; the latter must first settle at a protocol edge.
		return ErrSchemaGenerationSwap
	}
	if _, err := database.RequireReplicatedShardStore(expectedSQL); err != nil {
		return errors.Join(ErrSchemaGenerationSwap, err)
	}
	actualApply, err := apply.Identity()
	if err != nil || !actualApply.Equal(expectedApply) {
		return errors.Join(ErrSchemaGenerationSwap, err)
	}
	manifest, err := apply.RangeSplitRelationManifestDigest()
	if err != nil || manifest == ([32]byte{}) {
		return errors.Join(ErrSchemaGenerationSwap, err)
	}
	if err = runtime.node.ReplaceStateMachine(apply); err != nil {
		return errors.Join(ErrSchemaGenerationSwap, err)
	}
	// A task the fenced source deferred resumes at its exact entry under the
	// target, which ReplaceStateMachine proved publishes the same cut.
	runtime.pipelined.releaseApplyHold()
	runtime.database = database
	runtime.apply = apply
	runtime.identity.RelationManifestDigest = manifest
	runtime.state = runtimeActive
	if runtime.schemaWALResume != nil {
		runtime.walGeneration = newWALGenerationDriver(*runtime.schemaWALResume)
		clear(runtime.schemaWALResume.Key.Material[:])
		clear(runtime.schemaWALResume.Key.Wrapped)
		runtime.schemaWALResume = nil
	}
	return nil
}

func (runtime *Runtime) fail(cause error) error {
	if cause == nil {
		cause = errors.New("unknown terminal failure")
	}
	runtime.proposalBatchEntries = 0
	runtime.proposalBatchBytes = 0
	runtime.releaseProposalMemory()
	if runtime.failure == nil {
		runtime.failure = errors.Join(ErrRuntimeFailed, cause)
	}
	return runtime.failure
}

// Publication returns a detached view of the atomically published apply cut.
// It is diagnostic/control evidence, not a leader or range-ownership proof.
func (runtime *Runtime) Publication() (raftmodel.Publication, error) {
	if err := runtime.checkUsable(); err != nil {
		return raftmodel.Publication{}, err
	}
	return runtime.node.Published(), nil
}

// SnapshotState returns the complete coherent durable state paired with a
// short-lived read snapshot. It is control-plane evidence for certified
// learner installation; callers do not receive table handles or serving
// authority.
func (runtime *Runtime) SnapshotState() (replicatedstate.State, error) {
	if err := runtime.checkApplyReadable(); err != nil {
		return replicatedstate.State{}, err
	}
	cut, err := runtime.apply.SnapshotArtifactCut()
	if err != nil {
		return replicatedstate.State{}, err
	}
	state := cut.State()
	if closeErr := cut.Close(); closeErr != nil {
		return replicatedstate.State{}, closeErr
	}
	return state, nil
}

// SnapshotAuthorizationFence returns the fixed-width durable publication
// metadata needed by serving authorization without acquiring a table
// snapshot or scanning the hidden state image. Pending result settlement stays
// a hard fence: a published apply cannot authorize a new serving generation
// until its original result has been settled.
func (runtime *Runtime) SnapshotAuthorizationFence() (replicatedstate.SnapshotFence, error) {
	if err := runtime.checkApplyReadable(); err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	return runtime.apply.SnapshotAuthorizationFence()
}

// PublishedLogicalEpochs returns the applied command epochs. It does not
// acquire a table snapshot and does not wait for result settlement.
func (runtime *Runtime) PublishedLogicalEpochs() (policy, protection, ownership, schema, routing, generation uint64, ok bool) {
	if runtime == nil || runtime.apply == nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	if runtime.applyGate.Load() {
		// Apply is excluded, so the values cached when the gate closed are
		// exactly the published ones.
		e := runtime.gated.epochs
		return e[0], e[1], e[2], e[3], e[4], e[5], runtime.gated.epochsOK
	}
	return runtime.apply.PublishedLogicalEpochs()
}

// SnapshotBaseCertificate returns the exact immutable snapshot-base
// certificate sealed into the current WAL generation. It never synthesizes a
// certificate from live state: callers use the returned digest together with
// SnapshotState to reject a stale generation or unrelated base.
func (runtime *Runtime) SnapshotBaseCertificate() (replicatedstate.SnapshotBaseCertificate, error) {
	if err := runtime.checkNoPendingSettlement(); err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	if runtime.walFrozen {
		// The store is mid-activation on a maintenance worker.
		return replicatedstate.SnapshotBaseCertificate{}, raftstore.ErrGenerationActivationPending
	}
	snapshot, err := runtime.stableStore().Snapshot()
	if err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	return replicatedstate.OpenSnapshotBase(snapshot)
}

// BindEntryClock makes clock the source of every entry stamp this Runtime
// assigns as leader. It must run on the Runtime's owner before or between
// proposals; a nil clock is ignored.
func (runtime *Runtime) BindEntryClock(clock *hlc.Clock) {
	if runtime == nil || runtime.node == nil {
		return
	}
	runtime.node.BindEntryClock(clock)
}

// Status returns detached local Raft status without allocating the leader's
// complete progress map.
func (runtime *Runtime) Status() (RuntimeStatus, error) {
	if err := runtime.checkUsable(); err != nil {
		return RuntimeStatus{}, err
	}
	runtime.refreshLeaderTransfer()
	memberID, status := runtime.node.ScalarStatus()
	publishedApplied := runtime.node.PublishedApplied()
	checkpointApplied := runtime.checkpointAppliedForStatus()
	if status.Applied > publishedApplied || publishedApplied > status.Commit ||
		checkpointApplied > publishedApplied {
		return RuntimeStatus{}, runtime.fail(fmt.Errorf(
			"runtime status cuts are inconsistent: raw applied %d, published %d, checkpoint %d, commit %d",
			status.Applied, publishedApplied, checkpointApplied, status.Commit,
		))
	}
	return RuntimeStatus{
		MemberID: memberID, LeaderID: status.Lead, Term: status.Term,
		Commit: status.Commit, Applied: publishedApplied,
		CheckpointApplied: checkpointApplied,
		LeadTransferee:    status.LeadTransferee, RaftState: status.RaftState,
		CommitClock: runtime.node.CommitClock(), ClosedTimestamp: runtime.node.ClosedTimestamp(),
	}, nil
}

// StatusReadOnly returns the same detached status as Status without mutating
// Runtime state. ok is false when a leader transfer guard is present and must
// be refreshed under the exclusive owner lock.
func (runtime *Runtime) StatusReadOnly() (RuntimeStatus, bool, error) {
	if err := runtime.checkUsable(); err != nil {
		return RuntimeStatus{}, true, err
	}
	if runtime.leaderTransfer != nil {
		return RuntimeStatus{}, false, nil
	}
	memberID, status := runtime.node.ScalarStatus()
	publishedApplied := runtime.node.PublishedApplied()
	checkpointApplied := runtime.checkpointAppliedForStatus()
	if status.Applied > publishedApplied || publishedApplied > status.Commit ||
		checkpointApplied > publishedApplied {
		return RuntimeStatus{}, false, nil
	}
	return RuntimeStatus{
		MemberID: memberID, LeaderID: status.Lead, Term: status.Term,
		Commit: status.Commit, Applied: publishedApplied,
		CheckpointApplied: checkpointApplied,
		LeadTransferee:    status.LeadTransferee, RaftState: status.RaftState,
		CommitClock: runtime.node.CommitClock(), ClosedTimestamp: runtime.node.ClosedTimestamp(),
	}, true, nil
}

// CommitMetrics returns the cumulative core-authority counters. Runtime and
// Node share the same serialized owner, so this adds no synchronization or
// allocation to the Raft hot path.
func (runtime *Runtime) CommitMetrics() raftmodel.CommitMetrics {
	if runtime == nil {
		return raftmodel.CommitMetrics{}
	}
	return runtime.node.CommitMetrics()
}

// WALRetentionInput returns the certificate-backed contiguous apply cut. The
// current append-only store uses it only as qualification evidence; a future
// compactor must additionally prove the exact term, configuration, member
// lineage, certificate witness, and retained suffix before deleting anything.
func (runtime *Runtime) WALRetentionInput() (uint64, error) {
	if err := runtime.checkApplyReadable(); err != nil {
		return 0, err
	}
	checkpoint := runtime.apply.CheckpointAppliedIndex()
	applied := runtime.apply.Applied()
	if checkpoint > applied {
		return 0, runtime.fail(fmt.Errorf(
			"%w: checkpoint applied %d exceeds visible applied %d",
			ErrRuntimeFailed, checkpoint, applied,
		))
	}
	return checkpoint, nil
}

// checkApplyReadable fences control-plane reads of the SQL apply owner: a
// pending result settlement, or a WAL maintenance worker holding the owner.
func (runtime *Runtime) checkApplyReadable() error {
	if err := runtime.checkNoPendingSettlement(); err != nil {
		return err
	}
	if runtime.applyGate.Load() {
		return ErrWALMaintenanceInProgress
	}
	return nil
}

// checkpointAppliedForStatus never enters the SQL apply owner while a
// maintenance worker holds it; the cached cut trails the live one by at most
// the seal in flight.
func (runtime *Runtime) checkpointAppliedForStatus() uint64 {
	if runtime.applyGate.Load() {
		return runtime.gated.checkpointApplied
	}
	return runtime.apply.CheckpointAppliedIndex()
}

// Progress returns one allocation-free detached follower progress record from
// a local leader.
func (runtime *Runtime) Progress(memberID uint64) (raftmodel.MemberProgress, bool, error) {
	if err := runtime.checkUsable(); err != nil {
		return raftmodel.MemberProgress{}, false, err
	}
	progress, found := runtime.node.Progress(memberID)
	return progress, found, nil
}

// Close monotonically retires the Runtime in apply, database, WAL order and
// returns any joined teardown errors.
func (runtime *Runtime) Close() error {
	if runtime == nil || runtime.state == runtimeClosed {
		return nil
	}
	if _, pending := runtime.pendingAppliedResults(); pending && runtime.failure == nil {
		return ErrResultSettlementPending
	}
	runtime.state = runtimeStopping
	runtime.invalidateAuthority()
	if runtime.configurationReplay != nil {
		runtime.configurationReplay.closed.Store(true)
	}
	var checkpointErr error
	if runtime.pipelined != nil {
		runtime.pipelined.stopAppendWorker()
		if runtime.nodePersistence != nil {
			runtime.nodePersistence.sequencer.SetWakeFor(&runtime.nodePersistence.cell, nil)
		}
		runtime.pipelined = nil
	}
	if runtime.nodeCheckpoint != nil {
		checkpointErr = runtime.nodeCheckpoint.stopAndWait(runtime.nodePersistence)
		if runtime.nodePersistence != nil {
			runtime.nodePersistence.sequencer.SetWakeFor(&runtime.nodePersistence.checkpoint, nil)
		}
		runtime.nodeCheckpoint = nil
	}
	if runtime.walGeneration != nil {
		runtime.stopWALGeneration()
		clear(runtime.walGeneration.key.Material[:])
		clear(runtime.walGeneration.key.Wrapped)
		runtime.walGeneration = nil
	}
	if runtime.schemaWALResume != nil {
		clear(runtime.schemaWALResume.Key.Material[:])
		clear(runtime.schemaWALResume.Key.Wrapped)
		runtime.schemaWALResume = nil
	}
	runtime.node = nil
	var closeErr error
	if runtime.apply != nil {
		if err := runtime.apply.Close(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
		runtime.apply = nil
	}
	if runtime.database != nil {
		if err := runtime.database.Close(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
		runtime.database = nil
	}
	if runtime.wal != nil {
		if err := runtime.wal.Close(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
		runtime.wal = nil
	}
	runtime.stable = nil
	runtime.nodePersistence = nil
	runtime.state = runtimeClosed
	if runtime.memory != nil {
		runtime.releaseProposalMemory()
		runtime.memory.Raft.Release(runtime.memoryBaseGrant)
		runtime.memoryBaseGrant = 0
		runtime.memory = nil
	}
	return errors.Join(checkpointErr, closeErr)
}
