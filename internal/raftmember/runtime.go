package raftmember

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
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

// DurablePromotionProof identifies one canonical unapplied promotion entry in
// the retained durable log. It grants no Raft role by itself; authenticated
// transport consumes it only as a narrow election-liveness witness.
type DurablePromotionProof struct {
	Version             uint64
	TargetMember        uint64
	AuthorizationDigest [MembershipTransitionDigestBytes]byte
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

// AppliedBatch is the exact atomically published normal-entry range offered to
// a settlement sink. Entry data and the final ConfState are borrowed until the
// next DriveReady call. A sink must not mutate or retain borrowed values.
type AppliedBatch struct {
	normal raftmodel.AppliedNormalBatch
	apply  *sqldriver.ReplicatedApply
	source AppliedBatchSource
}

// AppliedBatchCompletionWorkspace owns one reusable exact completion cut for a
// serialized AppliedBatch settlement. The zero value is ready for use. It is
// single-consumer, must not be copied, and retains only bounded snapshot
// scratch between batches.
type AppliedBatchCompletionWorkspace struct {
	apply  sqldriver.CompletionLookupWorkspace
	owner  *sqldriver.ReplicatedApply
	source AppliedBatchSource
	direct bool
}

// AppliedBatchSource is the fixed identity of one applied Ready interval.
// ReadyID is scoped by the exact local member store and Node incarnation.
type AppliedBatchSource struct {
	// Group is the exact GroupKey of the Runtime that published the interval.
	Group                GroupKey
	AllocationGeneration uint64
	MemberID             uint64
	StoreID              [16]byte
	NodeIncarnation      uint64
	ReadyID              uint64
	FirstIndex           uint64
	LastIndex            uint64
	FinalDataChainDigest [32]byte
}

// Owner returns the exact Runtime identity that published this interval.
func (source AppliedBatchSource) Owner() AppliedSourceOwner {
	return AppliedSourceOwner{
		Group: source.Group, AllocationGeneration: source.AllocationGeneration,
		MemberID: source.MemberID, StoreID: source.StoreID,
		NodeIncarnation: source.NodeIncarnation,
	}
}

// Len returns the number of applied normal entries awaiting settlement.
func (batch AppliedBatch) Len() int { return batch.normal.Len() }

// Group returns the exact logical group whose entries were published.
func (batch AppliedBatch) Group() GroupKey { return batch.source.Group }

// Source returns the exact local member and applied Ready interval.
func (batch AppliedBatch) Source() AppliedBatchSource { return batch.source }

// ReadyID identifies the Ready containing the applied range.
func (batch AppliedBatch) ReadyID() uint64 { return batch.normal.ReadyID() }

// FirstIndex returns the first applied index, or zero for an empty value.
func (batch AppliedBatch) FirstIndex() uint64 { return batch.normal.FirstIndex() }

// LastIndex returns the final applied index, or zero for an empty value.
func (batch AppliedBatch) LastIndex() uint64 { return batch.normal.LastIndex() }

// Entry returns one borrowed normal-entry input.
func (batch AppliedBatch) Entry(index int) (raftmodel.NormalApply, bool) {
	return batch.normal.Entry(index)
}

// Refusal returns the optional advisory MutationRefusal bytes recorded for
// entry index during apply.
func (batch AppliedBatch) Refusal(index int) ([]byte, bool) {
	return batch.normal.Refusal(index)
}

// ReturnDocs returns the optional encoded ReturnDocs frame recorded for entry
// index during apply.
func (batch AppliedBatch) ReturnDocs(index int) ([]byte, bool) {
	return batch.normal.ReturnDocs(index)
}

// FinalPublication returns the sole reader-visible publication for the range.
// Its ConfState is borrowed and immutable.
func (batch AppliedBatch) FinalPublication() raftmodel.Publication {
	return batch.normal.FinalPublication()
}

// LookupCompletion resolves the owned deterministic completion for one
// nonempty command. hasCommand is false for an empty Raft no-op. The lookup is
// intentionally performed only when a serving settlement sink needs it.
func (batch AppliedBatch) LookupCompletion(
	index int,
) (lookup replicatedstate.CompletionLookup, hasCommand bool, err error) {
	entry, ok := batch.normal.Entry(index)
	if !ok {
		return replicatedstate.CompletionLookup{}, false, errors.New("raftmember: applied result index out of range")
	}
	if len(entry.Data) == 0 {
		return replicatedstate.CompletionLookup{}, false, nil
	}
	if batch.apply == nil {
		return replicatedstate.CompletionLookup{}, true, ErrRuntimeClosed
	}
	if completion, ok := batch.normal.Completion(index); ok {
		lookup, err = lookupOriginalCompletion(entry, completion, nil, false)
		return lookup, true, err
	}
	lookup, err = batch.apply.LookupCompletion(entry.Data)
	return lookup, true, err
}

// LookupCompletionInto is LookupCompletion with caller-owned result storage.
func (batch AppliedBatch) LookupCompletionInto(
	index int,
	dst []byte,
) (lookup replicatedstate.CompletionLookup, hasCommand bool, err error) {
	entry, ok := batch.normal.Entry(index)
	if !ok {
		return replicatedstate.CompletionLookup{}, false, errors.New("raftmember: applied result index out of range")
	}
	if len(entry.Data) == 0 {
		return replicatedstate.CompletionLookup{}, false, nil
	}
	if batch.apply == nil {
		return replicatedstate.CompletionLookup{}, true, ErrRuntimeClosed
	}
	if completion, ok := batch.normal.Completion(index); ok {
		lookup, err = lookupOriginalCompletion(entry, completion, dst, true)
		return lookup, true, err
	}
	lookup, err = batch.apply.LookupCompletionInto(entry.Data, dst)
	return lookup, true, err
}

// BeginCompletionLookup captures one exact durable cut for every completion
// lookup subsequently made through workspace for this AppliedBatch.
func (batch AppliedBatch) BeginCompletionLookup(
	workspace *AppliedBatchCompletionWorkspace,
) error {
	if batch.apply == nil {
		return ErrRuntimeClosed
	}
	if workspace == nil || workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	if batch.normal.HasCompletionForEveryCommand() {
		workspace.owner = batch.apply
		workspace.source = batch.source
		workspace.direct = true
		return nil
	}
	if err := batch.apply.BeginCompletionLookupBatch(
		&workspace.apply, batch.FinalPublication(),
	); err != nil {
		return err
	}
	workspace.owner = batch.apply
	workspace.source = batch.source
	workspace.direct = false
	return nil
}

// LookupCompletionIntoWorkspace is LookupCompletionInto through the exact cut
// captured by BeginCompletionLookup.
func (batch AppliedBatch) LookupCompletionIntoWorkspace(
	workspace *AppliedBatchCompletionWorkspace,
	index int,
	dst []byte,
) (lookup replicatedstate.CompletionLookup, hasCommand bool, err error) {
	if workspace == nil || workspace.owner != batch.apply || workspace.source != batch.source {
		return replicatedstate.CompletionLookup{}, false, replicatedstate.ErrCompletionWorkspaceBusy
	}
	entry, ok := batch.normal.Entry(index)
	if !ok {
		return replicatedstate.CompletionLookup{}, false, errors.New("raftmember: applied result index out of range")
	}
	if len(entry.Data) == 0 {
		return replicatedstate.CompletionLookup{}, false, nil
	}
	if completion, ok := batch.normal.Completion(index); ok {
		lookup, err = lookupOriginalCompletion(entry, completion, dst, true)
		return lookup, true, err
	}
	lookup, err = batch.apply.LookupCompletionIntoWorkspace(&workspace.apply, entry.Data, dst)
	return lookup, true, err
}

// Original results belong to the pending settlement token, not the current
// storage cut. Copy out so sinks cannot mutate a later settlement retry.
func lookupOriginalCompletion(
	entry raftmodel.NormalApply, completion, dst []byte, into bool,
) (replicatedstate.CompletionLookup, error) {
	command, err := replication.OpenCommand(entry.Data)
	if err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	if into && (cap(dst) < replicatedstate.MaxCompletionEnvelopeBytes || cap(dst) < len(completion)) {
		return replicatedstate.CompletionLookup{}, replicatedstate.ErrCompletionBufferSmall
	}
	return replicatedstate.CompletionLookup{
		Key:   replicatedstate.SessionKey(command.AuthorityClass, command.Tenant, command.ClientID),
		Bytes: append(dst[:0], completion...), AppliedSequence: entry.Meta.Index,
	}, nil
}

// EndCompletionLookup releases the exact durable cut. The workspace remains
// warm for a later AppliedBatch.
func (batch AppliedBatch) EndCompletionLookup(
	workspace *AppliedBatchCompletionWorkspace,
) error {
	if workspace == nil || workspace.owner != batch.apply || workspace.source != batch.source {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	workspace.owner = nil
	workspace.source = AppliedBatchSource{}
	if workspace.direct {
		workspace.direct = false
		return nil
	}
	return batch.apply.EndCompletionLookupBatch(&workspace.apply)
}

// Release drops every inactive reusable snapshot buffer retained by workspace.
func (workspace *AppliedBatchCompletionWorkspace) Release() error {
	if workspace == nil {
		return nil
	}
	if workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	workspace.source = AppliedBatchSource{}
	workspace.direct = false
	return workspace.apply.Release()
}

// ResultSettlementSink runs synchronously after apply publication and before
// read-state release or Ready advancement. A sink must not retain borrowed
// values or re-enter the Runtime. Returning an error is terminal unless it was
// produced by RetryResultSettlement. A retry receives the identical source and
// range, so every sink must be idempotent.
type ResultSettlementSink func(AppliedBatch) error

type retryableResultSettlement struct {
	cause error
}

func (failure retryableResultSettlement) Error() string {
	return failure.cause.Error()
}

func (failure retryableResultSettlement) Unwrap() []error {
	return []error{ErrRetryableResultSettlement, failure.cause}
}

// RetryResultSettlement marks a sink failure whose side effects may be
// outcome-unknown and whose identical source and range must be retried.
func RetryResultSettlement(cause error) error {
	if cause == nil {
		cause = errors.New("unspecified retryable settlement failure")
	}
	return retryableResultSettlement{cause: cause}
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

// LeaderTransferGuard is an opaque, single-use preparation capability for a
// leadership handoff. It binds the target to this exact Runtime incarnation,
// current Raft term, and a monotonic owner sequence. A guard does not imply
// that RawNode accepted the transfer or that leadership has moved.
//
// The fields intentionally remain private. Callers may retain and pass the
// value between PrepareLeaderTransfer, CheckLeaderTransferReady,
// TransferLeader, and CancelLeaderTransfer, but cannot manufacture a valid
// capability for another Runtime or term.
type LeaderTransferGuard struct {
	group           GroupKey
	instance        *Runtime
	memberID        uint64
	nodeIncarnation uint64
	term            uint64
	target          uint64
	sequence        uint64
}

type leaderTransferPhase uint8

const (
	leaderTransferDraining leaderTransferPhase = iota + 1
	leaderTransferRaftPending
)

type leaderTransferState struct {
	guard LeaderTransferGuard
	phase leaderTransferPhase
	// pendingTicks counts leader ticks since RawNode admitted the transfer.
	pendingTicks uint32
	// authorityRefused records that readiness was refused at least once by
	// a live read-authority promise or an unproven target; see
	// holdRoundsForCanceledTransfer.
	authorityRefused bool
}

// Progressed reports whether DriveReady performed one lifecycle operation.
func (result DriveResult) Progressed() bool { return result.Kind != DriveIdle }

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

type durablePromotionScan struct {
	applied uint64
	last    uint64
	commit  uint64
	target  uint64
	proof   DurablePromotionProof
	found   bool
	valid   bool
}

// AdoptRuntime constructs the sole synchronous owner of wal, database, and
// apply. Read-only qualification failures leave ownership with the caller. Once
// BeginIncarnation is attempted, ownership transfers to the returned Runtime;
// if setup then fails, AdoptRuntime closes all three handles. A nonnil Runtime
// is returned with the joined error only when that cleanup needs a retry.
//
// The caller must already exclusively own the three handles and must not use
// them concurrently with this call or after a successful ownership transfer.
func AdoptRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
) (*Runtime, error) {
	return adoptRuntime(wal, database, apply, 0, false)
}

// AdoptPipelinedRuntime constructs the production commit path backed by
// upstream Raft's ordered asynchronous append/apply protocol. The Runtime
// remains single-owner; only WAL I/O executes on its dedicated append lane.
func AdoptPipelinedRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
) (*Runtime, error) {
	return adoptRuntime(wal, database, apply, 0, true)
}

// AdoptStagedRuntime adopts one preplanned learner incarnation. The first
// attempt mints expected; an exact retry may reclaim it only through the WAL's
// pristine-incarnation proof. It never silently advances to expected+1.
func AdoptStagedRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expected uint64,
) (*Runtime, error) {
	if expected == 0 {
		return nil, ErrRuntimeOwnership
	}
	return adoptRuntime(wal, database, apply, expected, false)
}

// AdoptPipelinedStagedRuntime is the asynchronous-storage counterpart of
// AdoptStagedRuntime for a preplanned learner incarnation.
func AdoptPipelinedStagedRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expected uint64,
) (*Runtime, error) {
	if expected == 0 {
		return nil, ErrRuntimeOwnership
	}
	return adoptRuntime(wal, database, apply, expected, true)
}

// AdoptNodeRuntime constructs one pipelined member on the node-wide log. The
// caller must durably allocate the group's node incarnation and bind
// persistence before adoption. The Runtime owns database and apply after the
// SQL ownership claim, but the node store and its device sequencer remain
// node-level resources owned by the caller.
func AdoptNodeRuntime(
	persistence *NodeRuntimePersistence,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
) (*Runtime, error) {
	if persistence == nil || persistence.stable == nil || persistence.sequencer == nil ||
		database == nil || apply == nil || persistence.incarnation == 0 {
		return nil, ErrRuntimeOwnership
	}
	group := persistence.stable
	if err := ValidateNodeApplyCapacity(group, apply); err != nil {
		return nil, err
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return nil, err
	}
	identity, err := runtimeIdentityFromNodeGroup(group, profile)
	if err != nil {
		return nil, err
	}
	descriptor, err := group.Descriptor()
	if err != nil || descriptor.LogKey != persistence.group || descriptor.MemberID != identity.MemberID {
		return nil, ErrNodePersistenceBinding
	}
	incarnation, err := group.NodeIncarnation()
	if err != nil || incarnation != persistence.incarnation {
		return nil, ErrNodePersistenceBinding
	}
	if err = apply.ClaimRuntimeOwnership(database); err != nil {
		return nil, fmt.Errorf("%w: claim SQL apply ownership: %w", ErrRuntimeOwnership, err)
	}
	runtime := &Runtime{
		stable: group, database: database, apply: apply, nodePersistence: persistence,
		identity: identity,
	}
	runtime.node, err = raftmodel.NewPipelinedNodeWithOptions(
		identity.MemberID, incarnation, group, apply,
		raftmodel.NodeOptions{ElectionGate: runtime.authorityElectionGate},
	)
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: construct node: %w", err))
	}
	if err = runtime.node.BindMembershipTransitionContext(); err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: bind membership transition context: %w", err))
	}
	runtime.pipelined, err = newPipelinedRuntime(runtime)
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: construct node append lane: %w", err))
	}
	runtime.reportRaftMemory()
	return runtime, nil
}

// reportRaftMemory reserves this group's baseline raftmodel.GroupBaseBytes
// from the installed node ledger until Close completes. ReserveAtLeast ensures
// opening committed groups on restart never fails, while recording oversubscription
// and enforcing dynamic inflight proposal reservations against ShareRaft.
func (runtime *Runtime) reportRaftMemory() {
	if ledger := nodemem.Installed(); ledger != nil {
		grant, err := ledger.Raft.ReserveAtLeast(raftmodel.GroupBaseBytes, raftmodel.GroupBaseBytes)
		if err == nil {
			runtime.memory = ledger
			runtime.memoryBaseGrant = grant
		}
	}
}

func (runtime *Runtime) reserveProposalMemory(n int64) error {
	if runtime.memory == nil || n <= 0 {
		return nil
	}
	if !runtime.memory.Raft.TryReserve(n) {
		return nodemem.ErrRaftMemory
	}
	runtime.proposalMemoryReserved += n
	return nil
}

func (runtime *Runtime) releaseProposalMemory() {
	if runtime.memory != nil && runtime.proposalMemoryReserved > 0 {
		runtime.memory.Raft.Release(runtime.proposalMemoryReserved)
		runtime.proposalMemoryReserved = 0
	}
}

// RuntimeIdentityFromNodeGroup returns the exact portable member identity that
// a bound apply claim may adopt from the node-wide log.
func RuntimeIdentityFromNodeGroup(
	group *raftstore.GroupView,
	apply *sqldriver.ReplicatedApply,
) (RuntimeIdentity, error) {
	if apply == nil {
		return RuntimeIdentity{}, sqldriver.ErrReplicatedApplyClosed
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return RuntimeIdentity{}, err
	}
	return runtimeIdentityFromNodeGroup(group, profile)
}

func runtimeIdentityFromNodeGroup(
	group *raftstore.GroupView,
	profile sqldriver.ReplicatedApplyCapacityProfile,
) (RuntimeIdentity, error) {
	binding, err := BindingFromNodeGroup(group, profile.Binding.Authority)
	if err != nil {
		return RuntimeIdentity{}, err
	}
	if binding != profile.Binding {
		return RuntimeIdentity{}, ErrBindingMismatch
	}
	incarnation, err := group.NodeIncarnation()
	if err != nil || incarnation == 0 {
		return RuntimeIdentity{}, errors.Join(ErrRuntimeOwnership, err)
	}
	return RuntimeIdentity{
		Group: GroupKey{
			ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
			TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
			ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
		},
		Distribution: strings.Clone(binding.Distribution), Shard: strings.Clone(binding.Shard),
		AllocationGeneration: binding.AllocationGeneration, MemberID: binding.MemberID,
		StoreID: binding.StoreID, NodeIncarnation: incarnation,
		RelationManifestDigest: profile.RelationManifestDigest,
	}, nil
}

func adoptRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expected uint64,
	pipelined bool,
) (*Runtime, error) {
	if wal == nil || database == nil || apply == nil {
		return nil, ErrRuntimeOwnership
	}
	if err := ValidateImmutableBaseApplyCapacity(wal, apply); err != nil {
		return nil, err
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return nil, err
	}
	liveBinding, err := BindingFromWAL(wal, profile.Binding.Authority)
	if err != nil {
		return nil, err
	}
	if liveBinding != profile.Binding {
		return nil, ErrBindingMismatch
	}
	current := wal.CurrentIncarnation()
	resume := expected != 0 && current == expected
	if expected != 0 && !resume && (current == ^uint64(0) || current+1 != expected) {
		return nil, ErrRuntimeOwnership
	}
	// This is the ownership transfer point. It atomically retires the public SQL
	// connector so no session can race incarnation minting or Node construction.
	if err := apply.ClaimRuntimeOwnership(database); err != nil {
		return nil, fmt.Errorf("%w: claim SQL apply ownership: %w", ErrRuntimeOwnership, err)
	}

	sealed := wal.Identity()
	runtime := &Runtime{
		wal: wal, stable: wal, database: database, apply: apply,
		identity: RuntimeIdentity{
			Group: GroupKey{
				ClusterID: sealed.ClusterID, ClusterIncarnation: sealed.ClusterIncarnation,
				TopologyRecoveryEpoch: wal.TopologyRecoveryEpoch(),
				ShardIncarnation:      sealed.ShardIncarnation,
				GroupID:               sealed.GroupID,
			},
			Distribution: strings.Clone(sealed.Distribution),
			Shard:        strings.Clone(sealed.Shard), AllocationGeneration: sealed.AllocationGeneration,
			MemberID: sealed.MemberID, StoreID: sealed.StoreID,
			RelationManifestDigest: profile.RelationManifestDigest,
		},
	}
	var incarnation uint64
	if resume {
		err = wal.ResumePristineIncarnation(expected)
		incarnation = expected
	} else {
		incarnation, err = wal.BeginIncarnation()
		if err == nil && expected != 0 && incarnation != expected {
			err = ErrRuntimeOwnership
		}
	}
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: begin incarnation: %w", err))
	}
	runtime.identity.NodeIncarnation = incarnation
	if pipelined {
		runtime.node, err = raftmodel.NewPipelinedNodeWithOptions(
			sealed.MemberID, incarnation, wal, apply,
			raftmodel.NodeOptions{ElectionGate: runtime.authorityElectionGate},
		)
	} else {
		runtime.node, err = raftmodel.NewNodeWithOptions(
			sealed.MemberID, incarnation, wal, apply,
			raftmodel.NodeOptions{ElectionGate: runtime.authorityElectionGate},
		)
	}
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: construct node: %w", err))
	}
	if err = runtime.node.BindMembershipTransitionContext(); err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: bind membership transition context: %w", err))
	}
	if pipelined {
		runtime.pipelined, err = newPipelinedRuntime(runtime)
		if err != nil {
			return runtime.abortAdoption(fmt.Errorf("raftmember: construct append lane: %w", err))
		}
	}
	runtime.reportRaftMemory()
	return runtime, nil
}

func (runtime *Runtime) abortAdoption(setupErr error) (*Runtime, error) {
	closeErr := runtime.Close()
	if closeErr == nil {
		return nil, setupErr
	}
	return runtime, errors.Join(setupErr, closeErr)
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

func (runtime *Runtime) checkNoPendingSettlement() error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if _, pending := runtime.pendingAppliedResults(); pending {
		return ErrResultSettlementPending
	}
	return nil
}

func (runtime *Runtime) requireEmptyInputWindow() error {
	if err := runtime.checkNoPendingSettlement(); err != nil {
		return err
	}
	if runtime.node.Phase() != raftmodel.PhaseIdle || runtime.pipelined.applyBetweenTasks() {
		return fmt.Errorf("raftmember: drain captured Ready before protocol input: %w", raftmodel.ErrReadyPending)
	}
	hasReady, err := runtime.node.HasReady()
	if err != nil {
		return err
	}
	if hasReady {
		return fmt.Errorf("raftmember: capture and drain Ready before protocol input: %w", raftmodel.ErrReadyPending)
	}
	return nil
}

// NormalProposalWindow reports the remaining capacity in the current
// uncaptured normal-proposal batch. It is a read-only owner-lane query: the
// caller must still serialize any subsequent proposal admission and Ready
// capture through Runtime. Open is true only while the Runtime is idle, has
// admitted at least one normal proposal, and both coalescing bounds retain
// room for another entry.
func (runtime *Runtime) NormalProposalWindow() (open bool, remainingEntries int, remainingBytes int64) {
	if runtime == nil || runtime.state.isStoppingOrClosed() || runtime.failure != nil ||
		runtime.node == nil || runtime.node.Phase() != raftmodel.PhaseIdle ||
		runtime.proposalBatchEntries <= 0 {
		return false, 0, 0
	}
	remainingEntries = raftmodel.MaxProposalBatchEntries - runtime.proposalBatchEntries
	remainingBytes = raftmodel.MaxProposalBatchBytes - runtime.proposalBatchBytes
	if remainingEntries < 0 {
		remainingEntries = 0
	}
	if remainingBytes < 0 {
		remainingBytes = 0
	}
	return remainingEntries > 0 && remainingBytes > 0, remainingEntries, remainingBytes
}

// Propose admits one already-encoded replicated command. Consecutive normal
// proposals may share one bounded uncaptured Ready window. The first proposal
// reserves worst-case WAL headroom; later proposals are admitted only while
// the entry and coalescing-byte limits still fit that same reservation. A first
// proposal above the coalescing target remains valid, but closes the batch.
// Every other protocol input remains an empty-window barrier. Nil means only
// that the local core accepted the proposal; it grants no serving or result
// claim.
func (runtime *Runtime) Propose(data []byte) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if runtime.applyGate.Load() {
		return ErrWALMaintenanceInProgress
	}
	dataBytes := int64(len(data))
	continuing := runtime.proposalBatchEntries != 0
	if continuing {
		if runtime.node.Phase() != raftmodel.PhaseIdle || runtime.pipelined.applyBetweenTasks() ||
			runtime.proposalBatchEntries >= raftmodel.MaxProposalBatchEntries ||
			runtime.proposalBatchBytes >= raftmodel.MaxProposalBatchBytes ||
			dataBytes > raftmodel.MaxProposalBatchBytes-runtime.proposalBatchBytes {
			return errors.Join(raftmodel.ErrReadyPending, raftmodel.ErrAdmissionBound)
		}
	} else if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.apply.AdmitCommandAt(data, runtime.node.StampEstimate()); err != nil {
		if errors.Is(err, replicatedstate.ErrApplyPoisoned) ||
			errors.Is(err, sqldriver.ErrReplicatedApplyClosed) {
			return runtime.fail(err)
		}
		return err
	}
	if !continuing {
		if err := runtime.reserveProtocolInput(); err != nil {
			if deterministicPersistFailure(err) {
				return runtime.fail(err)
			}
			return err
		}
	}
	if err := runtime.reserveProposalMemory(dataBytes); err != nil {
		return err
	}
	runtime.node.AbsorbStampFloor(replication.CommandCommitTimestampFloor(data))
	if err := runtime.node.Propose(data); err != nil {
		if runtime.memory != nil && dataBytes > 0 {
			runtime.memory.Raft.Release(dataBytes)
			runtime.proposalMemoryReserved -= dataBytes
		}
		return err
	}
	runtime.proposalBatchEntries++
	runtime.proposalBatchBytes += dataBytes
	return nil
}

// ProposeClockTick appends one clock tick, an entry that carries only the
// leader's stamp, and returns the stamp. It admits no command, so the apply
// path sees a no-op whose only effect is to raise the commit clock.
func (runtime *Runtime) ProposeClockTick() (hlc.Timestamp, error) {
	if err := runtime.checkUsable(); err != nil {
		return hlc.Timestamp{}, err
	}
	if runtime.applyGate.Load() {
		return hlc.Timestamp{}, ErrWALMaintenanceInProgress
	}
	if runtime.proposalBatchEntries != 0 {
		return hlc.Timestamp{}, raftmodel.ErrReadyPending
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return hlc.Timestamp{}, err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return hlc.Timestamp{}, runtime.fail(err)
		}
		return hlc.Timestamp{}, err
	}
	stamp, err := runtime.node.ProposeClockTick()
	if err != nil {
		return hlc.Timestamp{}, err
	}
	runtime.proposalBatchEntries++
	return stamp, nil
}

// ProposeBatch admits independent canonical commands and submits them as one
// multi-entry Raft proposal message. Admission is all-or-none, so callers may
// safely fall back to individual proposal handling on any error.
func (runtime *Runtime) ProposeBatch(commands [][]byte) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if runtime.applyGate.Load() {
		return ErrWALMaintenanceInProgress
	}
	if len(commands) < 2 || len(commands) > raftmodel.MaxProposalBatchEntries {
		return raftmodel.ErrAdmissionBound
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	total := int64(0)
	for _, data := range commands {
		dataBytes := int64(len(data))
		if len(data) == 0 || dataBytes > raftmodel.MaxProposalBatchBytes-total {
			return raftmodel.ErrAdmissionBound
		}
		total += dataBytes
		if err := runtime.apply.AdmitCommandAt(data, runtime.node.StampEstimate()); err != nil {
			if errors.Is(err, replicatedstate.ErrApplyPoisoned) ||
				errors.Is(err, sqldriver.ErrReplicatedApplyClosed) {
				return runtime.fail(err)
			}
			return err
		}
	}
	// Absorbing every commit timestamp before the first stamp keeps each
	// entry's stamp at or above the timestamp it publishes at.
	for _, data := range commands {
		runtime.node.AbsorbStampFloor(replication.CommandCommitTimestampFloor(data))
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	if err := runtime.reserveProposalMemory(total); err != nil {
		return err
	}
	if err := runtime.node.ProposeBatch(commands); err != nil {
		if runtime.memory != nil && total > 0 {
			runtime.memory.Raft.Release(total)
			runtime.proposalMemoryReserved -= total
		}
		return err
	}
	runtime.proposalBatchEntries = len(commands)
	runtime.proposalBatchBytes = total
	return nil
}

// ProposeConfChange admits one topology-authorized configuration change into
// the existing model-checked Raft path. Runtime does not itself authorize
// membership or grant serving authority. Nil means only local core admission.
func (runtime *Runtime) ProposeConfChange(change pb.ConfChangeI) error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	runtime.invalidateAuthority()
	return runtime.node.ProposeConfChange(change)
}

// ReadIndex starts one quorum-confirmed linearizable-read barrier. Context is
// copied by the Node before return. Completion is surfaced exactly once in a
// later DriveResult.ReadOutcomes value; it does not itself expose SQL data.
func (runtime *Runtime) ReadIndex(context []byte) error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	// ReadIndex cannot append an entry or advance HardState. Its Ready contains
	// only messages/read states, so pessimistic worst-case WAL reservation would
	// incorrectly make linearizable reads unavailable at a sealed log limit.
	// PersistReady still performs the empty-batch namespace proof before send.
	return runtime.node.ReadIndex(context)
}

// Publication returns a detached view of the atomically published apply cut.
// It is diagnostic/control evidence, not a leader or range-ownership proof.
func (runtime *Runtime) Publication() (raftmodel.Publication, error) {
	if err := runtime.checkUsable(); err != nil {
		return raftmodel.Publication{}, err
	}
	return runtime.node.Published(), nil
}

// DurablePromotion finds the newest exact canonical AddNode entry for target
// in the bounded durable-but-unapplied suffix. This reconstructs the election
// witness after restart without trusting transient transport observations.
func (runtime *Runtime) DurablePromotion(
	target uint64,
) (DurablePromotionProof, bool, error) {
	if err := runtime.checkUsable(); err != nil {
		return DurablePromotionProof{}, false, err
	}
	if target == 0 {
		return DurablePromotionProof{}, false, errors.New("raftmember: invalid promotion target")
	}
	if runtime.walFrozen {
		// The store is mid-activation on a maintenance worker.
		return DurablePromotionProof{}, false, raftstore.ErrGenerationActivationPending
	}
	applied := runtime.node.PublishedApplied()
	stable := runtime.stableStore()
	last, commit, err := stable.LogBounds()
	if err != nil {
		return DurablePromotionProof{}, false, err
	}
	commit = max(commit, runtime.node.PublishedApplied())
	if commit <= applied {
		runtime.promotionScan = durablePromotionScan{applied: applied,
			last: last, commit: commit, target: target, valid: true}
		return DurablePromotionProof{}, false, nil
	}
	if cached := runtime.promotionScan; cached.valid && cached.applied == applied &&
		cached.last == last && cached.commit == commit && cached.target == target {
		return cached.proof, cached.found, nil
	}
	first := applied + 1
	lastCommitted := min(last, commit)
	if span := lastCommitted - first + 1; span > raftmodel.MaxMessageEntries {
		first = lastCommitted - raftmodel.MaxMessageEntries + 1
	}
	for index := lastCommitted; index >= first; index-- {
		entries, readErr := stable.Entries(index, index+1, raftmodel.MaxInboundMessageBytes)
		if readErr != nil {
			return DurablePromotionProof{}, false, readErr
		}
		if len(entries) == 1 {
			promotionTarget, digest := durablePromotion(entries[0])
			if promotionTarget != target {
				if index == first {
					break
				}
				continue
			}
			proof := DurablePromotionProof{Version: index, TargetMember: target,
				AuthorizationDigest: digest}
			runtime.promotionScan = durablePromotionScan{applied: applied,
				last: last, commit: commit, target: target, proof: proof, found: true, valid: true}
			return proof, true, nil
		}
		if index == first {
			break
		}
	}
	runtime.promotionScan = durablePromotionScan{applied: applied,
		last: last, commit: commit, target: target, valid: true}
	return DurablePromotionProof{}, false, nil
}

func durablePromotion(entry *pb.Entry) (uint64, [MembershipTransitionDigestBytes]byte) {
	var digest [MembershipTransitionDigestBytes]byte
	if entry == nil {
		return 0, digest
	}
	if entry.GetType() == pb.EntryConfChange {
		var change pb.ConfChange
		if err := proto.Unmarshal(entry.GetData(), &change); err != nil ||
			change.GetType() != pb.ConfChangeAddNode ||
			len(change.GetContext()) != MembershipTransitionDigestBytes {
			return 0, digest
		}
		canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(&change)
		if err != nil || !bytes.Equal(canonical, entry.GetData()) {
			return 0, digest
		}
		copy(digest[:], change.GetContext())
		return change.GetNodeId(), digest
	}
	if entry.GetType() != pb.EntryConfChangeV2 {
		return 0, digest
	}
	var change pb.ConfChangeV2
	if err := proto.Unmarshal(entry.GetData(), &change); err != nil ||
		len(change.GetContext()) != MembershipTransitionDigestBytes || len(change.GetChanges()) != 1 ||
		change.GetTransition() != pb.ConfChangeTransition_ConfChangeTransitionAuto ||
		change.GetChanges()[0].GetType() != pb.ConfChangeAddNode {
		return 0, digest
	}
	canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(&change)
	if err != nil || !bytes.Equal(canonical, entry.GetData()) {
		return 0, digest
	}
	copy(digest[:], change.GetContext())
	return change.GetChanges()[0].GetNodeId(), digest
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

// PrepareLeaderTransfer reserves one explicit handoff to a configured voter.
// Preparation is deliberately separate from RawNode admission: it revokes
// local read-authority rounds while preserving the durable promise/quarantine,
// then lets the owner retry readiness after that bounded election gate ends.
// No Raft input is attempted by this method.
func (runtime *Runtime) PrepareLeaderTransfer(
	transferee uint64,
) (LeaderTransferGuard, error) {
	// Validate the target before observing or changing any existing lifecycle.
	// An invalid request must remain side-effect free, including when a stale
	// guard is being refreshed by a term/role observation.
	if err := runtime.checkUsable(); err != nil {
		return LeaderTransferGuard{}, err
	}
	if err := runtime.node.ValidateLeaderTransferTarget(transferee); err != nil {
		return LeaderTransferGuard{}, err
	}
	// Preparation does not enter RawNode or reserve a protocol input. It may
	// therefore cross a captured Ready window; only the result-settlement fence
	// remains hard. The owner retains the guard until CheckLeaderTransferReady
	// observes an empty window immediately before admission.
	if _, pending := runtime.pendingAppliedResults(); pending {
		return LeaderTransferGuard{}, ErrResultSettlementPending
	}
	runtime.refreshLeaderTransfer()
	if runtime.leaderTransfer != nil {
		return LeaderTransferGuard{}, ErrLeaderTransferAlreadyPrepared
	}
	status := runtime.node.Status()
	if runtime.leaderTransferSequence == math.MaxUint64 {
		return LeaderTransferGuard{}, ErrLeaderTransferGuard
	}
	runtime.leaderTransferSequence++
	guard := LeaderTransferGuard{
		group: runtime.identity.Group, instance: runtime,
		memberID:        runtime.identity.MemberID,
		nodeIncarnation: runtime.identity.NodeIncarnation, term: status.GetTerm(),
		target: transferee, sequence: runtime.leaderTransferSequence,
	}
	// The preparation owns the throughput-only read optimization for the
	// entire pre-admission wait. PromiseBook and CheckedClock remain untouched:
	// the normal election gate must still enforce the exact quarantine/promise
	// expiry before RawNode can accept the transfer.
	runtime.invalidateAuthority()
	runtime.leaderTransfer = &leaderTransferState{
		guard: guard, phase: leaderTransferDraining,
	}
	return guard, nil
}

// CheckLeaderTransferReady performs the read-only final admission check for a
// prepared guard. It is safe to retry while the authority promise or a Ready
// boundary is still active; it admits no Raft input and does not release or
// renew the authority promise.
func (runtime *Runtime) CheckLeaderTransferReady(guard LeaderTransferGuard) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	runtime.refreshLeaderTransfer()
	state := runtime.leaderTransfer
	if state == nil || state.phase != leaderTransferDraining || !runtime.matchesLeaderTransfer(state, guard) {
		return ErrLeaderTransferGuard
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	status := runtime.node.Status()
	if status.GetTerm() != guard.term || status.ID != guard.memberID ||
		status.Lead != guard.memberID || status.RaftState != raft.StateLeader {
		return ErrLeaderTransferGuard
	}
	err := runtime.node.CheckLeaderTransferReady(guard.target)
	if err == nil {
		err = runtime.proveLeaderTransferTarget(guard.target)
	}
	// Sticky for the preparation: a later poll refused for another reason
	// does not mean authority stopped holding the transfer back. (A Ready
	// window refusal returns above and leaves the flag as it was.)
	if errors.Is(err, ErrAuthorityElectionBlocked) || errors.Is(err, ErrLeaderTransferTargetUnproven) {
		state.authorityRefused = true
	}
	return err
}

// TransferLeader consumes a matching prepared guard at the synchronous
// RawNode admission boundary. A nil error means only that RawNode accepted the
// request; leadership completion remains observable through Runtime.Status.
func (runtime *Runtime) TransferLeader(guard LeaderTransferGuard) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	runtime.refreshLeaderTransfer()
	state := runtime.leaderTransfer
	if state == nil || !runtime.matchesLeaderTransfer(state, guard) {
		return ErrLeaderTransferGuard
	}
	if state.phase != leaderTransferDraining {
		return ErrLeaderTransferInProgress
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.node.CheckLeaderTransferReady(guard.target); err != nil {
		return err
	}
	// The proof is part of the guard: it is checked here, at admission, not
	// only where the transfer was planned.
	if err := runtime.proveLeaderTransferTarget(guard.target); err != nil {
		return err
	}
	if err := runtime.node.TransferLeader(guard.target); err != nil {
		return err
	}
	// Keep the same guard until RawNode's status proves that the transfer has
	// changed term/role, or until this Runtime aborts it at
	// LeaderTransferAbortTicks. A caller cannot cancel or replay a consumed
	// guard; LeaderTransferOutcomeFor reports how it settled.
	state.phase = leaderTransferRaftPending
	state.pendingTicks = 0
	runtime.leaderTransferStats.Admitted++
	runtime.refreshAuthority()
	return nil
}

// CancelLeaderTransfer releases only a matching pre-admission guard. It does
// not require an empty Ready window because cancellation itself performs no
// Raft operation. A consumed guard remains owned by the protocol until status
// observes its terminal edge.
func (runtime *Runtime) CancelLeaderTransfer(guard LeaderTransferGuard) error {
	if err := runtime.checkLeaderTransferUsable(); err != nil {
		return err
	}
	runtime.refreshLeaderTransfer()
	state := runtime.leaderTransfer
	if state == nil || !runtime.matchesLeaderTransfer(state, guard) {
		return ErrLeaderTransferGuard
	}
	if state.phase != leaderTransferDraining {
		return ErrLeaderTransferInProgress
	}
	runtime.leaderTransfer = nil
	if state.authorityRefused {
		runtime.holdRoundsForCanceledTransfer()
	}
	return nil
}

func (runtime *Runtime) matchesLeaderTransfer(
	state *leaderTransferState, guard LeaderTransferGuard,
) bool {
	return state != nil && state.guard == guard &&
		guard.group == runtime.identity.Group && guard.instance == runtime &&
		guard.memberID == runtime.identity.MemberID &&
		guard.nodeIncarnation == runtime.identity.NodeIncarnation && guard.term != 0 &&
		guard.target != 0 && guard.sequence != 0
}

// LeaderTransferPending reports whether this Runtime retains a finite
// preparation or an admitted RawNode handoff. It is a serialized owner query
// used by Host removal and diagnostics; it never performs a new transfer.
func (runtime *Runtime) LeaderTransferPending() bool {
	if runtime == nil || runtime.node == nil || runtime.state.isStoppingOrClosed() {
		return false
	}
	runtime.refreshLeaderTransfer()
	return runtime.leaderTransfer != nil
}

// refreshLeaderTransfer observes the only protocol edges that can settle a
// finite handoff guard. A pre-admission drain survives Ready and promise
// retries; once RawNode accepted the request, a same-term local-leader status
// with no LeadTransferee is the genuine timeout edge that permits a fresh
// preparation. No old token or guard is revived.
func (runtime *Runtime) refreshLeaderTransfer() {
	if runtime == nil || runtime.leaderTransfer == nil || runtime.node == nil {
		return
	}
	state := runtime.leaderTransfer
	status := runtime.node.Status()
	if runtime.refreshLeaderTransferOutcome(state, status) {
		return
	}
	if status.GetTerm() != state.guard.term || status.ID != state.guard.memberID ||
		status.Lead != state.guard.memberID || status.RaftState != raft.StateLeader {
		runtime.leaderTransfer = nil
	}
}

// StepMessage admits one ordinary, non-snapshot peer message. The message is
// detached by raftmodel.Node before this method returns.
func (runtime *Runtime) StepMessage(message *pb.Message) error {
	return runtime.stepMessage(message, false)
}

// StepOwnedMessage admits one already-detached ordinary, non-snapshot peer
// message without cloning it. The caller must not retain or mutate message.
func (runtime *Runtime) StepOwnedMessage(message *pb.Message) error {
	return runtime.stepMessage(message, true)
}

func (runtime *Runtime) stepMessage(message *pb.Message, owned bool) error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if _, err := validateOrdinaryMessage(message); err != nil {
		return err
	}
	if message.GetTo() != runtime.identity.MemberID {
		return errors.New("raftmember: ordinary message targets another member")
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	// A pre-vote message carries a term its sender has not adopted, so it is
	// no evidence that the sender has left an earlier term.
	from, term := message.GetFrom(), message.GetTerm()
	if kind := message.GetType(); kind == pb.MsgPreVote || kind == pb.MsgPreVoteResp {
		from = 0
	}
	var err error
	if owned {
		err = runtime.node.StepOwned(message)
	} else {
		err = runtime.node.Step(message)
	}
	runtime.refreshAuthority()
	if err == nil {
		runtime.observeTransferPeer(from, term)
		runtime.tracePeerStage("receive", message)
	}
	return err
}

// Tick advances exactly one logical Raft tick. Runtime supplies no wall-clock
// cadence and owns no timer.
func (runtime *Runtime) Tick() error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	if err := runtime.driveNodeCheckpoint(true); err != nil {
		return runtime.fail(err)
	}
	runtime.tickWALGeneration()
	err := runtime.node.Tick()
	runtime.refreshAuthority()
	// The transfer bound counts every Host tick, including one the election
	// gate refused, so a gated tick cannot extend it.
	if transferErr := runtime.tickLeaderTransfer(); transferErr != nil {
		return errors.Join(err, transferErr)
	}
	return err
}

// Campaign starts one local election attempt after Ready and WAL admission.
func (runtime *Runtime) Campaign() error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	err := runtime.node.Campaign()
	runtime.refreshAuthority()
	return err
}

// DriveReady performs at most one explicit Ready lifecycle operation. Message
// callbacks run only after the Ready's stable-storage boundary. A callback
// error leaves the exact message position unchanged for explicit retry.
// Result settlement runs synchronously after a normal apply publishes and
// before this Ready can release read states or advance. A failure marked by
// RetryResultSettlement retries the identical ReadyID and range on the next
// call. Any other settlement failure is terminal.
func (runtime *Runtime) DriveReady(
	workspace *ReadyWorkspace,
	send func(OutboundMessage) error,
	settle ResultSettlementSink,
) (DriveResult, error) {
	if err := runtime.checkUsable(); err != nil {
		return DriveResult{}, err
	}
	defer runtime.refreshAuthority()
	if err := runtime.driveNodeCheckpoint(false); err != nil {
		return DriveResult{}, runtime.fail(err)
	}
	if runtime.pipelined != nil {
		return runtime.drivePipelinedReady(workspace, send, settle)
	}
	if _, pending := runtime.pendingAppliedResults(); pending {
		return runtime.settleAppliedResults(settle)
	}
	switch runtime.node.Phase() {
	case raftmodel.PhaseIdle:
		proposalCount := runtime.proposalBatchEntries
		proposalBytes := runtime.proposalBatchBytes
		captured, err := runtime.node.CaptureReady()
		if err != nil || !captured {
			if err == nil && runtime.proposalBatchEntries != 0 {
				return DriveResult{}, runtime.fail(raftmodel.ErrReadyPending)
			}
			return DriveResult{}, err
		}
		runtime.proposalBatchEntries = 0
		runtime.proposalBatchBytes = 0
		runtime.releaseProposalMemory()
		progress, ok := runtime.node.CurrentReady()
		if !ok {
			return DriveResult{}, runtime.fail(errors.New("captured Ready has no progress record"))
		}
		if progress.HasSnapshot {
			return DriveResult{}, runtime.fail(&raftmodel.UnsupportedError{
				Feature: "in-band Ready snapshots in the immutable-base WAL kernel",
			})
		}
		return DriveResult{Kind: DriveCaptured, ReadyID: progress.ReadyID,
			ProposalCount: proposalCount, ProposalBytes: proposalBytes}, nil

	case raftmodel.PhaseCaptured:
		readyID := runtime.node.ReadyID()
		if err := runtime.node.PersistReady(); err != nil {
			if deterministicPersistFailure(err) {
				return DriveResult{}, runtime.fail(err)
			}
			return DriveResult{}, err
		}
		return DriveResult{Kind: DrivePersisted, ReadyID: readyID}, nil

	case raftmodel.PhasePersisted:
		progress, ok := runtime.node.CurrentReady()
		if !ok {
			return DriveResult{}, runtime.fail(errors.New("persisted Ready has no progress record"))
		}
		if progress.MessagesSent == progress.MessageCount {
			if err := runtime.node.FinishMessages(); err != nil {
				return DriveResult{}, runtime.fail(err)
			}
			return DriveResult{Kind: DriveMessagesFinished, ReadyID: progress.ReadyID}, nil
		}
		var sinkErr error
		sent, err := runtime.node.SendNextMessage(func(message *pb.Message) error {
			if _, validationErr := validateOrdinaryMessage(message); validationErr != nil {
				return validationErr
			}
			if message.GetFrom() != runtime.identity.MemberID || message.GetTo() == raft.None ||
				message.GetTo() == runtime.identity.MemberID {
				return errors.New("raftmember: invalid outbound message identity")
			}
			if send == nil {
				sinkErr = errors.New("raftmember: nil outbound sink")
				return errors.Join(errOutboundRejected, sinkErr)
			}
			sinkErr = send(OutboundMessage{
				Group: runtime.identity.Group, From: message.GetFrom(), To: message.GetTo(), Message: message,
			})
			if sinkErr != nil {
				return errors.Join(errOutboundRejected, sinkErr)
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, errOutboundRejected) {
				return DriveResult{}, sinkErr
			}
			return DriveResult{}, runtime.fail(err)
		}
		if !sent {
			return DriveResult{}, runtime.fail(errors.New("ready message position made no progress"))
		}
		return DriveResult{Kind: DriveMessage, ReadyID: progress.ReadyID}, nil

	case raftmodel.PhaseMessagesDrained:
		readyID := runtime.node.ReadyID()
		if err := runtime.node.InstallSnapshot(); err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		return DriveResult{Kind: DriveSnapshotFinished, ReadyID: readyID}, nil

	case raftmodel.PhaseSnapshotInstalled:
		readyID := runtime.node.ReadyID()
		requiresSettlement, err := runtime.node.NextApplyRequiresResultSettlement()
		if err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		if requiresSettlement && settle == nil {
			return DriveResult{}, ErrResultSettlementRequired
		}
		if requiresSettlement && workspace == nil {
			return DriveResult{}, ErrReadyWorkspaceRequired
		}
		var normalWorkspace *raftmodel.NormalApplyBatchWorkspace
		if workspace != nil {
			normalWorkspace = &workspace.normal
		}
		appliedResult, err := runtime.node.ApplyNextBatch(normalWorkspace)
		if err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		kind := DriveEntriesFinished
		if appliedResult.Applied != 0 {
			kind = DriveEntry
		}
		if appliedResult.Normal.Len() != 0 {
			return runtime.settleAppliedResults(settle)
		}
		return DriveResult{Kind: kind, ReadyID: readyID}, nil

	case raftmodel.PhaseEntriesApplied:
		progress, ok := runtime.node.CurrentReady()
		if !ok {
			return DriveResult{}, runtime.fail(errors.New("applied Ready has no progress record"))
		}
		if progress.ReadStatesRecorded < progress.ReadStateCount {
			recorded, err := runtime.node.RecordNextReadState()
			if err != nil {
				return DriveResult{}, runtime.fail(err)
			}
			if !recorded {
				return DriveResult{}, runtime.fail(errors.New("ready read-state position made no progress"))
			}
			return DriveResult{Kind: DriveReadState, ReadyID: progress.ReadyID}, nil
		}
		outcomes, err := runtime.node.FinishReadStates()
		if err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		return DriveResult{
			Kind: DriveReadStatesFinished, ReadyID: progress.ReadyID,
			ReadOutcomes: outcomes,
		}, nil

	case raftmodel.PhaseReadStatesRecorded:
		readyID := runtime.node.ReadyID()
		if err := runtime.node.AdvanceReady(); err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		return DriveResult{Kind: DriveAdvanced, ReadyID: readyID}, nil

	case raftmodel.PhaseFailed:
		return DriveResult{}, runtime.fail(runtime.node.Failure())
	default:
		return DriveResult{}, runtime.fail(fmt.Errorf("unknown Ready phase %d", runtime.node.Phase()))
	}
}

func (runtime *Runtime) settleAppliedResults(
	settle ResultSettlementSink,
) (DriveResult, error) {
	batch, pending := runtime.pendingAppliedResults()
	if !pending {
		return DriveResult{}, runtime.fail(errors.New("settlement called without a pending applied range"))
	}
	if settle == nil {
		return DriveResult{}, ErrResultSettlementRequired
	}
	if err := settle(batch); err != nil {
		if errors.Is(err, ErrRetryableResultSettlement) {
			return DriveResult{}, errors.Join(ErrResultSettlementRejected, err)
		}
		return DriveResult{}, runtime.fail(err)
	}
	if err := runtime.node.SettleAppliedNormalBatch(batch.normal); err != nil {
		return DriveResult{}, runtime.fail(err)
	}
	return DriveResult{
		Kind: DriveNormalBatch, ReadyID: batch.ReadyID(), Applied: batch,
	}, nil
}

func (runtime *Runtime) pendingAppliedResults() (AppliedBatch, bool) {
	if runtime == nil || runtime.node == nil {
		return AppliedBatch{}, false
	}
	normal, pending := runtime.node.PendingAppliedNormalBatch()
	if !pending {
		return AppliedBatch{}, false
	}
	return AppliedBatch{
		normal: normal,
		apply:  runtime.apply,
		source: AppliedBatchSource{
			Group:                runtime.identity.Group,
			AllocationGeneration: runtime.identity.AllocationGeneration,
			MemberID:             runtime.identity.MemberID, StoreID: runtime.identity.StoreID,
			NodeIncarnation: runtime.identity.NodeIncarnation,
			ReadyID:         normal.ReadyID(), FirstIndex: normal.FirstIndex(), LastIndex: normal.LastIndex(),
			FinalDataChainDigest: normal.FinalPublication().DataChainDigest,
		},
	}, true
}

// HasPendingResultSettlement reports whether Close and all later protocol work
// are blocked on one live, retryable, already-published applied range. A
// terminal Runtime failure may still retain an in-memory pending range, but it
// cannot be retried and does not prevent resource teardown.
func (runtime *Runtime) HasPendingResultSettlement() bool {
	if runtime == nil || runtime.failure != nil {
		return false
	}
	_, pending := runtime.pendingAppliedResults()
	return pending
}

func deterministicPersistFailure(err error) bool {
	return errors.Is(err, raftstore.ErrUnsupportedSnapshot) ||
		errors.Is(err, raftstore.ErrRetryConflict) ||
		errors.Is(err, raftstore.ErrInvalid) ||
		errors.Is(err, raftstore.ErrBounds) ||
		errors.Is(err, raftstore.ErrFull) ||
		errors.Is(err, raftstore.ErrClosed) ||
		errors.Is(err, raftstore.ErrCorrupt) ||
		errors.Is(err, raftstore.ErrIdentityMismatch) ||
		errors.Is(err, raftstore.ErrKeyMismatch) ||
		errors.Is(err, raftstore.ErrNamespaceChanged) ||
		errors.Is(err, raftstore.ErrPlatformUnsupported)
}

// CloneOrdinaryMessage validates a bounded flat ordinary-message graph and
// returns an owned clone plus its encoded byte size. Structural rejection runs
// before sizing or cloning, so recursive Responses graphs and aliased oversized
// entry payloads cannot amplify work at this boundary.
func CloneOrdinaryMessage(message *pb.Message) (*pb.Message, int, error) {
	size, err := MeasureOrdinaryMessage(message)
	if err != nil {
		return nil, 0, err
	}
	return raftmodel.CloneMessage(message), size, nil
}

// MeasureOrdinaryMessage validates the same bounded flat graph accepted by
// CloneOrdinaryMessage without retaining or cloning it. A caller may use the
// result for admission before allocating an owned copy.
func MeasureOrdinaryMessage(message *pb.Message) (int, error) {
	return validateOrdinaryMessage(message)
}

func validateOrdinaryMessage(message *pb.Message) (int, error) {
	if message == nil {
		return 0, errors.New("raftmember: nil Raft message")
	}
	if message.GetType() == pb.MsgSnap || message.Snapshot != nil {
		return 0, &raftmodel.UnsupportedError{Feature: "snapshot message in the immutable-base WAL runtime"}
	}
	if len(message.GetResponses()) != 0 || message.Vote != nil {
		return 0, errors.New("raftmember: ordinary message carries recursive or local-storage fields")
	}
	if len(message.ProtoReflect().GetUnknown()) != 0 {
		return 0, errors.New("raftmember: ordinary message has unknown protobuf fields")
	}
	if message.GetFrom() == raft.None || raft.IsLocalMsgTarget(message.GetFrom()) ||
		message.GetTo() == raft.None || raft.IsLocalMsgTarget(message.GetTo()) ||
		message.GetFrom() == message.GetTo() {
		return 0, errors.New("raftmember: ordinary message has invalid peer identity")
	}
	switch message.GetType() {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp,
		pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgPreVote, pb.MsgPreVoteResp,
		pb.MsgTimeoutNow:
	default:
		return 0, &raftmodel.UnsupportedError{Feature: "ordinary message type " + message.GetType().String()}
	}
	if message.GetTerm() == 0 || message.GetTerm() == math.MaxUint64 ||
		message.GetIndex() == math.MaxUint64 || message.GetLogTerm() == math.MaxUint64 ||
		message.GetCommit() == math.MaxUint64 {
		return 0, errors.New("raftmember: ordinary message has invalid Raft term or terminal index")
	}
	if message.GetType() == pb.MsgTimeoutNow &&
		(message.Type == nil || message.From == nil || message.To == nil || message.Term == nil ||
			message.LogTerm != nil || message.Index != nil || len(message.Entries) != 0 ||
			message.Commit != nil || message.Snapshot != nil || message.Reject != nil ||
			message.RejectHint != nil || len(message.Context) != 0 || message.Vote != nil ||
			len(message.Responses) != 0) {
		return 0, errors.New("raftmember: malformed leader-transfer message")
	}
	if len(message.GetEntries()) > raftmodel.MaxMessageEntries {
		return 0, fmt.Errorf("%w: too many Raft entries", raftmodel.ErrAdmissionBound)
	}
	if len(message.GetEntries()) != 0 && message.GetType() != pb.MsgApp {
		return 0, errors.New("raftmember: non-append ordinary message carries entries")
	}
	contextBytes := len(message.GetContext())
	switch message.GetType() {
	case pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgVote, pb.MsgPreVote:
		if contextBytes > raftmodel.MaxReadContextBytes {
			return 0, fmt.Errorf("%w: Raft context exceeds bound", raftmodel.ErrAdmissionBound)
		}
	default:
		if contextBytes != 0 {
			return 0, errors.New("raftmember: ordinary message has unexpected context")
		}
	}
	payloadBytes := int64(0)
	previousIndex := message.GetIndex()
	previousTerm := message.GetLogTerm()
	for _, entry := range message.GetEntries() {
		if entry == nil || len(entry.ProtoReflect().GetUnknown()) != 0 {
			return 0, errors.New("raftmember: ordinary message has nil or unknown-field entry")
		}
		if entry.GetType() < pb.EntryNormal || entry.GetType() > pb.EntryConfChangeV2 ||
			entry.GetIndex() == 0 || entry.GetIndex() == math.MaxUint64 ||
			entry.GetTerm() == 0 || entry.GetTerm() == math.MaxUint64 ||
			previousIndex == math.MaxUint64 || entry.GetIndex() != previousIndex+1 ||
			entry.GetTerm() < previousTerm || entry.GetTerm() > message.GetTerm() ||
			len(entry.GetData()) > raftmodel.MaxProposalBytes {
			return 0, errors.New("raftmember: ordinary message has malformed entry")
		}
		dataBytes := int64(len(entry.GetData()))
		if dataBytes > raftmodel.MaxPendingInputBytes-payloadBytes {
			return 0, fmt.Errorf("%w: aggregate Raft payload exceeds bound", raftmodel.ErrAdmissionBound)
		}
		payloadBytes += dataBytes
		previousIndex = entry.GetIndex()
		previousTerm = entry.GetTerm()
	}
	// These canonical heartbeats have four required one-byte tags, a
	// one-byte enum and three varints. Preserve protobuf presence (including
	// a present but empty context) and fall back for uncommon shapes.
	if (message.GetType() == pb.MsgHeartbeat || message.GetType() == pb.MsgHeartbeatResp) &&
		message.LogTerm == nil && message.Index == nil && message.Reject == nil && message.RejectHint == nil {
		size := 5 + protowire.SizeVarint(message.GetTo()) + protowire.SizeVarint(message.GetFrom()) + protowire.SizeVarint(message.GetTerm())
		if message.Commit != nil {
			size += 1 + protowire.SizeVarint(message.GetCommit())
		}
		if message.Context != nil {
			size += 1 + protowire.SizeBytes(contextBytes)
		}
		return size, nil
	}
	size := proto.Size(message)
	if size < 0 || size > raftmodel.MaxInboundMessageBytes || size == math.MaxInt {
		return 0, fmt.Errorf("%w: encoded Raft message exceeds bound", raftmodel.ErrAdmissionBound)
	}
	return size, nil
}

// Close monotonically retires the Runtime in apply, database, WAL order. A
// failed stage remains owned and is retried by a later Close call.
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
