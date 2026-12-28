// Package multiraft provides bounded in-process scheduling for raftmember
// runtimes. Host is one strict single-owner lane; ExecutionLanes deterministically
// partitions groups across independent Hosts so callers can drive lanes on
// separate cores without changing any group's Raft ordering. One Runtime is one
// range/shard Raft group; one-range and many-range deployments use the same Host
// path. The scheduler contains no hidden goroutines, wall clock, sockets, peer
// authentication, snapshot transfer, or client serving API. It scans only a
// runnable queue, so a group with no Ready, input, or queued logical tick consumes
// no scheduler-scan CPU after its initial probe, though it still owns ordinary
// Runtime, memory, and WAL state.
package multiraft

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/coremesh"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
	"sync/atomic"
)

const (
	AbsoluteMaxGroups       = 4096
	AbsoluteMaxQueueItems   = 65536
	AbsoluteMaxGroupItems   = 4096
	AbsoluteMaxOutboxItems  = 65536
	AbsoluteMaxPendingTicks = 4096
	AbsoluteMaxQueueBytes   = int64(1 << 30)
	AbsoluteMaxGroupBytes   = int64(128 << 20)
	AbsoluteMaxOutboxBytes  = int64(1 << 30)
)

var (
	ErrInvalidLimits             = errors.New("multiraft: invalid host limits")
	ErrInvalidEntryClock         = errors.New("multiraft: nil entry clock")
	ErrHostClosed                = errors.New("multiraft: host is closed")
	ErrHostFull                  = errors.New("multiraft: host group capacity reached")
	ErrGroupExists               = errors.New("multiraft: group already exists")
	ErrGroupNotFound             = errors.New("multiraft: group not found")
	ErrGroupBusy                 = errors.New("multiraft: group is not quiescent")
	ErrGroupFaulted              = errors.New("multiraft: group is faulted")
	ErrQueueFull                 = errors.New("multiraft: input queue is full")
	ErrOutboxFull                = errors.New("multiraft: outbound queue is full")
	ErrOutboundBound             = errors.New("multiraft: outbound message exceeds host bound")
	ErrSettlementSinkRequired    = errors.New("multiraft: result settlement sink is required")
	ErrProposalSinkRequired      = errors.New("multiraft: proposal lifecycle sink is required")
	ErrProposalGroupSinkRequired = errors.New("multiraft: proposal group lifecycle sink is required")
	ErrProposalPendingRequired   = errors.New("multiraft: proposal group pending sink is required")
	ErrSourceClaimSinkRequired   = errors.New("multiraft: applied source claim sink is required")
	ErrSourceReleaseSinkRequired = errors.New("multiraft: applied source release sink is required")
	ErrSourceOwnerMismatch       = errors.New("multiraft: applied source owner mismatch")
	ErrProposalToken             = errors.New("multiraft: invalid tracked proposal token")
)

// ProposalToken is a fixed opaque serving-registry identity. The zero value is
// reserved for ordinary untracked Host proposals.
type ProposalToken [4]uint64

// ProposalAdmission is the terminal local-core admission result for one
// consumed tracked queue item. Cause is borrowed for the callback only.
type ProposalAdmission struct {
	Group       raftmember.GroupKey
	SourceOwner raftmember.AppliedSourceOwner
	SourceToken raftmember.AppliedSourceToken
	Token       ProposalToken
	Admitted    bool
	Cause       error
}

// ProposalLifecycleSink is invoked synchronously after a tracked queue item is
// unambiguously consumed. It must not block, retain Cause, or re-enter Host.
type ProposalLifecycleSink func(ProposalAdmission)

// ProposalGroupTerminationReason is one closed infrastructure boundary after
// which an admitted tracked proposal may no longer produce a local result.
type ProposalGroupTerminationReason uint8

const (
	ProposalGroupLeadershipLost ProposalGroupTerminationReason = iota + 1
	ProposalGroupRemoved
	ProposalGroupFaulted
	ProposalHostClosed
)

// ProposalGroupTermination identifies one exact group infrastructure boundary.
type ProposalGroupTermination struct {
	Group       raftmember.GroupKey
	SourceOwner raftmember.AppliedSourceOwner
	SourceToken raftmember.AppliedSourceToken
	Reason      ProposalGroupTerminationReason
}

// ProposalGroupLifecycleSink terminates admitted attempts that no longer have
// a local apply path. It runs synchronously on the serialized Host owner.
type ProposalGroupLifecycleSink func(ProposalGroupTermination)

// ProposalGroupPendingSink reports whether a group retains at least one
// locally admitted tracked attempt. It must be bounded, allocation-free, do no
// external work, and be safe to call on the serialized Host owner.
type ProposalGroupPendingSink func(
	raftmember.AppliedSourceOwner,
	raftmember.AppliedSourceToken,
) bool

// AppliedResultSettlementSink acknowledges one exact Runtime-owned applied
// range. The source owner and capability are borrowed for the call only.
type AppliedResultSettlementSink func(
	raftmember.AppliedSourceOwner,
	raftmember.AppliedSourceToken,
	raftmember.AppliedBatch,
) error

// AppliedSourceClaimSink claims one exact Runtime source before Host ownership
// transfers. A successful claim must return a nonzero registry/epoch token.
type AppliedSourceClaimSink func(
	raftmember.AppliedSourceOwner,
) (raftmember.AppliedSourceToken, error)

// AppliedSourceReleaseSink releases a claim only after the Runtime has closed.
type AppliedSourceReleaseSink func(
	raftmember.AppliedSourceOwner,
	raftmember.AppliedSourceToken,
) error

// ServingSinks is an all-or-nothing serving boundary. Keeping ownership,
// settlement, and proposal lifecycle hooks in one validated value prevents a
// Host from accidentally constructing an epoch-unfenced serving path.
type ServingSinks struct {
	Settle          AppliedResultSettlementSink
	Proposals       ProposalLifecycleSink
	ProposalGroups  ProposalGroupLifecycleSink
	ProposalPending ProposalGroupPendingSink
	ClaimSource     AppliedSourceClaimSink
	ReleaseSource   AppliedSourceReleaseSink
}

// Limits bounds every retained Host object. All fields are required; no zero
// value is interpreted as an implicit default.
type Limits struct {
	MaxGroups       int
	MaxQueueItems   int
	MaxQueueBytes   int64
	MaxGroupItems   int
	MaxGroupBytes   int64
	MaxOutboxItems  int
	MaxOutboxBytes  int64
	MaxPendingTicks int
	// IdleQuiescenceTicks controls how many consecutive idle logical ticks a
	// fully caught-up group must observe before entering idle quiescence and
	// skipping periodic tick fanout. Zero or negative selects
	// DefaultIdleQuiescenceTicks; quiescence cannot be disabled.
	IdleQuiescenceTicks int
	// BootIncarnation is this process's boot incarnation, bound into every
	// quiescence marker this Host offers. Every Host of one node must share
	// it. Zero draws a fresh random value for this Host.
	BootIncarnation uint64
}

// ProgressKind identifies the one scheduler operation attempted by RunOne.
type ProgressKind uint8

const (
	ProgressNone ProgressKind = iota
	ProgressReady
	ProgressMessage
	ProgressProposal
	ProgressTick
	ProgressCampaign
	ProgressFault
)

// Progress describes one completed Ready micro-step, one consumed input, or
// one bounded normal-proposal batch. ProposalCount and ProposalBytes report the
// exact queue prefix consumed by ProgressProposal, including a final rejected
// proposal. They are also retained when a proposal-origin terminal error
// promotes Kind to ProgressFault, and are zero for all other work. When RunOne
// also returns an error, Done is still true if input was consumed or a group
// was newly latched faulted. ReadOutcomes is owned by the caller and present
// only on the corresponding Ready completion step. CommitAdvancements and
// CommittedEntries are deltas from counters recorded at the RawNode mutation
// authority, not deductions from Ready persistence or application.
type Progress struct {
	Group         raftmember.GroupKey
	Kind          ProgressKind
	ReadyKind     raftmember.DriveKind
	ProposalCount int
	ProposalBytes int64
	// CapturedProposalCount and CapturedProposalBytes describe the normal
	// proposal prefix carried by a captured Ready. They are separate from the
	// input-side ProposalCount/ProposalBytes fields so diagnostics do not count
	// one proposal twice.
	CapturedProposalCount int
	CapturedProposalBytes int64
	// LateJoinQueued records the queued proposal depth observed while an open
	// normal-proposal window was waiting for its one late-join opportunity.
	// LateJoinUsed and LateJoinMissed are mutually exclusive for one Host turn;
	// LateJoinEntries is the prefix admitted by a used opportunity.
	LateJoinQueued     int
	LateJoinUsed       bool
	LateJoinMissed     bool
	LateJoinEntries    int
	AppliedCount       int
	AppliedFirst       uint64
	AppliedLast        uint64
	CommitAdvancements uint64
	CommittedEntries   uint64
	ReadOutcomes       []raftmodel.ReadOutcome
}

type commitMetricsRuntime interface {
	CommitMetrics() raftmodel.CommitMetrics
}

type logicalEpochRuntime interface {
	PublishedLogicalEpochs() (policy, protection, ownership, schema, routing, generation uint64, ok bool)
}

type memberRuntime interface {
	Identity() raftmember.RuntimeIdentity
	Failure() error
	Propose([]byte) error
	ProposeClockTick() (hlc.Timestamp, error)
	ProposeConfChange(pb.ConfChangeI) error
	ReadIndex([]byte) error
	Publication() (raftmodel.Publication, error)
	DurablePromotion(uint64) (raftmember.DurablePromotionProof, bool, error)
	SnapshotState() (replicatedstate.State, error)
	SnapshotAuthorizationFence() (replicatedstate.SnapshotFence, error)
	Status() (raftmember.RuntimeStatus, error)
	Progress(uint64) (raftmodel.MemberProgress, bool, error)
	PrepareLeaderTransfer(uint64) (raftmember.LeaderTransferGuard, error)
	CheckLeaderTransferReady(raftmember.LeaderTransferGuard) error
	TransferLeader(raftmember.LeaderTransferGuard) error
	CancelLeaderTransfer(raftmember.LeaderTransferGuard) error
	StepMessage(*pb.Message) error
	Tick() error
	Campaign() error
	DriveReady(
		*raftmember.ReadyWorkspace,
		func(raftmember.OutboundMessage) error,
		raftmember.ResultSettlementSink,
	) (raftmember.DriveResult, error)
	HasPendingResultSettlement() bool
	Close() error
}

type proposalBatchRuntime interface {
	ProposeBatch([][]byte) error
}

type inFlightNodeSubmissionRuntime interface {
	HasInFlightNodeSubmission() bool
}

// applyGatedRuntime reports a WAL maintenance step that holds the SQL apply
// owner. Proposals stay queued (never refused) until the step's completion
// reopens the gate and wakes the group.
type applyGatedRuntime interface {
	ApplyGated() bool
}

// leaderTransferHoldRuntime reports an admitted leadership transfer that
// RawNode has not settled. RawNode drops every proposal in that window, so the
// Host keeps them queued instead of turning them into refusals. The Runtime
// bounds the window (raftmember.LeaderTransferAbortTicks); the tick that
// aborts it, or the message that ends this leadership, wakes the group, and
// the held proposals then enter Raft or are answered as not-leader.
type leaderTransferHoldRuntime interface {
	LeaderTransferHoldsProposals() bool
}

// leaderTransferOutcomeRuntime reports how an admitted transfer settled.
type leaderTransferOutcomeRuntime interface {
	LeaderTransferOutcomeFor(raftmember.LeaderTransferGuard) (raftmember.LeaderTransferOutcome, bool, error)
}

type readAuthoritySnapshotRuntime interface {
	ReadAuthoritySnapshot() (raftmember.ReadAuthoritySnapshot, bool)
}

// proposalWindowRuntime is intentionally optional. The narrow query lets the
// Host inspect the current uncaptured normal-proposal window without exposing
// Runtime internals through the broader owner-facing API. Test and recovery
// runtimes that do not implement it retain the original Ready-first behavior.
type proposalWindowRuntime interface {
	NormalProposalWindow() (open bool, remainingEntries int, remainingBytes int64)
}

type pipelinedRuntime interface {
	Pipelined() bool
	SetPipelinedWake(func())
}

type snapshotBaseRuntime interface {
	SnapshotBaseCertificate() (replicatedstate.SnapshotBaseCertificate, error)
}

type configurationReplayRuntime interface {
	ConfigurationReplay() (raftmember.CommittedConfigurationReplay, error)
}

type schemaGenerationRuntime interface {
	QuiesceSQLGeneration() error
	InstallSQLGeneration(
		*sqldriver.Database,
		*sqldriver.ReplicatedApply,
		sqldriver.ReplicatedShardStoreIdentity,
		sqldriver.ReplicatedApplyIdentity,
	) error
}

type schemaTransitionObserver interface {
	ObserveSchemaTransition([]byte) (uint64, bool, error)
}

// authorityRuntime is intentionally optional: an unconfigured runtime keeps
// the ordinary ReadIndex path and rejects custom authority frames at the Host
// boundary without changing the owner-facing Runtime contract.
type authorityRuntime interface {
	StepAuthorityMessage(*raftauthority.Message) (raftmember.OutboundMessage, bool, error)
}

type authenticatedAuthorityRuntime interface {
	StepAuthorityMessageFrom(uint64, *raftauthority.Message) (raftmember.OutboundMessage, bool, error)
}

type authorityOutboundRuntime interface {
	DrainAuthorityOutbound() (raftmember.OutboundMessage, bool)
}

type authorityOutboundPendingRuntime interface {
	AuthorityOutboundPending() bool
}

type authorityRoundRuntime interface {
	StartReadAuthorityRound() error
}

type authorityEnsureRuntime interface {
	EnsureReadAuthorityRound() error
}

type authorityRoundMetricsRuntime interface {
	ReadAuthorityRoundMetrics() raftmember.ReadAuthorityRoundMetrics
}

type authorityEvidenceRuntime interface {
	ReadAuthorityEvidence() raftmember.ReadAuthorityEvidence
}

func raftauthorityGroup(group raftmember.GroupKey) raftauthority.GroupIdentity {
	return raftauthority.GroupIdentity{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
		ShardIncarnation:      group.ShardIncarnation, GroupID: group.GroupID,
	}
}

type groupState struct {
	// Append workers only touch these completion-list fields. queued owns next:
	// one producer links the group, then the owner detaches it before clearing
	// queued. Repeated worker edges coalesce into one bounded list entry.
	asyncQueued atomic.Bool
	asyncNext   *groupState
	key         raftmember.GroupKey
	// identity is the immutable full RuntimeIdentity captured at Add. Direct
	// point admission reads this detached value under the lane lock instead of
	// calling Runtime.Identity (which would clone labels per read).
	identity               raftmember.RuntimeIdentity
	memberID               uint64
	sourceOwner            raftmember.AppliedSourceOwner
	sourceToken            raftmember.AppliedSourceToken
	sourceClaimed          bool
	runtime                memberRuntime
	runnable               bool
	messages               messageQueue
	proposals              proposalQueue
	ticks                  int
	campaigns              int
	items                  int
	bytes                  int64
	nextClass              inputClass
	lateJoinUsed           bool
	failure                error
	retiring               bool
	schemaQuiescing        bool
	schemaQuiesced         bool
	schemaTransitionFenced bool
	trackedLeaderTerm      uint64
	commitMetrics          raftmodel.CommitMetrics
	activeIdx              int
	idleQuiescent          bool
	idleTicks              int
	idleLastCommit         uint64
	idleLastApplied        uint64
	idleLastTerm           uint64
	idleLastLeader         uint64
	idleReadIndexPending   int
	idleReadIndexTerm      uint64
	idleReadIndexLeader    uint64
	// agreement is the group's quiescence agreement state. It lives behind
	// one pointer, allocated with the group, so the ordinary tick and message
	// paths do not carry it in groupState's footprint.
	agreement *quiescenceAgreement
	// readAuthoritySlot caches this group's per-group atomic read-authority
	// slot when owned by an ExecutionLane and supported by runtime, avoiding
	// map lookups in RunOne. Owned exclusively by lane.mu.
	readAuthoritySlot *atomic.Pointer[laneReadAuthorityEntry]
}

// quiescenceAgreement is one group's agreement state. offer is the marker a
// leader currently offers beside its heartbeats and acked the voters that
// echoed exactly that marker; agreed is the marker the group quiesced under;
// offered is the latest marker a follower received beside a heartbeat, in
// queue order: an unmarked heartbeat queued after it clears it.
type quiescenceAgreement struct {
	offer   raftmember.QuiescenceMarker
	acked   []uint64
	agreed  raftmember.QuiescenceMarker
	offered raftmember.QuiescenceMarker
}

// Host owns a bounded set of Runtime members and schedules one synchronous
// operation per RunOne call. It is deliberately not safe for concurrent use.
type Host struct {
	limits       Limits
	groups       map[raftmember.GroupKey]*groupState
	order        []*groupState
	activeOrder  []*groupState
	runnable     []*groupState
	runnableHead int

	quiescenceTicks int
	quiescentGroups int
	incarnation     uint64
	// offerEpoch is the last quiescence offer epoch this Host issued. It is
	// Host-wide and only grows, so no offer in this process, for any group or
	// any re-added instance of one, ever repeats an earlier epoch.
	offerEpoch uint64
	// quiesceEntries counts every entry into quiescence. It only grows, so a
	// caller that woke every group a node event selects can skip repeating
	// that scan until it changes.
	quiesceEntries   atomic.Uint64
	activeGroupCount atomic.Int32

	queueItems    int
	queueBytes    int64
	outbox        outboundQueue
	beats         [4]*raftmodel.HeartbeatSlot
	outboxBytes   int64
	ready         raftmember.ReadyWorkspace
	readyGroup    *groupState
	readySend     func(raftmember.OutboundMessage) error
	settle        raftmember.ResultSettlementSink
	serving       ServingSinks
	asyncNotify   chan struct{}
	asyncQueue    *coremesh.MPSC[*groupState]
	asyncOverflow atomic.Pointer[groupState]
	snapshotRev   uint64
	closed        bool
	// entryClock, when bound, stamps every entry a hosted Runtime appends as
	// leader. It is the process time base shared with closed timestamps.
	entryClock *hlc.Clock
}

// entryClockRuntime is implemented by Runtimes whose leader stamps can be
// bound to the host's clock.
type entryClockRuntime interface {
	BindEntryClock(*hlc.Clock)
}

// BindEntryClock binds clock to every hosted Runtime and to every Runtime
// added later. It runs on the Host owner; a nil clock is refused.
func (host *Host) BindEntryClock(clock *hlc.Clock) error {
	if host == nil || host.closed {
		return ErrHostClosed
	}
	if clock == nil {
		return ErrInvalidEntryClock
	}
	host.entryClock = clock
	for _, group := range host.order {
		if binder, ok := group.runtime.(entryClockRuntime); ok {
			binder.BindEntryClock(clock)
		}
	}
	return nil
}

// NewHost validates every limit and relationship before allocating the Host.
func NewHost(limits Limits) (*Host, error) {
	return newHost(limits, settleNoLocalWaiters, ServingSinks{})
}

// NewHostWithResultSettlementSink constructs a Host whose published normal
// results are synchronously offered to settle. The sink is called on the Host
// owner goroutine and must follow [raftmember.ResultSettlementSink]. NewHost
// retains the explicit no-local-waiters behavior for non-serving callers.
func NewHostWithResultSettlementSink(
	limits Limits,
	settle raftmember.ResultSettlementSink,
) (*Host, error) {
	if settle == nil {
		return nil, ErrSettlementSinkRequired
	}
	return newHost(limits, settle, ServingSinks{})
}

// NewHostWithServingSinks constructs a Host with result-settlement and
// tracked-proposal lifecycle sinks. Every callback runs on the serialized Host
// owner and must not re-enter Host. Add claims the Runtime's exact applied
// source before ownership transfer; settlement and lifecycle callbacks carry
// that registry/epoch capability until close succeeds and release completes.
func NewHostWithServingSinks(limits Limits, sinks ServingSinks) (*Host, error) {
	if sinks.Settle == nil {
		return nil, ErrSettlementSinkRequired
	}
	if sinks.Proposals == nil {
		return nil, ErrProposalSinkRequired
	}
	if sinks.ProposalGroups == nil {
		return nil, ErrProposalGroupSinkRequired
	}
	if sinks.ProposalPending == nil {
		return nil, ErrProposalPendingRequired
	}
	if sinks.ClaimSource == nil {
		return nil, ErrSourceClaimSinkRequired
	}
	if sinks.ReleaseSource == nil {
		return nil, ErrSourceReleaseSinkRequired
	}
	return newHost(limits, nil, sinks)
}

func newHost(
	limits Limits,
	settle raftmember.ResultSettlementSink,
	serving ServingSinks,
) (*Host, error) {
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	host := &Host{
		limits:          limits,
		groups:          make(map[raftmember.GroupKey]*groupState),
		quiescenceTicks: resolveIdleQuiescenceTicks(limits.IdleQuiescenceTicks),
		incarnation:     limits.BootIncarnation,
		settle:          settle, serving: serving,
		asyncNotify: make(chan struct{}, 1),
		asyncQueue:  coremesh.NewMPSC[*groupState](max(limits.MaxGroups, 2)),
	}
	if serving.Settle != nil {
		host.settle = host.settleOwnedBatch
	}
	host.ready.SendReadHeartbeat = true
	host.readySend = host.enqueueReadyOutbound
	if host.incarnation == 0 {
		host.incarnation = NewBootIncarnation()
	}
	return host, nil
}

func validateLimits(limits Limits) error {
	if limits.MaxGroups <= 0 || limits.MaxGroups > AbsoluteMaxGroups ||
		limits.MaxQueueItems <= 0 || limits.MaxQueueItems > AbsoluteMaxQueueItems ||
		limits.MaxGroupItems <= 0 || limits.MaxGroupItems > AbsoluteMaxGroupItems ||
		limits.MaxOutboxItems <= 0 || limits.MaxOutboxItems > AbsoluteMaxOutboxItems ||
		limits.MaxPendingTicks <= 0 || limits.MaxPendingTicks > AbsoluteMaxPendingTicks ||
		limits.MaxQueueBytes < raftmodel.MaxInboundMessageBytes || limits.MaxQueueBytes > AbsoluteMaxQueueBytes ||
		limits.MaxGroupBytes < raftmodel.MaxInboundMessageBytes || limits.MaxGroupBytes > AbsoluteMaxGroupBytes ||
		limits.MaxOutboxBytes < raftmodel.MaxInboundMessageBytes || limits.MaxOutboxBytes > AbsoluteMaxOutboxBytes ||
		limits.MaxGroupItems > limits.MaxQueueItems || limits.MaxGroupBytes > limits.MaxQueueBytes ||
		limits.MaxPendingTicks > limits.MaxGroupItems {
		return fmt.Errorf("%w: %+v", ErrInvalidLimits, limits)
	}
	return nil
}

// Add transfers ownership of runtime only on success. Failure leaves it with
// the caller. Successful addition forbids every later direct caller use.
func (host *Host) Add(runtime *raftmember.Runtime) error {
	if runtime == nil {
		return ErrGroupNotFound
	}
	return host.addRuntime(runtime)
}

func (host *Host) addRuntime(runtime memberRuntime) error {
	if host == nil || host.closed {
		return ErrHostClosed
	}
	if runtime == nil {
		return ErrGroupNotFound
	}
	identity := runtime.Identity()
	key := identity.Group
	if key == (raftmember.GroupKey{}) || identity.MemberID == 0 || identity.NodeIncarnation == 0 {
		return fmt.Errorf("%w: invalid runtime identity", ErrGroupNotFound)
	}
	if _, exists := host.groups[key]; exists {
		return ErrGroupExists
	}
	if len(host.order) >= host.limits.MaxGroups {
		return ErrHostFull
	}
	if failure := runtime.Failure(); failure != nil {
		return errors.Join(ErrGroupFaulted, failure)
	}
	owner := identity.AppliedSourceOwner()
	var sourceToken raftmember.AppliedSourceToken
	if host.serving.ClaimSource != nil {
		if owner.AllocationGeneration == 0 || owner.StoreID == ([16]byte{}) {
			return fmt.Errorf("%w: incomplete serving runtime identity", ErrSourceOwnerMismatch)
		}
		var claimErr error
		sourceToken, claimErr = host.serving.ClaimSource(owner)
		if claimErr != nil {
			return claimErr
		}
		if sourceToken.RegistryID == 0 || sourceToken.OwnerEpoch == 0 {
			releaseErr := host.serving.ReleaseSource(owner, sourceToken)
			if releaseErr != nil {
				host.groups[key] = &groupState{
					key: key, memberID: identity.MemberID, sourceOwner: owner,
					sourceToken: sourceToken, sourceClaimed: true, retiring: true,
					activeIdx: -1, agreement: &quiescenceAgreement{},
				}
				host.order = append(host.order, host.groups[key])
			}
			return errors.Join(ErrSourceOwnerMismatch, releaseErr)
		}
	}
	group := &groupState{
		key: key, identity: identity, memberID: identity.MemberID, runtime: runtime,
		sourceOwner: owner, sourceToken: sourceToken,
		sourceClaimed: host.serving.ClaimSource != nil,
		activeIdx:     -1,
		agreement:     &quiescenceAgreement{},
	}
	if provider, ok := runtime.(commitMetricsRuntime); ok {
		group.commitMetrics = provider.CommitMetrics()
	}
	if binder, ok := runtime.(entryClockRuntime); ok && host.entryClock != nil {
		binder.BindEntryClock(host.entryClock)
	}
	host.groups[key] = group
	host.order = append(host.order, group)
	host.addToActive(group)
	host.snapshotRev++
	if pipelined, ok := runtime.(pipelinedRuntime); ok && pipelined.Pipelined() {
		pipelined.SetPipelinedWake(func() { host.signalAsync(group) })
	}
	host.wake(group)
	return nil
}

func (host *Host) lookup(key raftmember.GroupKey) (*groupState, error) {
	if host == nil || host.closed {
		return nil, ErrHostClosed
	}
	group := host.groups[key]
	if group == nil {
		return nil, ErrGroupNotFound
	}
	if group.failure != nil {
		return nil, errors.Join(ErrGroupFaulted, group.failure)
	}
	if group.retiring {
		return nil, ErrGroupBusy
	}
	return group, nil
}

// Remove closes and releases one fully quiescent group. The group must have no
// runnable Ready work, queued input, or retained outbound message. A close
// failure keeps the group owned in retiring state so a later Remove can retry;
// successful removal frees its active-group slot for range split/reallocation
// churn. Topology authorization and generation fencing remain caller duties.
func (host *Host) Remove(key raftmember.GroupKey) error {
	if host == nil || host.closed {
		return ErrHostClosed
	}
	group := host.groups[key]
	if group == nil {
		return ErrGroupNotFound
	}
	if group.runtime != nil && group.runtime.HasPendingResultSettlement() {
		return errors.Join(ErrGroupBusy, raftmember.ErrResultSettlementPending)
	}
	if transferRuntime, ok := group.runtime.(interface{ LeaderTransferPending() bool }); ok &&
		transferRuntime.LeaderTransferPending() {
		return ErrGroupBusy
	}
	if !group.retiring {
		if group.runnable || group.items != 0 || group.messages.len() != 0 ||
			group.proposals.len() != 0 || group.ticks != 0 || group.campaigns != 0 ||
			host.hasOutboundFor(key) {
			return ErrGroupBusy
		}
		host.finishTrackedGroup(group, ProposalGroupRemoved)
		group.retiring = true
		host.removeFromActive(group)
		if group.idleQuiescent {
			clearQuiescenceAgreement(group)
			group.idleQuiescent = false
			if host.quiescentGroups > 0 {
				host.quiescentGroups--
			}
		}
		host.snapshotRev++
	}
	if group.runtime != nil {
		if err := group.runtime.Close(); err != nil {
			return err
		}
		group.runtime = nil
	}
	if err := host.releaseGroupSource(group); err != nil {
		return err
	}
	delete(host.groups, key)
	host.snapshotRev++
	for index, candidate := range host.order {
		if candidate != group {
			continue
		}
		copy(host.order[index:], host.order[index+1:])
		host.order[len(host.order)-1] = nil
		host.order = host.order[:len(host.order)-1]
		break
	}
	return nil
}

func (host *Host) releaseGroupSource(group *groupState) error {
	if group == nil || !group.sourceClaimed {
		return nil
	}
	if host.serving.ReleaseSource == nil ||
		group.sourceOwner == (raftmember.AppliedSourceOwner{}) {
		return ErrSourceOwnerMismatch
	}
	if err := host.serving.ReleaseSource(group.sourceOwner, group.sourceToken); err != nil {
		return err
	}
	group.sourceOwner = raftmember.AppliedSourceOwner{}
	group.sourceToken = raftmember.AppliedSourceToken{}
	group.sourceClaimed = false
	return nil
}

func (host *Host) hasOutboundFor(key raftmember.GroupKey) bool {
	for index := host.outbox.head; index < len(host.outbox.items); index++ {
		if host.outbox.items[index].message.Group == key {
			return true
		}
	}
	return false
}

func (host *Host) clearQueues() {
	for _, group := range host.order {
		if group == nil {
			continue
		}
		if group.retiring && group.runtime == nil {
			continue
		}
		group.messages.clear()
		for {
			proposal, ok := group.proposals.pop()
			if !ok {
				break
			}
			host.finishTrackedProposal(group, proposal, ErrHostClosed)
		}
		group.proposals.clear()
		host.finishTrackedGroup(group, ProposalHostClosed)
		group.ticks = 0
		group.campaigns = 0
		group.items = 0
		group.bytes = 0
		group.activeIdx = -1
		clearQuiescenceAgreement(group)
		group.idleQuiescent = false
		group.idleTicks = 0
		group.idleReadIndexPending = 0
		group.idleReadIndexTerm = 0
		group.idleReadIndexLeader = 0
	}
	clear(host.activeOrder)
	host.activeOrder = nil
	host.activeGroupCount.Store(0)
	host.quiescentGroups = 0
	host.queueItems = 0
	host.queueBytes = 0
	host.outbox.clear()
	host.outboxBytes = 0
	for _, group := range host.runnable {
		if group != nil {
			group.runnable = false
		}
	}
	clear(host.runnable)
	host.runnable = nil
	host.runnableHead = 0
}

// Close stops admission, releases every queued payload, and closes every
// adopted Runtime in deterministic insertion order. Failed Runtime closes stay
// owned for retry by a later Close call.
func (host *Host) Close() error {
	if host == nil {
		return nil
	}
	if !host.closed {
		if host.hasPendingResultSettlement() {
			return errors.Join(ErrGroupBusy, raftmember.ErrResultSettlementPending)
		}
		host.closed = true
		host.snapshotRev++
		host.clearQueues()
	}
	var closeErr error
	remaining := false
	for _, group := range host.order {
		if group == nil {
			continue
		}
		if group.runtime != nil {
			if err := group.runtime.Close(); err != nil {
				closeErr = errors.Join(closeErr, err)
				remaining = true
				continue
			}
			group.runtime = nil
		}
		if err := host.releaseGroupSource(group); err != nil {
			closeErr = errors.Join(closeErr, err)
			remaining = true
		}
	}
	if !remaining {
		clear(host.groups)
		clear(host.order)
		host.order = nil
	}
	return closeErr
}

// hasPendingResultSettlement is a read-only close preflight. Callers must own
// the Host. It intentionally does not inspect ordinary queued input: Close may
// terminate inputs, but it may never discard a committed result awaiting its
// exact settlement retry.
func (host *Host) hasPendingResultSettlement() bool {
	if host == nil {
		return false
	}
	for _, group := range host.order {
		if group != nil && group.runtime != nil && group.runtime.HasPendingResultSettlement() {
			return true
		}
	}
	return false
}
