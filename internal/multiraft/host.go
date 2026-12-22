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
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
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

type queuedMessage struct {
	release         func()
	message         *pb.Message
	authority       *raftauthority.Message
	authoritySource uint64
	size            int64
}

type messageQueue struct {
	items []queuedMessage
	head  int
}

func (queue *messageQueue) len() int { return len(queue.items) - queue.head }

func (queue *messageQueue) push(item queuedMessage) {
	queue.compactForPush()
	queue.items = append(queue.items, item)
}

func (queue *messageQueue) pop() (queuedMessage, bool) {
	if queue.head == len(queue.items) {
		return queuedMessage{}, false
	}
	result := queue.items[queue.head]
	queue.items[queue.head] = queuedMessage{}
	queue.head++
	queue.compactAfterPop()
	return result, true
}

func (queue *messageQueue) compactForPush() {
	if queue.head == 0 || len(queue.items) < cap(queue.items) {
		return
	}
	queue.compact()
}

// maxRetainedHostQueueCap bounds the backing slice capacity retained by warm
// message, proposal, and outbound queues across empty transitions. Oversized
// bursts drop back to nil on drain so a one-off spike never pins memory.
const maxRetainedHostQueueCap = 128

func (queue *messageQueue) compactAfterPop() {
	if queue.head == len(queue.items) {
		if cap(queue.items) <= maxRetainedHostQueueCap {
			queue.items = queue.items[:0]
		} else {
			queue.items = nil
		}
		queue.head = 0
		return
	}
	if queue.head >= 64 && queue.head >= len(queue.items)/2 {
		queue.compact()
	}
}

func (queue *messageQueue) compact() {
	copy(queue.items, queue.items[queue.head:])
	live := len(queue.items) - queue.head
	clear(queue.items[live:])
	queue.items = queue.items[:live]
	queue.head = 0
}

func (queue *messageQueue) clear() {
	for _, m := range queue.items[queue.head:] {
		if m.release != nil {
			m.release()
		}
	}
	clear(queue.items)
	queue.items = nil
	queue.head = 0
}

type queuedProposal struct {
	data    []byte
	token   ProposalToken
	tracked bool
}

type proposalQueue struct {
	items []queuedProposal
	head  int
}

func (queue *proposalQueue) len() int { return len(queue.items) - queue.head }

func (queue *proposalQueue) push(item queuedProposal) {
	if queue.head != 0 && len(queue.items) == cap(queue.items) {
		queue.compact()
	}
	queue.items = append(queue.items, item)
}

func (queue *proposalQueue) pop() (queuedProposal, bool) {
	if queue.head == len(queue.items) {
		return queuedProposal{}, false
	}
	result := queue.items[queue.head]
	queue.items[queue.head] = queuedProposal{}
	queue.head++
	if queue.head == len(queue.items) {
		if cap(queue.items) <= maxRetainedHostQueueCap {
			queue.items = queue.items[:0]
		} else {
			queue.items = nil
		}
		queue.head = 0
	} else if queue.head >= 64 && queue.head >= len(queue.items)/2 {
		queue.compact()
	}
	return result, true
}

func (queue *proposalQueue) clear() {
	clear(queue.items)
	queue.items = nil
	queue.head = 0
}

func (queue *proposalQueue) peek() (queuedProposal, bool) {
	if queue.head == len(queue.items) {
		return queuedProposal{}, false
	}
	return queue.items[queue.head], true
}

func (queue *proposalQueue) compact() {
	copy(queue.items, queue.items[queue.head:])
	live := len(queue.items) - queue.head
	clear(queue.items[live:])
	queue.items = queue.items[:live]
	queue.head = 0
}

type inputClass uint8

const (
	inputMessage inputClass = iota
	inputProposal
	inputTick
	inputCampaign
	inputClassCount
)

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

type outboundItem struct {
	message raftmember.OutboundMessage
	size    int64
}

type outboundQueue struct {
	items []outboundItem
	head  int
}

func (queue *outboundQueue) len() int { return len(queue.items) - queue.head }

func (queue *outboundQueue) push(item outboundItem) {
	if queue.head != 0 && len(queue.items) == cap(queue.items) {
		queue.compact()
	}
	queue.items = append(queue.items, item)
}

func (queue *outboundQueue) pop() (outboundItem, bool) {
	if queue.head == len(queue.items) {
		return outboundItem{}, false
	}
	result := queue.items[queue.head]
	queue.items[queue.head] = outboundItem{}
	queue.head++
	if queue.head == len(queue.items) {
		if cap(queue.items) <= maxRetainedHostQueueCap {
			queue.items = queue.items[:0]
		} else {
			queue.items = nil
		}
		queue.head = 0
	} else if queue.head >= 64 && queue.head >= len(queue.items)/2 {
		queue.compact()
	}
	return result, true
}

func (queue *outboundQueue) compact() {
	copy(queue.items, queue.items[queue.head:])
	live := len(queue.items) - queue.head
	clear(queue.items[live:])
	queue.items = queue.items[:live]
	queue.head = 0
}

func (queue *outboundQueue) clear() {
	clear(queue.items)
	queue.items = nil
	queue.head = 0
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

	queueItems  int
	queueBytes  int64
	outbox      outboundQueue
	beats       [4]*raftmodel.HeartbeatSlot
	outboxBytes int64
	ready       raftmember.ReadyWorkspace
	readyGroup  *groupState
	readySend   func(raftmember.OutboundMessage) error
	settle      raftmember.ResultSettlementSink
	serving     ServingSinks
	asyncNotify chan struct{}
	asyncReady  atomic.Pointer[groupState]
	snapshotRev uint64
	closed      bool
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

// signalAsync is the sole worker-side entry point. The intrusive MPSC list
// retains at most one entry per Runtime and does not allocate on completion.
// It never reads scheduler-owned group state, including retirement/close state.
func (host *Host) signalAsync(group *groupState) {
	if !group.asyncQueued.CompareAndSwap(false, true) {
		return
	}
	for {
		head := host.asyncReady.Load()
		group.asyncNext = head
		if host.asyncReady.CompareAndSwap(head, group) {
			break
		}
	}
	select {
	case host.asyncNotify <- struct{}{}:
	default:
	}
}

// AsyncNotify wakes the serialized scheduler when a local append lane finishes.
// The edge is coalesced; WakePipelined drains the exact completed-group set.
func (host *Host) AsyncNotify() <-chan struct{} {
	if host == nil {
		return nil
	}
	return host.asyncNotify
}

// WakePipelined makes only signalled groups runnable. Detaching one finite list
// bounds each owner turn even while append workers keep completing more work.
func (host *Host) WakePipelined() {
	if host == nil || host.closed {
		return
	}
	for group := host.asyncReady.Swap(nil); group != nil; {
		next := group.asyncNext
		group.asyncNext = nil
		// Read next before releasing producer ownership. A completion before
		// this release is covered by the wake below; one after it queues a new
		// edge, so a racing append completion cannot be lost.
		group.asyncQueued.Store(false)
		if group.runtime != nil && group.failure == nil && !group.retiring {
			host.recordActivity(group)
			host.wake(group)
		}
		group = next
	}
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

// EnqueueMessage validates and clones one bounded ordinary peer message.
func (host *Host) EnqueueMessage(key raftmember.GroupKey, message *pb.Message) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	size, err := host.measureInbound(group, message)
	if err != nil {
		return err
	}
	if err := host.admitInput(group, int64(size)); err != nil {
		return err
	}
	owned := raftmodel.CloneMessage(message)
	host.enqueueOwnedMessage(group, owned, size, raftmember.QuiescenceMarker{}, nil)
	return nil
}

// AdoptMessage validates and takes ownership of one already detached ordinary
// peer message. Ownership transfers only when nil is returned. This avoids a
// second maximum-size clone between a hostile-wire decoder and the serialized
// Host ingress owner. The caller must not retain or mutate message after a
// successful call.
func (host *Host) AdoptMessage(key raftmember.GroupKey, message *pb.Message) error {
	return host.AdoptMarkedMessage(key, message, raftmember.QuiescenceMarker{})
}

// AdoptMarkedMessage is AdoptMessage for a message the transport delivered
// with a quiescence marker beside it; the zero marker means none. A present
// marker must be valid and may accompany only an empty-context heartbeat or
// heartbeat response.
func (host *Host) AdoptMarkedMessage(
	key raftmember.GroupKey,
	message *pb.Message,
	marker raftmember.QuiescenceMarker,
) error {
	return host.AdoptRecyclableHeartbeat(key, message, marker, nil)
}

// AdoptRecyclableHeartbeat transfers release on successful admission. Only
// empty heartbeats and eight-byte ReadIndex exchanges can be recycled
// after Step. Longer contexts may still be borrowed by queued replies.
func (host *Host) AdoptRecyclableHeartbeat(key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker, release func()) error {
	if release != nil && !raftmember.CarriesQuiescence(message) && !((message.GetType() == pb.MsgHeartbeat || message.GetType() == pb.MsgHeartbeatResp) && len(message.GetContext()) == 8) {
		return errors.New("multiraft: non-heartbeat release")
	}
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	size, err := host.measureInbound(group, message)
	if err != nil {
		return err
	}
	if marker.Present() && (!marker.Valid() || !raftmember.CarriesQuiescence(message)) {
		return errors.New("multiraft: quiescence marker on a message that cannot carry one")
	}
	if err := host.admitInput(group, int64(size)); err != nil {
		return err
	}
	host.enqueueOwnedMessage(group, message, size, marker, release)
	return nil
}

func (host *Host) measureInbound(group *groupState, message *pb.Message) (int, error) {
	if message == nil || message.GetTo() != group.memberID || message.GetFrom() == 0 ||
		message.GetFrom() == group.memberID || raft.IsLocalMsgTarget(message.GetFrom()) {
		return 0, errors.New("multiraft: message has invalid group route")
	}
	return raftmember.MeasureOrdinaryMessage(message)
}

func (host *Host) enqueueOwnedMessage(
	group *groupState,
	message *pb.Message,
	size int,
	marker raftmember.QuiescenceMarker, release func(),
) {
	if !host.quiescenceKeepalive(group, message, marker) {
		host.recordActivity(group)
	}
	if message.GetType() == pb.MsgHeartbeat {
		// Queue order: the marker belongs to the latest heartbeat queued.
		group.agreement.offered = marker
	}
	group.messages.push(queuedMessage{message: message, size: int64(size), release: release})
	host.chargeInput(group, int64(size))
	host.wake(group)
}

// EnqueueProposal clones one bounded encoded command for later Runtime
// admission. Queueing does not imply leadership or core admission.
func (host *Host) EnqueueProposal(key raftmember.GroupKey, data []byte) error {
	return host.enqueueProposal(key, data, ProposalToken{}, false)
}

// EnqueueTrackedProposal clones one command and atomically queues its fixed
// lifecycle token. Success transfers ownership of both command and token.
func (host *Host) EnqueueTrackedProposal(
	key raftmember.GroupKey,
	data []byte,
	token ProposalToken,
) error {
	if token == (ProposalToken{}) {
		return ErrProposalToken
	}
	if host == nil || host.serving.Proposals == nil ||
		host.serving.ProposalGroups == nil || host.serving.ProposalPending == nil ||
		host.serving.ClaimSource == nil || host.serving.ReleaseSource == nil {
		return ErrProposalSinkRequired
	}
	return host.enqueueProposal(key, data, token, true)
}

func (host *Host) enqueueProposal(
	key raftmember.GroupKey,
	data []byte,
	token ProposalToken,
	tracked bool,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaTransitionFenced {
		return ErrGroupBusy
	}
	if len(data) > raftmodel.MaxProposalCommandBytes {
		return fmt.Errorf("%w: proposal exceeds bound", raftmodel.ErrAdmissionBound)
	}
	if err := host.admitInput(group, int64(len(data))); err != nil {
		return err
	}
	group.proposals.push(queuedProposal{
		data: append([]byte(nil), data...), token: token, tracked: tracked,
	})
	host.chargeInput(group, int64(len(data)))
	host.recordActivity(group)
	host.wake(group)
	return nil
}

// AdoptAuthorityMessage validates and takes ownership of one detached read
// authority control record. Authority traffic shares the ordinary message
// input queue so it cannot bypass Ready ordering or the Host's bounded input
// accounting. A runtime must opt in by implementing authorityRuntime.
func (host *Host) AdoptAuthorityMessage(
	key raftmember.GroupKey,
	message *raftauthority.Message,
) error {
	return host.adoptAuthorityMessage(key, 0, message)
}

// AdoptAuthenticatedAuthorityMessage additionally carries the transport's
// authenticated source member. Runtime uses it to resolve the leader's
// incarnation through an explicit configured source; it never substitutes a
// follower's local boot counter.
func (host *Host) AdoptAuthenticatedAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	return host.adoptAuthorityMessage(key, source, message)
}

func (host *Host) adoptAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if message == nil {
		return errors.New("multiraft: nil authority message")
	}
	if _, ok := group.runtime.(authorityRuntime); !ok {
		return raftauthority.ErrPolicyDisabled
	}
	if source != 0 {
		switch message.Kind {
		case raftauthority.MessageRequest:
			if message.Request.Holder != source {
				return raftauthority.ErrInvalidRequest
			}
		case raftauthority.MessageGrant:
			if message.Grant.Voter != source {
				return raftauthority.ErrInvalidGrant
			}
		default:
			return raftauthority.ErrInvalidWire
		}
	}
	size := raftauthority.CanonicalMessageBytes
	if err := host.admitInput(group, int64(size)); err != nil {
		return err
	}
	slot := raftauthority.TakeMessage(*message)
	group.messages.push(queuedMessage{authority: &slot.Message, release: slot.Release, authoritySource: source, size: int64(size)})
	host.chargeInput(group, int64(size))
	host.recordActivity(group)
	host.wake(group)
	return nil
}

// StartReadAuthorityRound starts the explicitly configured holder protocol
// for one group. Requests are emitted by subsequent bounded RunOne turns so
// the Host's ordinary outbox limits still apply.
func (host *Host) StartReadAuthorityRound(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(authorityRoundRuntime)
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	if err := runtime.StartReadAuthorityRound(); err != nil {
		return err
	}
	host.recordActivity(group)
	host.wake(group)
	return nil
}

// EnsureReadAuthorityRound offers the owner a due-threshold renewal or
// acquisition opportunity. The Runtime decides whether a current token is
// still outside its bounded renewal lead window, so repeated reads do not
// create quorum traffic on every call.
func (host *Host) EnsureReadAuthorityRound(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(authorityEnsureRuntime)
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	if err := runtime.EnsureReadAuthorityRound(); err != nil {
		return err
	}
	if pending, ok := runtime.(authorityOutboundPendingRuntime); !ok || pending.AuthorityOutboundPending() {
		host.recordActivity(group)
		host.wake(group)
	}
	return nil
}

// ReadAuthorityRoundMetrics returns the detached actual protocol counters for
// one group. Diagnostics may call the aggregate Host form below concurrently;
// no Runtime state is mutated.
func (host *Host) ReadAuthorityRoundMetricsFor(key raftmember.GroupKey) (raftmember.ReadAuthorityRoundMetrics, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.ReadAuthorityRoundMetrics{}, err
	}
	runtime, ok := group.runtime.(authorityRoundMetricsRuntime)
	if !ok {
		return raftmember.ReadAuthorityRoundMetrics{}, raftauthority.ErrPolicyDisabled
	}
	return runtime.ReadAuthorityRoundMetrics(), nil
}

// ReadAuthorityRoundMetrics returns the detached counters for every group on
// this Host. The caller must already hold the lane owner when invoking the
// method; ExecutionLanes provides that serialization for production callers.
func (host *Host) ReadAuthorityRoundMetrics() raftmember.ReadAuthorityRoundMetrics {
	if host == nil {
		return raftmember.ReadAuthorityRoundMetrics{}
	}
	var total raftmember.ReadAuthorityRoundMetrics
	for _, group := range host.groups {
		if runtime, ok := group.runtime.(authorityRoundMetricsRuntime); ok {
			metrics := runtime.ReadAuthorityRoundMetrics()
			total.RoundsStarted += metrics.RoundsStarted
			total.RequestsCreated += metrics.RequestsCreated
			total.GrantsAccepted += metrics.GrantsAccepted
		}
	}
	return total
}

// ReadAuthorityEvidence returns one detached per-group authority record in
// this Host's deterministic insertion order. The caller must already hold the
// lane owner; ExecutionLanes provides that serialization for concurrent
// diagnostic snapshots.
func (host *Host) ReadAuthorityEvidence() []raftmember.ReadAuthorityEvidence {
	if host == nil || len(host.order) == 0 {
		return nil
	}
	result := make([]raftmember.ReadAuthorityEvidence, 0, len(host.order))
	for _, group := range host.order {
		if group == nil || group.runtime == nil {
			continue
		}
		if runtime, ok := group.runtime.(authorityEvidenceRuntime); ok {
			result = append(result, runtime.ReadAuthorityEvidence())
		}
	}
	return result
}

// ReadAuthorityToken returns the current holder capability from the exact
// serialized Runtime owner. A missing or disabled runtime is a normal signal
// for the ReadIndex fallback.
func (host *Host) ReadAuthorityToken(
	key raftmember.GroupKey,
) (raftauthority.AuthorityToken, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	provider, ok := group.runtime.(interface {
		ReadAuthorityToken() (raftauthority.AuthorityToken, error)
	})
	if !ok {
		return raftauthority.AuthorityToken{}, raftauthority.ErrPolicyDisabled
	}
	return provider.ReadAuthorityToken()
}

// ValidateReadAuthorityToken performs the serialized final revalidation used
// after a source has captured an immutable data cut. It never extends a token
// or changes the quorum protocol.
func (host *Host) ValidateReadAuthorityToken(
	key raftmember.GroupKey, token raftauthority.AuthorityToken,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	provider, ok := group.runtime.(interface {
		ValidateReadAuthorityToken(raftauthority.AuthorityToken) error
	})
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	return provider.ValidateReadAuthorityToken(token)
}

// tryValidateReadAuthorityToken is called only while an ExecutionLane owns
// its Host lock. Host itself deliberately does not expose this concurrent
// capability: plain Host callers retain the ordinary queued Owner path.
// Validate the local serving identity and leader term under the same lock as
// the Runtime token check so a read cannot cross a role or incarnation edge.
func (host *Host) tryValidateReadAuthorityToken(
	key raftmember.GroupKey,
	memberID, nodeIncarnation, term uint64,
	token raftauthority.AuthorityToken,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.memberID != memberID || group.runtime == nil {
		return raftmodel.ErrNotLeader
	}
	identity := group.sourceOwner
	if identity.Group != key || identity.MemberID != memberID ||
		identity.NodeIncarnation != nodeIncarnation {
		return raftmodel.ErrNotLeader
	}
	status, err := group.runtime.Status()
	if err != nil {
		return err
	}
	if status.MemberID != memberID || status.LeaderID != memberID || status.Term != term {
		return raftmodel.ErrNotLeader
	}
	if token.Group != raftauthorityGroup(key) || token.Term != term ||
		token.Holder != memberID || token.HolderIncarnation != nodeIncarnation {
		return raftauthority.ErrObservationStale
	}
	provider, ok := group.runtime.(interface {
		ValidateReadAuthorityToken(raftauthority.AuthorityToken) error
	})
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	return provider.ValidateReadAuthorityToken(token)
}

type readOnlyStatusRuntime interface {
	StatusReadOnly() (raftmember.RuntimeStatus, bool, error)
}

type readOnlyValidateAuthorityRuntime interface {
	ValidateReadAuthorityTokenReadOnly(raftauthority.AuthorityToken) error
}

type readOnlyPointAuthorityRuntime interface {
	ReadPointAuthorityTokenReadOnly() (raftauthority.AuthorityToken, bool, error)
}

// tryValidateReadAuthorityTokenReadOnly validates token while ExecutionLane
// holds a shared read lock (TryRLock). handled is false when the underlying
// runtime does not support the concurrent read-only edge or has a pending
// leader-transfer refresh that requires the exclusive lane lock.
func (host *Host) tryValidateReadAuthorityTokenReadOnly(
	key raftmember.GroupKey,
	memberID, nodeIncarnation, term uint64,
	token raftauthority.AuthorityToken,
) (handled bool, err error) {
	group, err := host.lookup(key)
	if err != nil {
		return true, err
	}
	if group.memberID != memberID || group.runtime == nil {
		return true, raftmodel.ErrNotLeader
	}
	identity := group.sourceOwner
	if identity.Group != key || identity.MemberID != memberID ||
		identity.NodeIncarnation != nodeIncarnation {
		return true, raftmodel.ErrNotLeader
	}
	statusReader, ok := group.runtime.(readOnlyStatusRuntime)
	if !ok {
		return false, nil
	}
	validator, ok := group.runtime.(readOnlyValidateAuthorityRuntime)
	if !ok {
		return false, nil
	}
	status, statusOK, err := statusReader.StatusReadOnly()
	if err != nil {
		return true, err
	}
	if !statusOK {
		return false, nil
	}
	if status.MemberID != memberID || status.LeaderID != memberID || status.Term != term {
		return true, raftmodel.ErrNotLeader
	}
	if token.Group != raftauthorityGroup(key) || token.Term != term ||
		token.Holder != memberID || token.HolderIncarnation != nodeIncarnation {
		return true, raftauthority.ErrObservationStale
	}
	return true, validator.ValidateReadAuthorityTokenReadOnly(token)
}

// PointReadAdmission is the detached result of one warm point-read attempt.
// Identity and Status come from the same Runtime turn that supplied Token;
// callers must keep using the serving permit and final token validation before
// exposing source bytes.
type PointReadAdmission struct {
	Identity              raftmember.RuntimeIdentity
	Status                raftmember.RuntimeStatus
	Token                 raftauthority.AuthorityToken
	AuthorityRoundAttempt bool
}

// pointReadAdmissionCheck is invoked while the owning execution lane holds
// its lock. It must be pure, nonblocking, and safe for concurrent callers.
type pointReadAdmissionCheck func(
	raftmember.RuntimeIdentity, raftmember.RuntimeStatus, raftauthority.AuthorityToken,
) bool

// tryReadPointAdmission obtains one fresh Runtime status and authority token
// under the lane lock, then invokes the caller's typed concurrent authorization
// predicate before releasing that lock. A missing/expired/unsupported token is
// an ordinary fallback result; no caller is allowed to infer authority from
// this detached status alone.
func (host *Host) tryReadPointAdmission(
	key raftmember.GroupKey,
	expected raftmember.RuntimeIdentity,
	term uint64,
	authorize pointReadAdmissionCheck,
) (admitted, authorized bool, result PointReadAdmission, err error) {
	group, err := host.lookup(key)
	if err != nil {
		return false, false, PointReadAdmission{}, err
	}
	if group.runtime == nil || group.identity != expected || group.memberID != expected.MemberID {
		return false, false, PointReadAdmission{}, raftmodel.ErrNotLeader
	}
	status, err := group.runtime.Status()
	if err != nil {
		return false, false, PointReadAdmission{}, err
	}
	if status.MemberID != expected.MemberID || status.LeaderID != expected.MemberID ||
		status.Term != term {
		return false, false, PointReadAdmission{Identity: group.identity, Status: status}, raftmodel.ErrNotLeader
	}
	provider, ok := group.runtime.(interface {
		ReadAuthorityToken() (raftauthority.AuthorityToken, error)
	})
	if !ok {
		return false, false, PointReadAdmission{}, nil
	}
	token, tokenErr := provider.ReadAuthorityToken()
	if tokenErr != nil || token.Group != raftauthorityGroup(key) ||
		token.Term != status.Term || token.Holder != expected.MemberID ||
		token.HolderIncarnation != expected.NodeIncarnation {
		// The serialized Owner performs the legacy authorization before offering
		// its bounded acquisition/renewal. Let that path handle a token miss so a
		// concurrent caller cannot start protocol work before its serving gate.
		return false, false, PointReadAdmission{}, nil
	}
	result = PointReadAdmission{Identity: group.identity, Status: status, Token: token}
	if authorize == nil {
		result.AuthorityRoundAttempt = host.offerPointReadAuthority(group)
		return true, true, result, nil
	}
	if !authorize(group.identity, status, token) {
		return true, false, result, nil
	}
	result.AuthorityRoundAttempt = host.offerPointReadAuthority(group)
	return true, true, result, nil
}

// tryReadPointAdmissionReadOnly performs steady-state warm point-read
// admission while ExecutionLane holds a shared read lock (TryRLock). handled is
// false whenever the runtime needs an exclusive mutation edge (token renewal
// lead window, expired/missing token, pending outbound authority, pending
// leader transfer, or a test stub without read-only support).
func (host *Host) tryReadPointAdmissionReadOnly(
	key raftmember.GroupKey,
	expected raftmember.RuntimeIdentity,
	term uint64,
	authorize pointReadAdmissionCheck,
) (handled, admitted, authorized bool, result PointReadAdmission, err error) {
	group, err := host.lookup(key)
	if err != nil {
		return true, false, false, PointReadAdmission{}, err
	}
	if group.runtime == nil || group.identity != expected || group.memberID != expected.MemberID {
		return true, false, false, PointReadAdmission{}, raftmodel.ErrNotLeader
	}
	statusReader, ok := group.runtime.(readOnlyStatusRuntime)
	if !ok {
		return false, false, false, PointReadAdmission{}, nil
	}
	tokenReader, ok := group.runtime.(readOnlyPointAuthorityRuntime)
	if !ok {
		return false, false, false, PointReadAdmission{}, nil
	}
	status, statusOK, err := statusReader.StatusReadOnly()
	if err != nil {
		return true, false, false, PointReadAdmission{}, err
	}
	if !statusOK {
		return false, false, false, PointReadAdmission{}, nil
	}
	if status.MemberID != expected.MemberID || status.LeaderID != expected.MemberID ||
		status.Term != term {
		return true, false, false, PointReadAdmission{Identity: group.identity, Status: status}, raftmodel.ErrNotLeader
	}
	token, needsExclusive, tokenErr := tokenReader.ReadPointAuthorityTokenReadOnly()
	if needsExclusive {
		return false, false, false, PointReadAdmission{}, nil
	}
	if tokenErr != nil || token.Group != raftauthorityGroup(key) ||
		token.Term != status.Term || token.Holder != expected.MemberID ||
		token.HolderIncarnation != expected.NodeIncarnation {
		return true, false, false, PointReadAdmission{}, nil
	}
	result = PointReadAdmission{Identity: group.identity, Status: status, Token: token}
	if authorize != nil && !authorize(group.identity, status, token) {
		return true, true, false, result, nil
	}
	return true, true, true, result, nil
}

// offerPointReadAuthority gives a warm read the same bounded renewal
// opportunity as the serialized Owner path. A pending authority packet is
// signaled through the existing coalesced async edge so an idle Owner wakes
// immediately; no per-read notification is emitted when there is no packet.
func (host *Host) offerPointReadAuthority(group *groupState) bool {
	if host == nil || group == nil {
		return false
	}
	ensure, ok := group.runtime.(authorityEnsureRuntime)
	if !ok {
		return false
	}
	if err := ensure.EnsureReadAuthorityRound(); err != nil {
		// Renewal is advisory for a read that already holds a valid token. Do
		// not wake the serialized owner for an Ensure failure; the unchanged
		// token still goes through the cut's final validation before use.
		return true
	}
	pending, pendingOK := group.runtime.(authorityOutboundPendingRuntime)
	if !pendingOK {
		// Preserve the established optional-interface behavior. Without a
		// non-destructive pending probe the serialized Owner must receive a
		// conservative wake after a successful Ensure. Signal the coalesced
		// async edge as well so a sleeping scheduler observes that wake.
		host.recordActivity(group)
		host.wake(group)
		host.signalAsync(group)
		return true
	}
	if pending.AuthorityOutboundPending() {
		host.recordActivity(group)
		host.wake(group)
		host.signalAsync(group)
	}
	return true
}

// ProposeControl synchronously admits one bounded, caller-authorized control
// command to the local core. Unlike EnqueueProposal, success means admission
// has occurred, so a caller can suppress in-flight retries without retaining
// commands the core actually refused. Success still does not imply commit.
func (host *Host) ProposeControl(key raftmember.GroupKey, data []byte) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaTransitionFenced || group.schemaQuiescing || group.schemaQuiesced {
		return ErrGroupBusy
	}
	if len(data) > raftmodel.MaxProposalCommandBytes {
		return fmt.Errorf("%w: proposal exceeds bound", raftmodel.ErrAdmissionBound)
	}
	host.recordActivity(group)
	err = group.runtime.Propose(data)
	host.finishDirectControl(group, err)
	return err
}

// ProposeClockTick appends one clock tick to the group and returns its stamp.
// A tick carries no command; applying it only raises the commit clock, which
// lets an idle group close a timestamp a stale read is waiting for.
func (host *Host) ProposeClockTick(key raftmember.GroupKey) (hlc.Timestamp, error) {
	group, err := host.lookup(key)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	if group.schemaTransitionFenced || group.schemaQuiescing || group.schemaQuiesced {
		return hlc.Timestamp{}, ErrGroupBusy
	}
	host.recordActivity(group)
	stamp, err := group.runtime.ProposeClockTick()
	host.finishDirectControl(group, err)
	return stamp, err
}

// ProposeConfChange synchronously admits one caller-authorized membership
// operation. Control input is intentionally not queued: the caller must drive
// and retry after ErrReadyPending, preventing stale topology intent from
// lingering behind unrelated work.
func (host *Host) ProposeConfChange(key raftmember.GroupKey, change pb.ConfChangeI) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	host.recordActivity(group)
	err = group.runtime.ProposeConfChange(change)
	host.finishDirectControl(group, err)
	return err
}

// ReadIndex synchronously starts one bounded quorum-confirmed read barrier.
// The exact terminal outcome is returned by a later RunOne Progress value.
func (host *Host) ReadIndex(key raftmember.GroupKey, context []byte) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	host.recordActivity(group)
	err = group.runtime.ReadIndex(context)
	if err == nil {
		group.idleReadIndexPending++
		if status, statusErr := group.runtime.Status(); statusErr == nil {
			group.idleReadIndexTerm = status.Term
			group.idleReadIndexLeader = status.LeaderID
		}
	}
	host.finishDirectControl(group, err)
	return err
}

// Publication returns the group's detached atomically published apply cut.
func (host *Host) Publication(key raftmember.GroupKey) (raftmodel.Publication, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmodel.Publication{}, err
	}
	return group.runtime.Publication()
}

// ConfigurationReplay obtains the group's durable configuration replay
// capability while the caller owns the Host. The capability may subsequently
// verify entries independently of the Runtime's serialized execution.
func (host *Host) ConfigurationReplay(key raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error) {
	group, err := host.lookup(key)
	if err != nil {
		return nil, err
	}
	source, ok := group.runtime.(configurationReplayRuntime)
	if !ok {
		return nil, nil
	}
	return source.ConfigurationReplay()
}

// DurablePromotion returns the exact bounded durable-log witness for an
// unapplied target promotion.
func (host *Host) DurablePromotion(
	key raftmember.GroupKey,
	target uint64,
) (raftmember.DurablePromotionProof, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.DurablePromotionProof{}, false, err
	}
	return group.runtime.DurablePromotion(target)
}

// SnapshotState returns one group's coherent durable state for control-plane
// verification of an installed certified learner base.
func (host *Host) SnapshotState(key raftmember.GroupKey) (replicatedstate.State, error) {
	group, err := host.lookup(key)
	if err != nil {
		return replicatedstate.State{}, err
	}
	return group.runtime.SnapshotState()
}

// SnapshotAuthorizationFence returns one group's fixed-width durable serving
// metadata without acquiring or scanning a full state snapshot.
func (host *Host) SnapshotAuthorizationFence(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotFence, error) {
	group, err := host.lookup(key)
	if err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	return group.runtime.SnapshotAuthorizationFence()
}

// PublishedLogicalEpochs returns the applied command epochs for one group.
// A runtime that does not publish them reports ok false so admission keeps
// its existing fence check.
func (host *Host) PublishedLogicalEpochs(
	key raftmember.GroupKey,
) (policy, protection, ownership, schema, routing, generation uint64, ok bool) {
	group, err := host.lookup(key)
	if err != nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	source, implemented := group.runtime.(logicalEpochRuntime)
	if !implemented {
		return 0, 0, 0, 0, 0, 0, false
	}
	return source.PublishedLogicalEpochs()
}

// SnapshotBaseCertificate returns the exact immutable certificate retained by
// one member's current WAL generation.
func (host *Host) SnapshotBaseCertificate(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotBaseCertificate, error) {
	group, err := host.lookup(key)
	if err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	source, ok := group.runtime.(snapshotBaseRuntime)
	if !ok {
		return replicatedstate.SnapshotBaseCertificate{}, nil
	}
	return source.SnapshotBaseCertificate()
}

// Status returns one group's detached local Raft status.
func (host *Host) Status(key raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.RuntimeStatus{}, err
	}
	return group.runtime.Status()
}

// ObserveDivergence reports changes of the divergence key's local replica
// knows of as leader, on the Host's owner.
func (host *Host) ObserveDivergence(key raftmember.GroupKey, changed func(*raftmodel.ReplicaDivergence)) {
	if group, err := host.lookup(key); err == nil {
		if runtime, ok := group.runtime.(digestRuntime); ok {
			runtime.ObserveDivergence(changed)
		}
	}
}

// DigestStatus returns the outcome of the digest checks key's local replica
// ran as leader.
func (host *Host) DigestStatus(key raftmember.GroupKey) raftmodel.ReplicaDigestStatus {
	if group, err := host.lookup(key); err == nil {
		if runtime, ok := group.runtime.(digestRuntime); ok {
			return runtime.DigestStatus()
		}
	}
	return raftmodel.ReplicaDigestStatus{}
}

// Progress returns one member's allocation-free replication progress from the
// local leader.
func (host *Host) Progress(
	key raftmember.GroupKey,
	memberID uint64,
) (raftmodel.MemberProgress, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmodel.MemberProgress{}, false, err
	}
	return group.runtime.Progress(memberID)
}

// PrepareLeaderTransfer reserves an authorized leadership handoff without
// entering RawNode. The returned guard is the only capability accepted by the
// readiness, admission, and cancellation methods below.
func (host *Host) PrepareLeaderTransfer(
	key raftmember.GroupKey, transferee uint64,
) (raftmember.LeaderTransferGuard, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	if group.schemaQuiescing || group.schemaQuiesced {
		// Do not let a retained transfer prepare after schema quiescence has
		// fenced scheduling.  Preparation revokes authority and would leave an
		// admitted handoff unable to observe the protocol edges needed to settle.
		return raftmember.LeaderTransferGuard{}, ErrGroupBusy
	}
	guard, err := group.runtime.PrepareLeaderTransfer(transferee)
	host.finishDirectControl(group, err)
	if err == nil {
		host.recordActivity(group)
		host.wake(group)
	}
	return guard, err
}

// CheckLeaderTransferReady performs the final admission check for a retained
// handoff guard. It does not reserve a protocol input or call RawNode input.
func (host *Host) CheckLeaderTransferReady(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing || group.schemaQuiesced {
		// Schema quiescence owns the group's scheduling fence. Do not probe the
		// Runtime with a stale guard after SQL handles have been removed.
		return ErrGroupBusy
	}
	err = group.runtime.CheckLeaderTransferReady(guard)
	host.finishDirectControl(group, err)
	return err
}

// TransferLeader synchronously consumes a prepared guard at the RawNode
// admission boundary. A nil result means only that the local core accepted
// the request; LeaderTransferOutcome reports how it settles.
func (host *Host) TransferLeader(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing || group.schemaQuiesced {
		// Keep a retained pre-admission guard from crossing into RawNode while
		// schema replacement has fenced the group. Cancellation remains allowed
		// through its separate narrow lifecycle path.
		return ErrGroupBusy
	}
	host.recordActivity(group)
	err = group.runtime.TransferLeader(guard)
	host.finishDirectControl(group, err)
	if err == nil {
		host.observeTrackedLeadership(group)
	}
	return err
}

// LeaderTransferOutcome reports how the transfer that TransferLeader admitted
// under guard settled. settled is false while RawNode still holds it; the
// Runtime settles it within raftmember.LeaderTransferAbortTicks leader ticks.
// A Runtime without a RawNode handoff window settles at admission.
func (host *Host) LeaderTransferOutcome(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) (raftmember.LeaderTransferOutcome, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.LeaderTransferOutcome{}, false, err
	}
	runtime, ok := group.runtime.(leaderTransferOutcomeRuntime)
	if !ok {
		return raftmember.LeaderTransferOutcome{Result: raftmember.LeaderTransferCompleted}, true, nil
	}
	outcome, settled, err := runtime.LeaderTransferOutcomeFor(guard)
	if err != nil {
		// Purges a failed Runtime. A plain poll does not wake the group: the
		// owner polls on its own turns.
		host.finishDirectControl(group, err)
		return raftmember.LeaderTransferOutcome{}, false, err
	}
	if settled && outcome.Result == raftmember.LeaderTransferNotEffective {
		// The abort reopened proposal admission; held proposals may run.
		host.wake(group)
	}
	return outcome, settled, nil
}

// CancelLeaderTransfer releases one matching pre-admission guard. It does not
// cross the Ready boundary and can therefore settle a queued request while
// ordinary protocol work remains pending.
func (host *Host) CancelLeaderTransfer(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	host.recordActivity(group)
	err = group.runtime.CancelLeaderTransfer(guard)
	host.finishDirectControl(group, err)
	return err
}

func (host *Host) finishDirectControl(group *groupState, controlErr error) {
	if group == nil || group.runtime == nil {
		return
	}
	failure := group.runtime.Failure()
	if failure != nil || errors.Is(controlErr, raftmember.ErrRuntimeFailed) ||
		errors.Is(controlErr, raftmember.ErrRuntimeClosed) {
		if failure != nil {
			group.failure = failure
		} else {
			group.failure = controlErr
		}
		host.purgeGroup(group)
		return
	}
	if controlErr == nil || errors.Is(controlErr, raftmodel.ErrReadyPending) {
		// A direct control refused at the Ready boundary is still authoritative
		// runnable evidence. Wake the group so its owner can drain that Ready and
		// retry the retained control without waiting for an unrelated input edge.
		host.wake(group)
	}
}

// RequestTick retains one exact logical tick. Tick debt is bounded, counted as
// queue items, and serviced one tick per scheduling turn. An idle-quiescent
// group skips ticking without error until substantive activity or WakeGroup
// resumes it.
func (host *Host) RequestTick(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing {
		return ErrGroupBusy
	}
	if group.idleQuiescent {
		return nil
	}
	if group.ticks >= host.limits.MaxPendingTicks {
		return ErrQueueFull
	}
	if err := host.admitInput(group, 0); err != nil {
		return err
	}
	group.ticks++
	host.chargeInput(group, 0)
	host.wake(group)
	return nil
}

func (host *Host) FenceCommittedSchemaGeneration(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiesced || group.retiring {
		return ErrGroupBusy
	}
	group.schemaTransitionFenced = true
	return nil
}

// QuiesceSQLGeneration removes one idle group from scheduling while retaining
// its WAL, RawNode, member incarnation, and replication progress.
func (host *Host) QuiesceSQLGeneration(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(schemaGenerationRuntime)
	if !ok || group.schemaQuiesced || group.retiring {
		return ErrGroupBusy
	}
	if transferRuntime, ok := group.runtime.(interface{ LeaderTransferPending() bool }); ok &&
		transferRuntime.LeaderTransferPending() {
		// A schema-generation swap cannot strand either phase of the transfer
		// guard. The owner must cancel a pre-admission request first; an admitted
		// RawNode handoff remains protocol-owned until its status edge settles.
		return ErrGroupBusy
	}
	// Latch the intent before checking idleness. Owner-level generation
	// fencing has already stopped user work; this scheduler fence prevents the
	// periodic pulse and peer traffic from replenishing scheduler debt while
	// previously admitted work drains. The serialized Owner deliberately drops
	// ordinary peer packets during this bounded window; Raft repairs that loss
	// after the exact target generation is installed.
	group.schemaQuiescing = true
	if group.items != 0 ||
		group.messages.len() != 0 || group.proposals.len() != 0 || group.ticks != 0 ||
		group.campaigns != 0 || group.runtime.HasPendingResultSettlement() {
		return ErrGroupBusy
	}
	if err = runtime.QuiesceSQLGeneration(); err != nil {
		// Runtime is the final authority for RawNode Ready/read state that is
		// intentionally not duplicated in Host counters. Keep the group runnable
		// so an ErrReadyPending-style refusal drains that exact lifecycle before
		// the caller retries the quiescence fence.
		host.wake(group)
		return errors.Join(ErrGroupBusy, err)
	}
	group.schemaQuiesced = true
	group.runnable = false
	host.removeFromActive(group)
	if group.idleQuiescent {
		clearQuiescenceAgreement(group)
		group.idleQuiescent = false
		if host.quiescentGroups > 0 {
			host.quiescentGroups--
		}
	}
	host.snapshotRev++
	return nil
}

func (host *Host) ObserveSchemaTransition(
	key raftmember.GroupKey, command []byte,
) (uint64, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return 0, false, err
	}
	observer, ok := group.runtime.(schemaTransitionObserver)
	if !ok || group.schemaQuiesced {
		return 0, false, ErrGroupBusy
	}
	return observer.ObserveSchemaTransition(command)
}

// InstallSQLGeneration publishes the exact target SQL handles into a quiesced
// group and resumes its existing Raft runtime without reconstructing RawNode.
func (host *Host) InstallSQLGeneration(
	key raftmember.GroupKey,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(schemaGenerationRuntime)
	if !ok || !group.schemaQuiesced || database == nil || apply == nil {
		return ErrGroupBusy
	}
	if err = runtime.InstallSQLGeneration(database, apply, expectedSQL, expectedApply); err != nil {
		return err
	}
	// Runtime.InstallSQLGeneration refreshes the manifest digest as part of the
	// same serialized lane turn. Keep the detached admission identity aligned
	// before making the resumed group runnable.
	group.identity = group.runtime.Identity()
	group.schemaQuiesced = false
	group.schemaQuiescing = false
	group.schemaTransitionFenced = false
	host.addToActive(group)
	host.recordActivity(group)
	host.snapshotRev++
	host.wake(group)
	return nil
}

// RequestCampaign retains one exact campaign request. Requests are not
// coalesced because doing so would change protocol input semantics.
func (host *Host) RequestCampaign(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing || group.schemaTransitionFenced {
		return ErrGroupBusy
	}
	if err := host.admitInput(group, 0); err != nil {
		return err
	}
	group.campaigns++
	host.chargeInput(group, 0)
	host.recordActivity(group)
	host.wake(group)
	return nil
}

func (host *Host) admitInput(group *groupState, size int64) error {
	if group.schemaQuiescing || group.schemaQuiesced {
		return ErrGroupBusy
	}
	if size < 0 || group.items >= host.limits.MaxGroupItems || host.queueItems >= host.limits.MaxQueueItems ||
		size > host.limits.MaxGroupBytes-group.bytes || size > host.limits.MaxQueueBytes-host.queueBytes {
		return ErrQueueFull
	}
	return nil
}

func (host *Host) chargeInput(group *groupState, size int64) {
	group.items++
	group.bytes += size
	host.queueItems++
	host.queueBytes += size
}

func (host *Host) releaseInput(group *groupState, size int64) {
	group.items--
	group.bytes -= size
	host.queueItems--
	host.queueBytes -= size
}

func (host *Host) runnableLen() int { return len(host.runnable) - host.runnableHead }

func (host *Host) wake(group *groupState) {
	if group == nil || group.runnable || group.runtime == nil || group.failure != nil || group.retiring {
		return
	}
	if host.runnableHead != 0 && len(host.runnable) == cap(host.runnable) {
		copy(host.runnable, host.runnable[host.runnableHead:])
		live := len(host.runnable) - host.runnableHead
		clear(host.runnable[live:])
		host.runnable = host.runnable[:live]
		host.runnableHead = 0
	}
	group.runnable = true
	host.runnable = append(host.runnable, group)
}

func (host *Host) popRunnable() *groupState {
	if host.runnableHead == len(host.runnable) {
		return nil
	}
	group := host.runnable[host.runnableHead]
	host.runnable[host.runnableHead] = nil
	host.runnableHead++
	if host.runnableHead == len(host.runnable) {
		// Retain the bounded backing array. A hot group is normally woken again
		// after this pop; dropping the slice here would allocate a new runnable
		// queue on every Ready/input micro-step.
		host.runnable = host.runnable[:0]
		host.runnableHead = 0
	} else if host.runnableHead >= 64 && host.runnableHead >= len(host.runnable)/2 {
		copy(host.runnable, host.runnable[host.runnableHead:])
		live := len(host.runnable) - host.runnableHead
		clear(host.runnable[live:])
		host.runnable = host.runnable[:live]
		host.runnableHead = 0
	}
	if group != nil {
		group.runnable = false
	}
	return group
}

func (host *Host) nextInputClass(group *groupState) (inputClass, bool) {
	if group == nil {
		return 0, false
	}
	for checked := inputClass(0); checked < inputClassCount; checked++ {
		class := (group.nextClass + checked) % inputClassCount
		switch class {
		case inputMessage:
			if group.messages.len() != 0 {
				return class, true
			}
		case inputProposal:
			if group.proposals.len() != 0 {
				return class, true
			}
		case inputTick:
			if group.ticks != 0 {
				return class, true
			}
		case inputCampaign:
			if group.campaigns != 0 {
				return class, true
			}
		}
	}
	return 0, false
}

// RunOne performs at most one Ready lifecycle operation, consumes one queued
// non-proposal input, or admits one bounded prefix of currently queued normal
// proposals. It never waits for a proposal to join a batch: the group's next
// scheduler turn captures Ready. Only explicitly runnable groups are visited,
// in persistent FIFO round-robin order; idle groups consume no scheduler
// scans. A group blocked by outbox capacity does not prevent another group
// from progressing.
func (host *Host) RunOne() (Progress, bool, error) {
	return host.runOneForLane(nil)
}

func (host *Host) runOneForLane(lane *executionLane) (Progress, bool, error) {
	if host == nil || host.closed {
		return Progress{}, false, ErrHostClosed
	}
	count := host.runnableLen()
	if count == 0 {
		return Progress{}, false, nil
	}
	blockedOutbox := false
	for range count {
		group := host.popRunnable()
		if group == nil || group.runtime == nil || group.failure != nil || group.retiring ||
			group.schemaQuiesced {
			continue
		}
		slot := group.readAuthoritySlot
		if lane != nil && slot != nil && slot.Load() != nil {
			slot.Store(nil)
		}
		progress, done, outboxFull, cont, err := host.runRunnableGroup(group)
		if lane != nil {
			if lane.host.snapshotRev != lane.readAuthorityRev {
				lane.syncReadAuthorityTableLocked()
			} else if slot != nil {
				lane.storeReadAuthoritySlotLocked(group, slot)
			}
		}
		if outboxFull {
			blockedOutbox = true
		}
		if cont {
			continue
		}
		return progress, done, err
	}
	if blockedOutbox {
		return Progress{}, false, ErrOutboxFull
	}
	return Progress{}, false, nil
}

func (host *Host) runRunnableGroup(group *groupState) (progress Progress, done, outboxFull, cont bool, err error) {
	if err := host.drainAuthorityOutbound(group); err != nil {
		if errors.Is(err, ErrOutboxFull) {
			host.wake(group)
			return Progress{}, false, true, true, nil
		}
		return Progress{Group: group.key, Kind: ProgressMessage}, true, false, false, err
	}
	lateJoinQueued := 0
	lateJoinMissed := false
	if !group.lateJoinUsed {
		if windowRuntime, ok := group.runtime.(proposalWindowRuntime); ok {
			windowOpen, remainingEntries, remainingBytes := windowRuntime.NormalProposalWindow()
			if windowOpen && group.proposals.len() != 0 {
				lateJoinQueued = group.proposals.len()
				if next, present := host.nextInputClass(group); present && next == inputProposal {
					remainingEntries = min(remainingEntries, raftmodel.MaxProposalBatchEntries)
					remainingBytes = min(remainingBytes, raftmodel.MaxProposalBatchBytes)
					progress, consumed, inputErr := host.runInputBounded(
						group, remainingEntries, remainingBytes, true,
					)
					if consumed {
						group.lateJoinUsed = true
						progress.LateJoinQueued = lateJoinQueued
						progress.LateJoinUsed = true
						progress.LateJoinEntries = progress.ProposalCount
						if errors.Is(inputErr, raftmember.ErrRuntimeFailed) || errors.Is(inputErr, raftmember.ErrRuntimeClosed) {
							group.failure = inputErr
							progress.Kind = ProgressFault
							host.purgeGroup(group)
						} else {
							if progress.Kind != ProgressProposal {
								host.observeTrackedLeadership(group)
							}
							host.wake(group)
						}
						return progress, true, false, false, inputErr
					}
					// A queued proposal that cannot fit the remaining bounded
					// window still consumes this one opportunity. Capture the
					// existing Ready in this Host turn without retrying the same
					// prefix indefinitely.
					group.lateJoinUsed = true
					lateJoinMissed = true
				}
				// A message, tick, or campaign is the next input class. Ready
				// capture therefore wins and closes the normal-proposal window.
				lateJoinMissed = true
			}
		}
	}
	host.readyGroup = group
	ready, err := group.runtime.DriveReady(&host.ready, host.readySend, host.settle)
	host.readyGroup = nil
	if err != nil {
		if errors.Is(err, ErrOutboxFull) {
			host.wake(group)
			return Progress{}, false, true, true, nil
		}
		if failure := group.runtime.Failure(); failure != nil ||
			errors.Is(err, raftmember.ErrRuntimeFailed) || errors.Is(err, raftmember.ErrRuntimeClosed) {
			if failure != nil {
				group.failure = failure
			} else {
				group.failure = err
			}
			host.purgeGroup(group)
			progress := Progress{Group: group.key, Kind: ProgressFault}
			host.observeCommitProgress(group, &progress)
			return progress, true, false, false, err
		}
		// Persistence and other nonterminal boundary errors retain their exact
		// Runtime phase. Re-wake the group so an explicit later RunOne can retry.
		host.wake(group)
		return Progress{Group: group.key, Kind: ProgressReady}, false, false, false, err
	}
	host.refreshTrackedPending(group)
	host.observeTrackedLeadership(group)
	if ready.Progressed() {
		// Only the capture step closes the current normal-proposal window. A
		// pipelined Runtime may first drain a retained outbound message or
		// apply step while the Ready remains uncaptured; keep the marker through
		// those lifecycle turns so the next proposal cannot join twice.
		if ready.Kind == raftmember.DriveCaptured ||
			ready.Kind == raftmember.DriveReadStatesFinished {
			group.lateJoinUsed = false
		}
		host.wake(group)
		progress := Progress{
			Group: group.key, Kind: ProgressReady, ReadyKind: ready.Kind,
			CapturedProposalCount: ready.ProposalCount,
			CapturedProposalBytes: ready.ProposalBytes,
			LateJoinQueued:        lateJoinQueued, LateJoinMissed: lateJoinMissed,
			AppliedCount: ready.Applied.Len(), AppliedFirst: ready.Applied.FirstIndex(),
			AppliedLast:  ready.Applied.LastIndex(),
			ReadOutcomes: ready.ReadOutcomes,
		}
		host.observeCommitProgress(group, &progress)
		if len(ready.ReadOutcomes) != 0 {
			if len(ready.ReadOutcomes) >= group.idleReadIndexPending {
				group.idleReadIndexPending = 0
			} else {
				group.idleReadIndexPending -= len(ready.ReadOutcomes)
			}
			host.recordActivity(group)
		} else if ready.Applied.Len() != 0 || ready.ProposalCount != 0 ||
			progress.CommitAdvancements != 0 || progress.CommittedEntries != 0 {
			host.recordActivity(group)
		}
		return progress, true, false, false, nil
	}
	if group.lateJoinUsed {
		// A late-join admission owns the next lifecycle turn even when an
		// asynchronous Runtime has not exposed CaptureReady yet. Do not
		// consume another proposal through the ordinary input path.
		host.wake(group)
		return Progress{}, false, false, false, nil
	}

	progress, consumed, inputErr := host.runInput(group)
	if !consumed {
		host.maybeEnterIdleQuiescence(group)
		return Progress{}, false, false, true, nil
	}
	if errors.Is(inputErr, raftmember.ErrRuntimeFailed) || errors.Is(inputErr, raftmember.ErrRuntimeClosed) {
		group.failure = inputErr
		progress.Kind = ProgressFault
		host.purgeGroup(group)
	} else {
		if progress.Kind != ProgressProposal {
			host.observeTrackedLeadership(group)
		}
		host.wake(group)
	}
	return progress, true, false, false, inputErr
}

// settleNoLocalWaiters is the Host's explicit settlement sink while this
// package remains non-serving. Host exposes no API that can register a local
// command waiter, so validating and acknowledging the whole applied range is
// sufficient. A serving layer must replace this sink with its waiter registry.
func settleNoLocalWaiters(batch raftmember.AppliedBatch) error {
	if batch.Len() <= 0 || batch.FirstIndex() == 0 ||
		batch.LastIndex() < batch.FirstIndex() ||
		batch.FinalPublication().Applied != batch.LastIndex() {
		return errors.New("multiraft: invalid applied result range")
	}
	for index := 0; index < batch.Len(); index++ {
		entry, ok := batch.Entry(index)
		if !ok || entry.Meta.Index != batch.FirstIndex()+uint64(index) {
			return errors.New("multiraft: invalid applied result entry")
		}
	}
	return nil
}

func (host *Host) settleOwnedBatch(batch raftmember.AppliedBatch) error {
	if host == nil {
		return ErrSourceOwnerMismatch
	}
	group := host.readyGroup
	if group == nil || group.runtime == nil || group.retiring ||
		host.serving.Settle == nil || !group.sourceClaimed ||
		group.sourceOwner == (raftmember.AppliedSourceOwner{}) ||
		group.sourceToken.RegistryID == 0 || group.sourceToken.OwnerEpoch == 0 ||
		batch.Source().Owner() != group.sourceOwner || batch.Group() != group.key {
		return ErrSourceOwnerMismatch
	}
	return host.serving.Settle(group.sourceOwner, group.sourceToken, batch)
}

func (host *Host) finishTrackedProposal(
	group *groupState,
	proposal queuedProposal,
	cause error,
) {
	if host == nil || group == nil || !proposal.tracked || host.serving.Proposals == nil {
		return
	}
	host.serving.Proposals(ProposalAdmission{
		Group:       group.key,
		SourceOwner: group.sourceOwner, SourceToken: group.sourceToken,
		Token: proposal.token, Admitted: cause == nil, Cause: cause,
	})
}

func (host *Host) finishTrackedGroup(
	group *groupState,
	reason ProposalGroupTerminationReason,
) {
	if host == nil || group == nil || host.serving.ProposalGroups == nil {
		return
	}
	host.serving.ProposalGroups(ProposalGroupTermination{
		Group:       group.key,
		SourceOwner: group.sourceOwner, SourceToken: group.sourceToken, Reason: reason,
	})
	group.trackedLeaderTerm = 0
}

func (host *Host) refreshTrackedPending(group *groupState) {
	if host == nil || group == nil || group.trackedLeaderTerm == 0 ||
		host.serving.ProposalPending == nil {
		return
	}
	if !host.serving.ProposalPending(group.sourceOwner, group.sourceToken) {
		group.trackedLeaderTerm = 0
	}
}

func (host *Host) observeTrackedLeadership(group *groupState) {
	if host == nil || group == nil || group.runtime == nil ||
		group.trackedLeaderTerm == 0 || host.serving.ProposalGroups == nil {
		return
	}
	status, err := group.runtime.Status()
	if err != nil || status.MemberID != group.memberID ||
		status.LeaderID != group.memberID || status.RaftState != raft.StateLeader ||
		status.Term != group.trackedLeaderTerm {
		host.finishTrackedGroup(group, ProposalGroupLeadershipLost)
	}
}

func (host *Host) preflightTrackedProposal(group *groupState) (uint64, error) {
	if group == nil || group.runtime == nil {
		return 0, ErrGroupNotFound
	}
	status, err := group.runtime.Status()
	if err != nil {
		if group.trackedLeaderTerm != 0 {
			host.finishTrackedGroup(group, ProposalGroupLeadershipLost)
		}
		return 0, err
	}
	if group.trackedLeaderTerm != 0 &&
		(status.MemberID != group.memberID || status.LeaderID != group.memberID ||
			status.RaftState != raft.StateLeader || status.Term != group.trackedLeaderTerm) {
		host.finishTrackedGroup(group, ProposalGroupLeadershipLost)
	}
	if status.MemberID != group.memberID || status.LeaderID != group.memberID ||
		status.RaftState != raft.StateLeader || status.Term == 0 {
		return 0, raftmodel.ErrNotLeader
	}
	return status.Term, nil
}

func (host *Host) purgeGroup(group *groupState) {
	if group == nil {
		return
	}
	host.snapshotRev++
	for {
		proposal, ok := group.proposals.pop()
		if !ok {
			break
		}
		host.finishTrackedProposal(group, proposal, ErrGroupFaulted)
	}
	group.proposals.clear()
	host.finishTrackedGroup(group, ProposalGroupFaulted)
	host.queueItems -= group.items
	host.queueBytes -= group.bytes
	group.messages.clear()
	group.ticks = 0
	group.campaigns = 0
	group.items = 0
	group.bytes = 0
	group.runnable = false
	group.idleTicks = 0
	group.idleReadIndexPending = 0
	group.idleReadIndexTerm = 0
	group.idleReadIndexLeader = 0
	host.removeFromActive(group)
	if group.idleQuiescent {
		clearQuiescenceAgreement(group)
		group.idleQuiescent = false
		if host.quiescentGroups > 0 {
			host.quiescentGroups--
		}
	}
}

func (host *Host) runInput(group *groupState) (result Progress, consumed bool, resultErr error) {
	return host.runInputBounded(
		group, raftmodel.MaxProposalBatchEntries, raftmodel.MaxProposalBatchBytes, false,
	)
}

func (host *Host) runInputBounded(
	group *groupState,
	proposalLimit int,
	proposalBytesLimit int64,
	enforceProposalCapacity bool,
) (result Progress, consumed bool, resultErr error) {
	defer func() {
		if consumed {
			host.observeCommitProgress(group, &result)
		}
	}()
	for checked := inputClass(0); checked < inputClassCount; checked++ {
		class := (group.nextClass + checked) % inputClassCount
		progress := Progress{Group: group.key}
		switch class {
		case inputMessage:
			item, ok := group.messages.pop()
			if !ok {
				continue
			}
			host.releaseInput(group, item.size)
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressMessage
			if item.authority != nil {
				if item.release != nil {
					defer item.release()
				}
				runtime, ok := group.runtime.(authorityRuntime)
				if !ok {
					return progress, true, raftauthority.ErrPolicyDisabled
				}
				var outbound raftmember.OutboundMessage
				var produced bool
				var err error
				if item.authoritySource != 0 {
					if authenticated, ok := group.runtime.(authenticatedAuthorityRuntime); ok {
						outbound, produced, err = authenticated.StepAuthorityMessageFrom(
							item.authoritySource, item.authority,
						)
					} else {
						err = raftauthority.ErrPolicyDisabled
					}
				} else {
					outbound, produced, err = runtime.StepAuthorityMessage(item.authority)
				}
				if errors.Is(err, raftauthority.ErrPolicyDisabled) {
					err = nil
				}
				if err != nil {
					return progress, true, err
				}
				if produced {
					if err := host.enqueueOutbound(group, outbound); err != nil {
						return progress, true, err
					}
				}
				return progress, true, nil
			}
			var stepErr error
			heartbeatResp := item.message != nil && item.message.GetType() == pb.MsgHeartbeatResp
			markedFrom := uint64(0)
			var marker raftmember.QuiescenceMarker
			if item.message != nil && item.message.GetType() == pb.MsgHeartbeat &&
				group.agreement.offered.Present() {
				marker, markedFrom = group.agreement.offered, item.message.GetFrom()
			}
			if ownedStepper, ok := group.runtime.(interface{ StepOwnedMessage(*pb.Message) error }); ok {
				stepErr = ownedStepper.StepOwnedMessage(item.message)
			} else {
				stepErr = group.runtime.StepMessage(item.message)
			}
			if item.release != nil {
				item.release()
			}
			if errors.Is(stepErr, raftmember.ErrAuthorityElectionBlocked) {
				// A voter promise intentionally refuses election-bearing
				// messages. The refusal is a benign protocol drop; returning it
				// would put the whole Host into a Ready retry state.
				stepErr = nil
			}
			if heartbeatResp && errors.Is(stepErr, raft.ErrStepPeerNotFound) {
				// A heartbeat response, or a woken follower's probe, from a
				// member the leader no longer tracks is dropped; it must not
				// put the lane into a Ready retry state.
				stepErr = nil
			}
			if stepErr == nil && markedFrom != 0 {
				host.agreeQuiescence(group, marker, markedFrom)
			}
			return progress, true, stepErr
		case inputProposal:
			item, ok := group.proposals.peek()
			if !ok {
				continue
			}
			if gated, ok := group.runtime.(applyGatedRuntime); ok && gated.ApplyGated() {
				continue
			}
			if held, ok := group.runtime.(leaderTransferHoldRuntime); ok && held.LeaderTransferHoldsProposals() {
				continue
			}
			// Adaptive write coalescing: while this group already has an
			// in-flight NodeSubmissionSequencer fdatasync wave, let arriving
			// tracked normal proposals accumulate in group.proposals up to one
			// full multi-entry ProposeBatch (or half the queue budget) instead
			// of fragmenting into 1-entry Ready waves. When the in-flight wave
			// completes, WakePipelined re-wakes this group and drains the full
			// coalesced batch into one ProposeBatch and one fdatasync wave.
			// Single-client traffic has no in-flight submission and is never
			// deferred.
			if !enforceProposalCapacity && item.tracked &&
				group.proposals.len() < raftmodel.MaxProposalBatchEntries &&
				group.bytes < raftmodel.MaxProposalBatchBytes &&
				group.bytes < host.limits.MaxGroupBytes/2 &&
				host.queueBytes < host.limits.MaxQueueBytes/2 {
				if inFlight, ok := group.runtime.(inFlightNodeSubmissionRuntime); ok &&
					inFlight.HasInFlightNodeSubmission() {
					continue
				}
			}
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressProposal
			// Real runtimes can place a bounded queue prefix into one local
			// multi-entry MsgProp. This preserves per-command log/result identity
			// while producing one AppendEntries message and one durable Ready cut.
			if batchRuntime, batchCapable := group.runtime.(proposalBatchRuntime); batchCapable {
				available := group.proposals.items[group.proposals.head:]
				var commands [raftmodel.MaxProposalBatchEntries][]byte
				batchEntries := 0
				batchBytes := int64(0)
				for batchEntries < len(available) && batchEntries < len(commands) &&
					batchEntries < proposalLimit {
					candidate := available[batchEntries]
					candidateBytes := int64(len(candidate.data))
					if !candidate.tracked || candidateBytes > proposalBytesLimit-batchBytes {
						break
					}
					commands[batchEntries] = candidate.data
					batchEntries++
					batchBytes += candidateBytes
				}
				if batchEntries >= 2 {
					leaderTerm, leadershipErr := host.preflightTrackedProposal(group)
					if leadershipErr == nil && batchRuntime.ProposeBatch(commands[:batchEntries]) == nil {
						for range batchEntries {
							consumed, _ := group.proposals.pop()
							host.releaseInput(group, int64(len(consumed.data)))
							host.finishTrackedProposal(group, consumed, nil)
						}
						progress.ProposalCount = batchEntries
						progress.ProposalBytes = batchBytes
						group.trackedLeaderTerm = leaderTerm
						host.refreshTrackedPending(group)
						return progress, true, nil
					}
				}
			}
			batchEntries := 0
			batchBytes := int64(0)
			trackedChecked := false
			trackedLeaderTerm := uint64(0)
			var trackedLeadershipErr error
			for batchEntries < proposalLimit {
				dataBytes := int64(len(item.data))
				if batchEntries != 0 && (batchBytes >= proposalBytesLimit ||
					dataBytes > proposalBytesLimit-batchBytes) {
					break
				}
				if batchEntries == 0 && enforceProposalCapacity && dataBytes > proposalBytesLimit {
					break
				}
				consumed, popped := group.proposals.pop()
				if !popped {
					break
				}
				host.releaseInput(group, dataBytes)
				batchEntries++
				batchBytes += dataBytes
				progress.ProposalCount = batchEntries
				progress.ProposalBytes = batchBytes
				if consumed.tracked {
					if !trackedChecked {
						trackedChecked = true
						trackedLeaderTerm, trackedLeadershipErr =
							host.preflightTrackedProposal(group)
					}
					if trackedLeadershipErr != nil {
						host.finishTrackedProposal(group, consumed, trackedLeadershipErr)
						if !errors.Is(trackedLeadershipErr, raftmodel.ErrNotLeader) {
							host.refreshTrackedPending(group)
							return progress, true, trackedLeadershipErr
						}
						if batchBytes >= proposalBytesLimit {
							break
						}
						item, ok = group.proposals.peek()
						if !ok {
							break
						}
						continue
					}
				}
				proposalErr := group.runtime.Propose(consumed.data)
				host.finishTrackedProposal(group, consumed, proposalErr)
				if proposalErr != nil {
					host.refreshTrackedPending(group)
					if errors.Is(proposalErr, nodemem.ErrRaftMemory) {
						// ShareRaft refused only this over-budget proposal before
						// local core admission. Keep the lane unblocked so Ready
						// capture and commit processing drain in-flight memory.
						return progress, true, nil
					}
					return progress, true, proposalErr
				}
				if consumed.tracked {
					group.trackedLeaderTerm = trackedLeaderTerm
				}
				if batchBytes >= proposalBytesLimit {
					break
				}
				item, ok = group.proposals.peek()
				if !ok {
					break
				}
			}
			host.refreshTrackedPending(group)
			return progress, batchEntries != 0, nil
		case inputTick:
			if group.ticks == 0 {
				continue
			}
			group.ticks--
			host.releaseInput(group, 0)
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressTick
			tickErr := group.runtime.Tick()
			if errors.Is(tickErr, raftmember.ErrAuthorityElectionBlocked) {
				tickErr = nil
			}
			if tickErr == nil {
				host.noteIdleTick(group)
			}
			return progress, true, tickErr
		case inputCampaign:
			if group.campaigns == 0 {
				continue
			}
			group.campaigns--
			host.releaseInput(group, 0)
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressCampaign
			host.recordActivity(group)
			return progress, true, group.runtime.Campaign()
		}
	}
	return Progress{}, false, nil
}

func (host *Host) observeCommitProgress(group *groupState, progress *Progress) {
	if group == nil || progress == nil || group.runtime == nil {
		return
	}
	provider, ok := group.runtime.(commitMetricsRuntime)
	if !ok {
		return
	}
	current := provider.CommitMetrics()
	if current.Advancements >= group.commitMetrics.Advancements {
		progress.CommitAdvancements = current.Advancements - group.commitMetrics.Advancements
	}
	if current.Entries >= group.commitMetrics.Entries {
		progress.CommittedEntries = current.Entries - group.commitMetrics.Entries
	}
	group.commitMetrics = current
}

func (host *Host) enqueueReadyOutbound(outbound raftmember.OutboundMessage) error {
	if host == nil || host.readyGroup == nil {
		return errors.New("multiraft: outbound message outside Ready ownership")
	}
	return host.enqueueOutbound(host.readyGroup, outbound)
}

func (host *Host) drainAuthorityOutbound(group *groupState) error {
	producer, ok := group.runtime.(authorityOutboundRuntime)
	if !ok {
		return nil
	}
	if pending, ok := group.runtime.(authorityOutboundPendingRuntime); ok && !pending.AuthorityOutboundPending() {
		return nil
	}
	const authorityBytes = raftauthority.CanonicalMessageBytes
	if host.outbox.len() >= host.limits.MaxOutboxItems ||
		int64(authorityBytes) > host.limits.MaxOutboxBytes-host.outboxBytes {
		return ErrOutboxFull
	}
	outbound, ok := producer.DrainAuthorityOutbound()
	if !ok {
		return nil
	}
	if err := host.enqueueOutbound(group, outbound); err != nil {
		return err
	}
	host.wake(group)
	return nil
}

func (host *Host) enqueueOutbound(group *groupState, outbound raftmember.OutboundMessage) error {
	if outbound.Group != group.key || outbound.From != group.memberID ||
		outbound.To == 0 || outbound.To == group.memberID ||
		(outbound.Message == nil && outbound.Authority == nil) ||
		(outbound.Message != nil && outbound.Authority != nil) || outbound.Quiescence.Present() {
		// Quiescence markers are stamped below by the Host, which owns the
		// agreement, never by a Runtime Ready.
		return errors.New("multiraft: runtime returned a mismatched outbound message")
	}
	var (
		size  int
		owned raftmember.OutboundMessage
	)
	if outbound.Authority != nil {
		if outbound.Authority.Request.Group != raftauthorityGroup(group.key) {
			return errors.New("multiraft: runtime returned an authority group mismatch")
		}
		size = raftauthority.CanonicalMessageBytes
	} else {
		if outbound.From != outbound.Message.GetFrom() || outbound.To != outbound.Message.GetTo() {
			return errors.New("multiraft: runtime returned a mismatched outbound message")
		}
		var err error
		size, err = raftmember.MeasureOrdinaryMessage(outbound.Message)
		if err != nil {
			return err
		}
	}
	messageBytes := int64(size)
	if messageBytes > host.limits.MaxOutboxBytes {
		return ErrOutboundBound
	}
	if host.outbox.len() >= host.limits.MaxOutboxItems ||
		messageBytes > host.limits.MaxOutboxBytes-host.outboxBytes {
		return ErrOutboxFull
	}
	if outbound.Authority != nil {
		slot := outbound.AuthoritySlot
		if slot == nil || &slot.Message != outbound.Authority {
			slot = raftauthority.TakeMessage(*outbound.Authority)
		}
		owned = raftmember.OutboundMessage{
			Group: group.key, From: outbound.From, To: outbound.To,
			Authority: &slot.Message, AuthoritySlot: slot,
		}
	} else {
		// MeasureOrdinaryMessage validated the graph above. Limit recycling
		// to the common heartbeat shapes. Bursts use detached clones.
		m := outbound.Message
		var slot *raftmodel.HeartbeatSlot
		var cloned *pb.Message
		if (m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgHeartbeatResp) && (len(m.Context) == 0 || len(m.Context) == 8) {
			for i := range host.beats {
				if host.beats[i] == nil {
					host.beats[i] = new(raftmodel.HeartbeatSlot)
				}
				if cloned = host.beats[i].TryClone(m); cloned != nil {
					slot = host.beats[i]
					break
				}
			}
		}
		if cloned == nil {
			cloned = raftmodel.CloneMessage(m)
		}
		owned = raftmember.OutboundMessage{
			Group: group.key, From: outbound.From, To: outbound.To, Message: cloned,
			Quiescence: host.outboundQuiescence(group, cloned), HeartbeatSlot: slot,
		}
	}
	host.outbox.push(outboundItem{
		message: owned,
		size:    messageBytes,
	})
	host.outboxBytes += messageBytes
	return nil
}

// PopOutbound transfers ownership of the next detached ordinary message to the
// caller. A caller may release a heartbeat slot after its final use.
func (host *Host) PopOutbound() (raftmember.OutboundMessage, bool) {
	if host == nil || host.closed {
		return raftmember.OutboundMessage{}, false
	}
	item, ok := host.outbox.pop()
	if !ok {
		return raftmember.OutboundMessage{}, false
	}
	host.outboxBytes -= item.size
	return item.message, true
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
