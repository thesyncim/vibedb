// Package raftservice connects the synchronous Multi-Raft kernel to bounded
// serving and transport queues. One Owner goroutine is the sole caller of its
// Host; request handlers never enter Raft or its Runtime directly.
package raftservice

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	proposalIngressBatchEntries = raftmodel.MaxProposalBatchEntries
	// Bound protocol work before servicing already-admitted client work.
	ownerProgressQuantum = 16
	// Visit one retained transfer per Owner turn. A round-robin cursor keeps a
	// large set of groups from turning every transfer retry into an unbounded
	// metadata scan or starving reads, ticks, and peer traffic.
	pendingTransferVisitQuantum = 1
)

var (
	// ErrInvalidOwner reports an incomplete or unbounded owner configuration.
	ErrInvalidOwner = errors.New("raftservice: invalid owner configuration")
	// ErrIngressFull reports that the fixed owner ingress budget is exhausted.
	ErrIngressFull = errors.New("raftservice: owner ingress is full")
	// ErrPendingProposalsFull reports that commands retained by synchronous
	// proposal callers have exhausted their independent item or byte budget.
	// Raft peer ingress remains available when this client-facing budget fills.
	ErrPendingProposalsFull = errors.New("raftservice: pending proposal budget is full")
	// ErrPendingReadsFull reports exhaustion of the independent response item
	// or byte budget. It does not block peer ingress or committed apply.
	ErrPendingReadsFull = errors.New("raftservice: pending read budget is full")
	// ErrOwnerClosed reports admission outside the serialized owner's live Run
	// interval, including before the sole Host lane has started.
	ErrOwnerClosed = errors.New("raftservice: owner is closed")
	// ErrServingFence reports a request addressed to another local Runtime
	// incarnation, allocation, or leadership term.
	ErrServingFence = errors.New("raftservice: stale serving fence")
	// ErrServingAuthorization reports that a dynamic local serving gate denied
	// an otherwise current serialized proposal cut.
	ErrServingAuthorization = errors.New("raftservice: serving authorization denied")
	// ErrOutcomeUnknown reports cancellation or owner loss after the exact
	// command entered the serving registry. Retrying the same command bytes is
	// safe; changing its request identity is not.
	ErrOutcomeUnknown                  = errors.New("raftservice: admitted command outcome is unknown")
	ErrMembershipUnauthorized          = errors.New("raftservice: membership transition is not authorized")
	ErrMembershipStale                 = errors.New("raftservice: membership transition is stale")
	ErrMembershipMalformed             = errors.New("raftservice: membership transition is malformed")
	ErrMembershipNotCaughtUp           = errors.New("raftservice: membership target is not caught up")
	ErrTransactionRecoveryUnauthorized = errors.New(
		"raftservice: transaction recovery is not authorized",
	)
	ErrRequestLedgerUnauthorized = errors.New(
		"raftservice: request ledger recovery is not authorized",
	)
	ErrExecutionPinUnauthorized = errors.New(
		"raftservice: execution-pin read is not authorized",
	)
	// errProposalQuiesce asks the ownership caller to wait off the owner lane
	// while admitted data proposals finish. New data proposals are refused
	// until the serving fence publishes the applied ownership epochs.
	errProposalQuiesce = errors.New("raftservice: data proposals are draining before ownership")
)

// Limits bounds every object retained outside Host and rafttransport. Host and
// transport keep their own independent item and byte bounds.
type Limits struct {
	MaxIngressItems         int
	MaxIngressBytes         int64
	MaxPendingProposalItems int
	MaxPendingProposalBytes int64
	MaxPendingReadItems     int
	MaxPendingReadBytes     int64
	MaxPendingOutboundBytes int64
}

// OutboundSink accepts one detached Host message into a bounded transport
// queue. Success transfers no protobuf ownership: the sink must detach before
// returning. Exact rafttransport.ErrBackpressure means no frame was accepted;
// the owner may discard that ordinary packet. OrdinaryTransport satisfies this
// contract.
type OutboundSink interface {
	Send(raftmember.OutboundMessage) error
}

// Options fixes one serialized serving lane. Pulse supplies logical Raft ticks
// and also retries a blocked durable Ready phase.
// Core never samples wall-clock time.
type Options struct {
	Registry                   *raftserve.Registry
	Host                       *multiraft.Host
	Members                    []raftmember.RuntimeIdentity
	CommandFences              []CommandFence
	ReadSources                []ReadSource
	TransactionRecoverySources []TransactionRecoverySource
	MembershipAuthority        MembershipAuthority
	Outbound                   OutboundSink
	Pulse                      <-chan struct{}
	Limits                     Limits
	ProgressMetrics            *ProgressMetrics
	// pointReadSlots is supplied only by ExecutionOwners. The map is detached
	// during construction and thereafter each slot is stable, while its value
	// is published by the serialized Owner.
	pointReadSlots map[raftmember.GroupKey]*pointReadViewSlot
}

type requestKind uint8

const (
	requestProposal requestKind = iota + 1
	requestInbound
	requestCampaign
	requestStatus
	requestMembership
	requestReadLinear
	requestReadFollower
	requestReadTransaction
	requestReadRequestLedger
	requestReadExecutionPin
	requestReadRouteGate
	requestReplicaObservation
	requestReplicaHealthObservation
	requestOwnershipTransition
	requestSchemaTransition
	requestReplicaRetirement
	requestValidateReplicaRetirement
	requestInstallExecutionGroup
	requestRemoveExecutionGroup
	requestObserveSchemaTransition
	requestQuiesceSchemaGeneration
	requestInstallSchemaGeneration
	requestSplitSourceLeadership
	requestSchemaLeadershipTransfer
	requestFenceCommittedSchemaGeneration
	requestReadAuthorityValidate
	requestWakeGroup
	requestRaftDiagnostics
)

const (
	proposalDeliveryPending uint32 = iota
	proposalDeliveryAbandoned
	proposalDeliveryReady
)

const (
	transferDeliveryPending uint32 = iota
	transferDeliveryCanceled
	transferDeliveryDispatching
	transferDeliveryCompleted
)

type ownerReplySlot struct {
	done  chan struct{}
	reply ownerReply
}

func newOwnerReplySlot() *ownerReplySlot {
	return &ownerReplySlot{done: make(chan struct{}, 1)}
}

func (owner *Owner) acquireReplySlot() *ownerReplySlot {
	if owner != nil {
		if slot := owner.spareReply.Swap(nil); slot != nil {
			return slot
		}
		if pooled := owner.replySlotPool.Get(); pooled != nil {
			return pooled.(*ownerReplySlot)
		}
	}
	return newOwnerReplySlot()
}

func (owner *Owner) releaseReplySlot(slot *ownerReplySlot) {
	if owner == nil || slot == nil {
		return
	}
	slot.reply = ownerReply{}
	select {
	case <-slot.done:
	default:
	}
	if !owner.spareReply.CompareAndSwap(nil, slot) {
		owner.replySlotPool.Put(slot)
	}
}

func (slot *ownerReplySlot) send(reply ownerReply) {
	if slot == nil {
		return
	}
	slot.reply = reply
	slot.done <- struct{}{}
}

func (slot *ownerReplySlot) recv() ownerReply {
	<-slot.done
	return slot.reply
}

type ownerRequest struct {
	kind                  requestKind
	group                 raftmember.GroupKey
	data                  []byte
	fence                 ServingFence
	inbound               rafttransport.Inbound
	reply                 *ownerReplySlot
	bytes                 int64
	async                 bool
	dropTransient         bool
	delivery              *proposalDelivery
	transferDelivery      *transferDelivery
	authorize             ProposalAuthorization
	authorityToken        raftauthority.AuthorityToken
	authorityGeneration   *ownerGeneration
	authorityPermit       *servingFencePermit
	membership            MembershipRequest
	read                  readRequest
	targetMember          uint64
	operation             [32]byte
	step                  [32]byte
	sourceMember          uint64
	retirementProof       *ReplicaRetirementProof
	retirementAuthorized  bool
	ownershipDrainExpired bool
	ownershipRelease      bool
	install               ExecutionGroup
	pointReadSlot         *pointReadViewSlot
	registryChange        func(func(func()) error) error
	database              *sqldriver.Database
	apply                 *sqldriver.ReplicatedApply
	schemaSQL             sqldriver.ReplicatedShardStoreIdentity
	schemaApply           sqldriver.ReplicatedApplyIdentity
}

type ownerReply struct {
	waiter      raftserve.Waiter
	state       ServingState
	err         error
	read        readAuthorization
	observation ReplicaObservation
	health      ReplicaHealthObservation
	committed   bool
	// diagnostics is set only by a Raft diagnostics request; the owner
	// allocates it, so a caller that gave up never shares it.
	diagnostics *RaftGroupDiagnostics
}

// ReplicaObservation is one coherent control-plane cut collected by the sole
// serialized Host owner. Publication and State are durable apply evidence;
// Status and TargetProgress are transient liveness evidence and never grant
// serving or membership authority by themselves.
type ReplicaObservation struct {
	// Identity binds a local capability to the exact installed incarnation;
	// member number alone cannot distinguish a failed duplicate adoption.
	Identity       raftmember.RuntimeIdentity
	Publication    raftmodel.Publication
	Status         raftmember.RuntimeStatus
	TargetProgress raftmodel.MemberProgress
	ProgressFound  bool
	State          replicatedstate.State
	SnapshotBase   *replicatedstate.SnapshotBaseCertificate
}

// ReplicaHealthObservation is the bounded liveness cut used by controllers
// that only need the current Raft progress identity. It deliberately carries
// no durable state or snapshot witness; those remain exclusive to
// ReplicaObservation and its certified movement, backup, and learner
// consumers.
type ReplicaHealthObservation struct {
	Identity    raftmember.RuntimeIdentity
	Status      raftmember.RuntimeStatus
	Publication raftmodel.Publication
}

const (
	ownerGenStateShift = 62
	ownerGenPinMask    = (uint64(1) << ownerGenStateShift) - 1

	ownerGenActive          uint64 = 0 << ownerGenStateShift
	ownerGenFenced          uint64 = 1 << ownerGenStateShift
	ownerGenQuiescing       uint64 = 2 << ownerGenStateShift
	ownerGenFencedQuiescing uint64 = 3 << ownerGenStateShift
	ownerGenStateMask       uint64 = 3 << ownerGenStateShift
)

// ownerGeneration packs its 4-state lifecycle (Active, Fenced, Quiescing,
// FencedQuiescing) in the top 2 bits and its active pin count in the low 62
// bits of a single atomic.Uint64. This makes acquire/quiesce/fence/resume
// single-word atomic transitions with zero spurious cross-atomic failures.
type ownerGeneration struct {
	state atomic.Uint64
}

func (generation *ownerGeneration) active() bool {
	return generation != nil && generation.state.Load()&ownerGenStateMask == ownerGenActive
}

func (generation *ownerGeneration) isQuiescing() bool {
	return generation != nil && generation.state.Load() >= ownerGenQuiescing
}

func (generation *ownerGeneration) pinCount() uint64 {
	if generation == nil {
		return 0
	}
	return generation.state.Load() & ownerGenPinMask
}

func (generation *ownerGeneration) acquire() bool {
	if generation == nil {
		return false
	}
	for {
		cur := generation.state.Load()
		if cur&ownerGenStateMask != ownerGenActive {
			return false
		}
		if generation.state.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (generation *ownerGeneration) release() {
	if generation != nil {
		generation.state.Add(^uint64(0))
	}
}

func (generation *ownerGeneration) fence() {
	if generation == nil {
		return
	}
	for {
		cur := generation.state.Load()
		state := cur & ownerGenStateMask
		if state == ownerGenFenced || state == ownerGenFencedQuiescing {
			return
		}
		nextState := ownerGenFenced
		if state == ownerGenQuiescing {
			nextState = ownerGenFencedQuiescing
		}
		if generation.state.CompareAndSwap(cur, nextState|(cur&ownerGenPinMask)) {
			return
		}
	}
}

func (generation *ownerGeneration) quiesce() bool {
	if generation == nil {
		return false
	}
	for {
		cur := generation.state.Load()
		if cur&ownerGenPinMask != 0 {
			return false
		}
		switch cur & ownerGenStateMask {
		case ownerGenActive:
			if generation.state.CompareAndSwap(cur, ownerGenQuiescing) {
				return true
			}
		case ownerGenFenced:
			if generation.state.CompareAndSwap(cur, ownerGenFencedQuiescing) {
				return true
			}
		default:
			return false
		}
	}
}

func (generation *ownerGeneration) resume() {
	if generation != nil {
		generation.state.CompareAndSwap(ownerGenQuiescing, ownerGenActive)
	}
}

// Owner serializes Host access and owns one bounded pending outbound slot.
// Transport backpressure drops that ordinary Raft packet and lets Raft repair
// the loss; accepted frames, durable Ready state, ingress, and results remain
// owned by their existing queues.
type Owner struct {
	registry  *raftserve.Registry
	host      ownerHost
	groups    []raftmember.GroupKey
	members   map[raftmember.GroupKey]ownerMember
	outbound  OutboundSink
	pulse     <-chan struct{}
	limits    Limits
	authority MembershipAuthority
	metrics   *ProgressMetrics

	ingress        chan ownerRequest
	ready          chan struct{}
	done           chan struct{}
	transferNotify chan struct{}
	wakeAllNotify  chan struct{}
	wakeAllPending atomic.Bool
	// nodeWakes holds node-scoped liveness wakes. They share wakeAllNotify as
	// their signal; nodeWakePending is the level that survives a coalesced
	// signal.
	nodeWakes       nodeWakeSet
	nodeWakePending atomic.Bool
	// scannedLed is owner-goroutine state: the Host's quiescence entry count
	// at the last scan for each lapsed node.
	scannedLed bytemap.Table[uint64]
	// uncountedEntries stands in for a Host that does not count quiescence
	// entries: it changes on every read.
	uncountedEntries atomic.Uint64
	// inboundDropped counts authenticated inbound Raft packets dropped on
	// transient local backpressure or group-lifecycle races via
	// TryInboundBestEffort.
	inboundDropped atomic.Uint64

	mu                    sync.Mutex
	_                     [64]byte
	publishGate           [publishGateShards]publishGateShard
	ingressItems          atomic.Int64
	ingressBytes          atomic.Int64
	pendingProposalItems  int
	pendingProposalBytes  int64
	pendingProposalCount  atomic.Int64
	_                     [64]byte
	pendingReadItems      atomic.Int64
	pendingReadBytes      atomic.Int64
	stateAtomic           atomic.Uint32
	_                     [64]byte
	readSequence          uint64
	readAdmissionSequence atomic.Uint64
	pendingReads          map[[16]byte]*readDelivery
	// sharedBarrierWaiters attaches concurrent linearizable reads to one
	// in-flight quorum barrier per group instead of issuing a ReadIndex
	// round each. inflightBarrier maps a group to the barrier same-generation
	// reads may join. Both maps are owned by the serialized owner lane:
	// handle registers, finishReadOutcomes and drain settle and remove. A
	// lone read never waits for company; sharing adds no batching timer.
	sharedBarrierWaiters   map[[16]byte][]*readDelivery
	sharedBarrierSlicePool [][]*readDelivery
	sharedReadWaiterCount  int // includes abandoned deliveries until their barrier settles
	inflightBarrier        map[raftmember.GroupKey]sharedReadBarrier
	// parkedReads holds applied-floor follower reads whose floor the local
	// replica has not applied yet. The lists are owned by the serialized owner
	// lane and reuse their capacity, so settling allocates nothing in steady
	// state. parkedReadItems mirrors their total (abandoned entries included
	// until reclaimed) for the shared MaxPendingReadItems bound; it is atomic
	// only so diagnostics may observe it off the lane.
	parkedReads           map[raftmember.GroupKey][]*readDelivery
	parkedReadItems       atomic.Int64
	pendingTransfers      map[raftmember.GroupKey]*pendingLeaderTransfer
	pendingTransferOrder  []raftmember.GroupKey
	pendingTransferCursor int
	// transferCancelWake is set by a caller that wins Pending->Canceled.
	// The Owner consumes it and budgets a complete bounded pass over the
	// retained table. No caller-side bookkeeping mirrors Owner removal;
	// a cancellation racing settlement can therefore only cause an extra pass.
	transferCancelWake   atomic.Uint32
	pendingTransferSweep int
	state                ownerLifecycleState
	failure              error
	// Keep one cleared slot per path across scheduler migrations and GC.
	// Bursts still use the reclaimable pools.
	spareReply       atomic.Pointer[ownerReplySlot]
	spareRead        atomic.Pointer[readDelivery]
	replySlotPool    sync.Pool
	readDeliveryPool sync.Pool
	// closedTimestampWork counts members with a clock tick in flight. It is
	// owned by the serialized lane and lets a completed Host turn skip all
	// closed-timestamp bookkeeping when it is zero.
	closedTimestampWork int
	// wallNowFn and closedTimestampMaxOffsetOverride allow tests to inject a
	// deterministic wall clock and skew bound for the closed-timestamp guard.
	// In production both are zero, defaulting to time.Now().UnixNano() and
	// hlc.DefaultMaxOffset.
	wallNowFn                        func() int64
	closedTimestampMaxOffsetOverride time.Duration
}

type ownerLifecycleState uint8

const (
	ownerReady ownerLifecycleState = iota
	ownerRunning
	ownerClosed
)

// ownerHost is the complete narrow capability used by one serialized owner.
// Both a standalone Host and a lane-scoped ExecutionLanes view satisfy it.
type ownerHost interface {
	AdoptMessage(raftmember.GroupKey, *pb.Message) error
	EnqueueProposal(raftmember.GroupKey, []byte) error
	ProposeControl(raftmember.GroupKey, []byte) error
	EnqueueTrackedProposal(raftmember.GroupKey, []byte, multiraft.ProposalToken) error
	ProposeConfChange(raftmember.GroupKey, pb.ConfChangeI) error
	ReadIndex(raftmember.GroupKey, []byte) error
	PrepareLeaderTransfer(raftmember.GroupKey, uint64) (raftmember.LeaderTransferGuard, error)
	CheckLeaderTransferReady(raftmember.GroupKey, raftmember.LeaderTransferGuard) error
	TransferLeader(raftmember.GroupKey, raftmember.LeaderTransferGuard) error
	CancelLeaderTransfer(raftmember.GroupKey, raftmember.LeaderTransferGuard) error
	LeaderTransferOutcome(raftmember.GroupKey, raftmember.LeaderTransferGuard) (raftmember.LeaderTransferOutcome, bool, error)
	RequestTick(raftmember.GroupKey) error
	RequestCampaign(raftmember.GroupKey) error
	Publication(raftmember.GroupKey) (raftmodel.Publication, error)
	Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error)
	Progress(raftmember.GroupKey, uint64) (raftmodel.MemberProgress, bool, error)
	DurablePromotion(raftmember.GroupKey, uint64) (raftmember.DurablePromotionProof, bool, error)
	SnapshotState(raftmember.GroupKey) (replicatedstate.State, error)
	SnapshotAuthorizationFence(raftmember.GroupKey) (replicatedstate.SnapshotFence, error)
	SnapshotBaseCertificate(raftmember.GroupKey) (replicatedstate.SnapshotBaseCertificate, error)
	Add(*raftmember.Runtime) error
	Remove(raftmember.GroupKey) error
	QuiesceSQLGeneration(raftmember.GroupKey) error
	FenceCommittedSchemaGeneration(raftmember.GroupKey) error
	ObserveSchemaTransition(raftmember.GroupKey, []byte) (uint64, bool, error)
	InstallSQLGeneration(
		raftmember.GroupKey, *sqldriver.Database, *sqldriver.ReplicatedApply,
		sqldriver.ReplicatedShardStoreIdentity, sqldriver.ReplicatedApplyIdentity,
	) error
	RunOne() (multiraft.Progress, bool, error)
	PopOutbound() (raftmember.OutboundMessage, bool)
	Close() error
}

// authorityInboundHost is optional so existing Host test doubles and
// deployments that have not explicitly enabled the authority policy retain
// the ordinary ReadIndex-only contract.
type authorityInboundHost interface {
	AdoptAuthorityMessage(raftmember.GroupKey, *raftauthority.Message) error
}

type authenticatedAuthorityInboundHost interface {
	AdoptAuthenticatedAuthorityMessage(raftmember.GroupKey, uint64, *raftauthority.Message) error
}

type asyncOwnerHost interface {
	AsyncNotify() <-chan struct{}
	WakePipelined()
}

type activeTickHost interface {
	HasActiveGroups() bool
	RequestTickActive() (int, int, error)
}

type idleQuiescenceHost interface {
	IsIdleQuiescent(raftmember.GroupKey) (bool, error)
}

type wakeGroupHost interface {
	WakeGroup(raftmember.GroupKey) error
}

type wakeAllHost interface {
	WakeAll() int
}

type wakeQuiescentHost interface {
	WakeIfQuiescent(raftmember.GroupKey) (bool, error)
}

type recyclingHeartbeatHost interface {
	AdoptRecyclableHeartbeat(raftmember.GroupKey, *pb.Message, raftmember.QuiescenceMarker, func()) error
}

// markedMessageHost adopts an ordinary message with the quiescence marker the
// transport delivered beside it.
type markedMessageHost interface {
	AdoptMarkedMessage(raftmember.GroupKey, *pb.Message, raftmember.QuiescenceMarker) error
}

// quiescentWakeHost wakes the quiesced groups a node-scoped liveness event
// selects.
type quiescentWakeHost interface {
	WakeQuiescentGroups(multiraft.QuiescentMatch) int
}

// quiescenceEntriesHost reports entries into quiescence, so a repeated
// level-triggered node wake can skip a scan that cannot select anything new.
type quiescenceEntriesHost interface {
	QuiescenceEntries() uint64
}

// NewOwner validates and detaches one lane configuration. Runtime adoption and
// Host group addition must be complete before construction.
func NewOwner(options Options) (*Owner, error) {
	return newOwner(options, options.Host, false)
}

func newOwner(options Options, host ownerHost, allowEmpty bool) (*Owner, error) {
	limits := options.Limits
	if options.Registry == nil || host == nil || (!allowEmpty && len(options.Members) == 0) ||
		len(options.CommandFences) != len(options.Members) ||
		limits.MaxIngressItems <= 0 || limits.MaxIngressItems > multiraft.AbsoluteMaxQueueItems ||
		limits.MaxIngressBytes <= 0 || limits.MaxIngressBytes > multiraft.AbsoluteMaxQueueBytes ||
		limits.MaxPendingProposalItems <= 0 ||
		limits.MaxPendingProposalItems > raftserve.AbsoluteMaxWaiters ||
		limits.MaxPendingProposalBytes <= 0 ||
		limits.MaxPendingProposalBytes > multiraft.AbsoluteMaxQueueBytes ||
		limits.MaxPendingReadItems <= 0 || limits.MaxPendingReadItems > raftmodel.MaxPendingReads ||
		limits.MaxPendingReadBytes <= 0 || limits.MaxPendingReadBytes > multiraft.AbsoluteMaxQueueBytes ||
		limits.MaxPendingOutboundBytes <= 0 ||
		limits.MaxPendingOutboundBytes > multiraft.AbsoluteMaxOutboxBytes {
		return nil, ErrInvalidOwner
	}
	if len(options.ReadSources) != 0 && len(options.ReadSources) != len(options.Members) {
		return nil, ErrInvalidOwner
	}
	if len(options.TransactionRecoverySources) != 0 &&
		len(options.TransactionRecoverySources) != len(options.Members) {
		return nil, ErrInvalidOwner
	}
	seen := make(map[raftmember.GroupKey]struct{}, len(options.Members))
	groups := make([]raftmember.GroupKey, len(options.Members))
	members := make(map[raftmember.GroupKey]ownerMember, len(options.Members))
	for index, identity := range options.Members {
		group := identity.Group
		if group == (raftmember.GroupKey{}) {
			return nil, ErrInvalidOwner
		}
		if identity.AllocationGeneration == 0 || identity.MemberID == 0 ||
			identity.StoreID == ([16]byte{}) || identity.NodeIncarnation == 0 ||
			identity.RelationManifestDigest == ([32]byte{}) {
			return nil, ErrInvalidOwner
		}
		if !options.CommandFences[index].Valid() ||
			options.CommandFences[index].RelationManifestDigest != identity.RelationManifestDigest {
			return nil, ErrInvalidOwner
		}
		if _, duplicate := seen[group]; duplicate {
			return nil, ErrInvalidOwner
		}
		seen[group] = struct{}{}
		groups[index] = group
		var source ReadSource
		if len(options.ReadSources) != 0 {
			source = options.ReadSources[index]
		}
		var recovery TransactionRecoverySource
		if len(options.TransactionRecoverySources) != 0 {
			recovery = options.TransactionRecoverySources[index]
		}
		members[group] = ownerMember{identity: identity, command: options.CommandFences[index],
			read: source, recovery: recovery, generation: &ownerGeneration{}, pointReadSlot: options.pointReadSlots[group]}
	}
	return &Owner{
		registry: options.Registry, host: host, groups: groups, members: members,
		outbound: options.Outbound, pulse: options.Pulse, limits: limits,
		authority:        options.MembershipAuthority,
		metrics:          options.ProgressMetrics,
		ingress:          make(chan ownerRequest, limits.MaxIngressItems),
		ready:            make(chan struct{}),
		done:             make(chan struct{}),
		transferNotify:   make(chan struct{}, 1),
		wakeAllNotify:    make(chan struct{}, 1),
		pendingReads:     make(map[[16]byte]*readDelivery, limits.MaxPendingReadItems),
		pendingTransfers: make(map[raftmember.GroupKey]*pendingLeaderTransfer),
	}, nil
}

// proposalIngressCollector holds one bounded, already-accounted prefix of
// same-group proposals. Run fills it only from requests already waiting in the
// ingress channel, then immediately transfers the prefix to Host. It never
// waits for a predicted future cohort.

var errOwnerReadDeferred = errors.New("raftservice: read deferred behind Ready")
var errOwnerTransferDeferred = errors.New("raftservice: leader transfer retained before admission")
var errOwnerTransferCanceled = errors.New("raftservice: leader transfer canceled before admission")

// Run becomes the sole Host owner until ctx is canceled or a terminal lane
// failure occurs. It may be called exactly once.
func (owner *Owner) Run(ctx context.Context) (runErr error) {
	if owner == nil || ctx == nil {
		return ErrInvalidOwner
	}
	owner.mu.Lock()
	if owner.state != ownerReady {
		owner.mu.Unlock()
		return ErrOwnerClosed
	}
	owner.state = ownerRunning
	owner.stateAtomic.Store(uint32(ownerRunning))
	if owner.transferNotify == nil {
		owner.transferNotify = make(chan struct{}, 1)
	}
	close(owner.ready)
	owner.mu.Unlock()
	if err := owner.syncMembershipAuthorities(); err != nil {
		return owner.stop(err)
	}

	var pending raftmember.OutboundMessage
	readyBlocked := false
	deferredReads := newDeferredReadIngress(owner.limits.MaxIngressItems)
	retryDeferredReads := false
	var ingressBarrier ownerRequest
	ingressBarrierPending := false
	collector := newProposalIngressCollector(owner.limits.MaxIngressItems)
	var asyncNotify <-chan struct{}
	var asyncHost asyncOwnerHost
	if host, ok := owner.host.(asyncOwnerHost); ok {
		asyncHost = host
		asyncNotify = host.AsyncNotify()
	}
	type proposalWaveGroupState struct {
		concurrentUntil     time.Time
		maxConcurrent       int
		inFlight            int
		consecutiveTimeouts int
	}
	type proposalWaveGroupEntry struct {
		group raftmember.GroupKey
		state proposalWaveGroupState
	}
	const waveLinearCap = 16
	lastWaveIdx := -1
	var waveStates []proposalWaveGroupEntry
	var waveStateIdx map[raftmember.GroupKey]int
	waveStateFor := func(group raftmember.GroupKey) *proposalWaveGroupState {
		if lastWaveIdx >= 0 && waveStates[lastWaveIdx].group == group {
			return &waveStates[lastWaveIdx].state
		}
		if waveStateIdx != nil {
			if idx, ok := waveStateIdx[group]; ok {
				lastWaveIdx = idx
				return &waveStates[idx].state
			}
		} else {
			for i := range waveStates {
				if waveStates[i].group == group {
					lastWaveIdx = i
					return &waveStates[i].state
				}
			}
		}
		idx := len(waveStates)
		waveStates = append(waveStates, proposalWaveGroupEntry{group: group})
		if waveStateIdx != nil {
			waveStateIdx[group] = idx
		} else if len(waveStates) > waveLinearCap {
			waveStateIdx = make(map[raftmember.GroupKey]int, len(waveStates)*2)
			for i := range waveStates {
				waveStateIdx[waveStates[i].group] = i
			}
		}
		lastWaveIdx = idx
		return &waveStates[idx].state
	}
	var proposalWaveTimer *time.Timer
	var proposalWaveTimerC <-chan time.Time
	var proposalWaveDeadline time.Time
	stopProposalWaveTimer := func() {
		proposalWaveDeadline = time.Time{}
		if proposalWaveTimer != nil && proposalWaveTimerC != nil {
			if !proposalWaveTimer.Stop() {
				select {
				case <-proposalWaveTimer.C:
				default:
				}
			}
			proposalWaveTimerC = nil
		}
	}
	armProposalWaveTimer := func(d time.Duration) {
		now := time.Now()
		newDeadline := now.Add(d)
		if proposalWaveTimerC != nil {
			if !proposalWaveDeadline.IsZero() && !newDeadline.Before(proposalWaveDeadline) {
				return
			}
			stopProposalWaveTimer()
		}
		proposalWaveDeadline = newDeadline
		if proposalWaveTimer == nil {
			proposalWaveTimer = time.NewTimer(d)
		} else {
			proposalWaveTimer.Reset(d)
		}
		proposalWaveTimerC = proposalWaveTimer.C
	}
	var concurrentReadsUntil time.Time
	var lastReadWaveSize int
	var lastWaveUsedReadIndex bool
	var readWaveTimer *time.Timer
	var readWaveTimerC <-chan time.Time
	var readWaveDeadline time.Time
	var pendingReadWave []ownerRequest
	stopReadWaveTimer := func() {
		readWaveDeadline = time.Time{}
		if readWaveTimer != nil && readWaveTimerC != nil {
			if !readWaveTimer.Stop() {
				select {
				case <-readWaveTimer.C:
				default:
				}
			}
			readWaveTimerC = nil
		}
	}
	armReadWaveTimer := func(d time.Duration) {
		if readWaveTimerC != nil {
			return
		}
		readWaveDeadline = time.Now().Add(d)
		if readWaveTimer == nil {
			readWaveTimer = time.NewTimer(d)
		} else {
			readWaveTimer.Reset(d)
		}
		readWaveTimerC = readWaveTimer.C
	}
	defer func() {
		if proposalWaveTimer != nil {
			proposalWaveTimer.Stop()
		}
		if readWaveTimer != nil {
			readWaveTimer.Stop()
		}
	}()
	handleRequest := func(request ownerRequest) error {
		err := owner.handle(request)
		if errors.Is(err, errOwnerReadDeferred) {
			// ReadIndex is direct protocol input and cannot cross an uncaptured
			// Ready boundary. Keep the exact request, delivery, and ingress charge
			// alive; the event loop retries it after draining the Host.
			return err
		}
		if errors.Is(err, errOwnerTransferDeferred) {
			// The retained request, delivery, and ingress charge are owned by
			// pendingTransfers until cancellation or the one-way dispatch CAS.
			return nil
		}
		owner.release(request.bytes)
		if request.kind == requestProposal && err == nil {
			waveStateFor(request.group).inFlight++
		}
		if request.async && err != nil {
			return err
		}
		return nil
	}
	failCollected := func(cause error) {
		for _, request := range collector.requests {
			request.reply.send(ownerReply{err: cause})
			owner.release(request.bytes)
		}
		collector.reset()
	}
	flushCollected := func() error {
		for index, request := range collector.requests {
			if err := handleRequest(request); err != nil {
				for _, retained := range collector.requests[index+1:] {
					retained.reply.send(ownerReply{err: errors.Join(ErrOwnerClosed, err)})
					owner.release(retained.bytes)
				}
				collector.reset()
				return err
			}
		}
		collector.reset()
		return nil
	}
	// evaluateProposalWave decides whether the buffered proposal wave in
	// collector should flush immediately or stay open (non-blocking) for more
	// concurrent clients to join. Single-client traffic (pending < 2 and
	// state.concurrentUntil zero) always flushes immediately with zero wait.
	evaluateProposalWave := func(now time.Time) bool {
		if !collector.active() {
			return false
		}
		state := waveStateFor(collector.group)
		queued := len(collector.requests)
		// On a single-group lane, owner.pendingProposalCount is exact for this
		// group and captures concurrent callers that have already reserved
		// pending budget before their ingress send completes. On a multi-group
		// lane, isolate each group using its own queued + inFlight count so
		// activity or stalls on Group A never delay Group B.
		pending := queued + state.inFlight
		if len(owner.members) <= 1 {
			if ownerPending := int(owner.pendingProposalCount.Load()); ownerPending > pending {
				pending = ownerPending
			}
		}
		if queued >= 2 || pending >= 2 {
			state.concurrentUntil = now.Add(20 * time.Millisecond)
			if pending > state.maxConcurrent {
				state.maxConcurrent = pending
			}
			if queued > state.maxConcurrent {
				state.maxConcurrent = queued
			}
		}
		if collector.full() || ingressBarrierPending || asyncNotify == nil || state.concurrentUntil.IsZero() {
			return true
		}
		if now.After(state.concurrentUntil) {
			state.concurrentUntil = time.Time{}
			state.maxConcurrent = 0
			state.consecutiveTimeouts = 0
			return true
		}
		target := state.maxConcurrent
		if pending > target {
			target = pending
		}
		if target > cap(collector.requests) {
			target = cap(collector.requests)
		}
		if target < 2 || queued >= target {
			return true
		}
		inFlight := state.inFlight
		if len(owner.members) <= 1 {
			ownerInFlight := int(owner.pendingProposalCount.Load()) - queued
			if ownerInFlight <= 0 {
				state.inFlight = 0
				inFlight = 0
			} else if ownerInFlight < inFlight {
				inFlight = ownerInFlight
			}
		} else if inFlight > 0 && owner.registry != nil && !owner.registry.GroupHasPendingProposals(collector.group) {
			state.inFlight = 0
			inFlight = 0
		}
		if inFlight > 0 {
			// A prior wave for this group is still replicating/fsyncing in
			// Raft. Keep this wave open non-blockingly so Host can commit/apply
			// the prior wave and its clients can return and merge into one full
			// wave.
			armProposalWaveTimer(20 * time.Millisecond)
		} else {
			// Nothing is in-flight in Raft for this group; wait up to 450us
			// non-blockingly for the remaining active clients to finish their
			// RPC/pgwire turn.
			armProposalWaveTimer(450 * time.Microsecond)
		}
		return false
	}
	// flushProposalWave flushes the currently collected proposal prefix.
	// drainIngress must be false whenever the caller already holds a dequeued
	// request or ordering barrier from owner.ingress; draining past a held
	// request would reorder later ingress ahead of it or overwrite
	// ingressBarrier.
	flushProposalWave := func(timedOut, drainIngress bool) error {
		stopProposalWaveTimer()
		if !collector.active() {
			return nil
		}
		var barrier ownerRequest
		barrierPresent := false
		var drainErr error
		if drainIngress && !ingressBarrierPending && !collector.full() {
			barrier, barrierPresent, drainErr = collector.drain(owner.ingress, handleRequest)
		}
		if drainErr != nil && !errors.Is(drainErr, errOwnerReadDeferred) {
			failCollected(errors.Join(ErrOwnerClosed, drainErr))
			return drainErr
		}
		if errors.Is(drainErr, errOwnerReadDeferred) {
			deferredReads.retain(barrier)
		}
		group := collector.group
		state := waveStateFor(group)
		n := len(collector.requests)
		if n > state.maxConcurrent {
			state.maxConcurrent = n
		}
		if timedOut {
			if state.inFlight == 0 {
				state.consecutiveTimeouts++
				if state.consecutiveTimeouts >= 3 && n < state.maxConcurrent {
					state.maxConcurrent = n
					state.consecutiveTimeouts = 0
					if n <= 1 && (len(owner.members) > 1 || owner.pendingProposalCount.Load() <= 1) {
						state.concurrentUntil = time.Time{}
						state.maxConcurrent = 0
					}
				}
			}
		} else {
			state.consecutiveTimeouts = 0
		}
		if err := flushCollected(); err != nil {
			return err
		}
		if errors.Is(drainErr, errOwnerReadDeferred) {
			return nil
		}
		if barrierPresent {
			if barrier.kind == requestProposal && proposalIngressCandidate(barrier) {
				collector.start(barrier)
			} else if barrier.kind == requestProposal || leaderTransferRequest(barrier) {
				if err := handleRequest(barrier); err != nil {
					return err
				}
			} else {
				ingressBarrier, ingressBarrierPending = barrier, true
			}
		}
		return nil
	}
	ingestProposal := func(request ownerRequest) error {
		for {
			if !proposalIngressCandidate(request) {
				if collector.active() {
					if err := flushProposalWave(false, false); err != nil {
						return err
					}
				}
				return handleRequest(request)
			}
			if collector.active() && !collector.accepts(request) {
				if err := flushProposalWave(false, false); err != nil {
					return err
				}
			}
			if collector.active() {
				collector.append(request)
			} else {
				collector.start(request)
			}
			barrier, barrierPresent, drainErr := collector.drain(owner.ingress, handleRequest)
			if drainErr != nil && !errors.Is(drainErr, errOwnerReadDeferred) {
				failCollected(errors.Join(ErrOwnerClosed, drainErr))
				return drainErr
			}
			if errors.Is(drainErr, errOwnerReadDeferred) {
				deferredReads.retain(barrier)
				return flushProposalWave(false, false)
			}
			if barrierPresent {
				if err := flushProposalWave(false, false); err != nil {
					return err
				}
				if barrier.kind == requestProposal {
					request = barrier
					continue
				}
				if leaderTransferRequest(barrier) {
					return handleRequest(barrier)
				}
				ingressBarrier, ingressBarrierPending = barrier, true
				return nil
			}
			if evaluateProposalWave(time.Now()) {
				return flushProposalWave(false, false)
			}
			return nil
		}
	}
	// admitIngressTurn performs one nonblocking, bounded admission quantum after
	// Host admits a proposal prefix or reaches its progress quantum. It exposes
	// queued reads and peer traffic without waiting for the Host to become idle,
	// and queued proposals to the Runtime's bounded late-join opportunity.
	admitIngressTurn := func() error {
		if ingressBarrierPending {
			return nil
		}
		select {
		case request := <-owner.ingress:
			readyBlocked = false
			if readIngressCandidate(request) || request.kind == requestReadAuthorityValidate || request.kind == requestInbound {
				if err := handleRequest(request); err != nil {
					if errors.Is(err, errOwnerReadDeferred) {
						deferredReads.retain(request)
						return nil
					}
					return err
				}
				return nil
			}
			if leaderTransferRequest(request) {
				// Transfer preparation is retained in its own bounded table.
				// Holding it outside ingressBarrier keeps ticks and peer messages
				// flowing while the election promise or Ready boundary drains.
				return handleRequest(request)
			}
			if request.kind != requestProposal {
				if collector.active() {
					if err := flushProposalWave(false, false); err != nil {
						return err
					}
				}
				// Retain the first control request as an exact ordering barrier
				// until Host has drained Ready;
				// campaign, membership, and schema controls must not be attempted
				// between capture and its durability boundary.
				ingressBarrier, ingressBarrierPending = request, true
				return nil
			}
			return ingestProposal(request)
		default:
		}
		return nil
	}
	activeHost, hasActiveTick := owner.host.(activeTickHost)
	wakeAllHost, hasWakeAll := owner.host.(wakeAllHost)
	offerTicks := func() error {
		// A logical pulse reclaims context-abandoned parked reads even on a
		// group whose apply never advances again, and re-checks the rest. It
		// never bounds a wait: only the caller's context does.
		if owner.parkedReadItems.Load() != 0 {
			owner.sweepParkedReads()
		}
		if hasActiveTick {
			_, _, err := activeHost.RequestTickActive()
			return err
		}
		for _, group := range owner.groups {
			switch err := owner.host.RequestTick(group); err {
			case nil:
			case multiraft.ErrQueueFull, multiraft.ErrGroupBusy:
				// A pulse is an offer. Existing admitted work remains owned by
				// Host, and a later pulse may offer another tick.
			default:
				return err
			}
		}
		return nil
	}
	flushReadWave := func() error {
		stopReadWaveTimer()
		if len(pendingReadWave) == 0 {
			return nil
		}
		// A flush admits nothing. A caller may reach here holding the next
		// non-read request, which it handles after the flush returns.
		// Dequeuing here would submit a later proposal ahead of that one, or
		// park a later control in ingressBarrier where the caller's own
		// control then overwrites it and it is never answered.
		if len(pendingReadWave) > lastReadWaveSize {
			lastReadWaveSize = len(pendingReadWave)
		}
		beforePending := len(owner.pendingReads)
		var releasedItems int
		var releasedBytes int64
		for _, r := range pendingReadWave {
			if r.read.delivery.state.Load() == readDeliveryAbandoned {
				releasedItems++
				releasedBytes += r.bytes
				continue
			}
			err := owner.handle(r)
			if errors.Is(err, errOwnerReadDeferred) {
				deferredReads.retain(r)
			} else {
				releasedItems++
				releasedBytes += r.bytes
			}
		}
		lastWaveUsedReadIndex = len(owner.pendingReads) > beforePending
		clear(pendingReadWave)
		pendingReadWave = pendingReadWave[:0]
		if releasedItems > 0 {
			owner.releaseBatch(releasedItems, releasedBytes)
		}
		return nil
	}
	defer func() {
		if collector.active() {
			failCollected(errors.Join(ErrOwnerClosed, runErr))
		}
		owner.finishPendingLeaderTransfers(errors.Join(ErrOwnerClosed, runErr))
		for _, request := range pendingReadWave {
			owner.settleReadDelivery(request.read.delivery,
				ownerReply{err: errors.Join(ErrOwnerClosed, runErr)})
			owner.release(request.bytes)
		}
		clear(pendingReadWave)
		pendingReadWave = nil
		for _, request := range deferredReads.requests {
			owner.settleReadDelivery(request.read.delivery,
				ownerReply{err: errors.Join(ErrOwnerClosed, runErr)})
			owner.release(request.bytes)
		}
		if ingressBarrierPending {
			reply := ownerReply{err: errors.Join(ErrOwnerClosed, runErr)}
			if ingressBarrier.read.delivery != nil {
				owner.settleReadDelivery(ingressBarrier.read.delivery, reply)
			} else {
				ingressBarrier.reply.send(reply)
			}
			owner.release(ingressBarrier.bytes)
			ingressBarrier = ownerRequest{}
			ingressBarrierPending = false
		}
	}()
	busyTurns := 0
	for {
		if cause := context.Cause(ctx); cause != nil {
			return owner.stop(cause)
		}
		if owner.wakeAllPending.Swap(false) {
			if hasWakeAll {
				wakeAllHost.WakeAll()
			}
			readyBlocked = false
		}
		if owner.nodeWakePending.Swap(false) {
			owner.applyNodeWakes()
			readyBlocked = false
		}
		if err := owner.advancePendingLeaderTransfers(); err != nil {
			return owner.stop(err)
		}
		// A continuously runnable Host or outbound queue must not starve SQL
		// admission, authority validation, deferred reads, ticks, or async
		// completions. Control requests retain their existing Ready barrier.
		if busyTurns == ownerProgressQuantum {
			busyTurns = 0
			if _, err := deferredReads.retry(handleRequest); err != nil {
				return owner.stop(err)
			}
			if err := admitIngressTurn(); err != nil {
				return owner.stop(err)
			}
			select {
			case _, ok := <-asyncNotify:
				if !ok {
					asyncNotify, asyncHost = nil, nil
				} else {
					readyBlocked = false
					asyncHost.WakePipelined()
				}
			default:
			}
			// Service both sources once. A permanently ready async channel
			// must not compete with a pending tick for the fairness turn.
			// A control barrier must drain a finite prefix of Host work. Keep
			// the pulse pending until that barrier runs: adding fresh timer work
			// here can prevent the drain forever while peer ingress is fenced.
			if !ingressBarrierPending {
				select {
				case _, ok := <-owner.pulse:
					if !ok {
						owner.pulse = nil
					} else {
						readyBlocked = false
						if err := offerTicks(); err != nil {
							return owner.stop(err)
						}
					}
				default:
				}
			}
		}
		busyTurns++
		for outboundTurns := 0; outboundTurns < ownerProgressQuantum; outboundTurns++ {
			if pending.Message == nil && pending.Authority == nil {
				outbound, ok := owner.host.PopOutbound()
				if !ok {
					break
				}
				size := raftauthority.CanonicalMessageBytes
				var err error
				if (outbound.Message == nil) == (outbound.Authority == nil) {
					err = ErrInvalidOwner
				} else if outbound.Message != nil {
					size, err = raftmember.MeasureOrdinaryMessage(outbound.Message)
				}
				if err != nil || int64(size) > owner.limits.MaxPendingOutboundBytes {
					return owner.stop(errors.Join(ErrInvalidOwner, err))
				}
				pending = outbound
			}
			if owner.outbound == nil {
				return owner.stop(errors.New("raftservice: outbound message has no transport"))
			}
			err := owner.outbound.Send(pending)
			if slot := pending.AuthoritySlot; slot != nil && (err == nil || err == rafttransport.ErrBackpressure) {
				slot.Release()
			}
			if slot := pending.HeartbeatSlot; slot != nil && (err == nil || err == rafttransport.ErrBackpressure) {
				slot.Release()
			}
			switch err {
			case nil:
				pending = raftmember.OutboundMessage{}
			case rafttransport.ErrBackpressure:
				// Send refused ownership of this ordinary network packet. Raft
				// repairs packet loss; retaining it here would block unrelated
				// peers and all Host progress behind one isolated destination.
				// Accepted transport frames, durable Ready, ingress and results
				// remain owned by their existing queues. MeasureOrdinaryMessage
				// excludes snapshots before Send. Wrapped/mixed faults stay fatal.
				pending = raftmember.OutboundMessage{}
			case rafttransport.ErrTransportClosed:
				// The shared transport may observe shutdown before this owner.
				// Only that exact cancellation race is expected; an independently
				// closed transport remains a fatal component failure.
				if cause := context.Cause(ctx); cause != nil {
					return owner.stop(cause)
				}
				return owner.stop(err)
			default:
				return owner.stop(err)
			}
		}

		if !readyBlocked {
			progress, done, err := owner.host.RunOne()
			owner.metrics.observeProgress(progress, done, err)
			switch {
			case errors.Is(err, multiraft.ErrOutboxFull):
				// The next loop transfers one Host-owned message into the retained
				// slot before entering RunOne again.
				continue
			case errors.Is(err, nodemem.ErrRaftMemory):
				// ShareRaft proposal refusal rejects only the over-budget
				// proposal and must not stall Ready or sibling groups.
				continue
			case errors.Is(err, raftmember.ErrRuntimeFailed),
				errors.Is(err, raftmember.ErrRuntimeClosed),
				errors.Is(err, multiraft.ErrHostClosed):
				return owner.stop(err)
			case err != nil:
				// Runtime persistence and retryable result-settlement boundaries
				// retain the exact Ready phase. Do not spin on a failed device or
				// sink: the next bounded ingress event or logical pulse retries it.
				readyBlocked = true
			case done:
				retryDeferredReads = true
				if err := owner.syncMembershipAuthority(progress.Group); err != nil {
					return owner.stop(err)
				}
				owner.finishReadOutcomes(progress.ReadOutcomes)
				raftmodel.ReleaseReadOutcomes(progress.ReadOutcomes)
				if len(pendingReadWave) > 0 && len(owner.pendingReads) == 0 {
					if err := flushReadWave(); err != nil {
						return owner.stop(err)
					}
				}
				// Published apply and term changes are only observable after a
				// completed Host turn for that group, so every such turn (not
				// only those reporting applied entries) re-evaluates its parked
				// applied-floor reads.
				if owner.parkedReadItems.Load() != 0 {
					owner.settleParkedReads(progress.Group)
				}
				// The same turn boundary retires an applied clock tick.
				if owner.closedTimestampWork != 0 {
					owner.observeClosedTimestampTurn(progress.Group)
				}
				if owner.metrics != nil && owner.metrics.Leaders.active() {
					if status, err := owner.host.Status(progress.Group); err == nil {
						owner.metrics.Leaders.observe(status, progress.Group)
					}
				}
				if progress.AppliedCount > 0 {
					state := waveStateFor(progress.Group)
					if progress.AppliedCount >= state.inFlight {
						state.inFlight = 0
					} else {
						state.inFlight -= progress.AppliedCount
					}
					if collector.active() && collector.group == progress.Group && evaluateProposalWave(time.Now()) {
						if err := flushProposalWave(false, true); err != nil {
							return owner.stop(err)
						}
					}
				}
				if progress.Kind == multiraft.ProgressProposal {
					if err := admitIngressTurn(); err != nil {
						return owner.stop(err)
					}
				}
				continue
			}
		}

		if collector.active() {
			now := time.Now()
			if !proposalWaveDeadline.IsZero() && !now.Before(proposalWaveDeadline) {
				if err := flushProposalWave(true, true); err != nil {
					return owner.stop(err)
				}
				continue
			}
			if evaluateProposalWave(now) {
				if err := flushProposalWave(false, true); err != nil {
					return owner.stop(err)
				}
				continue
			}
		}

		if len(pendingReadWave) > 0 && (len(owner.pendingReads) == 0 && readWaveTimerC == nil || (!readWaveDeadline.IsZero() && !time.Now().Before(readWaveDeadline))) {
			if err := flushReadWave(); err != nil {
				return owner.stop(err)
			}
			continue
		}

		if retryDeferredReads && !readyBlocked {
			retryDeferredReads = false
			progressed, err := deferredReads.retry(handleRequest)
			if err != nil {
				return owner.stop(err)
			}
			if progressed {
				continue
			}
		}

		if ingressBarrierPending {
			if collector.active() {
				if err := flushProposalWave(false, false); err != nil {
					return owner.stop(err)
				}
			}
			if len(pendingReadWave) > 0 {
				if err := flushReadWave(); err != nil {
					return owner.stop(err)
				}
			}
			request := ingressBarrier
			ingressBarrier = ownerRequest{}
			ingressBarrierPending = false
			readyBlocked = false
			if err := handleRequest(request); err != nil {
				if errors.Is(err, errOwnerReadDeferred) {
					deferredReads.retain(request)
					retryDeferredReads = true
					continue
				}
				return owner.stop(err)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return owner.stop(context.Cause(ctx))
		case <-proposalWaveTimerC:
			proposalWaveTimerC = nil
			proposalWaveDeadline = time.Time{}
			readyBlocked = false
			retryDeferredReads = true
			if err := flushProposalWave(true, true); err != nil {
				return owner.stop(err)
			}
			continue
		case <-readWaveTimerC:
			readWaveTimerC = nil
			readyBlocked = false
			retryDeferredReads = true
			if err := flushReadWave(); err != nil {
				return owner.stop(err)
			}
			continue
		case <-owner.wakeAllNotify:
			if owner.wakeAllPending.Swap(false) && hasWakeAll {
				wakeAllHost.WakeAll()
			}
			if owner.nodeWakePending.Swap(false) {
				owner.applyNodeWakes()
			}
			readyBlocked = false
			continue
		case <-owner.transferNotify:
			// A retained transfer needs another bounded visit. Give any already
			// queued ingress the same turn before returning to Host: the wake is
			// advisory, and selecting it ahead of ingress must not turn the finite
			// transfer sweep into an ingress starvation point.
			readyBlocked = false
			retryDeferredReads = true
			if err := admitIngressTurn(); err != nil {
				return owner.stop(err)
			}
			continue
		case _, ok := <-asyncNotify:
			if !ok {
				asyncNotify = nil
				asyncHost = nil
				continue
			}
			readyBlocked = false
			retryDeferredReads = true
			asyncHost.WakePipelined()
		case request := <-owner.ingress:
			readyBlocked = false
			retryDeferredReads = true
			if !proposalIngressCandidate(request) {
				if request.kind == requestReadLinear && !request.read.forceReadIndex && request.read.delivery != nil {
					pendingReadWave = append(pendingReadWave, request)
					var trailing ownerRequest
					hasTrailing := false
					for len(pendingReadWave) < 64 && !hasTrailing {
						select {
						case next := <-owner.ingress:
							if next.kind == requestReadLinear && !next.read.forceReadIndex && next.read.delivery != nil {
								pendingReadWave = append(pendingReadWave, next)
							} else {
								trailing, hasTrailing = next, true
							}
						default:
							goto checkReadWave
						}
					}
				checkReadWave:
					pendingCount := int(owner.pendingReadItems.Load())
					if len(pendingReadWave) >= 2 || pendingCount >= 2 {
						concurrentReadsUntil = time.Now().Add(20 * time.Millisecond)
					}
					shouldFlush := false
					switch {
					case len(pendingReadWave) >= 32:
						shouldFlush = true
					case hasTrailing && trailing.kind != requestInbound && trailing.kind != requestReadAuthorityValidate:
						// Preserve ordering ahead of non-read / control / proposal requests.
						shouldFlush = true
					case !lastWaveUsedReadIndex || concurrentReadsUntil.IsZero():
						shouldFlush = true
					default:
						now := time.Now()
						if now.After(concurrentReadsUntil) {
							concurrentReadsUntil = time.Time{}
							lastReadWaveSize = 0
							shouldFlush = true
						} else {
							inFlight := len(owner.pendingReads) + owner.sharedReadWaiterCount
							available := pendingCount - inFlight
							target := available
							if len(owner.pendingReads) == 0 && lastReadWaveSize > target {
								target = lastReadWaveSize
							}
							if target < 2 && pendingCount >= 2 {
								target = 2
							}
							if target > 32 {
								target = 32
							}
							if target < 2 || len(pendingReadWave) >= target {
								shouldFlush = true
							} else {
								armReadWaveTimer(35 * time.Microsecond)
							}
						}
					}
					if shouldFlush {
						if err := flushReadWave(); err != nil {
							return owner.stop(err)
						}
					}
					if hasTrailing {
						if trailing.kind == requestProposal {
							if err := ingestProposal(trailing); err != nil {
								return owner.stop(err)
							}
						} else if trailing.kind == requestInbound || trailing.kind == requestReadAuthorityValidate ||
							leaderTransferRequest(trailing) || readIngressCandidate(trailing) {
							if err := handleRequest(trailing); err != nil {
								if errors.Is(err, errOwnerReadDeferred) {
									deferredReads.retain(trailing)
									continue
								}
								return owner.stop(err)
							}
						} else {
							if collector.active() {
								if err := flushProposalWave(false, false); err != nil {
									return owner.stop(err)
								}
							}
							ingressBarrier, ingressBarrierPending = trailing, true
						}
					}
					continue
				}
				if request.kind == requestInbound || readIngressCandidate(request) || request.kind == requestReadAuthorityValidate {
					var releasedItems int
					var releasedBytes int64
					cur := request
					for burst := 0; ; burst++ {
						err := owner.handle(cur)
						if errors.Is(err, errOwnerReadDeferred) {
							deferredReads.retain(cur)
						} else if !errors.Is(err, errOwnerTransferDeferred) {
							releasedItems++
							releasedBytes += cur.bytes
							if cur.async && err != nil {
								owner.releaseBatch(releasedItems, releasedBytes)
								return owner.stop(err)
							}
						}
						if burst >= 31 {
							break
						}
						select {
						case next := <-owner.ingress:
							if next.kind == requestInbound || next.kind == requestReadAuthorityValidate {
								cur = next
								continue
							}
							if next.kind == requestReadLinear && !next.read.forceReadIndex && next.read.delivery != nil {
								if len(owner.pendingReads) > 0 || len(pendingReadWave) > 0 {
									pendingReadWave = append(pendingReadWave, next)
									armReadWaveTimer(35 * time.Microsecond)
									break
								}
								cur = next
								continue
							}
							if readIngressCandidate(next) {
								cur = next
								continue
							}
							owner.releaseBatch(releasedItems, releasedBytes)
							releasedItems, releasedBytes = 0, 0
							if len(pendingReadWave) > 0 {
								if err := flushReadWave(); err != nil {
									return owner.stop(err)
								}
							}
							if next.kind == requestProposal {
								if err := ingestProposal(next); err != nil {
									return owner.stop(err)
								}
							} else if leaderTransferRequest(next) {
								if err := handleRequest(next); err != nil {
									return owner.stop(err)
								}
							} else {
								if collector.active() {
									if err := flushProposalWave(false, false); err != nil {
										return owner.stop(err)
									}
								}
								ingressBarrier, ingressBarrierPending = next, true
							}
						default:
						}
						break
					}
					if releasedItems > 0 {
						owner.releaseBatch(releasedItems, releasedBytes)
					}
					continue
				}
				if collector.active() {
					if err := flushProposalWave(false, false); err != nil {
						return owner.stop(err)
					}
				}
				if len(pendingReadWave) > 0 {
					if err := flushReadWave(); err != nil {
						return owner.stop(err)
					}
				}
				if err := handleRequest(request); err != nil {
					if errors.Is(err, errOwnerReadDeferred) {
						deferredReads.retain(request)
						continue
					}
					return owner.stop(err)
				}
				continue
			}
			if len(pendingReadWave) > 0 {
				if err := flushReadWave(); err != nil {
					return owner.stop(err)
				}
			}
			if err := ingestProposal(request); err != nil {
				return owner.stop(err)
			}
		case _, ok := <-owner.pulse:
			readyBlocked = false
			retryDeferredReads = true
			if !ok {
				owner.pulse = nil
				continue
			}
			if err := offerTicks(); err != nil {
				return owner.stop(err)
			}
		}
	}
}

// Startup publishes every recovered group before any ingress is served. During
// RunOne only Progress.Group can have changed: sweeping the other groups on
// every Ready micro-step makes serving cost grow with the number of shards.
func (owner *Owner) syncMembershipAuthorities() error {
	for _, group := range owner.groups {
		if err := owner.syncMembershipAuthority(group); err != nil {
			return err
		}
	}
	return nil
}

func (owner *Owner) syncMembershipAuthority(group raftmember.GroupKey) error {
	if owner.authority == nil {
		return nil
	}
	publication, err := owner.host.Publication(group)
	if err != nil {
		return err
	}
	replayHost, hasReplayHost := owner.host.(configurationReplayHost)
	replayAuthority, hasReplayAuthority := owner.authority.(configurationReplayAuthority)
	if hasReplayHost && hasReplayAuthority {
		replay, replayErr := replayHost.ConfigurationReplay(group)
		if replayErr != nil {
			return replayErr
		}
		if replay != nil {
			err = replayAuthority.PublishCommittedAuthorityWithReplay(
				group, publication.ReplicaSetVersion, publication.ConfState, replay)
		} else {
			err = owner.authority.PublishCommittedAuthority(
				group, publication.ReplicaSetVersion, publication.ConfState)
		}
	} else {
		err = owner.authority.PublishCommittedAuthority(
			group, publication.ReplicaSetVersion, publication.ConfState)
	}
	if err != nil {
		return fmt.Errorf("publish group %x membership version %d: %w", group.GroupID, publication.ReplicaSetVersion, err)
	}
	grant, grantFound, err := owner.authority.CurrentTransitionGrant(group)
	if err != nil || !grantFound {
		return err
	}
	// A promotion witness only authorizes elections for an applied learner.
	// Restart may retain both AddLearner and AddNode after the applied cut;
	// replay the learner first instead of publishing its later witness early.
	if !containsSorted(publication.ConfState.GetLearners(), grant.TargetMember) {
		return owner.authority.ClearDurablePromotion(group)
	}
	proof, found, err := owner.host.DurablePromotion(group, grant.TargetMember)
	if err != nil {
		return err
	}
	if found {
		if err := owner.authority.PublishDurablePromotion(group, proof); err != nil {
			return fmt.Errorf("publish group %x promotion at version %d: %w", group.GroupID, proof.Version, err)
		}
		return nil
	}
	return owner.authority.ClearDurablePromotion(group)
}

func (owner *Owner) handle(request ownerRequest) error {
	reply := ownerReply{}
	switch request.kind {
	case requestProposal:
		member, found := owner.members[request.group]
		if !found || !servingFenceMatchesIdentity(request.fence, member) {
			reply.err = ErrServingFence
			break
		}
		command, err := replication.OpenCommand(request.data)
		if err != nil {
			reply.err = err
			break
		}
		if replication.IsDataAuthority(command.AuthorityClass) &&
			!owner.dataEpochsMatchApplied(request.group, command) {
			// The applied binding has already moved. Refuse before enqueue so
			// a catalog that still names the previous ownership cannot become
			// an admitted unknown. The refusal is cleared once this proposal
			// carries the applied epochs.
			if member.state == memberProposalQuiesced {
				member.state = memberServing
				owner.storeOwnerMember(request.group, member)
			}
			reply.err = ErrServingFence
			break
		}
		if member.state == memberProposalQuiesced && replication.IsDataAuthority(command.AuthorityClass) {
			// Once the applied epochs have moved, a command that matches them
			// is the post-publish write and must be admitted. Until then, user
			// data stays out of the registry while topology still runs.
			if owner.memberEpochsLagApplied(request.group, member.command) ||
				owner.ownershipQuiesceSuperseded(request.group, &member) {
				member.state = memberServing
				owner.storeOwnerMember(request.group, member)
			} else {
				reply.err = raftserve.ErrProposalRefused
				break
			}
		}
		if !commandMatchesFence(command, request.fence) && !CatalogCommandReplayMatchesFence(command, request.fence) {
			reply.err = ErrServingFence
			break
		}
		status, err := owner.host.Status(request.group)
		if err != nil {
			reply.err = err
			break
		}
		reply.state = ServingState{
			Identity: member.identity,
			Command:  member.command,
			Status:   status,
		}
		if request.authorize != nil && !request.authorize(reply.state) {
			reply.err = ErrServingAuthorization
			break
		}
		if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
			status.Term != request.fence.Term {
			reply.err = owner.notLeader(request.group, status)
			break
		}
		reply.waiter, reply.err = owner.registry.Enqueue(owner.host, request.group, request.data)
		if reply.err == nil {
			reply.waiter, reply.err = handoffProposalWaiter(request.delivery, reply.waiter)
		}
	case requestInbound:
		release := request.inbound.ControlRelease()
		if request.inbound.Group != request.group || inboundPayloadCount(request.inbound) != 1 {
			reply.err = ErrInvalidOwner
		} else if member, found := owner.members[request.group]; found &&
			member.generation.isQuiescing() {
			// The authenticated transport has already transferred ownership.
			// Deliberately discard ordinary Raft traffic while the committed
			// schema transition drains the old runtime generation. Raft repairs
			// this bounded packet loss after installation; admitting it would let
			// peer heartbeats keep quiescence permanently busy.
			reply.err = nil
		} else if request.inbound.Message != nil {
			if host, ok := owner.host.(recyclingHeartbeatHost); ok && release != nil {
				reply.err = host.AdoptRecyclableHeartbeat(request.group, request.inbound.Message, request.inbound.Quiescence, release)
			} else if marked, ok := owner.host.(markedMessageHost); ok && request.inbound.Quiescence.Present() {
				reply.err = marked.AdoptMarkedMessage(request.group, request.inbound.Message, request.inbound.Quiescence)
			} else {
				reply.err = owner.host.AdoptMessage(request.group, request.inbound.Message)
			}
			if reply.err == nil {
				release = nil
			}
		} else if authorityHost, ok := owner.host.(authenticatedAuthorityInboundHost); ok &&
			request.inbound.From != 0 {
			reply.err = authorityHost.AdoptAuthenticatedAuthorityMessage(
				request.group, request.inbound.From, request.inbound.Authority,
			)
			if errors.Is(reply.err, raftauthority.ErrPolicyDisabled) {
				reply.err = nil
			}
		} else if authorityHost, ok := owner.host.(authorityInboundHost); !ok {
			// The authority protocol is opt-in. A correctly authenticated control
			// frame is safely discarded when this owner still uses ReadIndex.
			reply.err = nil
		} else {
			reply.err = authorityHost.AdoptAuthorityMessage(request.group, request.inbound.Authority)
			if errors.Is(reply.err, raftauthority.ErrPolicyDisabled) {
				reply.err = nil
			}
		}
		if release != nil {
			release()
		}
		if request.dropTransient && isTransientInboundAdoptError(reply.err) {
			owner.inboundDropped.Add(1)
			reply.err = nil
		}
	case requestCampaign:
		reply.err = owner.host.RequestCampaign(request.group)
	case requestStatus:
		member, found := owner.members[request.group]
		if !found {
			reply.err = multiraft.ErrGroupNotFound
			break
		}
		reply.state.Identity = member.identity
		reply.state.Command = member.command
		reply.state.Status, reply.err = owner.host.Status(request.group)
		if reply.err == nil {
			publication, publicationErr := owner.host.Publication(request.group)
			reply.err = publicationErr
			if publicationErr == nil && publication.ReplicaSetVersion != 0 {
				// A probe is the source of the caller's next serving fence. Read the
				// same durable publication metadata as a full snapshot, but do not
				// acquire table generations or rescan the hidden state image.
				// Runtime retains the pending-result-settlement fence around this cut.
				fence, fenceErr := owner.host.SnapshotAuthorizationFence(request.group)
				reply.err = fenceErr
				if fenceErr == nil {
					reply.err = owner.syncCommandFenceFromSnapshot(request.group, publication, fence)
					reply.state.Command = owner.members[request.group].command
				}
			}
		}
	case requestMembership:
		if request.membership.Kind == MembershipTransferLeader {
			err := owner.beginLeaderTransfer(request)
			if errors.Is(err, errOwnerTransferDeferred) {
				return err
			}
			if err == nil {
				// beginLeaderTransfer already replied to a request whose
				// cancellation won before owner admission.
				return nil
			}
			reply.err = err
			break
		}
		reply.err = owner.applyMembership(request.membership)
	case requestReplicaObservation:
		if member, found := owner.members[request.group]; found {
			reply.observation.Identity = member.identity
		}
		if request.targetMember == 0 {
			reply.err = ErrInvalidOwner
			break
		}
		if _, found := owner.members[request.group]; !found {
			reply.err = multiraft.ErrGroupNotFound
			break
		}
		reply.observation.Status, reply.err = owner.host.Status(request.group)
		if reply.err == nil {
			reply.observation.Publication, reply.err = owner.host.Publication(request.group)
		}
		if reply.err == nil {
			reply.observation.TargetProgress, reply.observation.ProgressFound, reply.err =
				owner.host.Progress(request.group, request.targetMember)
		}
		if reply.err == nil {
			reply.observation.State, reply.err = owner.host.SnapshotState(request.group)
		}
		if reply.err == nil {
			certificate, certificateErr := owner.host.SnapshotBaseCertificate(request.group)
			if certificateErr != nil && !errors.Is(certificateErr, replicatedstate.ErrSnapshotBase) {
				reply.err = certificateErr
			} else if certificate.Digest == reply.observation.State.SnapshotBaseDigest &&
				stateMatchesReplicaGroup(certificate.Manifest.State, request.group) &&
				certificate.Manifest.State.ConfState != nil &&
				containsSorted(certificate.Manifest.State.ConfState.GetLearners(), request.targetMember) &&
				!containsSorted(certificate.Manifest.State.ConfState.GetVoters(), request.targetMember) {
				reply.observation.SnapshotBase = &certificate
			}
		}
		if reply.err == nil {
			reply.err = owner.syncCommandFenceFromState(request.group, reply.observation)
		}
	case requestRaftDiagnostics:
		reply.diagnostics, reply.err = owner.observeRaftDiagnostics(request.group)
	case requestReplicaHealthObservation:
		if request.group == (raftmember.GroupKey{}) || request.targetMember == 0 {
			reply.err = ErrInvalidOwner
			break
		}
		member, found := owner.members[request.group]
		if !found {
			reply.err = multiraft.ErrGroupNotFound
			break
		}
		if member.identity.MemberID != request.targetMember {
			reply.err = ErrServingFence
			break
		}
		reply.health.Identity = member.identity
		reply.health.Status, reply.err = owner.host.Status(request.group)
		if reply.err == nil {
			reply.health.Publication, reply.err = owner.host.Publication(request.group)
		}
		if reply.err == nil {
			fence, fenceErr := owner.host.SnapshotAuthorizationFence(request.group)
			reply.err = fenceErr
			if fenceErr == nil && !validReplicaHealthObservation(
				request.group, member.identity, reply.health.Status, reply.health.Publication, fence,
			) {
				reply.err = ErrServingFence
			}
			if reply.err == nil {
				reply.err = owner.syncCommandFenceFromSnapshot(
					request.group, reply.health.Publication, fence,
				)
			}
		}
	case requestOwnershipTransition:
		if request.ownershipRelease {
			owner.releaseOwnershipQuiesce(request.fence)
			break
		}
		reply.err = owner.applyOwnershipTransition(request.fence, request.data, request.ownershipDrainExpired)
	case requestSplitSourceLeadership:
		err := owner.beginLeaderTransfer(request)
		if errors.Is(err, errOwnerTransferDeferred) {
			return err
		}
		if err == nil {
			return nil
		}
		reply.err = err
	case requestSchemaLeadershipTransfer:
		err := owner.beginLeaderTransfer(request)
		if errors.Is(err, errOwnerTransferDeferred) {
			return err
		}
		if err == nil {
			return nil
		}
		reply.err = err
	case requestFenceCommittedSchemaGeneration:
		reply.err = owner.fenceCommittedSchemaGeneration(request)
	case requestSchemaTransition:
		reply.err = owner.applySchemaTransition(request.fence, request.data)
	case requestReplicaRetirement:
		reply.err = owner.retireReplica(request)
	case requestValidateReplicaRetirement:
		reply.err = owner.validateReplicaRetirement(request)
	case requestInstallExecutionGroup:
		reply.err = owner.handleInstallExecutionGroup(request.registryChange, request.install, request.pointReadSlot)
	case requestRemoveExecutionGroup:
		reply.err = owner.handleRemoveExecutionGroup(request.registryChange, request.group, request.install.Identity)
	case requestObserveSchemaTransition:
		_, reply.committed, reply.err = owner.host.ObserveSchemaTransition(
			request.group, request.data,
		)
	case requestQuiesceSchemaGeneration:
		reply.err = owner.quiesceSchemaGeneration(request)
	case requestInstallSchemaGeneration:
		reply.err = owner.installSchemaGeneration(request)
	case requestWakeGroup:
		if wakeHost, ok := owner.host.(wakeGroupHost); ok {
			reply.err = wakeHost.WakeGroup(request.group)
		} else {
			reply.err = owner.host.RequestTick(request.group)
		}
	case requestReadAuthorityValidate:
		member, found := owner.members[request.group]
		if !found || request.authorityGeneration == nil ||
			member.generation != request.authorityGeneration ||
			member.permit != request.authorityPermit ||
			!request.authorityPermit.valid(request.fence, request.authorityGeneration) ||
			!member.generation.active() ||
			!servingFenceMatchesIdentity(request.fence, member) {
			reply.err = ErrServingFence
			break
		}
		status, statusErr := owner.host.Status(request.group)
		if statusErr != nil {
			reply.err = statusErr
			break
		}
		if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
			status.Term != request.fence.Term {
			reply.err = owner.notLeader(request.group, status)
			break
		}
		if authorityHost, ok := owner.host.(readAuthorityOwnerHost); ok {
			reply.err = authorityHost.ValidateReadAuthorityToken(
				request.group, request.authorityToken,
			)
		} else {
			reply.err = raftauthority.ErrPolicyDisabled
		}
	case requestReadLinear, requestReadFollower, requestReadTransaction, requestReadRequestLedger,
		requestReadExecutionPin, requestReadRouteGate:
		member, found := owner.members[request.group]
		if !found ||
			!servingFenceMatchesIdentity(request.read.fence, member) {
			reply.err = ErrServingFence
			break
		}
		if request.kind == requestReadTransaction {
			if member.recovery == nil {
				reply.err = ErrServingFence
				break
			}
		} else if request.kind == requestReadRequestLedger {
			if _, ok := member.recovery.(RequestLedgerSource); !ok {
				reply.err = ErrServingFence
				break
			}
		} else if request.kind == requestReadExecutionPin {
			if _, ok := member.recovery.(ExecutionPinSource); !ok {
				reply.err = ErrServingFence
				break
			}
		} else if request.kind == requestReadRouteGate {
			if _, ok := member.recovery.(RouteGateSource); !ok {
				reply.err = ErrServingFence
				break
			}
		} else if member.read == nil {
			reply.err = ErrServingFence
			break
		}
		if member.generation == nil || member.generation.isQuiescing() {
			reply.err = ErrServingFence
			break
		}
		status, err := owner.host.Status(request.group)
		if err != nil {
			reply.err = err
			break
		}
		if status.MemberID != member.identity.MemberID {
			reply.err = ErrServingFence
			break
		}
		if status.Term != request.read.fence.Term {
			reply.err = owner.notLeader(request.group, status)
			break
		}
		serving := ServingState{Identity: member.identity, Command: member.command, Status: status}
		if request.read.authorize != nil && !request.read.authorize(serving) {
			reply.err = ErrServingAuthorization
			break
		}
		if request.kind == requestReadFollower {
			minApplied := request.read.minimumApplied
			if request.read.checkClosedTimestamp {
				// The replicated closure and Applied come from one published
				// cut: every write at or below the closure is applied there.
				// Also refuse a closure pushed more than MaxOffset ahead of
				// this replica's own wall clock (e.g., by a fast-skewed leader)
				// so ReadStale cannot trust a future-dated closure.
				if status.ClosedTimestamp.IsEmpty() ||
					owner.closedTimestampAheadOfWall(status.ClosedTimestamp) ||
					!request.read.readCut.IsEmpty() && !request.read.readCut.LessEq(status.ClosedTimestamp) {
					reply.err = ErrReadCutNotClosed
					break
				}
				if status.Applied > minApplied {
					minApplied = status.Applied
				}
			}
			if status.Applied < minApplied {
				// A follower that cannot serve the cut yet, whether it parks
				// or refuses the read, must not hold the group asleep.
				owner.wakeRefusingFollower(request.group, status)
				if request.read.waitApplied && request.read.delivery != nil {
					// A fenced generation can never grant the pin a settle
					// needs; refuse now exactly as the non-waiting path does.
					if !member.generation.active() {
						reply.err = ErrServingFence
						break
					}
					if owner.pendingReadSlotsFull() {
						reply.err = ErrIngressFull
						break
					}
					owner.parkFollowerRead(request.group, request.read.delivery, member, serving, minApplied)
					// Settled only by settleParkedReads or failParkedReads.
					return nil
				}
				reply.err = replicatedstate.ErrReadBehind
				break
			}
			if !member.generation.acquire() {
				reply.err = ErrServingFence
				break
			}
			reply.read = readAuthorization{source: member.read,
				minimumApplied: minApplied, generation: member.generation,
				state: serving}
			break
		}
		if status.LeaderID != member.identity.MemberID {
			reply.err = owner.notLeader(request.group, status)
			break
		}
		if request.read.staleReadDemand {
			owner.noteStaleReadDemand(request.group, status)
			// The demand path republished the member; continue from that cut
			// so no later store here can revert its clock-tick state.
			member = owner.members[request.group]
		}
		authorityTried := false
		if request.kind == requestReadLinear && request.read.authorityEligible &&
			!request.read.forceReadIndex && request.read.delivery != nil {
			if authority, usable, authorityErr, tried := owner.tryReadAuthority(
				request.group, request.read.minimumApplied, status, member, serving,
			); usable {
				if authorityErr != nil {
					reply.err = authorityErr
				} else {
					reply.read = authority
				}
				break
			} else {
				authorityTried = tried
			}
		}
		request.read.delivery.source = member.read
		request.read.delivery.recovery = member.recovery
		request.read.delivery.requestLedger, _ = member.recovery.(RequestLedgerSource)
		request.read.delivery.executionPin, _ = member.recovery.(ExecutionPinSource)
		request.read.delivery.routeGate, _ = member.recovery.(RouteGateSource)
		request.read.delivery.minimumApplied = request.read.minimumApplied
		request.read.delivery.generation = member.generation
		request.read.delivery.serving = serving
		delivery := request.read.delivery
		if owner.pendingReadSlotsFull() {
			reply.err = ErrIngressFull
			break
		}
		if !delivery.contextSet {
			// The batch was frozen before the quorum round began. Requests
			// published later must issue another round, even if local leadership
			// and serving generation still appear unchanged.
			if !request.read.forceReadIndex {
				if shared, ok := owner.sharedReadBarrierFor(request.group, delivery.generation, delivery.admission, status.Term); ok {
					delivery.context = shared
					delivery.contextSet = true
					waiters := owner.sharedBarrierWaiters[shared]
					if waiters == nil {
						waiters = owner.acquireSharedBarrierSlice()
					}
					owner.sharedBarrierWaiters[shared] = append(waiters, delivery)
					owner.sharedReadWaiterCount++
					owner.metrics.observeReadIndexShared(request.group)
					return nil
				}
			}
			context, contextErr := owner.nextReadContext(member.identity.NodeIncarnation)
			if contextErr != nil {
				reply.err = contextErr
				break
			}
			delivery.context = context
			delivery.contextSet = true
		}
		// publish increments readAdmissionSequence atomically before enqueuing:
		// every eligible read has already been invoked and published before
		// the protocol can produce this proof.
		cutoff := owner.readAdmissionSequence.Load()
		if err := owner.host.ReadIndex(request.group, delivery.context[:]); err != nil {
			if errors.Is(err, raftmodel.ErrReadyPending) {
				// The event loop retains this exact request until the Host has
				// drained the pending Ready. Returning here deliberately bypasses
				// settlement; replying would turn ordinary async persistence into
				// a spurious user-visible availability failure.
				return errors.Join(errOwnerReadDeferred, err)
			}
			reply.err = err
			break
		}
		if authorityTried || request.read.authorityFallback {
			owner.metrics.observeAuthorityReadIndexFallback(request.group)
		}
		owner.pendingReads[delivery.context] = delivery
		// No later admitted read can use this proof when the primary is
		// already the newest admission. Avoid map churn on serial reads.
		if cutoff > delivery.admission {
			owner.setSharedReadBarrier(request.group, delivery.context, delivery.generation, cutoff, status.Term)
		}
		// The reply is settled only by the matching quorum barrier.
		return nil
	default:
		reply.err = ErrInvalidOwner
	}
	if (request.kind == requestReadLinear || request.kind == requestReadFollower ||
		request.kind == requestReadTransaction ||
		request.kind == requestReadRequestLedger || request.kind == requestReadExecutionPin ||
		request.kind == requestReadRouteGate) &&
		request.read.delivery != nil {
		if !owner.settleReadDelivery(request.read.delivery, reply) && reply.read.generation != nil {
			reply.read.generation.release()
		}
	} else {
		request.reply.send(reply)
	}
	return reply.err
}

func (owner *Owner) stop(cause error) error {
	if cause == nil {
		cause = ErrOwnerClosed
	}
	// Invalidate all serving capabilities before transfer cleanup or Host.Close;
	// those paths may release lower-level Runtime state but must never leave a
	// caller with a usable permit during shutdown.
	owner.revokeAllServingFencePermits()
	// Resolve retained pre-admission transfers while the Host is still live so
	// their exact guards can be canceled. A dispatched transfer is already
	// synchronous and therefore cannot remain in this table.
	owner.finishPendingLeaderTransfers(errors.Join(ErrOwnerClosed, cause))
	// Close is serialized with every earlier Host call. Its serving lifecycle
	// callbacks resolve queued proposals and terminate admitted attempts that
	// can no longer apply locally before Done becomes observable.
	cause = errors.Join(cause, owner.host.Close())
	owner.mu.Lock()
	if owner.state != ownerClosed {
		owner.state = ownerClosed
		owner.stateAtomic.Store(uint32(ownerClosed))
		owner.failure = cause
		close(owner.done)
	}
	owner.mu.Unlock()
	// Mark every publish stripe closed and wait for in-flight non-blocking
	// enqueues to exit before draining owner.ingress.
	owner.closePublishGate()
	closedErr := ownerReply{err: errors.Join(ErrOwnerClosed, cause)}
	for key, delivery := range owner.pendingReads {
		delete(owner.pendingReads, key)
		group := delivery.serving.Identity.Group
		owner.settleReadDelivery(delivery, closedErr)
		if waiters := owner.sharedBarrierWaiters[key]; len(waiters) != 0 {
			for _, waiter := range waiters {
				owner.settleReadDelivery(waiter, closedErr)
			}
			owner.sharedReadWaiterCount -= len(waiters)
			delete(owner.sharedBarrierWaiters, key)
			owner.releaseSharedBarrierSlice(waiters)
		}
		if shared, ok := owner.inflightBarrier[group]; ok && shared.context == key {
			delete(owner.inflightBarrier, group)
		}
	}
	for group := range owner.parkedReads {
		owner.failParkedReads(group, closedErr.err)
	}
	for {
		select {
		case request := <-owner.ingress:
			request.reply.send(ownerReply{err: errors.Join(ErrOwnerClosed, cause)})
			owner.release(request.bytes)
		default:
			return cause
		}
	}
}

const (
	publishGateShards = 16
	publishClosedBit  = uint64(1) << 63
)

// publishGateShard tracks in-flight Owner.publish calls on one cache-line-
// padded stripe so concurrent producers never contend on a shared RWMutex.
type publishGateShard struct {
	state atomic.Uint64
	_     [120]byte
}

func (owner *Owner) publishShard(request *ownerRequest) *publishGateShard {
	h := uint64(request.kind)*0x9e3779b97f4a7c15 ^
		uint64(request.group.GroupID[0])<<8 ^
		uint64(request.group.GroupID[15]) ^
		uint64(request.targetMember)*0xbf58476d1ce4e5b9 ^
		uint64(request.bytes)*0x94d049bb133111eb
	if request.reply != nil {
		h ^= uint64(uintptr(unsafe.Pointer(request.reply))) >> 4
	} else if request.read.delivery != nil {
		h ^= uint64(uintptr(unsafe.Pointer(request.read.delivery))) >> 4
	} else if request.delivery != nil {
		h ^= uint64(uintptr(unsafe.Pointer(request.delivery))) >> 4
	}
	return &owner.publishGate[h&(publishGateShards-1)]
}

func (owner *Owner) enterPublish(shard *publishGateShard) bool {
	for {
		v := shard.state.Load()
		if v&publishClosedBit != 0 {
			return false
		}
		if shard.state.CompareAndSwap(v, v+1) {
			return true
		}
	}
}

func (owner *Owner) leavePublish(shard *publishGateShard) {
	shard.state.Add(^uint64(0))
}

func (owner *Owner) closePublishGate() {
	for i := range owner.publishGate {
		owner.publishGate[i].state.Or(publishClosedBit)
	}
	for i := range owner.publishGate {
		for owner.publishGate[i].state.Load()&^publishClosedBit != 0 {
			runtime.Gosched()
		}
	}
}

func (owner *Owner) closedError() error {
	owner.mu.Lock()
	failure := owner.failure
	owner.mu.Unlock()
	return errors.Join(ErrOwnerClosed, failure)
}

func bestEffortIngressLimit(limit int64) int64 {
	if limit <= 1 {
		return limit
	}
	return max(int64(1), (limit/4)*3+((limit%4)*3)/4)
}

// publish reserves and enqueues atomically under the lifecycle mutex. Because
// channel capacity equals the item budget, a successful reservation always has
// one immediate slot. This prevents a producer that raced stop from publishing
// after the final drain and waiting forever for a reply.
func (owner *Owner) publish(request ownerRequest) error {
	bytes := request.bytes
	if owner == nil || (!request.async && request.reply == nil) || bytes < 0 || bytes > owner.limits.MaxIngressBytes {
		return ErrIngressFull
	}
	itemLimit := int64(owner.limits.MaxIngressItems)
	byteLimit := owner.limits.MaxIngressBytes
	if request.dropTransient {
		// Reserve 25% of the ingress item and byte budgets for local
		// synchronous callers (catalog genesis, Campaign, Submit, ReadIndex)
		// so a best-effort inbound Raft burst cannot starve local operations.
		itemLimit = bestEffortIngressLimit(itemLimit)
		byteLimit = bestEffortIngressLimit(byteLimit)
	}
	shard := owner.publishShard(&request)
	if !owner.enterPublish(shard) {
		return owner.closedError()
	}
	if owner.stateAtomic.Load() != uint32(ownerRunning) {
		owner.mu.Lock()
		running := owner.state == ownerRunning
		failure := owner.failure
		owner.mu.Unlock()
		if !running {
			owner.leavePublish(shard)
			return errors.Join(ErrOwnerClosed, failure)
		}
	}
	if owner.ingressItems.Add(1) > itemLimit {
		owner.ingressItems.Add(-1)
		owner.leavePublish(shard)
		return ErrIngressFull
	}
	if bytes > 0 {
		for {
			cur := owner.ingressBytes.Load()
			if cur >= byteLimit || bytes > byteLimit-cur {
				owner.ingressItems.Add(-1)
				owner.leavePublish(shard)
				return ErrIngressFull
			}
			if owner.ingressBytes.CompareAndSwap(cur, cur+bytes) {
				break
			}
		}
	}
	if request.read.delivery != nil {
		for {
			cur := owner.readAdmissionSequence.Load()
			if cur == ^uint64(0) {
				if bytes > 0 {
					owner.ingressBytes.Add(-bytes)
				}
				owner.ingressItems.Add(-1)
				owner.leavePublish(shard)
				return ErrIngressFull
			}
			if owner.readAdmissionSequence.CompareAndSwap(cur, cur+1) {
				request.read.delivery.admission = cur + 1
				break
			}
		}
	}
	select {
	case owner.ingress <- request:
		owner.leavePublish(shard)
		return nil
	default:
		if bytes > 0 {
			owner.ingressBytes.Add(-bytes)
		}
		owner.ingressItems.Add(-1)
		owner.leavePublish(shard)
		return errors.Join(ErrInvalidOwner, ErrIngressFull)
	}
}

func (owner *Owner) release(bytes int64) {
	if bytes > 0 {
		owner.ingressBytes.Add(-bytes)
	}
	owner.ingressItems.Add(-1)
}

func (owner *Owner) releaseBatch(items int, bytes int64) {
	if bytes > 0 {
		owner.ingressBytes.Add(-bytes)
	}
	owner.ingressItems.Add(-int64(items))
}

func (owner *Owner) notifyTransfer() {
	if owner == nil || owner.transferNotify == nil {
		return
	}
	select {
	case owner.transferNotify <- struct{}{}:
	default:
	}
}

// enqueueDefinite honors cancellation before admission, then waits for the
// serialized owner's result. Local control operations that close or adopt SQL
// handles must not return an unknown outcome after changing handle ownership.
func (owner *Owner) enqueueDefinite(ctx context.Context, request ownerRequest) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	slot := owner.acquireReplySlot()
	request.reply = slot
	if err := owner.publish(request); err != nil {
		owner.releaseReplySlot(slot)
		return err
	}
	result := slot.recv()
	owner.releaseReplySlot(slot)
	return result.err
}

func (owner *Owner) takeReply(slot *ownerReplySlot, pooled bool) (ownerReply, error) {
	reply := slot.reply
	if pooled {
		owner.releaseReplySlot(slot)
	}
	return reply, reply.err
}

func (owner *Owner) enqueue(ctx context.Context, request ownerRequest) (ownerReply, error) {
	if ctx == nil {
		return ownerReply{}, ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return ownerReply{}, cause
	}
	pooled := false
	if request.reply == nil {
		request.reply = owner.acquireReplySlot()
		pooled = true
	}
	if err := owner.publish(request); err != nil {
		if pooled {
			owner.releaseReplySlot(request.reply)
		}
		return ownerReply{}, err
	}
	if request.delivery == nil {
		if request.transferDelivery != nil {
			select {
			case <-request.reply.done:
				return owner.takeReply(request.reply, pooled)
			case <-ctx.Done():
				if request.transferDelivery.state.CompareAndSwap(
					transferDeliveryPending, transferDeliveryCanceled,
				) {
					owner.transferCancelWake.Store(1)
					owner.notifyTransfer()
					cause := context.Cause(ctx)
					return ownerReply{}, errors.Join(errOwnerTransferCanceled, cause)
				}
				// Dispatching is one-way. The owner completes the synchronous
				// Host admission and the transfer's bounded outcome before
				// publishing this buffered result.
				reply := request.reply.recv()
				if pooled {
					owner.releaseReplySlot(request.reply)
				}
				return reply, reply.err
			}
		}
		select {
		case <-request.reply.done:
			return owner.takeReply(request.reply, pooled)
		case <-ctx.Done():
			return ownerReply{}, context.Cause(ctx)
		}
	}
	select {
	case <-request.reply.done:
		return owner.takeReply(request.reply, pooled)
	default:
	}
	select {
	case <-request.reply.done:
		return owner.takeReply(request.reply, pooled)
	case <-ctx.Done():
		if request.delivery.state.CompareAndSwap(
			proposalDeliveryPending, proposalDeliveryAbandoned,
		) {
			return ownerReply{}, errors.Join(ErrOutcomeUnknown, context.Cause(ctx))
		}
		// Owner won the handoff CAS and publishes to the buffered channel
		// immediately afterward. This receive cannot wait on Raft or storage.
		reply := request.reply.recv()
		if pooled {
			owner.releaseReplySlot(request.reply)
		}
		return reply, reply.err
	}
}

// Submit registers and proposes one already-canonical command. Cancellation
// after registry admission returns UnknownOutcomeError with an owned exact-byte
// retry payload.
func (owner *Owner) Submit(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) (Result, error) {
	return owner.submit(ctx, fence, command, false, nil)
}

// SubmitOwned transfers one exact-length, capacity-clamped command allocation
// into the synchronous serving path. It exists for the native server decoder,
// which already owns its frame and retains its request bytes for the duration
// of the call. Unlike Submit, an enqueue-time unknown does not copy retry bytes:
// the gateway retains the canonical request and owns retry identity.
func (owner *Owner) SubmitOwned(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) (Result, error) {
	return owner.submit(ctx, fence, command, true, nil)
}

// SubmitOwnedAuthorized fuses dynamic serving authorization with the exact
// serialized fence/status cut used to admit an owned proposal. The callback
// must not block or retain State.
func (owner *Owner) SubmitOwnedAuthorized(
	ctx context.Context,
	fence ServingFence,
	command []byte,
	authorize ProposalAuthorization,
) (Result, error) {
	if authorize == nil {
		return Result{}, ErrInvalidOwner
	}
	return owner.submit(ctx, fence, command, true, authorize)
}

func (owner *Owner) submit(
	ctx context.Context,
	fence ServingFence,
	command []byte,
	transfer bool,
	authorize ProposalAuthorization,
) (Result, error) {
	if len(command) == 0 || len(command) > replication.MaxCommandBytes {
		return Result{}, ErrInvalidOwner
	}
	if transfer && cap(command) != len(command) {
		return Result{}, ErrInvalidOwner
	}
	if ctx == nil {
		return Result{}, ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return Result{}, cause
	}
	if err := owner.reservePendingProposalForGroup(fence.Group, int64(len(command))); err != nil {
		return Result{}, err
	}
	defer owner.releasePendingProposalForGroup(fence.Group, int64(len(command)))
	// Exact-length allocation keeps the ingress byte charge equal to retained
	// capacity instead of relying on append growth-class rounding.
	owned := command
	if !transfer {
		owned = make([]byte, len(command))
		copy(owned, command)
	}
	delivery := &proposalDelivery{}
	admissionRegion := trace.StartRegion(ctx, "raft.proposal.admission")
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestProposal, group: fence.Group, fence: fence, data: owned,
		bytes:    int64(cap(owned)),
		delivery: delivery, authorize: authorize,
	})
	admissionRegion.End()
	if err != nil {
		result := Result{State: reply.state}
		if errors.Is(err, ErrOutcomeUnknown) {
			if transfer {
				return result, err
			}
			return result, &UnknownOutcomeError{
				Command: append([]byte(nil), owned...), Cause: err,
			}
		}
		return result, err
	}
	waiter := reply.waiter
	commitRegion := trace.StartRegion(ctx, "raft.proposal.commit")
	outcome, waitErr := waiter.Wait(ctx)
	commitRegion.End()
	if waitErr != nil {
		waiter.Cancel()
		return Result{State: reply.state}, &UnknownOutcomeError{
			Command: owned[:len(owned):len(owned)], Cause: waitErr,
		}
	}
	completion := make([]byte, 0, outcome.CompletionBytes)
	var refusalBuf [raftmodel.MaxNormalApplyRefusalBytes]byte
	var returnDocsSlot *returnDocsPoolBuf
	var returnDocsDst []byte
	if n, has := waiter.HasReturnDocs(); has && n <= raftmodel.MaxNormalApplyReturnDocsBytes {
		returnDocsSlot = returnDocsBufPool.Get().(*returnDocsPoolBuf)
		returnDocsDst = returnDocsSlot.data[:0]
	}
	completion, refusal, returnDocs, taken, takeErr := waiter.TakeCompletionIntoWithSidecars(
		completion, refusalBuf[:0], returnDocsDst,
	)
	if takeErr != nil {
		if returnDocsSlot != nil {
			returnDocsBufPool.Put(returnDocsSlot)
		}
		waiter.Cancel()
		return Result{State: reply.state}, &UnknownOutcomeError{
			Command: owned[:len(owned):len(owned)], Cause: takeErr,
		}
	}
	if len(returnDocs) == 0 && returnDocsSlot != nil {
		returnDocsBufPool.Put(returnDocsSlot)
		returnDocsSlot = nil
	}
	result := Result{
		Outcome: taken, Completion: completion,
		Refusal: refusalBuf, RefusalLen: uint8(len(refusal)),
		ReturnDocs: returnDocs, returnDocsPool: returnDocsSlot,
		State: reply.state,
	}
	if outcomeErr := taken.Err(); outcomeErr != nil {
		switch taken.Code {
		case raftserve.OutcomeNotLeader, raftserve.OutcomeProposalAbandoned:
			// These infrastructure outcomes do not distinguish admission from
			// refusal and cannot prove that no peer committed the command.
			return result, &UnknownOutcomeError{
				Command: owned[:len(owned):len(owned)], Cause: outcomeErr,
			}
		}
		return result, outcomeErr
	}
	return result, nil
}

// reservePendingProposal runs before any command-sized allocation. The
// reservation stays charged across registry admission, Wait, completion take,
// cancellation, and exact unknown-outcome handoff.
func (owner *Owner) reservePendingProposal(bytes int64) error {
	return owner.reservePendingProposalForGroup(raftmember.GroupKey{}, bytes)
}

func (owner *Owner) reservePendingProposalForGroup(_ raftmember.GroupKey, bytes int64) error {
	if owner == nil || bytes <= 0 || bytes > owner.limits.MaxPendingProposalBytes {
		return ErrPendingProposalsFull
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.state != ownerRunning {
		return errors.Join(ErrOwnerClosed, owner.failure)
	}
	if owner.pendingProposalItems == owner.limits.MaxPendingProposalItems ||
		bytes > owner.limits.MaxPendingProposalBytes-owner.pendingProposalBytes {
		return ErrPendingProposalsFull
	}
	owner.pendingProposalItems++
	owner.pendingProposalBytes += bytes
	owner.pendingProposalCount.Add(1)
	return nil
}

func (owner *Owner) releasePendingProposal(bytes int64) {
	owner.releasePendingProposalForGroup(raftmember.GroupKey{}, bytes)
}

func (owner *Owner) releasePendingProposalForGroup(_ raftmember.GroupKey, bytes int64) {
	owner.mu.Lock()
	owner.pendingProposalItems--
	owner.pendingProposalBytes -= bytes
	owner.pendingProposalCount.Add(-1)
	owner.mu.Unlock()
}

// inboundPayloadCount counts the carried alternatives; exactly one is valid.
func inboundPayloadCount(inbound rafttransport.Inbound) int {
	count := 0
	if inbound.Message != nil {
		count++
	}
	if inbound.Authority != nil {
		count++
	}
	return count
}

// inboundFixedPayloadBytes is the ingress charge of a fixed-width payload; an
// ordinary message is measured instead.
func inboundFixedPayloadBytes(inbound rafttransport.Inbound) int {
	return raftauthority.CanonicalMessageBytes
}

func inboundPayloadBytes(inbound rafttransport.Inbound) (int, error) {
	if inbound.Message != nil {
		if measured := inbound.PayloadBytes(); measured > 0 && measured <= raftmodel.MaxInboundMessageBytes {
			return measured, nil
		}
		return raftmember.MeasureOrdinaryMessage(inbound.Message)
	}
	return inboundFixedPayloadBytes(inbound), nil
}

// isTransientInboundAdoptError matches only exact drop-safe local backpressure
// and group-lifecycle sentinels during best-effort inbound Raft delivery.
// Wrapped faults (such as ErrGroupFaulted joined with ErrQueueFull) and closed
// host errors remain fatal.
func isTransientInboundAdoptError(err error) bool {
	switch err {
	case multiraft.ErrQueueFull, multiraft.ErrGroupBusy, multiraft.ErrGroupNotFound, ErrExecutionGroup:
		return true
	default:
		return false
	}
}

// InboundDropped returns the cumulative number of authenticated inbound Raft
// packets dropped on transient backpressure or group-lifecycle races via
// TryInboundBestEffort. Raft retransmits lost ordinary packets.
func (owner *Owner) InboundDropped() uint64 {
	if owner == nil {
		return 0
	}
	return owner.inboundDropped.Load()
}

// HandleInbound is the synchronous authenticated rafttransport callback.
// Inbound already owns its protobuf message, so ingress transfers it without a
// clone and waits for Host adoption.
func (owner *Owner) HandleInbound(ctx context.Context, inbound rafttransport.Inbound) error {
	if inbound.Ping != 0 {
		// A node-pair ping carries no group; only node liveness reads it.
		return nil
	}
	if inboundPayloadCount(inbound) != 1 {
		return ErrInvalidOwner
	}
	size, err := inboundPayloadBytes(inbound)
	if err != nil {
		return err
	}
	_, err = owner.enqueue(ctx, ownerRequest{
		kind: requestInbound, group: inbound.Group, inbound: inbound,
		bytes: int64(size),
	})
	return err
}

// TryInbound transfers one authenticated inbound message into the fixed owner
// queue without waiting for Host adoption. It is the transport-style contract:
// acceptance means bounded local ownership, not Raft processing. A later Host
// refusal is a lane invariant failure and stops the Owner.
func (owner *Owner) TryInbound(inbound rafttransport.Inbound) error {
	if inbound.Ping != 0 {
		// A node-pair ping carries no group; only node liveness reads it.
		return nil
	}
	if inboundPayloadCount(inbound) != 1 {
		return ErrInvalidOwner
	}
	size, err := inboundPayloadBytes(inbound)
	if err != nil {
		return err
	}
	request := ownerRequest{
		kind: requestInbound, group: inbound.Group, inbound: inbound,
		bytes: int64(size), async: true,
	}
	return owner.publish(request)
}

// TryInboundBestEffort transfers one authenticated inbound message into the
// fixed owner queue without waiting for Host adoption. Transient backpressure
// and group-lifecycle races (ErrIngressFull, multiraft.ErrQueueFull,
// multiraft.ErrGroupBusy, multiraft.ErrGroupNotFound, ErrExecutionGroup) drop
// the ordinary Raft packet cleanly and increment InboundDropped instead of
// blocking the shared peer stream, tearing it down, or stopping the Owner.
// Genuine closed, cancellation, and protocol errors are still propagated.
func (owner *Owner) TryInboundBestEffort(ctx context.Context, inbound rafttransport.Inbound) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if owner == nil {
		return ErrOwnerClosed
	}
	state := owner.stateAtomic.Load()
	if state == uint32(ownerClosed) {
		owner.mu.Lock()
		failure := owner.failure
		owner.mu.Unlock()
		return errors.Join(ErrOwnerClosed, failure)
	}
	if inbound.Ping != 0 {
		// A node-pair ping carries no group; only node liveness reads it.
		return nil
	}
	if inboundPayloadCount(inbound) != 1 {
		return ErrInvalidOwner
	}
	size, err := inboundPayloadBytes(inbound)
	if err != nil {
		return err
	}
	if state != uint32(ownerRunning) {
		owner.mu.Lock()
		running := owner.state == ownerRunning
		failure := owner.failure
		owner.mu.Unlock()
		if !running {
			return errors.Join(ErrOwnerClosed, failure)
		}
	}
	request := ownerRequest{
		kind: requestInbound, group: inbound.Group, inbound: inbound,
		bytes: int64(size), async: true, dropTransient: true,
	}
	if err := owner.publish(request); err != nil {
		if err == ErrIngressFull {
			if release := inbound.ControlRelease(); release != nil {
				release()
			}
			owner.inboundDropped.Add(1)
			return nil
		}
		return err
	}
	return nil
}

// Campaign requests an election through the serialized lane.
func (owner *Owner) Campaign(ctx context.Context, group raftmember.GroupKey) error {
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestCampaign, group: group,
	})
	return err
}

// WakeGroup immediately un-quiesces one idle group through the serialized lane
// so periodic ticking and Ready progress resume on the very next cycle.
func (owner *Owner) WakeGroup(ctx context.Context, group raftmember.GroupKey) error {
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestWakeGroup, group: group,
	})
	return err
}

// NotifyPeerDisconnect signals the owner without blocking to wake all live
// groups and reset idle quiescence counters after a peer transport disconnect.
func (owner *Owner) NotifyPeerDisconnect() {
	if owner == nil {
		return
	}
	owner.wakeAllPending.Store(true)
	if owner.wakeAllNotify != nil {
		select {
		case owner.wakeAllNotify <- struct{}{}:
		default:
		}
	}
}

// notifyNodeWake records one node-scoped liveness wake and signals the owner
// without blocking. The pending set is level-triggered: a coalesced signal
// never loses a node.
func (owner *Owner) notifyNodeWake(node rafttransport.NodeID, kind nodeWakeKind) {
	if owner == nil {
		return
	}
	owner.nodeWakes.add(node, kind)
	owner.nodeWakePending.Store(true)
	if owner.wakeAllNotify != nil {
		select {
		case owner.wakeAllNotify <- struct{}{}:
		default:
		}
	}
}

// quiescenceEntries reports how many times any group on this owner's Host
// entered quiescence. Without a counting Host it returns a value that differs
// on every call, so liveness keeps re-reporting a standing lapse.
func (owner *Owner) quiescenceEntries() uint64 {
	if counter, ok := owner.host.(quiescenceEntriesHost); ok {
		return counter.QuiescenceEntries()
	}
	return owner.uncountedEntries.Add(1)
}

// applyNodeWakes runs on the owner goroutine and wakes the quiesced groups
// the pending node events select.
//
// Liveness reports a standing lapse again only after the Host's entry count
// moved (peerLiveness.check). A lapse reported again with the count unchanged
// since this owner's last scan for that node, as on a renewed lapse edge, is
// skipped too: after one scan woke every group that peer leads, none of them
// can be quiesced again without a new entry into quiescence.
func (owner *Owner) applyNodeWakes() {
	led, member, resolver := owner.nodeWakes.take()
	entries, counted := uint64(0), false
	if counter, ok := owner.host.(quiescenceEntriesHost); ok {
		entries, counted = counter.QuiescenceEntries(), true
	}
	if counted {
		for node := range led {
			if scanned, ok := owner.scannedLed.Get(node[:]); ok && scanned == entries {
				delete(led, node)
			}
		}
	}
	if len(led) != 0 || len(member) != 0 {
		if host, ok := owner.host.(quiescentWakeHost); ok {
			host.WakeQuiescentGroups(nodeWakeMatch(resolver, led, member))
		} else if all, ok := owner.host.(wakeAllHost); ok {
			all.WakeAll()
		}
		if counted {
			for node := range led {
				owner.scannedLed.Put(node[:], entries)
			}
		}
	}
	owner.nodeWakes.release(led, member)
}

// hasActiveGroups reports whether this lane has at least one non-quiescent
// group that needs periodic tick fanout. It is safe to call concurrently from
// ExecutionOwners.fanoutTicks.
func (owner *Owner) hasActiveGroups() bool {
	if owner == nil {
		return false
	}
	if host, ok := owner.host.(activeTickHost); ok {
		return host.HasActiveGroups()
	}
	return true
}

// Done closes when the lane stops.
func (owner *Owner) Done() <-chan struct{} {
	if owner == nil {
		return nil
	}
	return owner.done
}

// Started closes after Run becomes the sole Host caller.
func (owner *Owner) Started() <-chan struct{} {
	if owner == nil {
		return nil
	}
	return owner.ready
}

// Running reports whether Run owns the Host and has not stopped.
func (owner *Owner) Running() bool {
	if owner == nil {
		return false
	}
	owner.mu.Lock()
	running := owner.state == ownerRunning
	owner.mu.Unlock()
	return running
}
