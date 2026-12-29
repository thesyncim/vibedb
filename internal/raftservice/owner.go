// Package raftservice connects the synchronous Multi-Raft kernel to bounded
// serving and transport queues. One Owner goroutine is the sole caller of its
// Host; request handlers never enter Raft or its Runtime directly.
package raftservice

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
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

	errOwnerReadDeferred     = errors.New("raftservice: read deferred behind Ready")
	errOwnerTransferDeferred = errors.New("raftservice: leader transfer retained before admission")
	errOwnerTransferCanceled = errors.New("raftservice: leader transfer canceled before admission")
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
	// pointReadSlots is supplied only by ExecutionOwners, aligned 1:1 with
	// Members. The slice is detached during construction and thereafter each
	// slot is stable, while its value is published by the serialized Owner.
	pointReadSlots []*pointReadViewSlot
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
	done     chan struct{}
	reply    ownerReply
	delivery proposalDelivery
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
	apply                 *clusterdriver.ReplicatedApply
	schemaSQL             clusterdriver.ReplicatedShardStoreIdentity
	schemaApply           clusterdriver.ReplicatedApplyIdentity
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

// Owner serializes Host access and owns one bounded pending outbound slot.
// Transport backpressure drops that ordinary Raft packet and lets Raft repair
// the loss; accepted frames, durable Ready state, ingress, and results remain
// owned by their existing queues.
type openSlot[K comparable, V any] struct {
	key      K
	val      V
	occupied bool
}

type openHasher[K any] interface {
	hash(K) uint64
}

// openTable is a zero-unsafe open-addressed table with tombstone-free
// backward-shift deletion. Using a zero-size type-parameter hasher lets the
// compiler stencil and inline probes with zero allocations.
type openTable[K comparable, V any, H openHasher[K]] struct {
	slots []openSlot[K, V]
	len   int
}

func (t *openTable[K, V, H]) grow(newCap int) {
	if newCap < 8 {
		newCap = 8
	}
	if newCap&(newCap-1) != 0 {
		n := 8
		for n < newCap {
			n <<= 1
		}
		newCap = n
	}
	var h H
	old := t.slots
	t.slots = make([]openSlot[K, V], newCap)
	mask := uint64(newCap - 1)
	t.len = 0
	for i := range old {
		if !old[i].occupied {
			continue
		}
		idx := h.hash(old[i].key) & mask
		for t.slots[idx].occupied {
			idx = (idx + 1) & mask
		}
		t.slots[idx] = old[i]
		t.len++
	}
}

func (t *openTable[K, V, H]) getPtr(key K) (*V, bool) {
	n := len(t.slots)
	if n == 0 {
		return nil, false
	}
	var h H
	mask := uint64(n - 1)
	idx := h.hash(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			return nil, false
		}
		if s.key == key {
			return &s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (t *openTable[K, V, H]) get(key K) (V, bool) {
	if ptr, ok := t.getPtr(key); ok {
		return *ptr, true
	}
	var zero V
	return zero, false
}

func (t *openTable[K, V, H]) has(key K) bool {
	_, ok := t.getPtr(key)
	return ok
}

func (t *openTable[K, V, H]) put(key K, val V) {
	if len(t.slots) == 0 {
		t.grow(8)
	} else if (t.len+1)*4 >= len(t.slots)*3 {
		t.grow(len(t.slots) * 2)
	}
	var h H
	mask := uint64(len(t.slots) - 1)
	idx := h.hash(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			t.slots[idx] = openSlot[K, V]{key: key, val: val, occupied: true}
			t.len++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
		idx = (idx + 1) & mask
	}
}

func (t *openTable[K, V, H]) take(key K) (V, bool) {
	n := len(t.slots)
	if n == 0 {
		var zero V
		return zero, false
	}
	var h H
	mask := uint64(n - 1)
	hole := h.hash(key) & mask
	for {
		s := &t.slots[hole]
		if !s.occupied {
			var zero V
			return zero, false
		}
		if s.key == key {
			break
		}
		hole = (hole + 1) & mask
	}
	val := t.slots[hole].val
	j := (hole + 1) & mask
	for t.slots[j].occupied {
		home := h.hash(t.slots[j].key) & mask
		if (j-home)&mask >= (j-hole)&mask {
			t.slots[hole] = t.slots[j]
			hole = j
		}
		j = (j + 1) & mask
	}
	t.slots[hole] = openSlot[K, V]{}
	t.len--
	return val, true
}

func (t *openTable[K, V, H]) delete(key K) {
	_, _ = t.take(key)
}

type groupKeyHasher struct{}

func (groupKeyHasher) hash(key raftmember.GroupKey) uint64 { return hashGroupKey(key) }

type ownerMemberTable struct {
	openTable[raftmember.GroupKey, ownerMember, groupKeyHasher]
}

func newOwnerMemberTable(hint int) ownerMemberTable {
	var t ownerMemberTable
	if hint > 0 {
		t.grow(hint * 2)
	}
	return t
}

type Owner struct {
	registry  *raftserve.Registry
	host      ownerHost
	groups    []raftmember.GroupKey
	members   ownerMemberTable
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
	pendingReads          pendingReadTable
	// sharedReadWaiterCount tracks concurrent linearizable reads attached to
	// an in-flight quorum barrier via the intrusive readDelivery.nextShared
	// list stored in pendingReads. Owned by the serialized owner lane.
	sharedReadWaiterCount int // includes abandoned deliveries until their barrier settles
	// parkedReads holds applied-floor follower reads whose floor the local
	// replica has not applied yet. The lists are owned by the serialized owner
	// lane and reuse their capacity, so settling allocates nothing in steady
	// state. parkedReadItems mirrors their total (abandoned entries included
	// until reclaimed) for the shared MaxPendingReadItems bound; it is atomic
	// only so diagnostics may observe it off the lane.
	parkedReads           []parkedReadGroup
	parkedReadItems       atomic.Int64
	pendingTransfers      []pendingTransferEntry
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
		raftmember.GroupKey, *sqldriver.Database, *clusterdriver.ReplicatedApply,
		clusterdriver.ReplicatedShardStoreIdentity, clusterdriver.ReplicatedApplyIdentity,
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

type parkedReadGroup struct {
	group raftmember.GroupKey
	head  *readDelivery
	tail  *readDelivery
}

type pendingTransferEntry struct {
	group   raftmember.GroupKey
	pending *pendingLeaderTransfer
}

func (owner *Owner) findPendingTransfer(group raftmember.GroupKey) int {
	for i := range owner.pendingTransfers {
		if owner.pendingTransfers[i].group == group {
			return i
		}
	}
	return -1
}

func (owner *Owner) getPendingTransfer(group raftmember.GroupKey) *pendingLeaderTransfer {
	if idx := owner.findPendingTransfer(group); idx >= 0 {
		return owner.pendingTransfers[idx].pending
	}
	return nil
}

func (owner *Owner) setPendingTransfer(group raftmember.GroupKey, pending *pendingLeaderTransfer) {
	if idx := owner.findPendingTransfer(group); idx >= 0 {
		owner.pendingTransfers[idx].pending = pending
		return
	}
	owner.pendingTransfers = append(owner.pendingTransfers, pendingTransferEntry{group: group, pending: pending})
}

func (owner *Owner) deletePendingTransfer(group raftmember.GroupKey) {
	idx := owner.findPendingTransfer(group)
	if idx < 0 {
		return
	}
	last := len(owner.pendingTransfers) - 1
	owner.pendingTransfers[idx] = owner.pendingTransfers[last]
	owner.pendingTransfers[last] = pendingTransferEntry{}
	owner.pendingTransfers = owner.pendingTransfers[:last]
}

func (owner *Owner) findParkedReads(group raftmember.GroupKey) int {
	for i := range owner.parkedReads {
		if owner.parkedReads[i].group == group {
			return i
		}
	}
	return -1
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
	if len(options.pointReadSlots) != 0 && len(options.pointReadSlots) != len(options.Members) {
		return nil, ErrInvalidOwner
	}
	groups := make([]raftmember.GroupKey, len(options.Members))
	members := newOwnerMemberTable(len(options.Members))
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
		if members.has(group) {
			return nil, ErrInvalidOwner
		}
		groups[index] = group
		var source ReadSource
		if len(options.ReadSources) != 0 {
			source = options.ReadSources[index]
		}
		var recovery TransactionRecoverySource
		if len(options.TransactionRecoverySources) != 0 {
			recovery = options.TransactionRecoverySources[index]
		}
		var pointSlot *pointReadViewSlot
		if len(options.pointReadSlots) != 0 {
			pointSlot = options.pointReadSlots[index]
		}
		members.put(group, ownerMember{identity: identity, command: options.CommandFences[index],
			read: source, recovery: recovery, generation: &ownerGeneration{}, pointReadSlot: pointSlot})
	}
	return &Owner{
		registry: options.Registry, host: host, groups: groups, members: members,
		outbound: options.Outbound, pulse: options.Pulse, limits: limits,
		authority:      options.MembershipAuthority,
		metrics:        options.ProgressMetrics,
		ingress:        make(chan ownerRequest, limits.MaxIngressItems),
		ready:          make(chan struct{}),
		done:           make(chan struct{}),
		transferNotify: make(chan struct{}, 1),
		wakeAllNotify:  make(chan struct{}, 1),
		pendingReads:   newPendingReadTable(limits.MaxPendingReadItems),
	}, nil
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

// Running reports whether Run owns the Host and has not stopped.
func (owner *Owner) Running() bool {
	if owner == nil {
		return false
	}
	return owner.stateAtomic.Load() == uint32(ownerRunning)
}
