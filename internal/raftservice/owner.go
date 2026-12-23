// Package raftservice connects the synchronous Multi-Raft kernel to bounded
// serving and transport queues. One Owner goroutine is the sole caller of its
// Host; request handlers never enter Raft or its Runtime directly.
package raftservice

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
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

// proposalDelivery closes the cancellation race between a request goroutine
// and the serialized Owner. Exactly one side wins waiter ownership.
type proposalDelivery struct {
	state atomic.Uint32
}

// transferDelivery is the owner/request side of one retained leader
// transfer. Pending may be canceled before final admission; Dispatching is a
// one-way handoff immediately before the synchronous Host call and therefore
// never returns to Pending.
type transferDelivery struct {
	state atomic.Uint32
}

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

func (owner *Owner) acquireReadDelivery() *readDelivery {
	if owner != nil {
		if d := owner.spareRead.Swap(nil); d != nil {
			d.state.Store(readDeliveryPending)
			return d
		}
		if pooled := owner.readDeliveryPool.Get(); pooled != nil {
			delivery := pooled.(*readDelivery)
			delivery.state.Store(readDeliveryPending)
			return delivery
		}
	}
	return &readDelivery{reply: newOwnerReplySlot()}
}

func (owner *Owner) releaseReadDelivery(delivery *readDelivery) {
	if owner == nil || delivery == nil {
		return
	}
	reply := delivery.reply
	if reply != nil {
		reply.reply = ownerReply{}
		select {
		case <-reply.done:
		default:
		}
	}
	*delivery = readDelivery{reply: reply}
	if !owner.spareRead.CompareAndSwap(nil, delivery) {
		owner.readDeliveryPool.Put(delivery)
	}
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

type readRequest struct {
	fence                ServingFence
	minimumApplied       uint64
	delivery             *readDelivery
	authorize            ProposalAuthorization
	authorityEligible    bool
	forceReadIndex       bool
	authorityFallback    bool
	checkClosedTimestamp bool
	// waitApplied parks a follower read whose applied floor is still ahead
	// of the local replica until apply reaches it (see parkFollowerRead).
	waitApplied bool
	readCut     hlc.Timestamp
	// staleReadDemand marks a leader barrier issued because a ReadStale read
	// found the group's closed timestamp behind its cut; see
	// noteStaleReadDemand.
	staleReadDemand bool
}

type readAuthorization struct {
	source          ReadSource
	recovery        TransactionRecoverySource
	requestLedger   RequestLedgerSource
	executionPin    ExecutionPinSource
	routeGate       RouteGateSource
	minimumApplied  uint64
	generation      *ownerGeneration
	authorityToken  raftauthority.AuthorityToken
	authorityFast   bool
	authorityPermit *servingFencePermit
	state           ServingState
}

type readDelivery struct {
	// Assigned under owner.mu before publication; zero means not shareable.
	admission      uint64
	state          atomic.Uint32
	reply          *ownerReplySlot
	context        [16]byte
	contextSet     bool
	serving        ServingState
	source         ReadSource
	recovery       TransactionRecoverySource
	requestLedger  RequestLedgerSource
	executionPin   ExecutionPinSource
	routeGate      RouteGateSource
	minimumApplied uint64
	generation     *ownerGeneration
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

// sharedReadBarrier freezes eligibility before ReadIndex is invoked. Only
// requests published at or before cutoff can share this proof. A matching
// serving generation alone says nothing about when a read was invoked.
type sharedReadBarrier struct {
	context    [16]byte
	generation *ownerGeneration
	cutoff     uint64
	term       uint64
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

const (
	readDeliveryPending uint32 = iota
	readDeliveryAbandoned
	readDeliveryReady
)

// ReadSource exposes the replicated machine's coherent dense-relation point
// cut without table names or SQL interpretation. A non-nil admission receives
// the located value's exact length before the source copies it; a refusal
// returns replicatedstate.ErrPointReadNotAdmitted with nothing copied.
type ReadSource interface {
	PointReadAdmittedInto(
		replication.RelationID, []byte, uint64, int, []byte, replicatedstate.PointReadAdmission,
	) (replicatedstate.PointReadResult, error)
}

// BatchReadSource is the optional packed multi-relation extension. Keeping it
// separate preserves narrow test and recovery sources while shipped replicated
// machines expose one coherent all-relation cut.
// The admission is offered every value's exact length before it is copied
// and sees the result buffer before each point.
type BatchReadSource interface {
	PointReadBatchAdmittedInto(
		[]byte, uint64, int, []byte, replicatedstate.PointReadBatchAdmission,
	) (replicatedstate.PointReadBatchResult, error)
}

// SnapshotCutSource is the narrow target-free source used by live backup.
// The applied floor comes from the leader ReadIndex barrier; implementations
// must return one immutable complete relation cut at or beyond it.
type SnapshotCutSource interface {
	SnapshotArtifactCutAt(uint64) (*replicatedstate.ReadSnapshot, error)
}

// TransactionRecoverySource exposes only the replicated transaction-control
// reader. It is intentionally separate from ordinary relation reads so
// installing a data-read source cannot enable coordinator discovery.
type TransactionRecoverySource interface {
	TransactionRecoveryReadInto(
		replicatedstate.TransactionRecoveryReadRequest,
		[]replicatedstate.TransactionRecoveryRecord,
		[]byte,
	) (replicatedstate.TransactionRecoveryReadResult, error)
}

// RequestLedgerSource exposes one exact full-key hidden-ledger row read. It is
// intentionally a separate narrow interface so transaction recovery or data
// read authority cannot name the private request-ledger table.
type RequestLedgerSource interface {
	RequestLedgerReadInto(
		replicatedstate.RequestLedgerReadRequest,
		[]byte,
	) (replicatedstate.RequestLedgerReadResult, error)
}

// ExecutionPinSource exposes only the exact hidden execution-pin point read.
// It cannot name ordinary data or request-ledger rows.
type ExecutionPinSource interface {
	ExecutionPinRead(executionpin.PinID, uint64) (replicatedstate.ExecutionPinReadResult, error)
}

// Result is one terminal deterministic apply result. Completion is the exact
// canonical completion envelope, not JSON and not a formatted string.
type Result struct {
	Outcome    raftserve.Outcome
	Completion []byte
	// Refusal holds the optional advisory MutationRefusal frame captured when
	// the entry was refused for its data at apply time. RefusalLen == 0 means
	// absent (zero overhead on applied writes).
	Refusal    [raftmodel.MaxNormalApplyRefusalBytes]byte
	RefusalLen uint8
	// ReturnDocs carries the optional encoded raftmodel ReturnDocs frame
	// captured when an applied mutation set ReturnDoc. Empty on non-RETURNING
	// writes (zero allocation). Call ReleaseReturnDocs once consumed.
	ReturnDocs     []byte
	returnDocsPool *returnDocsPoolBuf
	// State is the exact serialized serving cut that admitted the proposal.
	// Settlement can advance its monotonic applied watermark without a second
	// owner-lane probe or pairing the result with a later fence generation.
	State ServingState
}

type returnDocsPoolBuf struct {
	data [raftmodel.MaxNormalApplyReturnDocsBytes]byte
}

var returnDocsBufPool = sync.Pool{
	New: func() any { return new(returnDocsPoolBuf) },
}

// Release returns the pooled ReturnDocs buffer to the pool.
func (b *returnDocsPoolBuf) Release() {
	if b != nil {
		returnDocsBufPool.Put(b)
	}
}

// ReturnDocsLease returns the lease owning ReturnDocs, or nil if none.
func (r *Result) ReturnDocsLease() interface{ Release() } {
	if r == nil || r.returnDocsPool == nil {
		return nil
	}
	return r.returnDocsPool
}

// ReleaseReturnDocs returns the pooled ReturnDocs buffer to the pool, if any.
func (r *Result) ReleaseReturnDocs() {
	if r == nil || r.returnDocsPool == nil {
		return
	}
	returnDocsBufPool.Put(r.returnDocsPool)
	r.returnDocsPool = nil
	r.ReturnDocs = nil
}

// ProposalAuthorization is an allocation-free, non-blocking authority check
// evaluated by the serialized owner against the same serving cut used for
// proposal admission. It lets the native server fuse its dynamic serving gate
// with fence validation instead of issuing a separate preflight Probe.
type ProposalAuthorization func(ServingState) bool

// PointReadRequest selects one dense relation and exact consistency contract.
// Linearizable uses a leader ReadIndex barrier. Follower mode serves only when
// the local publication reaches MinimumApplied; it makes no time-based claim.
type PointReadRequest struct {
	Fence ServingFence
	// Capability identifies the already authenticated serving lane. Only an
	// exact ordinary data-read capability may use the optional read-authority
	// fast path; all other capabilities retain the existing ReadIndex path.
	Capability     serviceauthz.Capability
	Relation       replication.RelationID
	Key            []byte
	MinimumApplied uint64
	MaxValueBytes  int
	Linearizable   bool
	Authorize      ProposalAuthorization
}

// PointReadResult owns Value. Found=true with an empty Value is distinct from
// a miss and is preserved by the native wire.
type PointReadResult struct {
	Applied uint64
	Found   bool
	Value   []byte
	State   ServingState
}

// PointReadBatchRequest selects one leader ReadIndex for a packed positional
// multi-relation request. Packed is the canonical replicatedstate grammar and
// MaxResultBytes bounds its complete bitmap/length/value response.
type PointReadBatchRequest struct {
	Fence ServingFence
	// Capability identifies the already authenticated serving lane. Only an
	// exact ordinary data-read capability may use the optional read-authority
	// fast path.
	Capability     serviceauthz.Capability
	Packed         []byte
	MinimumApplied uint64
	MaxResultBytes int
	Authorize      ProposalAuthorization
}

type PointReadBatchResult struct {
	Applied uint64
	Data    []byte
	State   ServingState
}

// PointReadLease holds the conservative response-memory reservation until the
// serving boundary has finished encoding and writing the result.
type PointReadLease interface {
	Release()
}

type LinearizableSnapshotRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
}

// LinearizableSnapshotCut owns the immutable state-machine cut and the owner
// generation/resource pins. Close is the only release operation.
type LinearizableSnapshotCut struct {
	snapshot   *replicatedstate.ReadSnapshot
	generation *ownerGeneration
	owner      *Owner
	released   atomic.Bool
}

func (cut *LinearizableSnapshotCut) Snapshot() *replicatedstate.ReadSnapshot {
	if cut == nil || cut.released.Load() {
		return nil
	}
	return cut.snapshot
}

func (cut *LinearizableSnapshotCut) Close() error {
	if cut == nil || !cut.released.CompareAndSwap(false, true) {
		return nil
	}
	err := cut.snapshot.Close()
	cut.snapshot = nil
	cut.generation.release()
	cut.owner.releasePendingRead(1)
	return err
}

// TransactionReadRequest wraps the exact replicated-state recovery operation
// with the live RF3 serving fence. Capability must be the one dedicated
// recovery bit; ordinary data or topology authority is never accepted here.
type TransactionReadRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
	Read       replicatedstate.TransactionRecoveryReadRequest
	Authorize  ProposalAuthorization
}

// TransactionReadResult owns Records and every record payload. Applied is the
// exact state-machine cut reached after the quorum ReadIndex barrier.
type TransactionReadResult struct {
	Applied  uint64
	Complete bool
	Records  []replicatedstate.TransactionRecoveryRecord
	State    ServingState
}

// TransactionReadLease holds the conservative response and scratch-memory
// reservation until the native serving boundary finishes encoding the result.
type TransactionReadLease interface {
	Release()
}

// RequestLedgerReadRequest wraps the full-key replicated-state read with the
// exact live RF3 serving fence. Only the dedicated service capability may use
// this path.
type RequestLedgerReadRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
	Read       replicatedstate.RequestLedgerReadRequest
	Authorize  ProposalAuthorization
}

type RequestLedgerReadResult struct {
	Applied           uint64
	Found             bool
	AuthoritativeKind replicatedstate.RequestLedgerReadKind
	Value             []byte
	State             ServingState
}

type RequestLedgerReadLease interface {
	Release()
}

type ExecutionPinReadRequest struct {
	Fence          ServingFence
	Capability     serviceauthz.Capability
	Pin            executionpin.PinID
	MinimumApplied uint64
	Authorize      ProposalAuthorization
}

type ExecutionPinReadResult struct {
	Applied uint64
	Found   bool
	Record  executionpin.Record
	// CommitClock is the group's replicated commit clock at the read cut;
	// executionpin.ValidateSideEffectFence measures lease expiry on it.
	CommitClock hlc.Timestamp
	State       ServingState
}

type ExecutionPinReadLease interface {
	Release()
}

const (
	// Native read responses retain a five-byte frame header and a 309-byte
	// fixed body in addition to the detached store value. Charge each of the
	// two variable-sized allocations for worst-case 8 KiB allocator rounding;
	// this keeps the resident-memory contract conservative across size classes.
	pointReadEncodedFrameFixedBytes int64 = 5 + 309
	pointReadAllocatorSlopBytes     int64 = 2 * ((8 << 10) - 1)
)

// pointReadAdmissionBytes is the phase-one charge of a native point read: the
// fixed response frame plus the fixed scratch the source may decode one
// inline row into before it charges the row's exact length.
const pointReadAdmissionBytes = pointReadEncodedFrameFixedBytes + replicatedstate.PointReadAdmissionScratchBytes

func pointReadResponseCharge(maximum int) (int64, bool) {
	if maximum <= 0 {
		return 0, false
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	fixed := pointReadEncodedFrameFixedBytes + pointReadAllocatorSlopBytes
	payload := int64(maximum)
	if payload > (maxInt64-fixed)/2 {
		return 0, false
	}
	return payload*2 + fixed, true
}

const transactionRecoveryRecordRetainedBytes int64 = 256

const (
	requestLedgerReadEncodedFrameFixedBytes int64 = 5 + 309 + 12
	requestLedgerReadAllocatorSlopBytes     int64 = 3 * ((8 << 10) - 1)
)

// requestLedgerReadResponseCharge covers all three simultaneously live
// payload-sized buffers: state-machine row arena, typed native value, and the
// final encoded response frame. The lease is released only after the serving
// boundary writes the frame.
func requestLedgerReadResponseCharge(maximum int) (int64, bool) {
	if maximum <= 0 {
		return 0, false
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	fixed := requestLedgerReadEncodedFrameFixedBytes + requestLedgerReadAllocatorSlopBytes
	payload := int64(maximum)
	if payload > (maxInt64-fixed)/3 {
		return 0, false
	}
	return payload*3 + fixed, true
}

func transactionReadResponseCharge(
	request replicatedstate.TransactionRecoveryReadRequest,
) (charge int64, records int, scratch int, ok bool) {
	if err := replicatedstate.ValidateTransactionRecoveryReadRequest(request); err != nil {
		return 0, 0, 0, false
	}
	records = 1
	switch request.Kind {
	case replicatedstate.TransactionRecoveryLookupCoordinator,
		replicatedstate.TransactionRecoveryReadManifestPage:
		scratch = replicatedstate.TransactionRecoveryPayloadArenaBytes(request)
	case replicatedstate.TransactionRecoveryLookupTarget:
	case replicatedstate.TransactionRecoveryScanCoordinator:
		records = int(request.MaxRows)
	default:
		return 0, 0, 0, false
	}
	encoded, valid := pointReadResponseCharge(int(request.MaxBytes))
	if !valid || records <= 0 {
		return 0, 0, 0, false
	}
	retained := int64(records)*transactionRecoveryRecordRetainedBytes + int64(scratch)
	const maxInt64 = int64(^uint64(0) >> 1)
	if retained < 0 || encoded > maxInt64-retained {
		return 0, 0, 0, false
	}
	return encoded + retained, records, scratch, true
}

// pointReadValueCharge is the phase-two reservation for one located value of
// valueBytes: the detached store copy and the encoded response frame that
// holds a second copy while the first is still live, each with worst-case
// allocator rounding. An empty value allocates neither and costs nothing.
func pointReadValueCharge(valueBytes int) (int64, bool) {
	if valueBytes < 0 || valueBytes > replication.MaxMutationValueBytes {
		return 0, false
	}
	if valueBytes == 0 {
		return 0, true
	}
	return 2*int64(valueBytes) + pointReadAllocatorSlopBytes, true
}

// pointReadLease owns one read's pending-read item and every byte reserved for
// it. bytes is the reservation taken at admission; value is the exact
// value-sized reservation a ReadPoint source adds once the row is located.
// value is written only by the reading goroutine before the lease is handed
// to the caller, so Release observes it through that hand-off.
type pointReadLease struct {
	owner    *Owner
	bytes    int64
	value    int64
	released atomic.Bool
}

func (lease *pointReadLease) Release() {
	if lease != nil && lease.owner != nil && lease.released.CompareAndSwap(false, true) {
		lease.owner.releasePendingRead(lease.bytes + lease.value)
	}
}

// AdmitRead implements replicatedstate.PointReadAdmission: it reserves the
// exact value charge before the source copies the value. It never blocks.
func (lease *pointReadLease) AdmitRead(valueBytes int) bool {
	charge, ok := pointReadValueCharge(valueBytes)
	if !ok {
		return false
	}
	lease.releaseValue()
	if charge == 0 {
		return true
	}
	if !lease.owner.reservePendingReadBytes(charge) {
		return false
	}
	lease.value = charge
	return true
}

// releaseValue returns a discarded attempt's value reservation while keeping
// the item and admission bytes.
func (lease *pointReadLease) releaseValue() {
	if lease.value != 0 {
		lease.owner.pendingReadBytes.Add(-lease.value)
		lease.value = 0
	}
}

// CommandFence is the exact command/catalog contract served by one Runtime.
// SchemaGeneration authenticates dense relation IDs; the other scalars fence
// topology, protection, ownership, and routing interpretation before Raft
// admission.
type CommandFence struct {
	ReplicaSetVersion      uint64
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	OwnershipEpoch         uint64
	SchemaGeneration       uint64
	// RelationManifestDigest is the portable logical relation manifest for
	// SchemaGeneration. It must come from replicatedstate.Machine or the SQL
	// apply capacity profile and must never be the replica-local storage-bound
	// catalog digest.
	RelationManifestDigest [32]byte
	RoutingVersion         uint64
	RouteGeneration        uint64
}

// Valid reports whether every generation in the serving contract is present.
func (fence CommandFence) Valid() bool {
	return fence.ReplicaSetVersion != 0 && fence.ActivePolicyGeneration != 0 &&
		fence.ProtectionEpoch != 0 && fence.OwnershipEpoch != 0 &&
		fence.SchemaGeneration != 0 && fence.RelationManifestDigest != ([32]byte{}) &&
		fence.RoutingVersion != 0 &&
		fence.RouteGeneration != 0
}

// ServingFence is the exact live local-member and leader incarnation observed
// by a gateway handshake. It is checked on the serialized owner immediately
// before registry admission.
type ServingFence struct {
	Group                raftmember.GroupKey
	AllocationGeneration uint64
	Command              CommandFence
	MemberID             uint64
	StoreID              [16]byte
	NodeIncarnation      uint64
	Term                 uint64
}

// ServingState is one allocation-free owner handshake result.
type ServingState struct {
	Identity raftmember.RuntimeIdentity
	Command  CommandFence
	Status   raftmember.RuntimeStatus
}

// Fence returns the exact proposal fence represented by state.
func (state ServingState) Fence() ServingFence {
	return ServingFence{
		Group:                state.Identity.Group,
		AllocationGeneration: state.Identity.AllocationGeneration,
		Command:              state.Command,
		MemberID:             state.Identity.MemberID, StoreID: state.Identity.StoreID,
		NodeIncarnation: state.Identity.NodeIncarnation, Term: state.Status.Term,
	}
}

// NotLeaderError is a definite pre-admission refusal. Status carries the
// current term and leader hint observed on the serialized owner.
type NotLeaderError struct {
	Status raftmember.RuntimeStatus
}

func (e *NotLeaderError) Error() string { return raftmodel.ErrNotLeader.Error() }
func (e *NotLeaderError) Unwrap() error { return raftmodel.ErrNotLeader }

// UnknownOutcomeError preserves the exact command bytes required for a safe
// retry after local admission. Command is capacity-clamped and owned.
type UnknownOutcomeError struct {
	Command []byte
	Cause   error
}

func (e *UnknownOutcomeError) Error() string {
	return fmt.Sprintf("%v: %v", ErrOutcomeUnknown, e.Cause)
}

func (e *UnknownOutcomeError) Unwrap() []error {
	return []error{ErrOutcomeUnknown, e.Cause}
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
	scannedLed map[rafttransport.NodeID]uint64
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

// wakeRefusingFollower wakes group when this replica refuses a client request
// or read for it as a follower while holding it quiesced. A ping proves only
// that the leader's node is alive, not that the group's lane on it makes
// progress; a woken follower probes its agreed leader and, if that lane never
// answers, campaigns after the normal election bound. The wake fires only on
// a quiesced group, so it happens at most once per quiescence entry.
func (owner *Owner) wakeRefusingFollower(group raftmember.GroupKey, status raftmember.RuntimeStatus) {
	if status.LeaderID == status.MemberID {
		return
	}
	if host, ok := owner.host.(wakeQuiescentHost); ok {
		_, _ = host.WakeIfQuiescent(group)
	}
}

// notLeader refuses a client request or read with NotLeaderError, waking the
// group first when this replica is a follower holding it quiesced.
func (owner *Owner) notLeader(group raftmember.GroupKey, status raftmember.RuntimeStatus) error {
	owner.wakeRefusingFollower(group, status)
	return &NotLeaderError{Status: status}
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

type MembershipAuthority interface {
	CurrentTransitionGrant(raftmember.GroupKey) (membershipgrant.Grant, bool, error)
	PublishCommittedAuthority(raftmember.GroupKey, uint64, *pb.ConfState) error
	PublishDurablePromotion(raftmember.GroupKey, raftmember.DurablePromotionProof) error
	ClearDurablePromotion(raftmember.GroupKey) error
}

// Configuration replay is optional for hosts and authority implementations
// that retain the original membership-publication contract.
type configurationReplayHost interface {
	ConfigurationReplay(raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error)
}

type configurationReplayAuthority interface {
	PublishCommittedAuthorityWithReplay(
		raftmember.GroupKey, uint64, *pb.ConfState, raftmember.CommittedConfigurationReplay,
	) error
}

type ownerMemberState uint8

const (
	memberServing ownerMemberState = iota
	memberProposalQuiesced
	memberRetiring
)

type ownerMember struct {
	identity          raftmember.RuntimeIdentity
	command           CommandFence
	read              ReadSource
	recovery          TransactionRecoverySource
	state             ownerMemberState
	generation        *ownerGeneration
	permit            *servingFencePermit
	pointReadSlot     *pointReadViewSlot
	ownershipProposal *ownershipProposal
	// quiescedTerm is the leadership term in which memberProposalQuiesced was
	// latched. A latch from an older term belongs to a superseded transition.
	quiescedTerm uint64
	// closedTick is the leader's clock tick in flight for a stale-read
	// demand, cleared by resetClosedTimestamp.
	closedTick closedTimestampTick
}

type pendingLeaderTransfer struct {
	request  ownerRequest
	guard    raftmember.LeaderTransferGuard
	prepared bool
	// admitted: RawNode accepted the transfer. The request is answered only
	// once the Runtime settles it (raftmember.LeaderTransferAbortTicks bounds
	// that), so a nil reply means this leader left the guard's term.
	admitted bool
	// received and admittedAt time the transfer for LeaderTransferReport.
	received, admittedAt time.Time
}

// One accepted ownership proposal per command fence and leadership term is
// enough: control callers may retry while its first copy is still awaiting
// apply. Retaining only this bounded control state keeps retries out of Raft's
// log without changing replicated transition validation.
type ownershipProposal struct {
	command CommandFence
	term    uint64
	digest  [32]byte
	// applied is the published apply index observed before proposing. The
	// accepted copy can only apply above it, so a durable refusal of the same
	// bytes above it settles this proposal as refused.
	applied uint64
	data    []byte
	// probed is the highest published apply index whose durable refusal
	// record the data path already checked. A refusal can only appear when
	// the applied index advances, so a latched member re-reads state at most
	// once per applied index rather than once per refused data proposal.
	probed uint64
}

// ReplicaRetirementRequest is the exact final local-source fence for one
// replicated replica move. Operation and Step bind the call to its durable
// controller journal. The Owner validates either its exact local final state
// or an independently observed committed removal bound to the retained grant,
// then closes only the exact installed source identity. No caller receives raw
// Host access.
type ReplicaRetirementRequest struct {
	Operation    [32]byte
	Step         [32]byte
	Fence        ServingFence
	SourceMember uint64
	TargetMember uint64
	Proof        *ReplicaRetirementProof
	// Authorized is set only by the local source service after its exact
	// proof-validated retirement fence has been durably journaled. It is not
	// accepted from the network request.
	Authorized bool
}

type MembershipKind uint8

const (
	MembershipAddLearner MembershipKind = iota + 1
	MembershipPromoteVoter
	MembershipRemoveVoter
	MembershipTransferLeader
)

// MembershipRequest carries no variable-sized data and is retained by value.
type MembershipRequest struct {
	Fence                     ServingFence
	Kind                      MembershipKind
	TransitionID              [16]byte
	MetadataEpoch             uint64
	CatalogGeneration         uint64
	ExpectedReplicaSetVersion uint64
	SourceMember              uint64
	TargetMember              uint64
}

// ValidateMembershipFields rejects every malformed fixed-width control
// envelope independently of metadata authorization or live Raft state. It is
// shared by the gateway admission edge and serialized owner so malformed
// requests cannot consume discovery/network work and cannot bypass the owner
// when submitted through an in-process path.
func ValidateMembershipFields(
	kind MembershipKind,
	transitionID [16]byte,
	metadataEpoch, catalogGeneration, expectedReplicaSetVersion uint64,
	sourceMember, targetMember uint64,
) error {
	if kind < MembershipAddLearner || kind > MembershipTransferLeader ||
		transitionID == ([16]byte{}) || metadataEpoch == 0 || catalogGeneration == 0 ||
		expectedReplicaSetVersion == 0 || sourceMember == 0 || targetMember == 0 ||
		sourceMember == targetMember {
		return ErrMembershipMalformed
	}
	return nil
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
type proposalIngressCollector struct {
	requests []ownerRequest
	group    raftmember.GroupKey
	bytes    int64
}

func newProposalIngressCollector(capacity int) proposalIngressCollector {
	capacity = max(1, min(capacity, proposalIngressBatchEntries))
	return proposalIngressCollector{requests: make([]ownerRequest, 0, capacity)}
}

func (collector *proposalIngressCollector) active() bool {
	return collector != nil && len(collector.requests) != 0
}

func (collector *proposalIngressCollector) start(request ownerRequest) {
	collector.group = request.group
	collector.requests = append(collector.requests, request)
	collector.bytes = int64(len(request.data))
}

func proposalIngressCandidate(request ownerRequest) bool {
	return request.kind == requestProposal && len(request.data) > 0 &&
		len(request.data) < int(raftmodel.MaxProposalBatchBytes)
}

func readIngressCandidate(request ownerRequest) bool {
	switch request.kind {
	case requestReadLinear, requestReadFollower, requestReadTransaction,
		requestReadRequestLedger, requestReadExecutionPin, requestReadRouteGate:
		return true
	default:
		return false
	}
}

func leaderTransferRequest(request ownerRequest) bool {
	if request.kind == requestMembership {
		return request.membership.Kind == MembershipTransferLeader
	}
	return request.kind == requestSplitSourceLeadership ||
		request.kind == requestSchemaLeadershipTransfer
}

func (collector *proposalIngressCollector) accepts(request ownerRequest) bool {
	return collector.active() && proposalIngressCandidate(request) &&
		request.group == collector.group &&
		len(collector.requests) < cap(collector.requests) &&
		int64(len(request.data)) <= raftmodel.MaxProposalBatchBytes-collector.bytes
}

func (collector *proposalIngressCollector) append(request ownerRequest) {
	collector.requests = append(collector.requests, request)
	collector.bytes += int64(len(request.data))
}

func (collector *proposalIngressCollector) full() bool {
	return collector.active() && (len(collector.requests) == cap(collector.requests) ||
		collector.bytes == raftmodel.MaxProposalBatchBytes)
}

// drain inspects at most one proposal batch's worth of ingress, including the
// request that started the collector. Already queued peer messages and reads
// retain their independent treatment and count against that budget. The first
// other request is returned as a boundary; the caller keeps control requests
// behind the Ready drain but may admit another ordinary proposal immediately.
// Requests beyond the fixed scan remain in the channel for a later owner turn.
func (collector *proposalIngressCollector) drain(
	queue <-chan ownerRequest,
	handleIndependent func(ownerRequest) error,
) (ownerRequest, bool, error) {
	for inspected := 1; inspected < proposalIngressBatchEntries && !collector.full(); inspected++ {
		select {
		case next, open := <-queue:
			if !open {
				return ownerRequest{}, false, nil
			}
			switch {
			case collector.accepts(next):
				collector.append(next)
			case next.kind == requestInbound || next.kind == requestReadAuthorityValidate || readIngressCandidate(next):
				if err := handleIndependent(next); err != nil {
					if errors.Is(err, errOwnerReadDeferred) {
						// The callback deliberately retained this exact read and
						// its ingress charge. Return it as the ordering barrier so
						// the owner can retry it after flushing the collected prefix.
						return next, true, err
					}
					return ownerRequest{}, false, err
				}
			default:
				return next, true, nil
			}
		default:
			return ownerRequest{}, false, nil
		}
	}
	return ownerRequest{}, false, nil
}

func (collector *proposalIngressCollector) reset() {
	clear(collector.requests)
	collector.requests = collector.requests[:0]
	collector.group = raftmember.GroupKey{}
	collector.bytes = 0
}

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
	var lastWaveGroup raftmember.GroupKey
	var lastWaveState *proposalWaveGroupState
	var waveStates map[raftmember.GroupKey]*proposalWaveGroupState
	waveStateFor := func(group raftmember.GroupKey) *proposalWaveGroupState {
		if lastWaveState != nil && lastWaveGroup == group {
			return lastWaveState
		}
		if waveStates == nil {
			waveStates = make(map[raftmember.GroupKey]*proposalWaveGroupState, 4)
		}
		state := waveStates[group]
		if state == nil {
			state = &proposalWaveGroupState{}
			waveStates[group] = state
		}
		lastWaveGroup = group
		lastWaveState = state
		return state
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

func (owner *Owner) handleInstallExecutionGroup(
	change func(func(func()) error) error,
	install ExecutionGroup,
	pointReadSlot *pointReadViewSlot,
) error {
	return change(func(publish func()) error {
		return owner.installExecutionGroupNow(install, pointReadSlot, publish)
	})
}

func (owner *Owner) handleRemoveExecutionGroup(
	change func(func(func()) error) error,
	group raftmember.GroupKey,
	identity raftmember.RuntimeIdentity,
) error {
	return change(func(withdraw func()) error {
		return owner.removeExecutionGroupNow(group, identity, withdraw)
	})
}

func (owner *Owner) quiesceSchemaGeneration(request ownerRequest) error {
	member, found := owner.members[request.group]
	committedAuthority := request.fence == (ServingFence{})
	if !found || (!committedAuthority && !servingFenceMatchesIdentity(request.fence, member)) ||
		member.generation == nil {
		return ErrServingFence
	}
	transition, openErr := replicatedstate.OpenSchemaTransition(request.data)
	from := transition.From
	committedIdentity := member.identity.Group == request.group &&
		[16]byte(from.ClusterID) == request.group.ClusterID &&
		[16]byte(from.ClusterIncarnation) == request.group.ClusterIncarnation &&
		from.TopologyRecoveryEpoch == request.group.TopologyRecoveryEpoch &&
		[16]byte(from.ShardIncarnation) == request.group.ShardIncarnation &&
		[16]byte(from.GroupID) == request.group.GroupID &&
		from.AllocationGeneration == member.identity.AllocationGeneration &&
		from.ActivePolicyGeneration == member.command.ActivePolicyGeneration &&
		from.ProtectionEpoch == member.command.ProtectionEpoch &&
		from.OwnershipEpoch == member.command.OwnershipEpoch &&
		from.SchemaGeneration == member.command.SchemaGeneration &&
		from.RoutingVersion == member.command.RoutingVersion &&
		from.RouteGeneration == member.command.RouteGeneration &&
		transition.FromManifest == member.command.RelationManifestDigest
	applied, committed, err := owner.host.ObserveSchemaTransition(request.group, request.data)
	if openErr != nil || err != nil || !committed || applied == 0 ||
		(committedAuthority && !committedIdentity) ||
		transition.From.SchemaGeneration != member.command.SchemaGeneration ||
		transition.ToSchemaGeneration != member.command.SchemaGeneration+1 {
		return errors.Join(openErr, err, ErrServingFence)
	}
	// Revoke before crossing (or retrying) the generation's quiescing edge. A
	// failed quiesce may resume the in-memory generation, but it must not revive
	// a permit which was observed before this transition began.
	owner.revokeServingFencePermit(request.group)
	if !member.generation.isQuiescing() {
		if !member.generation.quiesce() {
			return ErrServingFence
		}
	} else if member.generation.pinCount() != 0 {
		return ErrServingFence
	}
	if err := owner.host.QuiesceSQLGeneration(request.group); err != nil {
		// A committed transition is already a permanent source fence. Keep
		// admissions latched while queued ticks/read barriers drain, then let
		// the exact retry finish the in-process generation swap.
		if !committedAuthority {
			member.generation.resume()
		}
		return err
	}
	owner.storeOwnerMember(request.group, member)
	return nil
}

func (owner *Owner) fenceCommittedSchemaGeneration(request ownerRequest) error {
	member, found := owner.members[request.group]
	if !found || member.generation == nil {
		return ErrServingFence
	}
	transition, openErr := replicatedstate.OpenSchemaTransition(request.data)
	// Process recovery can install the authenticated target before the gateway
	// replays its Commit control phase. Settle that exact replay as success: the
	// new generation needs no source fence, and requiring To == Current+1 would
	// otherwise leave the durable coordinator retrying a completed transition.
	if openErr == nil && member.identity.Group == request.group &&
		[16]byte(transition.From.ClusterID) == request.group.ClusterID &&
		[16]byte(transition.From.ClusterIncarnation) == request.group.ClusterIncarnation &&
		transition.From.TopologyRecoveryEpoch == request.group.TopologyRecoveryEpoch &&
		[16]byte(transition.From.ShardIncarnation) == request.group.ShardIncarnation &&
		[16]byte(transition.From.GroupID) == request.group.GroupID &&
		transition.From.AllocationGeneration == member.identity.AllocationGeneration &&
		transition.ExpectedReplicaSetVersion == member.command.ReplicaSetVersion &&
		transition.From.ActivePolicyGeneration == member.command.ActivePolicyGeneration &&
		transition.From.ProtectionEpoch == member.command.ProtectionEpoch &&
		transition.From.OwnershipEpoch == member.command.OwnershipEpoch &&
		transition.From.RoutingVersion == member.command.RoutingVersion &&
		transition.From.RouteGeneration == member.command.RouteGeneration &&
		transition.ToSchemaGeneration == member.command.SchemaGeneration &&
		transition.ToManifest == member.command.RelationManifestDigest {
		return nil
	}
	applied, committed, err := owner.host.ObserveSchemaTransition(request.group, request.data)
	if openErr != nil || err != nil || !committed || applied == 0 ||
		transition.ToSchemaGeneration != member.command.SchemaGeneration+1 {
		return errors.Join(openErr, err, ErrServingFence)
	}
	// The committed schema fence changes serving eligibility even if the Host
	// rejects the corresponding direct control; the old permit stays revoked.
	owner.revokeServingFencePermit(request.group)
	member.generation.fence()
	owner.resetClosedTimestamp(request.group, &member)
	owner.storeOwnerMember(request.group, member)
	if err = owner.host.FenceCommittedSchemaGeneration(request.group); err != nil {
		return err
	}
	return nil
}

func (owner *Owner) installSchemaGeneration(request ownerRequest) error {
	member, found := owner.members[request.group]
	if !found || request.database == nil || request.apply == nil ||
		!member.generation.isQuiescing() || member.generation.pinCount() != 0 {
		return ErrServingFence
	}
	binding := request.schemaSQL.Binding
	manifest, manifestErr := request.apply.RangeSplitRelationManifestDigest()
	if binding.ClusterID != request.group.ClusterID ||
		binding.ClusterIncarnation != request.group.ClusterIncarnation ||
		binding.TopologyRecoveryEpoch != request.group.TopologyRecoveryEpoch ||
		binding.ShardIncarnation != request.group.ShardIncarnation ||
		binding.GroupID != request.group.GroupID ||
		binding.AllocationGeneration != member.identity.AllocationGeneration ||
		binding.MemberID != member.identity.MemberID || binding.StoreID != member.identity.StoreID ||
		binding.Authority.SchemaGeneration != member.command.SchemaGeneration+1 ||
		manifestErr != nil || manifest == ([32]byte{}) {
		return errors.Join(manifestErr, ErrServingFence)
	}
	// Generation replacement is a one-way serving boundary. Revoke before the
	// Host closes the old SQL handles so a concurrent cut cannot pass the old
	// permit while installation is in progress or fails.
	owner.revokeServingFencePermit(request.group)
	owner.resetClosedTimestamp(request.group, &member)
	owner.storeOwnerMember(request.group, member)
	if err := owner.host.InstallSQLGeneration(
		request.group, request.database, request.apply, request.schemaSQL, request.schemaApply,
	); err != nil {
		return err
	}
	member.read = request.apply
	member.recovery = request.apply
	member.identity.RelationManifestDigest = manifest
	member.command.SchemaGeneration = binding.Authority.SchemaGeneration
	member.command.RelationManifestDigest = manifest
	member.generation = &ownerGeneration{}
	owner.storeOwnerMember(request.group, member)
	return nil
}

func validExecutionGroup(group ExecutionGroup) bool {
	identity := group.Identity
	return group.Runtime != nil && identity == group.Runtime.Identity() &&
		identity.Group != (raftmember.GroupKey{}) && identity.AllocationGeneration != 0 &&
		identity.MemberID != 0 && identity.StoreID != ([16]byte{}) &&
		identity.NodeIncarnation != 0 && identity.RelationManifestDigest != ([32]byte{}) &&
		group.Command.Valid() &&
		group.Command.RelationManifestDigest == identity.RelationManifestDigest
}

// installExecutionGroup is a definite-outcome cold control operation. Once
// enqueued it waits for the serialized owner even if a caller would otherwise
// abandon its context; returning outcome-unknown here could leak an adopted
// Runtime whose ownership the caller still believes it retains.
func (owner *Owner) installExecutionGroup(group ExecutionGroup, pointReadSlot *pointReadViewSlot, change func(func(func()) error) error) error {
	if owner == nil || change == nil || !validExecutionGroup(group) {
		return ErrInvalidOwner
	}
	if pointReadSlot == nil {
		return ErrInvalidOwner
	}
	reply := owner.acquireReplySlot()
	if err := owner.publish(ownerRequest{
		kind: requestInstallExecutionGroup, group: group.Identity.Group,
		install: group, pointReadSlot: pointReadSlot, registryChange: change, reply: reply,
	}); err != nil {
		owner.releaseReplySlot(reply)
		return err
	}
	result := reply.recv()
	owner.releaseReplySlot(reply)
	return result.err
}

func (owner *Owner) installExecutionGroupNow(group ExecutionGroup, pointReadSlot *pointReadViewSlot, publish func()) error {
	if !validExecutionGroup(group) || pointReadSlot == nil || publish == nil || len(owner.groups) >= multiraft.AbsoluteMaxGroups {
		return ErrInvalidOwner
	}
	key := group.Identity.Group
	if _, exists := owner.members[key]; exists {
		return multiraft.ErrGroupExists
	}
	if err := owner.host.Add(group.Runtime); err != nil {
		return err
	}
	// All following operations are in-memory no-fail publications. Publish the
	// owner metadata before transport enrollment so an authenticated frame can
	// never resolve a group without a serving owner.
	owner.storeOwnerMember(key, ownerMember{identity: group.Identity, command: group.Command,
		read: group.Read, recovery: group.Recovery, generation: &ownerGeneration{}, pointReadSlot: pointReadSlot})
	owner.groups = append(owner.groups, key)
	publish()
	return nil
}

func (owner *Owner) removeExecutionGroup(identity raftmember.RuntimeIdentity, change func(func(func()) error) error) error {
	group := identity.Group
	if owner == nil || group == (raftmember.GroupKey{}) || change == nil {
		return ErrInvalidOwner
	}
	reply := owner.acquireReplySlot()
	if err := owner.publish(ownerRequest{
		kind: requestRemoveExecutionGroup, group: group,
		install: ExecutionGroup{Identity: identity}, registryChange: change, reply: reply,
	}); err != nil {
		owner.releaseReplySlot(reply)
		return err
	}
	result := reply.recv()
	owner.releaseReplySlot(reply)
	return result.err
}

func (owner *Owner) removeExecutionGroupNow(
	group raftmember.GroupKey, expected raftmember.RuntimeIdentity, withdraw func(),
) error {
	if withdraw == nil {
		return ErrInvalidOwner
	}
	member, exists := owner.members[group]
	if !exists {
		return multiraft.ErrGroupNotFound
	}
	if member.identity != expected {
		return ErrServingFence
	}
	if pending := owner.pendingTransfers[group]; pending != nil {
		return multiraft.ErrGroupBusy
	}
	owner.revokeServingFencePermit(group)
	if err := owner.host.Remove(group); err != nil {
		return err
	}
	// Host has closed the Runtime and released its applied-source ownership.
	// Withdraw transport admission before deleting serving metadata.
	withdraw()
	owner.resetClosedTimestamp(group, &member)
	delete(owner.members, group)
	for index, key := range owner.groups {
		if key == group {
			copy(owner.groups[index:], owner.groups[index+1:])
			owner.groups[len(owner.groups)-1] = raftmember.GroupKey{}
			owner.groups = owner.groups[:len(owner.groups)-1]
			break
		}
	}
	return nil
}

func (owner *Owner) syncCommandFenceFromState(
	group raftmember.GroupKey,
	observation ReplicaObservation,
) error {
	member, found := owner.members[group]
	if !found {
		return multiraft.ErrGroupNotFound
	}
	binding := observation.State.Binding
	if binding.ClusterID != group.ClusterID || binding.ClusterIncarnation != group.ClusterIncarnation ||
		binding.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch ||
		binding.ShardIncarnation != group.ShardIncarnation || binding.GroupID != group.GroupID ||
		binding.AllocationGeneration != member.identity.AllocationGeneration ||
		observation.Publication.ReplicaSetVersion == 0 ||
		observation.State.ReplicaSetVersion != observation.Publication.ReplicaSetVersion ||
		binding.ActivePolicyGeneration == 0 || binding.ProtectionEpoch == 0 ||
		binding.OwnershipEpoch == 0 || binding.SchemaGeneration == 0 ||
		binding.RoutingVersion == 0 || binding.RouteGeneration == 0 {
		return ErrServingFence
	}
	nextCommand := member.command
	nextCommand.ReplicaSetVersion = observation.Publication.ReplicaSetVersion
	nextCommand.ActivePolicyGeneration = binding.ActivePolicyGeneration
	nextCommand.ProtectionEpoch = binding.ProtectionEpoch
	nextCommand.OwnershipEpoch = binding.OwnershipEpoch
	nextCommand.SchemaGeneration = binding.SchemaGeneration
	nextCommand.RoutingVersion = binding.RoutingVersion
	nextCommand.RouteGeneration = binding.RouteGeneration
	logicalMoved := nextCommand.OwnershipEpoch != member.command.OwnershipEpoch ||
		nextCommand.RoutingVersion != member.command.RoutingVersion ||
		nextCommand.RouteGeneration != member.command.RouteGeneration
	if nextCommand != member.command {
		owner.revokeServingFencePermit(group)
	}
	if member.state == memberProposalQuiesced && logicalMoved {
		member.state = memberServing
	}
	member.command = nextCommand
	owner.storeOwnerMember(group, member)
	return nil
}

func (owner *Owner) syncCommandFenceFromSnapshot(
	group raftmember.GroupKey,
	publication raftmodel.Publication,
	fence replicatedstate.SnapshotFence,
) error {
	member, found := owner.members[group]
	if !found {
		return multiraft.ErrGroupNotFound
	}
	binding := fence.Binding
	if binding.ClusterID != group.ClusterID || binding.ClusterIncarnation != group.ClusterIncarnation ||
		binding.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch ||
		binding.ShardIncarnation != group.ShardIncarnation || binding.GroupID != group.GroupID ||
		binding.AllocationGeneration != member.identity.AllocationGeneration ||
		publication.ReplicaSetVersion == 0 ||
		fence.ReplicaSetVersion != publication.ReplicaSetVersion ||
		fence.RelationManifestDigest == ([32]byte{}) ||
		fence.RelationManifestDigest != member.identity.RelationManifestDigest ||
		fence.RelationManifestDigest != member.command.RelationManifestDigest ||
		binding.ActivePolicyGeneration == 0 || binding.ProtectionEpoch == 0 ||
		binding.OwnershipEpoch == 0 || binding.SchemaGeneration == 0 ||
		binding.RoutingVersion == 0 || binding.RouteGeneration == 0 {
		return ErrServingFence
	}
	nextCommand := member.command
	nextCommand.ReplicaSetVersion = publication.ReplicaSetVersion
	nextCommand.ActivePolicyGeneration = binding.ActivePolicyGeneration
	nextCommand.ProtectionEpoch = binding.ProtectionEpoch
	nextCommand.OwnershipEpoch = binding.OwnershipEpoch
	nextCommand.SchemaGeneration = binding.SchemaGeneration
	nextCommand.RoutingVersion = binding.RoutingVersion
	nextCommand.RouteGeneration = binding.RouteGeneration
	logicalMoved := nextCommand.OwnershipEpoch != member.command.OwnershipEpoch ||
		nextCommand.RoutingVersion != member.command.RoutingVersion ||
		nextCommand.RouteGeneration != member.command.RouteGeneration
	if nextCommand != member.command {
		owner.revokeServingFencePermit(group)
	}
	if member.state == memberProposalQuiesced && logicalMoved {
		member.state = memberServing
	}
	member.command = nextCommand
	owner.storeOwnerMember(group, member)
	return nil
}

// sharedReadBarrierFor returns the group's pending barrier context when a new
// read may join it: pre-issue admission, same generation/term, and still pending. A
// completed or superseded barrier is dropped lazily so a later read issues a
// fresh round instead of joining a dead one.
func (owner *Owner) sharedReadBarrierFor(group raftmember.GroupKey, generation *ownerGeneration, admission, term uint64) ([16]byte, bool) {
	shared, ok := owner.inflightBarrier[group]
	if !ok || shared.generation != generation || shared.term != term || admission == 0 || admission > shared.cutoff {
		return [16]byte{}, false
	}
	if _, pending := owner.pendingReads[shared.context]; !pending {
		delete(owner.inflightBarrier, group)
		return [16]byte{}, false
	}
	if owner.sharedBarrierWaiters == nil {
		owner.sharedBarrierWaiters = make(map[[16]byte][]*readDelivery)
	}
	return shared.context, true
}

func (owner *Owner) setSharedReadBarrier(group raftmember.GroupKey, context [16]byte, generation *ownerGeneration, cutoff, term uint64) {
	if owner.inflightBarrier == nil {
		owner.inflightBarrier = make(map[raftmember.GroupKey]sharedReadBarrier)
	}
	owner.inflightBarrier[group] = sharedReadBarrier{context: context, generation: generation, cutoff: cutoff, term: term}
}

func (owner *Owner) nextReadContext(incarnation uint64) ([16]byte, error) {
	if owner.readSequence == ^uint64(0) || len(owner.pendingReads) >= owner.limits.MaxPendingReadItems {
		return [16]byte{}, ErrIngressFull
	}
	owner.readSequence++
	var context [16]byte
	putReadContext(&context, incarnation, owner.readSequence)
	return context, nil
}

// putReadContext encodes one ReadIndex context. Every owner barrier draws its
// sequence from the one readSequence, so contexts never collide within a node
// incarnation.
func putReadContext(context *[16]byte, incarnation, sequence uint64) {
	binary.LittleEndian.PutUint64(context[:8], incarnation)
	binary.LittleEndian.PutUint64(context[8:], sequence)
}

const (
	maxSharedBarrierSlicePoolSize = 64
	maxSharedBarrierSlicePoolCap  = 128
	sharedBarrierSliceInitCap     = 8
)

func (owner *Owner) acquireSharedBarrierSlice() []*readDelivery {
	n := len(owner.sharedBarrierSlicePool)
	if n > 0 {
		s := owner.sharedBarrierSlicePool[n-1]
		owner.sharedBarrierSlicePool[n-1] = nil
		owner.sharedBarrierSlicePool = owner.sharedBarrierSlicePool[:n-1]
		return s[:0]
	}
	return make([]*readDelivery, 0, sharedBarrierSliceInitCap)
}

func (owner *Owner) releaseSharedBarrierSlice(s []*readDelivery) {
	if s == nil {
		return
	}
	clear(s)
	if cap(s) <= maxSharedBarrierSlicePoolCap && len(owner.sharedBarrierSlicePool) < maxSharedBarrierSlicePoolSize {
		owner.sharedBarrierSlicePool = append(owner.sharedBarrierSlicePool, s[:0])
	}
}

func (owner *Owner) finishReadOutcomes(outcomes []raftmodel.ReadOutcome) {
	for index := range outcomes {
		outcome := outcomes[index]
		if len(outcome.Barrier.Context) != 16 {
			continue
		}
		var key [16]byte
		copy(key[:], outcome.Barrier.Context)
		delivery, found := owner.pendingReads[key]
		if !found {
			continue
		}
		delete(owner.pendingReads, key)
		group := delivery.serving.Identity.Group
		owner.settleReadBarrierDelivery(delivery, outcome)
		if waiters := owner.sharedBarrierWaiters[key]; len(waiters) != 0 {
			for _, waiter := range waiters {
				owner.settleReadBarrierDelivery(waiter, outcome)
			}
			owner.sharedReadWaiterCount -= len(waiters)
			delete(owner.sharedBarrierWaiters, key)
			owner.releaseSharedBarrierSlice(waiters)
		}
		if shared, ok := owner.inflightBarrier[group]; ok && shared.context == key {
			delete(owner.inflightBarrier, group)
		}
	}
}

// settleReadBarrierDelivery settles one waiter of a completed quorum barrier:
// the primary first, then every read that joined it. Each waiter keeps its
// own applied floor, source, and generation pin, so sharing the barrier
// changes how many ReadIndex rounds run, never what any waiter observes.
func (owner *Owner) settleReadBarrierDelivery(delivery *readDelivery, outcome raftmodel.ReadOutcome) {
	if delivery.state.Load() != readDeliveryPending {
		return
	}
	reply := ownerReply{err: outcome.Err}
	if outcome.Err == nil {
		if !delivery.generation.acquire() {
			reply.err = ErrServingFence
			if !owner.settleReadDelivery(delivery, reply) && reply.read.generation != nil {
				reply.read.generation.release()
			}
			return
		}
		reply.read.minimumApplied = max(delivery.minimumApplied, outcome.Barrier.Index)
		// Source was authenticated at admission and remains bound to the
		// immutable owner member for this allocation.
		reply.read.source = delivery.source
		reply.read.recovery = delivery.recovery
		reply.read.requestLedger = delivery.requestLedger
		reply.read.generation = delivery.generation
		reply.read.executionPin = delivery.executionPin
		reply.read.routeGate = delivery.routeGate
		reply.read.state = delivery.serving
	}
	if !owner.settleReadDelivery(delivery, reply) && reply.read.generation != nil {
		reply.read.generation.release()
	}
}

func (owner *Owner) settleReadDelivery(delivery *readDelivery, reply ownerReply) bool {
	if delivery != nil && delivery.state.CompareAndSwap(readDeliveryPending, readDeliveryReady) {
		delivery.reply.send(reply)
		return true
	}
	return false
}

func handoffProposalWaiter(
	delivery *proposalDelivery,
	waiter raftserve.Waiter,
) (raftserve.Waiter, error) {
	if delivery == nil || delivery.state.CompareAndSwap(
		proposalDeliveryPending, proposalDeliveryReady,
	) {
		return waiter, nil
	}
	waiter.Cancel()
	return raftserve.Waiter{}, ErrOutcomeUnknown
}

func servingFenceMatchesMemberIdentity(
	fence ServingFence,
	member ownerMember,
) bool {
	identity := member.identity
	return fence.Group == identity.Group &&
		fence.AllocationGeneration == identity.AllocationGeneration &&
		fence.Command == member.command &&
		fence.MemberID == identity.MemberID && fence.StoreID == identity.StoreID &&
		fence.NodeIncarnation == identity.NodeIncarnation && fence.Term != 0
}

func servingFenceMatchesIdentity(
	fence ServingFence,
	member ownerMember,
) bool {
	return member.state != memberRetiring && servingFenceMatchesMemberIdentity(fence, member)
}

func (owner *Owner) applyOwnershipTransition(fence ServingFence, command []byte, drainExpired bool) error {
	member, found := owner.members[fence.Group]
	if !found || !servingFenceMatchesIdentity(fence, member) {
		return ErrServingFence
	}
	transition, err := replicatedstate.OpenOwnershipTransition(command)
	if err != nil || !ownershipTransitionMatchesFence(transition, fence) {
		return errors.Join(err, ErrServingFence)
	}
	publication, err := owner.host.Publication(fence.Group)
	if err != nil || publication.ReplicaSetVersion != transition.ExpectedReplicaSetVersion {
		return errors.Join(err, ErrServingFence)
	}
	status, err := owner.host.Status(fence.Group)
	if err != nil {
		return err
	}
	if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.Term != fence.Term {
		return &NotLeaderError{Status: status}
	}
	digest := sha256.Sum256(command)
	member.state = memberProposalQuiesced
	member.quiescedTerm = status.Term
	owner.storeOwnerMember(fence.Group, member)
	if pending := member.ownershipProposal; pending != nil &&
		pending.term == status.Term && pending.command == fence.Command {
		if pending.digest != digest {
			member.state = memberServing
			owner.storeOwnerMember(fence.Group, member)
			return ErrServingFence
		}
		if !owner.ownershipProposalRefused(fence.Group, pending) {
			return nil
		}
		// The accepted copy applied as a recorded refusal. Forget it so this
		// retry is admitted against the current state and proposed afresh.
		member.ownershipProposal = nil
		owner.storeOwnerMember(fence.Group, member)
	}
	// New user data is already refused. Wait briefly so admitted data can finish,
	// then propose even if a topology command is still registered. Leaving the
	// refusal latched until that count hits zero wedges catalog publication.
	if !drainExpired && owner.registry != nil && owner.registry.GroupHasPendingProposals(fence.Group) {
		return errProposalQuiesce
	}
	if err := owner.host.ProposeControl(fence.Group, command); err != nil {
		member.state = memberServing
		owner.storeOwnerMember(fence.Group, member)
		return err
	}
	member.ownershipProposal = &ownershipProposal{
		command: fence.Command, term: status.Term, digest: digest,
		applied: publication.Applied, data: command,
	}
	owner.storeOwnerMember(fence.Group, member)
	return nil
}

// ownershipProposalRefused reports whether the group durably refused the
// exact pending proposal at apply. A refusal is a no-op on every replica, so
// settling it here only lets the retry re-propose; it can never hide an
// applied transition.
func (owner *Owner) ownershipProposalRefused(group raftmember.GroupKey, pending *ownershipProposal) bool {
	state, err := owner.host.SnapshotState(group)
	return err == nil && state.TransitionRefusal.RefusedAfter(pending.data, pending.applied)
}

// releaseOwnershipQuiesce drops a user-data latch that no admitted proposal
// backs: its transition was cancelled while still waiting for admitted data
// to drain. A latch backing an accepted proposal stays until that proposal
// settles.
func (owner *Owner) releaseOwnershipQuiesce(fence ServingFence) {
	member, found := owner.members[fence.Group]
	if !found || member.state != memberProposalQuiesced || !servingFenceMatchesIdentity(fence, member) {
		return
	}
	if pending := member.ownershipProposal; pending != nil && pending.term == member.quiescedTerm &&
		!owner.ownershipProposalRefused(fence.Group, pending) {
		return
	}
	member.state = memberServing
	member.ownershipProposal = nil
	owner.storeOwnerMember(fence.Group, member)
}

// submitOwnershipQuiesceRelease sends the release through the serialized
// lane after any earlier request from the same caller. It outlives the
// caller's context because the latch it clears outlives that context.
func (owner *Owner) submitOwnershipQuiesceRelease(ctx context.Context, fence ServingFence) {
	_, _ = owner.enqueue(context.WithoutCancel(ctx), ownerRequest{
		kind: requestOwnershipTransition, group: fence.Group, fence: fence,
		ownershipRelease: true,
	})
}

// ownershipQuiesceSuperseded reports whether a user-data latch outlived the
// transition that set it: leadership moved to another term, or its accepted
// proposal was durably refused and nothing re-proposed it.
func (owner *Owner) ownershipQuiesceSuperseded(group raftmember.GroupKey, member *ownerMember) bool {
	status, err := owner.host.Status(group)
	if err != nil {
		return false
	}
	if status.Term != member.quiescedTerm {
		return true
	}
	pending := member.ownershipProposal
	if pending == nil || pending.term != status.Term {
		return false
	}
	applied := max(status.Applied, pending.applied)
	if applied <= pending.probed {
		return false
	}
	pending.probed = applied
	if owner.ownershipProposalRefused(group, pending) {
		member.ownershipProposal = nil
		return true
	}
	return false
}

func ownershipTransitionMatchesFence(
	transition replicatedstate.OwnershipTransitionView,
	fence ServingFence,
) bool {
	return transition.ClusterID == fence.Group.ClusterID &&
		transition.ClusterIncarnation == fence.Group.ClusterIncarnation &&
		transition.TopologyRecoveryEpoch == fence.Group.TopologyRecoveryEpoch &&
		transition.ShardIncarnation == fence.Group.ShardIncarnation &&
		transition.GroupID == fence.Group.GroupID &&
		transition.AllocationGeneration == fence.AllocationGeneration &&
		transition.ExpectedReplicaSetVersion == fence.Command.ReplicaSetVersion &&
		transition.ActivePolicyGeneration == fence.Command.ActivePolicyGeneration &&
		transition.ProtectionEpoch == fence.Command.ProtectionEpoch &&
		transition.OwnershipEpoch == fence.Command.OwnershipEpoch &&
		transition.SchemaGeneration == fence.Command.SchemaGeneration &&
		transition.RoutingVersion == fence.Command.RoutingVersion &&
		transition.RouteGeneration == fence.Command.RouteGeneration
}

func (owner *Owner) applySchemaTransition(fence ServingFence, command []byte) error {
	member, found := owner.members[fence.Group]
	if !found || !servingFenceMatchesIdentity(fence, member) {
		return ErrServingFence
	}
	transition, err := replicatedstate.OpenSchemaTransition(command)
	if err != nil || !schemaTransitionMatchesFence(transition, fence) {
		return errors.Join(err, ErrServingFence)
	}
	publication, err := owner.host.Publication(fence.Group)
	if err != nil || publication.ReplicaSetVersion != transition.ExpectedReplicaSetVersion {
		return errors.Join(err, ErrServingFence)
	}
	status, err := owner.host.Status(fence.Group)
	if err != nil {
		return err
	}
	if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.Term != fence.Term {
		return &NotLeaderError{Status: status}
	}
	return owner.host.EnqueueProposal(fence.Group, command)
}

func schemaTransitionMatchesFence(
	transition replicatedstate.SchemaTransitionView,
	fence ServingFence,
) bool {
	from := transition.From
	return from.ClusterID == fence.Group.ClusterID &&
		from.ClusterIncarnation == fence.Group.ClusterIncarnation &&
		from.TopologyRecoveryEpoch == fence.Group.TopologyRecoveryEpoch &&
		from.ShardIncarnation == fence.Group.ShardIncarnation &&
		from.GroupID == fence.Group.GroupID &&
		from.AllocationGeneration == fence.AllocationGeneration &&
		transition.ExpectedReplicaSetVersion == fence.Command.ReplicaSetVersion &&
		from.ActivePolicyGeneration == fence.Command.ActivePolicyGeneration &&
		from.ProtectionEpoch == fence.Command.ProtectionEpoch &&
		from.OwnershipEpoch == fence.Command.OwnershipEpoch &&
		from.SchemaGeneration == fence.Command.SchemaGeneration &&
		transition.FromManifest == fence.Command.RelationManifestDigest &&
		from.RoutingVersion == fence.Command.RoutingVersion &&
		from.RouteGeneration == fence.Command.RouteGeneration
}

func (owner *Owner) validateReplicaRetirement(request ownerRequest) error {
	member, found := owner.members[request.group]
	if !found {
		return multiraft.ErrGroupNotFound
	}
	if request.retirementProof != nil || request.retirementAuthorized {
		return owner.validateProvenReplicaRetirement(request, member)
	}
	// Applied ownership/membership changes can precede the next observation
	// RPC. Refresh from the same serialized durable cut used below; requiring
	// a controller probe to refresh this cache can strand a removed source.
	publication, err := owner.host.Publication(request.group)
	if err != nil || publication.ReplicaSetVersion != request.fence.Command.ReplicaSetVersion {
		return errors.Join(err, ErrServingFence)
	}
	state, err := owner.host.SnapshotState(request.group)
	if err != nil || !retirementStateMatches(state, request.fence, request.sourceMember,
		request.targetMember) {
		return errors.Join(err, ErrServingFence)
	}
	if err = owner.syncCommandFenceFromState(request.group, ReplicaObservation{
		Publication: publication, State: state,
	}); err != nil {
		return err
	}
	member = owner.members[request.group]
	// A retry after ErrGroupBusy remains authorized by the exact latched member
	// identity, while memberRetiring permanently fences data serving.
	validFence := servingFenceMatchesMemberIdentity(request.fence, member)
	if !validFence || request.operation == ([32]byte{}) || request.step == ([32]byte{}) ||
		request.sourceMember != member.identity.MemberID || request.targetMember == 0 ||
		request.targetMember == request.sourceMember {
		return ErrServingFence
	}
	status, err := owner.host.Status(request.group)
	if err != nil {
		return err
	}
	if status.LeaderID == request.sourceMember || status.Term != request.fence.Term {
		return &NotLeaderError{Status: status}
	}
	if pending := owner.pendingTransfers[request.group]; pending != nil {
		return multiraft.ErrGroupBusy
	}
	return nil
}

func (owner *Owner) retireReplica(request ownerRequest) error {
	if err := owner.validateReplicaRetirement(request); err != nil {
		return err
	}
	member := owner.members[request.group]
	owner.revokeServingFencePermit(request.group)
	member.state = memberRetiring
	owner.storeOwnerMember(request.group, member)
	if err := owner.host.Remove(request.group); err != nil {
		return err
	}
	owner.resetClosedTimestamp(request.group, &member)
	delete(owner.members, request.group)
	for index, group := range owner.groups {
		if group != request.group {
			continue
		}
		copy(owner.groups[index:], owner.groups[index+1:])
		owner.groups = owner.groups[:len(owner.groups)-1]
		break
	}
	return nil
}

func retirementStateMatches(
	state replicatedstate.State,
	fence ServingFence,
	sourceMember, targetMember uint64,
) bool {
	binding := state.Binding
	if binding.ClusterID != fence.Group.ClusterID ||
		binding.ClusterIncarnation != fence.Group.ClusterIncarnation ||
		binding.TopologyRecoveryEpoch != fence.Group.TopologyRecoveryEpoch ||
		binding.ShardIncarnation != fence.Group.ShardIncarnation ||
		binding.GroupID != fence.Group.GroupID ||
		binding.AllocationGeneration != fence.AllocationGeneration ||
		binding.ActivePolicyGeneration != fence.Command.ActivePolicyGeneration ||
		binding.ProtectionEpoch != fence.Command.ProtectionEpoch ||
		binding.OwnershipEpoch != fence.Command.OwnershipEpoch ||
		binding.SchemaGeneration != fence.Command.SchemaGeneration ||
		binding.RoutingVersion != fence.Command.RoutingVersion ||
		binding.RouteGeneration != fence.Command.RouteGeneration ||
		state.ReplicaSetVersion != fence.Command.ReplicaSetVersion ||
		len(state.ConfState.GetVotersOutgoing()) != 0 ||
		len(state.ConfState.GetLearnersNext()) != 0 || state.ConfState.GetAutoLeave() {
		return false
	}
	voters := state.ConfState.GetVoters()
	return !containsSorted(voters, sourceMember) && containsSorted(voters, targetMember)
}

type publishedLogicalEpochs interface {
	PublishedLogicalEpochs(raftmember.GroupKey) (policy, protection, ownership, schema, routing, generation uint64, ok bool)
}

func (owner *Owner) dataEpochsMatchApplied(group raftmember.GroupKey, command replication.CommandView) bool {
	source, ok := owner.host.(publishedLogicalEpochs)
	if !ok {
		return true
	}
	policy, protection, ownership, schema, routing, generation, published := source.PublishedLogicalEpochs(group)
	if !published {
		return true
	}
	return command.ActivePolicyGeneration == policy &&
		command.ProtectionEpoch == protection &&
		command.OwnershipEpoch == ownership &&
		command.SchemaGeneration == schema &&
		command.RoutingVersion == routing &&
		command.RouteGeneration == generation
}

func (owner *Owner) memberEpochsLagApplied(group raftmember.GroupKey, command CommandFence) bool {
	source, ok := owner.host.(publishedLogicalEpochs)
	if !ok {
		return false
	}
	policy, protection, ownership, schema, routing, generation, published := source.PublishedLogicalEpochs(group)
	if !published {
		return false
	}
	return command.ActivePolicyGeneration != policy ||
		command.ProtectionEpoch != protection ||
		command.OwnershipEpoch != ownership ||
		command.SchemaGeneration != schema ||
		command.RoutingVersion != routing ||
		command.RouteGeneration != generation
}

func commandMatchesFence(command replication.CommandView, fence ServingFence) bool {
	return command.ClusterID == fence.Group.ClusterID &&
		command.ClusterIncarnation == fence.Group.ClusterIncarnation &&
		command.TopologyRecoveryEpoch == fence.Group.TopologyRecoveryEpoch &&
		command.ShardIncarnation == fence.Group.ShardIncarnation &&
		command.GroupID == fence.Group.GroupID &&
		command.AllocationGeneration == fence.AllocationGeneration &&
		replication.CommandMembershipMatches(command.AuthorityClass, command.ReplicaSetVersion, fence.Command.ReplicaSetVersion) &&
		command.ActivePolicyGeneration == fence.Command.ActivePolicyGeneration &&
		command.ProtectionEpoch == fence.Command.ProtectionEpoch &&
		command.OwnershipEpoch == fence.Command.OwnershipEpoch &&
		command.SchemaGeneration == fence.Command.SchemaGeneration &&
		command.RoutingVersion == fence.Command.RoutingVersion &&
		command.RouteGeneration == fence.Command.RouteGeneration
}

type membershipAdmission struct {
	member    ownerMember
	authority membershipgrant.Grant
}

// validateMembershipAdmission rereads the exact authorization, publication,
// local leader status, and target progress cut used by a membership control.
// It performs no Raft input. Transfer retries call it for the final metadata
// admission after the local guard/readiness check, so a retained request cannot
// outlive its serving or topology fence.
func (owner *Owner) validateMembershipAdmission(
	request MembershipRequest,
) (membershipAdmission, error) {
	member, found := owner.members[request.Fence.Group]
	if !found || owner.authority == nil {
		return membershipAdmission{}, ErrMembershipUnauthorized
	}
	authority, authorityFound, err := owner.authority.CurrentTransitionGrant(request.Fence.Group)
	if err != nil || !authorityFound {
		return membershipAdmission{}, errors.Join(err, ErrMembershipUnauthorized)
	}
	if err := validateMembershipIdentity(request, authority); err != nil {
		return membershipAdmission{}, err
	}
	publication, err := owner.host.Publication(request.Fence.Group)
	if err != nil {
		return membershipAdmission{}, err
	}
	member.command.ReplicaSetVersion = publication.ReplicaSetVersion
	if !servingFenceMatchesIdentity(request.Fence, member) ||
		request.ExpectedReplicaSetVersion != publication.ReplicaSetVersion {
		return membershipAdmission{}, ErrMembershipStale
	}
	status, err := owner.host.Status(request.Fence.Group)
	if err != nil {
		return membershipAdmission{}, err
	}
	if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.Term != request.Fence.Term {
		return membershipAdmission{}, &NotLeaderError{Status: status}
	}
	var progress raftmodel.MemberProgress
	var progressFound bool
	if request.Kind == MembershipPromoteVoter || request.Kind == MembershipTransferLeader ||
		request.Kind == MembershipRemoveVoter {
		progress, progressFound, err = owner.host.Progress(request.Fence.Group, request.TargetMember)
		if err != nil {
			return membershipAdmission{}, err
		}
	}
	if err := validateMembershipTransition(request, authority, publication, status,
		progress, progressFound); err != nil {
		return membershipAdmission{}, err
	}
	return membershipAdmission{member: member, authority: authority}, nil
}

func (owner *Owner) prepareMembershipLeaderTransfer(
	request MembershipRequest,
) (raftmember.LeaderTransferGuard, error) {
	if request.Kind != MembershipTransferLeader {
		return raftmember.LeaderTransferGuard{}, ErrMembershipMalformed
	}
	admission, err := owner.validateMembershipAdmission(request)
	if err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	transferee, err := owner.membershipTransferee(request, admission.authority)
	if err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	return owner.host.PrepareLeaderTransfer(request.Fence.Group, transferee)
}

// membershipTransferee chooses where the retiring source hands leadership.
// Clients reach a group only through its published route, and a move's source
// route lacks the enrolled target while its destination route lacks the
// source. Only the grant's continuing voters are in every route of the move,
// so the most caught-up of them is preferred; transferring to the target
// would leave the group leaderless to routed clients until the catalog
// publishes. Admission has already proven the target caught up, so it remains
// the fallback when no continuing voter is ready. The choice is recomputed on
// each preparation attempt: before the guard is prepared no Runtime authority
// has been revoked, so following the freshest progress is safe.
func (owner *Owner) membershipTransferee(
	request MembershipRequest, authority membershipgrant.Grant,
) (uint64, error) {
	publication, err := owner.host.Publication(request.Fence.Group)
	if err != nil {
		return 0, err
	}
	status, err := owner.host.Status(request.Fence.Group)
	if err != nil {
		return 0, err
	}
	voters := publication.ConfState.GetVoters()
	best, bestMatch := uint64(0), uint64(0)
	for _, member := range authority.InitialVoters {
		if member == 0 || member == request.SourceMember || member == request.TargetMember ||
			!containsSorted(voters, member) {
			continue
		}
		progress, found, err := owner.host.Progress(request.Fence.Group, member)
		if err != nil {
			return 0, err
		}
		if !caughtUp(progress, found, status.Commit, false) {
			continue
		}
		if best == 0 || progress.Match > bestMatch || progress.Match == bestMatch && member < best {
			best, bestMatch = member, progress.Match
		}
	}
	if best == 0 {
		return request.TargetMember, nil
	}
	return best, nil
}

func (owner *Owner) applyMembership(request MembershipRequest) error {
	admission, err := owner.validateMembershipAdmission(request)
	if err != nil {
		return err
	}
	if request.Kind == MembershipTransferLeader {
		// Leader transfers are retained by handle in the bounded lifecycle
		// table. An unowned direct invocation must never recreate the old
		// prepare/check/admit shortcut or mutate the owner membership cache.
		return ErrInvalidOwner
	}
	// Publication metadata is the next serving fence after a successful
	// serialized control read. Publish it through the serving-permit boundary;
	// a changed replica-set fence revokes the old epoch before publication.
	owner.storeOwnerMember(request.Fence.Group, admission.member)
	authority := admission.authority
	authorizationDigest := authority.Digest()
	context := append([]byte(nil), authorizationDigest[:]...)
	switch request.Kind {
	case MembershipAddLearner:
		return owner.host.ProposeConfChange(request.Fence.Group, &pb.ConfChange{
			Type: pb.ConfChangeAddLearnerNode.Enum(), NodeId: &request.TargetMember, Context: context,
		})
	case MembershipPromoteVoter:
		return owner.host.ProposeConfChange(request.Fence.Group, &pb.ConfChange{
			Type: pb.ConfChangeAddNode.Enum(), NodeId: &request.TargetMember, Context: context,
		})
	case MembershipRemoveVoter:
		// The serialized owner is necessarily the live leader. Validation proves
		// it is not the retiring source and that the replacement is a caught-up
		// voter, without needlessly forcing leadership onto that replacement.
		return owner.host.ProposeConfChange(request.Fence.Group, &pb.ConfChange{
			Type: pb.ConfChangeRemoveNode.Enum(), NodeId: &request.SourceMember, Context: context,
		})
	default:
		return ErrMembershipMalformed
	}
}

// beginLeaderTransfer gives every owner transfer source the same bounded
// lifecycle. Authorization and target selection happen before Host preparation;
// a transient settlement/Ready refusal retains the exact request without
// mutating Runtime authority. A zero guard means preparation has not yet
// crossed that Runtime fence and is retried by advancePendingLeaderTransfers.
func (owner *Owner) beginLeaderTransfer(request ownerRequest) error {
	if request.transferDelivery == nil {
		return ErrInvalidOwner
	}
	if request.transferDelivery.state.Load() != transferDeliveryPending {
		// The caller won the pre-admission cancellation CAS while this request
		// was still in ingress. No Runtime mutation is allowed.
		request.reply.send(ownerReply{err: errors.Join(errOwnerTransferCanceled, context.Canceled)})
		return nil
	}
	if owner.pendingTransfers == nil {
		owner.pendingTransfers = make(map[raftmember.GroupKey]*pendingLeaderTransfer)
	}
	if pending, exists := owner.pendingTransfers[request.group]; exists {
		if delivery := pending.request.transferDelivery; delivery == nil ||
			delivery.state.Load() != transferDeliveryCanceled {
			return raftmember.ErrLeaderTransferAlreadyPrepared
		}
		// A canceled caller may retry immediately after its CAS returns, before
		// the Owner's coalesced wake gets a turn. Reap only that canceled entry
		// here, preserving the exact successor guard and never releasing a
		// successor's lifecycle state.
		if pending.prepared {
			cancelErr := owner.host.CancelLeaderTransfer(request.group, pending.guard)
			if cancelErr != nil && !errors.Is(cancelErr, raftmember.ErrLeaderTransferGuard) {
				owner.settlePendingLeaderTransfer(request.group, pending, cancelErr)
				return cancelErr
			}
		}
		owner.settlePendingLeaderTransfer(request.group, pending, context.Canceled)
	}
	if request.transferDelivery.state.Load() != transferDeliveryPending {
		// Cancellation can race the cleanup above. Recheck before the first
		// operation that may revoke Runtime authority for this request.
		request.reply.send(ownerReply{err: errors.Join(errOwnerTransferCanceled, context.Canceled)})
		return nil
	}
	preparedRequest, guard, prepareErr := owner.prepareLeaderTransferRequest(request)
	if prepareErr != nil {
		if !leaderTransferRetryable(prepareErr) {
			return prepareErr
		}
		// Keep any target selected by the initial serialized authorization cut
		// with the retained request. In particular, schema leadership must not
		// silently retarget on every transient readiness/settlement retry.
		owner.retainPendingLeaderTransfer(request.group, &pendingLeaderTransfer{request: preparedRequest})
		return errOwnerTransferDeferred
	}
	owner.retainPendingLeaderTransfer(request.group, &pendingLeaderTransfer{
		request: preparedRequest, guard: guard, prepared: true,
	})
	return errOwnerTransferDeferred
}

func (owner *Owner) retainPendingLeaderTransfer(
	key raftmember.GroupKey, pending *pendingLeaderTransfer,
) {
	pending.received = time.Now()
	owner.pendingTransfers[key] = pending
	owner.pendingTransferOrder = append(owner.pendingTransferOrder, key)
	if owner.pendingTransferSweep > 0 {
		// The active cancellation sweep must also visit a request appended
		// after its snapshot. One additional visit keeps the budget bounded by
		// the live table and preserves a full pass from the current cursor.
		owner.pendingTransferSweep++
	} else {
		// A newly retained request starts a bounded pass from the current cursor
		// even when the prior pass has completed. A one-visit budget could leave
		// an older entry ahead of a newly appended request unvisited after a
		// burst; the full live length preserves round-robin eventual service.
		owner.pendingTransferSweep = len(owner.pendingTransferOrder)
	}
}

func (owner *Owner) untrackPendingLeaderTransfer(key raftmember.GroupKey) {
	for index, candidate := range owner.pendingTransferOrder {
		if candidate != key {
			continue
		}
		copy(owner.pendingTransferOrder[index:], owner.pendingTransferOrder[index+1:])
		owner.pendingTransferOrder = owner.pendingTransferOrder[:len(owner.pendingTransferOrder)-1]
		if index < owner.pendingTransferCursor {
			owner.pendingTransferCursor--
		}
		if owner.pendingTransferCursor >= len(owner.pendingTransferOrder) {
			owner.pendingTransferCursor = 0
		}
		if owner.pendingTransferSweep > len(owner.pendingTransferOrder) {
			// A canceled predecessor can be reaped by beginLeaderTransfer,
			// outside the normal sweep.  Clamp the remaining dirty pass to the
			// live table so removal plus a successor cannot accumulate
			// duplicate work.
			owner.pendingTransferSweep = len(owner.pendingTransferOrder)
		}
		return
	}
}

func (owner *Owner) prepareLeaderTransferRequest(
	request ownerRequest,
) (ownerRequest, raftmember.LeaderTransferGuard, error) {
	var (
		guard raftmember.LeaderTransferGuard
		err   error
	)
	switch request.kind {
	case requestMembership:
		guard, err = owner.prepareMembershipLeaderTransfer(request.membership)
	case requestSplitSourceLeadership:
		guard, err = owner.prepareLeaderTransferAdmission(request.fence, request.targetMember)
	case requestSchemaLeadershipTransfer:
		if request.targetMember == 0 {
			request.targetMember, err = owner.schemaLeadershipTarget(request.fence)
		}
		if err == nil {
			guard, err = owner.prepareLeaderTransferAdmission(request.fence, request.targetMember)
		}
	default:
		err = ErrInvalidOwner
	}
	return request, guard, err
}

func leaderTransferRetryable(err error) bool {
	return errors.Is(err, raftmodel.ErrReadyPending) ||
		errors.Is(err, raftmember.ErrAuthorityElectionBlocked) ||
		errors.Is(err, raftmember.ErrLeaderTransferTargetUnproven) ||
		errors.Is(err, ErrMembershipNotCaughtUp) ||
		errors.Is(err, raftmember.ErrResultSettlementPending)
}

func (owner *Owner) settlePendingLeaderTransfer(
	key raftmember.GroupKey, pending *pendingLeaderTransfer, err error,
) {
	if pending == nil {
		return
	}
	if delivery := pending.request.transferDelivery; delivery != nil &&
		delivery.state.Load() == transferDeliveryCanceled &&
		!errors.Is(err, errOwnerTransferCanceled) {
		err = errors.Join(errOwnerTransferCanceled, err)
	}
	if pending.request.transferDelivery != nil {
		pending.request.transferDelivery.state.Store(transferDeliveryCompleted)
	}
	if current, exists := owner.pendingTransfers[key]; exists && current == pending {
		delete(owner.pendingTransfers, key)
		owner.untrackPendingLeaderTransfer(key)
	}
	pending.request.reply.send(ownerReply{err: err})
	owner.release(pending.request.bytes)
}

// advancePendingLeaderTransfers services the separate bounded transfer
// table. It runs on every owner turn, so a multi-second authority or
// Ready wait never occupies ingressBarrier and never prevents ticks, peer
// traffic, or ReadIndex work. Only the final Pending->Dispatching CAS permits
// the synchronous Host admission.
func (owner *Owner) advancePendingLeaderTransfers() error {
	if owner.transferCancelWake.Swap(0) != 0 {
		// A dirty wake requests a complete pass over the table as it
		// exists now. Reset the remaining budget from the current cursor so a
		// cancellation of an entry visited earlier in an older pass is revisited
		// without accumulating unbounded work during a cancellation burst.
		owner.pendingTransferSweep = len(owner.pendingTransferOrder)
	}
	if len(owner.pendingTransferOrder) == 0 {
		owner.pendingTransferSweep = 0
		return nil
	}
	for visits := 0; visits < pendingTransferVisitQuantum &&
		len(owner.pendingTransferOrder) != 0; visits++ {
		if owner.pendingTransferSweep > 0 {
			owner.pendingTransferSweep--
		}
		if owner.pendingTransferCursor >= len(owner.pendingTransferOrder) {
			owner.pendingTransferCursor = 0
		}
		key := owner.pendingTransferOrder[owner.pendingTransferCursor]
		owner.pendingTransferCursor++
		pending := owner.pendingTransfers[key]
		if pending == nil {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
			continue
		}
		if pending.admitted {
			owner.settleAdmittedLeaderTransfer(key, pending)
			continue
		}
		delivery := pending.request.transferDelivery
		if delivery != nil && delivery.state.Load() == transferDeliveryCanceled {
			if pending.prepared {
				cancelErr := owner.host.CancelLeaderTransfer(key, pending.guard)
				if cancelErr != nil && !errors.Is(cancelErr, raftmember.ErrLeaderTransferGuard) {
					// A consumed guard cannot be canceled, but it should never be
					// present in this branch because Dispatching is one-way. Preserve
					// the exact cleanup error without touching a successor guard.
					owner.settlePendingLeaderTransfer(key, pending, cancelErr)
					continue
				}
			}
			owner.settlePendingLeaderTransfer(key, pending, context.Canceled)
			continue
		}
		if delivery != nil && delivery.state.Load() != transferDeliveryPending {
			continue
		}
		if !pending.prepared {
			preparedRequest, guard, prepareErr := owner.prepareLeaderTransferRequest(pending.request)
			if prepareErr != nil {
				if leaderTransferRetryable(prepareErr) {
					continue
				}
				owner.settlePendingLeaderTransfer(key, pending, prepareErr)
				continue
			}
			pending.request, pending.guard, pending.prepared = preparedRequest, guard, true
		}
		// Readiness is the cheap local gate and usually remains blocked while a
		// Ready boundary or election promise drains. Avoid rereading durable
		// authorization metadata on every blocked retry; once it succeeds, the
		// metadata validation below is the final check immediately before CAS.
		if err := owner.host.CheckLeaderTransferReady(key, pending.guard); err != nil {
			if leaderTransferRetryable(err) {
				continue
			}
			if pending.prepared {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			owner.settlePendingLeaderTransfer(key, pending, err)
			continue
		}
		var validationErr error
		switch pending.request.kind {
		case requestMembership:
			_, validationErr = owner.validateMembershipAdmission(pending.request.membership)
		case requestSplitSourceLeadership:
			validationErr = owner.validateLeaderTransferAdmission(
				pending.request.fence, pending.request.targetMember,
			)
		case requestSchemaLeadershipTransfer:
			validationErr = owner.validateLeaderTransferAdmission(
				pending.request.fence, pending.request.targetMember,
			)
		default:
			validationErr = ErrInvalidOwner
		}
		if validationErr != nil {
			if leaderTransferRetryable(validationErr) {
				continue
			}
			if pending.prepared {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			owner.settlePendingLeaderTransfer(key, pending, validationErr)
			continue
		}
		if delivery != nil && !delivery.state.CompareAndSwap(
			transferDeliveryPending, transferDeliveryDispatching,
		) {
			continue
		}
		err := owner.host.TransferLeader(key, pending.guard)
		if err == nil {
			// Answer once the Runtime settles the admitted transfer. The
			// owner turns that run its ticks and peer messages poll it.
			pending.admitted, pending.admittedAt = true, time.Now()
			owner.settleAdmittedLeaderTransfer(key, pending)
			continue
		}
		_ = owner.host.CancelLeaderTransfer(key, pending.guard)
		if delivery != nil {
			delivery.state.Store(transferDeliveryCompleted)
		}
		owner.settlePendingLeaderTransfer(key, pending, err)
	}
	if owner.pendingTransferSweep > 0 || owner.transferCancelWake.Load() != 0 {
		// Continue the finite admission or cancellation pass without making
		// ordinary promise-blocked retries spin. A newly retained request and a
		// caller that sets the dirty flag both carry only bounded work across
		// Owner turns.
		owner.notifyTransfer()
	}
	return nil
}

// settleAdmittedLeaderTransfer answers an admitted transfer once its Runtime
// settled it: nil when this leader left the guard's term, and
// raftmember.ErrLeaderTransferNotEffective when the transfer was aborted with
// this leader still in place. Dispatching is one-way, so a caller that
// canceled after admission also waits for this bounded outcome.
func (owner *Owner) settleAdmittedLeaderTransfer(key raftmember.GroupKey, pending *pendingLeaderTransfer) {
	outcome, settled, err := owner.host.LeaderTransferOutcome(key, pending.guard)
	if err != nil {
		owner.settlePendingLeaderTransfer(key, pending, err)
		return
	}
	if !settled {
		return
	}
	owner.metrics.observeLeaderTransfer(LeaderTransferReport{
		Group: key, From: pending.guard.Member(), To: pending.guard.Target(), Term: pending.guard.Term(),
		Result: outcome.Result, PendingTicks: outcome.Ticks,
		Admission:  pending.admittedAt.Sub(pending.received),
		Settlement: time.Since(pending.admittedAt),
	})
	if outcome.Result == raftmember.LeaderTransferCompleted {
		owner.settlePendingLeaderTransfer(key, pending, nil)
		return
	}
	owner.settlePendingLeaderTransfer(key, pending, raftmember.ErrLeaderTransferNotEffective)
}

func (owner *Owner) finishPendingLeaderTransfers(cause error) {
	for key, pending := range owner.pendingTransfers {
		if pending == nil {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
			continue
		}
		wasCanceled := false
		if delivery := pending.request.transferDelivery; delivery != nil {
			state := delivery.state.Load()
			wasCanceled = state == transferDeliveryCanceled
			if pending.prepared && (state == transferDeliveryPending || state == transferDeliveryCanceled) && owner.host != nil {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			delivery.state.Store(transferDeliveryCompleted)
		}
		if current, exists := owner.pendingTransfers[key]; exists && current == pending {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
		}
		if pending.request.reply != nil {
			replyErr := cause
			if wasCanceled {
				replyErr = errors.Join(errOwnerTransferCanceled, cause)
			}
			pending.request.reply.send(ownerReply{err: replyErr})
		}
		owner.release(pending.request.bytes)
	}
}

func validateMembershipTransition(
	request MembershipRequest,
	authority membershipgrant.Grant,
	publication raftmodel.Publication,
	status raftmember.RuntimeStatus,
	progress raftmodel.MemberProgress,
	progressFound bool,
) error {
	if err := validateMembershipIdentity(request, authority); err != nil {
		return err
	}
	if publication.ConfState == nil || request.ExpectedReplicaSetVersion != publication.ReplicaSetVersion ||
		!containsSorted(publication.ConfState.GetVoters(), request.SourceMember) {
		return ErrMembershipStale
	}
	voters := publication.ConfState.GetVoters()
	learners := publication.ConfState.GetLearners()
	switch request.Kind {
	case MembershipAddLearner:
		if containsSorted(voters, request.TargetMember) || containsSorted(learners, request.TargetMember) {
			return ErrMembershipStale
		}
	case MembershipPromoteVoter:
		if !containsSorted(learners, request.TargetMember) || containsSorted(voters, request.TargetMember) {
			return ErrMembershipStale
		}
		if !caughtUp(progress, progressFound, status.Commit, true) {
			return ErrMembershipNotCaughtUp
		}
	case MembershipTransferLeader:
		if status.LeaderID != request.SourceMember || !containsSorted(voters, request.TargetMember) {
			return ErrMembershipStale
		}
		if !caughtUp(progress, progressFound, status.Commit, false) {
			return ErrMembershipNotCaughtUp
		}
	case MembershipRemoveVoter:
		// Admission already binds this request to the current leader's serving
		// fence. A prior transfer term cannot constrain a resumed removal after
		// another election; the exact live roster and caught-up target do.
		if status.LeaderID == request.SourceMember ||
			len(voters) != len(authority.InitialVoters)+1 || len(learners) != 0 ||
			len(publication.ConfState.GetVotersOutgoing()) != 0 ||
			len(publication.ConfState.GetLearnersNext()) != 0 ||
			publication.ConfState.GetAutoLeave() ||
			!containsSorted(voters, request.TargetMember) ||
			!caughtUp(progress, progressFound, status.Commit, false) {
			return ErrMembershipStale
		}
	}
	return nil
}

func validateMembershipIdentity(
	request MembershipRequest,
	authority membershipgrant.Grant,
) error {
	if err := ValidateMembershipFields(
		request.Kind, request.TransitionID, request.MetadataEpoch, request.CatalogGeneration,
		request.ExpectedReplicaSetVersion, request.SourceMember, request.TargetMember,
	); err != nil {
		return err
	}
	if request.Fence.Group != authority.Group ||
		request.TransitionID != authority.TransitionID ||
		request.MetadataEpoch != authority.MetadataEpoch ||
		request.CatalogGeneration != authority.CatalogGeneration ||
		request.SourceMember != authority.SourceMember ||
		request.TargetMember != authority.TargetMember {
		return ErrMembershipUnauthorized
	}
	return nil
}

func caughtUp(progress raftmodel.MemberProgress, found bool, commit uint64, learner bool) bool {
	return found && progress.Learner == learner && progress.RecentActive &&
		progress.PendingSnapshot == 0 && progress.Match >= commit
}

func containsSorted(values []uint64, member uint64) bool {
	low, high := 0, len(values)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if values[middle] < member {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low < len(values) && values[low] == member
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

// ReadPoint authorizes through the serialized owner and reads an exact
// coherent replicated cut outside the Raft lane. Admission is two-phase:
// the item and the fixed frame overhead are reserved before authorization,
// and the value-sized bytes are reserved by the source once the row is
// located and its exact length is known, before the value is copied. A value
// that does not fit is refused with ErrPendingReadsFull having copied
// nothing. Every byte reserved is released exactly once: by the returned
// lease, or on any failure before return.
func (owner *Owner) ReadPoint(
	ctx context.Context,
	request PointReadRequest,
) (PointReadResult, PointReadLease, error) {
	if owner == nil || ctx == nil || request.Relation == 0 ||
		len(request.Key) == 0 || len(request.Key) > replication.MaxMutationKeyBytes ||
		request.MinimumApplied == 0 || request.MaxValueBytes <= 0 ||
		request.MaxValueBytes > replication.MaxMutationValueBytes {
		return PointReadResult{}, nil, ErrInvalidOwner
	}
	lease := &pointReadLease{owner: owner, bytes: pointReadAdmissionBytes}
	if err := owner.reservePendingRead(lease.bytes); err != nil {
		return PointReadResult{}, nil, err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()
	key := make([]byte, len(request.Key))
	copy(key, request.Key)
	if !request.Linearizable {
		reply, err := owner.enqueue(ctx, ownerRequest{
			kind: requestReadFollower, group: request.Fence.Group,
			bytes: int64(cap(key)), read: readRequest{
				fence: request.Fence, minimumApplied: request.MinimumApplied,
				authorize: request.Authorize,
			},
		})
		if err != nil {
			return PointReadResult{}, nil, err
		}
		defer reply.read.generation.release()
		value, readErr := reply.read.source.PointReadAdmittedInto(
			request.Relation, key, reply.read.minimumApplied, request.MaxValueBytes, nil, lease,
		)
		if readErr != nil {
			return PointReadResult{}, nil, pointReadAdmissionError(readErr)
		}
		if !pointReadFenceMatches(value.Fence, request.Fence) ||
			value.Fence.Applied < reply.read.minimumApplied || len(value.Value) > request.MaxValueBytes {
			return PointReadResult{}, nil, ErrServingFence
		}
		handedOff = true
		return PointReadResult{Applied: value.Fence.Applied, Found: value.Found,
			Value: value.Value, State: reply.read.state}, lease, nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		reply, err := owner.enqueuePointRead(ctx, request, key, attempt != 0)
		if err != nil {
			return PointReadResult{}, nil, err
		}
		generation := reply.read.generation
		value, readErr := reply.read.source.PointReadAdmittedInto(
			request.Relation, key, reply.read.minimumApplied, request.MaxValueBytes, nil, lease,
		)
		readErr = pointReadAdmissionError(readErr)
		fenceOK := readErr == nil && pointReadFenceMatches(value.Fence, request.Fence) &&
			value.Fence.Applied >= reply.read.minimumApplied && len(value.Value) <= request.MaxValueBytes
		if !fenceOK {
			generation.release()
			if attempt == 0 && reply.read.authorityFast && readAuthoritySourceFallback(readErr, fenceOK) {
				// The discarded attempt's value is unreachable; the retry
				// charges only what it copies.
				lease.releaseValue()
				continue
			}
			if readErr != nil {
				return PointReadResult{}, nil, readErr
			}
			return PointReadResult{}, nil, ErrServingFence
		}
		if reply.read.authorityFast {
			if cause := context.Cause(ctx); cause != nil {
				generation.release()
				return PointReadResult{}, nil, cause
			}
			if validationErr := owner.validateReadAuthority(
				ctx, request.Fence, reply.read.generation, reply.read.authorityPermit, reply.read.authorityToken,
			); validationErr != nil {
				retry := attempt == 0 && readAuthorityFallback(validationErr)
				owner.recordAuthorityValidation(request.Fence.Group, validationErr, retry)
				generation.release()
				if retry {
					lease.releaseValue()
					continue
				}
				return PointReadResult{}, nil, validationErr
			}
			owner.recordAuthorityHit(request.Fence.Group)
		}
		generation.release()
		handedOff = true
		return PointReadResult{Applied: value.Fence.Applied, Found: value.Found,
			Value: value.Value, State: reply.read.state}, lease, nil
	}
	return PointReadResult{}, nil, ErrServingFence
}

// pointReadAdmissionError maps a source's value-admission refusal to the
// owner's typed pending-read bound. Any other error is returned unchanged.
func pointReadAdmissionError(err error) error {
	if err != nil && errors.Is(err, replicatedstate.ErrPointReadNotAdmitted) {
		return ErrPendingReadsFull
	}
	return err
}

// ReadPointBatch authorizes exactly one leader ReadIndex and then reads one
// coherent all-relation snapshot outside the serialized Raft lane. The source
// performs a complete intent pass before returning any value bytes.
func (owner *Owner) ReadPointBatch(
	ctx context.Context,
	request PointReadBatchRequest,
) (PointReadBatchResult, PointReadLease, error) {
	packed, packedErr := replicatedstate.OpenPointReadBatch(request.Packed)
	if owner == nil || ctx == nil || packedErr != nil || packed.Count() == 0 ||
		request.MinimumApplied == 0 || request.MaxResultBytes <= 0 ||
		request.MaxResultBytes > replicatedstate.MaxPointReadBatchBytes {
		return PointReadBatchResult{}, nil, ErrInvalidOwner
	}
	header, ok := pointReadBatchHeaderBytes(packed.Count())
	if !ok || header > request.MaxResultBytes {
		return PointReadBatchResult{}, nil, ErrInvalidOwner
	}
	// Phase one: the fixed frame and inline decode scratch, the fixed result
	// header in the result buffer and its frame copy, and allocator rounding.
	// Values are charged by their exact length once each is located.
	lease := &pointReadBatchLease{owner: owner, header: header}
	lease.base = pointReadAdmissionBytes + 2*int64(header) + pointReadAllocatorSlopBytes
	if err := owner.reservePendingRead(lease.base); err != nil {
		return PointReadBatchResult{}, nil, err
	}
	lease.bytes = lease.base
	lease.reset()
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()
	owned := append([]byte(nil), request.Packed...)
	for attempt := 0; attempt < 2; attempt++ {
		reply, err := owner.enqueuePointBatchRead(ctx, request, owned, attempt != 0)
		if err != nil {
			return PointReadBatchResult{}, nil, err
		}
		generation := reply.read.generation
		source, ok := reply.read.source.(BatchReadSource)
		if !ok {
			generation.release()
			return PointReadBatchResult{}, nil, ErrInvalidOwner
		}
		lease.reset()
		value, readErr := source.PointReadBatchAdmittedInto(
			owned, reply.read.minimumApplied, request.MaxResultBytes, nil, lease,
		)
		readErr = pointReadAdmissionError(readErr)
		fenceOK := readErr == nil && pointReadFenceMatches(value.Fence, request.Fence) &&
			value.Fence.Applied >= reply.read.minimumApplied && len(value.Data) <= request.MaxResultBytes
		if fenceOK {
			_, fenceErr := replicatedstate.OpenPointReadBatchValue(value.Data)
			fenceOK = fenceErr == nil
			if fenceErr != nil {
				readErr = ErrServingFence
			}
		}
		if !fenceOK {
			generation.release()
			if attempt == 0 && reply.read.authorityFast && readAuthoritySourceFallback(readErr, fenceOK) {
				continue
			}
			if readErr != nil {
				return PointReadBatchResult{}, nil, readErr
			}
			return PointReadBatchResult{}, nil, ErrServingFence
		}
		if reply.read.authorityFast {
			if cause := context.Cause(ctx); cause != nil {
				generation.release()
				return PointReadBatchResult{}, nil, cause
			}
			if validationErr := owner.validateReadAuthority(
				ctx, request.Fence, reply.read.generation, reply.read.authorityPermit, reply.read.authorityToken,
			); validationErr != nil {
				retry := attempt == 0 && readAuthorityFallback(validationErr)
				owner.recordAuthorityValidation(request.Fence.Group, validationErr, retry)
				generation.release()
				if retry {
					continue
				}
				return PointReadBatchResult{}, nil, validationErr
			}
			owner.recordAuthorityHit(request.Fence.Group)
		}
		generation.release()
		handedOff = true
		return PointReadBatchResult{Applied: value.Fence.Applied, Data: value.Data,
			State: reply.read.state}, lease, nil
	}
	return PointReadBatchResult{}, nil, ErrServingFence
}

// pointReadBatchHeaderBytes is the fixed result header of a batch of count
// points: the count, the found bitmap, and one length per point.
func pointReadBatchHeaderBytes(count int) (int, bool) {
	if count <= 0 || uint64(count) > uint64(^uint32(0)) {
		return 0, false
	}
	header := uint64(4) + (uint64(count)+7)/8 + uint64(count)*4
	return int(header), header <= replicatedstate.MaxPointReadBatchBytes
}

// pointReadBatchLease owns a batch read's pending-read item and every byte
// reserved for it. The source announces the result buffer before each point
// and offers each value's exact length before copying it. A value is charged
// once for its frame copy, and the buffer is charged for any growth that
// value can force: at most twice the larger of the old capacity and the new
// length, plus allocator rounding. Charged capacity only rises, so the
// charge stays at the largest buffer the batch can have held.
type pointReadBatchLease struct {
	owner           *Owner
	header          int
	base            int64
	bytes           int64
	length          int
	capacity        int
	chargedCapacity int64
	released        atomic.Bool
}

func (lease *pointReadBatchLease) Release() {
	if lease != nil && lease.owner != nil && lease.released.CompareAndSwap(false, true) {
		lease.owner.releasePendingRead(lease.bytes)
	}
}

// reset returns every value charge of a discarded attempt, keeping phase one.
func (lease *pointReadBatchLease) reset() {
	if extra := lease.bytes - lease.base; extra != 0 {
		lease.owner.pendingReadBytes.Add(-extra)
		lease.bytes = lease.base
	}
	lease.length, lease.capacity = 0, 0
	lease.chargedCapacity = int64(lease.header)
}

// BatchBuffer implements replicatedstate.PointReadBatchAdmission.
func (lease *pointReadBatchLease) BatchBuffer(length, capacity int) {
	lease.length, lease.capacity = length, capacity
}

// AdmitRead implements replicatedstate.PointReadAdmission for one point.
func (lease *pointReadBatchLease) AdmitRead(valueBytes int) bool {
	if valueBytes < 0 || valueBytes > replication.MaxMutationValueBytes {
		return false
	}
	charge := int64(valueBytes)
	capacity := lease.chargedCapacity
	if need := int64(lease.length) + int64(valueBytes); need > int64(lease.capacity) {
		grown := 2*max(int64(lease.capacity), need) + pointReadAllocatorSlopBytes/2
		if grown > capacity {
			charge += grown - capacity
			capacity = grown
		}
	}
	if charge == 0 {
		return true
	}
	if !lease.owner.reservePendingReadBytes(charge) {
		return false
	}
	lease.bytes += charge
	lease.chargedCapacity = capacity
	return true
}

// ReadTransaction serves one bounded transaction-control recovery read after
// the existing leader-only quorum ReadIndex path authorizes its exact serving
// fence. The source executes outside the serialized Host lane against the
// resulting minimum applied cut; it cannot create a follower or lease read.
func (owner *Owner) ReadTransaction(
	ctx context.Context,
	request TransactionReadRequest,
) (TransactionReadResult, TransactionReadLease, error) {
	if owner == nil || ctx == nil {
		return TransactionReadResult{}, nil, ErrInvalidOwner
	}
	if request.Capability != serviceauthz.CapabilityTransactionRecovery {
		return TransactionReadResult{}, nil, ErrTransactionRecoveryUnauthorized
	}
	responseCharge, maxRecords, scratchBytes, ok := transactionReadResponseCharge(request.Read)
	if !ok {
		return TransactionReadResult{}, nil, ErrInvalidOwner
	}
	if err := owner.reservePendingRead(responseCharge); err != nil {
		return TransactionReadResult{}, nil, err
	}
	releaseReservation := true
	defer func() {
		if releaseReservation {
			owner.releasePendingRead(responseCharge)
		}
	}()
	delivery := owner.acquireReadDelivery()
	reply, err := owner.enqueueRead(ctx, ownerRequest{
		kind: requestReadTransaction, group: request.Fence.Group, reply: delivery.reply,
		read: readRequest{
			fence: request.Fence, minimumApplied: request.Read.MinimumApplied,
			delivery: delivery, authorize: request.Authorize,
		},
	}, delivery)
	if err != nil {
		return TransactionReadResult{}, nil, err
	}
	defer reply.read.generation.release()
	records := make([]replicatedstate.TransactionRecoveryRecord, 0, maxRecords)
	payload := make([]byte, 0, scratchBytes)
	value, err := reply.read.recovery.TransactionRecoveryReadInto(
		request.Read, records, payload,
	)
	if err != nil {
		return TransactionReadResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < reply.read.minimumApplied ||
		len(value.Records) > maxRecords {
		return TransactionReadResult{}, nil, ErrServingFence
	}
	returnedBytes := len(value.Records) * replicatedstate.TransactionRecoverySummaryBytes
	for index := range value.Records {
		if len(value.Records[index].Payload) > int(request.Read.MaxBytes)-returnedBytes {
			return TransactionReadResult{}, nil, ErrServingFence
		}
		returnedBytes += len(value.Records[index].Payload)
	}
	if returnedBytes > int(request.Read.MaxBytes) {
		return TransactionReadResult{}, nil, ErrServingFence
	}
	value.Records = value.Records[:len(value.Records):len(value.Records)]
	releaseReservation = false
	return TransactionReadResult{
		Applied: value.Fence.Applied, Complete: value.Complete, Records: value.Records,
		State: reply.read.state,
	}, &pointReadLease{owner: owner, bytes: responseCharge}, nil
}

// ReadRequestLedger serves one bounded hidden-ledger row after the same
// leader-only quorum ReadIndex barrier used by transaction recovery. The full
// RequestKey and immutable range identity are revalidated inside the state
// machine after the barrier; digest-only reads are impossible.
func (owner *Owner) ReadRequestLedger(
	ctx context.Context,
	request RequestLedgerReadRequest,
) (RequestLedgerReadResult, RequestLedgerReadLease, error) {
	if owner == nil || ctx == nil {
		return RequestLedgerReadResult{}, nil, ErrInvalidOwner
	}
	if request.Capability != serviceauthz.CapabilityRequestLedger {
		return RequestLedgerReadResult{}, nil, ErrRequestLedgerUnauthorized
	}
	if replicatedstate.ValidateRequestLedgerReadRequest(request.Read) != nil {
		return RequestLedgerReadResult{}, nil, ErrInvalidOwner
	}
	responseCharge, ok := requestLedgerReadResponseCharge(int(request.Read.MaxBytes))
	if !ok {
		return RequestLedgerReadResult{}, nil, ErrInvalidOwner
	}
	if err := owner.reservePendingRead(responseCharge); err != nil {
		return RequestLedgerReadResult{}, nil, err
	}
	releaseReservation := true
	defer func() {
		if releaseReservation {
			owner.releasePendingRead(responseCharge)
		}
	}()
	delivery := owner.acquireReadDelivery()
	reply, err := owner.enqueueRead(ctx, ownerRequest{
		kind: requestReadRequestLedger, group: request.Fence.Group, reply: delivery.reply,
		read: readRequest{
			fence: request.Fence, minimumApplied: request.Read.MinimumApplied,
			delivery: delivery, authorize: request.Authorize,
		},
	}, delivery)
	if err != nil {
		return RequestLedgerReadResult{}, nil, err
	}
	defer reply.read.generation.release()
	dst := make([]byte, 0, request.Read.MaxBytes)
	value, err := reply.read.requestLedger.RequestLedgerReadInto(request.Read, dst)
	if err != nil {
		return RequestLedgerReadResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < reply.read.minimumApplied ||
		len(value.Value) > int(request.Read.MaxBytes) {
		return RequestLedgerReadResult{}, nil, ErrServingFence
	}
	value.Value = value.Value[:len(value.Value):len(value.Value)]
	releaseReservation = false
	return RequestLedgerReadResult{
		Applied: value.Fence.Applied, Found: value.Found,
		AuthoritativeKind: value.AuthoritativeKind, Value: value.Value, State: reply.read.state,
	}, &pointReadLease{owner: owner, bytes: responseCharge}, nil
}

// ReadExecutionPin serves one exact hidden pin row after a leader-only quorum
// ReadIndex barrier. The returned applied position and commit clock are the
// cut executionpin.ValidateSideEffectFence checks the lease against.
func (owner *Owner) ReadExecutionPin(
	ctx context.Context,
	request ExecutionPinReadRequest,
) (ExecutionPinReadResult, ExecutionPinReadLease, error) {
	if owner == nil || ctx == nil || request.Pin == (executionpin.PinID{}) ||
		request.MinimumApplied == 0 {
		return ExecutionPinReadResult{}, nil, ErrInvalidOwner
	}
	if request.Capability != serviceauthz.CapabilityExecutionPin {
		return ExecutionPinReadResult{}, nil, ErrExecutionPinUnauthorized
	}
	responseCharge, ok := pointReadResponseCharge(executionpin.RecordBytes + 1)
	if !ok {
		return ExecutionPinReadResult{}, nil, ErrInvalidOwner
	}
	if err := owner.reservePendingRead(responseCharge); err != nil {
		return ExecutionPinReadResult{}, nil, err
	}
	releaseReservation := true
	defer func() {
		if releaseReservation {
			owner.releasePendingRead(responseCharge)
		}
	}()
	delivery := owner.acquireReadDelivery()
	reply, err := owner.enqueueRead(ctx, ownerRequest{
		kind: requestReadExecutionPin, group: request.Fence.Group, reply: delivery.reply,
		read: readRequest{
			fence: request.Fence, minimumApplied: request.MinimumApplied, delivery: delivery,
			authorize: request.Authorize,
		},
	}, delivery)
	if err != nil {
		return ExecutionPinReadResult{}, nil, err
	}
	defer reply.read.generation.release()
	value, err := reply.read.executionPin.ExecutionPinRead(request.Pin, reply.read.minimumApplied)
	if err != nil {
		return ExecutionPinReadResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < reply.read.minimumApplied ||
		value.Found && value.Record.PinID != request.Pin {
		return ExecutionPinReadResult{}, nil, ErrServingFence
	}
	releaseReservation = false
	return ExecutionPinReadResult{
		Applied: value.Fence.Applied, Found: value.Found, Record: value.Record,
		CommitClock: value.CommitClock, State: reply.read.state,
	}, &pointReadLease{owner: owner, bytes: responseCharge}, nil
}

// ReadLinearizableSnapshot obtains one quorum ReadIndex and pins the complete
// state-machine image reached by that barrier. It is backup-only and never
// reuses data-read, topology, or membership authority.
func (owner *Owner) ReadLinearizableSnapshot(ctx context.Context,
	request LinearizableSnapshotRequest,
) (*LinearizableSnapshotCut, error) {
	if owner == nil || ctx == nil || request.Capability != serviceauthz.CapabilityBackup {
		return nil, ErrInvalidOwner
	}
	if err := owner.reservePendingRead(1); err != nil {
		return nil, err
	}
	release := true
	defer func() {
		if release {
			owner.releasePendingRead(1)
		}
	}()
	delivery := owner.acquireReadDelivery()
	reply, err := owner.enqueueRead(ctx, ownerRequest{
		kind: requestReadLinear, group: request.Fence.Group, reply: delivery.reply,
		read: readRequest{fence: request.Fence, delivery: delivery},
	}, delivery)
	if err != nil {
		return nil, err
	}
	source, ok := reply.read.source.(SnapshotCutSource)
	if !ok {
		reply.read.generation.release()
		return nil, ErrServingFence
	}
	snapshot, err := source.SnapshotArtifactCutAt(reply.read.minimumApplied)
	if err != nil {
		reply.read.generation.release()
		return nil, err
	}
	if snapshot == nil || !pointReadFenceMatches(snapshot.Fence(), request.Fence) ||
		snapshot.Fence().Applied < reply.read.minimumApplied {
		if snapshot != nil {
			_ = snapshot.Close()
		}
		reply.read.generation.release()
		return nil, ErrServingFence
	}
	release = false
	return &LinearizableSnapshotCut{snapshot: snapshot, generation: reply.read.generation, owner: owner}, nil
}

func (owner *Owner) enqueueRead(
	ctx context.Context,
	request ownerRequest,
	delivery *readDelivery,
) (ownerReply, error) {
	if cause := context.Cause(ctx); cause != nil {
		owner.releaseReadDelivery(delivery)
		return ownerReply{}, cause
	}
	if err := owner.publish(request); err != nil {
		owner.releaseReadDelivery(delivery)
		return ownerReply{}, err
	}
	select {
	case <-delivery.reply.done:
		reply := delivery.reply.reply
		owner.releaseReadDelivery(delivery)
		return reply, reply.err
	case <-ctx.Done():
		if delivery.state.CompareAndSwap(readDeliveryPending, readDeliveryAbandoned) {
			return ownerReply{}, context.Cause(ctx)
		}
		reply := delivery.reply.recv()
		owner.releaseReadDelivery(delivery)
		return reply, reply.err
	}
}

func pointReadFenceMatches(fence replicatedstate.SnapshotFence, serving ServingFence) bool {
	binding := fence.Binding
	return binding.ClusterID == serving.Group.ClusterID &&
		binding.ClusterIncarnation == serving.Group.ClusterIncarnation &&
		binding.TopologyRecoveryEpoch == serving.Group.TopologyRecoveryEpoch &&
		binding.ShardIncarnation == serving.Group.ShardIncarnation &&
		binding.GroupID == serving.Group.GroupID &&
		binding.AllocationGeneration == serving.AllocationGeneration &&
		binding.ActivePolicyGeneration == serving.Command.ActivePolicyGeneration &&
		binding.ProtectionEpoch == serving.Command.ProtectionEpoch &&
		binding.OwnershipEpoch == serving.Command.OwnershipEpoch &&
		binding.SchemaGeneration == serving.Command.SchemaGeneration &&
		fence.RelationManifestDigest == serving.Command.RelationManifestDigest &&
		fence.ReplicaSetVersion == serving.Command.ReplicaSetVersion &&
		binding.RoutingVersion == serving.Command.RoutingVersion &&
		binding.RouteGeneration == serving.Command.RouteGeneration
}

func (owner *Owner) reservePendingRead(bytes int64) error {
	checkedSlow := false
	if owner.stateAtomic.Load() != uint32(ownerRunning) {
		owner.mu.Lock()
		running := owner.state == ownerRunning
		failure := owner.failure
		owner.mu.Unlock()
		if !running {
			return errors.Join(ErrOwnerClosed, failure)
		}
		checkedSlow = true
	}
	maxItems := int64(owner.limits.MaxPendingReadItems)
	if owner.pendingReadItems.Add(1) > maxItems {
		owner.pendingReadItems.Add(-1)
		return ErrPendingReadsFull
	}
	if bytes > 0 {
		maxBytes := owner.limits.MaxPendingReadBytes
		total := owner.pendingReadBytes.Add(bytes)
		if total > maxBytes {
			owner.pendingReadBytes.Add(-bytes)
			owner.pendingReadItems.Add(-1)
			return ErrPendingReadsFull
		}
		if hook := pendingReadBytesReservedHook.Load(); hook != nil {
			(*hook)(owner, total)
		}
	}
	if !checkedSlow && owner.stateAtomic.Load() != uint32(ownerRunning) {
		if bytes > 0 {
			owner.pendingReadBytes.Add(-bytes)
		}
		owner.pendingReadItems.Add(-1)
		owner.mu.Lock()
		failure := owner.failure
		owner.mu.Unlock()
		return errors.Join(ErrOwnerClosed, failure)
	}
	return nil
}

// reservePendingReadBytes adds bytes to a read that already holds its
// pending-read item. It never blocks and never touches the item count.
func (owner *Owner) reservePendingReadBytes(bytes int64) bool {
	total := owner.pendingReadBytes.Add(bytes)
	if total > owner.limits.MaxPendingReadBytes {
		owner.pendingReadBytes.Add(-bytes)
		return false
	}
	if hook := pendingReadBytesReservedHook.Load(); hook != nil {
		(*hook)(owner, total)
	}
	return true
}

// pendingReadBytesReservedHook is a package-test seam that observes the
// pending-read byte total after every successful reservation. Every increase
// of the admitted total passes through it, so its maximum is the high-water
// mark. Production leaves it nil.
var pendingReadBytesReservedHook atomic.Pointer[func(*Owner, int64)]

func (owner *Owner) releasePendingRead(bytes int64) {
	if bytes > 0 {
		owner.pendingReadBytes.Add(-bytes)
	}
	owner.pendingReadItems.Add(-1)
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
				reply := request.reply.reply
				if pooled {
					owner.releaseReplySlot(request.reply)
				}
				return reply, reply.err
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
			reply := request.reply.reply
			if pooled {
				owner.releaseReplySlot(request.reply)
			}
			return reply, reply.err
		case <-ctx.Done():
			return ownerReply{}, context.Cause(ctx)
		}
	}
	select {
	case <-request.reply.done:
		reply := request.reply.reply
		if pooled {
			owner.releaseReplySlot(request.reply)
		}
		return reply, reply.err
	default:
	}
	select {
	case <-request.reply.done:
		reply := request.reply.reply
		if pooled {
			owner.releaseReplySlot(request.reply)
		}
		return reply, reply.err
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
			if scanned, ok := owner.scannedLed[node]; ok && scanned == entries {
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
			if owner.scannedLed == nil {
				owner.scannedLed = make(map[rafttransport.NodeID]uint64, len(led))
			}
			for node := range led {
				owner.scannedLed[node] = entries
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

// ApplyMembership serializes one fixed-size metadata-authorized control
// request with proposals, Ready handling, and peer ingress. A nil error means
// Raft accepted the control input; the caller must observe its exact applied
// ReplicaSetVersion before issuing the next transition.
func (owner *Owner) ApplyMembership(ctx context.Context, request MembershipRequest) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	var delivery *transferDelivery
	if request.Kind == MembershipTransferLeader {
		delivery = &transferDelivery{}
	}
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestMembership, group: request.Fence.Group,
		membership: request, transferDelivery: delivery,
	})
	if err != nil && context.Cause(ctx) != nil && !errors.Is(err, errOwnerTransferCanceled) {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if errors.Is(err, errOwnerTransferCanceled) {
		return context.Cause(ctx)
	}
	return err
}

// ProposeOwnershipTransition admits one canonical ownership transition through
// the serialized Owner lane. A nil result means the local core accepted the
// exact bytes in this term (including an in-flight exact retry); it does not
// imply apply. Callers settle the outcome from ObserveReplica and must replay
// the same operation/step on uncertainty.
func (owner *Owner) ProposeOwnershipTransition(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) error {
	if owner == nil || ctx == nil || len(command) == 0 ||
		len(command) > replicatedstate.MaxOwnershipTransitionBytes {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	owned := make([]byte, len(command))
	copy(owned, command)
	var err error
	for attempt := 0; attempt < 64; attempt++ {
		_, err = owner.enqueue(ctx, ownerRequest{
			kind: requestOwnershipTransition, group: fence.Group, fence: fence,
			data: owned, bytes: int64(len(owned)),
			ownershipDrainExpired: attempt >= 16,
		})
		if !errors.Is(err, errProposalQuiesce) {
			break
		}
		timer := time.NewTimer(2 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			// Nothing was admitted: the drain wait latched user data off and
			// this caller is leaving. Release the latch so a cancelled
			// transition cannot leave the source refusing user data.
			owner.submitOwnershipQuiesceRelease(ctx, fence)
			return context.Cause(ctx)
		case <-timer.C:
		}
	}
	if err != nil && !errors.Is(err, ErrOutcomeUnknown) {
		// A definite refusal releases any latch this call set and no accepted
		// proposal backs; the owner keeps a latch an in-flight proposal owns.
		owner.submitOwnershipQuiesceRelease(ctx, fence)
	}
	if err != nil && context.Cause(ctx) != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return err
}

// ProposeSchemaTransition admits one canonical schema transition through the
// serialized Owner lane. A nil result means the exact authenticated bytes
// entered the bounded Host queue, not that they applied. The caller settles
// uncertainty by observing the target generation and apply contract before
// publishing the prepared catalog.
func (owner *Owner) ProposeSchemaTransition(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) error {
	if owner == nil || ctx == nil || len(command) == 0 ||
		len(command) > replicatedstate.MaxSchemaTransitionBytes {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	owned := make([]byte, len(command))
	copy(owned, command)
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestSchemaTransition, group: fence.Group, fence: fence,
		data: owned, bytes: int64(len(owned)),
	})
	if err != nil && context.Cause(ctx) != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return err
}

// ObserveSchemaTransition settles the exact replicated schema command without
// changing admissions or SQL handles. Callers use this boundary before the
// catalog CAS; the later quiesce repeats the observation defensively.
func (owner *Owner) ObserveSchemaTransition(
	ctx context.Context,
	group raftmember.GroupKey,
	command []byte,
) (bool, error) {
	if owner == nil || ctx == nil || group == (raftmember.GroupKey{}) || len(command) == 0 ||
		len(command) > replicatedstate.MaxSchemaTransitionBytes {
		return false, ErrInvalidOwner
	}
	owned := make([]byte, len(command))
	copy(owned, command)
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestObserveSchemaTransition, group: group, data: owned,
		bytes: int64(len(owned)),
	})
	return reply.committed, err
}

// QuiesceSchemaGeneration fences new reads and proposals after the ordered
// schema transition has settled, drains every escaped read pin, and releases
// only this group's SQL generation while retaining its live Raft member.
// Once admitted, it waits for the owner to finish even if ctx is canceled.
func (owner *Owner) QuiesceSchemaGeneration(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) error {
	if owner == nil || ctx == nil || len(command) == 0 ||
		len(command) > replicatedstate.MaxSchemaTransitionBytes {
		return ErrInvalidOwner
	}
	owned := append([]byte(nil), command...)
	return owner.enqueueDefinite(ctx, ownerRequest{
		kind: requestQuiesceSchemaGeneration, group: fence.Group, fence: fence,
		data: owned, bytes: int64(len(owned)),
	})
}

// QuiesceCommittedSchemaGeneration uses the exact applied schema envelope as
// local generation authority. Unlike a serving Probe, it never asks the
// intentionally fenced source state machine for a post-transition snapshot.
// Once admitted, it waits for the owner to finish even if ctx is canceled.
func (owner *Owner) QuiesceCommittedSchemaGeneration(
	ctx context.Context, group raftmember.GroupKey, command []byte,
) error {
	if owner == nil || ctx == nil || group == (raftmember.GroupKey{}) || len(command) == 0 ||
		len(command) > replicatedstate.MaxSchemaTransitionBytes {
		return ErrInvalidOwner
	}
	owned := append([]byte(nil), command...)
	return owner.enqueueDefinite(ctx, ownerRequest{
		kind: requestQuiesceSchemaGeneration, group: group, data: owned,
		bytes: int64(len(owned)),
	})
}

func (owner *Owner) FenceCommittedSchemaGeneration(
	ctx context.Context, group raftmember.GroupKey, command []byte,
) error {
	if owner == nil || ctx == nil || group == (raftmember.GroupKey{}) || len(command) == 0 ||
		len(command) > replicatedstate.MaxSchemaTransitionBytes {
		return ErrInvalidOwner
	}
	owned := append([]byte(nil), command...)
	_, err := owner.enqueue(ctx, ownerRequest{kind: requestFenceCommittedSchemaGeneration,
		group: group, data: owned, bytes: int64(len(owned))})
	return err
}

// InstallSchemaGeneration publishes target SQL handles into one already
// quiesced group. Success resumes the same Raft member with a new serving
// generation; failure transfers no ownership and leaves the group fenced.
// Cancellation is honored before admission. Once admitted, this waits for the
// owner's definite result so the caller cannot close handles adopted later.
func (owner *Owner) InstallSchemaGeneration(
	ctx context.Context,
	group raftmember.GroupKey,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	if owner == nil || ctx == nil || group == (raftmember.GroupKey{}) ||
		database == nil || apply == nil {
		return ErrInvalidOwner
	}
	return owner.enqueueDefinite(ctx, ownerRequest{
		kind: requestInstallSchemaGeneration, group: group,
		database: database, apply: apply, schemaSQL: expectedSQL, schemaApply: expectedApply,
	})
}

// RetireReplicaSource permanently fences the local member before removing its
// quiescent Runtime through the sole Host owner. ErrGroupBusy is retryable; the
// serving fence remains latched while the lane drains. ErrGroupNotFound is
// settled only by a caller that durably journaled verified authorization for
// this exact request before closing the source.
func (owner *Owner) RetireReplicaSource(
	ctx context.Context,
	request ReplicaRetirementRequest,
) error {
	if owner == nil || ctx == nil || request.Operation == ([32]byte{}) ||
		request.Step == ([32]byte{}) || request.SourceMember == 0 ||
		request.TargetMember == 0 || request.SourceMember == request.TargetMember {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	var proof *ReplicaRetirementProof
	if request.Proof != nil {
		copied := *request.Proof
		proof = &copied
	}
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestReplicaRetirement, group: request.Fence.Group, fence: request.Fence,
		operation: request.Operation, step: request.Step, sourceMember: request.SourceMember,
		targetMember: request.TargetMember, retirementProof: proof, retirementAuthorized: request.Authorized,
	})
	if err != nil && context.Cause(ctx) != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return err
}

// Status reads detached Raft status through the serialized lane.
func (owner *Owner) Probe(ctx context.Context, group raftmember.GroupKey) (ServingState, error) {
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestStatus, group: group,
	})
	return reply.state, err
}

// ObserveReplica collects the applied membership, local durable state, leader
// status, transfer fields, and target replication progress in one serialized
// Host turn. A follower returns ProgressFound=false because it has no
// authoritative leader progress tracker.
func (owner *Owner) ObserveReplica(
	ctx context.Context,
	group raftmember.GroupKey,
	targetMember uint64,
) (ReplicaObservation, error) {
	if ctx == nil || targetMember == 0 {
		return ReplicaObservation{}, ErrInvalidOwner
	}
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestReplicaObservation, group: group, targetMember: targetMember,
	})
	return reply.observation, err
}

// ObserveReplicaHealth collects the detached Raft liveness fields and durable
// publication fence in one serialized Host turn. It never acquires a full
// state or snapshot artifact cut.
func (owner *Owner) ObserveReplicaHealth(
	ctx context.Context,
	group raftmember.GroupKey,
	targetMember uint64,
) (ReplicaHealthObservation, error) {
	if ctx == nil || group == (raftmember.GroupKey{}) || targetMember == 0 {
		return ReplicaHealthObservation{}, ErrInvalidOwner
	}
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestReplicaHealthObservation, group: group, targetMember: targetMember,
	})
	return reply.health, err
}

func validReplicaHealthObservation(
	group raftmember.GroupKey,
	identity raftmember.RuntimeIdentity,
	status raftmember.RuntimeStatus,
	publication raftmodel.Publication,
	fence replicatedstate.SnapshotFence,
) bool {
	return identity.Group == group && identity.MemberID != 0 &&
		status.MemberID == identity.MemberID && status.MemberID != 0 &&
		status.LeaderID != 0 && status.Term != 0 && status.Commit != 0 &&
		status.Applied != 0 && status.Applied <= status.Commit &&
		status.RaftState <= raft.StatePreCandidate &&
		publication.Applied != 0 && publication.ConfState != nil &&
		publication.Applied == status.Applied &&
		publication.Applied == fence.Applied &&
		publication.ReplicaSetVersion != 0 &&
		publication.ReplicaSetVersion == fence.ReplicaSetVersion &&
		publication.DataChainDigest == fence.DataChainDigest
}

func stateMatchesReplicaGroup(state replicatedstate.State, group raftmember.GroupKey) bool {
	return [16]byte(state.Binding.ClusterID) == group.ClusterID &&
		[16]byte(state.Binding.ClusterIncarnation) == group.ClusterIncarnation &&
		state.Binding.TopologyRecoveryEpoch == group.TopologyRecoveryEpoch &&
		[16]byte(state.Binding.ShardIncarnation) == group.ShardIncarnation &&
		[16]byte(state.Binding.GroupID) == group.GroupID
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
