package raftservice

import (
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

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

// sharedReadBarrier freezes eligibility before ReadIndex is invoked. Only
// requests published at or before cutoff can share this proof. A matching
// serving generation alone says nothing about when a read was invoked.
type sharedReadBarrier struct {
	context    [16]byte
	generation *ownerGeneration
	cutoff     uint64
	term       uint64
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
