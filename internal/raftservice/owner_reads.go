package raftservice

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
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
	var read controlRead
	defer read.finish(owner)
	if err := read.begin(ctx, owner, requestReadTransaction, request.Fence,
		request.Read.MinimumApplied, request.Authorize, responseCharge); err != nil {
		return TransactionReadResult{}, nil, err
	}
	records := make([]replicatedstate.TransactionRecoveryRecord, 0, maxRecords)
	payload := make([]byte, 0, scratchBytes)
	value, err := read.recovery.TransactionRecoveryReadInto(
		request.Read, records, payload,
	)
	if err != nil {
		return TransactionReadResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < read.minimumApplied ||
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
	return TransactionReadResult{
		Applied: value.Fence.Applied, Complete: value.Complete, Records: value.Records,
		State: read.state,
	}, read.lease(owner), nil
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
	var read controlRead
	defer read.finish(owner)
	if err := read.begin(ctx, owner, requestReadRequestLedger, request.Fence,
		request.Read.MinimumApplied, request.Authorize, responseCharge); err != nil {
		return RequestLedgerReadResult{}, nil, err
	}
	dst := make([]byte, 0, request.Read.MaxBytes)
	value, err := read.requestLedger.RequestLedgerReadInto(request.Read, dst)
	if err != nil {
		return RequestLedgerReadResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < read.minimumApplied ||
		len(value.Value) > int(request.Read.MaxBytes) {
		return RequestLedgerReadResult{}, nil, ErrServingFence
	}
	value.Value = value.Value[:len(value.Value):len(value.Value)]
	return RequestLedgerReadResult{
		Applied: value.Fence.Applied, Found: value.Found,
		AuthoritativeKind: value.AuthoritativeKind, Value: value.Value, State: read.state,
	}, read.lease(owner), nil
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
	var read controlRead
	defer read.finish(owner)
	if err := read.begin(ctx, owner, requestReadExecutionPin, request.Fence,
		request.MinimumApplied, request.Authorize, responseCharge); err != nil {
		return ExecutionPinReadResult{}, nil, err
	}
	value, err := read.executionPin.ExecutionPinRead(request.Pin, read.minimumApplied)
	if err != nil {
		return ExecutionPinReadResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < read.minimumApplied ||
		value.Found && value.Record.PinID != request.Pin {
		return ExecutionPinReadResult{}, nil, ErrServingFence
	}
	return ExecutionPinReadResult{
		Applied: value.Fence.Applied, Found: value.Found, Record: value.Record,
		CommitClock: value.CommitClock, State: read.state,
	}, read.lease(owner), nil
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
