package raftservice

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// proposalDelivery closes the cancellation race between a request goroutine
// and the serialized Owner. Exactly one side wins waiter ownership.
type proposalDelivery struct {
	state atomic.Uint32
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

var returnDocsBufPool = memlife.NewPool[returnDocsPoolBuf](nil, nil)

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
