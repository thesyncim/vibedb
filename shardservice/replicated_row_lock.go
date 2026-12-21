package shardservice

import (
	"context"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// handleReplicatedRowLock executes ReplicatedRowLock (Op-18) on the shard leader.
// Acquire and Verify establish leader linearizability via ReadLinearizableBarrier
// (when supported by server.owner) before consulting server.rowLocks so a
// partitioned stale leader can never grant or certify row locks.
func (server *ReplicatedServer) handleReplicatedRowLock(
	ctx context.Context,
	request *ReplicatedRequest,
	wireState ReplicatedMemberState,
	authorize raftservice.ProposalAuthorization,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	if server == nil || server.owner == nil || server.rowLocks == nil {
		return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
	}
	var keyBuf [16]ReplicatedRowLockKey
	lockReq, decErr := OpenReplicatedRowLockRequestInto(request.RowLock, keyBuf[:0])
	if decErr != nil {
		return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
	}

	var (
		readApplied uint64
		term        uint64
	)

	needBarrier := lockReq.Action == RowLockActionAcquire || lockReq.Action == RowLockActionVerify
	if barrierOwner, ok := server.owner.(replicatedReadBarrierOwner); ok && needBarrier {
		// ReplicatedServer has already authorized request.Capability (DataRead or
		// DataWrite); ReadLinearizableBarrier expects CapabilityDataRead for the
		// underlying ReadIndex quorum fence.
		barrierRes, barrierErr := barrierOwner.ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
			Fence:      replicatedServingFence(request.Fence),
			Capability: serviceauthz.CapabilityDataRead,
			Authorize:  authorize,
		})
		if barrierErr != nil {
			probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			if refreshed, refreshErr := server.owner.Probe(probeCtx, request.Fence.Group); refreshErr == nil {
				wireState = replicatedWireState(refreshed)
				if refreshed.Status.Term > request.Fence.Term {
					server.rowLocks.DropBelowTerm(request.Fence.Group, refreshed.Status.Term)
				}
			}
			cancel()
			if !validReplicatedMemberState(wireState) {
				return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
			}
			switch {
			case errors.Is(barrierErr, raftmodel.ErrNotLeader), errors.Is(barrierErr, raftmodel.ErrReadLeadershipLost):
				return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
			case errors.Is(barrierErr, raftservice.ErrServingFence):
				return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
			case errors.Is(barrierErr, raftservice.ErrIngressFull), errors.Is(barrierErr, raftservice.ErrPendingReadsFull):
				return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
			default:
				return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
			}
		}
		wireState = replicatedWireState(barrierRes.State)
		wireState.Fence = request.Fence
		if wireState.Commit < barrierRes.MinimumApplied {
			wireState.Commit = barrierRes.MinimumApplied
		}
		readApplied = barrierRes.MinimumApplied
		if readApplied == 0 {
			readApplied = 1
			if wireState.Commit < 1 {
				wireState.Commit = 1
			}
		}
		term = request.Fence.Term
	} else {
		state, probeErr := server.owner.Probe(ctx, request.Fence.Group)
		if probeErr != nil {
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
		}
		wireState = replicatedWireState(state)
		if authorize != nil && !authorize(state) {
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		if state.Status.Term > request.Fence.Term {
			server.rowLocks.DropBelowTerm(request.Fence.Group, state.Status.Term)
		}
		if state.Status.LeaderID != state.Identity.MemberID || state.Identity.MemberID != request.Fence.MemberID {
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		}
		if state.Identity.AllocationGeneration != request.Fence.AllocationGeneration ||
			state.Identity.StoreID != request.Fence.StoreID ||
			state.Identity.NodeIncarnation != request.Fence.NodeIncarnation ||
			state.Status.Term != request.Fence.Term ||
			state.Command != request.Fence.Command {
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
		}
		readApplied = state.Status.Commit
		if readApplied == 0 {
			readApplied = 1
			if wireState.Commit < 1 {
				wireState.Commit = 1
			}
		}
		term = state.Status.Term
	}

	var (
		resVal ReplicatedRowLockResultValue
		opErr  error
	)
	switch lockReq.Action {
	case RowLockActionAcquire:
		resVal, opErr = server.rowLocks.Acquire(ctx, request.Fence.Group, term, lockReq)
	case RowLockActionRelease:
		resVal, opErr = server.rowLocks.Release(request.Fence.Group, term, lockReq.OwnerID, lockReq.Keys)
	case RowLockActionRenew:
		resVal, opErr = server.rowLocks.Renew(request.Fence.Group, term, lockReq.OwnerID, lockReq.LeaseTTLMs)
	case RowLockActionVerify:
		resVal, opErr = server.rowLocks.Verify(request.Fence.Group, term, lockReq.OwnerID, lockReq.Keys)
	default:
		return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}

	if opErr != nil {
		if errors.Is(opErr, ErrRowLockStaleTerm) {
			probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			if refreshed, refreshErr := server.owner.Probe(probeCtx, request.Fence.Group); refreshErr == nil {
				wireState = replicatedWireState(refreshed)
			}
			cancel()
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: validReplicatedMemberState(wireState), State: wireState}
		}
		switch {
		case errors.Is(opErr, ErrRowLockDeadlock):
			return withRowLockHolder(&ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeadlock, HasState: true, State: wireState}, opErr)
		case errors.Is(opErr, ErrRowLocked),
			(lockReq.Action == RowLockActionAcquire && errors.Is(opErr, context.DeadlineExceeded)):
			return withRowLockHolder(&ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalRowLocked, HasState: true, State: wireState}, opErr)
		case errors.Is(opErr, ErrRowLockLimit):
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
		default:
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
	}

	encoded, encErr := AppendReplicatedRowLockResultValue(nil, resVal)
	if encErr != nil {
		return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{
		Kind:        ReplicatedRowLockResult,
		HasState:    true,
		State:       wireState,
		ReadApplied: readApplied,
		Value:       encoded,
	}
	if validReplicatedResponse(response) {
		return response
	}
	return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
}

// withRowLockHolder names the holder err's refused acquire met on a
// row-lock or deadlock refusal.
func withRowLockHolder(response *ReplicatedResponse, err error) *ReplicatedResponse {
	if holder, tag, ok := RowLockConflictHolder(err); ok {
		response.IntentOwner = holder
		response.LockHolderTag = tag
	}
	return response
}
