package shardservice

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
)

// replicatedReadBarrierOwner is the leader half of a ReadFollower read.
type replicatedReadBarrierOwner interface {
	ReadLinearizableBarrier(context.Context, raftservice.LinearizableBarrierRequest) (raftservice.LinearizableBarrierResult, error)
}

// readLinearizableBarrier answers ReplicatedReadBarrier with the leader's
// serialized read floor and no data. The floor is at least the commit index
// when the barrier was invoked, so any replica of this group that has applied
// it holds every write acknowledged before the caller's read began. It is
// valid only for that read; callers must not reuse it for a later one. The
// StaleDemand variant additionally has the leader append one clock tick.
func (server *ReplicatedServer) readLinearizableBarrier(
	ctx context.Context, request *ReplicatedRequest, wireState ReplicatedMemberState,
	authorize raftservice.ProposalAuthorization, dst *ReplicatedResponse,
) *ReplicatedResponse {
	owner, ok := server.owner.(replicatedReadBarrierOwner)
	if !ok {
		return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
	}
	result, err := owner.ReadLinearizableBarrier(ctx, raftservice.LinearizableBarrierRequest{
		Fence:           replicatedServingFence(request.Fence),
		Capability:      request.Capability,
		Authorize:       authorize,
		StaleReadDemand: request.Operation == ReplicatedReadBarrierStaleDemand,
	})
	if err == nil {
		// The owner admitted the barrier under exactly this fence. The floor is
		// a committed index, so raising a stale commit watermark to it is
		// monotonic evidence, never a claim about apply.
		wireState = replicatedWireState(result.State)
		wireState.Fence = request.Fence
		if wireState.Commit < result.MinimumApplied {
			wireState.Commit = result.MinimumApplied
		}
		response := ensureReplicatedResponse(dst)
		*response = ReplicatedResponse{Kind: ReplicatedReadBarrierResult, HasState: true,
			State: wireState, ReadApplied: result.MinimumApplied}
		if validReplicatedResponse(response) {
			return response
		}
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
		wireState = replicatedWireState(refreshed)
	}
	if !validReplicatedMemberState(wireState) {
		return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
	}
	switch {
	case errors.Is(err, raftmodel.ErrNotLeader), errors.Is(err, raftmodel.ErrReadLeadershipLost):
		return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrServingFence):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrIngressFull), errors.Is(err, raftservice.ErrPendingReadsFull):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
	default:
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
}
