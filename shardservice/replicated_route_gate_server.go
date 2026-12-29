package shardservice

import (
	"context"

	"github.com/thesyncim/vibedb/internal/raftservice"
)

func (server *ReplicatedServer) readRouteGate(ctx context.Context, request *ReplicatedRequest, wireState ReplicatedMemberState, authorize raftservice.ProposalAuthorization, dst *ReplicatedResponse) *ReplicatedResponse {
	result, readLease, readErr := server.owner.ReadRouteGate(ctx,
		raftservice.RouteGateReadRequest{
			Fence:          request.Fence.servingFence(),
			Capability:     request.Capability,
			MinimumApplied: request.MinimumApplied,
			Authorize:      authorize,
		})
	if readErr != nil && readLease != nil {
		readLease.Release()
		readLease = nil
	}
	if readErr == nil {
		value, encodeErr := AppendReplicatedRouteGateReadValue(nil, result.Status)
		return finishReplicatedReadInto(dst, ReplicatedRouteGateReadResult, request.Fence,
			result.State, result.Applied, value, readLease,
			encodeErr == nil && result.Applied >= request.MinimumApplied)
	}
	if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
		wireState = replicatedWireState(refreshed)
	}
	kind, refusal := classifyReadError(readErr, true)
	return &ReplicatedResponse{Kind: kind, Refusal: refusal, HasState: true, State: wireState}
}
