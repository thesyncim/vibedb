package shardservice

import (
	"context"

	"github.com/thesyncim/vibedb/internal/raftservice"
)

type replicatedExecutionPinScanOwner interface {
	ScanExecutionPins(
		context.Context,
		raftservice.ExecutionPinScanRequest,
	) (raftservice.ExecutionPinScanResult, raftservice.ExecutionPinReadLease, error)
}

var (
	_ replicatedExecutionPinScanOwner = (*raftservice.ExecutionOwners)(nil)
	_ replicatedExecutionPinScanOwner = (*raftservice.Owner)(nil)
)

func serveRecoveryScan[Owner any, Lease interface{ Release() }](
	server *ReplicatedServer,
	ctx context.Context,
	request *ReplicatedRequest,
	wireState ReplicatedMemberState,
	kind ReplicatedResponseKind,
	dst *ReplicatedResponse,
	run func(Owner) (raftservice.ServingState, uint64, []byte, Lease, bool, error),
) *ReplicatedResponse {
	owner, ok := server.owner.(Owner)
	if !ok {
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	state, applied, value, readLease, withinBounds, readErr := run(owner)
	if readErr != nil {
		if any(readLease) != nil {
			readLease.Release()
		}
		return server.recoveryReadFailure(ctx, request, wireState, readErr, dst)
	}
	return finishReplicatedReadInto(dst, kind, request.Fence, state, applied, value, readLease, withinBounds)
}

func (server *ReplicatedServer) scanExecutionPins(
	ctx context.Context,
	request *ReplicatedRequest,
	wireState ReplicatedMemberState,
	authorize raftservice.ProposalAuthorization,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	wireScan := request.ExecutionPinScan
	return serveRecoveryScan(server, ctx, request, wireState, ReplicatedExecutionPinScanResult, dst,
		func(owner replicatedExecutionPinScanOwner) (raftservice.ServingState, uint64, []byte, raftservice.ExecutionPinReadLease, bool, error) {
			result, readLease, readErr := owner.ScanExecutionPins(ctx, raftservice.ExecutionPinScanRequest{
				Fence:      request.Fence.servingFence(),
				Capability: request.Capability, After: wireScan.After, Limit: int(wireScan.Limit),
				MinimumApplied: wireScan.MinimumApplied, Authorize: authorize,
			})
			if readErr != nil {
				return raftservice.ServingState{}, 0, nil, readLease, false, readErr
			}
			value, encodeErr := AppendReplicatedExecutionPinScanValue(nil,
				ReplicatedExecutionPinScanValue{Records: result.Records, Next: result.Next})
			return result.State, result.Applied, value, readLease,
				encodeErr == nil && result.Applied >= wireScan.MinimumApplied &&
					len(result.Records) <= int(wireScan.Limit), nil
		})
}
