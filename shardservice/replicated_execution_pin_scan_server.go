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

// The production owners must serve the scan; the server otherwise refuses it
// as unavailable.
var (
	_ replicatedExecutionPinScanOwner = (*raftservice.ExecutionOwners)(nil)
	_ replicatedExecutionPinScanOwner = (*raftservice.Owner)(nil)
)

// scanExecutionPins serves one leader-only, ReadIndex-fenced page of the
// serving group's active execution-pin index. Refusal mapping matches the
// execution-pin point read; authorization uses the transaction-recovery
// capability like the sibling transaction recovery read.
func (server *ReplicatedServer) scanExecutionPins(
	ctx context.Context,
	request *ReplicatedRequest,
	wireState ReplicatedMemberState,
	authorize raftservice.ProposalAuthorization,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	owner, ok := server.owner.(replicatedExecutionPinScanOwner)
	if !ok {
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	wireScan := request.ExecutionPinScan
	result, readLease, readErr := owner.ScanExecutionPins(ctx, raftservice.ExecutionPinScanRequest{
		Fence:      replicatedServingFence(request.Fence),
		Capability: request.Capability, After: wireScan.After, Limit: int(wireScan.Limit),
		MinimumApplied: wireScan.MinimumApplied, Authorize: authorize,
	})
	if readErr != nil && readLease != nil {
		readLease.Release()
		readLease = nil
	}
	if readErr == nil {
		wireState = replicatedWireState(result.State)
		wireState = replicatedReadState(wireState, request.Fence, result.Applied)
		value, encodeErr := AppendReplicatedExecutionPinScanValue(nil,
			ReplicatedExecutionPinScanValue{Records: result.Records, Next: result.Next})
		response := ensureReplicatedResponse(dst)
		*response = ReplicatedResponse{
			Kind: ReplicatedExecutionPinScanResult, HasState: true, State: wireState,
			ReadApplied: result.Applied, Value: value, readLease: readLease,
		}
		return finishRecoveryRead(response, encodeErr == nil && result.Applied >= wireScan.MinimumApplied &&
			len(result.Records) <= int(wireScan.Limit))
	}
	return server.recoveryReadFailure(ctx, request, wireState, readErr, dst)
}
