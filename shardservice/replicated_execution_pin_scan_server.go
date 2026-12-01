package shardservice

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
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
) *ReplicatedResponse {
	owner, ok := server.owner.(replicatedExecutionPinScanOwner)
	if !ok {
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	wireScan := request.ExecutionPinScan
	result, readLease, readErr := owner.ScanExecutionPins(ctx, raftservice.ExecutionPinScanRequest{
		Fence: raftservice.ServingFence{
			Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
			Command: request.Fence.Command, MemberID: request.Fence.MemberID,
			StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
			Term: request.Fence.Term,
		},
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
		response := &ReplicatedResponse{
			Kind: ReplicatedExecutionPinScanResult, HasState: true, State: wireState,
			ReadApplied: result.Applied, Value: value, readLease: readLease,
		}
		if encodeErr == nil && result.Applied >= wireScan.MinimumApplied &&
			len(result.Records) <= int(wireScan.Limit) && validReplicatedResponse(response) {
			return response
		}
		if readLease != nil {
			readLease.Release()
		}
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
		wireState = replicatedWireState(refreshed)
	}
	switch {
	case errors.Is(readErr, raftmodel.ErrNotLeader),
		errors.Is(readErr, raftmodel.ErrReadLeadershipLost):
		return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
	case errors.Is(readErr, raftservice.ErrServingFence):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalStaleFence, HasState: true, State: wireState}
	case errors.Is(readErr, raftservice.ErrServingAuthorization):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	case errors.Is(readErr, replicatedstate.ErrReadBehind):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalReadBehind, HasState: true, State: wireState}
	case errors.Is(readErr, replicatedstate.ErrExecutionPinStateCorrupt):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalExecutionPinReadMalformed, HasState: true, State: wireState}
	case errors.Is(readErr, raftservice.ErrTransactionRecoveryUnauthorized):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnauthorized, HasState: true, State: wireState}
	case errors.Is(readErr, raftservice.ErrIngressFull),
		errors.Is(readErr, raftservice.ErrPendingReadsFull):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalAdmissionBound, HasState: true, State: wireState}
	default:
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
}
