package shardservice

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type replicatedOpenRequestScanOwner interface {
	ScanOpenRequests(
		context.Context,
		raftservice.OpenRequestScanRequest,
	) (raftservice.OpenRequestScanResult, raftservice.RequestLedgerReadLease, error)
}

// The production owners must serve the scan; the server otherwise refuses it
// as unavailable.
var (
	_ replicatedOpenRequestScanOwner = (*raftservice.ExecutionOwners)(nil)
	_ replicatedOpenRequestScanOwner = (*raftservice.Owner)(nil)
)

// scanOpenRequests serves one leader-only, ReadIndex-fenced page of the
// serving ledger group's open-request index. Refusal mapping matches the
// request-ledger point read; authorization uses the transaction-recovery
// capability like the sibling transaction recovery read.
func (server *ReplicatedServer) scanOpenRequests(
	ctx context.Context,
	request *ReplicatedRequest,
	wireState ReplicatedMemberState,
	authorize raftservice.ProposalAuthorization,
) *ReplicatedResponse {
	owner, ok := server.owner.(replicatedOpenRequestScanOwner)
	if !ok {
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	wireScan := request.OpenRequestScan
	result, readLease, readErr := owner.ScanOpenRequests(ctx, raftservice.OpenRequestScanRequest{
		Fence: raftservice.ServingFence{
			Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
			Command: request.Fence.Command, MemberID: request.Fence.MemberID,
			StoreID: request.Fence.StoreID, NodeIncarnation: request.Fence.NodeIncarnation,
			Term: request.Fence.Term,
		},
		Capability: request.Capability, RangeIdentity: wireScan.RangeIdentity, After: wireScan.After, Limit: int(wireScan.Limit),
		MinimumApplied: wireScan.MinimumApplied, Authorize: authorize,
	})
	if readErr != nil && readLease != nil {
		readLease.Release()
		readLease = nil
	}
	if readErr == nil {
		wireState = replicatedWireState(result.State)
		wireState = replicatedReadState(wireState, request.Fence, result.Applied)
		value, encodeErr := AppendReplicatedOpenRequestScanValue(nil,
			ReplicatedOpenRequestScanValue{Requests: result.Requests, Next: result.Next})
		response := &ReplicatedResponse{
			Kind: ReplicatedOpenRequestScanResult, HasState: true, State: wireState,
			ReadApplied: result.Applied, Value: value, readLease: readLease,
		}
		if encodeErr == nil && result.Applied >= wireScan.MinimumApplied &&
			len(result.Requests) <= int(wireScan.Limit) && validReplicatedResponse(response) {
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
	case errors.Is(readErr, replicatedstate.ErrRequestLedgerRead):
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalRequestLedgerReadMalformed, HasState: true, State: wireState}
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
