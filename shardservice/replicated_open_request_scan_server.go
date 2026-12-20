package shardservice

import (
	"context"

	"github.com/thesyncim/vibedb/internal/raftservice"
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
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	owner, ok := server.owner.(replicatedOpenRequestScanOwner)
	if !ok {
		return &ReplicatedResponse{Kind: ReplicatedRefusal,
			Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
	}
	wireScan := request.OpenRequestScan
	result, readLease, readErr := owner.ScanOpenRequests(ctx, raftservice.OpenRequestScanRequest{
		Fence:      replicatedServingFence(request.Fence),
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
		response := ensureReplicatedResponse(dst)
		*response = ReplicatedResponse{
			Kind: ReplicatedOpenRequestScanResult, HasState: true, State: wireState,
			ReadApplied: result.Applied, Value: value, readLease: readLease,
		}
		return finishRecoveryRead(response, encodeErr == nil && result.Applied >= wireScan.MinimumApplied &&
			len(result.Requests) <= int(wireScan.Limit))
	}
	return server.recoveryReadFailure(ctx, request, wireState, readErr, dst)
}
