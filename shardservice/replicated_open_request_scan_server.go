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

func (server *ReplicatedServer) scanOpenRequests(
	ctx context.Context,
	request *ReplicatedRequest,
	wireState ReplicatedMemberState,
	authorize raftservice.ProposalAuthorization,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	wireScan := request.OpenRequestScan
	return serveRecoveryScan(server, ctx, request, wireState, ReplicatedOpenRequestScanResult, dst,
		func(owner replicatedOpenRequestScanOwner) (raftservice.ServingState, uint64, []byte, raftservice.RequestLedgerReadLease, bool, error) {
			result, readLease, readErr := owner.ScanOpenRequests(ctx, raftservice.OpenRequestScanRequest{
				Fence:      request.Fence.servingFence(),
				Capability: request.Capability, RangeIdentity: wireScan.RangeIdentity, After: wireScan.After, Limit: int(wireScan.Limit),
				MinimumApplied: wireScan.MinimumApplied, Authorize: authorize,
			})
			if readErr != nil {
				return raftservice.ServingState{}, 0, nil, readLease, false, readErr
			}
			value, encodeErr := AppendReplicatedOpenRequestScanValue(nil,
				ReplicatedOpenRequestScanValue{Requests: result.Requests, Next: result.Next})
			return result.State, result.Applied, value, readLease,
				encodeErr == nil && result.Applied >= wireScan.MinimumApplied &&
					len(result.Requests) <= int(wireScan.Limit), nil
		})
}
