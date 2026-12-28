package raftservice

import (
	"context"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// ExecutionPinScanSource exposes only the bounded active execution-pin scan.
// It is asserted on the same recovery source as ExecutionPinSource so the
// point-read surface and its fakes stay unchanged.
type ExecutionPinScanSource interface {
	ScanActiveExecutionPins(
		executionpin.ID,
		executionpin.PinID,
		int,
		uint64,
	) (replicatedstate.ExecutionPinScanResult, error)
}

// ExecutionPinScanRequest pages the active pins whose ledger home is the
// serving group. After is the exclusive PinID cursor; zero starts the scan.
type ExecutionPinScanRequest struct {
	Fence          ServingFence
	Capability     serviceauthz.Capability
	After          executionpin.PinID
	Limit          int
	MinimumApplied uint64
	Authorize      ProposalAuthorization
}

type ExecutionPinScanResult struct {
	Applied uint64
	Records []executionpin.Record
	Next    executionpin.PinID
	State   ServingState
}

// executionPinScanResponseCharge covers the detached records and the encoded
// response frame for the requested page.
func executionPinScanResponseCharge(limit int) (int64, bool) {
	if limit <= 0 || limit > replicatedstate.MaxExecutionPinActiveScanRows {
		return 0, false
	}
	encoded, ok := pointReadResponseCharge(limit*executionpin.RecordBytes + 64)
	if !ok {
		return 0, false
	}
	return encoded + int64(limit)*int64(executionpin.RecordBytes), true
}

// ScanExecutionPins serves one bounded page of the active execution-pin
// index after the same leader-only quorum ReadIndex barrier as
// ReadExecutionPin. It is a transaction-recovery read: the caller discovers
// requests whose pins are still active, and only the ledger and pin authority
// paths can act on them.
func (owner *Owner) ScanExecutionPins(
	ctx context.Context,
	request ExecutionPinScanRequest,
) (ExecutionPinScanResult, ExecutionPinReadLease, error) {
	if owner == nil || ctx == nil || request.MinimumApplied == 0 {
		return ExecutionPinScanResult{}, nil, ErrInvalidOwner
	}
	if request.Capability != serviceauthz.CapabilityTransactionRecovery {
		return ExecutionPinScanResult{}, nil, ErrTransactionRecoveryUnauthorized
	}
	responseCharge, ok := executionPinScanResponseCharge(request.Limit)
	if !ok {
		return ExecutionPinScanResult{}, nil, ErrInvalidOwner
	}
	var read controlRead
	defer read.finish(owner)
	if err := read.begin(ctx, owner, requestReadExecutionPin, request.Fence,
		request.MinimumApplied, request.Authorize, responseCharge); err != nil {
		return ExecutionPinScanResult{}, nil, err
	}
	source, ok := read.executionPin.(ExecutionPinScanSource)
	if !ok {
		return ExecutionPinScanResult{}, nil, ErrServingFence
	}
	group := executionpin.ID(request.Fence.Group.GroupID)
	value, err := source.ScanActiveExecutionPins(
		group, request.After, request.Limit, read.minimumApplied,
	)
	if err != nil {
		return ExecutionPinScanResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < read.minimumApplied ||
		!replicatedstate.ValidExecutionPinScanPage(
			group, request.After, request.Limit, value.Records, value.Next,
		) {
		return ExecutionPinScanResult{}, nil, ErrServingFence
	}
	return ExecutionPinScanResult{
		Applied: value.Fence.Applied, Records: value.Records[:len(value.Records):len(value.Records)],
		Next: value.Next, State: read.state,
	}, read.lease(owner), nil
}

func (owners *ExecutionOwners) ScanExecutionPins(
	ctx context.Context,
	request ExecutionPinScanRequest,
) (ExecutionPinScanResult, ExecutionPinReadLease, error) {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return ExecutionPinScanResult{}, nil, err
	}
	return owner.ScanExecutionPins(ctx, request)
}
