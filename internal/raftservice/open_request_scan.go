package raftservice

import (
	"context"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// OpenRequestScanSource exposes only the bounded open-request index scan. It
// is asserted on the same recovery source as RequestLedgerSource so the
// point-read surface and its fakes stay unchanged.
type OpenRequestScanSource interface {
	ScanOpenRequestHeads(
		requestledger.Digest,
		requestledger.RequestKey,
		int,
		uint64,
	) (replicatedstate.OpenRequestScanResult, error)
}

// OpenRequestScanRequest pages the open request heads of the serving
// ledger group. RangeIdentity must equal the group's immutable ledger range
// identity. After is the exclusive cursor; the zero key starts the scan.
type OpenRequestScanRequest struct {
	Fence          ServingFence
	Capability     serviceauthz.Capability
	RangeIdentity  requestledger.Digest
	After          requestledger.RequestKey
	Limit          int
	MinimumApplied uint64
	Authorize      ProposalAuthorization
}

type OpenRequestScanResult struct {
	Applied  uint64
	Requests []requestledger.OpenRequest
	Next     requestledger.RequestKey
	State    ServingState
}

func scanResponseCharge(limit, maxRows, rowBytes, header int) (int64, bool) {
	if limit <= 0 || limit > maxRows {
		return 0, false
	}
	encoded, ok := pointReadResponseCharge(limit*rowBytes + header)
	if !ok {
		return 0, false
	}
	return encoded + int64(limit)*int64(rowBytes), true
}

// openRequestScanResponseCharge covers the detached entries and the encoded
// response frame for the requested page.
func openRequestScanResponseCharge(limit int) (int64, bool) {
	return scanResponseCharge(limit, replicatedstate.MaxOpenRequestScanRows, requestledger.OpenRequestBytes, 128)
}

// ScanOpenRequests serves one bounded page of the ledger group's open-request
// index after the same leader-only quorum ReadIndex barrier as
// ReadRequestLedger. It is a transaction-recovery read: the caller discovers
// requests whose heads are still open, and only the ledger and pin authority
// paths can act on them.
func (owner *Owner) ScanOpenRequests(
	ctx context.Context,
	request OpenRequestScanRequest,
) (OpenRequestScanResult, RequestLedgerReadLease, error) {
	if owner == nil || ctx == nil || request.MinimumApplied == 0 ||
		request.RangeIdentity == (requestledger.Digest{}) ||
		request.After != (requestledger.RequestKey{}) && !request.After.Valid() {
		return OpenRequestScanResult{}, nil, ErrInvalidOwner
	}
	if request.Capability != serviceauthz.CapabilityTransactionRecovery {
		return OpenRequestScanResult{}, nil, ErrTransactionRecoveryUnauthorized
	}
	responseCharge, ok := openRequestScanResponseCharge(request.Limit)
	if !ok {
		return OpenRequestScanResult{}, nil, ErrInvalidOwner
	}
	var read controlRead
	defer read.finish(owner)
	if err := read.begin(ctx, owner, requestReadRequestLedger, request.Fence,
		request.MinimumApplied, request.Authorize, responseCharge); err != nil {
		return OpenRequestScanResult{}, nil, err
	}
	source, ok := read.requestLedger.(OpenRequestScanSource)
	if !ok {
		return OpenRequestScanResult{}, nil, ErrServingFence
	}
	value, err := source.ScanOpenRequestHeads(
		request.RangeIdentity, request.After, request.Limit, read.minimumApplied,
	)
	if err != nil {
		return OpenRequestScanResult{}, nil, err
	}
	if !pointReadFenceMatches(value.Fence, request.Fence) ||
		value.Fence.Applied < read.minimumApplied ||
		!replicatedstate.ValidOpenRequestScanPage(
			request.After, request.Limit, value.Requests, value.Next,
		) {
		return OpenRequestScanResult{}, nil, ErrServingFence
	}
	return OpenRequestScanResult{
		Applied: value.Fence.Applied, Requests: value.Requests[:len(value.Requests):len(value.Requests)],
		Next: value.Next, State: read.state,
	}, read.lease(owner), nil
}

func (owners *ExecutionOwners) ScanOpenRequests(
	ctx context.Context,
	request OpenRequestScanRequest,
) (OpenRequestScanResult, RequestLedgerReadLease, error) {
	return routeLease(owners, request.Fence.Group, func(owner *Owner) (OpenRequestScanResult, RequestLedgerReadLease, error) {
		return owner.ScanOpenRequests(ctx, request)
	})
}
