package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

// ReplicatedPointRead selects one explicit consistency contract. A
// linearizable read is leader-only and ReadIndex-fenced. A follower read is
// bounded solely by MinimumApplied and may fall back to any replica that has
// reached that index.
type ReplicatedPointRead struct {
	Relation       replication.RelationID
	Key            []byte
	MinimumApplied uint64
	MaxValueBytes  uint32
	Linearizable   bool
}

type ReplicatedPointResult struct {
	Applied uint64
	Found   bool
	Value   []byte
	State   shardservice.ReplicatedMemberState
	Retries int
}

// replicatedReadEndpointMode keeps the public applied-bounded read contract
// separate from the one private write-preparation lane that deliberately
// targets the authenticated leader without requesting a ReadIndex fence.
type replicatedReadEndpointMode uint8

const (
	replicatedReadEndpointDefault replicatedReadEndpointMode = iota
	replicatedReadEndpointCommittedLeader
)

type ReplicatedRequestLedgerRead struct {
	Key                   requestledger.RequestKey
	ExpectedRangeIdentity requestledger.Digest
	Kind                  replicatedstate.RequestLedgerReadKind
	Ordinal               uint64
	ContentRoot           requestledger.Digest
	MinimumApplied        uint64
	MaxBytes              uint32
}

type ReplicatedRequestLedgerReadResult struct {
	Applied           uint64
	Found             bool
	AuthoritativeKind replicatedstate.RequestLedgerReadKind
	Value             []byte
	State             shardservice.ReplicatedMemberState
	Retries           int
}

type ReplicatedExecutionPinRead struct {
	Pin            executionpin.PinID
	MinimumApplied uint64
}

type ReplicatedExecutionPinReadResult struct {
	Applied uint64
	Found   bool
	Record  executionpin.Record
	// CommitClock is the ledger-home group's replicated commit clock at the
	// read cut; lease expiry is measured on it.
	CommitClock hlc.Timestamp
	State       shardservice.ReplicatedMemberState
	Retries     int
}

// runRecoveryRead keeps discovery, fencing and retries identical for hidden
// rows and scans. Only an operation-specific validated reply can seed hints.
func runRecoveryRead[T any](ctx context.Context, executor *ReplicatedExecutor, route ReplicatedRoute,
	template shardservice.ReplicatedRequest, expected shardservice.ReplicatedResponseKind, minimum uint64,
	decode func(*shardservice.ReplicatedResponse, int) (T, error)) (T, error) {
	var zero T
	req := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
	defer func() {
		*req = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(req)
	}()
	preferred := route.Replicas[0].Member
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		endpoint, state, err := executor.discoverLeader(
			ctx, route, preferred, template.Capability,
		)
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return zero, joined
			}
			preferred = 0
			continue
		}
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, template.Capability, leaderCallRead)
		*req = template
		req.Fence = state.Fence
		response, err := executor.doReplicated(callCtx, endpoint, req)
		watch.finish(err == nil)
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return zero, replicatedResponseRefusal(response)
		}
		if !validReplicatedResponseState(response) || response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			response.State.Fence.MemberID != endpoint.Member ||
			response.State.Fence.Command != route.Command {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
			continue
		}
		switch response.Kind {
		case expected:
			if response.ReadApplied < minimum || response.State.Applied < response.ReadApplied {
				joined = errors.Join(joined, ErrReplicatedRoute)
				continue
			}
			value, err := decode(response, attempt)
			if err != nil {
				joined = errors.Join(joined, err)
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return value, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if terminalRecoveryReadRefusal(template.Operation, response.Refusal) {
				return zero, replicatedResponseRefusal(response)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return zero, err
				}
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
		default:
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
		}
	}
	return zero, errors.Join(ErrReplicatedLeader, joined)
}

func terminalRecoveryReadRefusal(op shardservice.ReplicatedOperation, code shardservice.ReplicatedRefusalCode) bool {
	switch code {
	case shardservice.ReplicatedRefusalStaleFence, shardservice.ReplicatedRefusalReadBehind:
		return true
	case shardservice.ReplicatedRefusalUnauthorized:
		return op == shardservice.ReplicatedExecutionPinScan || op == shardservice.ReplicatedOpenRequestScan
	case shardservice.ReplicatedRefusalReadBufferBound:
		return op == shardservice.ReplicatedRequestLedgerRead
	case shardservice.ReplicatedRefusalExecutionPinReadMalformed:
		return op == shardservice.ReplicatedExecutionPinScan || op == shardservice.ReplicatedExecutionPinRead
	case shardservice.ReplicatedRefusalRequestLedgerReadMalformed:
		return op == shardservice.ReplicatedOpenRequestScan || op == shardservice.ReplicatedRequestLedgerRead
	}
	return false
}

// ReadExecutionPin performs one leader ReadIndex-fenced hidden-row lookup.
// It is the only shipped gateway read that can authorize execution-pin side
// effects; follower observations are intentionally not representable.
func (executor *ReplicatedExecutor) ReadExecutionPin(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedExecutionPinRead,
) (ReplicatedExecutionPinReadResult, error) {
	if executor == nil || executor.client == nil || ctx == nil || !validReplicatedRoute(route) ||
		read.Pin == (executionpin.PinID{}) || read.MinimumApplied == 0 {
		return ReplicatedExecutionPinReadResult{}, ErrReplicatedRoute
	}
	return runRecoveryRead(ctx, executor, route, shardservice.ReplicatedRequest{
		Operation:  shardservice.ReplicatedExecutionPinRead,
		Capability: serviceauthz.CapabilityExecutionPin,
		ExecutionPinRead: shardservice.ReplicatedExecutionPinReadRequest{
			Pin: read.Pin, MinimumApplied: read.MinimumApplied,
		},
	}, shardservice.ReplicatedExecutionPinReadResult, read.MinimumApplied, func(response *shardservice.ReplicatedResponse, attempt int) (ReplicatedExecutionPinReadResult, error) {
		value, openErr := shardservice.OpenReplicatedExecutionPinReadValue(response.Value)
		if openErr != nil || value.Found && value.Record.PinID != read.Pin {
			return ReplicatedExecutionPinReadResult{}, errors.Join(openErr, ErrReplicatedRoute)
		}

		return ReplicatedExecutionPinReadResult{
			Applied: response.ReadApplied, Found: value.Found, Record: value.Record,
			CommitClock: value.CommitClock, State: response.State, Retries: attempt,
		}, nil
	})
}

// ReplicatedExecutionPinScan requests one page of the active execution pins
// homed on a ledger-home group. After is the exclusive cursor; zero starts the
// scan. Limit is at most shardservice.MaxReplicatedExecutionPinScanRows.
type ReplicatedExecutionPinScan struct {
	After          executionpin.PinID
	Limit          uint16
	MinimumApplied uint64
}

// ReplicatedExecutionPinScanResult is one page. Each record's binding carries
// the canonical request key; DurableRequestLedgerKeyFromExecutionPin rebuilds
// the request's ledger key from it. Next is zero when the scan is complete;
// otherwise pass it as the next After.
type ReplicatedExecutionPinScanResult struct {
	Applied uint64
	Records []executionpin.Record
	Next    executionpin.PinID
	State   shardservice.ReplicatedMemberState
	Retries int
}

// ScanExecutionPins pages the active execution-pin index of route's group
// through a leader ReadIndex barrier under the transaction-recovery
// capability. It is read-only and never falls back to a follower.
func (executor *ReplicatedExecutor) ScanExecutionPins(
	ctx context.Context,
	route ReplicatedRoute,
	scan ReplicatedExecutionPinScan,
) (ReplicatedExecutionPinScanResult, error) {
	if executor == nil || executor.client == nil || ctx == nil || !validReplicatedRoute(route) ||
		scan.MinimumApplied == 0 || scan.Limit == 0 ||
		scan.Limit > shardservice.MaxReplicatedExecutionPinScanRows {
		return ReplicatedExecutionPinScanResult{}, ErrReplicatedRoute
	}
	group := executionpin.ID(route.Group.GroupID)
	return runRecoveryRead(ctx, executor, route, shardservice.ReplicatedRequest{
		Operation:  shardservice.ReplicatedExecutionPinScan,
		Capability: serviceauthz.CapabilityTransactionRecovery,
		ExecutionPinScan: shardservice.ReplicatedExecutionPinScanRequest{
			After: scan.After, MinimumApplied: scan.MinimumApplied, Limit: scan.Limit,
		},
	}, shardservice.ReplicatedExecutionPinScanResult, scan.MinimumApplied, func(response *shardservice.ReplicatedResponse, attempt int) (ReplicatedExecutionPinScanResult, error) {
		value, openErr := shardservice.OpenReplicatedExecutionPinScanValue(response.Value)
		if openErr != nil || !replicatedstate.ValidExecutionPinScanPage(
			group, scan.After, int(scan.Limit), value.Records, value.Next,
		) {
			return ReplicatedExecutionPinScanResult{}, errors.Join(openErr, ErrReplicatedRoute)
		}

		return ReplicatedExecutionPinScanResult{
			Applied: response.ReadApplied, Records: value.Records, Next: value.Next,
			State: response.State, Retries: attempt,
		}, nil
	})
}

// ReplicatedOpenRequestScan requests one page of the open request heads on a
// ledger group. RangeIdentity is the group's ledger range identity
// (DurableRequestLedgerHome.Identity). After is the exclusive cursor; the zero
// key starts the scan. Limit is at most
// shardservice.MaxReplicatedOpenRequestScanRows.
type ReplicatedOpenRequestScan struct {
	RangeIdentity  requestledger.Digest
	After          requestledger.RequestKey
	Limit          uint16
	MinimumApplied uint64
}

// ReplicatedOpenRequestScanResult is one page. Each entry carries the
// request's key and request digest, which together are the
// DurableRequestLedgerKey that DurableRequestService.Replay takes. Next is zero
// when the scan is complete; otherwise pass it as the next After.
type ReplicatedOpenRequestScanResult struct {
	Applied  uint64
	Requests []requestledger.OpenRequest
	Next     requestledger.RequestKey
	State    shardservice.ReplicatedMemberState
	Retries  int
}

// DurableRequestLedgerKeyFromOpenRequest rebuilds the ledger key that
// DurableRequestService.Replay takes from one scanned open-request entry.
func DurableRequestLedgerKeyFromOpenRequest(entry requestledger.OpenRequest) (DurableRequestLedgerKey, error) {
	key := DurableRequestLedgerKey{RequestKey: entry.Key, Digest: replication.Digest(entry.RequestDigest)}
	if !entry.Valid() || !validDurableRequestLedgerKey(key) {
		return DurableRequestLedgerKey{}, ErrDurableRequestConflict
	}
	return key, nil
}

// ScanOpenRequests pages the open-request index of route's ledger group
// through a leader ReadIndex barrier under the transaction-recovery
// capability. It is read-only and never falls back to a follower.
func (executor *ReplicatedExecutor) ScanOpenRequests(
	ctx context.Context,
	route ReplicatedRoute,
	scan ReplicatedOpenRequestScan,
) (ReplicatedOpenRequestScanResult, error) {
	if executor == nil || executor.client == nil || ctx == nil || !validReplicatedRoute(route) ||
		scan.MinimumApplied == 0 || scan.Limit == 0 || scan.RangeIdentity == (requestledger.Digest{}) ||
		scan.Limit > shardservice.MaxReplicatedOpenRequestScanRows ||
		scan.After != (requestledger.RequestKey{}) && !scan.After.Valid() {
		return ReplicatedOpenRequestScanResult{}, ErrReplicatedRoute
	}
	return runRecoveryRead(ctx, executor, route, shardservice.ReplicatedRequest{
		Operation:  shardservice.ReplicatedOpenRequestScan,
		Capability: serviceauthz.CapabilityTransactionRecovery,
		OpenRequestScan: shardservice.ReplicatedOpenRequestScanRequest{
			RangeIdentity: scan.RangeIdentity, After: scan.After, MinimumApplied: scan.MinimumApplied, Limit: scan.Limit,
		},
	}, shardservice.ReplicatedOpenRequestScanResult, scan.MinimumApplied, func(response *shardservice.ReplicatedResponse, attempt int) (ReplicatedOpenRequestScanResult, error) {
		value, openErr := shardservice.OpenReplicatedOpenRequestScanValue(response.Value)
		if openErr != nil || !replicatedstate.ValidOpenRequestScanPage(
			scan.After, int(scan.Limit), value.Requests, value.Next,
		) {
			return ReplicatedOpenRequestScanResult{}, errors.Join(openErr, ErrReplicatedRoute)
		}

		return ReplicatedOpenRequestScanResult{
			Applied: response.ReadApplied, Requests: value.Requests, Next: value.Next,
			State: response.State, Retries: attempt,
		}, nil
	})
}

// ValidateExecutionPinFence obtains a fresh leader ReadIndex cut and verifies
// that lease remains the exact current controller certificate at that cut and
// is live on the cut's replicated commit clock. Callers invoke it immediately
// before each externally visible side effect.
func (executor *ReplicatedExecutor) ValidateExecutionPinFence(
	ctx context.Context,
	route ReplicatedRoute,
	lease executionpin.LeaseCertificate,
	minimumApplied uint64,
) (ReplicatedExecutionPinReadResult, error) {
	if !lease.Valid() {
		return ReplicatedExecutionPinReadResult{}, ErrReplicatedRoute
	}
	result, err := executor.ReadExecutionPin(ctx, route, ReplicatedExecutionPinRead{
		Pin: lease.PinID, MinimumApplied: minimumApplied,
	})
	if err != nil {
		return ReplicatedExecutionPinReadResult{}, err
	}
	if !result.Found || executionpin.ValidateSideEffectFence(
		lease, result.Record, result.Applied, result.CommitClock,
	) != nil {
		if result.Found && executionPinLeaseAdvanced(lease, result.Record, result.Applied, result.CommitClock) {
			// The read is returned with the marker so a caller holding the
			// renewal's own proof can admit the renewed lease without
			// reading again; it never admits the stale lease.
			return result, &durableExecutionPinAdvancedError{}
		}
		return ReplicatedExecutionPinReadResult{}, ErrDurableRequestConflict
	}
	return result, nil
}

// This marker is emitted only for the same authenticated acquisition: its
// lease was renewed or recovered, lapsed on the replicated clock, or is due
// for renewal. It permits a fresh admission check, never continuing with the
// stale lease.
type durableExecutionPinAdvancedError struct{}

func (*durableExecutionPinAdvancedError) Error() string {
	return "gateway: execution pin lease advanced before wave admission"
}
func (*durableExecutionPinAdvancedError) Unwrap() error { return ErrDurableRequestConflict }

func executionPinLeaseAdvanced(
	expected executionpin.LeaseCertificate,
	current executionpin.Record,
	applied uint64,
	clock hlc.Timestamp,
) bool {
	actual, ok := current.LeaseCertificate()
	return expected.Valid() && current.Valid() && ok && current.Status == executionpin.StatusActive &&
		current.PrepareTerminalDigest == (executionpin.Digest{}) && actual.PinID == expected.PinID &&
		actual.AcquireCertificateDigest == expected.AcquireCertificateDigest &&
		applied >= actual.Applied && (actual.Revision > expected.Revision ||
		actual == expected && !executionpin.LeaseLive(clock, expected.LeaseExpiry))
}

// ReadRequestLedger performs one leader ReadIndex-fenced, full-key hidden
// ledger read under the dedicated gateway-service capability. The wire cannot
// name the private system relation and an ACK tombstone may authoritatively
// override the requested auxiliary row kind.
func (executor *ReplicatedExecutor) ReadRequestLedger(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedRequestLedgerRead,
) (ReplicatedRequestLedgerReadResult, error) {
	stateRead := replicatedstate.RequestLedgerReadRequest{
		Key: read.Key, ExpectedRangeIdentity: read.ExpectedRangeIdentity,
		Kind: read.Kind, Ordinal: read.Ordinal, ContentRoot: read.ContentRoot,
		MinimumApplied: read.MinimumApplied, MaxBytes: read.MaxBytes,
	}
	if executor == nil || executor.client == nil || ctx == nil || !validReplicatedRoute(route) ||
		replicatedstate.ValidateRequestLedgerReadRequest(stateRead) != nil {
		return ReplicatedRequestLedgerReadResult{}, ErrReplicatedRoute
	}
	return runRecoveryRead(ctx, executor, route, shardservice.ReplicatedRequest{
		Operation:  shardservice.ReplicatedRequestLedgerRead,
		Capability: serviceauthz.CapabilityRequestLedger,
		RequestLedgerRead: shardservice.ReplicatedRequestLedgerReadRequest{
			Key: read.Key, ExpectedRangeIdentity: read.ExpectedRangeIdentity,
			Kind: read.Kind, Ordinal: read.Ordinal, ContentRoot: read.ContentRoot,
			MinimumApplied: read.MinimumApplied, MaxBytes: read.MaxBytes,
		},
	}, shardservice.ReplicatedRequestLedgerReadResult, read.MinimumApplied, func(response *shardservice.ReplicatedResponse, attempt int) (ReplicatedRequestLedgerReadResult, error) {
		opened, openErr := shardservice.OpenReplicatedRequestLedgerReadValue(response.Value)
		if openErr != nil || len(opened.Value) > int(read.MaxBytes) ||
			(opened.Found && opened.AuthoritativeKind != read.Kind &&
				opened.AuthoritativeKind != replicatedstate.RequestLedgerReadAck) {
			return ReplicatedRequestLedgerReadResult{}, errors.Join(openErr, ErrReplicatedRoute)
		}

		return ReplicatedRequestLedgerReadResult{
			Applied: response.ReadApplied, Found: opened.Found,
			AuthoritativeKind: opened.AuthoritativeKind, Value: opened.Value,
			State: response.State, Retries: attempt,
		}, nil
	})
}

type ReplicatedBatchPointRead = replicatedstate.PointRead

// ReplicatedBatchRead is one leader-only, one-ReadIndex positional request.
// MaxResultBytes covers the complete found bitmap, lengths, and raw values.
type ReplicatedBatchRead struct {
	Points         []ReplicatedBatchPointRead
	MinimumApplied uint64
	MaxResultBytes uint32
}

type ReplicatedBatchPointResult struct {
	Applied uint64
	Packed  []byte
	State   shardservice.ReplicatedMemberState
	Retries int
	view    replicatedstate.PointReadBatchValue
}

type ReplicatedBatchPointCursor struct {
	cursor replicatedstate.PointReadBatchCursor
}

func (cursor *ReplicatedBatchPointCursor) Next() ([]byte, bool, bool) {
	if cursor == nil {
		return nil, false, false
	}
	return cursor.cursor.Next()
}

func (result ReplicatedBatchPointResult) Count() int { return result.view.Count() }

func (result ReplicatedBatchPointResult) Lookup(index int) ([]byte, bool, bool) {
	return result.view.Lookup(index)
}

func (result ReplicatedBatchPointResult) Cursor() ReplicatedBatchPointCursor {
	return ReplicatedBatchPointCursor{cursor: result.view.Cursor()}
}

// ReadPointBatch routes one packed multi-relation request through one leader
// ReadIndex. Retries preserve the exact packed bytes and positional ordering.
func (executor *ReplicatedExecutor) ReadPointBatch(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedBatchRead,
) (ReplicatedBatchPointResult, error) {
	if executor == nil || executor.client == nil || ctx == nil ||
		!validReplicatedRoute(route) || len(read.Points) == 0 ||
		read.MinimumApplied == 0 || read.MaxResultBytes == 0 ||
		read.MaxResultBytes > replicatedstate.MaxPointReadBatchBytes {
		return ReplicatedBatchPointResult{}, ErrReplicatedRoute
	}
	route.membershipStable = true
	var packedBuf []byte
	if bufPtr, ok := replicatedBatchReadBufPool.Get().(*[]byte); ok {
		packedBuf = (*bufPtr)[:0]
		defer func() {
			if cap(packedBuf) <= 64<<10 {
				*bufPtr = packedBuf[:0]
				replicatedBatchReadBufPool.Put(bufPtr)
			}
		}()
	}
	packed, err := replicatedstate.AppendPointReadBatch(packedBuf, read.Points)
	if err != nil {
		return ReplicatedBatchPointResult{}, ErrReplicatedRoute
	}
	packedBuf = packed
	req := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
	defer func() {
		*req = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(req)
	}()
	preferred := route.Replicas[0].Member
	var joined error
	overloaded := false
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		overloaded = false
		endpoint, state, discoverErr := executor.discoverLeader(
			ctx, route, preferred, serviceauthz.CapabilityDataRead,
		)
		if discoverErr != nil {
			joined = errors.Join(joined, discoverErr)
			if terminalReplicatedDiscoveryError(discoverErr) {
				return ReplicatedBatchPointResult{}, joined
			}
			preferred = 0
			continue
		}
		*req = shardservice.ReplicatedRequest{
			Operation:  shardservice.ReplicatedReadBatchLeader,
			Capability: serviceauthz.CapabilityDataRead, Fence: state.Fence,
			BatchRead: packed, MinimumApplied: read.MinimumApplied,
			MaxValueBytes: read.MaxResultBytes,
		}
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, serviceauthz.CapabilityDataRead, leaderCallRead)
		response, callErr := executor.doReplicated(callCtx, endpoint, req)
		watch.finish(callErr == nil)
		if callErr != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, callErr)
			preferred = 0
			continue
		}
		if validReplicatedUnavailableWithoutState(response) {
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedBatchPointResult{}, replicatedResponseRefusal(response)
		}
		if !validReplicatedResponseState(response) ||
			response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			response.State.Fence.MemberID != endpoint.Member {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
			continue
		}
		if !replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			executor.leaderHints.invalidate(route, endpoint, state)
			if validReplicatedReadRefusal(response, shardservice.ReplicatedRefusalStaleFence) {
				return ReplicatedBatchPointResult{}, replicatedStaleFenceRefusal(route, response)
			}
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
			continue
		}
		switch response.Kind {
		case shardservice.ReplicatedReadBatchResult:
			view, openErr := replicatedstate.OpenPointReadBatchValue(response.Value)
			if openErr != nil || view.Count() != len(read.Points) ||
				response.Refusal != shardservice.ReplicatedRefusalNone ||
				response.RequestDigest != ([sha256.Size]byte{}) ||
				response.Outcome != (raftserve.Outcome{}) || len(response.Completion) != 0 ||
				response.ReadApplied < read.MinimumApplied ||
				response.State.Applied < response.ReadApplied ||
				len(response.Value) > int(read.MaxResultBytes) {
				joined = errors.Join(joined, ErrReplicatedRoute)
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return ReplicatedBatchPointResult{Applied: response.ReadApplied,
				Packed: response.Value, State: response.State, Retries: attempt, view: view}, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			if !validReplicatedNonterminalResponse(response) {
				joined = errors.Join(joined, ErrReplicatedRoute)
				preferred = 0
				continue
			}
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if !validReplicatedReadRefusal(response, response.Refusal) {
				joined = errors.Join(joined, ErrReplicatedRoute)
				preferred = 0
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalStaleFence {
				executor.leaderHints.invalidate(route, endpoint, state)
				// A command-fence mismatch was handled above and is a
				// definite catalog refusal. The same command fence identifies
				// a member/term incarnation race between discovery and read
				// admission, so refresh the handshake within the bounded
				// attempt budget instead of forcing a catalog refresh.
				joined = errors.Join(joined, replicatedResponseRefusal(response))
				preferred = response.State.LeaderID
				if attempt+1 < executor.maxAttempts {
					if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
						return ReplicatedBatchPointResult{}, errors.Join(ErrReplicatedLeader, err)
					}
				}
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalReadBehind ||
				response.Refusal == shardservice.ReplicatedRefusalReadBufferBound ||
				response.Refusal == shardservice.ReplicatedRefusalReadIntentActive {
				return ReplicatedBatchPointResult{}, replicatedResponseRefusal(response)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				// A reachable leader with full read admission; see readPoint.
				overloaded = true
				joined = errors.Join(joined, replicatedResponseRefusal(response))
				preferred = endpoint.Member
				if attempt+1 < executor.maxAttempts {
					if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
						return ReplicatedBatchPointResult{}, errors.Join(joined, err)
					}
				}
				continue
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
		default:
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
		}
	}
	if overloaded {
		return ReplicatedBatchPointResult{}, newReplicatedReadOverloadError()
	}
	return ReplicatedBatchPointResult{}, errors.Join(ErrReplicatedLeader, joined)
}

func (executor *ReplicatedExecutor) ReadPoint(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedPointRead,
) (ReplicatedPointResult, error) {
	return executor.readPoint(ctx, route, read, serviceauthz.CapabilityDataRead)
}

// ReadTopologyPoint performs the same bounded point-read protocol under the
// distinct topology capability. Catalog bytes never borrow ordinary data-read
// authority merely because they occupy a JSON relation.
func (executor *ReplicatedExecutor) ReadTopologyPoint(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedPointRead,
) (ReplicatedPointResult, error) {
	return executor.readPoint(ctx, route, read, serviceauthz.CapabilityTopology)
}

// readCommittedPoint is private to SQL write preparation. It uses the same
// response validation and applied floor as ReadPoint, but selects the cached
// authenticated leader and emits the existing follower-read operation. The
// caller supplies an apply-time full-row digest guard before admitting the
// resulting mutation.
func (executor *ReplicatedExecutor) readCommittedPoint(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedPointRead,
	capability serviceauthz.Capability,
) (ReplicatedPointResult, error) {
	read.Linearizable = false
	return executor.readPointWithEndpointMode(
		ctx, route, read, capability, replicatedReadEndpointCommittedLeader,
	)
}

func (executor *ReplicatedExecutor) readPoint(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedPointRead,
	capability serviceauthz.Capability,
) (ReplicatedPointResult, error) {
	return executor.readPointWithEndpointMode(
		ctx, route, read, capability, replicatedReadEndpointDefault,
	)
}

func (executor *ReplicatedExecutor) readPointWithEndpointMode(
	ctx context.Context,
	route ReplicatedRoute,
	read ReplicatedPointRead,
	capability serviceauthz.Capability,
	endpointMode replicatedReadEndpointMode,
) (ReplicatedPointResult, error) {
	if executor == nil || executor.client == nil || ctx == nil || !validReplicatedRoute(route) ||
		read.Relation == 0 || read.Relation > replication.MaxRelationID ||
		len(read.Key) == 0 || len(read.Key) > replication.MaxMutationKeyBytes ||
		read.MinimumApplied == 0 || read.MaxValueBytes == 0 ||
		read.MaxValueBytes > replication.MaxMutationValueBytes {
		return ReplicatedPointResult{}, ErrReplicatedRoute
	}
	if capability == serviceauthz.CapabilityDataRead {
		route.membershipStable = true
	}
	preferred := route.Replicas[0].Member
	req := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
	defer func() {
		*req = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(req)
	}()
	var joined error
	overloaded := false
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		overloaded = false
		var endpoint ReplicatedEndpoint
		var state shardservice.ReplicatedMemberState
		var err error
		if endpointMode == replicatedReadEndpointCommittedLeader {
			endpoint, state, err = executor.discoverLeader(ctx, route, preferred, capability)
		} else {
			endpoint, state, err = executor.readEndpoint(ctx, route, preferred, read, capability)
		}
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return ReplicatedPointResult{}, joined
			}
			preferred = 0
			continue
		}
		operation := shardservice.ReplicatedReadFollower
		if read.Linearizable {
			operation = shardservice.ReplicatedReadLeader
		}
		*req = shardservice.ReplicatedRequest{
			Operation: operation, Capability: capability,
			Fence: state.Fence, Relation: read.Relation,
			Key: read.Key, MinimumApplied: read.MinimumApplied, MaxValueBytes: read.MaxValueBytes,
		}
		response, err := executor.doReplicated(ctx, endpoint, req)
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if validReplicatedUnavailableWithoutState(response) {
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedPointResult{}, replicatedResponseRefusal(response)
		}
		if !validReplicatedResponseState(response) ||
			response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			response.State.Fence.MemberID != endpoint.Member {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
			continue
		}
		if !replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			executor.leaderHints.invalidate(route, endpoint, state)
			if validReplicatedReadRefusal(
				response, shardservice.ReplicatedRefusalStaleFence,
			) {
				return ReplicatedPointResult{}, replicatedStaleFenceRefusal(route, response)
			}
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
			continue
		}
		switch response.Kind {
		case shardservice.ReplicatedReadFound, shardservice.ReplicatedReadMissing:
			if response.Refusal != shardservice.ReplicatedRefusalNone ||
				response.RequestDigest != ([sha256.Size]byte{}) ||
				response.Outcome != (raftserve.Outcome{}) || len(response.Completion) != 0 ||
				response.ReadApplied < read.MinimumApplied ||
				response.State.Applied < response.ReadApplied ||
				len(response.Value) > int(read.MaxValueBytes) ||
				(response.Kind == shardservice.ReplicatedReadMissing && len(response.Value) != 0) {
				joined = errors.Join(joined, ErrReplicatedRoute)
				continue
			}
			if read.Linearizable {
				executor.leaderHints.publish(route, endpoint, response.State)
			}
			return ReplicatedPointResult{Applied: response.ReadApplied,
				Found: response.Kind == shardservice.ReplicatedReadFound,
				Value: response.Value, State: response.State, Retries: attempt}, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			if !validReplicatedNonterminalResponse(response) {
				joined = errors.Join(joined, ErrReplicatedRoute)
				preferred = 0
				continue
			}
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if !validReplicatedReadRefusal(response, response.Refusal) {
				joined = errors.Join(joined, ErrReplicatedRoute)
				preferred = 0
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalStaleFence {
				executor.leaderHints.invalidate(route, endpoint, state)
				// A command-fence change was handled above and is a definite
				// catalog refusal. With the same command fence this is only a
				// member/term incarnation race between probe and read admission;
				// refresh the handshake within the caller's bounded attempt budget.
				joined = errors.Join(joined, replicatedResponseRefusal(response))
				if read.Linearizable {
					preferred = response.State.LeaderID
				} else {
					preferred = endpoint.Member
				}
				if attempt+1 < executor.maxAttempts {
					if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
						return ReplicatedPointResult{}, errors.Join(ErrReplicatedLeader, err)
					}
				}
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalReadBehind ||
				response.Refusal == shardservice.ReplicatedRefusalReadBufferBound ||
				response.Refusal == shardservice.ReplicatedRefusalReadIntentActive {
				return ReplicatedPointResult{}, replicatedResponseRefusal(response)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				// The member answered with its current fence: it is reachable
				// and its bounded read admission is full. Retry the same
				// member after a bounded backoff instead of rediscovering a
				// leader that was never lost.
				overloaded = true
				joined = errors.Join(joined, replicatedResponseRefusal(response))
				preferred = endpoint.Member
				if attempt+1 < executor.maxAttempts {
					if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
						return ReplicatedPointResult{}, errors.Join(joined, err)
					}
				}
				continue
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
		default:
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
		}
	}
	if overloaded {
		return ReplicatedPointResult{}, newReplicatedReadOverloadError()
	}
	return ReplicatedPointResult{}, errors.Join(ErrReplicatedLeader, joined)
}

func (executor *ReplicatedExecutor) readEndpoint(
	ctx context.Context,
	route ReplicatedRoute,
	preferred uint64,
	read ReplicatedPointRead,
	capability serviceauthz.Capability,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, error) {
	if read.Linearizable {
		return executor.discoverLeader(ctx, route, preferred, capability)
	}
	// Applied-bounded reads deliberately prefer followers to preserve leader
	// capacity. Every candidate is authenticated by a fresh exact probe.
	var joined error
	for _, endpoint := range route.Replicas {
		response, observedEndpoint, err := executor.probeReplicated(ctx, route, endpoint, capability)
		if err != nil || response == nil || response.Kind != shardservice.ReplicatedHandshake ||
			!validReplicatedResponseState(response) ||
			!validReplicatedNonterminalResponse(response) ||
			response.State.Fence.MemberID != endpoint.Member ||
			response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			!replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			joined = errors.Join(joined, err, ErrReplicatedRoute)
			continue
		}
		if response.State.Applied >= read.MinimumApplied &&
			response.State.Fence.MemberID != response.State.LeaderID {
			return observedEndpoint, response.State, nil
		}
	}
	// A leader is also a valid index-bounded replica.
	return executor.discoverLeader(ctx, route, preferred, capability)
}

// ReplicatedReadOverloadError reports a read that a reachable replica refused
// because its bounded read admission stayed full through every bounded
// retry. Nothing was admitted, so the statement can be retried as is. It
// carries SQLSTATE 53200, the class the node-memory shed refusal uses, and
// unwraps to the AdmissionBound ReplicatedRefusalError.
type ReplicatedReadOverloadError struct {
	refusal ReplicatedRefusalError
}

func newReplicatedReadOverloadError() *ReplicatedReadOverloadError {
	return &ReplicatedReadOverloadError{
		refusal: ReplicatedRefusalError{Code: shardservice.ReplicatedRefusalAdmissionBound},
	}
}

func (e *ReplicatedReadOverloadError) Error() string {
	return "gateway: replicated shard read admission is full; retry the statement"
}

// SQLState is out_of_memory: the refusal is a full memory budget, and the
// same class as nodemem's shed refusal that clients already retry.
func (*ReplicatedReadOverloadError) SQLState() string { return "53200" }

func (e *ReplicatedReadOverloadError) Unwrap() error { return &e.refusal }

// ErrReplicatedFrameBudget is what a ReplicatedRefusalFrameBudget refusal
// unwraps to: the shard's in-flight frame budget could not hold the request,
// which it discarded unparsed. Nothing was admitted, so the request can be
// sent again; it carries SQLSTATE 53200 like the other node-resource refusals.
var ErrReplicatedFrameBudget error = replicatedFrameBudgetError{}

type replicatedFrameBudgetError struct{}

func (replicatedFrameBudgetError) Error() string {
	return "shard in-flight frame budget is full; retry the request"
}

func (replicatedFrameBudgetError) SQLState() string { return "53200" }

func isReplicatedReadOverload(err error) bool {
	var overload *ReplicatedReadOverloadError
	return errors.As(err, &overload)
}

// ReplicatedRefusalError preserves one typed shard refusal.
type ReplicatedRefusalError struct {
	Code    shardservice.ReplicatedRefusalCode
	Outcome raftserve.Outcome
	// IntentOwner names the transaction whose intent refused a read
	// (ReplicatedRefusalReadIntentActive); zero when the shard named none.
	IntentOwner distributedtxn.ID
	// LockHolderTag is the owner tag of the row-lock holder a row-lock or
	// deadlock refusal names in IntentOwner.
	LockHolderTag uint64
}

// replicatedResponseRefusal preserves one refusal response, with the intent
// owner an intent-active refusal names.
func replicatedResponseRefusal(response *shardservice.ReplicatedResponse) *ReplicatedRefusalError {
	return &ReplicatedRefusalError{Code: response.Refusal, IntentOwner: response.IntentOwner,
		LockHolderTag: response.LockHolderTag}
}

// replicatedRowLockHolder returns the holder a row-lock or deadlock refusal
// names, with its owner tag.
func replicatedRowLockHolder(err error) (distributedtxn.ID, uint64, bool) {
	var refusal *ReplicatedRefusalError
	if err == nil || !errors.As(err, &refusal) ||
		refusal.Code != shardservice.ReplicatedRefusalRowLocked &&
			refusal.Code != shardservice.ReplicatedRefusalDeadlock ||
		refusal.IntentOwner == (distributedtxn.ID{}) {
		return distributedtxn.ID{}, 0, false
	}
	return refusal.IntentOwner, refusal.LockHolderTag, true
}

// replicatedIntentOwner returns the transaction whose intent refused the
// read err reports, when the shard named one.
func replicatedIntentOwner(err error) (distributedtxn.ID, bool) {
	var refusal *ReplicatedRefusalError
	if err == nil || !errors.As(err, &refusal) ||
		refusal.Code != shardservice.ReplicatedRefusalReadIntentActive ||
		refusal.IntentOwner == (distributedtxn.ID{}) {
		return distributedtxn.ID{}, false
	}
	return refusal.IntentOwner, true
}

func (e *ReplicatedRefusalError) Error() string {
	if e.Code.ResourcePressure() {
		return "gateway: replicated shard refused the request: " + e.Unwrap().Error()
	}
	if e.Outcome.Code != 0 {
		// Deterministic and retry-retired refusals carry the state machine's
		// exact outcome; without it the refusal class alone is ambiguous.
		return fmt.Sprintf("gateway: replicated shard refusal %d (outcome %d applied=%d)",
			e.Code, e.Outcome.Code, e.Outcome.AppliedIndex)
	}
	return fmt.Sprintf("gateway: replicated shard refusal %d", e.Code)
}

// replicatedRouteGateDrainingRefusal is a proposal refusal (every
// pre-admission retry boundary already waits on one) that also names the
// drain, so callers neither rediscover the leader nor wait for a catalog
// publication the drain never makes.
var replicatedRouteGateDrainingRefusal = errors.Join(raftserve.ErrProposalRefused, ErrReplicatedRouteGateDraining)

func (e *ReplicatedRefusalError) Unwrap() error {
	if e.Code == shardservice.ReplicatedRefusalDeterministic ||
		e.Code == shardservice.ReplicatedRefusalRetryRetired {
		return e.Outcome.Err()
	}
	if e.Code == shardservice.ReplicatedRefusalAdmissionBound {
		return raftmodel.ErrAdmissionBound
	}
	if e.Code == shardservice.ReplicatedRefusalExecutionPinRefused {
		return replicatedstate.ErrExecutionPinRefused
	}
	if e.Code == shardservice.ReplicatedRefusalRowLocked {
		return &driver.LockNotAvailableError{}
	}
	if e.Code == shardservice.ReplicatedRefusalDeadlock {
		return &driver.DeadlockDetectedError{}
	}
	if e.Code == shardservice.ReplicatedRefusalStaleFence {
		return raftservice.ErrServingFence
	}
	if e.Code == shardservice.ReplicatedRefusalProposalRefused {
		return raftserve.ErrProposalRefused
	}
	if e.Code == shardservice.ReplicatedRefusalRouteGateDraining {
		return replicatedRouteGateDrainingRefusal
	}
	if e.Code == shardservice.ReplicatedRefusalTransactionLive {
		return ErrReplicatedTransactionLive
	}
	if e.Code == shardservice.ReplicatedRefusalMembershipUnauthorized {
		return raftservice.ErrMembershipUnauthorized
	}
	if e.Code == shardservice.ReplicatedRefusalMembershipStale {
		return raftservice.ErrMembershipStale
	}
	if e.Code == shardservice.ReplicatedRefusalMembershipMalformed {
		return raftservice.ErrMembershipMalformed
	}
	if e.Code == shardservice.ReplicatedRefusalMembershipNotCaughtUp {
		return raftservice.ErrMembershipNotCaughtUp
	}
	if e.Code == shardservice.ReplicatedRefusalReadBehind {
		return ErrReplicatedReadBehind
	}
	if e.Code == shardservice.ReplicatedRefusalReadBufferBound {
		return ErrReplicatedReadBufferBound
	}
	if e.Code == shardservice.ReplicatedRefusalReadIntentActive {
		return ErrReplicatedReadIntentActive
	}
	if e.Code == shardservice.ReplicatedRefusalUnauthorized {
		return ErrReplicatedUnauthorized
	}
	if e.Code == shardservice.ReplicatedRefusalMemoryPressure {
		return resourceguard.ErrMemoryWatermarkExceeded
	}
	if e.Code == shardservice.ReplicatedRefusalDiskPressure {
		return resourceguard.ErrDiskWatermarkExceeded
	}
	if e.Code == shardservice.ReplicatedRefusalFrameBudget {
		return ErrReplicatedFrameBudget
	}
	return ErrReplicatedLeader
}
