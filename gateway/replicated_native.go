package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

const (
	AbsoluteMaxReplicatedRouteMembers   = 64
	AbsoluteMaxReplicatedAttempts       = 16
	AbsoluteMaxReplicatedAttemptTimeout = 5 * time.Minute
	DefaultReplicatedLeaderHintCapacity = 4096
	AbsoluteMaxReplicatedLeaderHints    = 65536
)

var (
	ErrReplicatedRoute            = errors.New("gateway: invalid replicated shard route")
	ErrReplicatedLeader           = errors.New("gateway: replicated shard has no reachable leader")
	ErrReplicatedDial             = errors.New("gateway: replicated shard dial is not configured")
	ErrReplicatedReadBehind       = errors.New("gateway: replica is below the requested applied index")
	ErrReplicatedReadBufferBound  = errors.New("gateway: point-read response bound is below the relation limit")
	ErrReplicatedReadIntentActive = errors.New("gateway: replicated read intersects an active transaction intent")
	// ErrReplicatedRouteGateDraining reports a direct write the group's leader
	// refused before proposal because its route gate is draining for a schema
	// or topology step. Nothing was admitted; the drain ends on its own.
	ErrReplicatedRouteGateDraining = errors.New("gateway: replica group is draining writes for a schema or topology step")
	// ErrReplicatedTransactionLive reports a push-abort the anchor group's
	// leader refused because the interactive coordinator's lease is still
	// live. Nothing was proposed; push again after the lease expires.
	ErrReplicatedTransactionLive  = errors.New("gateway: interactive transaction lease is still live")
	ErrReplicatedUnauthorized     = sqlStateError{code: "42501", msg: "gateway: replicated authorization denied"}
	errReplicatedLeaderUnobserved = errors.New("gateway: no authenticated replica reported itself as leader")
	errReplicatedNotAdmitted      = errors.New("gateway: replicated command was not admitted by this invocation")
)

// ReplicatedEndpoint binds one Raft member to its cold network address. Member
// is fixed-width; Address is interpreted only by the dial boundary.
type ReplicatedEndpoint struct {
	Member          uint64
	Node            rafttransport.NodeID
	StoreID         [16]byte
	NodeIncarnation uint64
	Endpoint        string
	DataAddress     string
	NativeEndpoint  string
	Address         string
	ControlEndpoint string
	ControlAddress  string
}

// ReplicatedRoute is one exact catalog allocation and its bounded replica set.
type ReplicatedRoute struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	Group                raftmember.GroupKey
	AllocationGeneration uint64
	Command              raftservice.CommandFence
	LogicalSchemaDigest  replication.Digest
	RangeIdentity        replication.Digest
	LineageDigest        replication.Digest
	ForwardingRuleDigest replication.Digest
	Replicas             []ReplicatedEndpoint
	// Reads bind logical catalog ownership, then use the exact authenticated
	// live membership fence for ReadIndex. Stable commands use the same
	// discovery rule without changing their retained command bytes.
	membershipStable bool
	// discoveryReplica is the catalog-certified transition endpoint: either an
	// enrolled replacement or the displaced source retained through removal.
	// Leader discovery may probe it while it leads; serving selection does not.
	discoveryReplica    ReplicatedEndpoint
	hasDiscoveryReplica bool
}

// ReplicatedMembershipRoute keeps membership reachability separate from the
// public data route. Serving always remains the active RF3. The one extra
// control endpoint is the enrolled target before publication, or the retiring
// source from the active durable move after publication and before removal.
type ReplicatedMembershipRoute struct {
	Serving           ReplicatedRoute
	EnrolledTarget    ReplicatedEndpoint
	HasEnrolledTarget bool
	RetiringSource    ReplicatedEndpoint
}

// AppendControlEndpoints appends the bounded transition discovery directory.
// It never changes the serving data route or accepts an endpoint from a leader
// hint. RetiringSource must come from the exact active durable move intent.
func (route ReplicatedMembershipRoute) AppendControlEndpoints(dst []ReplicatedEndpoint) []ReplicatedEndpoint {
	dst = append(dst, route.Serving.Replicas...)
	if endpoint := route.extraControlEndpoint(); endpoint.Member != 0 {
		dst = append(dst, endpoint)
	}
	return dst
}

func (route ReplicatedMembershipRoute) extraControlEndpoint() ReplicatedEndpoint {
	if route.HasEnrolledTarget {
		return route.EnrolledTarget
	}
	return route.RetiringSource
}

// ReplicatedRoundTripper performs one native request. Implementations must not
// reinterpret or rebuild request.Command.
type ReplicatedRoundTripper interface {
	DoReplicated(
		context.Context,
		ReplicatedEndpoint,
		*shardservice.ReplicatedRequest,
	) (*shardservice.ReplicatedResponse, error)
}

// ReplicatedDial opens one native shard connection.
type ReplicatedDial func(context.Context, string) (net.Conn, error)

// TCPReplicatedClient is the minimal connection boundary. Dial is required:
// authentication and endpoint authorization belong to the caller's explicit
// transport policy, so this boundary never silently falls back to raw TCP.
type TCPReplicatedClient struct {
	Dial ReplicatedDial
}

func (client TCPReplicatedClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if client.Dial == nil {
		return nil, ErrReplicatedDial
	}
	connection, err := client.Dial(ctx, endpoint.Address)
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	return shardservice.RoundTripReplicated(ctx, connection, request)
}

// ReplicatedExecutor performs leader discovery and retries only the exact
// original command bytes. MaxAttempts includes the first proposal and is
// required, so no implicit unbounded retry policy exists.
type ReplicatedExecutor struct {
	client         ReplicatedRoundTripper
	maxAttempts    int
	attemptTimeout time.Duration
	leaderHints    replicatedLeaderHintCache
	readServing    replicatedReadServingCounters
	replicaHealth  replicaHealthTable
	// Pooled hedge state with its timers; see getHedger.
	hedgers, leaderWatches sync.Pool
	// A small fan-out can migrate across Ps without repopulating a
	// per-P pool. Cleared watches retain only a timer and a call shell.
	spareWatches [4]atomic.Pointer[leaderWatch]
}

// ReplicatedExecutorOptions bounds retry resources and the in-memory leader
// hint working set. LeaderHintCapacity is a count of exact shard routes, not a
// shard or tenant limit: eviction only causes a fresh authenticated probe.
// Zero selects DefaultReplicatedLeaderHintCapacity.
type ReplicatedExecutorOptions struct {
	MaxAttempts        int
	AttemptTimeout     time.Duration
	LeaderHintCapacity int
}

func NewReplicatedExecutor(
	client ReplicatedRoundTripper,
	maxAttempts int,
	attemptTimeout time.Duration,
) (*ReplicatedExecutor, error) {
	return NewReplicatedExecutorWithOptions(client, ReplicatedExecutorOptions{
		MaxAttempts: maxAttempts, AttemptTimeout: attemptTimeout,
	})
}

func NewReplicatedExecutorWithOptions(
	client ReplicatedRoundTripper,
	options ReplicatedExecutorOptions,
) (*ReplicatedExecutor, error) {
	capacity := options.LeaderHintCapacity
	if capacity == 0 {
		capacity = DefaultReplicatedLeaderHintCapacity
	}
	if client == nil || options.MaxAttempts <= 0 ||
		options.MaxAttempts > AbsoluteMaxReplicatedAttempts ||
		options.AttemptTimeout <= 0 ||
		options.AttemptTimeout > AbsoluteMaxReplicatedAttemptTimeout ||
		capacity <= 0 || capacity > AbsoluteMaxReplicatedLeaderHints {
		return nil, ErrReplicatedRoute
	}
	return &ReplicatedExecutor{
		client: client, maxAttempts: options.MaxAttempts,
		attemptTimeout: options.AttemptTimeout,
		leaderHints:    newReplicatedLeaderHintCache(capacity),
	}, nil
}

// ReplicatedResult is the deterministic native completion plus routing facts.
type ReplicatedResult struct {
	Outcome    raftserve.Outcome
	Completion []byte
	State      shardservice.ReplicatedMemberState
	Retries    int
}

func replicatedRequestDigest(command []byte) [sha256.Size]byte {
	return sha256.Sum256(command)
}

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
	preferred := route.Replicas[0].Member
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		endpoint, state, err := executor.discoverLeader(
			ctx, route, preferred, serviceauthz.CapabilityExecutionPin,
		)
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return ReplicatedExecutionPinReadResult{}, joined
			}
			preferred = 0
			continue
		}
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, serviceauthz.CapabilityExecutionPin, leaderCallRead)
		response, err := executor.doReplicated(callCtx, endpoint, &shardservice.ReplicatedRequest{
			Operation:  shardservice.ReplicatedExecutionPinRead,
			Capability: serviceauthz.CapabilityExecutionPin, Fence: state.Fence,
			ExecutionPinRead: shardservice.ReplicatedExecutionPinReadRequest{
				Pin: read.Pin, MinimumApplied: read.MinimumApplied,
			},
		})
		watch.finish(err == nil)
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedExecutionPinReadResult{}, replicatedResponseRefusal(response)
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
		case shardservice.ReplicatedExecutionPinReadResult:
			value, openErr := shardservice.OpenReplicatedExecutionPinReadValue(response.Value)
			if openErr != nil || response.ReadApplied < read.MinimumApplied ||
				response.State.Applied < response.ReadApplied ||
				value.Found && value.Record.PinID != read.Pin {
				joined = errors.Join(joined, openErr, ErrReplicatedRoute)
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return ReplicatedExecutionPinReadResult{
				Applied: response.ReadApplied, Found: value.Found, Record: value.Record,
				CommitClock: value.CommitClock, State: response.State, Retries: attempt,
			}, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if response.Refusal == shardservice.ReplicatedRefusalStaleFence ||
				response.Refusal == shardservice.ReplicatedRefusalReadBehind ||
				response.Refusal == shardservice.ReplicatedRefusalExecutionPinReadMalformed {
				return ReplicatedExecutionPinReadResult{}, replicatedResponseRefusal(response)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return ReplicatedExecutionPinReadResult{}, err
				}
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
		default:
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
		}
	}
	return ReplicatedExecutionPinReadResult{}, errors.Join(ErrReplicatedLeader, joined)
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
	preferred := route.Replicas[0].Member
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		endpoint, state, err := executor.discoverLeader(
			ctx, route, preferred, serviceauthz.CapabilityTransactionRecovery,
		)
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return ReplicatedExecutionPinScanResult{}, joined
			}
			preferred = 0
			continue
		}
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, serviceauthz.CapabilityTransactionRecovery, leaderCallRead)
		response, err := executor.doReplicated(callCtx, endpoint, &shardservice.ReplicatedRequest{
			Operation:  shardservice.ReplicatedExecutionPinScan,
			Capability: serviceauthz.CapabilityTransactionRecovery, Fence: state.Fence,
			ExecutionPinScan: shardservice.ReplicatedExecutionPinScanRequest{
				After: scan.After, MinimumApplied: scan.MinimumApplied, Limit: scan.Limit,
			},
		})
		watch.finish(err == nil)
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedExecutionPinScanResult{}, replicatedResponseRefusal(response)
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
		case shardservice.ReplicatedExecutionPinScanResult:
			value, openErr := shardservice.OpenReplicatedExecutionPinScanValue(response.Value)
			if openErr != nil || response.ReadApplied < scan.MinimumApplied ||
				response.State.Applied < response.ReadApplied ||
				!replicatedstate.ValidExecutionPinScanPage(
					group, scan.After, int(scan.Limit), value.Records, value.Next,
				) {
				joined = errors.Join(joined, openErr, ErrReplicatedRoute)
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return ReplicatedExecutionPinScanResult{
				Applied: response.ReadApplied, Records: value.Records, Next: value.Next,
				State: response.State, Retries: attempt,
			}, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if response.Refusal == shardservice.ReplicatedRefusalStaleFence ||
				response.Refusal == shardservice.ReplicatedRefusalReadBehind ||
				response.Refusal == shardservice.ReplicatedRefusalUnauthorized ||
				response.Refusal == shardservice.ReplicatedRefusalExecutionPinReadMalformed {
				return ReplicatedExecutionPinScanResult{}, replicatedResponseRefusal(response)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return ReplicatedExecutionPinScanResult{}, err
				}
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
		default:
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
		}
	}
	return ReplicatedExecutionPinScanResult{}, errors.Join(ErrReplicatedLeader, joined)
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
	preferred := route.Replicas[0].Member
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		endpoint, state, err := executor.discoverLeader(
			ctx, route, preferred, serviceauthz.CapabilityTransactionRecovery,
		)
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return ReplicatedOpenRequestScanResult{}, joined
			}
			preferred = 0
			continue
		}
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, serviceauthz.CapabilityTransactionRecovery, leaderCallRead)
		response, err := executor.doReplicated(callCtx, endpoint, &shardservice.ReplicatedRequest{
			Operation:  shardservice.ReplicatedOpenRequestScan,
			Capability: serviceauthz.CapabilityTransactionRecovery, Fence: state.Fence,
			OpenRequestScan: shardservice.ReplicatedOpenRequestScanRequest{
				RangeIdentity: scan.RangeIdentity, After: scan.After, MinimumApplied: scan.MinimumApplied, Limit: scan.Limit,
			},
		})
		watch.finish(err == nil)
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedOpenRequestScanResult{}, replicatedResponseRefusal(response)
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
		case shardservice.ReplicatedOpenRequestScanResult:
			value, openErr := shardservice.OpenReplicatedOpenRequestScanValue(response.Value)
			if openErr != nil || response.ReadApplied < scan.MinimumApplied ||
				response.State.Applied < response.ReadApplied ||
				!replicatedstate.ValidOpenRequestScanPage(
					scan.After, int(scan.Limit), value.Requests, value.Next,
				) {
				joined = errors.Join(joined, openErr, ErrReplicatedRoute)
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return ReplicatedOpenRequestScanResult{
				Applied: response.ReadApplied, Requests: value.Requests, Next: value.Next,
				State: response.State, Retries: attempt,
			}, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if response.Refusal == shardservice.ReplicatedRefusalStaleFence ||
				response.Refusal == shardservice.ReplicatedRefusalReadBehind ||
				response.Refusal == shardservice.ReplicatedRefusalUnauthorized ||
				response.Refusal == shardservice.ReplicatedRefusalRequestLedgerReadMalformed {
				return ReplicatedOpenRequestScanResult{}, replicatedResponseRefusal(response)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return ReplicatedOpenRequestScanResult{}, err
				}
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
		default:
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
		}
	}
	return ReplicatedOpenRequestScanResult{}, errors.Join(ErrReplicatedLeader, joined)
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
	preferred := route.Replicas[0].Member
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		endpoint, state, err := executor.discoverLeader(ctx, route, preferred,
			serviceauthz.CapabilityRequestLedger)
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return ReplicatedRequestLedgerReadResult{}, joined
			}
			preferred = 0
			continue
		}
		wireRead := shardservice.ReplicatedRequestLedgerReadRequest{
			Key: read.Key, ExpectedRangeIdentity: read.ExpectedRangeIdentity,
			Kind: read.Kind, Ordinal: read.Ordinal, ContentRoot: read.ContentRoot,
			MinimumApplied: read.MinimumApplied, MaxBytes: read.MaxBytes,
		}
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, serviceauthz.CapabilityRequestLedger, leaderCallRead)
		response, err := executor.doReplicated(callCtx, endpoint, &shardservice.ReplicatedRequest{
			Operation:  shardservice.ReplicatedRequestLedgerRead,
			Capability: serviceauthz.CapabilityRequestLedger,
			Fence:      state.Fence, RequestLedgerRead: wireRead,
		})
		watch.finish(err == nil)
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedRequestLedgerReadResult{}, replicatedResponseRefusal(response)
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
		case shardservice.ReplicatedRequestLedgerReadResult:
			opened, openErr := shardservice.OpenReplicatedRequestLedgerReadValue(response.Value)
			if openErr != nil || response.ReadApplied < read.MinimumApplied ||
				response.State.Applied < response.ReadApplied || len(opened.Value) > int(read.MaxBytes) ||
				(opened.Found && opened.AuthoritativeKind != read.Kind &&
					opened.AuthoritativeKind != replicatedstate.RequestLedgerReadAck) {
				joined = errors.Join(joined, openErr, ErrReplicatedRoute)
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return ReplicatedRequestLedgerReadResult{
				Applied: response.ReadApplied, Found: opened.Found,
				AuthoritativeKind: opened.AuthoritativeKind, Value: opened.Value,
				State: response.State, Retries: attempt,
			}, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if response.Refusal == shardservice.ReplicatedRefusalStaleFence ||
				response.Refusal == shardservice.ReplicatedRefusalReadBehind ||
				response.Refusal == shardservice.ReplicatedRefusalReadBufferBound ||
				response.Refusal == shardservice.ReplicatedRefusalRequestLedgerReadMalformed {
				return ReplicatedRequestLedgerReadResult{}, replicatedResponseRefusal(response)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return ReplicatedRequestLedgerReadResult{}, err
				}
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
		default:
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
		}
	}
	return ReplicatedRequestLedgerReadResult{}, errors.Join(ErrReplicatedLeader, joined)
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
		response, err := executor.doReplicated(ctx, endpoint, &shardservice.ReplicatedRequest{
			Operation: operation, Capability: capability,
			Fence: state.Fence, Relation: read.Relation,
			Key: read.Key, MinimumApplied: read.MinimumApplied, MaxValueBytes: read.MaxValueBytes,
		})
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
}

// replicatedResponseRefusal preserves one refusal response, with the intent
// owner an intent-active refusal names.
func replicatedResponseRefusal(response *shardservice.ReplicatedResponse) *ReplicatedRefusalError {
	return &ReplicatedRefusalError{Code: response.Refusal, IntentOwner: response.IntentOwner}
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

// replicatedRetryRetired reports the typed durable session-window refusal:
// the exact command's sequence was retired after an earlier settlement.
func replicatedRetryRetired(err error) bool {
	var refusal *ReplicatedRefusalError
	return err != nil && errors.As(err, &refusal) &&
		refusal.Code == shardservice.ReplicatedRefusalRetryRetired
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

// ReplicatedMembershipResult means the leader accepted one exact control
// request. Applied membership remains an observation barrier: the controller
// must wait for ExpectedReplicaSetVersion to advance before the next step.
type ReplicatedMembershipResult struct {
	State           shardservice.ReplicatedMemberState
	Retries         int
	TransferWitness MembershipTransferWitness
}

type MembershipTransferWitness struct {
	TargetMember uint64
	Term         uint64
}

// ObserveMembershipLeader returns a fresh authenticated serving identity from
// the certified voters or enrolled target. Placement authority must still
// match exactly; only a restart of the same physical member may advance its
// incarnation. Control actions are routed to the replica this identity names,
// not to the bootstrap incarnation retained in the catalog.
func (executor *ReplicatedExecutor) ObserveMembershipLeader(ctx context.Context,
	route ReplicatedMembershipRoute,
) (shardservice.ReplicatedMemberState, error) {
	if executor == nil || executor.client == nil || ctx == nil || !validReplicatedMembershipRoute(route) {
		return shardservice.ReplicatedMemberState{}, ErrReplicatedRoute
	}
	_, state, err := executor.discoverMembershipLeaderFresh(ctx, route, route.Serving.Replicas[0].Member,
		serviceauthz.CapabilityMembership)
	return state, err
}

// ObserveMembershipTransfer resolves a prior outcome-unknown transfer without
// resending the transfer command. Success is an exact barrier: target is the
// observed leader and its term is newer than the source term observed before
// the original request. A controller must carry the returned term into the
// subsequent remove-voter request.
func (executor *ReplicatedExecutor) ObserveMembershipTransfer(
	ctx context.Context,
	route ReplicatedMembershipRoute,
	source, target, afterTerm uint64,
) (ReplicatedMembershipResult, error) {
	if executor == nil || executor.client == nil || ctx == nil ||
		!validReplicatedMembershipRoute(route) || source == 0 || target == 0 ||
		source == target || afterTerm == 0 || !membershipTransferTarget(route, target) {
		return ReplicatedMembershipResult{}, ErrReplicatedRoute
	}
	result, witnessed := executor.observeMembershipTransfer(ctx, route, source, target, afterTerm)
	if !witnessed {
		return ReplicatedMembershipResult{}, raftservice.ErrOutcomeUnknown
	}
	result.TransferWitness = MembershipTransferWitness{TargetMember: result.State.LeaderID,
		Term: result.State.Fence.Term}
	return result, nil
}

// ApplyMembership routes one fixed-width metadata-authorized transition. It
// retries only definite NotLeader responses. Any transport failure after the
// write begins remains outcome-unknown and is returned immediately for the
// controller to resolve from replicated membership state.
func (executor *ReplicatedExecutor) ApplyMembership(
	ctx context.Context,
	route ReplicatedMembershipRoute,
	membership shardservice.ReplicatedMembershipRequest,
) (ReplicatedMembershipResult, error) {
	if executor == nil || executor.client == nil || ctx == nil ||
		!validReplicatedMembershipRoute(route) {
		return ReplicatedMembershipResult{}, ErrReplicatedRoute
	}
	if err := raftservice.ValidateMembershipFields(
		membership.Kind, membership.TransitionID, membership.MetadataEpoch,
		membership.CatalogGeneration, membership.ExpectedReplicaSetVersion,
		membership.SourceMember, membership.TargetMember,
	); err != nil {
		return ReplicatedMembershipResult{}, err
	}
	if membership.ExpectedReplicaSetVersion != route.Serving.Command.ReplicaSetVersion ||
		!membershipRequestMatchesRoute(route, membership) {
		return ReplicatedMembershipResult{}, ErrReplicatedRoute
	}
	preferred := route.Serving.Replicas[0].Member
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		endpoint, state, err := executor.discoverMembershipLeaderFresh(ctx, route, preferred,
			serviceauthz.CapabilityMembership)
		if err != nil {
			return ReplicatedMembershipResult{}, err
		}
		response, err := executor.doReplicated(ctx, endpoint,
			&shardservice.ReplicatedRequest{Operation: shardservice.ReplicatedMembership,
				Capability: serviceauthz.CapabilityMembership,
				Fence:      state.Fence, Membership: membership})
		if err != nil {
			executor.leaderHints.invalidate(route.Serving, endpoint, state)
			if membership.Kind == raftservice.MembershipTransferLeader {
				if witness, observeErr := executor.ObserveMembershipTransfer(
					ctx, route, membership.SourceMember, membership.TargetMember, state.Fence.Term,
				); observeErr == nil {
					witness.Retries += attempt
					return witness, nil
				}
			}
			return ReplicatedMembershipResult{}, errors.Join(raftservice.ErrOutcomeUnknown, err)
		}
		// Authorization runs before proposal admission and deliberately returns
		// no member state. It is therefore a definite refusal, not an unknown
		// membership outcome and not a route-integrity failure.
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedMembershipResult{}, &ReplicatedRefusalError{
				Code: shardservice.ReplicatedRefusalUnauthorized,
			}
		}
		if !validReplicatedResponseState(response) ||
			response.State.Fence.Group != route.Serving.Group ||
			response.State.Fence.AllocationGeneration != route.Serving.AllocationGeneration ||
			response.State.Fence.MemberID != endpoint.Member {
			executor.leaderHints.invalidate(route.Serving, endpoint, state)
			return ReplicatedMembershipResult{}, errors.Join(raftservice.ErrOutcomeUnknown,
				ErrReplicatedRoute)
		}
		switch response.Kind {
		case shardservice.ReplicatedMembershipAccepted:
			if !validReplicatedNonterminalResponse(response) {
				return ReplicatedMembershipResult{}, errors.Join(raftservice.ErrOutcomeUnknown,
					ErrReplicatedRoute)
			}
			executor.leaderHints.publish(route.Serving, endpoint, response.State)
			result := ReplicatedMembershipResult{State: response.State, Retries: attempt}
			if membership.Kind == raftservice.MembershipTransferLeader {
				witness, observeErr := executor.ObserveMembershipTransfer(
					ctx, route, membership.SourceMember, membership.TargetMember, state.Fence.Term,
				)
				if observeErr != nil {
					return ReplicatedMembershipResult{}, raftservice.ErrOutcomeUnknown
				}
				result.State = witness.State
				result.TransferWitness = witness.TransferWitness
			}
			return result, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route.Serving, endpoint, state)
			if !validReplicatedNonterminalResponse(response) {
				return ReplicatedMembershipResult{}, errors.Join(raftservice.ErrOutcomeUnknown,
					ErrReplicatedRoute)
			}
			preferred = response.State.LeaderID
			continue
		case shardservice.ReplicatedOutcomeUnknown:
			executor.leaderHints.invalidate(route.Serving, endpoint, state)
			if membership.Kind == raftservice.MembershipTransferLeader {
				if witness, observeErr := executor.ObserveMembershipTransfer(
					ctx, route, membership.SourceMember, membership.TargetMember, state.Fence.Term,
				); observeErr == nil {
					witness.Retries += attempt
					return witness, nil
				}
			}
			return ReplicatedMembershipResult{}, raftservice.ErrOutcomeUnknown
		case shardservice.ReplicatedRefusal:
			if !validReplicatedWritePreAdmissionRefusal(response, response.Refusal, true) {
				return ReplicatedMembershipResult{}, errors.Join(raftservice.ErrOutcomeUnknown,
					ErrReplicatedRoute)
			}
			return ReplicatedMembershipResult{}, replicatedResponseRefusal(response)
		default:
			return ReplicatedMembershipResult{}, errors.Join(raftservice.ErrOutcomeUnknown,
				ErrReplicatedRoute)
		}
	}
	return ReplicatedMembershipResult{}, ErrReplicatedLeader
}

func membershipRequestMatchesRoute(
	route ReplicatedMembershipRoute,
	membership shardservice.ReplicatedMembershipRequest,
) bool {
	if membership.Kind == raftservice.MembershipTransferLeader {
		return membershipTransferTarget(route, membership.TargetMember) &&
			(route.HasEnrolledTarget || route.RetiringSource.Member == membership.SourceMember)
	}
	if membership.Kind != raftservice.MembershipRemoveVoter {
		return route.HasEnrolledTarget && membership.TargetMember == route.EnrolledTarget.Member
	}
	// Before cutover, the promoted target remains the separately enrolled
	// endpoint. After the certified final catalog cut, it is one of the active
	// serving RF3 and the removed source is intentionally no longer routable.
	if route.HasEnrolledTarget {
		return membership.TargetMember == route.EnrolledTarget.Member
	}
	return replicatedRouteContainsMember(route.Serving, membership.TargetMember) &&
		!replicatedRouteContainsMember(route.Serving, membership.SourceMember)
}

func membershipTransferTarget(route ReplicatedMembershipRoute, target uint64) bool {
	if route.HasEnrolledTarget {
		return target == route.EnrolledTarget.Member
	}
	return route.RetiringSource.Member != 0 && replicatedRouteContainsMember(route.Serving, target)
}

// observeMembershipTransfer witnesses leadership leaving the retiring source
// in a later term. The source leader hands off to its most caught-up
// continuing voter, which every published route of the move contains, and
// uses the enrolled target only when no continuing voter is ready. Either is
// a settled transfer; the retiring source never is.
func (executor *ReplicatedExecutor) observeMembershipTransfer(
	ctx context.Context,
	route ReplicatedMembershipRoute,
	source, target, afterTerm uint64,
) (ReplicatedMembershipResult, bool) {
	preferred := uint64(0)
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		endpoint, state, err := executor.discoverMembershipLeaderFresh(ctx, route, preferred,
			serviceauthz.CapabilityMembership)
		leader := endpoint.Member
		if err == nil && membershipTransferee(route, source, target, leader) &&
			state.LeaderID == leader && state.Fence.MemberID == leader && state.Fence.Term > afterTerm {
			return ReplicatedMembershipResult{State: state, Retries: attempt}, true
		}
		preferred = 0
		if err == nil && membershipTransferee(route, source, target, state.LeaderID) {
			preferred = state.LeaderID
		}
	}
	return ReplicatedMembershipResult{}, false
}

func membershipTransferee(route ReplicatedMembershipRoute, source, target, member uint64) bool {
	return member != 0 && member != source &&
		(member == target || replicatedRouteContainsMember(route.Serving, member))
}

// Propose discovers the live leader, submits the canonical command, and uses
// at most MaxAttempts proposals. NotLeader and outcome-unknown retries always
// resend the byte-identical envelope; deterministic refusals are never retried.
func (executor *ReplicatedExecutor) Propose(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, false,
		serviceauthz.CapabilityDataWrite, replicatedUnknownCommandClone)
}

// ProposeTopology submits an exact replicated catalog or controller-journal
// command under the topology capability. It shares the byte-identical retry
// protocol with ordinary proposals but cannot borrow DataWrite authority.
func (executor *ReplicatedExecutor) ProposeTopology(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, false,
		serviceauthz.CapabilityTopology, replicatedUnknownCommandClone)
}

// ProposeRequestLedger submits one exact internal durable-request lifecycle
// command under the narrow delegated ledger capability. It cannot borrow data,
// topology, or transaction-recovery authority.
func (executor *ReplicatedExecutor) ProposeRequestLedger(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, false,
		serviceauthz.CapabilityRequestLedger, replicatedUnknownCommandClone)
}

// RetryUnknown retries exact bytes retained from an earlier UnknownOutcomeError.
// Pre-admission refusals cannot resolve that earlier attempt; only a validated
// completion or an applied deterministic refusal may settle the command.
func (executor *ReplicatedExecutor) RetryUnknown(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, true,
		serviceauthz.CapabilityDataWrite, replicatedUnknownCommandClone)
}

// RetryTopologyUnknown retries the exact topology command bytes retained after
// an outcome-unknown attempt without changing the requested capability.
func (executor *ReplicatedExecutor) RetryTopologyUnknown(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, true,
		serviceauthz.CapabilityTopology, replicatedUnknownCommandClone)
}

// RetryRequestLedgerUnknown resends the byte-identical lifecycle proposal
// after outcome-unknown. The caller must still validate the fixed completion
// tuple against the original inner command.
func (executor *ReplicatedExecutor) RetryRequestLedgerUnknown(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, true,
		serviceauthz.CapabilityRequestLedger, replicatedUnknownCommandClone)
}

type replicatedUnknownCommandMode uint8

const (
	replicatedUnknownCommandClone replicatedUnknownCommandMode = iota
	replicatedUnknownCommandTransfer
	replicatedUnknownCommandBorrowed
)

// proposeOwned transfers command to an outcome-unknown error. The caller must
// pass one exclusively owned buffer and must stop using it when the returned
// error carries it. This keeps transaction recovery from cloning a command
// that was already built in an exactly charged buffer.
func (executor *ReplicatedExecutor) proposeOwned(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.proposeOwnedWithCapability(
		ctx, route, command, serviceauthz.CapabilityDataWrite,
	)
}

func (executor *ReplicatedExecutor) proposeOwnedWithCapability(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
	capability serviceauthz.Capability,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, false,
		capability, replicatedUnknownCommandTransfer)
}

// retryUnknownBorrowed retries bytes retained and owned by a transaction
// recovery handle. An unresolved result returns an outcome-unknown error that
// deliberately carries no command: the handle remains the sole owner.
func (executor *ReplicatedExecutor) retryUnknownBorrowed(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
) (ReplicatedResult, error) {
	return executor.retryUnknownBorrowedWithCapability(
		ctx, route, command, serviceauthz.CapabilityDataWrite,
	)
}

func (executor *ReplicatedExecutor) retryUnknownBorrowedWithCapability(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
	capability serviceauthz.Capability,
) (ReplicatedResult, error) {
	return executor.propose(ctx, route, command, nil, true,
		capability, replicatedUnknownCommandBorrowed)
}

func (executor *ReplicatedExecutor) propose(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
	hint *shardservice.ReplicatedMemberState,
	priorUnknown bool,
	capability serviceauthz.Capability,
	unknownCommandMode replicatedUnknownCommandMode,
) (ReplicatedResult, error) {
	return executor.proposeWithCompletionBuf(
		ctx, route, command, hint, priorUnknown, capability, unknownCommandMode, nil,
	)
}

func (executor *ReplicatedExecutor) proposeWithCompletionBuf(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
	hint *shardservice.ReplicatedMemberState,
	priorUnknown bool,
	capability serviceauthz.Capability,
	unknownCommandMode replicatedUnknownCommandMode,
	completionBuf *[]byte,
) (ReplicatedResult, error) {
	result, err := executor.proposeAttempts(ctx, route, command, hint, priorUnknown, capability, unknownCommandMode, completionBuf)
	if !replicatedDefiniteUnavailable(err) {
		return result, err
	}
	// A complete typed pre-admission refusal proves this invocation submitted
	// nothing. Wait for the serving gate to settle without changing the command
	// or spending the allowance for possibly admitted proposals. The timer is
	// cold-path only; the caller and configured total attempt budget bound it.
	recoveryCtx, cancel := context.WithTimeout(ctx, time.Duration(executor.maxAttempts)*executor.attemptTimeout)
	defer cancel()
	for retry := 0; ; retry++ {
		if waitErr := waitReplicatedFailoverRetry(recoveryCtx, retry); waitErr != nil {
			return ReplicatedResult{}, errors.Join(err, waitErr)
		}
		result, err = executor.proposeAttempts(recoveryCtx, route, command, nil, priorUnknown, capability, unknownCommandMode, completionBuf)
		if !replicatedDefiniteUnavailable(err) {
			result.Retries += retry + 1
			return result, err
		}
	}
}

// replicatedDefiniteUnavailable reports an invocation that provably admitted
// nothing and failed only because the group could not serve it yet: a typed
// Unavailable refusal, or an attempt budget spent entirely on pre-admission
// NotLeader/stale-fence refusals (the bare ErrReplicatedLeader result). A
// leadership handoff is wall-clock bounded, not attempt bounded: members that
// still name a stale leader redirect without a wait, so a fixed attempt count
// can be exhausted in microseconds mid-election. Retry such cuts within the
// executor's time budget. Discovery failures are not included; discovery owns
// its own election wait, and an unreachable replica set stays terminal.
func replicatedDefiniteUnavailable(err error) bool {
	if err == nil {
		return false
	}
	if err == ErrReplicatedLeader {
		return true
	}
	var refusal *ReplicatedRefusalError
	return !errors.Is(err, raftservice.ErrOutcomeUnknown) && !terminalReplicatedDiscoveryError(err) && errors.As(err, &refusal) &&
		refusal.Code == shardservice.ReplicatedRefusalUnavailable
}

func (executor *ReplicatedExecutor) proposeAttempts(
	ctx context.Context,
	route ReplicatedRoute,
	command []byte,
	hint *shardservice.ReplicatedMemberState,
	priorUnknown bool,
	capability serviceauthz.Capability,
	unknownCommandMode replicatedUnknownCommandMode,
	completionBuf *[]byte,
) (ReplicatedResult, error) {
	if executor == nil || executor.client == nil || ctx == nil ||
		!validReplicatedRoute(route) || len(command) == 0 ||
		len(command) > replication.MaxCommandBytes {
		return ReplicatedResult{}, ErrReplicatedRoute
	}
	view, err := replication.OpenCommand(command)
	if err != nil || !commandViewMatchesRoute(view, route) {
		return ReplicatedResult{}, ErrReplicatedRoute
	}
	route.membershipStable = replication.IsMembershipStableAuthority(view.AuthorityClass)
	original := command[:len(command):len(command)]
	requestDigest := replicatedRequestDigest(original)
	preferred := route.Replicas[0].Member
	respBuf := replicatedResponsePool.Get().(*shardservice.ReplicatedResponse)
	defer func() {
		*respBuf = shardservice.ReplicatedResponse{}
		replicatedResponsePool.Put(respBuf)
	}()
	var lastUnknown error
	if priorUnknown {
		lastUnknown = raftservice.ErrOutcomeUnknown
		// Recovery must probe afresh, but a later successful operation may
		// already have discovered the replacement leader. Use that observation
		// only to order the fresh probes, never as the proposal's serving fence.
		// Otherwise each retained command pays the first (partitioned) voter's
		// entire dial timeout again. Failed proposals invalidate this hint below.
		if endpoint, _, ok := executor.leaderHints.lookup(route); ok {
			preferred = endpoint.Member
		}
	}
	hintPending := hint != nil
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		var endpoint ReplicatedEndpoint
		var state shardservice.ReplicatedMemberState
		var err error
		if hintPending {
			hintPending = false
			state = *hint
			endpoint, _, _ = replicatedEndpoint(route, state.Fence.MemberID)
			if !validReplicatedLeaderHint(route, endpoint, state) {
				state = shardservice.ReplicatedMemberState{}
			}
			// A dormant session's private hint must not override a newer
			// authenticated observation from another operation on this route.
			// This is a bounded local lookup, not an extra network preflight.
			if sharedEndpoint, shared, ok := executor.leaderHints.lookup(route); ok &&
				(state == (shardservice.ReplicatedMemberState{}) || shared.Fence.Term > state.Fence.Term ||
					shared.Fence.Term == state.Fence.Term && shared.Fence.MemberID == state.Fence.MemberID &&
						shared.Fence.NodeIncarnation > state.Fence.NodeIncarnation) {
				endpoint, state = sharedEndpoint, shared
			}
		}
		if state == (shardservice.ReplicatedMemberState{}) {
			discoveryRegion := trace.StartRegion(ctx, "raft.proposal.discovery")
			if lastUnknown != nil {
				endpoint, state, err = executor.discoverLeaderFresh(ctx, route, preferred, capability)
			} else {
				endpoint, state, err = executor.discoverLeader(ctx, route, preferred, capability)
			}
			discoveryRegion.End()
			if err != nil {
				if lastUnknown != nil {
					lastUnknown = errors.Join(lastUnknown, err)
					if attempt+1 == executor.maxAttempts || context.Cause(ctx) != nil || terminalReplicatedDiscoveryError(err) {
						return ReplicatedResult{}, replicatedUnknownOutcomeError(
							original, lastUnknown, unknownCommandMode,
						)
					}
					preferred = nextReplicatedMember(route, preferred)
					if waitErr := waitReplicatedFailoverRetry(ctx, attempt); waitErr != nil {
						return ReplicatedResult{}, replicatedUnknownOutcomeError(
							original, errors.Join(lastUnknown, waitErr), unknownCommandMode,
						)
					}
					continue
				}
				return ReplicatedResult{}, errors.Join(errReplicatedNotAdmitted, err)
			}
		}
		preferred = state.LeaderID
		roundTripRegion := trace.StartRegion(ctx, "raft.proposal.roundtrip")
		req := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
		*req = shardservice.ReplicatedRequest{
			Operation: shardservice.ReplicatedPropose, Capability: capability,
			Fence:   state.Fence,
			Command: original,
		}
		*respBuf = shardservice.ReplicatedResponse{}
		// The proposal is watched, but never aborted by the watch: a newer
		// leader seen elsewhere only prepares the hint for the next request.
		// The proposal ends with its member's answer, a transport failure or
		// the attempt timeout, exactly as without the watch.
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, capability, leaderCallProposal)
		response, err := executor.doReplicatedInto(callCtx, endpoint, req, respBuf, completionBuf)
		watch.finish(err == nil)
		*req = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(req)
		roundTripRegion.End()
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			// A transport implementation might not wrap a proposal failure;
			// fail closed because the complete command could have reached admission.
			lastUnknown = errors.Join(lastUnknown, err)
			preferred = nextReplicatedMember(route, endpoint.Member)
			if attempt+1 != executor.maxAttempts {
				if waitErr := waitReplicatedFailoverRetry(ctx, attempt); waitErr != nil {
					return ReplicatedResult{}, replicatedUnknownOutcomeError(
						original, errors.Join(lastUnknown, waitErr), unknownCommandMode,
					)
				}
			}
			continue
		}
		if !validReplicatedWriteResponseFields(response) {
			executor.leaderHints.invalidate(route, endpoint, state)
			lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
			continue
		}
		// Unavailable without a member state is a definite owner-probe failure
		// only when no earlier attempt could have been admitted. A later generic
		// pre-admission refusal cannot resolve an earlier unknown outcome.
		if validReplicatedUnavailableWithoutState(response) {
			executor.leaderHints.invalidate(route, endpoint, state)
			if lastUnknown != nil {
				continue
			}
			return ReplicatedResult{}, &ReplicatedRefusalError{
				Code: response.Refusal, Outcome: response.Outcome,
			}
		}
		if validReplicatedTerminalWithoutState(response) {
			if lastUnknown != nil {
				continue
			}
			return ReplicatedResult{}, replicatedResponseRefusal(response)
		}
		if !validReplicatedResponseState(response) ||
			response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			response.State.Fence.MemberID != endpoint.Member {
			executor.leaderHints.invalidate(route, endpoint, state)
			lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
			continue
		}
		if !replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			executor.leaderHints.invalidate(route, endpoint, state)
			// A typed stale-fence refusal is definite pre-admission and may
			// legitimately carry the newly installed command contract. Every
			// other mismatched post-proposal response remains outcome-unknown.
			if validReplicatedWritePreAdmissionRefusal(
				response, shardservice.ReplicatedRefusalStaleFence, false,
			) {
				if lastUnknown == nil {
					return ReplicatedResult{}, replicatedStaleFenceRefusal(route, response)
				}
				// An earlier proposal may have committed, but this authenticated
				// refusal proves the recovery attempt itself was not admitted. Keep
				// the same command outcome unknown while making the transient fence
				// cause available to the durable direct-recovery boundary.
				lastUnknown = errors.Join(lastUnknown, raftservice.ErrServingFence)
				continue
			}
			if lastUnknown == nil {
				lastUnknown = ErrReplicatedRoute
			}
			continue
		}
		switch response.Kind {
		case shardservice.ReplicatedCompletion:
			completion, completionErr := replication.OpenCompletion(response.Completion)
			if completionErr != nil ||
				response.RequestDigest != requestDigest ||
				response.Refusal != shardservice.ReplicatedRefusalNone ||
				response.Outcome.Code != raftserve.OutcomeCompletion ||
				response.Outcome.AppliedIndex == 0 ||
				response.Outcome.CompletionBytes != len(response.Completion) ||
				!nativeCompletionMatches(view, completion) ||
				completion.AppliedSequence != response.Outcome.CompletionAppliedSequence ||
				response.State.Applied < response.Outcome.AppliedIndex {
				lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return ReplicatedResult{
				Outcome: response.Outcome, Completion: response.Completion,
				State: response.State, Retries: attempt,
			}, nil
		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			if !validReplicatedNonterminalResponse(response) {
				lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
				continue
			}
			preferred = response.State.LeaderID
			if preferred != 0 && preferred != endpoint.Member {
				continue
			}
			preferred = nextReplicatedMember(route, endpoint.Member)
			if attempt+1 != executor.maxAttempts {
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					if lastUnknown != nil {
						return ReplicatedResult{}, replicatedUnknownOutcomeError(
							original, errors.Join(lastUnknown, err), unknownCommandMode,
						)
					}
					return ReplicatedResult{}, errors.Join(ErrReplicatedLeader, err)
				}
			}
			continue
		case shardservice.ReplicatedOutcomeUnknown:
			executor.leaderHints.invalidate(route, endpoint, state)
			if !validReplicatedNonterminalResponse(response) {
				lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
				continue
			}
			lastUnknown = errors.Join(lastUnknown, raftservice.ErrOutcomeUnknown)
			preferred = response.State.LeaderID
			if preferred != 0 && preferred != endpoint.Member {
				continue
			}
			preferred = nextReplicatedMember(route, endpoint.Member)
			if attempt+1 != executor.maxAttempts {
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return ReplicatedResult{}, replicatedUnknownOutcomeError(
						original, errors.Join(lastUnknown, err), unknownCommandMode,
					)
				}
			}
			continue
		case shardservice.ReplicatedRefusal:
			if response.Refusal == shardservice.ReplicatedRefusalRetryRetired {
				// A durable session retirement floor resolves an earlier unknown
				// attempt without claiming a new commit or returning old results.
				// Other pre-admission refusals cannot make that guarantee.
				if response.RequestDigest == requestDigest && response.State.Fence == state.Fence &&
					response.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeRetryRetired}) &&
					len(response.Completion) == 0 && response.ReadApplied == 0 && len(response.Value) == 0 {
					return ReplicatedResult{}, &ReplicatedRefusalError{
						Code: response.Refusal, Outcome: response.Outcome,
					}
				}
				lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalDeterministic {
				if response.RequestDigest == requestDigest &&
					validReplicatedAppliedRefusal(response) {
					return ReplicatedResult{}, &ReplicatedRefusalError{
						Code: response.Refusal, Outcome: response.Outcome,
					}
				}
				lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalStaleFence {
				executor.leaderHints.invalidate(route, endpoint, state)
				// The command contract was checked above. With the same contract,
				// this is a definite pre-admission term/member incarnation race
				// between leader discovery and proposal admission. Refresh the
				// leader and resend the byte-identical command within the bounded
				// attempt budget. A changed command fence remains a definite
				// serving-fence refusal in the earlier branch.
				if !validReplicatedWritePreAdmissionRefusal(
					response, shardservice.ReplicatedRefusalStaleFence, false,
				) {
					lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
					continue
				}
				preferred = response.State.LeaderID
				if preferred != 0 && preferred != endpoint.Member {
					continue
				}
				preferred = nextReplicatedMember(route, endpoint.Member)
				if attempt+1 == executor.maxAttempts {
					continue
				}
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					if lastUnknown != nil {
						return ReplicatedResult{}, replicatedUnknownOutcomeError(
							original, errors.Join(lastUnknown, err), unknownCommandMode,
						)
					}
					return ReplicatedResult{}, errors.Join(ErrReplicatedLeader, err)
				}
				continue
			}
			if !validReplicatedWritePreAdmissionRefusal(response, response.Refusal, false) {
				lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
				continue
			}
			// A refused pin transition or row-lock/deadlock refusal is the leader's
			// answer from live state, not a sign the leader moved: its hint stays.
			if response.Refusal != shardservice.ReplicatedRefusalExecutionPinRefused &&
				response.Refusal != shardservice.ReplicatedRefusalRowLocked &&
				response.Refusal != shardservice.ReplicatedRefusalDeadlock &&
				response.Refusal != shardservice.ReplicatedRefusalRouteGateDraining &&
				response.Refusal != shardservice.ReplicatedRefusalTransactionLive {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			if lastUnknown != nil {
				continue
			}
			return ReplicatedResult{}, &ReplicatedRefusalError{
				Code: response.Refusal, Outcome: response.Outcome,
			}
		default:
			lastUnknown = errors.Join(lastUnknown, ErrReplicatedRoute)
			continue
		}
	}
	if lastUnknown != nil {
		return ReplicatedResult{}, replicatedUnknownOutcomeError(
			original, lastUnknown, unknownCommandMode,
		)
	}
	return ReplicatedResult{}, ErrReplicatedLeader
}

func replicatedUnknownOutcomeError(
	command []byte,
	cause error,
	mode replicatedUnknownCommandMode,
) error {
	var retained []byte
	switch mode {
	case replicatedUnknownCommandClone:
		retained = append([]byte(nil), command...)
	case replicatedUnknownCommandTransfer:
		retained = command[:len(command):len(command)]
	case replicatedUnknownCommandBorrowed:
		// The internal transaction retry path already retains the exact command
		// under its byte reservation. Carrying it again in the joined error would
		// create a second owner and could keep a replaced pending slice alive.
	default:
		panic("gateway: invalid replicated unknown command mode")
	}
	return &raftservice.UnknownOutcomeError{Command: retained, Cause: cause}
}

func waitReplicatedFailoverRetry(ctx context.Context, attempt int) error {
	// Failover is exceptional, so spend a small bounded wall-clock budget to
	// avoid burning every retry while the replacement term is still settling.
	// The normal proposal path never creates a timer. Twenty milliseconds keeps a
	// one-race retry responsive. Read-only election readiness uses an elapsed
	// deadline independently of the number of mutating proposal attempts.
	delay := replicatedFailoverRetryDelay(attempt)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

func replicatedFailoverRetryDelay(attempt int) time.Duration {
	shift := attempt
	if shift < 0 {
		shift = 0
	} else if shift > 4 {
		shift = 4
	}
	return 20 * time.Millisecond * time.Duration(uint64(1)<<uint(shift))
}

var replicatedBatchReadBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

var replicatedResponsePool = sync.Pool{
	New: func() any {
		return new(shardservice.ReplicatedResponse)
	},
}

type replicatedIntoRoundTripper interface {
	DoReplicatedInto(
		ctx context.Context,
		endpoint ReplicatedEndpoint,
		request *shardservice.ReplicatedRequest,
		dst *shardservice.ReplicatedResponse,
		payloadBuf *[]byte,
	) error
}

func (executor *ReplicatedExecutor) doReplicatedInto(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
	dst *shardservice.ReplicatedResponse,
	payloadBuf *[]byte,
) (*shardservice.ReplicatedResponse, error) {
	into, ok := executor.client.(replicatedIntoRoundTripper)
	if !ok || dst == nil {
		return executor.doReplicated(ctx, endpoint, request)
	}
	attemptCtx, cancel := tightenTimeout(ctx, executor.attemptTimeout)
	defer cancel()
	forwarded := request
	var pooledCopy *shardservice.ReplicatedRequest
	if authority, ok := serviceauthz.FromContext(ctx); ok && request.Authority != authority {
		pooledCopy = replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
		*pooledCopy = *request
		pooledCopy.Authority = authority
		forwarded = pooledCopy
	}
	if err := attachFrontendContinuation(attemptCtx, forwarded); err != nil {
		if pooledCopy != nil {
			*pooledCopy = shardservice.ReplicatedRequest{}
			replicatedRequestPool.Put(pooledCopy)
		}
		return nil, err
	}
	err := into.DoReplicatedInto(attemptCtx, endpoint, forwarded, dst, payloadBuf)
	if pooledCopy != nil {
		*pooledCopy = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(pooledCopy)
	}
	if err != nil {
		return nil, err
	}
	if dst.HasState &&
		(dst.State.Fence.MemberID != endpoint.Member ||
			dst.State.Fence.StoreID != endpoint.StoreID ||
			dst.State.Fence.NodeIncarnation != endpoint.NodeIncarnation) {
		return nil, ErrReplicatedRoute
	}
	return dst, nil
}

func (executor *ReplicatedExecutor) doReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	attemptCtx, cancel := tightenTimeout(ctx, executor.attemptTimeout)
	defer cancel()
	forwarded := request
	var pooledCopy *shardservice.ReplicatedRequest
	if authority, ok := serviceauthz.FromContext(ctx); ok && request.Authority != authority {
		pooledCopy = replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
		*pooledCopy = *request
		pooledCopy.Authority = authority
		forwarded = pooledCopy
	}
	if err := attachFrontendContinuation(attemptCtx, forwarded); err != nil {
		if pooledCopy != nil {
			*pooledCopy = shardservice.ReplicatedRequest{}
			replicatedRequestPool.Put(pooledCopy)
		}
		return nil, err
	}
	response, err := executor.client.DoReplicated(attemptCtx, endpoint, forwarded)
	if pooledCopy != nil {
		*pooledCopy = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(pooledCopy)
	}
	if err == nil && response != nil && response.HasState &&
		(response.State.Fence.MemberID != endpoint.Member ||
			response.State.Fence.StoreID != endpoint.StoreID ||
			response.State.Fence.NodeIncarnation != endpoint.NodeIncarnation) {
		return nil, ErrReplicatedRoute
	}
	return response, err
}

func validReplicatedLeaderHint(
	route ReplicatedRoute,
	endpoint ReplicatedEndpoint,
	state shardservice.ReplicatedMemberState,
) bool {
	return endpoint.Member != 0 && endpoint.Member == state.Fence.MemberID &&
		endpoint.StoreID == state.Fence.StoreID &&
		endpoint.NodeIncarnation == state.Fence.NodeIncarnation &&
		validReplicatedMemberState(state) &&
		state.LeaderID == state.Fence.MemberID &&
		state.Fence.Group == route.Group &&
		state.Fence.AllocationGeneration == route.AllocationGeneration &&
		replicatedObservedCommandMatches(route, state.Fence.Command) && state.Fence.Term != 0
}

func (executor *ReplicatedExecutor) discoverLeader(
	ctx context.Context,
	route ReplicatedRoute,
	preferred uint64,
	capability serviceauthz.Capability,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, error) {
	if endpoint, state, ok := executor.leaderHints.lookup(route); ok {
		// A hinted leader whose term another member proved over is not
		// started from again until it answers as leader.
		if !executor.leaderHintMissed(route, endpoint.Member) {
			return endpoint, state, nil
		}
		preferred = 0
	}
	return executor.discoverLeaderFresh(ctx, route, preferred, capability)
}

// discoverLeaderFresh always obtains a current authenticated handshake. It is
// required after any proposal outcome becomes unknown. A latency hint may
// choose the first probe, but cannot supply the retained proposal's fence.
func (executor *ReplicatedExecutor) discoverLeaderFresh(
	ctx context.Context,
	route ReplicatedRoute,
	preferred uint64,
	capability serviceauthz.Capability,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, error) {
	endpoint, state, err := executor.discoverLeaderOnce(ctx, route, preferred, capability)
	if err == nil {
		executor.leaderObserved(route, endpoint.Member)
	}
	if err == nil || !errors.Is(err, errReplicatedLeaderUnobserved) {
		return endpoint, state, err
	}
	// A complete authenticated sweep can finish before an election or restart
	// quarantine. Such a sweep submitted nothing and must not consume proposal
	// attempts. Allocate a timer only on this cold path, bounded by the caller
	// and the existing configured total attempt budget. Other failures do not
	// authorize a readiness retry.
	recoveryCtx, cancel := context.WithTimeout(ctx, time.Duration(executor.maxAttempts)*executor.attemptTimeout)
	defer cancel()
	for retry := 0; ; retry++ {
		if waitErr := waitReplicatedFailoverRetry(recoveryCtx, retry); waitErr != nil {
			return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(err, waitErr)
		}
		endpoint, state, err = executor.discoverLeaderOnce(recoveryCtx, route, preferred, capability)
		if err == nil {
			executor.leaderObserved(route, endpoint.Member)
		}
		if err == nil || !errors.Is(err, errReplicatedLeaderUnobserved) {
			return endpoint, state, err
		}
	}
}

func terminalReplicatedDiscoveryError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrReplicatedUnauthorized) || errors.Is(err, ErrReplicatedRoute)
}

func (executor *ReplicatedExecutor) discoverLeaderOnce(
	ctx context.Context,
	route ReplicatedRoute,
	preferred uint64,
	capability serviceauthz.Capability,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, error) {
	var scratch [ServingReplicaCount + 1]ReplicatedEndpoint
	candidates := routeDiscoveryCandidates(route, scratch[:0])
	if executor.parallelDiscovery() {
		endpoint, state, err := executor.discoverResponsiveLeader(ctx, route, candidates, preferred, capability, false)
		if err == nil {
			executor.leaderHints.publish(route, endpoint, state)
		}
		return endpoint, state, err
	}
	visited := uint64(0)
	member := preferred
	var joined error
	for probes := 0; probes < len(candidates); probes++ {
		endpoint, ordinal, ok := replicatedCandidate(candidates, member)
		if !ok || visited&(uint64(1)<<ordinal) != 0 {
			endpoint, ordinal, ok = firstUnvisitedCandidate(candidates, visited)
			if !ok {
				break
			}
		}
		visited |= uint64(1) << ordinal
		response, observedEndpoint, err := executor.probeReplicated(ctx, route, endpoint, capability)
		if err != nil {
			if provesCatalogBehind(err) {
				// The replica applied a newer committed route than this
				// catalog names; no member can serve the old one.
				return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, err
			}
			joined = errors.Join(joined, err)
			member = 0
			continue
		}
		if validReplicatedUnavailableWithoutState(response) {
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			member = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{},
				replicatedResponseRefusal(response)
		}
		if response == nil || response.Kind != shardservice.ReplicatedHandshake ||
			!validReplicatedResponseState(response) ||
			!validReplicatedNonterminalResponse(response) ||
			response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			response.State.Fence.MemberID != endpoint.Member {
			joined = errors.Join(joined, ErrReplicatedRoute)
			member = 0
			continue
		}
		if !replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			stale := replicatedStaleRoute(route, response.State.Fence.Command)
			if provesCatalogBehind(stale) {
				return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, stale
			}
			joined = errors.Join(joined, stale)
			member = 0
			continue
		}
		if response.State.LeaderID == response.State.Fence.MemberID {
			endpoint = observedEndpoint
			executor.leaderHints.publish(route, endpoint, response.State)
			return endpoint, response.State, nil
		}
		member = response.State.LeaderID
	}
	if joined == nil {
		joined = errReplicatedLeaderUnobserved
	}
	return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{},
		errors.Join(ErrReplicatedLeader, joined)
}

func routeDiscoveryCandidates(route ReplicatedRoute, dst []ReplicatedEndpoint) []ReplicatedEndpoint {
	dst = append(dst, route.Replicas...)
	if route.hasDiscoveryReplica && !replicatedRouteContainsMember(route, route.discoveryReplica.Member) {
		dst = append(dst, route.discoveryReplica)
	}
	return dst
}

func replicatedCandidate(candidates []ReplicatedEndpoint, member uint64) (ReplicatedEndpoint, int, bool) {
	for index, endpoint := range candidates {
		if endpoint.Member == member {
			return endpoint, index, true
		}
	}
	return ReplicatedEndpoint{}, 0, false
}

func firstUnvisitedCandidate(candidates []ReplicatedEndpoint, visited uint64) (ReplicatedEndpoint, int, bool) {
	for index, endpoint := range candidates {
		if visited&(uint64(1)<<index) == 0 {
			return endpoint, index, true
		}
	}
	return ReplicatedEndpoint{}, 0, false
}

// discoverMembershipLeaderFresh uses the same bounded transition directory as
// the move observer. A promoted target or not-yet-removed source may lead while
// absent from the serving data route.
func (executor *ReplicatedExecutor) discoverMembershipLeaderFresh(
	ctx context.Context,
	route ReplicatedMembershipRoute,
	preferred uint64,
	capability serviceauthz.Capability,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, error) {
	visited := uint8(0)
	member := preferred
	limit := len(route.Serving.Replicas)
	if route.extraControlEndpoint().Member != 0 {
		limit++
	}
	var joined error
	for probes := 0; probes < limit; probes++ {
		endpoint, ordinal, ok := replicatedMembershipEndpoint(route, member)
		if !ok || visited&(uint8(1)<<ordinal) != 0 {
			endpoint, ordinal, ok = firstUnvisitedReplicatedMembershipEndpoint(route, visited)
			if !ok {
				break
			}
		}
		visited |= uint8(1) << ordinal
		response, observedEndpoint, err := executor.probeReplicated(ctx, route.Serving, endpoint, capability)
		if err != nil {
			joined = errors.Join(joined, err)
			member = 0
			continue
		}
		if validReplicatedUnavailableWithoutState(response) {
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			member = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{},
				replicatedResponseRefusal(response)
		}
		if response == nil || response.Kind != shardservice.ReplicatedHandshake ||
			!validReplicatedResponseState(response) ||
			!validReplicatedNonterminalResponse(response) ||
			response.State.Fence.Group != route.Serving.Group ||
			response.State.Fence.AllocationGeneration != route.Serving.AllocationGeneration ||
			response.State.Fence.Command != route.Serving.Command ||
			response.State.Fence.MemberID != endpoint.Member {
			joined = errors.Join(joined, ErrReplicatedRoute)
			member = 0
			continue
		}
		if response.State.LeaderID == response.State.Fence.MemberID {
			return observedEndpoint, response.State, nil
		}
		member = response.State.LeaderID
	}
	return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{},
		errors.Join(ErrReplicatedLeader, joined)
}

func validReplicatedResponseState(response *shardservice.ReplicatedResponse) bool {
	return response != nil && response.HasState &&
		validReplicatedMemberState(response.State)
}

func validReplicatedMemberState(state shardservice.ReplicatedMemberState) bool {
	return validReplicatedCatalogGroup(state.Fence.Group) &&
		state.Fence.AllocationGeneration != 0 && state.Fence.Command.Valid() &&
		state.Fence.MemberID != 0 && state.Fence.StoreID != ([16]byte{}) &&
		state.Fence.NodeIncarnation != 0 && state.Fence.Term != 0 &&
		state.Commit >= state.Applied && state.Applied >= state.CheckpointApplied
}

func validReplicatedNonterminalResponse(response *shardservice.ReplicatedResponse) bool {
	return response != nil && response.Refusal == shardservice.ReplicatedRefusalNone &&
		response.RequestDigest == ([sha256.Size]byte{}) &&
		response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
		response.ReadApplied == 0 && len(response.Value) == 0
}

func validReplicatedWriteResponseFields(response *shardservice.ReplicatedResponse) bool {
	return response != nil && response.ReadApplied == 0 && len(response.Value) == 0
}

func validReplicatedUnavailableWithoutState(
	response *shardservice.ReplicatedResponse,
) bool {
	return response != nil && response.Kind == shardservice.ReplicatedRefusal &&
		response.Refusal == shardservice.ReplicatedRefusalUnavailable &&
		!response.HasState && response.State == (shardservice.ReplicatedMemberState{}) &&
		response.RequestDigest == ([sha256.Size]byte{}) &&
		response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
		response.ReadApplied == 0 && len(response.Value) == 0
}

// validReplicatedTerminalWithoutState reports a state-free refusal that ends
// the operation on any replica: the caller is not authorized, or the server's
// resource watermark is tripped. Neither is a leadership or routing signal,
// so callers return it without rediscovery or hint invalidation.
func validReplicatedTerminalWithoutState(
	response *shardservice.ReplicatedResponse,
) bool {
	return response != nil && response.Kind == shardservice.ReplicatedRefusal &&
		(response.Refusal == shardservice.ReplicatedRefusalUnauthorized ||
			response.Refusal.ResourcePressure()) &&
		!response.HasState && response.State == (shardservice.ReplicatedMemberState{}) &&
		response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
		response.ReadApplied == 0 && len(response.Value) == 0
}

func validReplicatedWritePreAdmissionRefusal(
	response *shardservice.ReplicatedResponse,
	code shardservice.ReplicatedRefusalCode,
	membership bool,
) bool {
	if response == nil || response.Kind != shardservice.ReplicatedRefusal ||
		response.Refusal != code || response.Outcome != (raftserve.Outcome{}) ||
		response.RequestDigest != ([sha256.Size]byte{}) ||
		len(response.Completion) != 0 || response.ReadApplied != 0 || len(response.Value) != 0 {
		return false
	}
	if membership {
		switch code {
		case shardservice.ReplicatedRefusalAdmissionBound,
			shardservice.ReplicatedRefusalUnavailable,
			shardservice.ReplicatedRefusalMembershipUnauthorized,
			shardservice.ReplicatedRefusalMembershipStale,
			shardservice.ReplicatedRefusalMembershipMalformed,
			shardservice.ReplicatedRefusalMembershipNotCaughtUp:
			return true
		default:
			return false
		}
	}
	switch code {
	case shardservice.ReplicatedRefusalStaleFence,
		shardservice.ReplicatedRefusalAdmissionBound,
		shardservice.ReplicatedRefusalProposalRefused,
		shardservice.ReplicatedRefusalUnavailable,
		shardservice.ReplicatedRefusalUnauthorized,
		shardservice.ReplicatedRefusalExecutionPinRefused,
		shardservice.ReplicatedRefusalRowLocked,
		shardservice.ReplicatedRefusalDeadlock,
		shardservice.ReplicatedRefusalRouteGateDraining,
		shardservice.ReplicatedRefusalTransactionLive:
		return true
	default:
		return false
	}
}

func validReplicatedReadRefusal(
	response *shardservice.ReplicatedResponse,
	code shardservice.ReplicatedRefusalCode,
) bool {
	if response == nil || response.Kind != shardservice.ReplicatedRefusal ||
		response.Refusal != code || response.Outcome != (raftserve.Outcome{}) ||
		response.RequestDigest != ([sha256.Size]byte{}) ||
		len(response.Completion) != 0 || response.ReadApplied != 0 || len(response.Value) != 0 {
		return false
	}
	switch code {
	case shardservice.ReplicatedRefusalStaleFence,
		shardservice.ReplicatedRefusalAdmissionBound,
		shardservice.ReplicatedRefusalUnavailable,
		shardservice.ReplicatedRefusalReadBehind,
		shardservice.ReplicatedRefusalReadBufferBound,
		shardservice.ReplicatedRefusalReadIntentActive,
		shardservice.ReplicatedRefusalUnauthorized,
		shardservice.ReplicatedRefusalRowLocked,
		shardservice.ReplicatedRefusalDeadlock:
		return true
	default:
		return false
	}
}

func validReplicatedAppliedRefusal(response *shardservice.ReplicatedResponse) bool {
	if response == nil || response.Kind != shardservice.ReplicatedRefusal ||
		response.Refusal != shardservice.ReplicatedRefusalDeterministic ||
		len(response.Completion) != 0 || response.Outcome.AppliedIndex == 0 ||
		response.Outcome.CompletionAppliedSequence != 0 ||
		response.Outcome.CompletionBytes != 0 ||
		response.ReadApplied != 0 || len(response.Value) != 0 ||
		response.State.Applied < response.Outcome.AppliedIndex {
		return false
	}
	return response.Outcome.Code > raftserve.OutcomeCompletion &&
		response.Outcome.Code < raftserve.OutcomeProposalRefused
}

func validReplicatedRoute(route ReplicatedRoute) bool {
	if route.Distribution == "" || route.Shard == "" ||
		!validReplicatedCatalogGroup(route.Group) || route.AllocationGeneration == 0 ||
		!route.Command.Valid() || route.RangeIdentity == (replication.Digest{}) ||
		route.LineageDigest == (replication.Digest{}) ||
		route.ForwardingRuleDigest == (replication.Digest{}) ||
		len(route.Replicas) == 0 || len(route.Replicas) > AbsoluteMaxReplicatedRouteMembers {
		return false
	}
	for index, endpoint := range route.Replicas {
		if endpoint.Member == 0 || endpoint.Node == (rafttransport.NodeID{}) ||
			endpoint.StoreID == ([16]byte{}) || endpoint.NodeIncarnation == 0 ||
			endpoint.NativeEndpoint == "" || endpoint.Address == "" {
			return false
		}
		for prior := 0; prior < index; prior++ {
			if route.Replicas[prior].Member == endpoint.Member ||
				route.Replicas[prior].Node == endpoint.Node ||
				route.Replicas[prior].StoreID == endpoint.StoreID ||
				route.Replicas[prior].NativeEndpoint == endpoint.NativeEndpoint ||
				route.Replicas[prior].Address == endpoint.Address {
				return false
			}
		}
	}
	if !route.hasDiscoveryReplica {
		return route.discoveryReplica == (ReplicatedEndpoint{})
	}
	if !validReplicatedEndpoint(route.discoveryReplica) {
		return false
	}
	for _, serving := range route.Replicas {
		if serving.Member == route.discoveryReplica.Member || serving.Node == route.discoveryReplica.Node ||
			serving.StoreID == route.discoveryReplica.StoreID ||
			serving.NativeEndpoint == route.discoveryReplica.NativeEndpoint ||
			serving.Address == route.discoveryReplica.Address {
			return false
		}
	}
	return true
}

func validReplicatedMembershipRoute(route ReplicatedMembershipRoute) bool {
	if !validReplicatedRoute(route.Serving) || len(route.Serving.Replicas) != ServingReplicaCount {
		return false
	}
	if !route.HasEnrolledTarget && route.EnrolledTarget != (ReplicatedEndpoint{}) ||
		route.HasEnrolledTarget && route.RetiringSource != (ReplicatedEndpoint{}) {
		return false
	}
	target := route.extraControlEndpoint()
	if target == (ReplicatedEndpoint{}) {
		return !route.HasEnrolledTarget
	}
	if !validReplicatedEndpoint(target) {
		return false
	}
	for _, serving := range route.Serving.Replicas {
		if serving.Member == target.Member || serving.Node == target.Node ||
			serving.StoreID == target.StoreID ||
			serving.NativeEndpoint == target.NativeEndpoint || serving.Address == target.Address {
			return false
		}
	}
	return true
}

func validReplicatedEndpoint(endpoint ReplicatedEndpoint) bool {
	return endpoint.Member != 0 && endpoint.Node != (rafttransport.NodeID{}) &&
		endpoint.StoreID != ([16]byte{}) && endpoint.NodeIncarnation != 0 &&
		endpoint.NativeEndpoint != "" && endpoint.Address != ""
}

func commandMatchesRoute(command []byte, route ReplicatedRoute) bool {
	view, err := replication.OpenCommand(command)
	return err == nil && commandViewMatchesRoute(view, route)
}

func commandViewMatchesRoute(view replication.CommandView, route ReplicatedRoute) bool {
	if catalogBootstrapRoute(route) && raftservice.CatalogCommandReplayMatchesFence(view,
		raftservice.ServingFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration, Command: route.Command}) {
		return true
	}
	return view.ClusterID == route.Group.ClusterID &&
		view.ClusterIncarnation == route.Group.ClusterIncarnation &&
		view.TopologyRecoveryEpoch == route.Group.TopologyRecoveryEpoch &&
		string(view.Distribution) == string(route.Distribution) &&
		string(view.Shard) == string(route.Shard) &&
		view.ShardIncarnation == route.Group.ShardIncarnation &&
		view.GroupID == route.Group.GroupID &&
		view.AllocationGeneration == route.AllocationGeneration &&
		replication.CommandMembershipMatches(view.AuthorityClass, view.ReplicaSetVersion, route.Command.ReplicaSetVersion) &&
		view.ActivePolicyGeneration == route.Command.ActivePolicyGeneration &&
		view.ProtectionEpoch == route.Command.ProtectionEpoch &&
		view.OwnershipEpoch == route.Command.OwnershipEpoch &&
		view.SchemaGeneration == route.Command.SchemaGeneration &&
		view.RoutingVersion == route.Command.RoutingVersion &&
		view.RouteGeneration == route.Command.RouteGeneration
}

func replicatedEndpoint(
	route ReplicatedRoute,
	member uint64,
) (ReplicatedEndpoint, int, bool) {
	for index, endpoint := range route.Replicas {
		if endpoint.Member == member {
			return endpoint, index, true
		}
	}
	return ReplicatedEndpoint{}, 0, false
}

func replicatedRouteContainsMember(route ReplicatedRoute, member uint64) bool {
	_, _, found := replicatedEndpoint(route, member)
	return found
}

func replicatedMembershipEndpoint(
	route ReplicatedMembershipRoute,
	member uint64,
) (ReplicatedEndpoint, uint8, bool) {
	if endpoint, ordinal, ok := replicatedEndpoint(route.Serving, member); ok {
		return endpoint, uint8(ordinal), true
	}
	if extra := route.extraControlEndpoint(); extra.Member != 0 && extra.Member == member {
		return extra, uint8(len(route.Serving.Replicas)), true
	}
	return ReplicatedEndpoint{}, 0, false
}

func firstUnvisitedReplicatedMembershipEndpoint(
	route ReplicatedMembershipRoute,
	visited uint8,
) (ReplicatedEndpoint, uint8, bool) {
	for index, endpoint := range route.Serving.Replicas {
		if visited&(uint8(1)<<uint8(index)) == 0 {
			return endpoint, uint8(index), true
		}
	}
	ordinal := uint8(len(route.Serving.Replicas))
	if extra := route.extraControlEndpoint(); extra.Member != 0 && visited&(uint8(1)<<ordinal) == 0 {
		return extra, ordinal, true
	}
	return ReplicatedEndpoint{}, 0, false
}

func nextReplicatedMember(route ReplicatedRoute, member uint64) uint64 {
	_, ordinal, found := replicatedEndpoint(route, member)
	if !found || len(route.Replicas) < 2 {
		return 0
	}
	return route.Replicas[(ordinal+1)%len(route.Replicas)].Member
}
