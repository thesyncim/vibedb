package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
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
	Refusal    replicatedstate.MutationRefusal
	HasRefusal bool
	// ReturnDocs carries the optional encoded raftmodel ReturnDocs frame.
	ReturnDocs []byte
	State      shardservice.ReplicatedMemberState
	Retries    int
}

func replicatedRequestDigest(command []byte) [sha256.Size]byte {
	return sha256.Sum256(command)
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
