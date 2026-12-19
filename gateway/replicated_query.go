package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

// ShardTransport keeps routing, bounded fan-out and merge in one executor.
type ShardTransport interface {
	Do(context.Context, string, *shardservice.ShardRequest) (*shardservice.ShardResponse, error)
	DoBatches(context.Context, string, *shardservice.ShardRequest, func(*shardservice.ShardResponse) error) error
}

type replicatedSQLSnapshotKey struct{}

var ErrReplicatedSQLPlanUnsupported = errors.New("gateway: RF3 SQL does not yet support global-index or repartition exchange plans")

type replicatedSQLAttempt struct {
	snapshot         *Snapshot
	skipObservations bool
	directTarget     *shardservice.DirectSQLTarget
	endpoints        [ServingReplicaCount]ReplicatedEndpoint
	result           Result
	mu               sync.Mutex
	observations     []ReplicatedGroupReadObservation
}

func (a *replicatedSQLAttempt) resultObservations() []ReplicatedGroupReadObservation {
	if a.skipObservations {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	slices.SortFunc(a.observations, func(x, y ReplicatedGroupReadObservation) int { return bytes.Compare(x.RouteID[:], y.RouteID[:]) })
	return a.observations
}

// ReplicatedSQLTransport routes each physical read to its RF3 leader using the
// exact catalog generation pinned by Executor, never a freshly resolved route.
type ReplicatedSQLTransport struct{ Executor *ReplicatedExecutor }

func (transport *ReplicatedSQLTransport) Do(ctx context.Context, _ string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	resp, _, err := transport.DoTyped(ctx, "", req)
	return resp, err
}

func (transport *ReplicatedSQLTransport) DoTyped(ctx context.Context, _ string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, []query.Cell, error) {
	if transport == nil || transport.Executor == nil || req == nil || ctx == nil {
		return nil, nil, ErrReplicatedRoute
	}
	attempt, ok := ctx.Value(replicatedSQLSnapshotKey{}).(*replicatedSQLAttempt)
	if !ok {
		return nil, nil, ErrNoCatalog
	}
	var epSlice []ReplicatedEndpoint
	if attempt.directTarget != nil {
		epSlice = attempt.endpoints[:0]
	} else {
		var endpoints [ServingReplicaCount]ReplicatedEndpoint
		epSlice = endpoints[:0]
	}
	route, ok := attempt.snapshot.ResolveReplicatedRoute(req.Distribution, req.Shard, epSlice)
	// The planner stamps the pinned manifest's version. A command fence keeps
	// the routing version of its own shard's last ownership transition, so it
	// trails the manifest whenever another shard of the distribution moved or
	// split later. The exact allocation and ownership epoch identify the
	// target; only a fence ahead of the manifest belongs to another catalog.
	planned := req.RoutingVersion
	if !ok || route.AllocationGeneration != uint64(req.AllocationGeneration) ||
		route.Command.RoutingVersion > uint64(planned) || route.Command.OwnershipEpoch != uint64(req.OwnershipEpoch) {
		return nil, nil, ErrStaleGeneration
	}
	// The shard admits the statement against its own fence. The shell is used
	// synchronously, so the fence's version is stamped for this dispatch only.
	req.RoutingVersion = distribution.RoutingVersion(route.Command.RoutingVersion)
	// The shard evaluates with the extensions of the generation this
	// statement routed against, never with state of its own.
	req.Extensions = attempt.snapshot.extensionImage()
	response, cells, err := transport.Executor.QuerySQLDirect(ctx, route, req, attempt.directTarget)
	req.RoutingVersion, req.Extensions = planned, ""
	return response, cells, err
}

// DoBatches splits a fully admitted bounded native result into the existing
// merger's fragments. No provisional rows escape a failed RF3 read.
func (transport *ReplicatedSQLTransport) DoBatches(ctx context.Context, address string, req *shardservice.ShardRequest, consume func(*shardservice.ShardResponse) error) error {
	if err := validateBatchCall(req, consume); err != nil {
		return err
	}
	copy := *req
	copy.RowBatch = shardservice.RowBatchRequest{}
	result, err := transport.Do(ctx, address, &copy)
	if err != nil {
		return err
	}
	if result.Kind == shardservice.ResponseError {
		return shardError(result)
	}
	var sequence uint32
	batchRows := int(req.RowBatch.BatchRows)
	if len(result.Columns) > 0 {
		batchRows = min(batchRows, int(shardservice.MaxRowBatchCells)/len(result.Columns))
	}
	if batchRows == 0 {
		return ErrResultLimit
	}
	for start := 0; ; {
		end, size := start, 0
		for end < len(result.Rows) && end-start < batchRows {
			rowBytes := 0
			for _, cell := range result.Rows[end] {
				rowBytes++
				if !cell.Null {
					rowBytes += 4 + len(cell.Bytes)
				}
			}
			if rowBytes > int(req.RowBatch.BatchBytes) {
				return ErrResultLimit
			}
			if size+rowBytes > int(req.RowBatch.BatchBytes) {
				break
			}
			size += rowBytes
			end++
		}
		batch := &shardservice.ShardResponse{Kind: shardservice.ResponseRowBatch, Rows: result.Rows[start:end],
			RowBatch: shardservice.RowBatchReply{Sequence: sequence, ColumnCount: uint32(len(result.Columns)), Final: end == len(result.Rows)}}
		if sequence == 0 {
			batch.Columns = result.Columns
		}
		if batch.RowBatch.Final {
			batch.SetObservedTimestamp(result.ObservedTimestamp())
		}
		if err := consume(batch); err != nil {
			return err
		}
		if end == len(result.Rows) {
			return nil
		}
		start = end
		sequence++
	}
}

// replicatedCallPool recycles the ~750 B per-query call shell. QuerySQL
// owns the shell for exactly its duration (attempts are sequential, the
// envelope encoder only reads, and the reply never aliases the call), so a
// full scrub on release is sufficient discipline.
var replicatedCallPool = sync.Pool{New: func() any { return &shardservice.ReplicatedCall{} }}

func getReplicatedCall() *shardservice.ReplicatedCall {
	return replicatedCallPool.Get().(*shardservice.ReplicatedCall)
}

func putReplicatedCall(call *shardservice.ReplicatedCall) {
	*call = shardservice.ReplicatedCall{}
	replicatedCallPool.Put(call)
}

func (executor *ReplicatedExecutor) QuerySQL(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	resp, _, err := executor.QuerySQLTyped(ctx, route, req)
	return resp, err
}

func (executor *ReplicatedExecutor) QuerySQLTyped(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest) (*shardservice.ShardResponse, []query.Cell, error) {
	return executor.QuerySQLDirect(ctx, route, req, nil)
}

func (executor *ReplicatedExecutor) QuerySQLDirect(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest, directTarget *shardservice.DirectSQLTarget) (*shardservice.ShardResponse, []query.Cell, error) {
	return executor.querySQLDirect(ctx, route, req, directTarget, nil)
}

// observed receives the actual applied index of the data cut, which can
// precede the serving state's latest applied index.
func (executor *ReplicatedExecutor) querySQLDirect(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest, directTarget *shardservice.DirectSQLTarget, observed *uint64) (*shardservice.ShardResponse, []query.Cell, error) {
	if executor == nil || executor.client == nil || ctx == nil || req == nil || !validReplicatedRoute(route) {
		return nil, nil, ErrReplicatedRoute
	}
	// A live graph continuation already has this group's quorum-confirmed
	// index. Send it to the leader with that floor and check the returned
	// index for exact equality in liveGraphCatalog.read.
	if req.ReadPolicy == shardservice.ReadFollower && !(observed != nil && req.GraphRead.Present() && req.ReadAppliedFloor != 0) {
		// One leader barrier per target group, then a follower leg; see
		// queryFollowerSQLDirect. ReadStale takes the same path only when its
		// cut is not closed on the last candidate (queryStaleThroughLeader);
		// ReadStrong is unaffected.
		return executor.queryFollowerSQLDirect(ctx, route, req, directTarget)
	}
	if observed == nil || !req.GraphRead.Present() {
		route.membershipStable = true
	}
	// The shell is plan-owned, used synchronously, and scrubbed on release,
	// so stamping the authority in place (as the route stage already does
	// for the other per-dispatch fields) saves a ~1KB struct copy per query.
	if authority, ok := serviceauthz.FromContext(ctx); ok {
		req.Authority = authority
	}
	size, err := shardservice.RequestFrameBytes(req)
	if err != nil {
		return nil, nil, err
	}
	if size > shardservice.MaxReplicatedSQLRequestBytes {
		return nil, nil, ErrResultLimit
	}
	// The call shell comes from a pool and is built once: attempts are
	// sequential and restamp only the per-attempt fence in place. The pool
	// saves the ~750 B shell alloc per query; the full scrub on release
	// (not field reasoning) keeps pooled shells exact across shapes. (The
	// envelope copy in semanticCallToWire stays: callers retain the
	// envelope by pinned contract.)
	call := getReplicatedCall()
	call.Request.Operation = shardservice.ReplicatedQueryLeader
	call.Request.Authority = req.Authority
	call.Request.Capability = serviceauthz.CapabilityDataRead
	call.Request.MaxValueBytes = shardservice.MaxReplicatedSQLResultBytes
	call.SQL = req
	call.SQLFrameBytes = size
	call.DirectSQL = directTarget
	defer putReplicatedCall(call)
	preferred := route.Replicas[0].Member
	fallbackToLeader := false
	var skippedFollowers [ServingReplicaCount]uint64
	skippedCount := 0
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		var (
			endpoint ReplicatedEndpoint
			state    shardservice.ReplicatedMemberState
		)
		targetedFollower := false
		if req.ReadPolicy == shardservice.ReadStale && !fallbackToLeader {
			endpoint, state, err = executor.discoverFollowerOrReplica(ctx, route, attempt, serviceauthz.CapabilityDataRead, skippedFollowers[:skippedCount], replicaReadStale)
			targetedFollower = err == nil && state.LeaderID != state.Fence.MemberID
		} else {
			endpoint, state, err = executor.discoverLeader(ctx, route, preferred, serviceauthz.CapabilityDataRead)
		}
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return nil, nil, joined
			}
			preferred = 0
			continue
		}
		if directTarget != nil {
			directTarget.Populated = false
		}
		call.Request.Fence = state.Fence
		// A leader read is watched: if its hinted leader's term is proven
		// over, it is aborted and retried below through the failure path.
		callCtx := ctx
		var watch *leaderWatch
		if !targetedFollower {
			callCtx, watch = executor.watchLeaderCall(ctx, route, state, serviceauthz.CapabilityDataRead, leaderCallRead)
		}
		reply, err := executor.doReplicatedCall(callCtx, endpoint, call)
		if watch != nil {
			watch.finish(err == nil)
		}
		if err != nil {
			if !targetedFollower {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if reply == nil {
			return nil, nil, ErrReplicatedRoute
		}
		response := &reply.Response
		if validReplicatedTerminalWithoutState(response) {
			return nil, nil, &ReplicatedRefusalError{Code: response.Refusal}
		}
		if validReplicatedUnavailableWithoutState(response) {
			if !targetedFollower {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			joined = errors.Join(joined, &ReplicatedRefusalError{Code: response.Refusal})
			preferred = 0
			continue
		}
		if !validReplicatedResponseState(response) || response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration || !replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			return nil, nil, ErrStaleGeneration
		}
		switch response.Kind {
		case shardservice.ReplicatedQueryResult:
			// A strong graph page may replace a barrier. Require the same
			// leader, fence and committed index proof as a bare barrier.
			if observed != nil && req.GraphRead.Present() && req.ReadPolicy == shardservice.ReadStrong &&
				(response.State.Fence != state.Fence || response.State.LeaderID != response.State.Fence.MemberID || response.ReadApplied > response.State.Commit) {
				return nil, nil, ErrReplicatedRoute
			}
			if response.Refusal != shardservice.ReplicatedRefusalNone || response.RequestDigest != ([sha256.Size]byte{}) ||
				response.Outcome != (raftserve.Outcome{}) || len(response.Completion) != 0 ||
				response.ReadApplied == 0 || response.ReadApplied > response.State.Applied ||
				(len(response.Value) != 0 && (len(response.Value) < 5 || len(response.Value) > shardservice.MaxReplicatedSQLResultBytes)) || reply.SQL == nil {
				return nil, nil, ErrReplicatedRoute
			}
			result := reply.SQL
			if result.Kind != shardservice.ResponseRows && result.Kind != shardservice.ResponseError {
				return nil, nil, ErrReplicatedRoute
			}
			if result.Kind == shardservice.ResponseError {
				if req.ReadPolicy == shardservice.ReadStale && result.ErrorKind == shardservice.ErrorReadHistoryUnavailable {
					// Each replica keeps its own before-image window, so the
					// leader's may still reach the timestamp; try it once. A
					// refusal is never retried at the same replica: waiting
					// cannot restore history.
					if response.State.LeaderID != response.State.Fence.MemberID && !fallbackToLeader &&
						attempt+1 < executor.maxAttempts {
						fallbackToLeader = true
						preferred = response.State.LeaderID
						joined = errors.Join(joined, shardError(result))
						continue
					}
					return nil, nil, shardError(result)
				}
				if req.ReadPolicy == shardservice.ReadStale && result.ErrorKind == shardservice.ErrorReadCutNotClosed {
					if targetedFollower && attempt+1 < executor.maxAttempts && skippedCount+1 < len(route.Replicas)-1 {
						if skippedCount < len(skippedFollowers) {
							skippedFollowers[skippedCount] = endpoint.Member
							skippedCount++
						}
						preferred = response.State.LeaderID
						joined = errors.Join(joined, shardError(result))
						continue
					}
					if req.ReadAsOf {
						// Strict AS OF SYSTEM TIME: try the leader replica's before-image
						// window once if we haven't yet, otherwise fail closed instead of
						// falling back to a latest-state ReadStrong query.
						if !fallbackToLeader && attempt+1 < executor.maxAttempts {
							fallbackToLeader = true
							preferred = response.State.LeaderID
							joined = errors.Join(joined, shardError(result))
							continue
						}
						return nil, nil, shardError(result)
					}
					// The last candidate, follower or leader replica, has not
					// closed the cut: an idle group's watermark is frozen.
					return executor.queryStaleThroughLeader(ctx, route, req, directTarget)
				}
				return nil, nil, shardError(result)
			}
			if execution, ok := ctx.Value(replicatedSQLSnapshotKey{}).(*replicatedSQLAttempt); ok && !execution.skipObservations {
				execution.mu.Lock()
				execution.observations = append(execution.observations, ReplicatedGroupReadObservation{Group: route.Group, RouteID: replicatedRouteID(route), Applied: response.ReadApplied, Retries: attempt})
				execution.mu.Unlock()
			}
			servedByLeader := response.State.LeaderID == response.State.Fence.MemberID
			if servedByLeader {
				executor.leaderHints.publish(route, endpoint, response.State)
			}
			if req.ReadPolicy == shardservice.ReadStale {
				// The two-leg paths re-enter here only as ReadStrong, so a
				// ReadStale success is always a closed-timestamp read.
				if servedByLeader {
					executor.readServing.staleLeaderClosed.Add(1)
				} else {
					executor.readServing.staleFollowerClosed.Add(1)
				}
			}
			if observed != nil {
				*observed = response.ReadApplied
			}
			return result, reply.TypedCells, nil
		case shardservice.ReplicatedNotLeader:
			if !validReplicatedNonterminalResponse(response) {
				return nil, nil, ErrReplicatedRoute
			}
			if targetedFollower {
				fallbackToLeader = true
			} else {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			preferred = response.State.LeaderID
		case shardservice.ReplicatedRefusal:
			if !validReplicatedReadRefusal(response, response.Refusal) {
				return nil, nil, ErrReplicatedRoute
			}
			if response.Refusal == shardservice.ReplicatedRefusalReadBehind && targetedFollower && attempt+1 < executor.maxAttempts {
				if skippedCount < len(skippedFollowers) {
					skippedFollowers[skippedCount] = endpoint.Member
					skippedCount++
				}
				preferred = response.State.LeaderID
				joined = errors.Join(joined, &ReplicatedRefusalError{Code: response.Refusal})
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalReadBehind && req.ReadPolicy == shardservice.ReadStale {
				if req.ReadAsOf {
					if !fallbackToLeader && attempt+1 < executor.maxAttempts {
						fallbackToLeader = true
						preferred = response.State.LeaderID
						joined = errors.Join(joined, &ReplicatedRefusalError{Code: response.Refusal})
						continue
					}
					return nil, nil, &ReplicatedRefusalError{Code: response.Refusal}
				}
				// Follower lag on the last attempt is never surfaced while a
				// leader can answer.
				return executor.queryStaleThroughLeader(ctx, route, req, directTarget)
			}
			if response.Refusal == shardservice.ReplicatedRefusalAdmissionBound {
				// A reachable member whose SQL read admission is full: the
				// shard reports a request that can never fit as a buffer
				// bound, so this one is retried on the same member after the
				// bounded backoff and, once retries run out, is a retryable
				// overload rather than a lost leader.
				if attempt+1 >= executor.maxAttempts {
					return nil, nil, newReplicatedReadOverloadError()
				}
				preferred = endpoint.Member
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return nil, nil, errors.Join(&ReplicatedRefusalError{Code: response.Refusal}, err)
				}
				continue
			}
			if response.Refusal != shardservice.ReplicatedRefusalStaleFence {
				return nil, nil, &ReplicatedRefusalError{Code: response.Refusal}
			}
			if !targetedFollower {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			preferred = response.State.LeaderID
		default:
			return nil, nil, ErrReplicatedRoute
		}
	}
	return nil, nil, errors.Join(ErrReplicatedLeader, joined)
}

// discoverFollowerOrReplica probes replicas in route for a replica read,
// preferring a follower replica to offload the leader while falling back to
// any live replica (including the leader) if no follower answers. Candidates
// are probed in health order and a slow probe is hedged by the next
// candidate (see replicated_replica_hedge.go); class only labels the hedge
// counters.
func (executor *ReplicatedExecutor) discoverFollowerOrReplica(
	ctx context.Context,
	route ReplicatedRoute,
	attempt int,
	capability serviceauthz.Capability,
	skipFollowers []uint64,
	class replicaReadClass,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, error) {
	if len(route.Replicas) == 0 || len(route.Replicas) > AbsoluteMaxReplicatedRouteMembers {
		return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, ErrReplicatedRoute
	}
	var (
		leaderEndpoint ReplicatedEndpoint
		leaderState    shardservice.ReplicatedMemberState
		leaderKey      uint64
		haveLeader     bool
		joined         error
		order          [AbsoluteMaxReplicatedRouteMembers]uint8
		keys           [AbsoluteMaxReplicatedRouteMembers]uint64
	)
	count := executor.replicaProbeOrder(route, attempt, skipFollowers, &order, &keys)
	for next := 0; next < count; {
		primary, primaryKey := order[next], keys[next]
		next++
		var hedge *ReplicatedEndpoint
		var hedgeKey uint64
		if next < count {
			hedge, hedgeKey = &route.Replicas[order[next]], keys[next]
		}
		// Once the leader has answered, a follower probed alone is waited
		// for no longer than a hedge delay of the slower of the two: the
		// leader's answer is the hedge already in hand.
		var settle time.Duration
		if haveLeader {
			primaryEWMA, _ := executor.replicaHealth.health(primaryKey)
			leaderEWMA, _ := executor.replicaHealth.health(leaderKey)
			settle = replicaHedgeDelay(max(primaryEWMA, leaderEWMA))
		}
		result, hedged := executor.probeHedged(ctx, route, capability, class,
			route.Replicas[primary], primaryKey, hedge, hedgeKey, settle)
		answeredKey := primaryKey
		if hedged && result.err == nil && result.observed.Member == hedge.Member {
			answeredKey = hedgeKey
		}
		if hedged {
			next++
		}
		resp, observed, err := result.response, result.observed, result.err
		if err != nil {
			joined = errors.Join(joined, err)
			continue
		}
		if validReplicatedTerminalWithoutState(resp) {
			return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, &ReplicatedRefusalError{Code: resp.Refusal}
		}
		if resp == nil || !validReplicatedResponseState(resp) {
			continue
		}
		if resp.State.Fence.Group != route.Group ||
			resp.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			!replicatedObservedCommandMatches(route, resp.State.Fence.Command) {
			return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, ErrStaleGeneration
		}
		if resp.State.LeaderID != resp.State.Fence.MemberID {
			return observed, resp.State, nil
		}
		if !haveLeader {
			leaderEndpoint, leaderState, leaderKey, haveLeader = observed, resp.State, answeredKey, true
		}
	}
	if haveLeader {
		return leaderEndpoint, leaderState, nil
	}
	return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined)
}
