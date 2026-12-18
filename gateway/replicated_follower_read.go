package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

// queryFollowerSQLDirect serves one ReadFollower query for one target group
// in two legs:
//
//  1. a data-free leader barrier returns a floor I that is at least the
//     group's commit index when this read was invoked;
//  2. a follower replica serves the read once its applied index reaches I.
//
// A committed index names one entry of the group's one log, so any replica
// with applied >= I holds every write acknowledged before the read began: the
// follower needs neither a clock nor the leader's identity, and a leader
// change after the barrier leaves I valid. I is obtained afresh for every
// call and never reused for a later read. When no follower can serve within
// its sub-deadline (lagging, unreachable, refusing) the read is served by the
// leader instead; a follower-lag condition is never surfaced while a leader
// answers.
func (executor *ReplicatedExecutor) queryFollowerSQLDirect(
	ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest,
	directTarget *shardservice.DirectSQLTarget,
) (*shardservice.ShardResponse, []query.Cell, error) {
	return executor.queryTwoLegSQLDirect(ctx, route, req, directTarget, false)
}

// queryStaleThroughLeader serves a ReadStale read whose cut no replica has
// closed (an idle group's commit clock does not move, or every follower lags)
// through the same two-leg path. A linearizable read is at least as fresh as
// any stale cut. Its barrier carries the stale-read demand, which has the
// leader append one clock tick, so the next stale read of this group can
// again be served with zero leader contact while a group nobody reads stale
// appends nothing. ErrorReadCutNotClosed is never surfaced while a
// leader answers.
func (executor *ReplicatedExecutor) queryStaleThroughLeader(
	ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest,
	directTarget *shardservice.DirectSQLTarget,
) (*shardservice.ShardResponse, []query.Cell, error) {
	return executor.queryTwoLegSQLDirect(ctx, route, req, directTarget, true)
}

func (executor *ReplicatedExecutor) queryTwoLegSQLDirect(
	ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest,
	directTarget *shardservice.DirectSQLTarget, staleDemand bool,
) (*shardservice.ShardResponse, []query.Cell, error) {
	// A caller-supplied floor could only come from an earlier barrier, which
	// may predate writes acknowledged before this read was invoked.
	if req.ReadAppliedFloor != 0 {
		return nil, nil, ErrReplicatedRoute
	}
	route.membershipStable = true
	// The request shell is caller-owned and may be pooled: restore exactly the
	// caller's policy, whichever leg last rewrote it.
	policy, deadline := req.ReadPolicy, req.Deadline
	defer func() {
		req.ReadPolicy, req.ReadAppliedFloor, req.Deadline = policy, 0, deadline
	}()
	floor, err := executor.replicatedReadBarrier(ctx, route, req.Authority, staleDemand)
	if err != nil {
		return nil, nil, err
	}
	class := replicaReadFollower
	if staleDemand {
		class = replicaReadStale
	}
	resp, cells, served, legErr := executor.queryFollowerLeg(ctx, route, req, floor, deadline, directTarget, class)
	if served {
		if legErr == nil {
			executor.observeTwoLegServed(staleDemand, true)
		}
		return resp, cells, legErr
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, errors.Join(err, legErr)
	}
	// The leader's own linearizable read is at least as strong as the floor.
	req.ReadPolicy, req.ReadAppliedFloor, req.Deadline = shardservice.ReadStrong, 0, deadline
	resp, cells, err = executor.QuerySQLDirect(ctx, route, req, directTarget)
	if err == nil {
		executor.observeTwoLegServed(staleDemand, false)
	}
	return resp, cells, err
}

// observeTwoLegServed counts one successful two-leg read: a ReadStale
// fallback (staleDemand) whichever replica served it, otherwise a ReadFollower
// read by the replica that served it.
func (executor *ReplicatedExecutor) observeTwoLegServed(staleDemand, byFollower bool) {
	switch {
	case staleDemand:
		executor.readServing.staleLeaderFallback.Add(1)
	case byFollower:
		executor.readServing.followerServedFollower.Add(1)
	default:
		executor.readServing.followerServedLeader.Add(1)
	}
}

// replicatedReadBarrier obtains one leader floor for route. A leader change
// during the barrier surfaces as NotLeader and is retried against the hinted
// leader; no leader at all is the retryable ErrReplicatedLeader. staleDemand
// selects the barrier variant that also has the leader append a clock tick.
func (executor *ReplicatedExecutor) replicatedReadBarrier(ctx context.Context, route ReplicatedRoute, authority serviceauthz.Authority, staleDemand bool) (uint64, error) {
	operation := shardservice.ReplicatedReadBarrier
	if staleDemand {
		operation = shardservice.ReplicatedReadBarrierStaleDemand
	}
	preferred := route.Replicas[0].Member
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, errors.Join(err, joined)
		}
		endpoint, state, err := executor.discoverLeader(ctx, route, preferred, serviceauthz.CapabilityDataRead)
		if err != nil {
			joined = errors.Join(joined, err)
			if terminalReplicatedDiscoveryError(err) {
				return 0, joined
			}
			preferred = 0
			continue
		}
		callCtx, watch := executor.watchLeaderCall(ctx, route, state, serviceauthz.CapabilityDataRead, leaderCallBarrier)
		// One envelope belongs to this watch until the synchronous
		// transport returns. No caller or hedge retains the request.
		if watch.barrier == nil {
			watch.barrier = new(shardservice.ReplicatedCall)
		}
		call := watch.barrier
		call.Request = shardservice.ReplicatedRequest{
			Operation: operation, Authority: authority,
			Capability: serviceauthz.CapabilityDataRead, Fence: state.Fence,
		}
		reply, err := executor.doReplicatedCall(callCtx, endpoint, call)
		*call = shardservice.ReplicatedCall{}
		watch.finish(err == nil)
		if err != nil {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, err)
			preferred = 0
			continue
		}
		if reply == nil {
			return 0, ErrReplicatedRoute
		}
		response := &reply.Response
		if validReplicatedTerminalWithoutState(response) {
			return 0, &ReplicatedRefusalError{Code: response.Refusal}
		}
		if validReplicatedUnavailableWithoutState(response) {
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, &ReplicatedRefusalError{Code: response.Refusal})
			preferred = 0
			continue
		}
		if !validReplicatedResponseState(response) || response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			!replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			return 0, ErrStaleGeneration
		}
		switch response.Kind {
		case shardservice.ReplicatedReadBarrierResult:
			if response.Refusal != shardservice.ReplicatedRefusalNone ||
				response.RequestDigest != ([sha256.Size]byte{}) || response.Outcome != (raftserve.Outcome{}) ||
				len(response.Completion) != 0 || len(response.Value) != 0 || response.ReadApplied == 0 ||
				response.State.Fence != state.Fence || response.State.LeaderID != response.State.Fence.MemberID ||
				response.ReadApplied > response.State.Commit {
				return 0, ErrReplicatedRoute
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return response.ReadApplied, nil
		case shardservice.ReplicatedNotLeader:
			if !validReplicatedNonterminalResponse(response) {
				return 0, ErrReplicatedRoute
			}
			executor.leaderHints.invalidate(route, endpoint, state)
			preferred = response.State.LeaderID
			joined = errors.Join(joined, raftmodel.ErrNotLeader)
		case shardservice.ReplicatedRefusal:
			if !validReplicatedReadRefusal(response, response.Refusal) {
				return 0, ErrReplicatedRoute
			}
			if response.Refusal != shardservice.ReplicatedRefusalStaleFence {
				return 0, &ReplicatedRefusalError{Code: response.Refusal}
			}
			executor.leaderHints.invalidate(route, endpoint, state)
			preferred = response.State.LeaderID
			joined = errors.Join(joined, &ReplicatedRefusalError{Code: response.Refusal})
		default:
			return 0, ErrReplicatedRoute
		}
	}
	return 0, errors.Join(ErrReplicatedLeader, joined)
}

// queryFollowerLeg sends the read with floor to one follower replica under a
// sub-deadline of ctx. served is false when the leader must serve instead:
// no follower answered, the follower stayed behind the floor until the
// sub-deadline, or it refused for an availability reason. A term change on
// the follower between its probe and the read is retried once with the same
// floor, which a term change cannot invalidate.
func (executor *ReplicatedExecutor) queryFollowerLeg(
	ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest,
	floor uint64, deadline time.Duration, directTarget *shardservice.DirectSQLTarget, class replicaReadClass,
) (_ *shardservice.ShardResponse, _ []query.Cell, served bool, _ error) {
	budget := executor.attemptTimeout
	if parent, ok := ctx.Deadline(); ok {
		if remaining := time.Until(parent) / 2; remaining < budget {
			budget = remaining
		}
	}
	if budget <= 0 {
		return nil, nil, false, nil
	}
	legCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	// The replica cannot observe this context's cancellation across the wire,
	// so the same budget is carried as the shard execution deadline that
	// bounds how long the follower may park the read.
	req.ReadPolicy, req.ReadAppliedFloor, req.Deadline = shardservice.ReadFollower, floor, budget
	if deadline > 0 && deadline < budget {
		req.Deadline = deadline
	}
	if authority, ok := serviceauthz.FromContext(ctx); ok {
		req.Authority = authority
	}
	size, err := shardservice.RequestFrameBytes(req)
	if err != nil {
		return nil, nil, true, err
	}
	if size > shardservice.MaxReplicatedSQLRequestBytes {
		return nil, nil, true, ErrResultLimit
	}
	endpoint, state, err := executor.discoverFollowerOrReplica(legCtx, route, 0, serviceauthz.CapabilityDataRead, nil, class)
	if err != nil || state.LeaderID == state.Fence.MemberID {
		return nil, nil, false, err
	}
	call := getReplicatedCall()
	defer putReplicatedCall(call)
	call.Request.Operation = shardservice.ReplicatedQueryLeader
	call.Request.Authority = req.Authority
	call.Request.Capability = serviceauthz.CapabilityDataRead
	call.Request.MaxValueBytes = shardservice.MaxReplicatedSQLResultBytes
	call.SQL = req
	call.SQLFrameBytes = size
	call.DirectSQL = directTarget
	for retry := 0; retry < 2; retry++ {
		if directTarget != nil {
			directTarget.Populated = false
		}
		call.Request.Fence = state.Fence
		reply, err := executor.doReplicatedCall(legCtx, endpoint, call)
		if err != nil || reply == nil {
			return nil, nil, false, err
		}
		response := &reply.Response
		if validReplicatedTerminalWithoutState(response) {
			return nil, nil, true, &ReplicatedRefusalError{Code: response.Refusal}
		}
		if !validReplicatedResponseState(response) || response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			!replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			return nil, nil, false, nil
		}
		switch response.Kind {
		case shardservice.ReplicatedQueryResult:
			if response.Refusal != shardservice.ReplicatedRefusalNone || response.RequestDigest != ([sha256.Size]byte{}) ||
				response.Outcome != (raftserve.Outcome{}) || len(response.Completion) != 0 ||
				response.ReadApplied < floor || response.ReadApplied > response.State.Applied ||
				(len(response.Value) != 0 && (len(response.Value) < 5 || len(response.Value) > shardservice.MaxReplicatedSQLResultBytes)) ||
				reply.SQL == nil {
				return nil, nil, true, ErrReplicatedRoute
			}
			result := reply.SQL
			if result.Kind != shardservice.ResponseRows && result.Kind != shardservice.ResponseError {
				return nil, nil, true, ErrReplicatedRoute
			}
			if result.Kind == shardservice.ResponseError {
				if result.ErrorKind == shardservice.ErrorUnsupportedReadPolicy {
					return nil, nil, false, shardError(result)
				}
				return nil, nil, true, shardError(result)
			}
			if execution, ok := ctx.Value(replicatedSQLSnapshotKey{}).(*replicatedSQLAttempt); ok && !execution.skipObservations {
				execution.mu.Lock()
				execution.observations = append(execution.observations, ReplicatedGroupReadObservation{Group: route.Group, RouteID: replicatedRouteID(route), Applied: response.ReadApplied, Retries: retry})
				execution.mu.Unlock()
			}
			return result, reply.TypedCells, true, nil
		case shardservice.ReplicatedNotLeader:
			if !validReplicatedNonterminalResponse(response) {
				return nil, nil, true, ErrReplicatedRoute
			}
		case shardservice.ReplicatedRefusal:
			if !validReplicatedReadRefusal(response, response.Refusal) {
				return nil, nil, true, ErrReplicatedRoute
			}
			if response.Refusal == shardservice.ReplicatedRefusalUnauthorized {
				return nil, nil, true, &ReplicatedRefusalError{Code: response.Refusal}
			}
			// ReadBehind, admission bounds and unavailability are follower
			// conditions the leader does not share; a stale fence is the
			// follower's fence moving after the probe.
			if response.Refusal != shardservice.ReplicatedRefusalStaleFence {
				return nil, nil, false, &ReplicatedRefusalError{Code: response.Refusal}
			}
		default:
			return nil, nil, true, ErrReplicatedRoute
		}
		// Only a moved follower term reaches here.
		if retry > 0 {
			break
		}
		probe, observed, err := executor.probeReplicated(legCtx, route, endpoint, serviceauthz.CapabilityDataRead)
		if err != nil || !validReplicatedResponseState(probe) ||
			probe.State.Fence.Group != route.Group ||
			probe.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			!replicatedObservedCommandMatches(route, probe.State.Fence.Command) ||
			probe.State.LeaderID == probe.State.Fence.MemberID {
			return nil, nil, false, err
		}
		endpoint, state = observed, probe.State
	}
	return nil, nil, false, nil
}
