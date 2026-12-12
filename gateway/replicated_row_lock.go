package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

var replicatedRowLockBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 256)
		return &buf
	},
}

// RowLock executes a shard-leader Op-18 ReplicatedRowLock RPC (Acquire, Release,
// Renew, or Verify) with automatic leader discovery and failover retry.
func (executor *ReplicatedExecutor) RowLock(
	ctx context.Context,
	route ReplicatedRoute,
	capability serviceauthz.Capability,
	lockReq shardservice.ReplicatedRowLockRequest,
) (shardservice.ReplicatedRowLockResultValue, shardservice.ReplicatedMemberState, error) {
	if executor == nil || executor.client == nil || ctx == nil || !validReplicatedRoute(route) {
		return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{}, ErrReplicatedRoute
	}
	if capability == 0 {
		capability = serviceauthz.CapabilityDataWrite
	}
	route.membershipStable = true

	var payloadBuf []byte
	if bufPtr, ok := replicatedRowLockBufPool.Get().(*[]byte); ok {
		payloadBuf = (*bufPtr)[:0]
		defer func() {
			if cap(payloadBuf) <= 64<<10 {
				*bufPtr = payloadBuf[:0]
				replicatedRowLockBufPool.Put(bufPtr)
			}
		}()
	}
	payload, err := shardservice.AppendReplicatedRowLockRequest(payloadBuf, lockReq)
	if err != nil {
		return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{}, err
	}
	payloadBuf = payload

	req := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
	defer func() {
		*req = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(req)
	}()

	isBlockingAcquire := lockReq.Action == shardservice.RowLockActionAcquire &&
		lockReq.WaitMode == shardservice.RowLockWaitBlock

	preferred := route.Replicas[0].Member
	var joined error
	for attempt := 0; attempt < executor.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{}, err
		}
		endpoint, state, discoverErr := executor.discoverLeader(ctx, route, preferred, capability)
		if discoverErr != nil {
			joined = errors.Join(joined, discoverErr)
			if terminalReplicatedDiscoveryError(discoverErr) {
				return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{}, joined
			}
			preferred = 0
			continue
		}
		*req = shardservice.ReplicatedRequest{
			Operation:  shardservice.ReplicatedRowLock,
			Capability: capability,
			Fence:      state.Fence,
			RowLock:    payload,
		}

		var (
			response *shardservice.ReplicatedResponse
			callErr  error
		)
		if isBlockingAcquire {
			// Blocking lock waits may legitimately wait up to lock_timeout or ctx.Deadline();
			// do not let the short non-blocking attempt timeout or leader-stall watcher abort them.
			callTimeout := executor.attemptTimeout
			if lockReq.WaitTimeoutMs > 0 {
				want := time.Duration(lockReq.WaitTimeoutMs)*time.Millisecond + 2*time.Second
				if want > callTimeout {
					callTimeout = want
				}
			} else if _, hasDeadline := ctx.Deadline(); hasDeadline {
				callTimeout = 0 // honor caller context deadline directly
			} else if callTimeout < 35*time.Second {
				callTimeout = 35 * time.Second
			}
			response, callErr = executor.doReplicatedWithTimeout(ctx, endpoint, req, callTimeout)
		} else {
			callCtx, watch := executor.watchLeaderCall(ctx, route, state, capability, leaderCallRead)
			response, callErr = executor.doReplicated(callCtx, endpoint, req)
			watch.finish(callErr == nil)
		}
		if callErr != nil {
			if ctx.Err() != nil {
				return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{}, ctx.Err()
			}
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, callErr)
			preferred = 0
			continue
		}
		if validReplicatedUnavailableWithoutState(response) {
			joined = errors.Join(joined, &ReplicatedRefusalError{Code: response.Refusal})
			preferred = 0
			continue
		}
		if validReplicatedTerminalWithoutState(response) {
			return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{},
				&ReplicatedRefusalError{Code: response.Refusal}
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
				return shardservice.ReplicatedRowLockResultValue{}, response.State, replicatedStaleFenceRefusal(route, response)
			}
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
			continue
		}

		switch response.Kind {
		case shardservice.ReplicatedRowLockResult:
			val, openErr := shardservice.OpenReplicatedRowLockResultValue(response.Value)
			if openErr != nil ||
				response.Refusal != shardservice.ReplicatedRefusalNone ||
				response.RequestDigest != ([sha256.Size]byte{}) ||
				response.Outcome != (raftserve.Outcome{}) || len(response.Completion) != 0 ||
				response.ReadApplied == 0 || response.State.Commit < response.ReadApplied {
				joined = errors.Join(joined, ErrReplicatedRoute)
				preferred = 0
				continue
			}
			executor.leaderHints.publish(route, endpoint, response.State)
			return val, response.State, nil

		case shardservice.ReplicatedNotLeader:
			executor.leaderHints.invalidate(route, endpoint, state)
			if response.State.LeaderID != 0 && response.State.LeaderID != endpoint.Member {
				preferred = response.State.LeaderID
			} else {
				preferred = 0
			}
			if waitErr := waitReplicatedFailoverRetry(ctx, attempt); waitErr != nil {
				return shardservice.ReplicatedRowLockResultValue{}, response.State, waitErr
			}
			continue

		case shardservice.ReplicatedRefusal:
			switch response.Refusal {
			case shardservice.ReplicatedRefusalRowLocked, shardservice.ReplicatedRefusalDeadlock:
				// Leader's definitive row-lock refusal; keep leader hint and return immediately.
				executor.leaderHints.publish(route, endpoint, response.State)
				return shardservice.ReplicatedRowLockResultValue{}, response.State,
					&ReplicatedRefusalError{Code: response.Refusal}
			case shardservice.ReplicatedRefusalStaleFence:
				executor.leaderHints.invalidate(route, endpoint, state)
				preferred = 0
				if waitErr := waitReplicatedFailoverRetry(ctx, attempt); waitErr != nil {
					return shardservice.ReplicatedRowLockResultValue{}, response.State, waitErr
				}
				continue
			case shardservice.ReplicatedRefusalAdmissionBound:
				return shardservice.ReplicatedRowLockResultValue{}, response.State,
					&ReplicatedRefusalError{Code: response.Refusal}
			default:
				executor.leaderHints.invalidate(route, endpoint, state)
				joined = errors.Join(joined, &ReplicatedRefusalError{Code: response.Refusal})
				preferred = 0
				continue
			}

		default:
			executor.leaderHints.invalidate(route, endpoint, state)
			joined = errors.Join(joined, ErrReplicatedRoute)
			preferred = 0
			continue
		}
	}
	if joined != nil {
		return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{}, joined
	}
	return shardservice.ReplicatedRowLockResultValue{}, shardservice.ReplicatedMemberState{}, ErrReplicatedLeader
}

func (executor *ReplicatedExecutor) doReplicatedWithTimeout(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
	timeout time.Duration,
) (*shardservice.ReplicatedResponse, error) {
	attemptCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		attemptCtx, cancel = tightenTimeout(ctx, timeout)
		defer cancel()
	}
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
