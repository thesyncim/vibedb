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
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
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
	// oneShard marks a statement whose only read is one shard call. It may
	// wait for a pending transaction and still read a single cut.
	oneShard     bool
	directTarget *shardservice.DirectSQLTarget
	endpoints    [ServingReplicaCount]ReplicatedEndpoint
	result       Result
	mu           sync.Mutex
	observations []ReplicatedGroupReadObservation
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
	if transport == nil || transport.Executor == nil || req == nil || ctx == nil {
		return nil, ErrReplicatedRoute
	}
	attempt, ok := ctx.Value(replicatedSQLSnapshotKey{}).(*replicatedSQLAttempt)
	if !ok {
		return nil, ErrNoCatalog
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
		return nil, ErrStaleGeneration
	}
	// The shard admits the statement against its own fence. The shell is used
	// synchronously, so the fence's version is stamped for this dispatch only.
	req.RoutingVersion = distribution.RoutingVersion(route.Command.RoutingVersion)
	// The shard evaluates with the extensions of the generation this
	// statement routed against, never with state of its own.
	req.Extensions = attempt.snapshot.extensionImage()
	// A statement outside a transaction waits for pending transactions; a
	// transaction's own reads do not come through here.
	if req.ExecutionMode == shardservice.ExecutionReadOnly {
		req.ReadIntents = shardservice.ReadIntentsDefer
		if attempt.oneShard {
			req.ReadIntents = shardservice.ReadIntentsWait
		}
	}
	response, err := transport.Executor.QuerySQLDirect(ctx, route, req, attempt.directTarget)
	req.RoutingVersion, req.Extensions, req.ReadIntents = planned, "", shardservice.ReadIntentsRefuse
	if err != nil {
		var refusal *ReplicatedRefusalError
		if errors.As(err, &refusal) {
			refusal.group = DistributedShardGroupID(route.Distribution, route.Shard)
		}
	}
	return response, err
}

// DoBatches pages a read-only statement through a shard cursor. Each page
// is one request to the replica that opened the cursor, issued only after
// consume returns, so the consumer's pace is the shard's pace and the shard
// retains one page of output plus its operator state. A consumer that stops
// early closes the cursor. Batches are provisional until DoBatches returns
// nil.
func (transport *ReplicatedSQLTransport) DoBatches(ctx context.Context, address string, req *shardservice.ShardRequest, consume func(*shardservice.ShardResponse) error) error {
	if err := validateBatchCall(req, consume); err != nil {
		return err
	}
	step := *req
	step.RowBatch = shardservice.RowBatchRequest{}
	step.Cursor.Op, step.Cursor.PageBytes = shardservice.SQLCursorOpen, req.RowBatch.BatchBytes
	pin := &sqlCursorPin{}
	pinned := context.WithValue(ctx, sqlCursorPinKey{}, pin)
	first, err := transport.Do(pinned, address, &step)
	if err != nil {
		return err
	}
	if first.Kind == shardservice.ResponseError {
		return shardError(first)
	}
	columns := first.Columns
	var sequence uint32
	emit := func(page *shardservice.ShardResponse) error {
		final := page.CursorID == 0
		if page.Rows.Len() == 0 && !final && sequence != 0 {
			return nil
		}
		batch := &shardservice.ShardResponse{Kind: shardservice.ResponseRowBatch, Rows: page.Rows,
			RowBatch: shardservice.RowBatchReply{Sequence: sequence, ColumnCount: uint32(len(columns)), Final: final}}
		if sequence == 0 {
			batch.Columns = columns
		}
		batch.SetObservedTimestamp(page.ObservedTimestamp())
		sequence++
		return consume(batch)
	}
	if err := emit(first); err != nil {
		transport.closeSQLCursor(pinned, address, &step, first.CursorID)
		return err
	}
	return transport.continueSQLCursor(pinned, address, &step, first.CursorID, req.RowBatch.BatchBytes, len(columns), emit)
}

// continueSQLCursor pulls the pages after an open page until the cursor
// ends. Each Next is sent only after each returns, so the consumer paces the
// shard. A failed consumer closes the cursor. ctx carries the cursor's pin.
func (transport *ReplicatedSQLTransport) continueSQLCursor(
	ctx context.Context, address string, step *shardservice.ShardRequest, id uint64, pageBytes uint32,
	columns int, each func(*shardservice.ShardResponse) error,
) error {
	pin, _ := ctx.Value(sqlCursorPinKey{}).(*sqlCursorPin)
	for id != 0 {
		if sqlCursorStepHook != nil && pin != nil {
			sqlCursorStepHook(pin.member)
		}
		step.Cursor = shardservice.SQLCursorRequest{Op: shardservice.SQLCursorNext, PageBytes: pageBytes, ID: id}
		page, err := transport.Do(ctx, address, step)
		if err != nil {
			// A failed Next may never have reached the cursor (for example,
			// a frame budget refusal), or its reply may have been lost. The
			// pinned close is idempotent and never replays the statement.
			transport.closeSQLCursor(ctx, address, step, id)
			return err
		}
		if page.Kind == shardservice.ResponseError {
			return shardError(page)
		}
		if len(page.Columns) != columns {
			transport.closeSQLCursor(ctx, address, step, page.CursorID)
			return ErrMergeSchema
		}
		if err := each(page); err != nil {
			transport.closeSQLCursor(ctx, address, step, page.CursorID)
			return err
		}
		id = page.CursorID
	}
	return nil
}

// closeSQLCursor releases an abandoned cursor promptly. It is best effort:
// a cursor whose close is lost expires on the shard without progress.
func (transport *ReplicatedSQLTransport) closeSQLCursor(ctx context.Context, address string, step *shardservice.ShardRequest, id uint64) {
	if id == 0 {
		return
	}
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	step.Cursor = shardservice.SQLCursorRequest{Op: shardservice.SQLCursorClose, ID: id}
	_, _ = transport.Do(closeCtx, address, step)
}

type sqlCursorPinKey struct{}

// sqlCursorStepHook, when set by a test, runs before each Next step with the
// member that holds the cursor.
var sqlCursorStepHook func(member uint64)

// sqlCursorPin names the replica and serving fence that hold one cursor.
type sqlCursorPin struct {
	member   uint64
	fence    shardservice.ReplicatedFence
	endpoint ReplicatedEndpoint
}

// stepSQLCursor sends a cursor step to the replica that holds it, at the
// fence it was opened under. Any change of that replica's serving state
// loses the cursor; the statement then fails with a retryable error.
func (executor *ReplicatedExecutor) stepSQLCursor(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest, size int, pin *sqlCursorPin) (*shardservice.ShardResponse, error) {
	if pin.member == 0 {
		recordCursorLoss("missing_pin", pin, nil, nil)
		return nil, ErrSQLCursorLost
	}
	call := getReplicatedCall()
	defer putReplicatedCall(call)
	call.Request.Operation = shardservice.ReplicatedQueryLeader
	call.Request.Authority = req.Authority
	call.Request.Capability = serviceauthz.CapabilityDataRead
	call.Request.MaxValueBytes = shardservice.MaxReplicatedSQLResultBytes
	call.Request.Fence = pin.fence
	call.SQL = req
	call.SQLFrameBytes = size
	reply, err := executor.doReplicatedCall(ctx, pin.endpoint, call)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		// A transport can return an admission error directly. Replaying a
		// shed statement from page one increases pressure on the same node.
		var diagnostic interface{ SQLState() string }
		if isReplicatedResourceRefusal(err) || errors.Is(err, resourceguard.ErrResourceWatermarkExceeded) ||
			errors.Is(err, nodemem.ErrQueryMemory) || errors.Is(err, nodemem.ErrQueryShed) ||
			errors.Is(err, ErrReplicatedUnauthorized) ||
			(errors.As(err, &diagnostic) && diagnostic.SQLState() == nodemem.SQLStateOutOfMemory) {
			return nil, err
		}
		recordCursorLoss("transport", pin, nil, err)
		return nil, errors.Join(ErrSQLCursorLost, err)
	}
	if reply == nil {
		recordCursorLoss("empty_reply", pin, nil, nil)
		return nil, ErrSQLCursorLost
	}
	response := &reply.Response
	if validReplicatedTerminalWithoutState(response) {
		return nil, replicatedResponseRefusal(response)
	}
	if response.Kind != shardservice.ReplicatedQueryResult || reply.SQL == nil ||
		!validReplicatedResponseState(response) || response.State.Fence.Group != route.Group {
		recordCursorLoss("unexpected_reply", pin, response, nil)
		return nil, ErrSQLCursorLost
	}
	result := reply.SQL
	if !result.Kind.AnswersRead() {
		return nil, ErrReplicatedRoute
	}
	return result, nil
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
	return executor.QuerySQLDirect(ctx, route, req, nil)
}

func (executor *ReplicatedExecutor) QuerySQLDirect(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest, directTarget *shardservice.DirectSQLTarget) (*shardservice.ShardResponse, error) {
	return executor.querySQLDirect(ctx, route, req, directTarget, nil)
}

// observed receives the actual applied index of the data cut, which can
// precede the serving state's latest applied index.
func (executor *ReplicatedExecutor) querySQLDirect(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest, directTarget *shardservice.DirectSQLTarget, observed *uint64) (*shardservice.ShardResponse, error) {
	if executor == nil || executor.client == nil || ctx == nil || req == nil || !validReplicatedRoute(route) {
		return nil, ErrReplicatedRoute
	}
	// A plan-owned shell outlives the statement, so the statement's SQL clock
	// is stamped for this dispatch only, like the extension image.
	planned := req.SQLClock
	req.SQLClock = sqlClockFrom(ctx)
	defer func() { req.SQLClock = planned }()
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
		return nil, err
	}
	if size > shardservice.MaxReplicatedSQLRequestBytes {
		return nil, ErrResultLimit
	}
	// The call shell comes from a pool and is built once: attempts are
	// sequential and restamp only the per-attempt fence in place. The pool
	// saves the ~750 B shell alloc per query; the full scrub on release
	// (not field reasoning) keeps pooled shells exact across shapes. (The
	// envelope copy in semanticCallToWire stays: callers retain the
	// envelope by pinned contract.)
	pin, _ := ctx.Value(sqlCursorPinKey{}).(*sqlCursorPin)
	if pin != nil && req.Cursor.Op != shardservice.SQLCursorNone && req.Cursor.Op != shardservice.SQLCursorOpen {
		return executor.stepSQLCursor(ctx, route, req, size, pin)
	}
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
			return nil, err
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
				return nil, joined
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
			callCtx, watch = executor.watchLeaderCallFor(ctx, route, state, serviceauthz.CapabilityDataRead, leaderCallRead, executor.sqlAttemptTimeout(req))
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
			return nil, ErrReplicatedRoute
		}
		response := &reply.Response
		if validReplicatedTerminalWithoutState(response) {
			return nil, replicatedResponseRefusal(response)
		}
		if validReplicatedUnavailableWithoutState(response) {
			if !targetedFollower {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			joined = errors.Join(joined, replicatedResponseRefusal(response))
			preferred = 0
			continue
		}
		if !validReplicatedResponseState(response) || response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration || !replicatedObservedCommandMatches(route, response.State.Fence.Command) {
			return nil, ErrStaleGeneration
		}
		switch response.Kind {
		case shardservice.ReplicatedQueryResult:
			// A strong graph page may replace a barrier. Require the same
			// leader, fence and committed index proof as a bare barrier.
			if observed != nil && req.GraphRead.Present() && req.ReadPolicy == shardservice.ReadStrong &&
				(response.State.Fence != state.Fence || response.State.LeaderID != response.State.Fence.MemberID || response.ReadApplied > response.State.Commit) {
				return nil, ErrReplicatedRoute
			}
			if response.Refusal != shardservice.ReplicatedRefusalNone || response.RequestDigest != ([sha256.Size]byte{}) ||
				response.Outcome != (raftserve.Outcome{}) || len(response.Completion) != 0 ||
				response.ReadApplied == 0 || response.ReadApplied > response.State.Applied ||
				(len(response.Value) != 0 && (len(response.Value) < 5 || len(response.Value) > shardservice.MaxReplicatedSQLResultBytes)) || reply.SQL == nil {
				return nil, ErrReplicatedRoute
			}
			result := reply.SQL
			if !result.Kind.AnswersRead() {
				return nil, ErrReplicatedRoute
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
					return nil, shardError(result)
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
						return nil, shardError(result)
					}
					// The last candidate, follower or leader replica, has not
					// closed the cut: an idle group's watermark is frozen.
					return executor.queryStaleThroughLeader(ctx, route, req, directTarget)
				}
				return nil, shardError(result)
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
			if pin != nil && result.CursorID != 0 {
				pin.member, pin.fence, pin.endpoint = response.State.Fence.MemberID, call.Request.Fence, endpoint
			}
			return result, nil
		case shardservice.ReplicatedNotLeader:
			if !validReplicatedNonterminalResponse(response) {
				return nil, ErrReplicatedRoute
			}
			if targetedFollower {
				fallbackToLeader = true
			} else {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			preferred = response.State.LeaderID
		case shardservice.ReplicatedRefusal:
			if !validReplicatedReadRefusal(response, response.Refusal) {
				return nil, ErrReplicatedRoute
			}
			if response.Refusal == shardservice.ReplicatedRefusalReadBehind && targetedFollower && attempt+1 < executor.maxAttempts {
				if skippedCount < len(skippedFollowers) {
					skippedFollowers[skippedCount] = endpoint.Member
					skippedCount++
				}
				preferred = response.State.LeaderID
				joined = errors.Join(joined, replicatedResponseRefusal(response))
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalReadBehind && req.ReadPolicy == shardservice.ReadStale {
				if req.ReadAsOf {
					if !fallbackToLeader && attempt+1 < executor.maxAttempts {
						fallbackToLeader = true
						preferred = response.State.LeaderID
						joined = errors.Join(joined, replicatedResponseRefusal(response))
						continue
					}
					return nil, replicatedResponseRefusal(response)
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
					return nil, newReplicatedReadOverloadError()
				}
				preferred = endpoint.Member
				if err := waitReplicatedFailoverRetry(ctx, attempt); err != nil {
					return nil, errors.Join(replicatedResponseRefusal(response), err)
				}
				continue
			}
			if response.Refusal == shardservice.ReplicatedRefusalReadIntentActive &&
				req.ReadIntents == shardservice.ReadIntentsWait {
				// The shard handed a long wait back. The member answered, so
				// asking it again is not a failed attempt: only the
				// statement's own context ends the wait.
				if settler := executor.intentSettler.Load(); settler != nil {
					settler.settleIntentConflict(ctx, DistributedShardGroupID(route.Distribution, route.Shard), replicatedResponseRefusal(response))
				}
				if err := waitReplicatedFailoverRetry(ctx, 0); err != nil {
					return nil, err
				}
				preferred = endpoint.Member
				attempt--
				continue
			}
			if response.Refusal != shardservice.ReplicatedRefusalStaleFence {
				return nil, replicatedResponseRefusal(response)
			}
			if !targetedFollower {
				executor.leaderHints.invalidate(route, endpoint, state)
			}
			preferred = response.State.LeaderID
		default:
			return nil, ErrReplicatedRoute
		}
	}
	return nil, errors.Join(ErrReplicatedLeader, joined)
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
