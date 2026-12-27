package shardservice

import (
	"context"
	"errors"
	"runtime/trace"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func (server *ReplicatedServer) executeReplicatedQueryCallDirectInto(
	ctx context.Context,
	request *ReplicatedRequest,
	state raftservice.ServingState,
	semantic *ShardRequest,
	authorize raftservice.ProposalAuthorization,
	semanticValidated bool,
	inProcessSemantic bool,
	fusedPoint bool,
	directSQL *DirectSQLTarget,
	directAuthorize raftservice.ConcurrentReadAuthorization,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	wireState := replicatedWireState(state)
	if !fusedPoint && request.Fence != wireState.Fence {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst)
	}
	inner := semantic
	var err error
	if inner == nil {
		pooled := acquirePooledShardRequest()
		defer releasePooledShardRequest(pooled)
		err = decodeReplicatedSQLRequestInto(request.Query, pooled)
		if err != nil {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst)
		}
		inner = pooled
	} else if !semanticValidated {
		err = ValidateRequest(inner)
		if err != nil {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst)
		}
	}
	if inner.Authority != request.Authority {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst)
	}
	// A fused point call has no status probe to populate state. Its exact
	// owner fence and the SQL allocation identity are checked immediately after
	// ReadLinearizablePointInto returns the serialized owner cut. Until then,
	// caller supplied Distribution and Shard names are only untrusted inputs.
	if !fusedPoint && !replicatedSQLRequestMatchesState(request, inner, state) {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst)
	}
	owner := any(server.owner)
	if _, dataOK := owner.(replicatedSQLReadOwner); !dataOK {
		followerOK := false
		if inner.ReadPolicy == ReadStale {
			if _, ok := owner.(ReplicatedSQLFollowerReadOwner); ok {
				followerOK = true
			} else if _, ok := owner.(replicatedSQLFollowerReadIntoOwner); ok {
				followerOK = true
			}
		} else if inner.ReadPolicy == ReadFollower {
			// Only the Into form carries the applied floor; the legacy
			// closed-timestamp adapter cannot honour one.
			_, followerOK = owner.(replicatedSQLFollowerReadIntoOwner)
		}
		// A canonical single-key request can use the narrow point lane without
		// requiring the complete data-cut interface. Other requests still need
		// their ordinary snapshot source below.
		if !followerOK && !replicatedSQLPointReadEligible(inner) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst)
		}
		if !followerOK {
			if _, pointOK := owner.(replicatedSQLPointReadOwner); !pointOK {
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst)
			}
		}
	}
	if owner == nil {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst)
	}
	// All attempts share the caller's original execution deadline. A larger
	// tier never extends it and never holds a snapshot while waiting for memory.
	if inner.Deadline > 0 {
		if deadline, hasDeadline := ctx.Deadline(); !hasDeadline || deadline.After(time.Now().Add(inner.Deadline)) {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, inner.Deadline)
			defer cancel()
		}
	}
	maximum := int(request.MaxValueBytes)
	if inner.MaxResultBytes > 0 && inner.MaxResultBytes < uint64(maximum) {
		maximum = int(inner.MaxResultBytes)
	}
	key := hashSQLBudgetKey(inner.SQL)
	semanticDirect := inProcessSemantic && semantic != nil && semanticValidated
	if inner.Cursor.Op == SQLCursorNext || inner.Cursor.Op == SQLCursorClose {
		return server.stepSQLCursor(ctx, request, inner, wireState, semanticDirect, dst)
	}
	for tier := server.sqlHints.lookup(key); tier < len(replicatedSQLTiers); tier++ {
		budget := replicatedSQLTiers[tier]
		budget.resultBytes = min(budget.resultBytes, int(request.MaxValueBytes))
		response, grow := server.executeReplicatedQueryTierCallInto(ctx, request, state, inner, owner, budget, maximum, authorize, fusedPoint, semanticDirect, directSQL, directAuthorize, dst)
		if !grow {
			if response.Kind == ReplicatedQueryResult {
				server.sqlHints.record(key, tier)
			}
			return response
		}
	}
	return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst)
}

type replicatedSQLReadOwner interface {
	ReadLinearizableDataInto(context.Context, raftservice.LinearizableDataReadRequest, *raftservice.LinearizableDataReadCut) error
}

// ReplicatedFollowerDataCut is a locally acquired follower (or leader) SQL
// snapshot cut used for closed-timestamp ReadStale queries without a Raft
// ReadIndex round-trip.
type ReplicatedFollowerDataCut struct {
	State  raftservice.ServingState
	Source interface {
		NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error)
	}
	Data  *replicatedstate.DataReadCut
	Close func() error
}

// ReplicatedSQLFollowerReadOwner is an optional owner interface that serves
// local follower (or leader) data snapshots without a Raft ReadIndex round-trip.
// It must refuse readCut with raftservice.ErrReadCutNotClosed unless the
// closed timestamp the replica published at its applied index covers it.
type ReplicatedSQLFollowerReadOwner interface {
	ReadFollowerData(ctx context.Context, fence raftservice.ServingFence, readCut hlc.Timestamp) (*ReplicatedFollowerDataCut, error)
}

type replicatedSQLFollowerReadIntoOwner interface {
	ReadFollowerDataInto(context.Context, raftservice.FollowerDataReadRequest, *raftservice.LinearizableDataReadCut) error
}

type replicatedSQLPointReadOwner interface {
	ReadLinearizablePointInto(context.Context, raftservice.LinearizablePointReadRequest, *raftservice.LinearizablePointReadCut) error
}

type replicatedSQLPointReadSource interface {
	NewPointReadSession(
		context.Context,
		replication.RelationID,
		[]byte,
		bool,
		[]byte,
		[][]byte,
		query.ExecOptions,
	) (*sqldriver.ReplicatedReadSession, error)
}

type replicatedSQLDataReadReuseSource interface {
	AcquireReplicatedDataRead(
		context.Context, *replicatedstate.DataReadCut, string,
		[]sqldriver.ParamType, bool, query.ExecOptions,
	) (*sqldriver.ReplicatedReadLease, error)
}

type replicatedSQLPointReadReuseSource interface {
	AcquireReplicatedPointRead(
		context.Context, replication.RelationID, []byte, bool, []byte, [][]byte,
		string, []sqldriver.ParamType, bool, query.ExecOptions,
	) (*sqldriver.ReplicatedReadLease, error)
}

// replicatedSQLPointReadEligible is deliberately narrower than the wire's
// legacy candidate-key form. The point lane may borrow one exact live row only
// when every other part of the RF3 SQL contract is the existing read-only,
// strong, single-relation execution. Unsupported forms continue through the
// complete data snapshot path, preserving its validation and refusal behavior.
func replicatedSQLPointReadEligible(req *ShardRequest) bool {
	if req == nil || !req.PrimaryKeyRead.canonical() ||
		!req.PrimaryKeyRead.livePointEligible() {
		return false
	}
	return req.ExecutionMode == ExecutionReadOnly && (req.ReadPolicy == ReadStrong || req.ReadPolicy == ReadSession) &&
		req.Transaction.Operation == 0 && req.Exchange.Operation == 0 &&
		!req.Repartition.present() && !req.DocumentScan.present() &&
		!req.GlobalIndexLookup.present() && !req.mutationCapturePresent() &&
		!req.HasMinPosition && req.ReadFenceID.IsZero() && !req.RowBatch.present()
}

func (server *ReplicatedServer) sqlQueryErrorResponseInto(
	ctx context.Context,
	request *ReplicatedRequest,
	inner *ShardRequest,
	authorize raftservice.ProposalAuthorization,
	fusedPoint, semanticDirect bool,
	resultBytes int,
	wireState *ReplicatedMemberState,
	errResp *ShardResponse,
	dst *ReplicatedResponse,
) (*ReplicatedResponse, bool) {
	if !validReplicatedMemberState(*wireState) {
		if !fusedPoint || server.owner == nil || ctx == nil || context.Cause(ctx) != nil {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
		refreshed, probeErr := server.owner.Probe(ctx, request.Fence.Group)
		if probeErr != nil {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
		candidate := replicatedWireState(refreshed)
		if !validReplicatedMemberState(candidate) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
		*wireState = candidate
		if authorize != nil && !authorize(refreshed) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
		if !replicatedSQLRequestMatchesState(request, inner, refreshed) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst), false
		}
	}
	readApplied := wireState.Applied
	if readApplied == 0 {
		readApplied = 1
		wireState.Applied = 1
	}
	result, err := fencedSQLReply(errResp, resultBytes, semanticDirect)
	if err != nil {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
	}
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{
		Kind: ReplicatedQueryResult, HasState: true, State: *wireState,
		ReadApplied: readApplied, Value: result.encoded,
		sqlResult: result.semantic, sqlOwned: semanticDirect,
	}
	if !validReplicatedResponse(response) {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
	}
	return response, false
}

// replicatedSQLReadCut checks the policy before reserving memory or asking
// the owner for a read cut. A follower's applied floor remains independent
// of any causal timestamp carried by the request.
func (server *ReplicatedServer) replicatedSQLReadCut(req *ShardRequest) (hlc.Timestamp, *ShardResponse) {
	switch req.ReadPolicy {
	case ReadStale:
		if req.ExecutionMode != ExecutionReadOnly {
			return hlc.Timestamp{}, NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: ReadStale is only valid for read-only requests")
		}
		if req.ReadCut.IsEmpty() {
			return hlc.Timestamp{}, NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: replicated ReadStale requires an explicit read cut")
		}
		// The owner checks its closed timestamp against this exact cut.
		return req.ReadCut, nil
	case ReadFollower:
		if req.ExecutionMode != ExecutionReadOnly {
			return hlc.Timestamp{}, NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: ReadFollower is only valid for read-only requests")
		}
		if req.ReadAppliedFloor == 0 {
			return hlc.Timestamp{}, NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: ReadFollower requires a leader-barrier applied floor")
		}
	case ReadSession, ReadStrong:
	default:
		return hlc.Timestamp{}, NewErrorResponse(ErrorUnsupportedReadPolicy, ErrUnsupportedReadPolicy.Error())
	}
	if req.ReadPolicy != ReadSession && req.ReadCut.IsEmpty() {
		return hlc.Timestamp{}, nil
	}
	observed, err := admitSessionReadCut(server.ensureHLCClock(), req.ReadCut)
	if err == nil {
		return observed, nil
	}
	if ae, ok := errors.AsType[*AdmissionError](err); ok {
		return hlc.Timestamp{}, ae.Response()
	}
	return hlc.Timestamp{}, NewErrorResponse(ErrorReadCutNotClosed, err.Error())
}

// replicatedSQLAttempt owns one tier reservation until a valid reply takes
// it. Point and snapshot reads share the same bounds and reply destination.
type replicatedSQLAttempt struct {
	request        *ReplicatedRequest
	lease          *replicatedSQLLease
	dst            *ReplicatedResponse
	budget         replicatedSQLBudget
	maximum        int
	observedTS     hlc.Timestamp
	fusedPoint     bool
	semanticDirect bool
	retained       bool
}

func (server *ReplicatedServer) executeReplicatedQueryTierCallInto(
	ctx context.Context,
	request *ReplicatedRequest,
	state raftservice.ServingState,
	inner *ShardRequest, owner any, budget replicatedSQLBudget, maximum int,
	authorize raftservice.ProposalAuthorization, fusedPoint, semanticDirect bool,
	directSQL *DirectSQLTarget,
	directAuthorize raftservice.ConcurrentReadAuthorization,
	dst *ReplicatedResponse,
) (*ReplicatedResponse, bool) {
	wireState := replicatedWireState(state)
	observedTS, refusal := server.replicatedSQLReadCut(inner)
	if refusal != nil {
		return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect,
			budget.resultBytes, &wireState, refusal, dst)
	}
	// A point read's located value is charged by its exact length when the
	// source finds it (replicatedSQLLease.AdmitRead), never by the relation's
	// document bound. A reservation that can never fit this server's SQL
	// budget is a deterministic bound; a full budget is a retry-later
	// admission refusal.
	charge, chargeOK := budget.reservationBytesChecked(0)
	pointRead := replicatedSQLPointReadEligible(inner)
	if !chargeOK || charge > server.frames.sqlLimit() {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
	}
	admission := trace.StartRegion(ctx, "sql.read.admission")
	admitted := server.frames.reserveSQL(ctx, charge)
	admission.End()
	if !admitted {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalAdmissionBound, dst), false
	}
	lease := acquireReplicatedSQLLease(&server.frames, charge)
	lease.directSQL = directSQL
	attempt := replicatedSQLAttempt{
		request: request, lease: lease, dst: dst, budget: budget, maximum: maximum,
		observedTS: observedTS, fusedPoint: fusedPoint, semanticDirect: semanticDirect,
	}
	defer func() {
		if !attempt.retained {
			lease.Release()
		}
	}()
	if pointRead {
		if pointOwner, ok := owner.(replicatedSQLPointReadOwner); ok {
			return server.executeReplicatedPointQueryTierCall(
				ctx, &attempt, state, inner, pointOwner, authorize, directAuthorize,
			)
		}
	}
	cut := &lease.dataCut
	// A cursor pins its own cut, which outlives this request when the
	// statement has more pages.
	var opening *sqlCursor
	cutKept := false
	if inner.Cursor.Op == SQLCursorOpen {
		opening = sqlCursorPool.Get().(*sqlCursor)
		cut = &opening.cut
	}
	quorum := trace.StartRegion(ctx, "sql.read.quorum")
	dataFence := state.Fence()
	if fusedPoint {
		dataFence = replicatedServingFence(request.Fence)
	}
	var (
		err         error
		followerCut *ReplicatedFollowerDataCut
	)
	if inner.ReadPolicy == ReadFollower {
		if followerIntoOwner, ok := owner.(replicatedSQLFollowerReadIntoOwner); ok {
			// Clock-free linearizable follower read: the leader-barrier floor
			// is the sole admission bound and the owner parks until it is
			// applied. Only member.read is consulted on this replica.
			err = followerIntoOwner.ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
				Fence:          dataFence,
				Capability:     request.Capability,
				MinimumApplied: inner.ReadAppliedFloor,
				AppliedFloor:   true,
				Authorize:      authorize,
			}, cut)
		} else if dataOwner, ok := owner.(replicatedSQLReadOwner); ok {
			// A leader linearizable read is at least as strong as the floor.
			dataAuthorize := authorize
			if directAuthorize != nil {
				dataAuthorize = nil
			}
			err = dataOwner.ReadLinearizableDataInto(ctx, raftservice.LinearizableDataReadRequest{
				Fence: dataFence, Capability: request.Capability,
				Authorize: dataAuthorize, ConcurrentAuthorize: directAuthorize,
			}, cut)
		} else {
			quorum.End()
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
	} else if inner.ReadPolicy == ReadStale {
		if followerOwner, ok := owner.(ReplicatedSQLFollowerReadOwner); ok {
			followerCut, err = followerOwner.ReadFollowerData(ctx, dataFence, observedTS)
		} else if followerIntoOwner, ok := owner.(replicatedSQLFollowerReadIntoOwner); ok {
			err = followerIntoOwner.ReadFollowerDataInto(ctx, raftservice.FollowerDataReadRequest{
				Fence:      dataFence,
				Capability: request.Capability,
				ReadCut:    observedTS,
				AsOf:       inner.ReadAsOf,
				Authorize:  authorize,
			}, cut)
		} else {
			// Only a follower read checks the cut against the replica's
			// closed timestamp; a plain data read cannot.
			quorum.End()
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorReadCutNotClosed, raftservice.ErrReadCutNotClosed.Error()), dst)
		}
	} else {
		dataOwner, ok := owner.(replicatedSQLReadOwner)
		if !ok {
			quorum.End()
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
		dataAuthorize := authorize
		if directAuthorize != nil {
			dataAuthorize = nil
		}
		var committed *replicatedstate.CommittedRead
		if inner.CommittedRead {
			committed = &replicatedstate.CommittedRead{
				Transaction: inner.CommittedReadTransaction, Relation: inner.CommittedReadRelation,
			}
		}
		err = dataOwner.ReadLinearizableDataInto(ctx, raftservice.LinearizableDataReadRequest{
			Fence: dataFence, Capability: request.Capability, Committed: committed,
			Authorize: dataAuthorize, ConcurrentAuthorize: directAuthorize,
		}, cut)
	}
	quorum.End()
	if err != nil {
		var asOfUnavail *replicatedstate.AsOfHistoryUnavailableError
		var asOfBound *replicatedstate.AsOfUndoBoundError
		switch {
		case errors.Is(err, raftservice.ErrReadCutNotClosed), errors.Is(err, replicatedstate.ErrAsOfNotClosed):
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorReadCutNotClosed, ErrReadCutNotClosed.Error()), dst)
		case errors.As(err, &asOfUnavail):
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorReadHistoryUnavailable, err.Error()), dst)
		case errors.As(err, &asOfBound):
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
		case errors.Is(err, raftmodel.ErrNotLeader), errors.Is(err, raftmodel.ErrReadLeadershipLost):
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState,
				ReplicatedNotLeader, ReplicatedRefusalNone, dst), false
		case errors.Is(err, raftservice.ErrServingFence):
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst), false
		case errors.Is(err, raftservice.ErrServingAuthorization):
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		case errors.Is(err, replicatedstate.ErrReadBehind):
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBehind, dst), false
		case errors.Is(err, replicatedstate.ErrReadBufferBound):
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
		case errors.Is(err, replicatedstate.ErrTransactionIntentActive):
			return withReplicatedIntentOwner(server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadIntentActive, dst), err), false
		case errors.Is(err, raftservice.ErrIngressFull), errors.Is(err, raftservice.ErrPendingReadsFull):
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalAdmissionBound, dst), false
		case replicatedReadSourceGone(ctx, err):
			return replicatedReadSourceGoneResponseInto(dst), false
		default:
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
	}
	var (
		source interface {
			NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error)
		}
		asOfSource  replicatedSQLAsOfReadSource
		asOfCut     *replicatedstate.AsOfReadCut
		dataCut     *replicatedstate.DataReadCut
		readApplied uint64
	)
	if followerCut != nil {
		if followerCut.Close != nil {
			defer followerCut.Close()
		}
		if followerCut.Source == nil || followerCut.Data == nil {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
		source = followerCut.Source
		dataCut = followerCut.Data
		readApplied = dataCut.Fence().Applied
		if readApplied == 0 {
			readApplied = followerCut.State.Status.Applied
		}
		wireState = replicatedWireState(followerCut.State)
	} else {
		defer func() {
			if !cutKept {
				_ = cut.Close()
				if opening != nil {
					// Most opens fit one reply: the cursor shell is reused.
					*opening = sqlCursor{}
					sqlCursorPool.Put(opening)
				}
			}
		}()
		if fusedPoint {
			cutState := cut.State()
			wireState = replicatedWireState(cutState)
			if !replicatedSQLRequestMatchesState(request, inner, cutState) ||
				cutState.Status.MemberID != cutState.Identity.MemberID ||
				// Only the two follower-served policies may be cut on a
				// non-leader; ReadFollower's floor, not leadership, fences it.
				(inner.ReadPolicy != ReadStale && inner.ReadPolicy != ReadFollower &&
					cutState.Status.LeaderID != cutState.Identity.MemberID) {
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst), false
			}
		}
		if cut.IsAsOf() {
			var asOfOK bool
			asOfSource, asOfOK = cut.Source().(replicatedSQLAsOfReadSource)
			if !asOfOK {
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
			}
			asOfCut = cut.AsOf()
			readApplied = asOfCut.Fence().Applied
		} else {
			var sourceOK bool
			source, sourceOK = cut.Source().(interface {
				NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error)
			})
			if !sourceOK {
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
			}
			dataCut = cut.Data()
			readApplied = dataCut.Fence().Applied
		}
	}
	var (
		res      fencedSQLResult
		executed bool
	)
	if opening != nil && followerCut == nil && asOfCut == nil && source != nil {
		// A result within the reply tier is served whole by the ordinary
		// executor with its indexes and reusable plans, and needs no
		// cursor. A result or working state beyond the tier, including any
		// spill, continues in pages over the same cut.
		pageBudget := budget
		pageBudget.spillBytes = 1
		if whole := server.cursors.wholeReply.Load(); whole > 0 {
			pageBudget.resultBytes = min(budget.resultBytes, int(whole))
		}
		execution := trace.StartRegion(ctx, "sql.read.execute")
		res, err = executeFencedSQLBudget(ctx, source, dataCut, inner, pageBudget, lease, semanticDirect)
		execution.End()
		executed = true
		if err != nil && ctx.Err() == nil && sqlCursorContinues(err) {
			pageState := replicatedReadState(wireState, request.Fence, readApplied)
			response, handled, openErr := server.openSQLCursor(ctx, opening, source, dataCut, request, inner,
				pageState, readApplied, observedTS, semanticDirect, dst)
			if handled {
				// The cursor released its cut, or keeps it for its next page.
				cutKept = true
				if openErr == nil {
					return response, false
				}
				if replicatedReadSourceGone(ctx, openErr) {
					return replicatedReadSourceGoneResponseInto(dst), false
				}
				return sqlCursorTerminal(pageState, classifyError(replicatedSQLContextError(ctx, openErr)), semanticDirect, dst), false
			}
			// No resumable form: run it whole within the full allowance.
			executed = false
		}
	}
	if !executed {
		execution := trace.StartRegion(ctx, "sql.read.execute")
		if asOfCut != nil {
			res, err = executeFencedSQLBudgetAsOf(ctx, asOfSource, asOfCut, inner, budget, lease, semanticDirect)
		} else {
			res, err = executeFencedSQLBudget(ctx, source, dataCut, inner, budget, lease, semanticDirect)
		}
		execution.End()
	}
	return server.finishReplicatedSQLRead(ctx, &attempt, &wireState, readApplied, res, err)
}

func (server *ReplicatedServer) pointQueryRefusalResponseInto(
	ctx context.Context,
	request *ReplicatedRequest,
	fusedPoint bool,
	wireState *ReplicatedMemberState,
	err error,
	dst *ReplicatedResponse,
) (*ReplicatedResponse, bool) {
	switch {
	case errors.Is(err, raftmodel.ErrNotLeader), errors.Is(err, raftmodel.ErrReadLeadershipLost):
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState,
			ReplicatedNotLeader, ReplicatedRefusalNone, dst), false
	case errors.Is(err, raftservice.ErrServingFence):
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst), false
	case errors.Is(err, raftservice.ErrServingAuthorization):
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
	case errors.Is(err, replicatedstate.ErrReadBehind):
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBehind, dst), false
	case errors.Is(err, replicatedstate.ErrReadBufferBound):
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
	case errors.Is(err, replicatedstate.ErrTransactionIntentActive):
		return withReplicatedIntentOwner(server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadIntentActive, dst), err), false
	case errors.Is(err, raftservice.ErrIngressFull), errors.Is(err, raftservice.ErrPendingReadsFull),
		errors.Is(err, replicatedstate.ErrPointReadNotAdmitted):
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalAdmissionBound, dst), false
	case replicatedReadSourceGone(ctx, err):
		return replicatedReadSourceGoneResponseInto(dst), false
	default:
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
	}
}

func (server *ReplicatedServer) executeReplicatedPointQueryTierCall(
	ctx context.Context,
	attempt *replicatedSQLAttempt,
	state raftservice.ServingState,
	inner *ShardRequest,
	owner replicatedSQLPointReadOwner,
	authorize raftservice.ProposalAuthorization,
	concurrentAuthorize raftservice.ConcurrentReadAuthorization,
) (*ReplicatedResponse, bool) {
	request, lease := attempt.request, attempt.lease
	wireState := replicatedWireState(state)
	primary := inner.PrimaryKeyRead
	cut := &lease.pointCut
	quorum := trace.StartRegion(ctx, "sql.read.quorum")
	pointFence := state.Fence()
	if attempt.fusedPoint {
		pointFence = replicatedServingFence(request.Fence)
	}
	// The concurrent predicate is the complete native SQL authorization for
	// this point attempt. Leave the legacy field empty so a queued fallback
	// normalizes exactly this predicate instead of trusting two callbacks to
	// remain equivalent.
	pointAuthorize := authorize
	if concurrentAuthorize != nil {
		pointAuthorize = nil
	}
	err := owner.ReadLinearizablePointInto(ctx, raftservice.LinearizablePointReadRequest{
		Fence: pointFence, Capability: request.Capability, Authorize: pointAuthorize,
		ConcurrentAuthorize: concurrentAuthorize,
	}, cut)
	quorum.End()
	if err != nil {
		return server.pointQueryRefusalResponseInto(ctx, request, attempt.fusedPoint, &wireState, err, attempt.dst)
	}
	defer cut.Close()
	cutState := cut.State()
	wireState = replicatedWireState(cutState)
	if !replicatedSQLRequestMatchesState(request, inner, cutState) ||
		cutState.Status.MemberID != cutState.Identity.MemberID ||
		cutState.Status.LeaderID != cutState.Identity.MemberID {
		return server.fusedPointRefusalResponseInto(ctx, request, attempt.fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, attempt.dst), false
	}
	point, err := cut.PointReadAdmittedInto(
		ctx, primary.Relation, primary.Keys[0], int(primary.MaxDocumentBytes), lease.pointBuf[:0], lease,
	)
	if cap(point.Value) <= maxPooledPointReadScratchBytes && cap(point.Value) > cap(lease.pointBuf) {
		lease.pointBuf = point.Value[:0]
	}
	// Authority-backed cuts can replace their admission with a fresh ReadIndex
	// cut after a final validation race. Carry the final serialized witness into
	// both the result and any refusal emitted below.
	wireState = replicatedWireState(cut.State())
	if err != nil {
		return server.pointQueryRefusalResponseInto(ctx, request, attempt.fusedPoint, &wireState, err, attempt.dst)
	}
	source, ok := cut.Source().(replicatedSQLPointReadSource)
	if !ok {
		return server.fusedPointRefusalResponseInto(ctx, request, attempt.fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, attempt.dst), false
	}
	execution := trace.StartRegion(ctx, "sql.read.execute")
	res, err := executeFencedSQLPointBudget(
		ctx, source, primary, inner, attempt.budget, point, lease, attempt.semanticDirect,
	)
	execution.End()
	return server.finishReplicatedSQLRead(ctx, attempt, &wireState, point.Fence.Applied, res, err)
}

// finishReplicatedSQLRead applies the same retry, timestamp and ownership
// rules to point reads and snapshot reads. Only a valid result transfers
// the SQL lease to the response.
func (server *ReplicatedServer) finishReplicatedSQLRead(
	ctx context.Context,
	attempt *replicatedSQLAttempt,
	wireState *ReplicatedMemberState,
	readApplied uint64,
	res fencedSQLResult,
	err error,
) (*ReplicatedResponse, bool) {
	request, budget := attempt.request, attempt.budget
	if err != nil {
		if ctx.Err() == nil && (budget.canGrow(err, attempt.maximum) ||
			errors.Is(err, errSQLReadFrameBound) && budget.resultBytes < int(request.MaxValueBytes)) {
			return nil, true
		}
		if errors.Is(err, errSQLReadFrameBound) {
			return server.fusedPointRefusalResponseInto(ctx, request, attempt.fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, attempt.dst), false
		}
		if replicatedReadSourceGone(ctx, err) {
			return replicatedReadSourceGoneResponseInto(attempt.dst), false
		}
		reply, encodeErr := fencedSQLReply(classifyError(err), budget.resultBytes, attempt.semanticDirect)
		if encodeErr != nil {
			if errors.Is(encodeErr, errSQLReadFrameBound) {
				if budget.resultBytes < int(request.MaxValueBytes) && ctx.Err() == nil {
					return nil, true
				}
				return server.fusedPointRefusalResponseInto(ctx, request, attempt.fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, attempt.dst), false
			}
			return server.fusedPointRefusalResponseInto(ctx, request, attempt.fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, attempt.dst), false
		}
		res = reply
	}
	if err == nil && !attempt.observedTS.IsEmpty() {
		if attempt.semanticDirect {
			if res.semantic != nil && res.semantic.Kind != ResponseError {
				res.semantic.SetObservedTimestamp(attempt.observedTS)
			}
		} else {
			stamped, stampErr := stampEncodedSQLObservedTimestampInto(res.encoded, attempt.observedTS, budget.resultBytes)
			if stampErr != nil {
				if ctx.Err() == nil && budget.resultBytes < int(request.MaxValueBytes) {
					return nil, true
				}
				return server.fusedPointRefusalResponseInto(ctx, request, attempt.fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, attempt.dst), false
			}
			res.encoded = stamped
			attempt.lease.encodedBuf = stamped
		}
	}
	*wireState = replicatedReadState(*wireState, request.Fence, readApplied)
	response := ensureReplicatedResponse(attempt.dst)
	*response = ReplicatedResponse{
		Kind: ReplicatedQueryResult, HasState: true, State: *wireState,
		ReadApplied: readApplied, readLease: attempt.lease,
	}
	if attempt.semanticDirect {
		response.sqlResult = res.semantic
		response.sqlOwned = true
	} else {
		response.Value = res.encoded
	}
	if !validReplicatedResponse(response) {
		return server.fusedPointRefusalResponseInto(ctx, request, attempt.fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, attempt.dst), false
	}
	attempt.retained = true
	return response, false
}

func replicatedSQLRequestMatchesState(
	request *ReplicatedRequest,
	inner *ShardRequest,
	state raftservice.ServingState,
) bool {
	if request == nil || inner == nil {
		return false
	}
	wireState := replicatedWireState(state)
	return request.Fence == wireState.Fence &&
		inner.Authority == request.Authority &&
		string(inner.Distribution) == state.Identity.Distribution &&
		string(inner.Shard) == state.Identity.Shard &&
		uint64(inner.AllocationGeneration) == request.Fence.AllocationGeneration &&
		uint64(inner.RoutingVersion) == request.Fence.Command.RoutingVersion &&
		uint64(inner.OwnershipEpoch) == request.Fence.Command.OwnershipEpoch
}

func (server *ReplicatedServer) fusedPointRefusalResponseInto(
	ctx context.Context,
	request *ReplicatedRequest,
	fusedPoint bool,
	wireState *ReplicatedMemberState,
	kind ReplicatedResponseKind,
	code ReplicatedRefusalCode,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	response := ensureReplicatedResponse(dst)
	if wireState == nil || !validReplicatedMemberState(*wireState) {
		if !fusedPoint || wireState == nil || server == nil || server.owner == nil ||
			request == nil || ctx == nil || context.Cause(ctx) != nil {
			*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
			return response
		}
		refreshed, err := server.owner.Probe(ctx, request.Fence.Group)
		if err != nil {
			*wireState = ReplicatedMemberState{}
			*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
			return response
		}
		candidate := replicatedWireState(refreshed)
		if !validReplicatedMemberState(candidate) {
			*wireState = ReplicatedMemberState{}
			*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
			return response
		}
		*wireState = candidate
	}
	if kind == ReplicatedRefusal && code != ReplicatedRefusalNone &&
		request != nil && wireState.Fence != request.Fence {
		code = ReplicatedRefusalStaleFence
	}
	*response = ReplicatedResponse{Kind: kind, Refusal: code, HasState: true, State: *wireState}
	return response
}

// withReplicatedIntentOwner names err's intent owner on an intent-active
// refusal. A refusal the fence check turned stale carries no owner.
func withReplicatedIntentOwner(response *ReplicatedResponse, err error) *ReplicatedResponse {
	if response.Kind == ReplicatedRefusal && response.Refusal == ReplicatedRefusalReadIntentActive {
		if owner, ok := replicatedstate.TransactionIntentOwner(err); ok {
			response.IntentOwner = owner
		}
	}
	return response
}

// replicatedReadSourceGone reports a read that stopped because this replica
// can no longer answer it, not because the statement failed: its context was
// canceled from outside (the server or the binding that carried the call is
// closing, the caller aborted the call to retry elsewhere, or the caller is
// gone), or the raft owner behind it has closed. A read whose own budget
// elapsed reports context.DeadlineExceeded and keeps its deadline error.
func replicatedReadSourceGone(ctx context.Context, err error) bool {
	if errors.Is(err, raftservice.ErrOwnerClosed) {
		return true
	}
	// A caller may cancel with a cause of its own: a gateway that aborts an
	// attempt because the hinted leader's term was superseded reports that
	// cause from Err. Everything but the deadline is a cancellation.
	done := ctx.Err()
	if done == nil || errors.Is(done, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, done) || errors.Is(err, context.Canceled) || errors.Is(err, query.ErrCanceled)
}

// replicatedReadSourceGoneResponseInto answers such a read with the state-free
// Unavailable refusal: nothing was admitted and no member state is vouched
// for. That is the form a caller already treats as "probe another physical
// source", so a gateway drops its leader hint and retries, and the gateway's
// own context decides whether the statement itself was canceled. A query
// result carrying the cancellation would present this replica's shutdown as
// the statement's outcome; a refusal carrying this replica's state would be
// taken as the group's answer.
func replicatedReadSourceGoneResponseInto(dst *ReplicatedResponse) *ReplicatedResponse {
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
	return response
}

// Preserve context errors for both query execution and result encoding.
func replicatedSQLContextError(ctx context.Context, err error) error {
	if contextErr := ctx.Err(); contextErr != nil && (err == nil || errors.Is(err, query.ErrCanceled)) {
		return contextErr
	}
	return err
}
