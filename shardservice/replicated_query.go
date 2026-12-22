package shardservice

import (
	"context"
	"errors"
	"math"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// RF3 SQL uses the existing SQL codec and executor, with finite per-request
// bounds inside the shared server admission budget.
const (
	MaxReplicatedSQLRequestBytes = 1 << 20
	MaxReplicatedSQLResultBytes  = 4 << 20
	replicatedSQLWorkingBytes    = 8 << 20
	replicatedSQLMaxRows         = 100000

	// A fenced SQL read can retain the query result, its owned wire cells, the
	// inner SQL frame, and the outer RF3 frame while crossing its execution and
	// write boundaries. Memory, intermediate, and aggregate execution each have
	// their own independent allowance. Each execution tier reserves all of
	// these accounts before taking a read cut; the final tier is unchanged.
	replicatedSQLResultReservationCopies   = int64(4)
	replicatedSQLWorkingReservationBudgets = int64(3)
	replicatedSQLMaximumReservationBytes   = replicatedSQLResultReservationCopies*MaxReplicatedSQLResultBytes +
		replicatedSQLWorkingReservationBudgets*replicatedSQLWorkingBytes
)

const (
	maxPooledPointReadScratchBytes = 64 << 10
	maxPooledSQLRequestSliceCap    = 32
)

type replicatedSQLLease struct {
	budget    *replicatedFrameByteBudget
	bytes     int64
	directSQL *DirectSQLTarget
	graph     *sqldriver.ReplicatedGraphProbe
	point     sqldriver.ReplicatedReadLease
	cursor    sqldriver.Cursor
	cancel    query.CancelFlag
	// memory is the attempt's reservation against the node query share.
	memory nodemem.Reservation
	// pointValue is the part of bytes charged for the located point value.
	pointValue int64
	pointBuf   []byte
	encodedBuf []byte
	pointCut   raftservice.LinearizablePointReadCut
	dataCut    raftservice.LinearizableDataReadCut
}

var replicatedSQLRequestPool = sync.Pool{
	New: func() any {
		return &ShardRequest{}
	},
}

func acquirePooledShardRequest() *ShardRequest {
	return replicatedSQLRequestPool.Get().(*ShardRequest)
}

func releasePooledShardRequest(req *ShardRequest) {
	if req == nil {
		return
	}
	params := req.Params
	paramTypes := req.ParamTypes
	pkPaths := req.PrimaryKeyRead.PrimaryPaths
	pkKeys := req.PrimaryKeyRead.Keys
	scopes := req.AccessScopes
	giKeys := req.GlobalIndexLookup.KeyTuples

	*req = ShardRequest{}
	if cap(params) > 0 && cap(params) <= maxPooledSQLRequestSliceCap {
		clear(params[:cap(params)])
		req.Params = params[:0]
	}
	if cap(paramTypes) > 0 && cap(paramTypes) <= maxPooledSQLRequestSliceCap {
		clear(paramTypes[:cap(paramTypes)])
		req.ParamTypes = paramTypes[:0]
	}
	if cap(pkPaths) > 0 && cap(pkPaths) <= MaxPrimaryKeyPaths {
		clear(pkPaths[:cap(pkPaths)])
		req.PrimaryKeyRead.PrimaryPaths = pkPaths[:0]
	}
	if cap(pkKeys) > 0 && cap(pkKeys) <= maxPooledSQLRequestSliceCap {
		clear(pkKeys[:cap(pkKeys)])
		req.PrimaryKeyRead.Keys = pkKeys[:0]
	}
	if cap(scopes) > 0 && cap(scopes) <= maxPooledSQLRequestSliceCap {
		clear(scopes[:cap(scopes)])
		req.AccessScopes = scopes[:0]
	}
	if cap(giKeys) > 0 && cap(giKeys) <= maxPooledSQLRequestSliceCap {
		clear(giKeys[:cap(giKeys)])
		req.GlobalIndexLookup.KeyTuples = giKeys[:0]
	}
	replicatedSQLRequestPool.Put(req)
}

var replicatedSQLLeasePool = sync.Pool{
	New: func() any {
		return &replicatedSQLLease{}
	},
}

func acquireReplicatedSQLLease(budget *replicatedFrameByteBudget, bytes int64) *replicatedSQLLease {
	lease := replicatedSQLLeasePool.Get().(*replicatedSQLLease)
	lease.budget = budget
	lease.bytes = bytes
	return lease
}

// AdmitRead implements replicatedstate.PointReadAdmission for the point
// source: once the row is located it charges the value's exact length against
// the SQL frame budget before the value is copied, replacing the charge of a
// discarded earlier attempt. It never waits; a full budget refuses the read.
func (l *replicatedSQLLease) AdmitRead(valueBytes int) bool {
	if l.budget == nil || valueBytes < 0 {
		return false
	}
	if l.pointValue != 0 {
		l.budget.releaseSQL(l.pointValue)
		l.bytes -= l.pointValue
		l.pointValue = 0
	}
	if valueBytes == 0 {
		return true
	}
	charge := int64(valueBytes)
	if !l.budget.tryReserveSQL(charge) {
		return false
	}
	l.bytes += charge
	l.pointValue = charge
	return true
}

func (l *replicatedSQLLease) Release() {
	if l.budget != nil {
		l.budget.releaseSQL(l.bytes)
		l.budget = nil
		l.bytes = 0
		l.pointValue = 0
		l.directSQL = nil
		l.pointCut = raftservice.LinearizablePointReadCut{}
		_ = l.dataCut.Close()
		if cap(l.pointBuf) > maxPooledPointReadScratchBytes {
			l.pointBuf = nil
		} else {
			l.pointBuf = l.pointBuf[:0]
		}
		if len(l.encodedBuf) != 0 {
			clear(l.encodedBuf)
		}
		if cap(l.encodedBuf) > maxPooledPointReadScratchBytes {
			l.encodedBuf = nil
		} else {
			l.encodedBuf = l.encodedBuf[:0]
		}
		replicatedSQLLeasePool.Put(l)
	}
}

func (server *ReplicatedServer) executeReplicatedQueryCall(
	ctx context.Context,
	request *ReplicatedRequest,
	state raftservice.ServingState,
	semantic *ShardRequest,
	authorize raftservice.ProposalAuthorization,
) *ReplicatedResponse {
	return server.executeReplicatedQueryCallValidated(ctx, request, state, semantic, authorize, false, semantic != nil, false)
}

func (server *ReplicatedServer) executeReplicatedQueryCallValidated(
	ctx context.Context,
	request *ReplicatedRequest,
	state raftservice.ServingState,
	semantic *ShardRequest,
	authorize raftservice.ProposalAuthorization,
	semanticValidated bool,
	inProcessSemantic bool,
	fusedPoint bool,
	concurrentAuthorize ...raftservice.ConcurrentReadAuthorization,
) *ReplicatedResponse {
	return server.executeReplicatedQueryCallDirect(
		ctx, request, state, semantic, authorize, semanticValidated,
		inProcessSemantic, fusedPoint, nil, concurrentAuthorize...,
	)
}

func (server *ReplicatedServer) executeReplicatedQueryCallDirect(
	ctx context.Context,
	request *ReplicatedRequest,
	state raftservice.ServingState,
	semantic *ShardRequest,
	authorize raftservice.ProposalAuthorization,
	semanticValidated bool,
	inProcessSemantic bool,
	fusedPoint bool,
	directSQL *DirectSQLTarget,
	concurrentAuthorize ...raftservice.ConcurrentReadAuthorization,
) *ReplicatedResponse {
	var directAuthorize raftservice.ConcurrentReadAuthorization
	if len(concurrentAuthorize) != 0 {
		directAuthorize = concurrentAuthorize[0]
	}
	return server.executeReplicatedQueryCallDirectInto(
		ctx, request, state, semantic, authorize, semanticValidated,
		inProcessSemantic, fusedPoint, directSQL, directAuthorize, nil,
	)
}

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
	var intents readIntentWait
	defer intents.stop()
	for tier := server.sqlHints.lookup(key); tier < len(replicatedSQLTiers); {
		budget := replicatedSQLTiers[tier]
		budget.resultBytes = min(budget.resultBytes, int(request.MaxValueBytes))
		response, grow := server.executeReplicatedQueryTierCallInto(ctx, request, state, inner, owner, budget, maximum, authorize, fusedPoint, semanticDirect, directSQL, directAuthorize, dst)
		if !grow {
			if inner.ReadIntents != ReadIntentsRefuse && intents.again(ctx, response) &&
				inner.ReadIntents == ReadIntentsWait {
				continue
			}
			if response.Kind == ReplicatedQueryResult {
				server.sqlHints.record(key, tier)
			}
			return response
		}
		tier++
	}
	return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst)
}

// Hints affect only the initial reservation, never plans, rows, authorization,
// deadlines or result limits. Different parameters/schema generations may need
// more memory and still escalate normally. Fixed direct-mapped atomic storage
// avoids global mutex contention and SHA-256 overhead on every read.
type replicatedSQLBudgetHints struct {
	entries [256]atomic.Uint64
}

func hashSQLBudgetKey(sql string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(sql); i++ {
		h ^= uint64(sql[i])
		h *= prime64
	}
	if h&^uint64(0xff) == 0 {
		h |= 1 << 8
	}
	return h
}

func (hints *replicatedSQLBudgetHints) lookup(key uint64) int {
	entry := hints.entries[byte(key^(key>>8))].Load()
	if entry&^uint64(0xff) == key&^uint64(0xff) {
		tier := int(entry & 0xff)
		if tier < len(replicatedSQLTiers) {
			return tier
		}
	}
	return 0
}

func (hints *replicatedSQLBudgetHints) record(key uint64, tier int) {
	if tier <= 0 || tier >= len(replicatedSQLTiers) {
		return
	}
	tag := key &^ uint64(0xff)
	slot := &hints.entries[byte(key^(key>>8))]
	for {
		cur := slot.Load()
		if cur&^uint64(0xff) == tag && int(cur&0xff) >= tier {
			return
		}
		if slot.CompareAndSwap(cur, tag|uint64(tier)) {
			return
		}
	}
}

type replicatedSQLBudget struct {
	resultBytes  int
	workingBytes int64
	// spillBytes is the run-file quota: zero selects the engine default.
	// An attempt that may continue as a cursor allows no spill, so work
	// beyond its tier moves to the cursor instead of spilling twice.
	spillBytes int64
}

// Each failed read-only attempt releases its complete workspace and cut before
// the next reservation. No provisional rows escape. The final tier preserves
// the old maximum allowance; small queries no longer reserve that maximum.
var replicatedSQLTiers = [...]replicatedSQLBudget{
	{resultBytes: 64 << 10, workingBytes: 256 << 10},
	{resultBytes: 256 << 10, workingBytes: 1 << 20},
	{resultBytes: 1 << 20, workingBytes: 4 << 20},
	{resultBytes: MaxReplicatedSQLResultBytes, workingBytes: replicatedSQLWorkingBytes},
}

func (budget replicatedSQLBudget) reservationBytes() int64 {
	bytes, ok := budget.reservationBytesChecked(0)
	if !ok {
		return 0
	}
	return bytes
}

func (budget replicatedSQLBudget) reservationBytesChecked(extra uint32) (int64, bool) {
	if budget.resultBytes < 0 || budget.workingBytes < 0 {
		return 0, false
	}
	result := int64(budget.resultBytes)
	working := budget.workingBytes
	if result > math.MaxInt64/replicatedSQLResultReservationCopies ||
		working > math.MaxInt64/replicatedSQLWorkingReservationBudgets {
		return 0, false
	}
	result *= replicatedSQLResultReservationCopies
	working *= replicatedSQLWorkingReservationBudgets
	if result > math.MaxInt64-working {
		return 0, false
	}
	result += working
	extraBytes := int64(extra)
	if result > math.MaxInt64-extraBytes {
		return 0, false
	}
	return result + extraBytes, true
}
func (budget replicatedSQLBudget) canGrow(err error, maximum int) bool {
	if budget.resultBytes < maximum && errors.Is(err, query.ErrResultBudget) {
		var result *query.ResultBudgetError
		// A caller row cap is independent of memory and must not trigger a rerun.
		return errors.As(err, &result) && !(result.RowLimit >= 0 && result.Rows > result.RowLimit)
	}
	return budget.workingBytes < replicatedSQLWorkingBytes && (errors.Is(err, query.ErrWorkBudget) || errors.Is(err, query.ErrIntermediateBudget) ||
		errors.Is(err, query.ErrAggregateBudget) || errors.Is(err, query.ErrJoinPairBudget))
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

type fencedSQLResult struct {
	encoded  []byte
	semantic *ShardResponse
}

func (server *ReplicatedServer) executeReplicatedQueryTierCall(ctx context.Context, request *ReplicatedRequest, state raftservice.ServingState,
	inner *ShardRequest, owner any, budget replicatedSQLBudget, maximum int,
	authorize raftservice.ProposalAuthorization, fusedPoint, semanticDirect bool,
	directSQL *DirectSQLTarget,
	concurrentAuthorize ...raftservice.ConcurrentReadAuthorization) (*ReplicatedResponse, bool) {
	var directAuthorize raftservice.ConcurrentReadAuthorization
	if len(concurrentAuthorize) != 0 {
		directAuthorize = concurrentAuthorize[0]
	}
	return server.executeReplicatedQueryTierCallInto(
		ctx, request, state, inner, owner, budget, maximum,
		authorize, fusedPoint, semanticDirect, directSQL, directAuthorize, nil,
	)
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
	if semanticDirect {
		if !replicatedSQLResponseFits(errResp, resultBytes) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
		}
		response := ensureReplicatedResponse(dst)
		*response = ReplicatedResponse{
			Kind: ReplicatedQueryResult, HasState: true, State: *wireState,
			ReadApplied: readApplied, sqlResult: errResp, sqlOwned: true,
		}
		if !validReplicatedResponse(response) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
		}
		return response, false
	}
	encoded, encErr := encodeSQLReadError(errResp, resultBytes)
	if encErr != nil {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
	}
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{
		Kind: ReplicatedQueryResult, HasState: true, State: *wireState,
		ReadApplied: readApplied, Value: encoded,
	}
	if !validReplicatedResponse(response) {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
	}
	return response, false
}

func (server *ReplicatedServer) executeReplicatedQueryTierCallInto(ctx context.Context, request *ReplicatedRequest, state raftservice.ServingState,
	inner *ShardRequest, owner any, budget replicatedSQLBudget, maximum int,
	authorize raftservice.ProposalAuthorization, fusedPoint, semanticDirect bool,
	directSQL *DirectSQLTarget,
	directAuthorize raftservice.ConcurrentReadAuthorization,
	dst *ReplicatedResponse) (*ReplicatedResponse, bool) {
	wireState := replicatedWireState(state)
	if !inner.ReadPolicy.valid() {
		return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
			NewErrorResponse(ErrorUnsupportedReadPolicy, ErrUnsupportedReadPolicy.Error()), dst)
	}
	var observedTS hlc.Timestamp
	switch inner.ReadPolicy {
	case ReadStale:
		if inner.ExecutionMode != ExecutionReadOnly {
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: ReadStale is only valid for read-only requests"), dst)
		}
		// An empty cut would mean "whatever this replica last closed", an
		// unbounded staleness. A replicated ReadStale read always names the
		// cut its caller minted from its staleness bound.
		if inner.ReadCut.IsEmpty() {
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: replicated ReadStale requires an explicit read cut"), dst)
		}
		// The owner admits the cut against the closed timestamp its
		// replica published at its applied index; nothing is cached here.
		observedTS = inner.ReadCut
	case ReadFollower:
		if inner.ExecutionMode != ExecutionReadOnly {
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: ReadFollower is only valid for read-only requests"), dst)
		}
		// The codec already binds the floor to the policy; a zero floor would
		// admit any local state, so it is refused here independently.
		if inner.ReadAppliedFloor == 0 {
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorUnsupportedReadPolicy, "shardservice: ReadFollower requires a leader-barrier applied floor"), dst)
		}
		// An optional cut is the same causal HLC observation as for ReadStrong;
		// it never replaces the applied floor.
		if !inner.ReadCut.IsEmpty() {
			obs, cutErr := admitSessionReadCut(server.ensureHLCClock(), inner.ReadCut)
			if cutErr != nil {
				var ae *AdmissionError
				if errors.As(cutErr, &ae) {
					return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState, ae.Response(), dst)
				}
				return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
					NewErrorResponse(ErrorReadCutNotClosed, cutErr.Error()), dst)
			}
			observedTS = obs
		}
	case ReadSession:
		obs, cutErr := admitSessionReadCut(server.ensureHLCClock(), inner.ReadCut)
		if cutErr != nil {
			var ae *AdmissionError
			if errors.As(cutErr, &ae) {
				return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState, ae.Response(), dst)
			}
			return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
				NewErrorResponse(ErrorReadCutNotClosed, cutErr.Error()), dst)
		}
		observedTS = obs
	case ReadStrong:
		if !inner.ReadCut.IsEmpty() {
			obs, cutErr := admitSessionReadCut(server.ensureHLCClock(), inner.ReadCut)
			if cutErr != nil {
				var ae *AdmissionError
				if errors.As(cutErr, &ae) {
					return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState, ae.Response(), dst)
				}
				return server.sqlQueryErrorResponseInto(ctx, request, inner, authorize, fusedPoint, semanticDirect, budget.resultBytes, &wireState,
					NewErrorResponse(ErrorReadCutNotClosed, cutErr.Error()), dst)
			}
			observedTS = obs
		}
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
	retained := false
	defer func() {
		if !retained {
			lease.Release()
		}
	}()
	if pointRead {
		if pointOwner, ok := owner.(replicatedSQLPointReadOwner); ok {
			return server.executeReplicatedPointQueryTierCall(
				ctx, request, state, inner, pointOwner, budget, maximum,
				authorize, directAuthorize, fusedPoint, semanticDirect, observedTS, lease, &retained, dst,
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
				ChecksIntents:  true,
			}, cut)
		} else if dataOwner, ok := owner.(replicatedSQLReadOwner); ok {
			// A leader linearizable read is at least as strong as the floor.
			dataAuthorize := authorize
			if directAuthorize != nil {
				dataAuthorize = nil
			}
			err = dataOwner.ReadLinearizableDataInto(ctx, raftservice.LinearizableDataReadRequest{
				Fence: dataFence, Capability: request.Capability,
				Authorize: dataAuthorize, ConcurrentAuthorize: directAuthorize, ChecksIntents: true,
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
				Authorize:  authorize, ChecksIntents: true,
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
			Authorize: dataAuthorize, ConcurrentAuthorize: directAuthorize, ChecksIntents: committed == nil,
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
				if errors.Is(openErr, replicatedstate.ErrTransactionIntentActive) {
					return withReplicatedIntentOwner(server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadIntentActive, dst), openErr), false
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
	if errors.Is(err, replicatedstate.ErrTransactionIntentActive) {
		return withReplicatedIntentOwner(server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadIntentActive, dst), err), false
	}
	if err != nil {
		if ctx.Err() == nil && (budget.canGrow(err, maximum) ||
			errors.Is(err, errSQLReadFrameBound) && budget.resultBytes < int(request.MaxValueBytes)) {
			return nil, true
		}
		if errors.Is(err, errSQLReadFrameBound) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
		}
		if replicatedReadSourceGone(ctx, err) {
			return replicatedReadSourceGoneResponseInto(dst), false
		}
		classified := classifyError(err)
		if semanticDirect {
			if !replicatedSQLResponseFits(classified, budget.resultBytes) {
				if budget.resultBytes < int(request.MaxValueBytes) && ctx.Err() == nil {
					return nil, true
				}
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
			}
			res = fencedSQLResult{semantic: classified}
		} else {
			encoded, err := encodeSQLReadError(classified, budget.resultBytes)
			if err != nil {
				if errors.Is(err, errSQLReadFrameBound) {
					if budget.resultBytes < int(request.MaxValueBytes) && ctx.Err() == nil {
						return nil, true
					}
					return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
				}
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
			}
			res = fencedSQLResult{encoded: encoded}
		}
	}
	if err == nil && !observedTS.IsEmpty() {
		if semanticDirect {
			if res.semantic != nil && res.semantic.Kind != ResponseError {
				res.semantic.SetObservedTimestamp(observedTS)
			}
		} else {
			stamped, stampErr := stampEncodedSQLObservedTimestampInto(res.encoded, observedTS, budget.resultBytes)
			if stampErr != nil {
				if ctx.Err() == nil && budget.resultBytes < int(request.MaxValueBytes) {
					return nil, true
				}
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
			}
			res.encoded = stamped
			lease.encodedBuf = stamped
		}
	}
	wireState = replicatedReadState(wireState, request.Fence, readApplied)
	response := ensureReplicatedResponse(dst)
	if semanticDirect {
		*response = ReplicatedResponse{
			Kind: ReplicatedQueryResult, HasState: true, State: wireState,
			ReadApplied: readApplied,
			sqlResult:   res.semantic, sqlOwned: true, readLease: lease,
		}
	} else {
		*response = ReplicatedResponse{
			Kind: ReplicatedQueryResult, HasState: true, State: wireState,
			ReadApplied: readApplied, Value: res.encoded, readLease: lease,
		}
	}
	if !validReplicatedResponse(response) {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
	}
	retained = true
	return response, false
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
	request *ReplicatedRequest,
	state raftservice.ServingState,
	inner *ShardRequest,
	owner replicatedSQLPointReadOwner,
	budget replicatedSQLBudget,
	maximum int,
	authorize raftservice.ProposalAuthorization,
	concurrentAuthorize raftservice.ConcurrentReadAuthorization,
	fusedPoint, semanticDirect bool,
	observedTS hlc.Timestamp,
	lease *replicatedSQLLease,
	retained *bool,
	dst *ReplicatedResponse,
) (*ReplicatedResponse, bool) {
	wireState := replicatedWireState(state)
	primary := inner.PrimaryKeyRead
	cut := &lease.pointCut
	quorum := trace.StartRegion(ctx, "sql.read.quorum")
	pointFence := state.Fence()
	if fusedPoint {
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
		return server.pointQueryRefusalResponseInto(ctx, request, fusedPoint, &wireState, err, dst)
	}
	defer cut.Close()
	cutState := cut.State()
	wireState = replicatedWireState(cutState)
	if !replicatedSQLRequestMatchesState(request, inner, cutState) ||
		cutState.Status.MemberID != cutState.Identity.MemberID ||
		cutState.Status.LeaderID != cutState.Identity.MemberID {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalStaleFence, dst), false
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
		return server.pointQueryRefusalResponseInto(ctx, request, fusedPoint, &wireState, err, dst)
	}
	source, ok := cut.Source().(replicatedSQLPointReadSource)
	if !ok {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
	}
	execution := trace.StartRegion(ctx, "sql.read.execute")
	res, err := executeFencedSQLPointBudget(
		ctx, source, primary, inner, budget, point, lease, semanticDirect,
	)
	execution.End()
	if err != nil {
		if ctx.Err() == nil && (budget.canGrow(err, maximum) ||
			errors.Is(err, errSQLReadFrameBound) && budget.resultBytes < int(request.MaxValueBytes)) {
			return nil, true
		}
		if errors.Is(err, errSQLReadFrameBound) {
			return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
		}
		if replicatedReadSourceGone(ctx, err) {
			return replicatedReadSourceGoneResponseInto(dst), false
		}
		classified := classifyError(err)
		if semanticDirect {
			if !replicatedSQLResponseFits(classified, budget.resultBytes) {
				if budget.resultBytes < int(request.MaxValueBytes) && ctx.Err() == nil {
					return nil, true
				}
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
			}
			res = fencedSQLResult{semantic: classified}
		} else {
			encoded, err := encodeSQLReadError(classified, budget.resultBytes)
			if err != nil {
				if errors.Is(err, errSQLReadFrameBound) {
					if budget.resultBytes < int(request.MaxValueBytes) && ctx.Err() == nil {
						return nil, true
					}
					return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
				}
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
			}
			res = fencedSQLResult{encoded: encoded}
		}
	}
	if err == nil && !observedTS.IsEmpty() {
		if semanticDirect {
			if res.semantic != nil && res.semantic.Kind != ResponseError {
				res.semantic.SetObservedTimestamp(observedTS)
			}
		} else {
			stamped, stampErr := stampEncodedSQLObservedTimestampInto(res.encoded, observedTS, budget.resultBytes)
			if stampErr != nil {
				if ctx.Err() == nil && budget.resultBytes < int(request.MaxValueBytes) {
					return nil, true
				}
				return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalReadBufferBound, dst), false
			}
			res.encoded = stamped
			lease.encodedBuf = stamped
		}
	}
	wireState = replicatedReadState(wireState, request.Fence, point.Fence.Applied)
	response := ensureReplicatedResponse(dst)
	if semanticDirect {
		*response = ReplicatedResponse{
			Kind: ReplicatedQueryResult, HasState: true, State: wireState,
			ReadApplied: point.Fence.Applied,
			sqlResult:   res.semantic, sqlOwned: true, readLease: lease,
		}
	} else {
		*response = ReplicatedResponse{
			Kind: ReplicatedQueryResult, HasState: true, State: wireState,
			ReadApplied: point.Fence.Applied, Value: res.encoded, readLease: lease,
		}
	}
	if !validReplicatedResponse(response) {
		return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, &wireState, ReplicatedRefusal, ReplicatedRefusalUnavailable, dst), false
	}
	*retained = true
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

// fusedPointRefusalResponse performs the one bounded status refresh that a
// fused point call may need after failing before it has an accepted cut. A
// response with a state must carry an actual owner witness; if that witness is
// unavailable, it returns the grammar's no-state unavailable form. kind is
// normally ReplicatedRefusal; retaining ReplicatedNotLeader lets a refreshed
// leader hint drive the gateway's existing retry path.
func (server *ReplicatedServer) fusedPointRefusalResponse(
	ctx context.Context,
	request *ReplicatedRequest,
	fusedPoint bool,
	wireState *ReplicatedMemberState,
	kind ReplicatedResponseKind,
	code ReplicatedRefusalCode,
) *ReplicatedResponse {
	return server.fusedPointRefusalResponseInto(ctx, request, fusedPoint, wireState, kind, code, nil)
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
		response.intentWait = replicatedstate.TransactionIntentWait(err)
	}
	return response
}

// ReadIntentHandback is how long the shard keeps one request waiting for
// intents before it answers with the refusal. It does not bound the read:
// the gateway settles the owning transaction if its own gateway is gone,
// which the shard cannot do, and asks again.
const ReadIntentHandback = time.Second

// readIntentWait is one request's wait for intents. The read holds nothing
// while it waits: its cut, memory reservation and serving lease are gone, so
// it delays neither a leader change nor the reuse of storage.
type readIntentWait struct{ handback *time.Timer }

// again reports whether the refused read should run once more: the
// intents in its ranges were released before the caller gave up and before
// the handback.
func (wait *readIntentWait) again(ctx context.Context, response *ReplicatedResponse) bool {
	if response == nil || response.intentWait == nil {
		return false
	}
	if wait.handback == nil {
		wait.handback = time.NewTimer(ReadIntentHandback)
	}
	for {
		released := response.intentWait.Pending()
		if released == nil {
			return true
		}
		select {
		case <-released:
		case <-wait.handback.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

func (wait *readIntentWait) stop() {
	if wait.handback != nil {
		wait.handback.Stop()
	}
}

// replicatedSQLResponseFits reports whether response is of a shape an RF3 SQL
// reply may have and is within limit bytes. Rows are checked for their shape
// and are not charged: their encoder or materializer bounded their values, and
// a decoded frame is bounded by its length and its DecodeLimits.
func replicatedSQLResponseFits(response *ShardResponse, limit int) bool {
	if response == nil || response.HasReadPosition || !response.ReadPosition.IsZero() ||
		!response.DocumentScan.canonical() || response.DocumentScan.Present || !response.Exchange.canonical() || response.Exchange.present() ||
		validateTransactionReply(response.Transaction) != nil || response.Transaction.Role != TransactionRoleNone ||
		response.RowBatch != (RowBatchReply{}) || response.RowsAffected != 0 {
		return false
	}
	remaining := limit
	take := func(n int) bool {
		if n < 0 || n > remaining {
			return false
		}
		remaining -= n
		return true
	}
	// Five-byte header, version, kind and absent read-position marker.
	if !take(8) {
		return false
	}
	if !response.ObservedTimestamp().IsEmpty() && !take(1+hlc.BinarySize) {
		return false
	}
	if response.CursorID != 0 && (response.Kind != ResponseRows || !take(1+8)) {
		return false
	}
	switch response.Kind {
	case ResponseRows:
		if len(response.Columns) > maxColumns || response.Rows.Len() > maxRows || len(response.Records) != 0 || response.ErrorKind != 0 || response.ErrorMessage != "" {
			return false
		}
		if !takeColumns(take, response.Columns) {
			return false
		}
		if response.Rows.Len() == 0 {
			return true
		}
		return len(response.Columns) != 0 && response.Rows.Columns() == len(response.Columns)
	case ResponseRecords:
		if len(response.Columns) > maxColumns || len(response.Records) > maxRows || response.Rows.Len() != 0 ||
			response.ErrorKind != 0 || response.ErrorMessage != "" || !takeColumns(take, response.Columns) {
			return false
		}
		for _, record := range response.Records {
			if len(record) != len(response.Columns) {
				return false
			}
			for _, field := range record {
				if field.Null && len(field.Bytes) != 0 || !take(1) ||
					!field.Null && (!take(4) || !take(len(field.Bytes))) {
					return false
				}
			}
		}
		return true
	case ResponseError:
		return response.ErrorKind.valid() && len(response.Columns) == 0 && response.Rows.Len() == 0 && len(response.Records) == 0 &&
			take(5) && take(len(response.ErrorMessage))
	default:
		return false
	}
}

// takeColumns charges the column and row counts and the column names.
func takeColumns(take func(int) bool, columns []Column) bool {
	if !take(uvarintSize(uint64(len(columns))) + 4) {
		return false
	}
	for i := range columns {
		name := len(columns[i].Name)
		if !take(name) || !take(uvarintSize(uint64(name))+uvarintSize(uint64(uint32(columns[i].TypeOID)))) {
			return false
		}
	}
	return true
}

func replicatedSemanticSQLResultValid(response *ShardResponse) bool {
	return response != nil && response.Kind.AnswersRead() &&
		replicatedSQLResponseFits(response, MaxReplicatedSQLResultBytes)
}

func executeFencedSQLBudget(ctx context.Context, source interface {
	NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error)
}, cut *replicatedstate.DataReadCut, req *ShardRequest, budget replicatedSQLBudget, frame *replicatedSQLLease, semanticDirect bool) (res fencedSQLResult, err error) {
	defer func() {
		err = replicatedSQLContextError(ctx, err)
		if err != nil {
			res = fencedSQLResult{}
		}
	}()
	maxBytes := budget.resultBytes
	globalLookup := req.GlobalIndexLookup.present()
	if req.ExecutionMode != ExecutionReadOnly || !req.ReadPolicy.valid() ||
		req.Transaction.Operation != 0 || req.Exchange.Operation != 0 || req.Repartition.present() ||
		req.DocumentScan.present() || req.mutationCapturePresent() ||
		!req.ReadFenceID.IsZero() || req.HasMinPosition || req.RowBatch.present() ||
		(globalLookup && (req.SQL != "" || len(req.Params) != 0 || req.PrimaryKeyRead.present() || !req.GlobalIndexLookup.canonical())) {
		errResp := NewErrorResponse(ErrorMalformedRequest, "RF3 SQL read does not support this execution mode")
		if semanticDirect {
			if !replicatedSQLResponseFits(errResp, budget.resultBytes) {
				return fencedSQLResult{}, errSQLReadFrameBound
			}
			return fencedSQLResult{semantic: errResp}, nil
		}
		encoded, encErr := encodeSQLReadError(errResp, budget.resultBytes)
		return fencedSQLResult{encoded: encoded}, encErr
	}
	rows := replicatedSQLMaxRows
	if req.MaxRows > 0 && req.MaxRows < uint64(rows) {
		rows = int(req.MaxRows)
	}
	if req.MaxResultBytes > 0 && req.MaxResultBytes < uint64(maxBytes) {
		maxBytes = int(req.MaxResultBytes)
	}
	flag := &frame.cancel
	flag.Reset()
	flag.BindDone(ctx.Done())
	defer flag.BindDone(nil)
	extensions, extErr := ext.ManagerForImage(req.Extensions)
	if extErr != nil {
		return fencedSQLResult{}, extErr
	}
	options := query.ExecOptions{
		Clock:  req.SQLClock,
		Cancel: flag, ResultRows: rows, ResultBytes: int64(maxBytes),
		MemoryBytes: budget.workingBytes, IntermediateBytes: budget.workingBytes,
		GrowWorkBudgetOnIndexDecline: budget.workingBytes < replicatedSQLWorkingBytes,
		AggregateBytes:               budget.workingBytes,
		SpillBytes:                   budget.spillBytes,
		Extensions:                   extensions,
	}
	options.Memory = beginReplicatedSQLMemory(&frame.memory, flag)
	defer func() { err = endReplicatedSQLMemory(&frame.memory, flag, err) }()
	if req.GraphRead.Present() {
		return executeGraphProbe(ctx, source, cut, req, frame, maxBytes, budget.workingBytes, semanticDirect)
	}
	if globalLookup {
		session, sessErr := source.NewDataReadSession(ctx, cut, options)
		if sessErr != nil {
			return fencedSQLResult{}, sessErr
		}
		defer session.Close()
		lookup := req.GlobalIndexLookup
		capacity := rows
		if capacity < 0 || capacity > 256 {
			capacity = 16
		}
		outRows := make([][]Cell, 0, capacity)
		lookupErr := session.LookupGlobalIndexKeys(
			ctx, byteview.String(lookup.Relation), lookup.IndexID,
			lookup.Incarnation, lookup.KeyTuples, lookup.LocatorCount,
			lookup.Unique, rows, int64(maxBytes),
			func(locator []byte) error {
				owned := append([]byte(nil), locator...)
				outRows = append(outRows, []Cell{{Bytes: owned}})
				return nil
			},
		)
		var resp *ShardResponse
		if lookupErr != nil {
			resp = classifyError(lookupErr)
		} else {
			resp = RecordsResponse([]Column{{Name: "locator", TypeOID: pgOIDJSON}}, outRows)
		}
		if semanticDirect {
			if !replicatedSQLResponseFits(resp, budget.resultBytes) {
				return fencedSQLResult{}, errSQLReadFrameBound
			}
			return fencedSQLResult{semantic: resp}, nil
		}
		encoded, encErr := encodeSQLReadError(resp, budget.resultBytes)
		return fencedSQLResult{encoded: encoded}, encErr
	}
	if reusable, ok := source.(replicatedSQLDataReadReuseSource); ok {
		lease, acquireErr := reusable.AcquireReplicatedDataRead(
			ctx, cut, req.SQL, req.ParamTypes, req.PartialAggregate, options,
		)
		if acquireErr == nil {
			return executeFencedSQLLease(ctx, lease, req, budget, flag, &frame.cursor, semanticDirect, frame.directSQL, &frame.encodedBuf)
		}
		if !errors.Is(acquireErr, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, acquireErr
		}
	}
	session, err := source.NewDataReadSession(ctx, cut, options)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer session.Close()
	prepared, err := prepareShardSQL(
		ctx, session, req.SQL, req.ParamTypes, req.PartialAggregate,
	)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer prepared.Close()
	cursor := &frame.cursor
	defer cursor.Close()
	if !semanticDirect && !req.PrimaryKeyRead.present() {
		encoded, err := encodeSQLReadInto(ctx, frame.encodedBuf, prepared, runtimeArgs(req.Params), cursor, budget.resultBytes, flag)
		if err != nil {
			return fencedSQLResult{}, err
		}
		frame.encodedBuf = encoded
		return fencedSQLResult{encoded: encoded}, nil
	}
	if req.PrimaryKeyRead.present() {
		err = prepared.QueryCandidateKeysInto(ctx, runtimeArgs(req.Params), req.PrimaryKeyRead.PrimaryPaths, req.PrimaryKeyRead.Keys, cursor)
	} else {
		err = prepared.QueryInto(ctx, runtimeArgs(req.Params), cursor)
	}
	if err != nil {
		return fencedSQLResult{}, err
	}
	encoding := trace.StartRegion(ctx, "sql.read.encode")
	defer encoding.End()
	if semanticDirect {
		if frame.directSQL != nil {
			sem, matErr := materializeSQLReadCursorDirect(cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag, frame.directSQL)
			return fencedSQLResult{semantic: sem}, matErr
		}
		sem, matErr := materializeSQLReadCursor(cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag)
		return fencedSQLResult{semantic: sem}, matErr
	}
	encoded, encErr := encodeSQLReadCursorInto(frame.encodedBuf, cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag)
	if encErr == nil {
		frame.encodedBuf = encoded
	}
	return fencedSQLResult{encoded: encoded}, encErr
}

func executeFencedSQLPointBudget(
	ctx context.Context,
	source replicatedSQLPointReadSource,
	primary PrimaryKeyReadRequest,
	req *ShardRequest,
	budget replicatedSQLBudget,
	point replicatedstate.PointReadResult,
	frame *replicatedSQLLease,
	semanticDirect bool,
) (res fencedSQLResult, err error) {
	defer func() {
		err = replicatedSQLContextError(ctx, err)
		if err != nil {
			res = fencedSQLResult{}
		}
	}()
	maxBytes := budget.resultBytes
	if req.ExecutionMode != ExecutionReadOnly || !req.ReadPolicy.valid() ||
		req.Transaction.Operation != 0 || req.Exchange.Operation != 0 || req.Repartition.present() ||
		req.DocumentScan.present() || req.GlobalIndexLookup.present() || req.mutationCapturePresent() ||
		!req.ReadFenceID.IsZero() || req.HasMinPosition || req.RowBatch.present() {
		errResp := NewErrorResponse(ErrorMalformedRequest, "RF3 SQL read does not support this execution mode")
		if semanticDirect {
			if !replicatedSQLResponseFits(errResp, budget.resultBytes) {
				return fencedSQLResult{}, errSQLReadFrameBound
			}
			return fencedSQLResult{semantic: errResp}, nil
		}
		encoded, encErr := encodeSQLReadError(errResp, budget.resultBytes)
		return fencedSQLResult{encoded: encoded}, encErr
	}
	rows := replicatedSQLMaxRows
	if req.MaxRows > 0 && req.MaxRows < uint64(rows) {
		rows = int(req.MaxRows)
	}
	if req.MaxResultBytes > 0 && req.MaxResultBytes < uint64(maxBytes) {
		maxBytes = int(req.MaxResultBytes)
	}
	flag := &frame.cancel
	flag.Reset()
	flag.BindDone(ctx.Done())
	defer flag.BindDone(nil)
	extensions, extErr := ext.ManagerForImage(req.Extensions)
	if extErr != nil {
		return fencedSQLResult{}, extErr
	}
	options := query.ExecOptions{
		Clock:  req.SQLClock,
		Cancel: flag, ResultRows: rows, ResultBytes: int64(maxBytes),
		MemoryBytes: budget.workingBytes, IntermediateBytes: budget.workingBytes,
		GrowWorkBudgetOnIndexDecline: budget.workingBytes < replicatedSQLWorkingBytes,
		AggregateBytes:               budget.workingBytes,
		SpillBytes:                   budget.spillBytes,
		Extensions:                   extensions,
	}
	options.Memory = beginReplicatedSQLMemory(&frame.memory, flag)
	defer func() { err = endReplicatedSQLMemory(&frame.memory, flag, err) }()
	if reusable, ok := source.(interface {
		AcquireReplicatedTrustedPointReadInto(context.Context, replication.RelationID, []byte,
			replicatedstate.PointReadResult, [][]byte, string, []sqldriver.ParamType, bool, query.ExecOptions, *sqldriver.ReplicatedReadLease) error
	}); ok && point.Fence.Applied != 0 && point.Fence.RelationManifestDigest != ([32]byte{}) {
		err := reusable.AcquireReplicatedTrustedPointReadInto(ctx, primary.Relation, primary.Keys[0],
			point, primary.PrimaryPaths, req.SQL, req.ParamTypes, req.PartialAggregate, options, &frame.point)
		if err == nil {
			return executeFencedSQLLease(ctx, &frame.point, req, budget, flag, &frame.cursor, semanticDirect, frame.directSQL, &frame.encodedBuf)
		}
		if !errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, err
		}
	}
	if reusable, ok := source.(interface {
		AcquireReplicatedPointReadInto(context.Context, replication.RelationID, []byte, bool,
			[]byte, [][]byte, string, []sqldriver.ParamType, bool, query.ExecOptions, *sqldriver.ReplicatedReadLease) error
	}); ok {
		err := reusable.AcquireReplicatedPointReadInto(ctx, primary.Relation, primary.Keys[0],
			point.Found, point.Value, primary.PrimaryPaths, req.SQL, req.ParamTypes, req.PartialAggregate, options, &frame.point)
		if err == nil {
			return executeFencedSQLLease(ctx, &frame.point, req, budget, flag, &frame.cursor, semanticDirect, frame.directSQL, &frame.encodedBuf)
		}
		if !errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, err
		}
	}
	if reusable, ok := source.(replicatedSQLPointReadReuseSource); ok {
		lease, acquireErr := reusable.AcquireReplicatedPointRead(
			ctx, primary.Relation, primary.Keys[0], point.Found, point.Value,
			primary.PrimaryPaths, req.SQL, req.ParamTypes, req.PartialAggregate,
			options,
		)
		if acquireErr == nil {
			return executeFencedSQLLease(ctx, lease, req, budget, flag, &frame.cursor, semanticDirect, frame.directSQL, &frame.encodedBuf)
		}
		if !errors.Is(acquireErr, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, acquireErr
		}
	}
	session, err := source.NewPointReadSession(
		ctx, primary.Relation, primary.Keys[0], point.Found, point.Value,
		primary.PrimaryPaths, options,
	)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer session.Close()
	prepared, err := prepareShardSQL(
		ctx, session, req.SQL, req.ParamTypes, req.PartialAggregate,
	)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer prepared.Close()
	cursor := &frame.cursor
	defer cursor.Close()
	if err := prepared.QueryCandidateKeysInto(
		ctx, runtimeArgs(req.Params), primary.PrimaryPaths, primary.Keys, cursor,
	); err != nil {
		return fencedSQLResult{}, err
	}
	encoding := trace.StartRegion(ctx, "sql.read.encode")
	defer encoding.End()
	if semanticDirect {
		if frame.directSQL != nil {
			sem, matErr := materializeSQLReadCursorDirect(cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag, frame.directSQL)
			return fencedSQLResult{semantic: sem}, matErr
		}
		sem, matErr := materializeSQLReadCursor(cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag)
		return fencedSQLResult{semantic: sem}, matErr
	}
	encoded, encErr := encodeSQLReadCursorInto(frame.encodedBuf, cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag)
	if encErr == nil {
		frame.encodedBuf = encoded
	}
	return fencedSQLResult{encoded: encoded}, encErr
}

func executeFencedSQLLease(
	ctx context.Context,
	lease *sqldriver.ReplicatedReadLease,
	req *ShardRequest,
	budget replicatedSQLBudget,
	flag *query.CancelFlag,
	cursor *sqldriver.Cursor,
	semanticDirect bool,
	directSQL *DirectSQLTarget,
	encodedBuf *[]byte,
) (res fencedSQLResult, err error) {
	if lease == nil {
		return fencedSQLResult{}, sqldriver.ErrReplicatedReadLeaseClosed
	}
	// Finish invalidates the lease on normal return. During a panic these
	// defers close the cursor and retire its still-active execution slot.
	defer func() { _ = lease.Abort(nil) }()
	if cursor == nil {
		cursor = &sqldriver.Cursor{}
	}
	defer func() { _ = cursor.Close() }()
	whole := !semanticDirect && encodedBuf != nil && !req.PrimaryKeyRead.present()
	if whole {
		res.encoded, err = encodeSQLReadInto(ctx, *encodedBuf, lease, runtimeArgs(req.Params), cursor, budget.resultBytes, flag)
		if err == nil {
			*encodedBuf = res.encoded
		}
	} else if req.PrimaryKeyRead.present() {
		err = lease.QueryCandidateKeysInto(
			ctx, runtimeArgs(req.Params), req.PrimaryKeyRead.PrimaryPaths,
			req.PrimaryKeyRead.Keys, cursor,
		)
	} else {
		err = lease.QueryInto(ctx, runtimeArgs(req.Params), cursor)
	}
	if err == nil && !whole {
		encoding := trace.StartRegion(ctx, "sql.read.encode")
		if semanticDirect {
			if directSQL != nil {
				res.semantic, err = materializeSQLReadCursorDirect(
					cursor.Snapshot(), lease.Columns(), budget.resultBytes, flag, directSQL,
				)
			} else {
				res.semantic, err = materializeSQLReadCursor(
					cursor.Snapshot(), lease.Columns(), budget.resultBytes, flag,
				)
			}
		} else if encodedBuf != nil {
			res.encoded, err = encodeSQLReadCursorInto(
				*encodedBuf, cursor.Snapshot(), lease.Columns(), budget.resultBytes, flag,
			)
			if err == nil {
				*encodedBuf = res.encoded
			}
		} else {
			res.encoded, err = encodeSQLReadCursor(
				cursor.Snapshot(), lease.Columns(), budget.resultBytes, flag,
			)
		}
		encoding.End()
	}
	if closeErr := cursor.Close(); err == nil {
		err = closeErr
	}
	finishErr := lease.Finish(err)
	if err == nil {
		err = finishErr
	}
	return res, err
}

// Preserve context errors for both query execution and result encoding.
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

func replicatedSQLContextError(ctx context.Context, err error) error {
	if contextErr := ctx.Err(); contextErr != nil && (err == nil || errors.Is(err, query.ErrCanceled)) {
		return contextErr
	}
	return err
}

// sqlLimit leaves native frame capacity outside SQL execution reservations.
// Small custom budgets retain their previous ability to run one maximum query.
func (budget *replicatedFrameByteBudget) sqlLimit() int64 {
	return min(budget.limit, max(replicatedSQLMaximumReservationBytes, budget.limit-defaultReplicatedNativeFrameHeadroom))
}

// tryReserveSQL atomically reserves SQL and shared frame capacity without
// acquiring waitMu. Failed reservations never retain partial capacity.
func (budget *replicatedFrameByteBudget) tryReserveSQL(bytes int64) bool {
	limit := budget.sqlLimit()
	if bytes <= 0 || bytes > limit {
		return false
	}
	if next := budget.sqlUsed.Add(bytes); next >= bytes && next <= limit {
		if budget.reserve(bytes) {
			return true
		}
	}
	budget.sqlUsed.Add(-bytes)
	return false
}

func (budget *replicatedFrameByteBudget) releaseSQL(bytes int64) {
	budget.sqlUsed.Add(-bytes)
	budget.release(bytes)
}

// reserveSQL applies bounded backpressure before taking a ReadIndex cut. Waiting
// requests retain only their already charged wire frames, never SQL workspaces
// or snapshots. Native operations retain nonblocking shared-frame admission.
func (budget *replicatedFrameByteBudget) reserveSQL(ctx context.Context, bytes int64) bool {
	if budget == nil || bytes <= 0 || bytes > budget.sqlLimit() || ctx.Err() != nil {
		return false
	}
	if budget.waiters.Load() == 0 && budget.tryReserveSQL(bytes) {
		return true
	}
	budget.waitMu.Lock()
	if budget.waiters.Load() >= 16 {
		budget.waitMu.Unlock()
		return false
	}
	budget.waiters.Add(1)
	defer budget.waiters.Add(-1)
	for {
		if ctx.Err() != nil {
			budget.waitMu.Unlock()
			return false
		}
		if budget.tryReserveSQL(bytes) {
			budget.waitMu.Unlock()
			return true
		}
		if budget.changed == nil {
			budget.changed = make(chan struct{})
		}
		changed := budget.changed
		budget.waitMu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-changed:
		}
		budget.waitMu.Lock()
	}
}

// beginReplicatedSQLMemory starts one SQL attempt's reservation against the
// installed node ledger and binds its shed signal into the attempt's flag.
// It returns the reservation for ExecOptions.Memory, or nil when the node has
// no memory plan.
func beginReplicatedSQLMemory(memory *nodemem.Reservation, flag *query.CancelFlag) *nodemem.Reservation {
	memory.Begin(nodemem.Installed())
	if !memory.Active() {
		return nil
	}
	flag.BindShed(memory.ShedSignal())
	return memory
}

// endReplicatedSQLMemory reports a shed attempt as nodemem.ErrQueryShed
// rather than a cancellation, unbinds the shed signal before the pooled flag
// can be reused, and returns every byte the attempt charged.
func endReplicatedSQLMemory(memory *nodemem.Reservation, flag *query.CancelFlag, err error) error {
	if !memory.Active() {
		return err
	}
	if err != nil && memory.Shed() && errors.Is(err, query.ErrCanceled) {
		err = nodemem.ErrQueryShed
	}
	flag.BindShed(nil)
	memory.Release()
	return err
}
