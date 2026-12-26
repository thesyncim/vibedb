package shardservice

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (server *ReplicatedServer) executeReplicated(
	ctx context.Context,
	request *ReplicatedRequest,
) *ReplicatedResponse {
	return server.executeReplicatedAuthenticated(ctx, request, false)
}

// executeReplicatedAuthenticated and executeReplicatedAuthenticatedInto are
// the network entries (sequential stream and mux). They apply the resource
// watermark exactly as DispatchReplicated does for in-process callers.
func (server *ReplicatedServer) executeReplicatedAuthenticated(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
) *ReplicatedResponse {
	if code := server.admitReplicatedResources(request); code != ReplicatedRefusalNone {
		return replicatedResourceRefusal(code)
	}
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, nil, false, nil, nil)
}

func (server *ReplicatedServer) executeReplicatedAuthenticatedInto(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	if code := server.admitReplicatedResources(request); code != ReplicatedRefusalNone {
		return replicatedResourceRefusalInto(dst, code)
	}
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, nil, false, nil, dst)
}

// replicatedResourceRefusal is returned before Probe or proposal submission,
// so provably nothing was admitted. It is state-free and typed by the
// tripped watermark, so the caller reports a resource condition rather than
// an unreachable leader.
func replicatedResourceRefusal(code ReplicatedRefusalCode) *ReplicatedResponse {
	return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: code}
}

func replicatedResourceRefusalInto(dst *ReplicatedResponse, code ReplicatedRefusalCode) *ReplicatedResponse {
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: code}
	return response
}

func allowAllServingState(raftservice.ServingState) bool {
	return true
}

func ensureReplicatedResponse(dst *ReplicatedResponse) *ReplicatedResponse {
	if dst != nil {
		return dst
	}
	return new(ReplicatedResponse)
}

// executeReplicatedAuthenticatedCallValidated is the internal semantic
// dispatch path. DispatchReplicated has already run the complete call grammar
// and frame-size check before admission, so a typed SQL read can skip repeating
// that immutable validation while legacy/direct callers retain the checked
// wrapper above.
func (server *ReplicatedServer) executeReplicatedAuthenticatedCallValidated(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	sql *ShardRequest,
	semanticValidated bool,
) *ReplicatedResponse {
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, sql, semanticValidated, nil, nil)
}

func (server *ReplicatedServer) executeReplicatedAuthenticatedCallDirect(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	sql *ShardRequest,
	semanticValidated bool,
	directSQL *DirectSQLTarget,
) *ReplicatedResponse {
	return server.executeReplicatedAuthenticatedCallDirectInto(ctx, request, authenticated, sql, semanticValidated, directSQL, nil)
}

func (server *ReplicatedServer) executeReplicatedAuthenticatedCallDirectInto(
	ctx context.Context,
	request *ReplicatedRequest,
	authenticated bool,
	sql *ShardRequest,
	semanticValidated bool,
	directSQL *DirectSQLTarget,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	authorizedOwner, fusedProposal := server.owner.(replicatedAuthorizedOwner)
	fusedProposal = fusedProposal && request.Operation == ReplicatedPropose
	// QueryLeader normally starts with a status probe so the SQL identity can
	// be checked before taking a read cut. A canonical single-key request can
	// establish that same identity from the serialized point cut, avoiding the
	// duplicate owner-lane barrier. Decode a remote nested SQL frame once here;
	// local semantic callers already supplied the typed request.
	query := sql
	queryValidated := semanticValidated
	var pooledQuery *ShardRequest
	if request.Operation == ReplicatedQueryLeader {
		if query == nil {
			pooled := acquirePooledShardRequest()
			if decodeErr := decodeReplicatedSQLRequestInto(request.Query, pooled); decodeErr == nil {
				pooledQuery = pooled
				defer releasePooledShardRequest(pooledQuery)
				query, queryValidated = pooled, true
			} else {
				releasePooledShardRequest(pooled)
			}
		} else if !queryValidated && ValidateRequest(query) == nil {
			queryValidated = true
		}
	}
	fusedPoint := request.Operation == ReplicatedQueryLeader && query != nil &&
		queryValidated && replicatedSQLPointReadEligible(query)
	if fusedPoint {
		_, fusedPoint = server.owner.(replicatedSQLPointReadOwner)
	}
	fusedData := false
	if request.Operation == ReplicatedQueryLeader && query != nil && queryValidated && !fusedPoint {
		if query.ReadPolicy == ReadStale {
			_, hasLegacyFollower := server.owner.(ReplicatedSQLFollowerReadOwner)
			_, hasFollowerInto := server.owner.(replicatedSQLFollowerReadIntoOwner)
			fusedData = !hasLegacyFollower && hasFollowerInto
		} else if query.ReadPolicy == ReadFollower {
			_, fusedData = server.owner.(replicatedSQLFollowerReadIntoOwner)
		} else {
			_, hasRead := server.owner.(replicatedSQLReadOwner)
			_, hasPoint := server.owner.(replicatedSQLPointReadOwner)
			fusedData = hasRead && hasPoint
		}
	}
	fusedQuery := fusedPoint || fusedData
	fusedRead := replicatedReadOperation(request.Operation) || fusedQuery
	var readAuthorize raftservice.ProposalAuthorization
	if fusedRead || request.Operation == ReplicatedQueryLeader {
		if authenticated && server.transition != nil {
			readAuthorize = func(candidate raftservice.ServingState) bool {
				return server.serving == nil || server.serving(candidate) ||
					server.transition(candidate, request)
			}
		} else if server.serving != nil {
			readAuthorize = server.serving
		}
	}
	var concurrentReadAuthorize raftservice.ConcurrentReadAuthorization
	if fusedQuery && (query == nil || (query.ReadPolicy != ReadStale && query.ReadPolicy != ReadFollower)) &&
		server.serving != nil && server.concurrentServing != nil &&
		(!authenticated || server.transition == nil || server.concurrentTransition != nil) {
		if authenticated && server.concurrentTransition != nil {
			concurrentReadAuthorize = func(candidate raftservice.ServingState) bool {
				return server.concurrentServing(candidate) ||
					server.concurrentTransition(candidate, request)
			}
		} else {
			concurrentReadAuthorize = server.concurrentServing
		}
	}
	var state raftservice.ServingState
	var wireState ReplicatedMemberState
	if !fusedProposal && !fusedRead {
		var stateErr error
		state, stateErr = server.owner.Probe(ctx, request.Fence.Group)
		wireState = replicatedWireState(state)
		if stateErr != nil {
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			}
			return response
		}
		if server.serving != nil && !server.serving(state) &&
			(!authenticated || server.transition == nil || !server.transition(state, request)) {
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
				HasState: true, State: wireState,
			}
			return response
		}
		if request.Fence.AllocationGeneration != state.Identity.AllocationGeneration {
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence,
				HasState: true, State: wireState,
			}
			return response
		}
	}
	if request.Operation == ReplicatedProbe {
		response := ensureReplicatedResponse(dst)
		*response = ReplicatedResponse{Kind: ReplicatedHandshake, HasState: true, State: wireState}
		return response
	}
	if request.Operation == ReplicatedMembership {
		err := server.owner.ApplyMembership(ctx, raftservice.MembershipRequest{
			Fence: replicatedServingFence(request.Fence),
			Kind:  request.Membership.Kind, TransitionID: request.Membership.TransitionID,
			MetadataEpoch:             request.Membership.MetadataEpoch,
			CatalogGeneration:         request.Membership.CatalogGeneration,
			ExpectedReplicaSetVersion: request.Membership.ExpectedReplicaSetVersion,
			SourceMember:              request.Membership.SourceMember,
			TargetMember:              request.Membership.TargetMember,
		})
		if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
			wireState = replicatedWireState(refreshed)
		}
		if err == nil {
			return &ReplicatedResponse{Kind: ReplicatedMembershipAccepted, HasState: true, State: wireState}
		}
		switch {
		case errors.Is(err, raftservice.ErrOutcomeUnknown), errors.Is(err, context.Canceled),
			errors.Is(err, context.DeadlineExceeded):
			return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
		case errors.Is(err, raftmodel.ErrNotLeader):
			return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
		case errors.Is(err, raftservice.ErrMembershipUnauthorized):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipUnauthorized)
		case errors.Is(err, raftservice.ErrMembershipStale), errors.Is(err, raftservice.ErrServingFence):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipStale)
		case errors.Is(err, raftservice.ErrMembershipMalformed):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipMalformed)
		case errors.Is(err, raftservice.ErrMembershipNotCaughtUp):
			return membershipRefusal(wireState, ReplicatedRefusalMembershipNotCaughtUp)
		case errors.Is(err, raftmodel.ErrAdmissionBound), errors.Is(err, raftmodel.ErrConfChangePending),
			errors.Is(err, raftmodel.ErrLeaderTransferPending):
			return membershipRefusal(wireState, ReplicatedRefusalAdmissionBound)
		default:
			return membershipRefusal(wireState, ReplicatedRefusalUnavailable)
		}
	}
	if request.Operation == ReplicatedQueryLeader {
		return server.executeReplicatedQueryCallDirectInto(ctx, request, state, query, readAuthorize, queryValidated, sql != nil, fusedQuery, directSQL, concurrentReadAuthorize, dst)
	}
	if request.Operation == ReplicatedReadBarrier || request.Operation == ReplicatedReadBarrierStaleDemand {
		return server.readLinearizableBarrier(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedRowLock {
		return server.handleReplicatedRowLock(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedReadBatchLeader {
		batchOwner, ok := server.owner.(interface {
			ReadPointBatch(context.Context, raftservice.PointReadBatchRequest) (raftservice.PointReadBatchResult, raftservice.PointReadLease, error)
		})
		if !ok {
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		result, readLease, readErr := batchOwner.ReadPointBatch(ctx, raftservice.PointReadBatchRequest{
			Fence:  replicatedServingFence(request.Fence),
			Packed: request.BatchRead, MinimumApplied: request.MinimumApplied,
			MaxResultBytes: int(request.MaxValueBytes), Authorize: readAuthorize,
		})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{Kind: ReplicatedReadBatchResult,
				HasState: true, State: wireState, ReadApplied: result.Applied,
				Value: result.Data, readLease: readLease}
			if validReplicatedResponse(response) {
				return response
			}
			if readLease != nil {
				readLease.Release()
			}
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		return server.pointReadFailure(ctx, request, wireState, readErr, dst)
	}
	if request.Operation == ReplicatedReadLeader || request.Operation == ReplicatedReadFollower {
		result, readLease, readErr := server.owner.ReadPoint(ctx, raftservice.PointReadRequest{
			Fence:    replicatedServingFence(request.Fence),
			Relation: request.Relation, Key: request.Key,
			MinimumApplied: request.MinimumApplied, MaxValueBytes: int(request.MaxValueBytes),
			Linearizable: request.Operation == ReplicatedReadLeader, Authorize: readAuthorize,
		})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			kind := ReplicatedReadMissing
			if result.Found {
				kind = ReplicatedReadFound
			}
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{Kind: kind, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: result.Value, readLease: readLease}
			if validReplicatedResponse(response) {
				return response
			}
			if readLease != nil {
				readLease.Release()
			}
			return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
				HasState: true, State: wireState}
		}
		return server.pointReadFailure(ctx, request, wireState, readErr, dst)
	}
	if request.Operation == ReplicatedTransactionRead {
		read, ok := replicatedTransactionRecoveryRead(request.TransactionRead)
		if !ok {
			return &ReplicatedResponse{Kind: ReplicatedRefusal,
				Refusal: ReplicatedRefusalUnavailable, HasState: true, State: wireState}
		}
		result, readLease, readErr := server.owner.ReadTransaction(ctx, raftservice.TransactionReadRequest{
			Fence:      replicatedServingFence(request.Fence),
			Capability: request.Capability, Read: read, Authorize: readAuthorize,
		})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			value, encodeErr := AppendReplicatedTransactionReadValue(nil,
				ReplicatedTransactionReadValue{
					Kind: request.TransactionRead.Kind, Complete: result.Complete,
					Records: result.Records,
				})
			logicalBytes := len(value) - replicatedTransactionReadValueHeaderBytes
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedTransactionReadResult, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: value, readLease: readLease,
			}
			return finishRecoveryRead(response, encodeErr == nil && logicalBytes >= 0 &&
				logicalBytes <= int(request.TransactionRead.MaxBytes) &&
				result.Applied >= request.TransactionRead.MinimumApplied)
		}
		return server.recoveryReadFailure(ctx, request, wireState, readErr, dst)
	}
	if request.Operation == ReplicatedRequestLedgerRead {
		wireRead := request.RequestLedgerRead
		read := replicatedstate.RequestLedgerReadRequest{
			Key: wireRead.Key, ExpectedRangeIdentity: wireRead.ExpectedRangeIdentity,
			Kind: wireRead.Kind, Ordinal: wireRead.Ordinal, ContentRoot: wireRead.ContentRoot,
			MinimumApplied: wireRead.MinimumApplied, MaxBytes: wireRead.MaxBytes,
		}
		result, readLease, readErr := server.owner.ReadRequestLedger(ctx,
			raftservice.RequestLedgerReadRequest{
				Fence:      replicatedServingFence(request.Fence),
				Capability: request.Capability, Read: read, Authorize: readAuthorize,
			})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			value, encodeErr := AppendReplicatedRequestLedgerReadValue(nil,
				ReplicatedRequestLedgerReadValue{
					Found: result.Found, AuthoritativeKind: result.AuthoritativeKind,
					Value: result.Value,
				})
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedRequestLedgerReadResult, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: value, readLease: readLease,
			}
			return finishRecoveryRead(response, encodeErr == nil && len(result.Value) <= int(wireRead.MaxBytes) &&
				result.Applied >= wireRead.MinimumApplied)
		}
		return server.recoveryReadFailure(ctx, request, wireState, readErr, dst)
	}
	if request.Operation == ReplicatedRouteGateRead {
		return server.readRouteGate(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedExecutionPinScan {
		return server.scanExecutionPins(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedOpenRequestScan {
		return server.scanOpenRequests(ctx, request, wireState, readAuthorize, dst)
	}
	if request.Operation == ReplicatedExecutionPinRead {
		wireRead := request.ExecutionPinRead
		result, readLease, readErr := server.owner.ReadExecutionPin(ctx,
			raftservice.ExecutionPinReadRequest{
				Fence:      replicatedServingFence(request.Fence),
				Capability: request.Capability, Pin: wireRead.Pin,
				MinimumApplied: wireRead.MinimumApplied, Authorize: readAuthorize,
			})
		if readErr != nil && readLease != nil {
			readLease.Release()
			readLease = nil
		}
		if readErr == nil {
			wireState = replicatedWireState(result.State)
			wireState = replicatedReadState(wireState, request.Fence, result.Applied)
			value, encodeErr := AppendReplicatedExecutionPinReadValue(nil,
				ReplicatedExecutionPinReadValue{
					Found: result.Found, Record: result.Record, CommitClock: result.CommitClock,
				})
			response := ensureReplicatedResponse(dst)
			*response = ReplicatedResponse{
				Kind: ReplicatedExecutionPinReadResult, HasState: true, State: wireState,
				ReadApplied: result.Applied, Value: value, readLease: readLease,
			}
			return finishRecoveryRead(response, encodeErr == nil && result.Applied >= wireRead.MinimumApplied)
		}
		return server.recoveryReadFailure(ctx, request, wireState, readErr, dst)
	}

	proposalState := wireState
	// SubmitOwned revalidates this complete fence immediately before registry
	// admission. A settled result therefore authenticates the request fence
	// even if an unrelated owner-lane transition followed the initial probe.
	proposalState.Fence = request.Fence
	servingFence := replicatedServingFence(request.Fence)
	var (
		postApplyReleaseGroup raftmember.GroupKey
		postApplyReleaseTerm  uint64
		postApplyReleaseOwner RowLockOwnerID
	)
	// Fast zero-alloc check: skips OpenCommand entirely when no row locks are active.
	if server.rowLocks != nil && server.rowLocks.ActiveCount() > 0 {
		if cmdView, cmdErr := replication.OpenCommand(request.Command); cmdErr == nil {
			var (
				gateNeeded bool
				ownerID    RowLockOwnerID
			)
			switch cmdView.Kind() {
			case replication.CommandMutationBatch:
				gateNeeded = cmdView.RelationCount() > 0
			case replication.CommandTransaction:
				ownerID = RowLockOwnerID(cmdView.ClientID)
				gateNeeded = cmdView.RelationCount() > 0
				if _, txOp, ok := cmdView.TransactionIdentity(); ok {
					if txOp == distributedtxn.ReplicatedApplySingleTarget ||
						txOp == distributedtxn.ReplicatedApplyReleaseTarget ||
						txOp == distributedtxn.ReplicatedAbortReleaseTarget {
						postApplyReleaseGroup = request.Fence.Group
						postApplyReleaseTerm = request.Fence.Term
						postApplyReleaseOwner = ownerID
					}
				}
			}
			if gateNeeded {
				if gateErr := server.rowLocks.GateWrite(
					ctx, request.Fence.Group, request.Fence.Term, ownerID, cmdView, server.requestTimeout,
				); gateErr != nil {
					probeCtx, cancelProbe := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
					if refreshed, refreshErr := server.owner.Probe(probeCtx, request.Fence.Group); refreshErr == nil {
						wireState = replicatedWireState(refreshed)
					} else if validReplicatedMemberState(proposalState) {
						wireState = proposalState
					}
					cancelProbe()
					hasState := validReplicatedMemberState(wireState)
					switch {
					case errors.Is(gateErr, ErrRowLockDeadlock):
						return &ReplicatedResponse{
							Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeadlock,
							HasState: hasState, State: wireState,
						}
					case errors.Is(gateErr, ErrRowLocked), errors.Is(gateErr, context.DeadlineExceeded):
						return &ReplicatedResponse{
							Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalRowLocked,
							HasState: hasState, State: wireState,
						}
					case errors.Is(gateErr, ErrRowLockStaleTerm):
						return &ReplicatedResponse{
							Kind:     ReplicatedNotLeader,
							HasState: hasState, State: wireState,
						}
					default:
						return &ReplicatedResponse{
							Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
							HasState: hasState, State: wireState,
						}
					}
				}
			}
		}
	}
	var result raftservice.Result
	var err error
	if fusedProposal {
		var proposalAuthorize raftservice.ProposalAuthorization
		if authenticated && server.transition != nil {
			proposalAuthorize = func(candidate raftservice.ServingState) bool {
				return server.serving == nil || server.serving(candidate) ||
					server.transition(candidate, request)
			}
		} else if server.serving != nil {
			proposalAuthorize = server.serving
		} else {
			proposalAuthorize = allowAllServingState
		}
		result, err = authorizedOwner.SubmitOwnedAuthorized(
			ctx, servingFence, request.Command, proposalAuthorize,
		)
		proposalState = replicatedWireState(result.State)
		proposalState.Fence = request.Fence
	} else {
		result, err = server.owner.SubmitOwned(ctx, servingFence, request.Command)
	}
	if err == nil {
		if postApplyReleaseOwner != (RowLockOwnerID{}) && server.rowLocks != nil {
			server.rowLocks.ReleaseAll(postApplyReleaseGroup, postApplyReleaseTerm, postApplyReleaseOwner)
		}
		// Settlement is a stronger witness than a second status probe: the
		// exact command has already been observed in a published applied batch.
		// Preserve the fence that SubmitOwned accepted and advance only its
		// monotonic Raft watermarks. Besides avoiding a serialized lane RTT,
		// this cannot accidentally pair the completion with a later fence.
		wireState = replicatedStateAtApplied(proposalState, result.Outcome.AppliedIndex)
		response := ensureReplicatedResponse(dst)
		var mutationRefusal []byte
		if result.RefusalLen > 0 && int(result.RefusalLen) <= len(result.Refusal) {
			// Copy out of result.Refusal instead of slicing the inline array so
			// storing MutationRefusal on response does not force the entire
			// raftservice.Result onto the heap on every normal applied write.
			mutationRefusal = make([]byte, int(result.RefusalLen))
			copy(mutationRefusal, result.Refusal[:result.RefusalLen])
		}
		*response = ReplicatedResponse{
			Kind: ReplicatedCompletion, HasState: true, State: wireState,
			Outcome: result.Outcome, RequestDigest: replicatedRequestDigest(request.Command),
			Completion:      result.Completion,
			MutationRefusal: mutationRefusal,
			ReturnDocs:      result.ReturnDocs,
			readLease:       result.ReturnDocsLease(),
		}
		if validReplicatedResponse(response) {
			return response
		}
		result.ReleaseReturnDocs()
		server.proposalInvalidCompletion.Add(1)
		server.proposalInvalidCompletionReasons.Or(
			uint64(replicatedCompletionInvalidReasons(response)))
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	}
	// Refresh the leader hint after a definite owner-lane refusal. The refresh
	// cannot turn an admitted unknown result into a definite claim.
	if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
		wireState = replicatedWireState(refreshed)
	}
	switch {
	case result.Outcome.Code == raftserve.OutcomeProposalAbandoned ||
		errors.Is(err, raftserve.ErrProposalAbandoned):
		server.proposalUnknownAbandoned.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case result.Outcome.Code == raftserve.OutcomeNotLeader:
		server.proposalUnknownSubmit.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrOutcomeUnknown),
		errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded):
		// SubmitOwned was entered with a complete canonical proposal. A local
		// deadline cannot prove whether admission won the cancellation race.
		server.proposalUnknownSubmit.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case isTypedPreAdmissionNotLeader(err):
		return &ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
	case errors.Is(err, raftmodel.ErrNotLeader):
		// A bare sentinel does not distinguish a refusal before registry
		// admission from a settled or otherwise uncertain admitted result.
		server.proposalUnknownSubmit.Add(1)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrServingFence):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence,
			HasState: true, State: wireState,
		}
	case errors.Is(err, raftservice.ErrServingAuthorization):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			HasState: true, State: wireState,
		}
	case result.Outcome.Code == raftserve.OutcomeMemoryPressure ||
		errors.Is(err, nodemem.ErrRaftMemory):
		server.resourceRejected.Add(1)
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalMemoryPressure,
		}
	case result.Outcome.Code == raftserve.OutcomeRouteGateDraining ||
		errors.Is(err, replicatedstate.ErrRouteGateDraining):
		// The leader refused the direct apply at admission because its route
		// gate is draining: nothing entered Raft. Naming it apart from a
		// generic proposal refusal keeps the proposer's leader hint and tells
		// it to wait for the drain rather than for a catalog publication.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalRouteGateDraining,
			HasState: true, State: wireState,
		}
	case result.Outcome.Code == raftserve.OutcomeTransactionLive ||
		errors.Is(err, replicatedstate.ErrTransactionLive):
		// The push-abort met a live interactive coordinator lease at
		// admission: nothing entered Raft and the leader still leads.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalTransactionLive,
			HasState: true, State: wireState,
		}
	case result.Outcome.Code == raftserve.OutcomeProposalRefused ||
		errors.Is(err, raftserve.ErrProposalRefused):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalProposalRefused,
			HasState: true, State: wireState,
		}
	case result.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeAdmissionBound}) &&
		len(result.Completion) == 0 && errors.Is(err, replicatedstate.ErrAdmissionBound):
		// The registry can observe a bounded local-core refusal through its
		// proposal-admission callback. AppliedIndex==0 is the proof that this
		// exact command never entered Raft, so expose a definite pre-admission
		// refusal instead of misclassifying it as an invalid applied result. The
		// caller decides whether its cause is transient; malformed or oversized
		// commands can reach the same bounded refusal and must not be spun on.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound,
			HasState: true, State: wireState,
		}
	case result.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeExecutionPinRefused}) &&
		len(result.Completion) == 0 && errors.Is(err, replicatedstate.ErrExecutionPinRefused):
		// The pin's replicated state refused the transition at admission:
		// nothing entered Raft. It is named apart from an admission bound so
		// the proposer re-reads the pin instead of treating it as overload.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalExecutionPinRefused,
			HasState: true, State: wireState,
		}
	case result.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeRetryRetired}) &&
		len(result.Completion) == 0 && errors.Is(err, replicatedstate.ErrRetryRetired):
		// Admission observed the durable session retirement floor, so this
		// exact request cannot execute again. No new Raft entry was applied:
		// preserve that distinction instead of manufacturing an apply witness.
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalRetryRetired,
			HasState: true, State: proposalState, Outcome: result.Outcome,
			RequestDigest: replicatedRequestDigest(request.Command),
		}
	case result.Outcome.Code > raftserve.OutcomeCompletion &&
		result.Outcome.Code < raftserve.OutcomeProposalRefused:
		wireState = replicatedStateAtApplied(proposalState, result.Outcome.AppliedIndex)
		response := &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalDeterministic,
			HasState: true, State: wireState, Outcome: result.Outcome,
			RequestDigest: replicatedRequestDigest(request.Command),
		}
		if validReplicatedResponse(response) {
			return response
		}
		server.proposalInvalidDeterministic.Add(1)
		server.proposalInvalidDeterministicReasons.Or(
			uint64(replicatedDeterministicInvalidReasons(response)))
		server.proposalInvalidDeterministicCode.Store(uint32(response.Outcome.Code))
		server.proposalInvalidDeterministicApplied.Store(response.Outcome.AppliedIndex)
		server.proposalInvalidDeterministicState.Store(response.State.Applied)
		return &ReplicatedResponse{Kind: ReplicatedOutcomeUnknown, HasState: true, State: wireState}
	case errors.Is(err, raftservice.ErrIngressFull),
		errors.Is(err, raftservice.ErrPendingProposalsFull):
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound,
			HasState: true, State: wireState,
		}
	default:
		return &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			HasState: true, State: wireState,
		}
	}
}

func replicatedReadOperation(operation ReplicatedOperation) bool {
	switch operation {
	case ReplicatedReadLeader, ReplicatedReadFollower, ReplicatedReadBatchLeader,
		ReplicatedTransactionRead, ReplicatedRequestLedgerRead,
		ReplicatedExecutionPinRead, ReplicatedRouteGateRead,
		ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand, ReplicatedExecutionPinScan,
		ReplicatedOpenRequestScan, ReplicatedRowLock:
		return true
	default:
		return false
	}
}

func replicatedStateAtApplied(
	state ReplicatedMemberState,
	applied uint64,
) ReplicatedMemberState {
	if state.Applied < applied {
		state.Applied = applied
	}
	if state.Commit < applied {
		state.Commit = applied
	}
	return state
}

func replicatedReadState(
	state ReplicatedMemberState,
	fence ReplicatedFence,
	applied uint64,
) ReplicatedMemberState {
	// Every successful read path revalidates this complete fence at the exact
	// data cut it returns. Preserve that evidence and advance only monotonic
	// Raft watermarks, rather than pairing the read with a later status probe.
	state.Fence = fence
	return replicatedStateAtApplied(state, applied)
}

func replicatedDeterministicInvalidReasons(
	response *ReplicatedResponse,
) ReplicatedDeterministicInvalidReason {
	if response == nil {
		return ReplicatedDeterministicInvalidState | ReplicatedDeterministicInvalidCode |
			ReplicatedDeterministicInvalidAppliedIndex
	}
	reasons := ReplicatedDeterministicInvalidReason(0)
	if !response.HasState || !validReplicatedMemberState(response.State) {
		reasons |= ReplicatedDeterministicInvalidState
	}
	if response.Outcome.Code <= raftserve.OutcomeCompletion ||
		response.Outcome.Code >= raftserve.OutcomeProposalRefused {
		reasons |= ReplicatedDeterministicInvalidCode
	}
	if response.Outcome.AppliedIndex == 0 {
		reasons |= ReplicatedDeterministicInvalidAppliedIndex
	}
	if response.HasState && response.Outcome.AppliedIndex != 0 &&
		response.State.Applied < response.Outcome.AppliedIndex {
		reasons |= ReplicatedDeterministicInvalidStateBehind
	}
	if response.Outcome.CompletionAppliedSequence != 0 {
		reasons |= ReplicatedDeterministicInvalidCompletionSequence
	}
	if response.Outcome.CompletionBytes != 0 {
		reasons |= ReplicatedDeterministicInvalidCompletionBytes
	}
	return reasons
}

func replicatedCompletionInvalidReasons(
	response *ReplicatedResponse,
) ReplicatedCompletionInvalidReason {
	if response == nil {
		return ReplicatedCompletionInvalidNil
	}
	reasons := ReplicatedCompletionInvalidReason(0)
	if !response.HasState || !validReplicatedMemberState(response.State) {
		reasons |= ReplicatedCompletionInvalidState
	}
	if len(response.Completion) > replicatedstate.MaxCompletionEnvelopeBytes {
		reasons |= ReplicatedCompletionInvalidCompletionBound
	}
	if response.Outcome.CompletionBytes != len(response.Completion) {
		reasons |= ReplicatedCompletionInvalidCompletionBytes
	}
	if len(response.Value) > replication.MaxMutationValueBytes {
		reasons |= ReplicatedCompletionInvalidValueBound
	}
	completion, err := replication.OpenCompletion(response.Completion)
	if err != nil {
		reasons |= ReplicatedCompletionInvalidEnvelope
	} else {
		if !validReplicatedCompletionResult(completion) {
			reasons |= ReplicatedCompletionInvalidResult
		}
		if completion.AppliedSequence != response.Outcome.CompletionAppliedSequence {
			reasons |= ReplicatedCompletionInvalidSequence
		}
		if completion.ClusterID != response.State.Fence.Group.ClusterID {
			reasons |= ReplicatedCompletionInvalidClusterID
		}
		if completion.ClusterIncarnation != response.State.Fence.Group.ClusterIncarnation {
			reasons |= ReplicatedCompletionInvalidClusterIncarnation
		}
		if completion.TopologyRecoveryEpoch != response.State.Fence.Group.TopologyRecoveryEpoch {
			reasons |= ReplicatedCompletionInvalidTopologyRecoveryEpoch
		}
		if completion.ShardIncarnation != response.State.Fence.Group.ShardIncarnation {
			reasons |= ReplicatedCompletionInvalidShardIncarnation
		}
		if completion.GroupID != response.State.Fence.Group.GroupID {
			reasons |= ReplicatedCompletionInvalidGroupID
		}
		if completion.AllocationGeneration != response.State.Fence.AllocationGeneration {
			reasons |= ReplicatedCompletionInvalidAllocationGeneration
		}
		if completion.ReplicaSetVersion > response.State.Fence.Command.ReplicaSetVersion {
			reasons |= ReplicatedCompletionInvalidReplicaSetVersion
		}
		if completion.ActivePolicyGeneration != response.State.Fence.Command.ActivePolicyGeneration {
			reasons |= ReplicatedCompletionInvalidActivePolicyGeneration
		}
		if completion.ProtectionEpoch != response.State.Fence.Command.ProtectionEpoch {
			reasons |= ReplicatedCompletionInvalidProtectionEpoch
		}
		if !replicatedCompletionRoutingMatches(completion, response.State.Fence.Command) {
			if completion.RoutingVersion != response.State.Fence.Command.RoutingVersion {
				reasons |= ReplicatedCompletionInvalidRoutingVersion
			}
			if completion.RouteGeneration != response.State.Fence.Command.RouteGeneration {
				reasons |= ReplicatedCompletionInvalidRouteGeneration
			}
		}
	}
	if response.Kind != ReplicatedCompletion {
		reasons |= ReplicatedCompletionInvalidKind
	}
	if response.Refusal != ReplicatedRefusalNone {
		reasons |= ReplicatedCompletionInvalidRefusal
	}
	if response.RequestDigest == ([sha256.Size]byte{}) {
		reasons |= ReplicatedCompletionInvalidRequestDigest
	}
	if response.Outcome.Code != raftserve.OutcomeCompletion {
		reasons |= ReplicatedCompletionInvalidOutcomeCode
	}
	if response.Outcome.AppliedIndex == 0 {
		reasons |= ReplicatedCompletionInvalidAppliedIndex
	}
	if len(response.Completion) == 0 {
		reasons |= ReplicatedCompletionInvalidEmptyCompletion
	}
	if response.ReadApplied != 0 {
		reasons |= ReplicatedCompletionInvalidReadApplied
	}
	if len(response.Value) != 0 {
		reasons |= ReplicatedCompletionInvalidValue
	}
	if response.HasState && response.Outcome.AppliedIndex != 0 &&
		response.State.Applied < response.Outcome.AppliedIndex {
		reasons |= ReplicatedCompletionInvalidStateBehind
	}
	return reasons
}

func membershipRefusal(state ReplicatedMemberState, code ReplicatedRefusalCode) *ReplicatedResponse {
	return &ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: code, HasState: true, State: state}
}

func isTypedPreAdmissionNotLeader(err error) bool {
	var notLeader *raftservice.NotLeaderError
	return errors.As(err, &notLeader)
}

func replicatedServingFence(fence ReplicatedFence) raftservice.ServingFence {
	return raftservice.ServingFence{
		Group:                fence.Group,
		AllocationGeneration: fence.AllocationGeneration,
		Command:              fence.Command,
		MemberID:             fence.MemberID,
		StoreID:              fence.StoreID,
		NodeIncarnation:      fence.NodeIncarnation,
		Term:                 fence.Term,
	}
}

func replicatedWireState(state raftservice.ServingState) ReplicatedMemberState {
	return ReplicatedMemberState{
		Fence: ReplicatedFence{
			Group:                state.Identity.Group,
			AllocationGeneration: state.Identity.AllocationGeneration,
			Command:              state.Command,
			MemberID:             state.Identity.MemberID, StoreID: state.Identity.StoreID,
			NodeIncarnation: state.Identity.NodeIncarnation, Term: state.Status.Term,
		},
		LeaderID: state.Status.LeaderID, Commit: state.Status.Commit,
		Applied: state.Status.Applied, CheckpointApplied: state.Status.CheckpointApplied,
	}
}

// pointReadFailure classifies a failed point or batch read after refreshing
// the leader routing hint from the owner lane.
func (server *ReplicatedServer) pointReadFailure(
	ctx context.Context,
	request *ReplicatedRequest,
	wireState ReplicatedMemberState,
	readErr error,
	dst *ReplicatedResponse,
) *ReplicatedResponse {
	if refreshed, refreshErr := server.owner.Probe(ctx, request.Fence.Group); refreshErr == nil {
		wireState = replicatedWireState(refreshed)
	}
	response := ensureReplicatedResponse(dst)
	switch {
	case errors.Is(readErr, raftmodel.ErrNotLeader),
		errors.Is(readErr, raftmodel.ErrReadLeadershipLost):
		*response = ReplicatedResponse{Kind: ReplicatedNotLeader, HasState: true, State: wireState}
	case errors.Is(readErr, raftservice.ErrServingFence):
		*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalStaleFence,
			HasState: true, State: wireState}
	case errors.Is(readErr, raftservice.ErrServingAuthorization):
		*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			HasState: true, State: wireState}
	case errors.Is(readErr, replicatedstate.ErrReadBehind):
		*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBehind,
			HasState: true, State: wireState}
	case errors.Is(readErr, replicatedstate.ErrReadBufferBound):
		*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalReadBufferBound,
			HasState: true, State: wireState}
	case errors.Is(readErr, replicatedstate.ErrTransactionIntentActive):
		return replicatedIntentRefusalInto(response, readErr, wireState)
	case errors.Is(readErr, raftservice.ErrIngressFull),
		errors.Is(readErr, raftservice.ErrPendingReadsFull):
		*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalAdmissionBound,
			HasState: true, State: wireState}
	default:
		*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			HasState: true, State: wireState}
	}
	return response
}

// replicatedIntentRefusal refuses a read that met an active intent, naming
// the intent's owner when the read knows it.
func replicatedIntentRefusal(err error, state ReplicatedMemberState) *ReplicatedResponse {
	return replicatedIntentRefusalInto(nil, err, state)
}

func replicatedIntentRefusalInto(dst *ReplicatedResponse, err error, state ReplicatedMemberState) *ReplicatedResponse {
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{Kind: ReplicatedRefusal,
		Refusal: ReplicatedRefusalReadIntentActive, HasState: true, State: state}
	if owner, ok := replicatedstate.TransactionIntentOwner(err); ok {
		response.IntentOwner = owner
	}
	return response
}

// A failed recovery read can cross a leadership change. Refresh the
// routing hint, but classify the original refusal against the operation
// that actually ran. Scans use transaction recovery authorization.
func (server *ReplicatedServer) recoveryReadFailure(ctx context.Context, request *ReplicatedRequest, state ReplicatedMemberState, err error, dst *ReplicatedResponse) *ReplicatedResponse {
	if refreshed, probeErr := server.owner.Probe(ctx, request.Fence.Group); probeErr == nil {
		state = replicatedWireState(refreshed)
	}
	dst = ensureReplicatedResponse(dst)
	*dst = ReplicatedResponse{Kind: ReplicatedRefusal, HasState: true, State: state}
	if errors.Is(err, raftmodel.ErrNotLeader) || errors.Is(err, raftmodel.ErrReadLeadershipLost) {
		dst.Kind = ReplicatedNotLeader
	} else {
		dst.Refusal = recoveryReadRefusal(request.Operation, err)
	}
	return dst
}

func recoveryReadRefusal(op ReplicatedOperation, err error) ReplicatedRefusalCode {
	switch {
	case errors.Is(err, raftservice.ErrServingFence):
		return ReplicatedRefusalStaleFence
	case errors.Is(err, raftservice.ErrServingAuthorization):
		return ReplicatedRefusalUnavailable
	case errors.Is(err, replicatedstate.ErrReadBehind):
		return ReplicatedRefusalReadBehind
	case (op == ReplicatedTransactionRead || op == ReplicatedRequestLedgerRead) && errors.Is(err, replicatedstate.ErrReadBufferBound):
		return ReplicatedRefusalReadBufferBound
	}
	var unauthorized error = raftservice.ErrTransactionRecoveryUnauthorized
	switch op {
	case ReplicatedTransactionRead:
		if errors.Is(err, replicatedstate.ErrTransactionRecoveryRead) {
			return ReplicatedRefusalTransactionReadMalformed
		}
	case ReplicatedRequestLedgerRead, ReplicatedOpenRequestScan:
		if errors.Is(err, replicatedstate.ErrRequestLedgerRead) {
			return ReplicatedRefusalRequestLedgerReadMalformed
		}
		if op == ReplicatedRequestLedgerRead {
			unauthorized = raftservice.ErrRequestLedgerUnauthorized
		}
	case ReplicatedExecutionPinRead, ReplicatedExecutionPinScan:
		if errors.Is(err, replicatedstate.ErrExecutionPinStateCorrupt) {
			return ReplicatedRefusalExecutionPinReadMalformed
		}
		if op == ReplicatedExecutionPinRead {
			unauthorized = raftservice.ErrExecutionPinUnauthorized
		}
	default:
		return ReplicatedRefusalUnavailable
	}
	switch {
	case errors.Is(err, unauthorized):
		return ReplicatedRefusalUnauthorized
	case errors.Is(err, raftservice.ErrIngressFull), errors.Is(err, raftservice.ErrPendingReadsFull):
		return ReplicatedRefusalAdmissionBound
	default:
		return ReplicatedRefusalUnavailable
	}
}

// A valid reply transfers the lease to the sender. A rejected reply
// must leave no borrowed bytes or released lease in caller storage.
func finishRecoveryRead(response *ReplicatedResponse, withinBounds bool) *ReplicatedResponse {
	if withinBounds && validReplicatedResponse(response) {
		return response
	}
	if response.readLease != nil {
		response.readLease.Release()
	}
	*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable, HasState: true, State: response.State}
	return response
}
