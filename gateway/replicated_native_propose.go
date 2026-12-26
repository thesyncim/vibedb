package gateway

import (
	"context"
	"errors"
	"runtime/trace"
	"time"

	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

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
	recoveryCtx, cancel := executor.failoverContext(ctx)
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
	req := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
	defer func() {
		*req = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(req)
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
			var refusal replicatedstate.MutationRefusal
			hasRefusal := false
			if len(response.MutationRefusal) != 0 {
				if opened, openErr := replicatedstate.OpenMutationRefusal(response.MutationRefusal); openErr == nil {
					refusal = opened
					hasRefusal = true
				}
			}
			var returnDocs []byte
			if len(response.ReturnDocs) != 0 {
				returnDocs = append([]byte(nil), response.ReturnDocs...)
			}
			return ReplicatedResult{
				Outcome: response.Outcome, Completion: response.Completion,
				Refusal: refusal, HasRefusal: hasRefusal,
				ReturnDocs: returnDocs,
				State:      response.State, Retries: attempt,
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

// A readiness retry shares the executor's total attempt budget. Nested
// retries inherit the earlier deadline, including the caller's own limit.
func (executor *ReplicatedExecutor) failoverContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, time.Duration(executor.maxAttempts)*executor.attemptTimeout)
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
