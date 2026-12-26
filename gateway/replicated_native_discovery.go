package gateway

import (
	"context"
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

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
	recoveryCtx, cancel := executor.failoverContext(ctx)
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
