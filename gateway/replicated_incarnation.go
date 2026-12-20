package gateway

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// ProbeReplicated observes a process restart on the same authenticated node,
// member and store. Catalog authority is not refreshed here: all group,
// allocation and command fences must still match, and incarnation may only
// advance. Subsequent operations use the exact observed incarnation through
// DoReplicated; they cannot use this observation path to bypass a stale fence.
func (client *AuthenticatedReplicatedClient) ProbeReplicated(
	ctx context.Context, route ReplicatedRoute, endpoint ReplicatedEndpoint,
	capability serviceauthz.Capability,
) (*shardservice.ReplicatedResponse, error) {
	return client.probeReplicatedBound(ctx, route, endpoint, capability, false)
}

func (client *AuthenticatedReplicatedClient) probeCatalog(ctx context.Context, route ReplicatedRoute,
	endpoint ReplicatedEndpoint,
) (*shardservice.ReplicatedResponse, error) {
	if !catalogBootstrapRoute(route) {
		return nil, ErrReplicatedRoute
	}
	return client.probeReplicatedBound(ctx, route, endpoint, serviceauthz.CapabilityTopology, true)
}

func (client *AuthenticatedReplicatedClient) probeReplicatedBound(
	ctx context.Context, route ReplicatedRoute, endpoint ReplicatedEndpoint,
	capability serviceauthz.Capability, catalog bool,
) (*shardservice.ReplicatedResponse, error) {
	if ctx == nil {
		return nil, ErrReplicatedUnauthorized
	}
	authority, authorized := serviceauthz.FromContext(ctx)
	if !authorized || !authority.Valid() {
		return nil, ErrReplicatedUnauthorized
	}
	if !validReplicatedRoute(route) || !validAuthenticatedEndpoint(endpoint) {
		return nil, ErrReplicatedRoute
	}
	request := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
	defer func() {
		*request = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(request)
	}()
	*request = shardservice.ReplicatedRequest{
		Operation: shardservice.ReplicatedProbe, Authority: authority, Capability: capability,
		Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			Command: route.Command},
	}
	if err := attachFrontendContinuation(ctx, request); err != nil {
		return nil, err
	}
	control := replicatedCapabilityUsesControlReserve(capability)
	mc, err := client.acquireMuxConn(ctx, endpoint, control)
	if err != nil {
		return nil, err
	}
	response, err := mc.mux.RoundTrip(ctx, request)
	poison := false
	if err == nil && !validReplicatedTerminalWithoutState(response) {
		if catalog && response != nil && catalogCommandProgression(route.Command, response.State.Fence.Command) {
			route.Command = response.State.Fence.Command
		}
		if _, err = bindReplicatedObservation(route, endpoint, response); err != nil {
			poison = true
		}
	}
	client.releaseMuxConn(mc, control, poison)
	if err != nil {
		return nil, err
	}
	return response, nil
}

func bindReplicatedObservation(route ReplicatedRoute, endpoint ReplicatedEndpoint,
	response *shardservice.ReplicatedResponse,
) (ReplicatedEndpoint, error) {
	// A prepared group can be absent briefly while its local owner is being
	// installed. Preserve this authenticated refusal for bounded read retry;
	// an attached observation must still match every ordinary probe fence.
	if response != nil && response.Kind == shardservice.ReplicatedRefusal &&
		response.Refusal == shardservice.ReplicatedRefusalUnavailable &&
		shardservice.ValidateReplicatedResponse(response) == nil {
		if response.HasState {
			observation := *response
			observation.Kind, observation.Refusal = shardservice.ReplicatedHandshake, 0
			if _, err := bindReplicatedObservation(route, endpoint, &observation); err != nil {
				// Preserve both the authenticated refusal and the invalid
				// observation; neither grants serving authority.
				return ReplicatedEndpoint{}, errors.Join(
					&ReplicatedRefusalError{Code: response.Refusal}, err,
				)
			}
		}
		return ReplicatedEndpoint{}, &ReplicatedRefusalError{Code: response.Refusal}
	}
	if response == nil || response.Kind != shardservice.ReplicatedHandshake ||
		!validReplicatedResponseState(response) || !validReplicatedNonterminalResponse(response) {
		return ReplicatedEndpoint{}, ErrReplicatedRoute
	}
	fence := response.State.Fence
	if fence.Group != route.Group || fence.AllocationGeneration != route.AllocationGeneration {
		return ReplicatedEndpoint{}, fmt.Errorf("%w: observed group or allocation differs", ErrReplicatedRoute)
	}
	if fence.MemberID != endpoint.Member || fence.StoreID != endpoint.StoreID ||
		endpoint.NodeIncarnation == 0 || fence.NodeIncarnation < endpoint.NodeIncarnation {
		return ReplicatedEndpoint{}, ErrReplicatedRoute
	}
	if !replicatedObservedCommandMatches(route, fence.Command) {
		// The authenticated physical identity matches, but its serving contract
		// has changed. Reject this route and let the caller refresh the certified
		// catalog; never adopt command authority from a probe response.
		return ReplicatedEndpoint{}, replicatedStaleRoute(route, fence.Command)
	}
	endpoint.NodeIncarnation = fence.NodeIncarnation
	return endpoint, nil
}

func replicatedObservedCommandMatches(route ReplicatedRoute, observed raftservice.CommandFence) bool {
	if route.membershipStable && observed.ReplicaSetVersion >= route.Command.ReplicaSetVersion {
		observed.ReplicaSetVersion = route.Command.ReplicaSetVersion
	}
	return observed == route.Command
}

func (executor *ReplicatedExecutor) probeReplicated(ctx context.Context, route ReplicatedRoute,
	endpoint ReplicatedEndpoint, capability serviceauthz.Capability,
) (*shardservice.ReplicatedResponse, ReplicatedEndpoint, error) {
	observer, ok := executor.client.(interface {
		ProbeReplicated(context.Context, ReplicatedRoute, ReplicatedEndpoint, serviceauthz.Capability) (*shardservice.ReplicatedResponse, error)
	})
	if !ok {
		response, err := executor.doDiscoveryProbe(ctx, route, endpoint, capability)
		return response, endpoint, err
	}
	attempt := ctx
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > executor.attemptTimeout {
		var cancel context.CancelFunc
		attempt, cancel = context.WithTimeout(ctx, executor.attemptTimeout)
		defer cancel()
	}
	response, err := observer.ProbeReplicated(attempt, route, endpoint, capability)
	if err != nil || validReplicatedTerminalWithoutState(response) {
		return response, endpoint, err
	}
	observed, err := bindReplicatedObservation(route, endpoint, response)
	return response, observed, err
}

// Use the same synchronous request ownership as the replicated point path.
// No returned probe state borrows the outbound request.
func (executor *ReplicatedExecutor) doDiscoveryProbe(ctx context.Context, route ReplicatedRoute, endpoint ReplicatedEndpoint, capability serviceauthz.Capability) (*shardservice.ReplicatedResponse, error) {
	req := replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
	*req = shardservice.ReplicatedRequest{
		Operation: shardservice.ReplicatedProbe, Capability: capability,
		Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration, Command: route.Command},
	}
	response, err := executor.doReplicated(ctx, endpoint, req)
	*req = shardservice.ReplicatedRequest{}
	replicatedRequestPool.Put(req)
	return response, err
}
