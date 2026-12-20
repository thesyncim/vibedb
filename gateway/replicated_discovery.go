package gateway

import (
	"context"
	"errors"
	"math/bits"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// Only round trippers explicitly supporting concurrent, cancelable probes
// opt in. The authenticated pool bounds connections, handshakes and waiters.
func (*AuthenticatedReplicatedClient) parallelReplicatedDiscovery() {}

func (executor *ReplicatedExecutor) parallelDiscovery() bool {
	if client, ok := executor.client.(interface{ parallelReplicatedDiscoveryEnabled() bool }); ok {
		return client.parallelReplicatedDiscoveryEnabled()
	}
	_, ok := executor.client.(interface{ parallelReplicatedDiscovery() })
	return ok
}

// discoverResponsiveLeader hedges read-only discovery after a short head start
// for the last observed leader. It never submits concurrent proposals. At most
// one probe per certified voter or enrolled catalog target is active at
// once. Every losing probe is canceled and joined before returning.
func (executor *ReplicatedExecutor) discoverResponsiveLeader(
	ctx context.Context, route ReplicatedRoute, candidates []ReplicatedEndpoint,
	preferred uint64, capability serviceauthz.Capability, catalog bool,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, error) {
	if len(candidates) == 0 || len(candidates) > ServingReplicaCount+1 {
		return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, ErrReplicatedRoute
	}
	type observation struct {
		index    int
		endpoint ReplicatedEndpoint
		response *shardservice.ReplicatedResponse
		err      error
	}
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	results := make(chan observation, len(candidates))
	var visited uint8
	var refreshDeadline time.Time
	pending := 0
	start := func(index int) {
		visited |= 1 << index
		pending++
		endpoint := candidates[index]
		timeout := executor.attemptTimeout
		if !refreshDeadline.IsZero() {
			timeout = min(timeout, time.Until(refreshDeadline))
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			attempt, stop := context.WithTimeout(ctx, timeout)
			defer stop()
			started := time.Now()
			var response *shardservice.ReplicatedResponse
			var err error
			if catalog {
				if client, ok := executor.client.(interface {
					probeCatalog(context.Context, ReplicatedRoute, ReplicatedEndpoint) (*shardservice.ReplicatedResponse, error)
				}); ok {
					response, err = client.probeCatalog(attempt, route, endpoint)
				} else {
					response, err = executor.doReplicated(attempt, endpoint, &shardservice.ReplicatedRequest{
						Operation: shardservice.ReplicatedProbe, Capability: capability,
						Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration,
							Command: route.Command},
					})
				}
			} else {
				response, endpoint, err = executor.probeReplicated(attempt, route, endpoint, capability)
			}
			// Discovery feeds the same per-member health as replica
			// selection: a member that stops answering is known as such to
			// the next sweep.
			key := replicaHealthKey(route.Group, candidates[index].Member)
			if err == nil {
				executor.replicaHealth.answered(key, time.Since(started))
			} else if ctx.Err() == nil {
				executor.replicaHealth.missed(key)
			}
			results <- observation{index, endpoint, response, err}
		}()
	}
	startNext := func(member uint64) {
		index := -1
		for candidate := range candidates {
			if visited&(1<<candidate) == 0 && (index == -1 || candidates[candidate].Member == member) {
				index = candidate
				if candidates[candidate].Member == member {
					break
				}
			}
		}
		if index != -1 {
			start(index)
		}
	}
	startNext(preferred)
	hedge := time.NewTimer(min(25*time.Millisecond, executor.attemptTimeout))
	defer hedge.Stop()
	var joined error
	// Once every candidate has been probed, a majority of the candidates
	// answered that they follow no leader, and no answer named one, no leader
	// can be serving: a sweep then does not wait out the attempt timeout of a
	// member that has already missed (a probe it did not answer, or a newer
	// leader seen in its place). It reports the retryable
	// errReplicatedLeaderUnobserved and the caller sweeps again. Probe errors
	// are not evidence, and a member never seen to miss is still waited for,
	// so a slow but live leader is not cut off.
	var answered uint8
	var followers, leaderless uint8
	namedLeader := false
	armSettle := func() bool {
		if visited != uint8(1<<len(candidates))-1 || namedLeader || 2*bits.OnesCount8(leaderless) <= len(candidates) {
			return false
		}
		for index := range candidates {
			if answered&(1<<index) != 0 {
				continue
			}
			member := candidates[index].Member
			_, probeMisses := executor.replicaHealth.health(replicaHealthKey(route.Group, member))
			if probeMisses == 0 && !executor.leaderHintMissed(route, member) {
				return false
			}
		}
		return true
	}
	// A majority may answer just before electing a replacement. Keep
	// waiting for the slow voter, but refresh authenticated followers during
	// that wait. Never retry a refusal or a failed transport here. Bound
	// traffic and do not give refreshed probes another full attempt budget.
	refreshLimit := time.Now().Add(executor.attemptTimeout)
	rounds := 0
	armed := false
	for pending > 0 {
		if !armed && rounds < 5 && visited == uint8(1<<len(candidates))-1 && 2*bits.OnesCount8(followers) > len(candidates) {
			delay := 100 * time.Millisecond << rounds
			if time.Until(refreshLimit) > delay {
				hedge.Reset(delay)
				armed = true
			}
		}
		select {
		case <-ctx.Done():
			return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined, context.Cause(ctx))
		case <-hedge.C:
			if armed {
				armed = false
				rounds++
				refreshDeadline = refreshLimit
				for index := range candidates {
					if followers&(1<<index) != 0 {
						answered &^= 1 << index
						start(index)
					}
				}
				followers, leaderless = 0, 0
				continue
			}
			for index := range candidates {
				if visited&(1<<index) == 0 {
					start(index)
				}
			}
			if pending > 0 && answered != 0 && armSettle() {
				return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined, errReplicatedLeaderUnobserved)
			}
		case result := <-results:
			pending--
			answered |= 1 << result.index
			if result.err != nil {
				if !catalog && provesCatalogBehind(result.err) {
					// The replica applied a newer committed route than this
					// catalog names; no member can serve the old one.
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, result.err
				}
				if catalog {
					joined = errors.Join(joined, catalogProbeResultError(result.endpoint, result.response, result.err))
				} else {
					joined = errors.Join(joined, result.err)
				}
				startNext(0)
				if pending > 0 && armSettle() {
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined, errReplicatedLeaderUnobserved)
				}
				continue
			}
			if validReplicatedUnavailableWithoutState(result.response) {
				if catalog {
					joined = errors.Join(joined, catalogProbeResultError(result.endpoint, result.response,
						&ReplicatedRefusalError{Code: result.response.Refusal}))
				} else {
					joined = errors.Join(joined, &ReplicatedRefusalError{Code: result.response.Refusal})
				}
				startNext(0)
				if pending > 0 && armSettle() {
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined, errReplicatedLeaderUnobserved)
				}
				continue
			}
			if validReplicatedTerminalWithoutState(result.response) {
				if catalog {
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, catalogProbeResultError(result.endpoint, result.response, &ReplicatedRefusalError{Code: result.response.Refusal})
				}
				return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, &ReplicatedRefusalError{Code: result.response.Refusal}
			}
			observedRoute := route
			if catalog && result.response != nil && catalogCommandProgression(route.Command, result.response.State.Fence.Command) {
				observedRoute.Command = result.response.State.Fence.Command
			}
			endpoint, err := bindReplicatedObservation(observedRoute, result.endpoint, result.response)
			if err != nil {
				if !catalog && provesCatalogBehind(err) {
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, err
				}
				if catalog {
					joined = errors.Join(joined, catalogProbeResultError(result.endpoint, result.response, err))
				} else {
					joined = errors.Join(joined, err)
				}
				startNext(0)
				if pending > 0 && armSettle() {
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined, errReplicatedLeaderUnobserved)
				}
				continue
			}
			if result.response.State.LeaderID == endpoint.Member {
				return endpoint, result.response.State, nil
			}
			// An authenticated follower without an observed leader is a
			// retryable election cut even when another candidate is offline
			// (including a not-yet-serving enrolled catalog target).
			if catalog {
				joined = errors.Join(joined, catalogProbeResultError(result.endpoint, result.response, errReplicatedLeaderUnobserved))
			} else {
				joined = errors.Join(joined, errReplicatedLeaderUnobserved)
			}
			followers |= 1 << result.index
			if result.response.State.LeaderID == 0 {
				leaderless |= 1 << result.index
			} else {
				namedLeader = true
			}
			startNext(result.response.State.LeaderID)
			if pending > 0 && armSettle() {
				return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined, errReplicatedLeaderUnobserved)
			}
		}
	}
	if joined == nil {
		joined = errReplicatedLeaderUnobserved
	}
	return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, errors.Join(ErrReplicatedLeader, joined)
}
