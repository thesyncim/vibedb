package gateway

import (
	"context"
	"errors"
	"math/bits"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/memlife"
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

type discoveryObservation struct {
	index    int
	endpoint ReplicatedEndpoint
	response *shardservice.ReplicatedResponse
	err      error
}

// One slot per possible in-flight member lets all workers finish after
// cancellation, even when the caller has already selected a winner.
type discoveryScratch struct {
	workers sync.WaitGroup
	results chan discoveryObservation
	hedge   *time.Timer
}

var discoveryScratchPool = memlife.NewPool(func() *discoveryScratch {
	return &discoveryScratch{results: make(chan discoveryObservation, ServingReplicaCount+1)}
}, nil)

func (s *discoveryScratch) release(cancel context.CancelFunc) {
	cancel()
	s.hedge.Stop()
	s.workers.Wait()
	// Once joined, there are no senders. Drop every response and error
	// reference before making this scratch available to another sweep.
	for len(s.results) > 0 {
		<-s.results
	}
	discoveryScratchPool.Put(s)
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
	// One cancellation tree and one deadline cover the entire sweep,
	// including refreshes. Wait for worker results on attempt timeout so
	// the caller retains transport errors and missed-voter observations.
	attempt, cancel := tightenTimeoutSignal(ctx, executor.attemptTimeout)
	scratch := discoveryScratchPool.Get()
	results := scratch.results
	defer scratch.release(cancel)
	var visited uint8
	pending := 0
	start := func(index int) {
		visited |= 1 << index
		pending++
		scratch.workers.Add(1)
		go func() {
			defer scratch.workers.Done()
			endpoint := candidates[index]
			started := time.Now()
			var response *shardservice.ReplicatedResponse
			var err error
			if catalog {
				if client, ok := executor.client.(interface {
					probeCatalog(context.Context, ReplicatedRoute, ReplicatedEndpoint) (*shardservice.ReplicatedResponse, error)
				}); ok {
					response, err = client.probeCatalog(attempt, route, endpoint)
				} else {
					response, err = executor.doDiscoveryProbe(attempt, route, endpoint, capability)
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
			} else if ctx.Err() == nil && attempt.Err() != context.Canceled {
				executor.replicaHealth.missed(key)
			}
			results <- discoveryObservation{index, endpoint, response, err}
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
	delay := min(25*time.Millisecond, executor.attemptTimeout)
	if scratch.hedge == nil {
		scratch.hedge = time.NewTimer(delay)
	} else {
		scratch.hedge.Reset(delay)
	}
	hedge := scratch.hedge
	var joined error
	// Followers often reply before the winner. Keep only the last
	// observation per member and format diagnostics only on failure.
	var follow [ServingReplicaCount + 1]discoveryObservation
	failure := func(cause error) error {
		for i := range follow {
			f := &follow[i]
			if f.response == nil {
				continue
			}
			if !catalog {
				joined = errors.Join(joined, errReplicatedLeaderUnobserved)
				break
			}
			joined = errors.Join(joined, catalogProbeResultError(f.endpoint, f.response, errReplicatedLeaderUnobserved))
		}
		if joined == nil && cause == nil {
			cause = errReplicatedLeaderUnobserved
		}
		return errors.Join(ErrReplicatedLeader, joined, cause)
	}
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
	refreshLimit, _ := attempt.Deadline()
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
			return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, failure(context.Cause(ctx))
		case <-hedge.C:
			if armed {
				armed = false
				rounds++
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
				return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, failure(errReplicatedLeaderUnobserved)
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
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, failure(errReplicatedLeaderUnobserved)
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
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, failure(errReplicatedLeaderUnobserved)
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
					return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, failure(errReplicatedLeaderUnobserved)
				}
				continue
			}
			if result.response.State.LeaderID == endpoint.Member {
				return endpoint, result.response.State, nil
			}
			// An authenticated follower without an observed leader is a
			// retryable election cut even when another candidate is offline
			// (including a not-yet-serving enrolled catalog target).
			follow[result.index] = result
			followers |= 1 << result.index
			if result.response.State.LeaderID == 0 {
				leaderless |= 1 << result.index
			} else {
				namedLeader = true
			}
			startNext(result.response.State.LeaderID)
			if pending > 0 && armSettle() {
				return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, failure(errReplicatedLeaderUnobserved)
			}
		}
	}
	return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, failure(nil)
}
