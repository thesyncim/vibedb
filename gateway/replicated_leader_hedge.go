package gateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// A leader request (read barrier, leader SQL read, proposal) goes to the
// leader named by the cached hint. If the hinted leader is frozen or cut off,
// that request used to wait out the whole attempt timeout before the hint was
// dropped, even when the other members had already elected a new leader.
//
// watchLeaderCall applies the replica-selection mechanism to that request: it
// keeps an EWMA of each member's leader round trips in the executor's health
// table and, if the request has not answered within the member's hedge delay,
// probes the route's other members concurrently, and again with backoff while
// the request keeps waiting. A member reporting a term above the hinted
// leader's is taken as evidence that the hinted leader lost its term (with
// PreVote, a majority judged it gone): the request is aborted and retried
// through the caller's ordinary failure path, which is safe whether or not the
// evidence holds (a proposal takes the unknown-outcome retry that resubmits
// the retained command); the hinted member is recorded as missed so later
// requests start from fresh discovery until it answers as leader; and a member
// that claims leadership in the higher term replaces the hint. A probe never
// lowers the hint: the cache keeps the higher term. Probes that only repeat
// the hinted term leave the request running. The attempt timeout stays the
// outer bound, and while no leader exists requests wait for the election
// exactly as before.

// leaderHedgeFloor bounds the hedge delay of a leader request from below:
// proposals and barriers include a quorum round, so the floor is above the
// replica-probe floor.
const leaderHedgeFloor = 20 * time.Millisecond

// leaderHealthKey separates a member's leader-request health from its probe
// health in the same table.
func leaderHealthKey(group raftmember.GroupKey, member uint64) uint64 {
	return replicaHealthKey(group, member) ^ 0x6a09e667f3bcc908 | 1
}

func leaderHedgeDelay(ewma time.Duration) time.Duration {
	return max(ewma*replicaHedgeMultiple, leaderHedgeFloor)
}

// leaderHintMissed reports that the member's last leader request was
// superseded by a higher term and it has not answered one since.
func (executor *ReplicatedExecutor) leaderHintMissed(route ReplicatedRoute, member uint64) bool {
	_, misses := executor.replicaHealth.health(leaderHealthKey(route.Group, member))
	return misses != 0
}

// leaderAnswered clears a member's leader miss once it has answered as leader.
func (executor *ReplicatedExecutor) leaderAnswered(route ReplicatedRoute, member uint64, rtt time.Duration) {
	executor.replicaHealth.answered(leaderHealthKey(route.Group, member), rtt)
}

// leaderObserved clears a member's leader miss once a fresh discovery found
// it leading.
func (executor *ReplicatedExecutor) leaderObserved(route ReplicatedRoute, member uint64) {
	executor.replicaHealth.clearMiss(leaderHealthKey(route.Group, member))
}

const (
	leaderWatchIdle int32 = iota
	leaderWatchArmed
	leaderWatchFired
)

// leaderWatch is one leader request's pending hedge, pooled with its timer so
// a request that answers within its hedge delay allocates nothing for it.
type leaderWatch struct {
	timer *time.Timer
	state atomic.Int32
	// superseded is set, before the request is aborted, when a probe saw a
	// term above the hinted one.
	superseded atomic.Bool

	executor   *ReplicatedExecutor
	parent     context.Context
	route      ReplicatedRoute
	hinted     shardservice.ReplicatedMemberState
	capability serviceauthz.Capability
	started    time.Time
	// release ends the request's attempt context. The request is abortable
	// through attempt (a pooled statement attempt) or, for other contexts,
	// through release itself; neither when the caller's own deadline is
	// tighter than the attempt timeout and bounds the request already.
	release   context.CancelFunc
	attempt   *statementAttemptContext
	abortable bool

	// delay is the request's hedge delay; later sweeps back off from it.
	delay   time.Duration
	rearmed atomic.Bool
	sweeps  uint

	mu       sync.Mutex
	finished bool
}

func (executor *ReplicatedExecutor) getLeaderWatch() *leaderWatch {
	if watch, ok := executor.leaderWatches.Get().(*leaderWatch); ok {
		return watch
	}
	watch := &leaderWatch{}
	watch.timer = time.AfterFunc(time.Hour, watch.fire)
	watch.timer.Stop()
	return watch
}

// watchLeaderCall bounds one leader request to the member observed as state.
// The returned context carries the attempt timeout and must be the request's
// context; finish must be called once the request returns.
func (executor *ReplicatedExecutor) watchLeaderCall(
	ctx context.Context, route ReplicatedRoute, state shardservice.ReplicatedMemberState,
	capability serviceauthz.Capability,
) (context.Context, *leaderWatch) {
	callCtx, release := tightenTimeout(ctx, executor.attemptTimeout)
	ewma, _ := executor.replicaHealth.health(leaderHealthKey(route.Group, state.Fence.MemberID))
	watch := executor.getLeaderWatch()
	watch.executor, watch.parent, watch.route, watch.hinted = executor, ctx, route, state
	watch.capability, watch.started, watch.release = capability, time.Now(), release
	if callCtx != ctx {
		watch.attempt, _ = callCtx.(*statementAttemptContext)
		watch.abortable = true
	}
	watch.delay = leaderHedgeDelay(ewma)
	watch.state.Store(leaderWatchArmed)
	watch.timer.Reset(watch.delay)
	return callCtx, watch
}

// finish ends the watch. answered is true when the request returned a
// response from the watched member. It reports whether another member proved
// the watched term over; the request's error is then that abort and the
// caller retries through its ordinary failure path.
func (watch *leaderWatch) finish(answered bool) (superseded bool) {
	executor, route, member := watch.executor, watch.route, watch.hinted.Fence.MemberID
	elapsed := time.Since(watch.started)
	release := watch.release
	if watch.state.CompareAndSwap(leaderWatchArmed, leaderWatchIdle) {
		if answered {
			executor.leaderAnswered(route, member, elapsed)
		}
		release()
		if watch.timer.Stop() {
			*watch = leaderWatch{timer: watch.timer}
			executor.leaderWatches.Put(watch)
		}
		return false
	}
	// The hedge fired; this watch is never reused. No abort may reach the
	// attempt once it is released for reuse.
	watch.mu.Lock()
	watch.finished = true
	watch.timer.Stop()
	watch.rearmed.Store(false)
	watch.mu.Unlock()
	superseded = watch.superseded.Load()
	if answered && !superseded {
		executor.leaderAnswered(route, member, elapsed)
	}
	release()
	return superseded
}

func (watch *leaderWatch) abort() {
	watch.mu.Lock()
	defer watch.mu.Unlock()
	if watch.finished || !watch.abortable {
		return
	}
	if watch.attempt != nil {
		watch.attempt.abort(errLeaderSuperseded)
		return
	}
	watch.release()
}

func (watch *leaderWatch) fire() {
	first := watch.state.CompareAndSwap(leaderWatchArmed, leaderWatchFired)
	if !first && !watch.rearmed.CompareAndSwap(true, false) {
		return
	}
	executor, route, hinted := watch.executor, watch.route, watch.hinted
	if first {
		executor.readServing.probeHedges[replicaLeaderCall].Add(1)
	}
	var scratch [ServingReplicaCount + 1]ReplicatedEndpoint
	candidates := routeDiscoveryCandidates(route, scratch[:0])
	type answer struct {
		result replicaProbeResult
		rtt    time.Duration
	}
	ctx, stop := context.WithTimeout(watch.parent, executor.attemptTimeout)
	defer stop()
	answers := make(chan answer, len(candidates))
	pending := 0
	for _, candidate := range candidates {
		if candidate.Member == hinted.Fence.MemberID {
			continue
		}
		pending++
		go func(endpoint ReplicatedEndpoint) {
			started := time.Now()
			result := executor.probeReplicatedBounded(ctx, route, endpoint, watch.capability)
			answers <- answer{result: result, rtt: time.Since(started)}
		}(candidate)
	}
	for pending > 0 {
		got := <-answers
		pending--
		response := got.result.response
		if got.result.err != nil || !validReplicatedResponseState(response) ||
			response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			!replicatedObservedCommandMatches(route, response.State.Fence.Command) ||
			response.State.Fence.Term <= hinted.Fence.Term {
			continue
		}
		// A higher term is evidence the watched leader lost its term;
		// aborting is retry-safe either way.
		executor.replicaHealth.missed(leaderHealthKey(route.Group, hinted.Fence.MemberID))
		if response.State.LeaderID == response.State.Fence.MemberID {
			executor.leaderHints.publish(route, got.result.observed, response.State)
			executor.leaderAnswered(route, response.State.Fence.MemberID, got.rtt)
		}
		executor.readServing.probeHedgeWins[replicaLeaderCall].Add(1)
		watch.superseded.Store(true)
		watch.abort()
		break
	}
	// Remaining probes end with ctx; their answers are dropped.
	stop()
	for ; pending > 0; pending-- {
		<-answers
	}
	if watch.superseded.Load() {
		return
	}
	// No member has proven a newer term yet: an election may be under way.
	// Sweep again while the request is still waiting, backing off from the
	// hedge delay, so the request moves as soon as a new leader exists
	// instead of waiting out the attempt timeout.
	watch.mu.Lock()
	if !watch.finished {
		watch.sweeps = min(watch.sweeps+1, leaderSweepBackoffSteps)
		watch.rearmed.Store(true)
		watch.timer.Reset(watch.delay << watch.sweeps)
	}
	watch.mu.Unlock()
}

// leaderSweepBackoffSteps caps the re-sweep interval at 16 hedge delays.
const leaderSweepBackoffSteps = 4

// errLeaderSuperseded aborts a leader request after another member proved a
// higher term.
var errLeaderSuperseded = errors.New("gateway: hinted leader's term superseded")
