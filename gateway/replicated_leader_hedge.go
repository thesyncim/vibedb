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

// A leader request goes to the leader named by the cached hint. If the hinted
// leader is frozen or cut off, a request used to wait out the whole attempt
// timeout before the hint was dropped, even when the other members had
// already elected a new leader.
//
// watchLeaderCall watches every leader request. It keeps an EWMA of the
// request class's own round trips to each member (barrier, leader read and
// proposal are separate distributions) and, if a request has not answered
// within its class's hedge delay for that member, probes the route's other
// members, and again with backoff while the request keeps waiting. A probe
// counts only when a member claims leadership itself in a term above the
// hinted leader's: that leader replaces the hint (the cache never moves to a
// lower term) and the hinted member is recorded as missed, so later requests
// start from the new leader or from fresh discovery. A higher term alone, or a
// member naming some other leader, changes nothing.
//
// What happens to the request in flight depends on its class:
//   - An idempotent read (barrier, leader read) is aborted and retried
//     through its caller's ordinary failure path, now against the new leader.
//   - A proposal is never aborted. Evidence from other members is not proof
//     that it cannot commit (a planned leadership transfer completes while the
//     old leader's proposal is still in flight), and aborting would turn a
//     write that may succeed into an unknown outcome. The proposal ends as it
//     would without the watch: answered, refused with NotLeader by the hinted
//     member, a transport failure, or the attempt timeout. Only the next
//     request benefits from the prepared hint.
//
// The attempt timeout stays the outer bound, and while no leader exists
// requests wait for the election exactly as before.

type leaderCallClass uint8

const (
	leaderCallBarrier leaderCallClass = iota
	leaderCallRead
	leaderCallProposal
	leaderCallClassCount
)

func (class leaderCallClass) String() string {
	switch class {
	case leaderCallBarrier:
		return "barrier"
	case leaderCallRead:
		return "read"
	case leaderCallProposal:
		return "proposal"
	default:
		return "invalid"
	}
}

func (class leaderCallClass) abortable() bool { return class != leaderCallProposal }

const (
	// leaderHedgeFloor bounds a warm hedge delay from below.
	leaderHedgeFloor = 50 * time.Millisecond
	// leaderHedgeCold is the hedge delay before a member has answered any
	// request of the class, so no class borrows another's distribution.
	leaderHedgeCold = 250 * time.Millisecond
	// leaderHedgeMultiple scales the class EWMA: leader requests include a
	// quorum round (and a proposal an fsync), so their tail is wider than a
	// probe's.
	leaderHedgeMultiple = 4
)

var leaderClassSalt = [leaderCallClassCount]uint64{
	0x6a09e667f3bcc908, 0xbb67ae8584caa73b, 0x3c6ef372fe94f82b,
}

// leaderHealthKey separates each class's leader-request health from the
// member's probe health in the same table.
func leaderHealthKey(group raftmember.GroupKey, member uint64, class leaderCallClass) uint64 {
	return replicaHealthKey(group, member) ^ leaderClassSalt[class] | 1
}

// leaderMissKey records that a member lost its term to a new leader; it is
// shared by every class.
func leaderMissKey(group raftmember.GroupKey, member uint64) uint64 {
	return replicaHealthKey(group, member) ^ 0x510e527fade682d1 | 1
}

func leaderHedgeDelay(ewma time.Duration) time.Duration {
	if ewma == 0 {
		return leaderHedgeCold
	}
	return max(ewma*leaderHedgeMultiple, leaderHedgeFloor)
}

// leaderHintMissed reports that another member was seen leading a newer term
// than the member's and the member has not answered as leader since.
func (executor *ReplicatedExecutor) leaderHintMissed(route ReplicatedRoute, member uint64) bool {
	_, misses := executor.replicaHealth.health(leaderMissKey(route.Group, member))
	return misses != 0
}

// leaderAnswered records one answered leader request of class and clears
// the member's leader miss.
func (executor *ReplicatedExecutor) leaderAnswered(route ReplicatedRoute, member uint64, class leaderCallClass, rtt time.Duration) {
	executor.replicaHealth.answered(leaderHealthKey(route.Group, member, class), rtt)
	executor.replicaHealth.clearMiss(leaderMissKey(route.Group, member))
}

// leaderObserved clears a member's leader miss once a probe or a fresh
// discovery found it leading.
func (executor *ReplicatedExecutor) leaderObserved(route ReplicatedRoute, member uint64) {
	executor.replicaHealth.clearMiss(leaderMissKey(route.Group, member))
}

const (
	leaderWatchIdle int32 = iota
	leaderWatchArmed
	leaderWatchFired
)

// leaderWatch is one leader request's pending hedge, pooled with its timer so
// a request that answers within its hedge delay allocates nothing for it.
type leaderWatch struct {
	barrier *shardservice.ReplicatedCall
	timer   *time.Timer
	state   atomic.Int32
	// superseded is set, before an abortable request is aborted, when a
	// member claimed leadership in a newer term.
	superseded atomic.Bool
	// newerLeader is set, for every class, when a member claimed leadership
	// in a newer term; the hinted member's answer then is not recorded as a
	// leader answer, so its miss stands.
	newerLeader atomic.Bool

	executor   *ReplicatedExecutor
	parent     context.Context
	route      ReplicatedRoute
	hinted     shardservice.ReplicatedMemberState
	capability serviceauthz.Capability
	class      leaderCallClass
	started    time.Time
	// release ends the request's attempt context. An abortable request is
	// aborted through attempt (a pooled statement attempt) or, for other
	// contexts, through release itself. The caller stays live for retry.
	release   context.CancelFunc
	attempt   *statementAttemptContext
	abortable bool

	// delay is the request's hedge delay; later sweeps back off from it.
	delay   time.Duration
	rearmed atomic.Bool
	sweeps  uint
	// liveness marks a request whose attempt outlives the attempt timeout
	// because the shard bounds it by a carried deadline (a SQL read under
	// statement_timeout, or none). Its sweeps also probe the hinted leader,
	// and leaderMisses counts consecutive sweeps it failed to answer; at
	// leaderLivenessMisses the request is aborted and retried, so a stalled
	// or partitioned leader cannot hold it forever. Only fire touches
	// leaderMisses, and fire runs one sweep at a time.
	liveness     bool
	leaderMisses int

	mu             sync.Mutex
	finished       bool
	stopSweep      context.CancelFunc
	sweepsInFlight sync.WaitGroup
}

func (executor *ReplicatedExecutor) getLeaderWatch() *leaderWatch {
	for i := range executor.spareWatches {
		spare := &executor.spareWatches[i]
		if spare.Load() != nil {
			if w := spare.Swap(nil); w != nil {
				return w
			}
		}
	}
	if watch, ok := executor.leaderWatches.Get().(*leaderWatch); ok {
		return watch
	}
	watch := &leaderWatch{}
	watch.timer = time.AfterFunc(time.Hour, watch.fire)
	watch.timer.Stop()
	return watch
}

// watchLeaderCall watches one leader request of class to the member observed
// as state. The returned context carries the attempt timeout and must be the
// request's context; finish must be called once the request returns.
func (executor *ReplicatedExecutor) watchLeaderCall(
	ctx context.Context, route ReplicatedRoute, state shardservice.ReplicatedMemberState,
	capability serviceauthz.Capability, class leaderCallClass,
) (context.Context, *leaderWatch) {
	return executor.watchLeaderCallFor(ctx, route, state, capability, class, executor.attemptTimeout)
}

// watchLeaderCallFor is watchLeaderCall with the request's own attempt
// bound, for a request whose execution the shard bounds by a deadline it
// carries (sqlAttemptTimeout).
func (executor *ReplicatedExecutor) watchLeaderCallFor(
	ctx context.Context, route ReplicatedRoute, state shardservice.ReplicatedMemberState,
	capability serviceauthz.Capability, class leaderCallClass, timeout time.Duration,
) (context.Context, *leaderWatch) {
	callCtx, release := attemptTimeoutContext(ctx, timeout, class.abortable())
	liveness := timeout > executor.attemptTimeout
	ewma, _ := executor.replicaHealth.health(leaderHealthKey(route.Group, state.Fence.MemberID, class))
	watch := executor.getLeaderWatch()
	watch.executor, watch.parent, watch.route, watch.hinted = executor, ctx, route, state
	watch.capability, watch.class, watch.started, watch.release = capability, class, time.Now(), release
	if class.abortable() && callCtx != ctx {
		watch.attempt, _ = callCtx.(*statementAttemptContext)
		watch.abortable = true
	}
	watch.liveness = liveness
	watch.delay = leaderHedgeDelay(ewma)
	watch.state.Store(leaderWatchArmed)
	watch.timer.Reset(watch.delay)
	return callCtx, watch
}

// finish ends the watch. answered is true when the request returned a
// response from the watched member. It reports whether the request was
// aborted because a member claimed leadership in a newer term; the caller
// then retries through its ordinary failure path. A proposal is never
// aborted.
func (watch *leaderWatch) finish(answered bool) (superseded bool) {
	executor, route, member, class := watch.executor, watch.route, watch.hinted.Fence.MemberID, watch.class
	elapsed := time.Since(watch.started)
	release := watch.release
	if watch.state.CompareAndSwap(leaderWatchArmed, leaderWatchIdle) {
		if answered {
			executor.leaderAnswered(route, member, class, elapsed)
		}
		release()
		if watch.timer.Stop() {
			*watch = leaderWatch{timer: watch.timer, barrier: watch.barrier}
			for i := range executor.spareWatches {
				spare := &executor.spareWatches[i]
				if spare.Load() == nil && spare.CompareAndSwap(nil, watch) {
					return false
				}
			}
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
	stop := watch.stopSweep
	watch.mu.Unlock()
	// The route may borrow the statement's endpoint array. Cancel and
	// join every probe before the caller can recycle that storage.
	if stop != nil {
		stop()
	}
	watch.sweepsInFlight.Wait()
	superseded = watch.superseded.Load()
	if answered && !watch.newerLeader.Load() {
		executor.leaderAnswered(route, member, class, elapsed)
	}
	release()
	return superseded
}

// abort cancels an abortable request once. It reports whether it did.
func (watch *leaderWatch) abort() bool {
	watch.mu.Lock()
	defer watch.mu.Unlock()
	if watch.finished || !watch.abortable {
		return false
	}
	if watch.attempt != nil {
		watch.attempt.abort(errLeaderSuperseded)
	} else {
		watch.release()
	}
	return true
}

func (watch *leaderWatch) fire() {
	first := watch.state.CompareAndSwap(leaderWatchArmed, leaderWatchFired)
	if !first && !watch.rearmed.CompareAndSwap(true, false) {
		return
	}
	watch.mu.Lock()
	if watch.finished {
		watch.mu.Unlock()
		return
	}
	executor, route, hinted := watch.executor, watch.route, watch.hinted
	ctx, stop := context.WithTimeout(watch.parent, executor.attemptTimeout)
	watch.stopSweep = stop
	watch.sweepsInFlight.Add(1)
	watch.mu.Unlock()
	defer watch.sweepsInFlight.Done()
	defer stop()
	if first {
		executor.readServing.leaderHedges[watch.class].Add(1)
	}
	var scratch [ServingReplicaCount + 1]ReplicatedEndpoint
	candidates := routeDiscoveryCandidates(route, scratch[:0])
	type answer struct {
		result replicaProbeResult
		hinted bool
	}
	answers := make(chan answer, len(candidates))
	pending := 0
	probedHinted := false
	for _, candidate := range candidates {
		hintedMember := candidate.Member == hinted.Fence.MemberID
		if hintedMember && (!watch.liveness || probedHinted) {
			continue
		}
		probedHinted = probedHinted || hintedMember
		pending++
		go func(endpoint ReplicatedEndpoint, hintedMember bool) {
			answers <- answer{result: executor.probeReplicatedBounded(ctx, route, endpoint, watch.capability), hinted: hintedMember}
		}(candidate, hintedMember)
	}
	newLeader, hintedAlive := false, false
	for pending > 0 {
		got := <-answers
		pending--
		response := got.result.response
		if got.hinted {
			hintedAlive = got.result.err == nil && validReplicatedResponseState(response)
			continue
		}
		if got.result.err != nil || !validReplicatedResponseState(response) ||
			response.State.Fence.Group != route.Group ||
			response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
			!replicatedObservedCommandMatches(route, response.State.Fence.Command) ||
			response.State.Fence.Term <= hinted.Fence.Term ||
			response.State.LeaderID != response.State.Fence.MemberID {
			continue
		}
		// A member leads a newer term: prepare the next request.
		executor.leaderHints.publish(route, got.result.observed, response.State)
		executor.leaderObserved(route, response.State.Fence.MemberID)
		executor.replicaHealth.missed(leaderMissKey(route.Group, hinted.Fence.MemberID))
		executor.readServing.leaderHedgeWins[watch.class].Add(1)
		watch.newerLeader.Store(true)
		newLeader = true
		break
	}
	// Remaining probes end with ctx; their answers are dropped.
	stop()
	for ; pending > 0; pending-- {
		<-answers
	}
	if newLeader {
		if watch.class.abortable() {
			watch.superseded.Store(true)
			if watch.abort() {
				executor.readServing.leaderAborts[watch.class].Add(1)
			}
		}
		return
	}
	if probedHinted {
		if hintedAlive {
			watch.leaderMisses = 0
		} else if watch.leaderMisses++; watch.leaderMisses >= leaderLivenessMisses && watch.class.abortable() {
			// The leader stopped answering while it holds the request:
			// abort it, and the caller retries through discovery.
			if watch.abort() {
				executor.readServing.leaderAborts[watch.class].Add(1)
			}
			return
		}
	}
	// No member leads a newer term yet: an election may be under way. Sweep
	// again while the request is still waiting, backing off from the hedge
	// delay, so a new leader is found soon after it exists.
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

// leaderLivenessMisses is how many consecutive sweeps a long request's
// leader may fail to answer a bounded probe before the request is aborted.
// Two tolerate one lost probe; a request still making progress on a live
// leader is never cut.
const leaderLivenessMisses = 2

// errLeaderSuperseded aborts an idempotent leader request after another
// member claimed leadership in a newer term.
var errLeaderSuperseded = errors.New("gateway: hinted leader's term superseded")
