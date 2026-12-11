package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// Replica selection for ReadStale and ReadFollower reads learns from what it
// observes instead of a fixed per-member timeout. For every (group, member)
// the executor keeps an EWMA of successful probe round trips and a count of
// consecutive probes that did not answer. Candidates are tried in health
// order, and a probe that has not answered within a small multiple of its
// member's EWMA is hedged by one concurrent probe of the next candidate; the
// first answer wins and the loser is cancelled. The attempt timeout is only
// the outer failure bound. A member that did not answer is ordered last until
// it answers again: there is no timer that restores it. None of this affects
// admission: whichever replica is selected still enforces the read's closed
// timestamp or applied floor.

const (
	// replicaHealthSlots bounds the table: 4096 slots of 16 bytes. A slot is
	// claimed by the latest (group, member) hashed to it; an overwritten or
	// never-seen member is simply cold.
	replicaHealthSlots = 4096
	// replicaHedgeFloor is the hedge delay of a cold member and the lower
	// bound for a warm one, so a cold start or a very fast EWMA does not
	// hedge every probe.
	replicaHedgeFloor = 5 * time.Millisecond
	// replicaHedgeMultiple scales a member's EWMA into its hedge delay.
	replicaHedgeMultiple = 3
	// replicaHealthyBandFloor is the minimum EWMA spread within which healthy
	// followers are treated as equivalently fast and balanced round-robin.
	replicaHealthyBandFloor = 2 * time.Millisecond

	replicaHealthMissBits = 16
	replicaHealthMissMask = 1<<replicaHealthMissBits - 1
)

type replicaHealthSlot struct {
	// tag is the claiming key; zero is an empty slot.
	tag atomic.Uint64
	// state packs the EWMA in microseconds (upper 48 bits) and the
	// consecutive-miss count (lower 16 bits, saturating).
	state atomic.Uint64
}

type replicaHealthTable struct {
	slots [replicaHealthSlots]replicaHealthSlot
	rr    atomic.Uint64
}

func replicaHealthKey(group raftmember.GroupKey, member uint64) uint64 {
	key := binary.LittleEndian.Uint64(group.GroupID[:8]) ^
		binary.LittleEndian.Uint64(group.GroupID[8:])*0x9e3779b97f4a7c15 ^
		binary.LittleEndian.Uint64(group.ShardIncarnation[:8])*0xbf58476d1ce4e5b9 ^
		group.TopologyRecoveryEpoch*0x94d049bb133111eb ^ member*0xd6e8feb86659fd93
	key ^= key >> 31
	key *= 0x9e3779b97f4a7c15
	key ^= key >> 29
	return key | 1
}

func (table *replicaHealthTable) slot(key uint64) *replicaHealthSlot {
	return &table.slots[key%replicaHealthSlots]
}

// health reports the member's EWMA and consecutive misses; a cold member
// reports zero for both.
func (table *replicaHealthTable) health(key uint64) (time.Duration, uint64) {
	slot := table.slot(key)
	state := slot.state.Load()
	if slot.tag.Load() != key {
		return 0, 0
	}
	return time.Duration(state>>replicaHealthMissBits) * time.Microsecond, state & replicaHealthMissMask
}

// answered folds one successful probe round trip into the EWMA (weight 1/4)
// and clears the miss count: a member re-earns its place only by answering.
func (table *replicaHealthTable) answered(key uint64, rtt time.Duration) {
	sample := max(uint64(rtt/time.Microsecond), 1)
	slot := table.slot(key)
	if slot.tag.Load() != key {
		slot.tag.Store(key)
		slot.state.Store(sample << replicaHealthMissBits)
		return
	}
	for {
		old := slot.state.Load()
		ewma := old >> replicaHealthMissBits
		switch {
		case ewma == 0:
			ewma = sample
		case sample >= ewma:
			ewma += (sample - ewma) / 4
		default:
			ewma -= (ewma - sample) / 4
		}
		if slot.state.CompareAndSwap(old, ewma<<replicaHealthMissBits) {
			return
		}
	}
}

// missed records a probe that did not answer: it failed, or a hedge answered
// first. The EWMA is kept for when the member answers again.
func (table *replicaHealthTable) missed(key uint64) {
	slot := table.slot(key)
	if slot.tag.Load() != key {
		slot.tag.Store(key)
		slot.state.Store(1)
		return
	}
	for {
		old := slot.state.Load()
		if old&replicaHealthMissMask == replicaHealthMissMask || slot.state.CompareAndSwap(old, old+1) {
			return
		}
	}
}

// clearMiss clears the member's miss count and keeps its EWMA: it answered
// through a path that measured no comparable round trip.
func (table *replicaHealthTable) clearMiss(key uint64) {
	slot := table.slot(key)
	if slot.tag.Load() != key {
		return
	}
	for {
		old := slot.state.Load()
		if old&replicaHealthMissMask == 0 || slot.state.CompareAndSwap(old, old&^replicaHealthMissMask) {
			return
		}
	}
}

func replicaHedgeDelay(ewma time.Duration) time.Duration {
	return max(ewma*replicaHedgeMultiple, replicaHedgeFloor)
}

// replicaProbeOrder fills order with the indexes of route.Replicas to probe,
// skipping skip: non-missed, non-leader followers first by lowest EWMA (cold
// counts as zero), then the hinted leader (a follower is preferred, and probing
// the leader first would cost a second probe), then missed members. Equivalently
// healthy followers within max(2ms, 25% of minEWMA) rotate via an atomic
// round-robin counter on attempt == 0 (or deterministically by attempt when
// attempt > 0) so steady-state follower reads balance across healthy followers
// instead of pinning to whichever measured microseconds faster.
func (executor *ReplicatedExecutor) replicaProbeOrder(route ReplicatedRoute, attempt int, skip []uint64,
	order *[AbsoluteMaxReplicatedRouteMembers]uint8, keys *[AbsoluteMaxReplicatedRouteMembers]uint64,
) int {
	n := len(route.Replicas)
	var rank [AbsoluteMaxReplicatedRouteMembers]uint64
	count := 0
	start := attempt % n
	var hintedLeader uint64
	if endpoint, _, ok := executor.leaderHints.lookup(route); ok {
		hintedLeader = endpoint.Member
	}
	for i := 0; i < n; i++ {
		index := (start + i) % n
		member := route.Replicas[index].Member
		skipped := false
		for _, s := range skip {
			skipped = skipped || s == member
		}
		if skipped {
			continue
		}
		key := replicaHealthKey(route.Group, member)
		ewma, misses := executor.replicaHealth.health(key)
		score := uint64(ewma / time.Microsecond)
		if misses != 0 {
			score |= 1 << 63
		} else if member == hintedLeader {
			score |= 1 << 62
		}
		// Insertion sort: at most 64 candidates, stable for equal scores.
		at := count
		for at > 0 && rank[at-1] > score {
			rank[at], order[at], keys[at] = rank[at-1], order[at-1], keys[at-1]
			at--
		}
		rank[at], order[at], keys[at] = score, uint8(index), key
		count++
	}
	// Identify the leading band of equivalently healthy followers (no misses,
	// not the hinted leader, and EWMA within max(2ms, 25% of minEWMA)).
	const healthyTierLimit = uint64(1) << 62
	if count >= 2 && rank[0] < healthyTierLimit {
		minEWMA := rank[0]
		bandMargin := max(uint64(replicaHealthyBandFloor/time.Microsecond), minEWMA/4)
		bandMax := minEWMA + bandMargin
		bandCount := 1
		for bandCount < count && rank[bandCount] < healthyTierLimit && rank[bandCount] <= bandMax {
			bandCount++
		}
		if bandCount >= 2 {
			// Canonicalize the healthy band by route index so microsecond EWMA
			// jitter swapping rank[0] and rank[1] cannot defeat rotation.
			for i := 1; i < bandCount; i++ {
				o, k := order[i], keys[i]
				j := i
				for j > 0 && order[j-1] > o {
					order[j], keys[j] = order[j-1], keys[j-1]
					j--
				}
				order[j], keys[j] = o, k
			}
			var shift int
			if attempt == 0 {
				shift = int((executor.replicaHealth.rr.Add(1) - 1) % uint64(bandCount))
			} else {
				shift = attempt % bandCount
			}
			if shift != 0 {
				var tmpOrder [AbsoluteMaxReplicatedRouteMembers]uint8
				var tmpKeys [AbsoluteMaxReplicatedRouteMembers]uint64
				for i := 0; i < bandCount; i++ {
					src := (i + shift) % bandCount
					tmpOrder[i], tmpKeys[i] = order[src], keys[src]
				}
				for i := 0; i < bandCount; i++ {
					order[i], keys[i] = tmpOrder[i], tmpKeys[i]
				}
			}
		}
	}
	return count
}

type replicaProbeResult struct {
	response *shardservice.ReplicatedResponse
	observed ReplicatedEndpoint
	err      error
}

// probeReplicatedBounded is probeReplicated under a caller-bounded context.
func (executor *ReplicatedExecutor) probeReplicatedBounded(ctx context.Context, route ReplicatedRoute,
	endpoint ReplicatedEndpoint, capability serviceauthz.Capability,
) replicaProbeResult {
	observer, ok := executor.client.(interface {
		ProbeReplicated(context.Context, ReplicatedRoute, ReplicatedEndpoint, serviceauthz.Capability) (*shardservice.ReplicatedResponse, error)
	})
	if !ok {
		response, err := executor.doReplicated(ctx, endpoint, &shardservice.ReplicatedRequest{
			Operation: shardservice.ReplicatedProbe, Capability: capability,
			Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration,
				Command: route.Command},
		})
		return replicaProbeResult{response: response, observed: endpoint, err: err}
	}
	response, err := observer.ProbeReplicated(ctx, route, endpoint, capability)
	if err != nil || validReplicatedTerminalWithoutState(response) {
		return replicaProbeResult{response: response, observed: endpoint, err: err}
	}
	observed, err := bindReplicatedObservation(route, endpoint, response)
	return replicaProbeResult{response: response, observed: observed, err: err}
}

const (
	hedgeIdle int32 = iota
	hedgeArmed
	hedgeFired
)

// replicaHedger is one step's pending hedge. It is pooled with its timer and
// result channel, so a step whose first probe answers before the hedge delay
// allocates nothing for it; a hedger whose timer fired is never reused.
type replicaHedger struct {
	timer  *time.Timer
	result chan replicaProbeResult
	state  atomic.Int32

	executor      *ReplicatedExecutor
	parent        context.Context
	route         ReplicatedRoute
	endpoint      ReplicatedEndpoint
	key           uint64
	capability    serviceauthz.Capability
	class         replicaReadClass
	cancelPrimary context.CancelFunc

	mu              sync.Mutex
	cancelHedge     context.CancelFunc
	callerCancelled bool
}

// getHedger takes a pooled hedger from the executor. The pools are per
// executor, not global: a timer belongs to the goroutine group (a
// testing/synctest bubble, for one) that created it, and an executor never
// crosses such a boundary.
func (executor *ReplicatedExecutor) getHedger() *replicaHedger {
	if hedger, ok := executor.hedgers.Get().(*replicaHedger); ok {
		return hedger
	}
	hedger := &replicaHedger{result: make(chan replicaProbeResult, 1)}
	hedger.timer = time.AfterFunc(time.Hour, hedger.fire)
	hedger.timer.Stop()
	return hedger
}

func (hedger *replicaHedger) fire() {
	if !hedger.state.CompareAndSwap(hedgeArmed, hedgeFired) {
		return
	}
	executor := hedger.executor
	executor.readServing.probeHedges[hedger.class].Add(1)
	ctx, cancel := context.WithTimeout(hedger.parent, executor.attemptTimeout)
	hedger.mu.Lock()
	hedger.cancelHedge = cancel
	if hedger.callerCancelled {
		cancel()
	}
	hedger.mu.Unlock()
	started := time.Now()
	result := executor.probeReplicatedBounded(ctx, hedger.route, hedger.endpoint, hedger.capability)
	elapsed := time.Since(started)
	hedger.mu.Lock()
	byCaller := hedger.callerCancelled
	hedger.mu.Unlock()
	cancel()
	if result.err == nil {
		executor.replicaHealth.answered(hedger.key, elapsed)
		// First answer wins: release the caller blocked on the primary.
		hedger.cancelPrimary()
	} else if !byCaller && hedger.parent.Err() == nil {
		executor.replicaHealth.missed(hedger.key)
	}
	hedger.result <- result
}

// probeHedged probes primary and, if it has not answered within its hedge
// delay, also hedge, returning the first answer. hedged reports that the
// hedge candidate was probed, so the caller does not probe it again. With no
// hedge candidate, a nonzero settle bounds the primary instead: the caller
// already holds an answer (the leader's) that it will use if the primary is
// slower than that.
func (executor *ReplicatedExecutor) probeHedged(ctx context.Context, route ReplicatedRoute,
	capability serviceauthz.Capability, class replicaReadClass,
	primary ReplicatedEndpoint, primaryKey uint64, hedge *ReplicatedEndpoint, hedgeKey uint64,
	settle time.Duration,
) (result replicaProbeResult, hedged bool) {
	bound := executor.attemptTimeout
	if hedge == nil && settle > 0 {
		bound = min(bound, settle)
	}
	primaryCtx, cancelPrimary := context.WithTimeout(ctx, bound)
	defer cancelPrimary()
	var hedger *replicaHedger
	if hedge != nil {
		ewma, _ := executor.replicaHealth.health(primaryKey)
		hedger = executor.getHedger()
		hedger.executor, hedger.parent, hedger.route = executor, ctx, route
		hedger.endpoint, hedger.key, hedger.capability, hedger.class = *hedge, hedgeKey, capability, class
		hedger.cancelPrimary = cancelPrimary
		hedger.state.Store(hedgeArmed)
		hedger.timer.Reset(replicaHedgeDelay(ewma))
	}
	started := time.Now()
	result = executor.probeReplicatedBounded(primaryCtx, route, primary, capability)
	elapsed := time.Since(started)
	if hedger != nil && hedger.state.CompareAndSwap(hedgeArmed, hedgeIdle) {
		if hedger.timer.Stop() {
			*hedger = replicaHedger{timer: hedger.timer, result: hedger.result}
			executor.hedgers.Put(hedger)
		}
		hedger = nil
	}
	if hedger == nil {
		// No hedge was sent: the primary alone decided this step.
		if result.err == nil {
			executor.replicaHealth.answered(primaryKey, elapsed)
		} else if ctx.Err() == nil {
			executor.replicaHealth.missed(primaryKey)
		}
		return result, false
	}
	if result.err == nil {
		// The primary answered first; cancel the hedge loser.
		executor.replicaHealth.answered(primaryKey, elapsed)
		hedger.mu.Lock()
		hedger.callerCancelled = true
		if hedger.cancelHedge != nil {
			hedger.cancelHedge()
		}
		hedger.mu.Unlock()
		return result, true
	}
	hedgeResult := <-hedger.result
	if ctx.Err() == nil {
		// Either the hedge answered first or the primary failed on its own;
		// both mean the primary did not answer.
		executor.replicaHealth.missed(primaryKey)
	}
	if hedgeResult.err == nil {
		executor.readServing.probeHedgeWins[class].Add(1)
		return hedgeResult, true
	}
	return replicaProbeResult{err: errors.Join(result.err, hedgeResult.err)}, true
}
