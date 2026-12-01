package gateway

import "sync/atomic"

// ReplicatedReadServingSnapshot counts how replica-read target groups were
// served. Every field counts one successful target-group read, not one
// statement: a statement that reads two groups adds two. Failed reads and
// ReadStrong reads are not counted.
type ReplicatedReadServingSnapshot struct {
	// StaleFollowerClosed counts ReadStale reads a follower served at its
	// closed timestamp, with no leader contact.
	StaleFollowerClosed uint64
	// StaleLeaderClosed counts ReadStale reads the leader replica served at
	// its closed timestamp, without a barrier (no follower answered first).
	StaleLeaderClosed uint64
	// StaleLeaderFallback counts ReadStale reads whose cut no replica had
	// closed, or whose replicas lagged, served through a leader barrier
	// (by a follower at the barrier's floor or by the leader).
	StaleLeaderFallback uint64
	// FollowerServedFollower counts ReadFollower reads a follower served at
	// the leader barrier's floor.
	FollowerServedFollower uint64
	// FollowerServedLeader counts ReadFollower reads the leader served
	// because no follower could within its sub-deadline.
	FollowerServedLeader uint64
}

// replicatedReadServingCounters is padded so the counters, written only by
// opt-in replica reads, never share a cache line with the executor's
// read-mostly fields used by every query.
type replicatedReadServingCounters struct {
	_                      [64]byte
	staleFollowerClosed    atomic.Uint64
	staleLeaderClosed      atomic.Uint64
	staleLeaderFallback    atomic.Uint64
	followerServedFollower atomic.Uint64
	followerServedLeader   atomic.Uint64
	_                      [24]byte
}

// ReadServingSnapshot returns the executor's cumulative replica-read serving
// counters. A nil executor reports zero.
func (executor *ReplicatedExecutor) ReadServingSnapshot() ReplicatedReadServingSnapshot {
	if executor == nil {
		return ReplicatedReadServingSnapshot{}
	}
	counters := &executor.readServing
	return ReplicatedReadServingSnapshot{
		StaleFollowerClosed:    counters.staleFollowerClosed.Load(),
		StaleLeaderClosed:      counters.staleLeaderClosed.Load(),
		StaleLeaderFallback:    counters.staleLeaderFallback.Load(),
		FollowerServedFollower: counters.followerServedFollower.Load(),
		FollowerServedLeader:   counters.followerServedLeader.Load(),
	}
}
