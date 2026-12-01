package gateway

import "sync/atomic"

// ReplicatedReadServingSnapshot counts how replica-read target groups were
// served. Every serving field counts one successful target-group read, not
// one statement: a statement that reads two groups adds two. Failed reads and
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
	// StaleProbeHedges and FollowerProbeHedges count hedge probes sent while
	// selecting a replica for a ReadStale read (including its leader-barrier
	// fallback) or a ReadFollower read: the first candidate had not answered
	// within its hedge delay. The *Wins fields count hedges that answered
	// first and selected the replica.
	StaleProbeHedges, StaleProbeHedgeWins       uint64
	FollowerProbeHedges, FollowerProbeHedgeWins uint64
	// Leader request watch counters, per class (barrier, leader read,
	// proposal). Hedges counts requests whose hinted leader had not answered
	// within the class's hedge delay, so the other members were probed;
	// HedgeWins those where a member claimed leadership in a newer term and
	// the hint moved to it; Aborts the requests the watch then aborted.
	// Proposals are never aborted, so LeaderAborts.Proposal stays zero.
	LeaderHedges, LeaderHedgeWins, LeaderAborts LeaderCallCounters
}

// LeaderCallCounters splits one leader-watch counter by request class.
type LeaderCallCounters struct {
	Barrier, Read, Proposal uint64
}

func loadLeaderCallCounters(counters *[leaderCallClassCount]atomic.Uint64) LeaderCallCounters {
	return LeaderCallCounters{Barrier: counters[leaderCallBarrier].Load(),
		Read: counters[leaderCallRead].Load(), Proposal: counters[leaderCallProposal].Load()}
}

// replicaReadClass names the policy a replica selection serves, for the
// hedge counters.
type replicaReadClass uint8

const (
	replicaReadStale replicaReadClass = iota
	replicaReadFollower
	replicaReadClassCount
)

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
	probeHedges            [replicaReadClassCount]atomic.Uint64
	probeHedgeWins         [replicaReadClassCount]atomic.Uint64
	leaderHedges           [leaderCallClassCount]atomic.Uint64
	leaderHedgeWins        [leaderCallClassCount]atomic.Uint64
	leaderAborts           [leaderCallClassCount]atomic.Uint64
	_                      [48]byte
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
		StaleProbeHedges:       counters.probeHedges[replicaReadStale].Load(),
		StaleProbeHedgeWins:    counters.probeHedgeWins[replicaReadStale].Load(),
		FollowerProbeHedges:    counters.probeHedges[replicaReadFollower].Load(),
		FollowerProbeHedgeWins: counters.probeHedgeWins[replicaReadFollower].Load(),
		LeaderHedges:           loadLeaderCallCounters(&counters.leaderHedges),
		LeaderHedgeWins:        loadLeaderCallCounters(&counters.leaderHedgeWins),
		LeaderAborts:           loadLeaderCallCounters(&counters.leaderAborts),
	}
}
