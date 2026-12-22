package raftservice

import (
	"math/bits"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// ReplicaDivergenceReport starts the log line of a divergence. Supervisors
// that keep a shard's output to themselves pass this line on.
const ReplicaDivergenceReport = "RF3 replicas hold different rows"

// observeDivergence publishes what group's local leader finds when it compares
// its replicas' digests. It returns a function that withdraws the group.
func (metrics *ProgressMetrics) observeDivergence(group raftmember.GroupKey) func(*raftmodel.ReplicaDivergence) {
	var divergent, undecided uint64
	counters := metrics.group(group)
	return func(found *raftmodel.ReplicaDivergence) {
		var nowDivergent, nowUndecided uint64
		if found != nil {
			if nowDivergent = uint64(len(found.Divergent)); nowDivergent == 0 {
				nowUndecided = 1
			}
		}
		// Unsigned wrap-around makes a decrease an ordinary addition.
		metrics.divergentReplicas.Add(nowDivergent - divergent)
		metrics.undecidedDigestGroups.Add(nowUndecided - undecided)
		divergent, undecided = nowDivergent, nowUndecided
		if counters != nil {
			counters.counters.divergentReplicas.Store(divergent)
			counters.counters.undecidedDigestGroups.Store(undecided)
		}
		// Every check of a diverged group finds it again: report the first,
		// its confirmation, and then ever more rarely.
		if found != nil && metrics.ReplicaDivergence != nil && bits.OnesCount64(found.Checks) == 1 {
			metrics.ReplicaDivergence(group, *found)
		}
	}
}

func (owner *Owner) observeDivergence(group raftmember.GroupKey) {
	if owner.metrics == nil {
		return
	}
	member := owner.members[group]
	member.divergence = owner.metrics.observeDivergence(group)
	owner.members[group] = member
	owner.host.ObserveDivergence(group, member.divergence)
}

// withdrawDivergence forgets a removed replica's findings.
func (member *ownerMember) withdrawDivergence() {
	if member.divergence != nil {
		member.divergence(nil)
	}
}
