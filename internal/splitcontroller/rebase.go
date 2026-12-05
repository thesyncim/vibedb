package splitcontroller

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"go.etcd.io/raft/v3"
)

// RebaseUnrelatedCatalog rebases an in-flight split plan across an unrelated
// catalog publication (such as CREATE TABLE, DROP TABLE, or schema DDL on a
// different table/distribution) when the split's own distribution manifest is
// byte-identical to the plan's source manifest.
//
// Returns (plan, false, nil) when observed is already at plan.current or
// plan.next (no rebase needed). Returns (rebased, true, nil) when observed
// advanced due to unrelated catalog publications and the split can safely
// continue targeting observed.Generation()+1. Fails closed with
// ErrTopologyConflict if the split's own distribution manifest changed.
func (p *Plan) RebaseUnrelatedCatalog(observed *gateway.Snapshot) (*Plan, bool, error) {
	if p == nil || observed == nil {
		return nil, false, ErrInvalidPlan
	}
	gen := observed.Generation()
	if gen == p.current || gen == p.next {
		return p, false, nil
	}
	if gen < p.current || gen == math.MaxUint64 {
		return nil, false, ErrTopologyConflict
	}
	manifest, ok := observed.Manifest(p.source.Distribution)
	if !ok || !manifest.Equal(p.sourceManifest) {
		return nil, false, fmt.Errorf("%w: split distribution %q changed at catalog generation %d",
			ErrTopologyConflict, p.source.Distribution, gen)
	}
	if p.sourceAuthority != nil {
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, found := observed.ResolveReplicatedRoute(
			p.source.Distribution, p.source.Shard, replicas[:0],
		)
		if !found || route.Group != p.sourceAuthority.Group ||
			route.LogicalSchemaDigest != p.sourceAuthority.LogicalSchemaDigest ||
			route.Command.OwnershipEpoch != p.sourceAuthority.Command.OwnershipEpoch ||
			route.Command.RoutingVersion != p.sourceAuthority.Command.RoutingVersion {
			return nil, false, fmt.Errorf("%w: source shard route changed at catalog generation %d",
				ErrTopologyConflict, gen)
		}
	}
	rebased := *p
	rebased.current = gen
	rebased.next = gen + 1
	if p.sourceAuthority != nil {
		auth := *p.sourceAuthority
		rebased.sourceAuthority = &auth
	}
	return &rebased, true, nil
}

// SelectSourceLeaderReplica chooses the active Raft leader member from an RF3
// replica observation set during source leadership handoff or failover. Among
// replicas reporting StateLeader with MemberID == LeaderID, it picks the
// highest Raft term so a stale deposed leader from an older term is never
// chosen over a newly elected leader.
func SelectSourceLeaderReplica(statuses []raftmember.RuntimeStatus) (uint64, bool) {
	var (
		chosen uint64
		term   uint64
		found  bool
	)
	for _, st := range statuses {
		if st.MemberID == 0 || st.LeaderID == 0 || st.Term == 0 {
			continue
		}
		if st.RaftState != raft.StateLeader || st.MemberID != st.LeaderID {
			continue
		}
		if !found || st.Term > term {
			chosen = st.MemberID
			term = st.Term
			found = true
		}
	}
	return chosen, found
}
