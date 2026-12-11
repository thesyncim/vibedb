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
// Returns (plan, false, nil) when observed is already at plan.current, or when
// the split's published children are already present in observed (at generation
// >= the split's planned target generation). Returns (rebased, true, nil) when
// observed advanced due to unrelated catalog publications before this split
// published and the split can safely continue targeting observed.Generation()+1
// while preserving its immutable origin source/seal RouteGenerations. Fails
// closed with ErrTopologyConflict if the split's own distribution manifest or
// source shard authority changed.
func (p *Plan) RebaseUnrelatedCatalog(observed *gateway.Snapshot) (*Plan, bool, error) {
	if p == nil || observed == nil {
		return nil, false, ErrInvalidPlan
	}
	gen := observed.Generation()
	if gen == p.current {
		return p, false, nil
	}
	if gen < p.current || gen == math.MaxUint64 {
		return nil, false, ErrTopologyConflict
	}
	manifest, ok := observed.Manifest(p.source.Distribution)
	if !ok {
		return nil, false, fmt.Errorf("%w: split distribution %q absent at catalog generation %d",
			ErrTopologyConflict, p.source.Distribution, gen)
	}
	if gen >= p.planTargetRouteGeneration() &&
		p.partitioner != nil &&
		p.partitioner.ValidatePublishedManifestTransition(p.sourceManifest, manifest) == nil &&
		p.publishedSourceRouteMatches(observed) {
		return p, false, nil
	}
	if !manifest.Equal(p.sourceManifest) {
		return nil, false, fmt.Errorf("%w: split distribution %q changed at catalog generation %d",
			ErrTopologyConflict, p.source.Distribution, gen)
	}
	if p.partitioner != nil {
		placement, placed := observed.Placement(p.partitioner.CollectionName())
		if !placed || placement.Distribution != p.source.Distribution {
			return nil, false, fmt.Errorf("%w: split table %q placement changed at catalog generation %d",
				ErrTopologyConflict, p.partitioner.CollectionName(), gen)
		}
	}
	if p.sourceAuthority != nil {
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, found := observed.ResolveReplicatedRoute(
			p.source.Distribution, p.source.Shard, replicas[:0],
		)
		if !found || route.Group != p.sourceAuthority.Group ||
			route.AllocationGeneration != uint64(p.source.AllocationGeneration) ||
			route.LogicalSchemaDigest != p.sourceAuthority.LogicalSchemaDigest ||
			route.Command != p.sourceAuthority.Command {
			return nil, false, fmt.Errorf("%w: source shard route changed at catalog generation %d",
				ErrTopologyConflict, gen)
		}
	}
	rebased := *p
	if rebased.originCurrent == 0 {
		rebased.originCurrent = p.current
		rebased.originNext = p.next
	}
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
// chosen over a newly elected leader. If another replica reports an elected
// leader (LeaderID != 0) at an even higher term, the lower-term leader is
// known to be deposed and (0, false) is returned.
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
	if !found {
		return 0, false
	}
	for _, st := range statuses {
		if st.MemberID != 0 && st.LeaderID != 0 && st.Term > term {
			return 0, false
		}
	}
	return chosen, true
}
