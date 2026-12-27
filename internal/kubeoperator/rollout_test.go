package kubeoperator

import (
	"slices"
	"testing"
)

func TestRolloutSelectionZeroAlloc(t *testing.T) {
	var members shardMemberIndex
	members.reset([]ShardMemberHealth{{PodName: "db-30", Role: ShardRoleLeader}})
	var shards []Pod
	for _, name := range []string{"db-30", "db-2", "db-10", "db-20", "other-10"} {
		shards = append(shards, Pod{
			Metadata: ObjectMeta{Name: name},
			Spec:     PodSpec{Containers: []Container{{Name: "shard", Image: "old"}}},
			Status:   PodStatus{Phase: "Running", Conditions: []PodCondition{{Type: "Ready", Status: ConditionTrue}}},
		})
	}
	gateways := []Pod{{Spec: PodSpec{Containers: []Container{{Name: "gateway", Image: "new"}}}}}
	if n := testing.AllocsPerRun(100, func() {
		plan := planRollout(shards, gateways, "new", "tls", "db-20", &members)
		if plan.shards != 5 || plan.gateways != 1 || plan.leader || shards[plan.next].Metadata.Name != "other-10" {
			t.Fatalf("unexpected rollout plan %+v", plan)
		}
		var scratch [8]string
		got := appendJoinCandidates(scratch[:0], shards, &members)
		if !slices.Equal(got, []string{"db-2", "db-10", "other-10", "db-20"}) {
			t.Fatalf("unexpected join order for %d candidates", len(got))
		}
	}); n != 0 {
		t.Fatalf("rollout selection allocated %v times", n)
	}
	plan := planRollout(shards[:1], gateways, "new", "", "", &members)
	if !plan.leader || plan.next != 0 || plan.shards != 1 || plan.gateways != 0 {
		t.Fatalf("leader-only plan %+v", plan)
	}
}
