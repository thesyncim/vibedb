package gatewayruntime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
)

// donorObservations answers as a three-member group whose nodes carry their
// member number.
type donorObservations struct {
	leader   uint64
	progress map[uint64]raftmodel.MemberProgress
}

func (fixture donorObservations) Observe(
	_ context.Context, node rafttransport.NodeID, request replicacontrol.Request,
) (replicacontrol.Observation, error) {
	observation := replicacontrol.Observation{Request: request, Status: raftmember.RuntimeStatus{
		MemberID: uint64(node[0]), LeaderID: fixture.leader, Term: 3, Commit: 20, Applied: 20, CheckpointApplied: 11}}
	if observation.Status.MemberID == fixture.leader {
		observation.Progress, observation.ProgressFound = fixture.progress[request.TargetMember]
	}
	return observation, nil
}

func TestUpToDateDonors(t *testing.T) {
	route := gateway.ReplicatedMembershipRoute{}
	route.Serving.Group.GroupID[0] = 7
	for _, member := range []uint64{3, 1, 2} {
		route.Serving.Replicas = append(route.Serving.Replicas,
			gateway.ReplicatedEndpoint{Member: member, Node: rafttransport.NodeID{byte(member)}})
	}
	current := raftmodel.MemberProgress{Match: 19, RecentActive: true}
	behind := raftmodel.MemberProgress{Match: 6, RecentActive: true}
	stopped := raftmodel.MemberProgress{Match: 19}
	for _, test := range []struct {
		name     string
		leader   uint64
		progress map[uint64]raftmodel.MemberProgress
		retiring uint64
		want     []uint64
		refusal  string
	}{
		{name: "healthy", leader: 3, retiring: 1, want: []uint64{2, 3},
			progress: map[uint64]raftmodel.MemberProgress{1: current, 2: current}},
		{name: "leader retires", leader: 1, retiring: 1, want: []uint64{2, 3},
			progress: map[uint64]raftmodel.MemberProgress{2: current, 3: current}},
		{name: "stale member retires", leader: 3, retiring: 1, want: []uint64{2, 3},
			progress: map[uint64]raftmodel.MemberProgress{1: behind, 2: current}},
		{name: "lowest voter is behind", leader: 3, retiring: 2, refusal: "member 1 on node 01",
			progress: map[uint64]raftmodel.MemberProgress{1: behind, 2: current}},
		{name: "remaining voter is down", leader: 1, retiring: 1, refusal: "member 2 on node 02",
			progress: map[uint64]raftmodel.MemberProgress{2: stopped, 3: current}},
	} {
		t.Run(test.name, func(t *testing.T) {
			donors, err := upToDateDonors(t.Context(), donorObservations{test.leader, test.progress},
				replicacontrol.Request{}, route, test.retiring)
			if test.refusal == "" {
				if err != nil || !slices.Equal(donors, test.want) {
					t.Fatalf("donors=%v err=%v, want %v", donors, err, test.want)
				}
				return
			}
			var stale *staleReplicaError
			if !errors.As(err, &stale) || !strings.Contains(err.Error(), test.refusal) ||
				!strings.Contains(err.Error(), "group 07") || !strings.Contains(err.Error(), "would leave 1 of 3 replicas up to date") {
				t.Fatalf("donors=%v err=%v, want a refusal naming %q", donors, err, test.refusal)
			}
			if blocker := scalingBlockerFromError(err); blocker.Code != "replica_not_up_to_date" || !blocker.Valid() {
				t.Fatalf("blocker = %+v", blocker)
			}
		})
	}
}

func TestReplicaStuck(t *testing.T) {
	status := raftmember.RuntimeStatus{LeaderID: 1, CheckpointApplied: 11}
	for _, test := range []struct {
		name     string
		member   uint64
		progress raftmodel.MemberProgress
		want     bool
	}{
		{"behind the cut", 2, raftmodel.MemberProgress{Match: 6, State: "StateProbe", RecentActive: true}, true},
		{"lags a fresh checkpoint", 2, raftmodel.MemberProgress{Match: 10, State: "StateReplicate", RecentActive: true}, false},
		{"unreachable", 2, raftmodel.MemberProgress{Match: 6, State: "StateProbe"}, false},
		{"new leader probing", 2, raftmodel.MemberProgress{Match: 11, State: "StateProbe", RecentActive: true}, false},
		{"leader", 1, raftmodel.MemberProgress{State: "StateProbe", RecentActive: true}, false},
	} {
		if got := replicaStuck(status, test.member, test.progress, true); got != test.want {
			t.Errorf("%s: stuck = %t", test.name, got)
		}
	}
}
