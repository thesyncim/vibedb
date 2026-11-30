package splitcontroller

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"go.etcd.io/raft/v3"
)

type probeFunc func(context.Context, raftmember.GroupKey) (raftservice.ServingState, error)

func (fn probeFunc) Probe(ctx context.Context, group raftmember.GroupKey) (raftservice.ServingState, error) {
	return fn(ctx, group)
}

// A witness decided from one term of its source member is refused by every
// fenced primitive once that member is in a later term; the shard answers it
// with a journaled Conflict instead of a refusal that replays forever.
func TestWitnessFromAnEarlierTermIsAConflict(t *testing.T) {
	plan, catalog, _, _ := testPlan(t)
	state := testSourceState(plan)
	state.ReplicaSetVersion = 1
	observed := Observation{Catalog: catalog, SourceState: state, SourceStatus: testLeaderStatus(state),
		SourceNode: rafttransport.NodeID{1}}
	observed.SourceServing = raftservice.ServingState{Status: observed.SourceStatus}
	target, err := remoteActionTarget(plan, observed, Action{Kind: ActionCatchUpTail})
	if err != nil {
		t.Fatal(err)
	}
	observed.SourceServing.Identity.Group = target.Group
	request, err := appendRemoteStepRequest(nil, plan, observed, Action{Kind: ActionCatchUpTail})
	if err != nil {
		t.Fatal(err)
	}
	witness, err := RemoteActionWitnessServing(request)
	if err != nil || witness.Status.Term != state.LastTerm || witness.Status.MemberID != 1 {
		t.Fatalf("witness=%+v err=%v", witness.Status, err)
	}
	for _, check := range []struct {
		name   string
		status raftmember.RuntimeStatus
		group  raftmember.GroupKey
		stale  bool
	}{
		{"same term", raftmember.RuntimeStatus{MemberID: 1, Term: state.LastTerm, RaftState: raft.StateLeader}, target.Group, false},
		{"later term", raftmember.RuntimeStatus{MemberID: 1, Term: state.LastTerm + 1, RaftState: raft.StateFollower}, target.Group, true},
		{"another member", raftmember.RuntimeStatus{MemberID: 2, Term: state.LastTerm + 1}, target.Group, false},
		{"another group", raftmember.RuntimeStatus{MemberID: 1, Term: state.LastTerm + 1}, raftmember.GroupKey{GroupID: [16]byte{9}}, false},
	} {
		local := probeFunc(func(context.Context, raftmember.GroupKey) (raftservice.ServingState, error) {
			return raftservice.ServingState{Status: check.status}, nil
		})
		if got := RemoteActionWitnessTermPassed(t.Context(), local, check.group, request); got != check.stale {
			t.Fatalf("%s stale=%t", check.name, got)
		}
	}
	conflict := RemoteActionConflict(request)
	if conflict.Code == 0 || conflict.Operation != request.Operation || conflict.Step != request.Step {
		t.Fatalf("conflict=%+v", conflict)
	}
}
