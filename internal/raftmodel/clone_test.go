package raftmodel

import (
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

func TestCloneConfStateDetachesJointMembership(t *testing.T) {
	if CloneConfState(nil) != nil {
		t.Fatal("nil configuration became present")
	}
	empty := CloneConfState(&pb.ConfState{Learners: []uint64{}})
	if empty.Voters != nil || empty.Learners == nil || empty.AutoLeave != nil {
		t.Fatalf("changed field presence in %v", empty)
	}
	src := &pb.ConfState{
		Voters: []uint64{1, 2}, Learners: []uint64{3},
		VotersOutgoing: []uint64{1, 4}, LearnersNext: []uint64{4}, AutoLeave: new(false),
	}
	dst := CloneConfState(src)
	if !EqualConfState(src, dst) {
		t.Fatalf("configuration changed from %v to %v", src, dst)
	}
	dst.Voters[0], dst.Learners[0] = 9, 10
	dst.VotersOutgoing[0], dst.LearnersNext[0] = 11, 12
	*dst.AutoLeave = true
	if src.Voters[0] != 1 || src.Learners[0] != 3 || src.VotersOutgoing[0] != 1 ||
		src.LearnersNext[0] != 4 || src.GetAutoLeave() {
		t.Fatalf("clone still aliases %v", src)
	}
}
