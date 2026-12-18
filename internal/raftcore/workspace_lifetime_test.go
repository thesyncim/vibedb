package raft

import (
	pb "go.etcd.io/raft/v3/raftpb"
	"testing"
)

func TestHeartbeatLifetime(t *testing.T) {
	if StateTraceDeployed {
		t.Skip("tracing disables reuse")
	}
	r := &raft{id: 1, Term: 3, recycle: true}
	rn := &RawNode{raft: r}
	var ctx [8]byte
	for i := range 3 {
		ctx[0] = byte(i + 1)
		r.emitHeartbeat(pb.MsgHeartbeat, 2, uint64(i), ctx[:])
	}
	clear(ctx[:])
	for i, m := range r.msgs {
		if m.Context[0] != byte(i+1) || m.GetCommit() != uint64(i) {
			t.Fatalf("queued message %d changed", i)
		}
	}
	first, released, overflow := r.msgs[0], r.msgs[1], r.msgs[2]
	rn.ReleaseHeartbeat(released)
	r.emitHeartbeat(pb.MsgHeartbeatResp, 2, 0, nil)
	if m := r.msgs[3]; m != released || m.Commit != nil || m.Context != nil || first.Context[0] != 1 || overflow.Context[0] != 3 {
		t.Fatal("wrong slot or stale fields on reuse")
	}
}
