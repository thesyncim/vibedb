package raft

import (
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

func TestEntryCloneAtInlineBoundary(t *testing.T) {
	for _, data := range [][]byte{nil, {}, make([]byte, 64), make([]byte, 65)} {
		src := &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: data}
		dst := cloneEntryDirect(src, 7, 42)
		if dst.GetTerm() != 7 || dst.GetIndex() != 42 || dst.GetType() != pb.EntryConfChangeV2 ||
			(dst.Data == nil) != (data == nil) || len(dst.Data) != len(data) || cap(dst.Data) != len(data) {
			t.Fatalf("unexpected clone of %d-byte entry %v", len(data), dst)
		}
		*dst.Type = pb.EntryConfChange
		if src.GetType() != pb.EntryConfChangeV2 {
			t.Fatal("entry type aliases source")
		}
		if len(data) != 0 {
			dst.Data[0] = 1
			if data[0] != 0 {
				t.Fatal("entry data aliases source")
			}
		}
	}
}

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

func TestEntryInlineSlabIndependenceAndHardStateSlots(t *testing.T) {
	if StateTraceDeployed {
		t.Skip("tracing disables reuse")
	}
	// Verify cloneEntryDirect with inline payload copies bytes cleanly and never
	// aliases the caller buffer or exceeds its slice capacity.
	srcData := []byte("alpha-beta-gamma-delta")
	typ := pb.EntryNormal
	orig := &pb.Entry{Type: &typ, Data: srcData}
	cloned := cloneEntryDirect(orig, 7, 42)
	if cloned == nil || cloned.GetTerm() != 7 || cloned.GetIndex() != 42 || cloned.GetType() != pb.EntryNormal {
		t.Fatalf("unexpected clone metadata: %+v", cloned)
	}
	srcData[0] = 'Z'
	if string(cloned.Data) != "alpha-beta-gamma-delta" {
		t.Fatalf("cloned entry aliased caller slice: %q", cloned.Data)
	}
	if cap(cloned.Data) != len(cloned.Data) {
		t.Fatalf("cloned inline data cap=%d len=%d, want equal", cap(cloned.Data), len(cloned.Data))
	}

	// Verify syncMsgSlots recycle only on releaseSyncMsg and never overlap while busy.
	r := &raft{}
	var held [10]*pb.Message
	for i := range held {
		s := r.allocSyncMsgSlab()
		s.index = uint64(i + 1)
		s.msg.Index = &s.index
		held[i] = &s.msg
	}
	for i := range held {
		if held[i].GetIndex() != uint64(i+1) {
			t.Fatalf("busy slot %d overwritten: got %d", i, held[i].GetIndex())
		}
	}
	r.releaseSyncMsg(held[3])
	reused := r.allocSyncMsgSlab()
	if &reused.msg != held[3] {
		t.Fatal("released syncMsgSlot was not reused")
	}

	// Verify hardStateSlots do not alias across one acceptReady boundary.
	r.Term, r.Vote, r.raftLog = 2, 1, &raftLog{committed: 10}
	rn := &RawNode{raft: r}
	hs1 := rn.nextHardState(r)
	rn.prevTerm, rn.prevVote, rn.prevCommit = hs1.GetTerm(), hs1.GetVote(), hs1.GetCommit()
	rn.hardStateIdx ^= 1
	r.Term, r.Vote, r.raftLog.committed = 3, 2, 20
	hs2 := rn.nextHardState(r)
	if hs1 == hs2 || hs1.GetTerm() != 2 || hs1.GetCommit() != 10 || hs2.GetTerm() != 3 || hs2.GetCommit() != 20 {
		t.Fatalf("hardStateSlots aliased: hs1=%+v hs2=%+v", hs1, hs2)
	}
}
