package rafttransport

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func legacyOpenSingleConfChange(
	entry *pb.Entry,
) (pb.ConfChangeType, uint64, [raftmember.MembershipTransitionDigestBytes]byte, error) {
	var digest [raftmember.MembershipTransitionDigestBytes]byte
	if entry == nil {
		return 0, 0, digest, ErrInvalidFrame
	}
	if entry.GetType() == pb.EntryConfChange {
		var change pb.ConfChange
		if err := proto.Unmarshal(entry.GetData(), &change); err != nil ||
			len(change.GetContext()) != raftmember.MembershipTransitionDigestBytes {
			return 0, 0, digest, ErrInvalidFrame
		}
		canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(&change)
		if err != nil || !bytes.Equal(canonical, entry.GetData()) {
			return 0, 0, digest, ErrInvalidFrame
		}
		copy(digest[:], change.GetContext())
		return change.GetType(), change.GetNodeId(), digest, nil
	}
	if entry.GetType() != pb.EntryConfChangeV2 {
		return 0, 0, digest, ErrInvalidFrame
	}
	var change pb.ConfChangeV2
	if err := proto.Unmarshal(entry.GetData(), &change); err != nil ||
		len(change.GetContext()) != raftmember.MembershipTransitionDigestBytes ||
		len(change.GetChanges()) != 1 || change.GetTransition() != pb.ConfChangeTransition_ConfChangeTransitionAuto {
		return 0, 0, digest, ErrInvalidFrame
	}
	canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(&change)
	if err != nil || !bytes.Equal(canonical, entry.GetData()) {
		return 0, 0, digest, ErrInvalidFrame
	}
	copy(digest[:], change.GetContext())
	return change.GetChanges()[0].GetType(), change.GetChanges()[0].GetNodeId(), digest, nil
}

func TestOpenSingleConfChangeParityAndZeroAllocs(t *testing.T) {
	var wantDigest [raftmember.MembershipTransitionDigestBytes]byte
	for i := range wantDigest {
		wantDigest[i] = byte(i + 3)
	}
	v1Data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChange{
		Type:    pb.ConfChangeAddLearnerNode.Enum(),
		NodeId:  proto.Uint64(17),
		Context: wantDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	v2Data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChangeV2{
		Transition: pb.ConfChangeTransition_ConfChangeTransitionAuto.Enum(),
		Changes: []*pb.ConfChangeSingle{{
			Type:   pb.ConfChangeRemoveNode.Enum(),
			NodeId: proto.Uint64(9),
		}},
		Context: wantDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	outOfOrder := append([]byte{0x22, raftmember.MembershipTransitionDigestBytes}, wantDigest[:]...)
	outOfOrder = append(outOfOrder, 0x18, 17, 0x10, byte(pb.ConfChangeAddLearnerNode))
	overlongVarint := append([]byte{0x10, byte(pb.ConfChangeAddNode), 0x18, 0x81, 0x00, 0x22, raftmember.MembershipTransitionDigestBytes}, wantDigest[:]...)
	nonAutoV2, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChangeV2{
		Transition: pb.ConfChangeTransition_ConfChangeTransitionJointExplicit.Enum(),
		Changes: []*pb.ConfChangeSingle{{
			Type:   pb.ConfChangeAddNode.Enum(),
			NodeId: proto.Uint64(9),
		}},
		Context: wantDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		entry *pb.Entry
	}{
		{"nil", nil},
		{"normal_rejected", &pb.Entry{Type: pb.EntryNormal.Enum(), Data: v2Data}},
		{"v1_learner", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: v1Data}},
		{"v2_remove", &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: v2Data}},
		{"v1_out_of_order", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: outOfOrder}},
		{"v1_overlong_varint", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: overlongVarint}},
		{"v2_non_auto", &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: nonAutoV2}},
	}
	for _, tc := range cases {
		gt, gm, gd, ge := openSingleConfChange(tc.entry)
		wt, wm, wd, we := legacyOpenSingleConfChange(tc.entry)
		if (ge != nil) != (we != nil) || gt != wt || gm != wm || gd != wd {
			t.Fatalf("%s: got (%v, %d, %x, %v), want (%v, %d, %x, %v)", tc.name, gt, gm, gd, ge, wt, wm, wd, we)
		}
	}

	v2Entry := &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: v2Data}
	if allocs := testing.AllocsPerRun(1000, func() {
		_, id, d, err := openSingleConfChange(v2Entry)
		if err != nil || id != 9 || d != wantDigest {
			t.Fatal("unexpected result")
		}
	}); allocs != 0 {
		t.Fatalf("openSingleConfChange allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkOpenSingleConfChange(b *testing.B) {
	var digest [raftmember.MembershipTransitionDigestBytes]byte
	for i := range digest {
		digest[i] = byte(i + 3)
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChangeV2{
		Transition: pb.ConfChangeTransition_ConfChangeTransitionAuto.Enum(),
		Changes: []*pb.ConfChangeSingle{{
			Type:   pb.ConfChangeRemoveNode.Enum(),
			NodeId: proto.Uint64(9),
		}},
		Context: digest[:],
	})
	if err != nil {
		b.Fatal(err)
	}
	entry := &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: data}
	b.ReportAllocs()
	b.ResetTimer()
	var sink uint64
	for range b.N {
		_, id, _, err := openSingleConfChange(entry)
		if err != nil {
			b.Fatal(err)
		}
		sink += id
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}
