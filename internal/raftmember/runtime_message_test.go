package raftmember

import (
	"bytes"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func legacyDurablePromotion(entry *pb.Entry) (uint64, [MembershipTransitionDigestBytes]byte) {
	var digest [MembershipTransitionDigestBytes]byte
	if entry == nil {
		return 0, digest
	}
	if entry.GetType() == pb.EntryConfChange {
		var change pb.ConfChange
		if err := proto.Unmarshal(entry.GetData(), &change); err != nil ||
			change.GetType() != pb.ConfChangeAddNode ||
			len(change.GetContext()) != MembershipTransitionDigestBytes {
			return 0, digest
		}
		canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(&change)
		if err != nil || !bytes.Equal(canonical, entry.GetData()) {
			return 0, digest
		}
		copy(digest[:], change.GetContext())
		return change.GetNodeId(), digest
	}
	if entry.GetType() != pb.EntryConfChangeV2 {
		return 0, digest
	}
	var change pb.ConfChangeV2
	if err := proto.Unmarshal(entry.GetData(), &change); err != nil ||
		len(change.GetContext()) != MembershipTransitionDigestBytes || len(change.GetChanges()) != 1 ||
		change.GetTransition() != pb.ConfChangeTransition_ConfChangeTransitionAuto ||
		change.GetChanges()[0].GetType() != pb.ConfChangeAddNode {
		return 0, digest
	}
	canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(&change)
	if err != nil || !bytes.Equal(canonical, entry.GetData()) {
		return 0, digest
	}
	copy(digest[:], change.GetContext())
	return change.GetChanges()[0].GetNodeId(), digest
}

func TestDurablePromotionParityAndZeroAllocs(t *testing.T) {
	var wantDigest [MembershipTransitionDigestBytes]byte
	for i := range wantDigest {
		wantDigest[i] = byte(i + 1)
	}
	v1Data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChange{
		Id:      proto.Uint64(9),
		Type:    pb.ConfChangeAddNode.Enum(),
		NodeId:  proto.Uint64(42),
		Context: wantDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	v2Data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChangeV2{
		Transition: pb.ConfChangeTransition_ConfChangeTransitionAuto.Enum(),
		Changes: []*pb.ConfChangeSingle{{
			Type:   pb.ConfChangeAddNode.Enum(),
			NodeId: proto.Uint64(42),
		}},
		Context: wantDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	v2OmittedTransition, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChangeV2{
		Changes: []*pb.ConfChangeSingle{{
			Type:   pb.ConfChangeAddNode.Enum(),
			NodeId: proto.Uint64(7),
		}},
		Context: wantDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	nonAddData, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChange{
		Type:    pb.ConfChangeAddLearnerNode.Enum(),
		NodeId:  proto.Uint64(42),
		Context: wantDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	// Noncanonical: out-of-order fields for V1 (context before node_id).
	outOfOrder := append([]byte{0x22, MembershipTransitionDigestBytes}, wantDigest[:]...)
	outOfOrder = append(outOfOrder, 0x18, 42, 0x10, byte(pb.ConfChangeAddNode))
	// Noncanonical: overlong varint for node_id.
	overlongVarint := append([]byte{0x10, byte(pb.ConfChangeAddNode), 0x18, 0x81, 0x00, 0x22, MembershipTransitionDigestBytes}, wantDigest[:]...)
	// Noncanonical: duplicate changes in V2.
	dupV2, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChangeV2{
		Changes: []*pb.ConfChangeSingle{
			{Type: pb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(1)},
			{Type: pb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(2)},
		},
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
		{"normal", &pb.Entry{Type: pb.EntryNormal.Enum(), Data: v1Data}},
		{"v1_add", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: v1Data}},
		{"v2_add", &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: v2Data}},
		{"v2_omitted_transition", &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: v2OmittedTransition}},
		{"v1_non_add", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: nonAddData}},
		{"v1_out_of_order", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: outOfOrder}},
		{"v1_overlong_varint", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: overlongVarint}},
		{"v2_dup_changes", &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: dupV2}},
		{"v1_short_ctx", &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: []byte{0x10, 0, 0x18, 1, 0x22, 1, 0}}},
		{"v2_empty", &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: nil}},
	}
	for _, tc := range cases {
		gotID, gotDigest := durablePromotion(tc.entry)
		wantID, wantDig := legacyDurablePromotion(tc.entry)
		if gotID != wantID || gotDigest != wantDig {
			t.Fatalf("%s: got (%d, %x), want (%d, %x)", tc.name, gotID, gotDigest, wantID, wantDig)
		}
	}

	v2Entry := &pb.Entry{Type: pb.EntryConfChangeV2.Enum(), Data: v2Data}
	if allocs := testing.AllocsPerRun(1000, func() {
		id, d := durablePromotion(v2Entry)
		if id != 42 || d != wantDigest {
			t.Fatal("unexpected result")
		}
	}); allocs != 0 {
		t.Fatalf("durablePromotion allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkDurablePromotion(b *testing.B) {
	var digest [MembershipTransitionDigestBytes]byte
	for i := range digest {
		digest[i] = byte(i + 1)
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ConfChangeV2{
		Transition: pb.ConfChangeTransition_ConfChangeTransitionAuto.Enum(),
		Changes: []*pb.ConfChangeSingle{{
			Type:   pb.ConfChangeAddNode.Enum(),
			NodeId: proto.Uint64(42),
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
		id, _ := durablePromotion(entry)
		sink += id
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}
