package rafttransport

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func buildMultiGroupRegistry(tb testing.TB, numGroups, numPeers int) (*StaticRegistry, []raftmember.GroupKey, []NodeID) {
	tb.Helper()
	if numPeers < 3 {
		tb.Fatalf("numPeers = %d, want >= 3", numPeers)
	}
	peers := make([]NodeID, numPeers)
	for i := range peers {
		peers[i] = testNode16(i + 1)
	}
	domain := testGroup(1)
	groups := make([]raftmember.GroupKey, numGroups)
	members := make([]Member, 0, numGroups*3)
	for g := range numGroups {
		groups[g] = testGroupInDomain(domain, 500+g)
		// Always include peers[0] as local member so every group has a local member.
		members = append(members,
			Member{Group: groups[g], ReplicaSetVersion: 1, MemberID: 1, Node: peers[0], Role: MemberVoter},
			Member{Group: groups[g], ReplicaSetVersion: 1, MemberID: 2, Node: peers[1+(g*2)%(numPeers-1)], Role: MemberVoter},
			Member{Group: groups[g], ReplicaSetVersion: 1, MemberID: 3, Node: peers[1+(g*2+1)%(numPeers-1)], Role: MemberVoter},
		)
	}
	registry, err := NewStaticRegistry(peers[0], members, Limits{
		MaxGroups:  max(numGroups, 16),
		MaxMembers: max(len(members), 64),
		MaxPeers:   max(numPeers, 64),
	})
	if err != nil {
		tb.Fatal(err)
	}
	return registry, groups, peers
}

func TestRegistryFlatAndHashedLookupParity(t *testing.T) {
	cases := []struct {
		name      string
		numGroups int
		numPeers  int
		wantGHash bool
		wantPHash bool
	}{
		{name: "linear_small", numGroups: 3, numPeers: 3, wantGHash: false, wantPHash: false},
		{name: "boundary_linear", numGroups: flatGroupLinearCap, numPeers: flatPeerLinearCap, wantGHash: false, wantPHash: false},
		{name: "hashed_large", numGroups: 64, numPeers: 32, wantGHash: true, wantPHash: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			registry, groups, peers := buildMultiGroupRegistry(t, tc.numGroups, tc.numPeers)
			snap := registry.readSnap.Load()
			if snap == nil {
				t.Fatal("missing read snapshot")
			}
			if (len(snap.groupSlots) > 0) != tc.wantGHash {
				t.Fatalf("groupSlots len = %d, wantHashed = %v", len(snap.groupSlots), tc.wantGHash)
			}
			if (len(snap.peerSlots) > 0) != tc.wantPHash {
				t.Fatalf("peerSlots len = %d, wantHashed = %v", len(snap.peerSlots), tc.wantPHash)
			}
			for _, g := range groups {
				wantDigest, wantOK := registry.digests.get(g, groupKeyHash)
				wantAuth := registry.authorities.getOrZero(g, groupKeyHash)
				if !wantOK {
					t.Fatalf("missing group in registry oracle")
				}
				fromNode, toNode, fromOK, toOK, view, digest, hasDigest := registry.lookupGroupFrameContext(g, 1, 2)
				if !fromOK || !toOK || view == nil || !hasDigest || digest != wantDigest {
					t.Fatalf("lookupGroupFrameContext mismatch: fromOK=%v toOK=%v hasDigest=%v", fromOK, toOK, hasDigest)
				}
				if fromNode != peers[0] || toNode == (NodeID{}) {
					t.Fatalf("lookupGroupFrameContext nodes = %v -> %v", fromNode, toNode)
				}
				if got, ok := registry.RosterDigest(g); !ok || got != wantDigest {
					t.Fatalf("RosterDigest mismatch: ok=%v", ok)
				}
				if slot := registry.authoritySlot(g); slot != wantAuth {
					t.Fatalf("authoritySlot mismatch")
				}
			}
			missingGroup := testGroupInDomain(testGroup(1), 65000)
			if _, _, fromOK, toOK, view, _, hasDigest := registry.lookupGroupFrameContext(missingGroup, 1, 2); fromOK || toOK || view != nil || hasDigest {
				t.Fatalf("missing group unexpectedly matched")
			}
			for _, node := range peers {
				wantPeer, wantOK := registry.physical.get(node, nodeIDKeyHash)
				gotPeer, err := registry.PhysicalPeer(node)
				if wantOK {
					if err != nil || gotPeer != wantPeer {
						t.Fatalf("PhysicalPeer mismatch: err=%v", err)
					}
				} else if !errors.Is(err, ErrNodeNotFound) {
					t.Fatalf("absent PhysicalPeer error = %v, want ErrNodeNotFound", err)
				}
			}
			if _, err := registry.PhysicalPeer(testNode16(65000)); !errors.Is(err, ErrNodeNotFound) {
				t.Fatalf("missing peer error = %v, want ErrNodeNotFound", err)
			}
			// Warm zero-alloc gates.
			targetGroup := groups[len(groups)-1]
			targetPeer := peers[len(peers)-1]
			if allocs := testing.AllocsPerRun(100, func() {
				if _, err := registry.PhysicalPeer(targetPeer); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("PhysicalPeer allocs = %v, want 0", allocs)
			}
			if allocs := testing.AllocsPerRun(100, func() {
				_, _, fromOK, toOK, view, _, _ := registry.lookupGroupFrameContext(targetGroup, 1, 2)
				if !fromOK || !toOK || view == nil {
					t.Fatal("lookup miss")
				}
			}); allocs != 0 {
				t.Fatalf("lookupGroupFrameContext allocs = %v, want 0", allocs)
			}
		})
	}
}

func TestParsePingFrameRejectsRoutingAndZeroIncarnation(t *testing.T) {
	ping, err := AppendPing(nil, 42)
	if err != nil {
		t.Fatal(err)
	}
	header, payload, err := parseFrame(ping)
	if err != nil || header.kind != frameKindPing || len(payload) != PingPayloadBytes {
		t.Fatalf("parseFrame(valid ping) = (%+v, len=%d, %v)", header, len(payload), err)
	}
	for _, idx := range []int{8, 15, 48, 80, 95} {
		corrupt := append([]byte(nil), ping...)
		corrupt[idx] = 1
		if _, _, err := parseFrame(corrupt); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("parseFrame(routing byte %d) error = %v, want ErrInvalidFrame", idx, err)
		}
	}
	zero := append([]byte(nil), ping...)
	clear(zero[FrameHeaderBytes:])
	if _, _, err := parseFrame(zero); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("parseFrame(zero incarnation) error = %v, want ErrInvalidFrame", err)
	}
}

func TestAppendOutboundQuiescenceMarkerBounds(t *testing.T) {
	group := testGroup(202)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	marker := raftmember.QuiescenceMarker{
		Term: 5, Commit: 10, Leader: from, Incarnation: 99, Epoch: 7,
	}
	msg := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(),
		From: proto.Uint64(from),
		To:   proto.Uint64(to),
		Term: proto.Uint64(5),
	}
	frame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: msg, Quiescence: marker,
	})
	if err != nil {
		t.Fatal(err)
	}
	var slab InboundDecodeSlab
	inbound, err := receiver.DecodeInboundInto(testPeerIdentity(receiver, sender.LocalNode()), frame, &slab)
	if err != nil {
		t.Fatal(err)
	}
	if inbound.Quiescence != marker {
		t.Fatalf("decoded marker = %+v, want %+v", inbound.Quiescence, marker)
	}
}

func BenchmarkRegistryLookupAndBatchFrame(b *testing.B) {
	group := testGroup(201)
	sender, receiver, from, to := frameTestRegistries(b, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	remoteNode := receiver.LocalNode()
	msg := &pb.Message{
		Type:    pb.MsgApp.Enum(),
		From:    proto.Uint64(from),
		To:      proto.Uint64(to),
		Term:    proto.Uint64(7),
		Index:   proto.Uint64(42),
		LogTerm: proto.Uint64(7),
		Commit:  proto.Uint64(41),
		Entries: []*pb.Entry{
			{Term: proto.Uint64(7), Index: proto.Uint64(43), Type: pb.EntryNormal.Enum(), Data: []byte(`{"op":"put","k":"user:42","v":"payload-value-0123456789"}`)},
			{Term: proto.Uint64(7), Index: proto.Uint64(44), Type: pb.EntryNormal.Enum(), Data: []byte(`{"op":"put","k":"user:43","v":"payload-value-9876543210"}`)},
		},
	}
	outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, Message: msg}
	sampleFrame, _, err := sender.EncodeOutbound(nil, outbound)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("peer_lookup_3node", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := sender.PhysicalPeer(remoteNode); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("group_frame_context_lookup", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _, fromOK, toOK, view, _, _ := sender.lookupGroupFrameContext(group, from, to)
			if !fromOK || !toOK || view == nil {
				b.Fatal("lookup miss")
			}
		}
	})

	b.Run("batch_encode_decode_16", func(b *testing.B) {
		var slab InboundDecodeSlab
		buf := make([]byte, 0, len(sampleFrame)+64)
		b.ReportAllocs()
		for b.Loop() {
			for range 16 {
				var err error
				buf, _, err = sender.EncodeOutbound(buf[:0], outbound)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := receiver.DecodeInboundInto(identity, buf, &slab); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}

func BenchmarkRegistryLookupLarge(b *testing.B) {
	registry, groups, peers := buildMultiGroupRegistry(b, 64, 32)
	targetGroup := groups[len(groups)-1]
	targetPeer := peers[len(peers)-1]

	b.Run("peer_lookup_32node", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := registry.PhysicalPeer(targetPeer); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("group_frame_context_64groups", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _, fromOK, toOK, view, _, _ := registry.lookupGroupFrameContext(targetGroup, 1, 2)
			if !fromOK || !toOK || view == nil {
				b.Fatal("lookup miss")
			}
		}
	})
}
