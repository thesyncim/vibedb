package shardservice

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func TestServeAuthenticatedAllowlistAndRotationEndToEnd(t *testing.T) {
	authority := newShardTLSAuthority(t)
	serverIdentity := shardPeerIdentity(7, 41)
	firstIdentity := shardPeerIdentity(7, 61)
	secondIdentity := shardPeerIdentity(7, 81)
	serverProfile := authority.profile(t, serverIdentity)
	replacementProfile := authority.profile(t, serverIdentity)
	firstProfile := authority.profile(t, firstIdentity)
	secondProfile := authority.profile(t, secondIdentity)
	capability, err := NewReplicatedServerTLS(serverProfile, []rafttransport.NodeID{firstIdentity.Node})
	if err != nil {
		t.Fatal(err)
	}
	fence := testReplicatedFence()
	state := raftservice.ServingState{Identity: raftmember.RuntimeIdentity{Group: fence.Group,
		AllocationGeneration: fence.AllocationGeneration, MemberID: fence.MemberID,
		StoreID: fence.StoreID, NodeIncarnation: fence.NodeIncarnation}, Command: fence.Command,
		Status: raftmember.RuntimeStatus{MemberID: fence.MemberID, LeaderID: fence.MemberID,
			Term: fence.Term, Commit: 8, Applied: 8, CheckpointApplied: 7}}
	server := testReplicatedServer(&fakeReplicatedOwner{state: state})
	client := rafttransport.NodeID{101}
	topology := rafttransport.NodeID{102}
	writer := rafttransport.NodeID{103}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: firstIdentity.Node, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: secondIdentity.Node, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: client, Capabilities: serviceauthz.CapabilityMembership},
		{Node: topology, Capabilities: serviceauthz.CapabilityTopology},
		{Node: writer, Capabilities: serviceauthz.CapabilityDataWrite},
	})
	if err != nil {
		t.Fatal(err)
	}
	gate, _ := serviceauthz.NewGate(policy)
	if err = server.BindAuthorization(gate, nil); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	go func() { serveDone <- server.ServeAuthenticated(ctx, listener, capability, deadline, 4, 2) }()
	dial := func(profile *rafttransport.PeerTLS) (rafttransport.PeerConnection, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
		if err != nil {
			return nil, err
		}
		return profile.Client(ctx, raw, serverIdentity.Node, rafttransport.TrafficShardNative, deadline)
	}
	request := &ReplicatedRequest{Operation: ReplicatedProbe,
		Authority:  serviceauthz.Authority{Node: client, Generation: 1},
		Capability: serviceauthz.CapabilityMembership,
		Fence: ReplicatedFence{Group: fence.Group, AllocationGeneration: fence.AllocationGeneration,
			Command: fence.Command}}
	first, err := dial(firstProfile)
	if err != nil {
		t.Fatal(err)
	}
	probe, err := RoundTripReplicated(ctx, first, request)
	if err != nil || probe.Kind != ReplicatedHandshake {
		t.Fatalf("first response=%+v err=%v", probe, err)
	}
	membership := &ReplicatedRequest{Operation: ReplicatedMembership,
		Authority: request.Authority, Capability: serviceauthz.CapabilityMembership,
		Fence: probe.State.Fence,
		Membership: ReplicatedMembershipRequest{
			Kind: raftservice.MembershipAddLearner, TransitionID: [16]byte{1},
			MetadataEpoch: 2, CatalogGeneration: 3,
			ExpectedReplicaSetVersion: fence.Command.ReplicaSetVersion,
			SourceMember:              fence.MemberID, TargetMember: fence.MemberID + 1,
		},
	}
	if response, roundTripErr := RoundTripReplicated(ctx, first, membership); roundTripErr != nil || response.Kind != ReplicatedMembershipAccepted {
		t.Fatalf("membership response=%+v err=%v", response, roundTripErr)
	}
	topologyRequest := &ReplicatedRequest{Operation: ReplicatedProbe,
		Authority:  serviceauthz.Authority{Node: topology, Generation: 1},
		Capability: serviceauthz.CapabilityTopology,
		Fence:      request.Fence,
	}
	topologyProbe, err := RoundTripReplicated(ctx, first, topologyRequest)
	if err != nil || topologyProbe.Kind != ReplicatedHandshake {
		t.Fatalf("topology probe=%+v err=%v", topologyProbe, err)
	}
	topologyRequest.Operation = ReplicatedPropose
	topologyRequest.Fence = topologyProbe.State.Fence
	topologyRequest.Command = testReplicatedTopologyCommand(t, topologyProbe.State.Fence)
	if response, roundTripErr := RoundTripReplicated(ctx, first, topologyRequest); roundTripErr != nil ||
		response.Kind == ReplicatedRefusal && response.Refusal == ReplicatedRefusalUnauthorized {
		t.Fatalf("topology proposal response=%+v err=%v", response, roundTripErr)
	}
	topologyRequest.Authority.Node = writer
	if response, roundTripErr := RoundTripReplicated(ctx, first, topologyRequest); roundTripErr != nil ||
		response.Kind != ReplicatedRefusal || response.Refusal != ReplicatedRefusalUnauthorized {
		t.Fatalf("data writer topology response=%+v err=%v", response, roundTripErr)
	}
	denied, err := dial(secondProfile)
	if err == nil {
		_, err = RoundTripReplicated(ctx, denied, request)
		_ = denied.Close()
	}
	if err == nil {
		t.Fatal("non-allowlisted gateway served a request")
	}
	if err := capability.Rotate(replacementProfile, []rafttransport.NodeID{secondIdentity.Node}); err != nil {
		t.Fatal(err)
	}
	if _, err := RoundTripReplicated(ctx, first, request); err == nil {
		t.Fatal("old TLS generation remained usable after rotation")
	}
	_ = first.Close()
	second, err := dial(secondProfile)
	if err != nil {
		t.Fatal(err)
	}
	if response, err := RoundTripReplicated(ctx, second, request); err != nil || response.Kind != ReplicatedHandshake {
		t.Fatalf("second response=%+v err=%v", response, err)
	}
	_ = second.Close()
	stats := capability.Stats()
	if stats.Generation != 2 || stats.Authenticated != 2 || stats.AuthenticationRejected == 0 {
		t.Fatalf("TLS stats=%+v", stats)
	}
	cancel()
	_ = listener.Close()
	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("authenticated server did not stop")
	}
}

func TestReplicatedGatewayAllowlistRequiresUniqueBinaryNodes(t *testing.T) {
	node := rafttransport.NodeID{1}
	allowed, err := replicatedGatewayAllowlist([]rafttransport.NodeID{node, {2}})
	if err != nil || len(allowed) != 2 {
		t.Fatalf("allowlist = %v, %v", allowed, err)
	}
	for _, input := range [][]rafttransport.NodeID{nil, {{0}}, {node, node}} {
		if _, err := replicatedGatewayAllowlist(input); !errors.Is(err, ErrReplicatedAuthentication) {
			t.Fatalf("input %v error = %v", input, err)
		}
	}
}

func TestReplicatedServerTLSConcurrentSnapshotAndRotate(t *testing.T) {
	authority := newShardTLSAuthority(t)
	serverIdentity := shardPeerIdentity(9, 41)
	firstIdentity := shardPeerIdentity(9, 61)
	secondIdentity := shardPeerIdentity(9, 81)
	serverProfile := authority.profile(t, serverIdentity)
	replacementProfile := authority.profile(t, serverIdentity)
	capability, err := NewReplicatedServerTLS(serverProfile, []rafttransport.NodeID{firstIdentity.Node})
	if err != nil {
		t.Fatal(err)
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if id := capability.LocalIdentity(); id != serverIdentity {
					t.Errorf("LocalIdentity=%+v want %+v", id, serverIdentity)
					return
				}
				profile, gen := capability.snapshot()
				if profile == nil || gen == 0 {
					t.Errorf("invalid snapshot profile=%v gen=%d", profile, gen)
					return
				}
				stats := capability.Stats()
				if stats.Generation == 0 {
					t.Errorf("invalid stats generation=%d", stats.Generation)
					return
				}
			}
		}()
	}
	for i := 0; i < 16; i++ {
		p := replacementProfile
		allowed := []rafttransport.NodeID{secondIdentity.Node}
		if i%2 == 1 {
			p = serverProfile
			allowed = []rafttransport.NodeID{firstIdentity.Node}
		}
		if err := capability.Rotate(p, allowed); err != nil {
			t.Fatal(err)
		}
	}
	stop.Store(true)
	wg.Wait()
	if got := capability.Stats().Generation; got != 17 {
		t.Fatalf("generation=%d want 17", got)
	}
}

func BenchmarkReplicatedServerTLSReadParallel(b *testing.B) {
	authority := newShardTLSAuthority(b)
	serverIdentity := shardPeerIdentity(11, 41)
	gatewayIdentity := shardPeerIdentity(11, 61)
	serverProfile := authority.profile(b, serverIdentity)
	capability, err := NewReplicatedServerTLS(serverProfile, []rafttransport.NodeID{gatewayIdentity.Node})
	if err != nil {
		b.Fatal(err)
	}
	b.Run("LocalIdentity", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if id := capability.LocalIdentity(); id.Node == (rafttransport.NodeID{}) {
					b.Fatal("zero local identity")
				}
			}
		})
	})
	b.Run("Snapshot", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if profile, gen := capability.snapshot(); profile == nil || gen == 0 {
					b.Fatal("empty snapshot")
				}
			}
		})
	})
	b.Run("Stats", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if stats := capability.Stats(); stats.Generation == 0 {
					b.Fatal("zero generation")
				}
			}
		})
	})
}
