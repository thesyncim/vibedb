package rafttransport

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

func dynamicPeerIntent(
	registry *StaticRegistry,
	peer NodeID,
	digest byte,
	group raftmember.GroupKey,
	memberID uint64,
	roster [sha256.Size]byte,
) EnrollmentIntent {
	intent := EnrollmentIntent{
		Digest: sha256.Sum256([]byte{digest}),
		Domain: registry.TrustDomain(),
		Peer: PhysicalPeer{
			NodeID:           peer,
			TrustDomain:      registry.TrustDomain(),
			Incarnation:      1,
			Revision:         1,
			ServiceKeyDigest: sha256.Sum256(append([]byte("test-service-key/"), peer[:]...)),
			Endpoint:         "127.0.0.1:25001",
			State:            PeerEnrolled,
		},
		DirectoryRevision: registry.PeerDirectoryRevision(),
	}
	if group != (raftmember.GroupKey{}) {
		intent.Group = group
		intent.Member = Member{
			Group:             group,
			ReplicaSetVersion: 1,
			MemberID:          memberID,
			Node:              peer,
			Role:              MemberEnrolled,
		}
		intent.ExpectedRosterDigest = roster
	}
	return intent
}

func allowEnrollment(EnrollmentIntent) error { return nil }

func TestInstallGroupRestoresExactGrantInOnePublication(t *testing.T) {
	group := testGroup(208)
	local := testNode(4)
	grant := replacementTestGrant(group, 1, 4, local, [3]uint64{1, 2, 3})
	for _, scenario := range []string{"restore", "wrong target", "wrong roster", "wrong authority"} {
		t.Run(scenario, func(t *testing.T) {
			registry, err := NewEmptyRegistry(local, TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation},
				Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4})
			if err != nil {
				t.Fatal(err)
			}
			members := []Member{{Group: group, ReplicaSetVersion: 2, MemberID: 4, Node: local, Role: MemberLearner}}
			for id := byte(1); id <= 3; id++ {
				peer := testNode(id)
				if err := registry.EnrollPeer(dynamicPeerIntent(registry, peer, id, raftmember.GroupKey{}, 0, [32]byte{}), EnrollmentVerifierFunc(allowEnrollment)); err != nil {
					t.Fatal(err)
				}
				members = append(members, Member{Group: group, ReplicaSetVersion: 2, MemberID: uint64(id), Node: peer, Role: MemberVoter})
			}
			candidate := grant
			switch scenario {
			case "wrong target":
				candidate.TargetNode[0]++
			case "wrong roster":
				candidate.InitialRosterDigest[0]++
			case "wrong authority":
				members[1].Role = MemberLearner
			}
			called := false
			err = registry.InstallGroupWithTransitionGrant(members, candidate, func(publish func()) error {
				called = true
				if _, _, err := registry.CurrentTransitionGrant(group); !errors.Is(err, ErrGroupNotFound) {
					t.Fatalf("unpublished grant visible: %v", err)
				}
				publish()
				if got, found, err := registry.CurrentTransitionGrant(group); err != nil || !found || got != grant {
					t.Fatalf("group published without exact grant: found=%t err=%v", found, err)
				}
				return nil
			})
			if scenario == "restore" {
				if err != nil || !called {
					t.Fatalf("atomic restore failed: called=%t err=%v", called, err)
				}
			} else if !errors.Is(err, ErrReplicaSet) || called {
				t.Fatalf("invalid grant reached publication: called=%t err=%v", called, err)
			}
		})
	}
}

func TestEnrollExistingMemberCertifiesBothRegistryStoragePaths(t *testing.T) {
	for _, dynamicGroup := range []bool{false, true} {
		name := "bootstrap"
		if dynamicGroup {
			name = "installed"
		}
		t.Run(name, func(t *testing.T) {
			group := testGroup(207)
			domain := TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
			local, remote := testNode(1), testNode(2)
			members := []Member{
				{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
				{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: remote, Role: MemberEnrolled},
			}
			limits := Limits{MaxGroups: 1, MaxMembers: 2, MaxPeers: 2}
			var registry *StaticRegistry
			var err error
			if dynamicGroup {
				registry, err = NewEmptyRegistry(local, domain, limits)
				if err != nil {
					t.Fatal(err)
				}
				peerIntent := dynamicPeerIntent(registry, remote, 1, raftmember.GroupKey{}, 0, [sha256.Size]byte{})
				if err := registry.EnrollPeer(peerIntent, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
					t.Fatal(err)
				}
				err = registry.InstallGroup(members, func(publish func()) error { publish(); return nil })
			} else {
				registry, err = NewStaticRegistry(local, members, limits)
			}
			if err != nil {
				t.Fatal(err)
			}
			roster, _ := registry.RosterDigest(group)
			intent := dynamicPeerIntent(registry, remote, 2, group, 2, roster)
			beforeRevision := registry.PeerDirectoryRevision()
			if err := registry.EnrollMember(intent, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
				t.Fatalf("certify existing member: %v", err)
			}
			if registry.PeerDirectoryRevision() != beforeRevision+1 {
				t.Fatal("certification did not advance directory revision")
			}
			if got, want := registry.PeerDirectoryDigest(), physicalPeerDigest(registry.mergedPhysical(registry.dynamic.Load())); got != want {
				t.Fatalf("directory digest does not describe the certified records: got %x want %x", got, want)
			}
			if got := registry.effectiveMemberCount(registry.dynamic.Load()); got != 2 {
				t.Fatalf("certification changed member count: %d", got)
			}
			if err := registry.EnrollMember(intent, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
				t.Fatalf("certification replay: %v", err)
			}
			if registry.PeerDirectoryRevision() != beforeRevision+1 {
				t.Fatal("idempotent certification advanced directory revision")
			}
		})
	}
}

func TestPhysicalPeerBindingUsesExactLeafKeyDigest(t *testing.T) {
	group := testGroup(205)
	domain := TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	local, remote := testNode(1), testNode(2)
	localKey := sha256.Sum256([]byte("local-leaf-spki"))
	remoteKey := sha256.Sum256([]byte("remote-leaf-spki"))
	registry, err := NewStaticRegistryWithDirectory(
		local,
		[]Member{
			{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
			{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: remote, Role: MemberVoter},
		},
		[]PhysicalPeer{
			{NodeID: local, TrustDomain: domain, Incarnation: 7, Revision: 9,
				ServiceKeyDigest: localKey, State: PeerEnrolled},
			{NodeID: remote, TrustDomain: domain, Incarnation: 4, Revision: 8,
				ServiceKeyDigest: remoteKey, State: PeerEnrolled},
		},
		12,
		Limits{MaxGroups: 1, MaxMembers: 2, MaxPeers: 2},
	)
	if err != nil {
		t.Fatal(err)
	}
	identity := PeerIdentity{TrustDomain: domain, Node: remote}
	if err := registry.VerifyPeerBinding(identity, remoteKey); err != nil {
		t.Fatalf("exact key rejected: %v", err)
	}
	if err := registry.VerifyPeerBinding(identity, sha256.Sum256([]byte("rotated-leaf-spki"))); !errors.Is(err, ErrPeerKeyMismatch) {
		t.Fatalf("rotated key error = %v, want ErrPeerKeyMismatch", err)
	}
	if err := registry.VerifyPeerBinding(identity, [sha256.Size]byte{}); !errors.Is(err, ErrPeerKeyMismatch) {
		t.Fatalf("missing key error = %v, want ErrPeerKeyMismatch", err)
	}
}

func TestNewEmptyRegistryEnrollsPeerBeforeDynamicGroupInstall(t *testing.T) {
	group := testGroup(201)
	domain := TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	local, remote := testNode(1), testNode(2)
	registry, err := NewEmptyRegistry(local, domain, Limits{
		MaxGroups: 2, MaxMembers: 4, MaxPeers: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	roster := []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: remote, Role: MemberVoter},
	}
	if err := registry.InstallGroup(roster, func(func()) error { return nil }); !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("un-enrolled group install error = %v, want ErrNodeNotFound", err)
	}
	intent := dynamicPeerIntent(registry, remote, 1, raftmember.GroupKey{}, 0, [sha256.Size]byte{})
	if err := registry.EnrollPeer(intent, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("EnrollPeer: %v", err)
	}
	if !registry.IsPeerEnrolled(remote) {
		t.Fatal("enrolled peer is not active")
	}
	if got := len(registry.PeerDirectory()); got != 2 {
		t.Fatalf("directory size = %d, want 2", got)
	}
	if err := registry.InstallGroup(roster, func(publish func()) error {
		publish()
		return nil
	}); err != nil {
		t.Fatalf("dynamic group install after enrollment: %v", err)
	}
	if member, err := registry.LocalMember(group); err != nil || member != 1 {
		t.Fatalf("LocalMember = %d, %v", member, err)
	}
}

func TestEnrollPeerRefreshesMonotonicDirectoryRevisionWithoutRotatingGrant(t *testing.T) {
	group := testGroup(200)
	domain := TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	local, remote := testNode(1), testNode(2)
	registry, err := NewEmptyRegistry(local, domain, Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4})
	if err != nil {
		t.Fatal(err)
	}
	first := dynamicPeerIntent(registry, remote, 1, raftmember.GroupKey{}, 0, [32]byte{})
	if err := registry.EnrollPeer(first, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("initial physical enrollment: %v", err)
	}
	prior, err := registry.PhysicalPeer(remote)
	if err != nil {
		t.Fatal(err)
	}
	updated := dynamicPeerIntent(registry, remote, 2, raftmember.GroupKey{}, 0, [32]byte{})
	updated.Peer.Revision = prior.Revision + 1
	updated.DirectoryRevision = registry.PeerDirectoryRevision()
	if err := registry.EnrollPeer(updated, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("monotonic physical revision refresh: %v", err)
	}
	refreshed, err := registry.PhysicalPeer(remote)
	if err != nil || refreshed.Revision != updated.Peer.Revision ||
		refreshed.EnrollmentDigest != prior.EnrollmentDigest {
		t.Fatalf("refreshed physical peer=%+v err=%v", refreshed, err)
	}
	// Lost ACK / cold receipt replay keeps the newer directory cut intact.
	revision := registry.PeerDirectoryRevision()
	if err := registry.EnrollPeer(first, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("exact prior enrollment proof replay: %v", err)
	}
	if current, err := registry.PhysicalPeer(remote); err != nil || current != refreshed || registry.PeerDirectoryRevision() != revision {
		t.Fatalf("replay changed current physical cut: %+v, %v", current, err)
	}
	if err := registry.EnrollPeer(first, EnrollmentVerifierFunc(func(EnrollmentIntent) error { return ErrPeerUnauthorized })); !errors.Is(err, ErrPeerUnauthorized) {
		t.Fatalf("replay skipped committed proof verification: %v", err)
	}

	stale := updated
	stale.Peer.Revision = prior.Revision
	stale.DirectoryRevision = registry.PeerDirectoryRevision()
	if err := registry.EnrollPeer(stale, EnrollmentVerifierFunc(allowEnrollment)); !errors.Is(err, ErrPeerConflict) {
		t.Fatalf("stale physical revision error=%v, want ErrPeerConflict", err)
	}
	changedEndpoint := updated
	changedEndpoint.Peer.Endpoint = "127.0.0.1:25999"
	changedEndpoint.DirectoryRevision = registry.PeerDirectoryRevision()
	if err := registry.EnrollPeer(changedEndpoint, EnrollmentVerifierFunc(allowEnrollment)); !errors.Is(err, ErrPeerConflict) {
		t.Fatalf("changed physical endpoint error=%v, want ErrPeerConflict", err)
	}
}

func TestEnrollmentDoesNotFenceCurrentMemberReplication(t *testing.T) {
	group := testGroup(202)
	members := []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: testNode(2), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 3, Node: testNode(3), Role: MemberVoter},
	}
	newRegistry := func(local NodeID) *StaticRegistry {
		registry, err := NewStaticRegistry(local, members, Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4})
		if err != nil {
			t.Fatal(err)
		}
		return registry
	}
	sender, receiver := newRegistry(testNode(1)), newRegistry(testNode(2))
	oldDigest, ok := sender.rosterDigest(group)
	if !ok {
		t.Fatal("missing initial roster digest")
	}
	target := testNode(4)
	senderIntent := dynamicPeerIntent(sender, target, 4, group, 4, oldDigest)
	receiverIntent := dynamicPeerIntent(receiver, target, 4, group, 4, oldDigest)
	if err := sender.EnrollMember(senderIntent, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("sender EnrollMember: %v", err)
	}
	if _, err := sender.Role(group, 4); !errors.Is(err, ErrMemberNotFound) {
		t.Fatalf("target role after enrollment error = %v, want ErrMemberNotFound", err)
	}
	message := frameTestMessage(pb.MsgHeartbeat, 1, 2)
	frame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: 1, To: 2, Message: message,
	})
	if err != nil {
		t.Fatalf("updated sender encoded old-member traffic: %v", err)
	}
	header, _, err := parseFrame(frame)
	if err != nil || header.roster != ([32]byte{}) {
		t.Fatalf("updated sender roster = %x, parse error %v; want legacy %x", header.roster, err, oldDigest)
	}
	if _, err := receiver.DecodeInbound(testPeerIdentity(receiver, testNode(1)), frame); err != nil {
		t.Fatalf("old receiver rejected staggered old-digest traffic: %v", err)
	}
	if err := receiver.EnrollMember(receiverIntent, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("receiver EnrollMember: %v", err)
	}
	if _, err := receiver.DecodeInbound(testPeerIdentity(receiver, testNode(1)), frame); err != nil {
		t.Fatalf("updated receiver rejected queued old-digest traffic: %v", err)
	}
	if _, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: 1, To: 4, Message: frameTestMessage(pb.MsgHeartbeat, 1, 4),
	}); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("ungranted target traffic error = %v, want ErrUnauthorized", err)
	}
}

func replacementTestGrant(
	group raftmember.GroupKey,
	source, target uint64,
	targetNode NodeID,
	initial [3]uint64,
) membershipgrant.Grant {
	grant := membershipgrant.Grant{
		Group: group, TransitionID: [16]byte{byte(target)}, MetadataEpoch: 7,
		CatalogGeneration: 9, InitialReplicaSetVersion: 1,
		InitialVoters: initial, InitialDescriptorDigest: [32]byte{2},
		SourceMember: source, TargetMember: target, TargetNode: [16]byte(targetNode),
	}
	var roster [3]membershipgrant.RosterMember
	for index, memberID := range initial {
		roster[index] = membershipgrant.RosterMember{
			Member: memberID, Node: [16]byte(testNode(byte(memberID))),
		}
	}
	grant.InitialRosterDigest = membershipgrant.CertifiedRosterDigest(group, 1, roster)
	return grant
}

func TestEmptyTransportEnrollsAndRetiresBoundedPeer(t *testing.T) {
	group := testGroup(203)
	registry, err := NewEmptyRegistry(testNode(1), TrustDomain{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
	}, Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4})
	if err != nil {
		t.Fatal(err)
	}
	options := OrdinaryTransportOptions{
		BootIncarnation: testBootIncarnation,
		Registry:        registry,
		Dialer: ordinaryDialFunc(func(ctx context.Context, _ NodeID) (PeerConnection, error) {
			select {
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			default:
				return nil, io.ErrClosedPipe
			}
		}),
		Queue:    QueueLimits{PerPeerFrames: 4, PerPeerBytes: 1 << 16, GlobalFrames: 8, GlobalBytes: 1 << 17},
		Coalesce: CoalesceLimits{MaxFrames: 2, MaxBytes: 1 << 16, RetainedBytes: DefaultRetainedFrameBytes},
		Wait:     WaitWithTimer, Backoff: func(uint32) time.Duration { return time.Millisecond },
		MaxReconnectDelay: time.Second,
		WriteDeadline:     func() time.Time { return time.Now().Add(time.Second) },
	}
	transport, err := NewOrdinaryTransport(options)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- transport.Run(ctx) }()
	transportTestEventually(t, transport.Running)
	remote := testNode(2)
	intent := dynamicPeerIntent(registry, remote, 2, raftmember.GroupKey{}, 0, [sha256.Size]byte{})
	// Enrollment normalizes physical identity without reserving an outbound
	// queue before a group authorizes replication.
	intent.Peer.Node, intent.Peer.NodeID = intent.Peer.NodeID, NodeID{}
	intent.Peer.State, intent.Peer.TrustDomain = 0, TrustDomain{}
	if err := transport.EnrollPeer(intent, EnrollmentVerifierFunc(allowEnrollment)); err != nil {
		t.Fatalf("transport EnrollPeer: %v", err)
	}
	if _, err := transport.Stats(remote); !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("enrollment allocated an idle queue: %v", err)
	}
	var retired []NodeID
	registry.OnPeerRetired(func(node NodeID) { retired = append(retired, node) })
	peerRecord, err := registry.PhysicalPeer(remote)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.RetirePhysicalPeer(PeerRetirementProof{
		NodeID: remote, Incarnation: peerRecord.Incarnation, Revision: peerRecord.Revision,
		DirectoryRevision: registry.PeerDirectoryRevision(),
		DirectoryDigest:   registry.PeerDirectoryDigest(),
	}); err != nil {
		t.Fatalf("RetirePhysicalPeer: %v", err)
	}
	if len(retired) != 1 || retired[0] != remote {
		t.Fatalf("retirement hook saw %v, want exactly %v", retired, remote)
	}
	if _, err := transport.Stats(remote); !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("Stats after retirement = %v, want ErrNodeNotFound", err)
	}
	if peer, err := registry.PhysicalPeer(remote); err != nil || peer.State != PeerRetired {
		t.Fatalf("retired peer = %+v, %v", peer, err)
	}
	cancel()
	_ = transport.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("empty transport did not stop")
	}
}
