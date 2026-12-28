package rafttransport

import (
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

func TestDynamicEnrollmentClonePreservesPublishedTables(t *testing.T) {
	group, node := testGroup(1), testNode(1)
	key := memberKey{group: group, memberID: 1}
	peer := nodeKey{group: group, node: node}
	slot := new(authoritySlot)
	current := (*dynamicEnrollment)(nil).clone()
	current.directoryRevision = 3
	current.nodes.set(key, memberRecord{node: node}, memberKeyHash)
	current.members.set(peer, 1, nodeKeyHash)
	current.authorities.set(group, slot, groupKeyHash)
	current.retiredMembers.set(key, struct{}{}, memberKeyHash)
	current.purgedPhysical.set(node, struct{}{}, nodeIDKeyHash)

	next := current.clone()
	if next.authorities.getOrZero(group, groupKeyHash) != slot || next.directoryRevision != current.directoryRevision {
		t.Fatal("clone lost the publication or its authority slot")
	}
	next.authorities.delete(group, groupKeyHash)
	next.nodes.delete(key, memberKeyHash)
	next.members.delete(peer, nodeKeyHash)
	next.retiredMembers.delete(key, memberKeyHash)
	next.purgedPhysical.delete(node, nodeIDKeyHash)
	if current.authorities.getOrZero(group, groupKeyHash) != slot || current.nodes.getOrZero(key, memberKeyHash).node != node || current.members.getOrZero(peer, nodeKeyHash) != 1 ||
		current.retiredMembers.len() != 1 || current.purgedPhysical.len() != 1 {
		t.Fatal("mutating an unpublished enrollment changed a published table")
	}
}

func TestStaticRegistryRF1RF2RF3(t *testing.T) {
	for _, test := range []struct {
		name     string
		replicas int
	}{{"RF1", 1}, {"RF2", 2}, {"RF3", 3}} {
		t.Run(test.name, func(t *testing.T) {
			replicas := test.replicas
			group := testGroup(byte(replicas))
			members := make([]Member, replicas)
			for i := range members {
				members[i] = Member{
					Group: group, ReplicaSetVersion: 1,
					MemberID: uint64(i + 11), Node: testNode(byte(i + 1)), Role: MemberVoter,
				}
			}
			registry, err := NewStaticRegistry(testNode(1), members, Limits{MaxGroups: 1, MaxMembers: replicas})
			if err != nil {
				t.Fatalf("NewStaticRegistry: %v", err)
			}
			if got := registry.LocalNode(); got != testNode(1) {
				t.Fatalf("LocalNode = %x, want %x", got, testNode(1))
			}
			if got, err := registry.LocalMember(group); err != nil || got != 11 {
				t.Fatalf("LocalMember = %d, %v; want 11, nil", got, err)
			}
			for _, member := range members {
				if got, err := registry.Node(group, member.MemberID); err != nil || got != member.Node {
					t.Fatalf("Node(%d) = %x, %v; want %x, nil", member.MemberID, got, err, member.Node)
				}
				if got, err := registry.Member(group, member.Node); err != nil || got != member.MemberID {
					t.Fatalf("Member(%x) = %d, %v; want %d, nil", member.Node, got, err, member.MemberID)
				}
			}
		})
	}
}

func TestStaticRegistryAcceptsUnsortedMultipleGroups(t *testing.T) {
	group1 := testGroup(1)
	group2 := testGroupInDomain(group1, 2)
	members := []Member{
		{Group: group2, ReplicaSetVersion: 1, MemberID: 22, Node: testNode(2), Role: MemberVoter},
		{Group: group1, ReplicaSetVersion: 1, MemberID: 12, Node: testNode(2), Role: MemberVoter},
		{Group: group2, ReplicaSetVersion: 1, MemberID: 21, Node: testNode(1), Role: MemberVoter},
		{Group: group1, ReplicaSetVersion: 1, MemberID: 11, Node: testNode(1), Role: MemberVoter},
	}
	registry, err := NewStaticRegistry(testNode(1), members, Limits{MaxGroups: 2, MaxMembers: 4})
	if err != nil {
		t.Fatalf("NewStaticRegistry: %v", err)
	}
	if got, err := registry.LocalMember(group1); err != nil || got != 11 {
		t.Fatalf("group 1 local = %d, %v; want 11, nil", got, err)
	}
	if got, err := registry.LocalMember(group2); err != nil || got != 21 {
		t.Fatalf("group 2 local = %d, %v; want 21, nil", got, err)
	}
}

func TestStaticRegistryDynamicGroupPublishesAtomicallyAndRollsBack(t *testing.T) {
	local := testNode(1)
	base := testGroup(1)
	dynamic := testGroupInDomain(base, 2)
	baseMembers := []Member{
		{Group: base, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
		{Group: base, ReplicaSetVersion: 1, MemberID: 2, Node: testNode(2), Role: MemberVoter},
		{Group: base, ReplicaSetVersion: 1, MemberID: 3, Node: testNode(3), Role: MemberVoter},
	}
	registry, err := NewStaticRegistry(local, baseMembers, Limits{MaxGroups: 2, MaxMembers: 6})
	if err != nil {
		t.Fatal(err)
	}
	roster := []Member{
		{Group: dynamic, ReplicaSetVersion: 7, MemberID: 3, Node: testNode(3), Role: MemberVoter},
		{Group: dynamic, ReplicaSetVersion: 7, MemberID: 1, Node: local, Role: MemberVoter},
		{Group: dynamic, ReplicaSetVersion: 7, MemberID: 2, Node: testNode(2), Role: MemberVoter},
	}
	injected := errors.New("install failed")
	if err = registry.InstallGroup(roster, func(publish func()) error {
		if _, lookupErr := registry.LocalMember(dynamic); !errors.Is(lookupErr, ErrGroupNotFound) {
			t.Fatalf("group visible before publish: %v", lookupErr)
		}
		return injected
	}); !errors.Is(err, injected) {
		t.Fatalf("rollback err=%v", err)
	}
	if _, err = registry.LocalMember(dynamic); !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("rolled-back group visible: %v", err)
	}
	if err = registry.InstallGroup(roster, func(publish func()) error {
		publish()
		member, lookupErr := registry.LocalMember(dynamic)
		if lookupErr != nil || member != 1 {
			t.Fatalf("published local member=%d err=%v", member, lookupErr)
		}
		return nil
	}); err != nil {
		t.Fatalf("install: %v", err)
	}
	if version, ok := registry.ReplicaSetVersion(dynamic); !ok || version != 7 {
		t.Fatalf("version=%d ok=%v", version, ok)
	}
	if node, lookupErr := registry.Node(dynamic, 3); lookupErr != nil || node != testNode(3) {
		t.Fatalf("member node=%x err=%v", node, lookupErr)
	}
	if allocations := testing.AllocsPerRun(1000, func() {
		_, _ = registry.LocalMember(dynamic)
		_, _ = registry.Node(dynamic, 2)
		_, _ = registry.Member(dynamic, testNode(3))
		_, _ = registry.Role(dynamic, 1)
		_, _ = registry.ReplicaSetVersion(dynamic)
	}); allocations != 0 {
		t.Fatalf("dynamic hot lookups allocate: %.2f", allocations)
	}
	if err = registry.RemoveGroup(dynamic, func(withdraw func()) error {
		if _, ok := registry.ReplicaSetVersion(dynamic); !ok {
			t.Fatal("group absent before withdrawal")
		}
		withdraw()
		return nil
	}); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, ok := registry.ReplicaSetVersion(dynamic); ok {
		t.Fatal("removed group retained authority")
	}
}

func TestStaticRegistryRequiresOneNonemptyTrustDomain(t *testing.T) {
	limits := Limits{MaxGroups: 2, MaxMembers: 2}
	if _, err := NewStaticRegistry(testNode(1), nil, limits); !errors.Is(err, ErrInvalidGroup) {
		t.Fatalf("empty registry error = %v, want ErrInvalidGroup", err)
	}
	group := testGroup(7)
	member := Member{
		Group: group, ReplicaSetVersion: 1, MemberID: 11,
		Node: testNode(1), Role: MemberVoter,
	}
	registry, err := NewStaticRegistry(testNode(1), []Member{member}, limits)
	if err != nil {
		t.Fatal(err)
	}
	want := TrustDomain{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
	}
	if got := registry.TrustDomain(); got != want {
		t.Fatalf("TrustDomain = %+v, want %+v", got, want)
	}

	for _, coordinate := range []string{"cluster ID", "cluster incarnation"} {
		t.Run(coordinate, func(t *testing.T) {
			other := testGroupInDomain(group, 8)
			if coordinate == "cluster ID" {
				other.ClusterID[0]++
			} else {
				other.ClusterIncarnation[0]++
			}
			_, err := NewStaticRegistry(testNode(1), []Member{
				member,
				{
					Group: other, ReplicaSetVersion: 1, MemberID: 21,
					Node: testNode(1), Role: MemberVoter,
				},
			}, limits)
			if !errors.Is(err, ErrInvalidGroup) {
				t.Fatalf("mixed domain error = %v, want ErrInvalidGroup", err)
			}
		})
	}
}

func TestStaticRegistryValidatesLimitsBeforeMembers(t *testing.T) {
	valid := Limits{MaxGroups: 1, MaxMembers: 1}
	tests := []struct {
		name   string
		limits Limits
	}{
		{name: "zero groups", limits: Limits{MaxMembers: 1}},
		{name: "negative groups", limits: Limits{MaxGroups: -1, MaxMembers: 1}},
		{name: "absolute group bound", limits: Limits{MaxGroups: AbsoluteMaxGroups + 1, MaxMembers: 1}},
		{name: "zero members", limits: Limits{MaxGroups: 1}},
		{name: "negative members", limits: Limits{MaxGroups: 1, MaxMembers: -1}},
		{name: "group product", limits: Limits{MaxGroups: 1, MaxMembers: raftmodel.MaxConfStateMembers + 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewStaticRegistry(NodeID{}, []Member{{}}, test.limits)
			if !errors.Is(err, ErrInvalidLimits) {
				t.Fatalf("error = %v, want ErrInvalidLimits", err)
			}
		})
	}

	tooMany := make([]Member, 2)
	if _, err := NewStaticRegistry(NodeID{}, tooMany, valid); !errors.Is(err, ErrRegistryBound) {
		t.Fatalf("oversize error = %v, want ErrRegistryBound before invalid local node", err)
	}
}

func TestStaticRegistryAcceptsAbsoluteBounds(t *testing.T) {
	if AbsoluteMaxGroups != multiraft.AbsoluteMaxGroups {
		t.Fatalf("transport groups %d differ from Host groups %d", AbsoluteMaxGroups, multiraft.AbsoluteMaxGroups)
	}
	member := Member{Group: testGroup(1), ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter}
	limits := Limits{
		MaxGroups:  AbsoluteMaxGroups,
		MaxMembers: AbsoluteMaxGroups * raftmodel.MaxConfStateMembers,
	}
	if _, err := NewStaticRegistry(testNode(1), []Member{member}, limits); err != nil {
		t.Fatalf("NewStaticRegistry at absolute bounds: %v", err)
	}

	limits.MaxMembers++
	if _, err := NewStaticRegistry(testNode(1), []Member{member}, limits); !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("MaxMembers above absolute bound error = %v, want ErrInvalidLimits", err)
	}
}

func TestStaticRegistryConstructsAndDirectlyLooksUpAbsoluteGroupCount(t *testing.T) {
	members := make([]Member, AbsoluteMaxGroups)
	domain := testGroup(1)
	for index := range members {
		group := testGroupInDomain(domain, index+1)
		members[index] = Member{
			Group: group, ReplicaSetVersion: 1, MemberID: uint64(index + 1),
			Node: testNode(1), Role: MemberVoter,
		}
	}
	registry, err := NewStaticRegistry(testNode(1), members, Limits{
		MaxGroups: AbsoluteMaxGroups, MaxMembers: AbsoluteMaxGroups,
	})
	if err != nil {
		t.Fatalf("NewStaticRegistry: %v", err)
	}
	for _, index := range []int{0, AbsoluteMaxGroups / 2, AbsoluteMaxGroups - 1} {
		if got, err := registry.LocalMember(members[index].Group); err != nil || got != members[index].MemberID {
			t.Fatalf("lookup %d = %d, %v", index, got, err)
		}
	}
}

func TestStaticRegistryEnrollmentDigestIsOrderIndependentAndExcludesDynamicAuthority(t *testing.T) {
	group := testGroup(1)
	members := []Member{
		{Group: group, ReplicaSetVersion: 7, MemberID: 1, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 7, MemberID: 2, Node: testNode(2), Role: MemberLearner},
	}
	open := func(input []Member) [32]byte {
		t.Helper()
		registry, err := NewStaticRegistry(testNode(1), input, Limits{MaxGroups: 1, MaxMembers: 2})
		if err != nil {
			t.Fatalf("NewStaticRegistry: %v", err)
		}
		digest, ok := registry.rosterDigest(group)
		if !ok {
			t.Fatal("roster digest missing")
		}
		return digest
	}
	want := open(members)
	reversed := slices.Clone(members)
	slices.Reverse(reversed)
	if got := open(reversed); got != want {
		t.Fatalf("order changed roster digest: %x != %x", got, want)
	}
	for _, mutate := range []func([]Member){
		func(rows []Member) {
			rows[0].ReplicaSetVersion++
			rows[1].ReplicaSetVersion++
		},
		func(rows []Member) { rows[1].Role = MemberVoter },
	} {
		changed := slices.Clone(members)
		mutate(changed)
		if got := open(changed); got != want {
			t.Fatalf("dynamic authority changed stable enrollment digest: %x", got)
		}
	}
	changed := slices.Clone(members)
	changed[1].Node = testNode(3)
	if got := open(changed); got == want {
		t.Fatalf("stable node mutation did not change enrollment digest: %x", got)
	}
}

func TestStaticRegistryValidatesIdentityCoordinates(t *testing.T) {
	valid := Member{Group: testGroup(1), ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter}
	tests := []struct {
		name   string
		mutate func(*Member)
		want   error
	}{
		{name: "node", mutate: func(member *Member) { member.Node = NodeID{} }, want: ErrInvalidNode},
		{name: "member", mutate: func(member *Member) { member.MemberID = 0 }, want: ErrInvalidMember},
		{name: "local target", mutate: func(member *Member) { member.MemberID = math.MaxUint64 }, want: ErrInvalidMember},
		{name: "local thread", mutate: func(member *Member) { member.MemberID = math.MaxUint64 - 1 }, want: ErrInvalidMember},
		{name: "role", mutate: func(member *Member) { member.Role = 0 }, want: ErrInvalidRole},
		{name: "replica set", mutate: func(member *Member) { member.ReplicaSetVersion = 0 }, want: ErrReplicaSet},
		{name: "cluster", mutate: func(member *Member) { member.Group.ClusterID = [16]byte{} }, want: ErrInvalidGroup},
		{name: "cluster incarnation", mutate: func(member *Member) { member.Group.ClusterIncarnation = [16]byte{} }, want: ErrInvalidGroup},
		{name: "recovery epoch", mutate: func(member *Member) { member.Group.TopologyRecoveryEpoch = 0 }, want: ErrInvalidGroup},
		{name: "shard incarnation", mutate: func(member *Member) { member.Group.ShardIncarnation = [16]byte{} }, want: ErrInvalidGroup},
		{name: "group", mutate: func(member *Member) { member.Group.GroupID = [16]byte{} }, want: ErrInvalidGroup},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			member := valid
			test.mutate(&member)
			_, err := NewStaticRegistry(testNode(1), []Member{member}, Limits{MaxGroups: 1, MaxMembers: 1})
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}

	if _, err := NewStaticRegistry(NodeID{}, []Member{valid}, Limits{MaxGroups: 1, MaxMembers: 1}); !errors.Is(err, ErrInvalidNode) {
		t.Fatalf("zero local error = %v, want ErrInvalidNode", err)
	}
}

func TestStaticRegistryRejectsDuplicateMemberAndNode(t *testing.T) {
	group := testGroup(1)
	tests := []struct {
		name    string
		members []Member
		want    error
	}{
		{
			name: "member",
			members: []Member{
				{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter},
				{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(2), Role: MemberVoter},
			},
			want: ErrDuplicateMember,
		},
		{
			name: "node",
			members: []Member{
				{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter},
				{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: testNode(1), Role: MemberVoter},
			},
			want: ErrDuplicateNode,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewStaticRegistry(testNode(1), test.members, Limits{MaxGroups: 1, MaxMembers: 2})
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestStaticRegistryRejectsMixedReplicaSetVersions(t *testing.T) {
	group := testGroup(1)
	_, err := NewStaticRegistry(testNode(1), []Member{
		{Group: group, ReplicaSetVersion: 7, MemberID: 1, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 8, MemberID: 2, Node: testNode(2), Role: MemberVoter},
	}, Limits{MaxGroups: 1, MaxMembers: 2})
	if !errors.Is(err, ErrReplicaSet) {
		t.Fatalf("mixed version error = %v, want ErrReplicaSet", err)
	}
}

func TestStaticRegistryRequiresLocalMemberInEveryGroup(t *testing.T) {
	group1 := testGroup(1)
	members := []Member{
		{Group: group1, ReplicaSetVersion: 1, MemberID: 11, Node: testNode(1), Role: MemberVoter},
		{Group: testGroupInDomain(group1, 2), ReplicaSetVersion: 1, MemberID: 21, Node: testNode(2), Role: MemberVoter},
	}
	_, err := NewStaticRegistry(testNode(1), members, Limits{MaxGroups: 2, MaxMembers: 2})
	if !errors.Is(err, ErrLocalMember) {
		t.Fatalf("error = %v, want ErrLocalMember", err)
	}
}

func TestStaticRegistryRequiresVoterButAllowsLocalLearner(t *testing.T) {
	group := testGroup(1)
	_, err := NewStaticRegistry(testNode(1), []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberLearner},
	}, Limits{MaxGroups: 1, MaxMembers: 1})
	if !errors.Is(err, ErrInvalidRole) {
		t.Fatalf("all-learner error = %v, want ErrInvalidRole", err)
	}
	if _, err := NewStaticRegistry(testNode(1), []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberLearner},
		{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: testNode(2), Role: MemberVoter},
	}, Limits{MaxGroups: 1, MaxMembers: 2}); err != nil {
		t.Fatalf("local learner with remote voter: %v", err)
	}
}

func TestStaticRegistryEnforcesInputBounds(t *testing.T) {
	group1 := testGroup(1)
	group2 := testGroupInDomain(group1, 2)
	_, err := NewStaticRegistry(testNode(1), []Member{
		{Group: group1, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter},
		{Group: group2, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter},
	}, Limits{MaxGroups: 1, MaxMembers: 2})
	if !errors.Is(err, ErrRegistryBound) {
		t.Fatalf("group bound error = %v, want ErrRegistryBound", err)
	}

	members := make([]Member, raftmodel.MaxConfStateMembers+1)
	for i := range members {
		members[i] = Member{Group: group1, ReplicaSetVersion: 1, MemberID: uint64(i + 1), Node: testNode16(i + 1), Role: MemberVoter}
	}
	_, err = NewStaticRegistry(testNode16(1), members, Limits{MaxGroups: 2, MaxMembers: len(members)})
	if !errors.Is(err, ErrRegistryBound) {
		t.Fatalf("per-group bound error = %v, want ErrRegistryBound", err)
	}
}

func TestStaticRegistryDefensivelyCopiesMembers(t *testing.T) {
	group := testGroup(1)
	members := []Member{{Group: group, ReplicaSetVersion: 1, MemberID: 7, Node: testNode(1), Role: MemberVoter}}
	registry, err := NewStaticRegistry(testNode(1), members, Limits{MaxGroups: 1, MaxMembers: 1})
	if err != nil {
		t.Fatalf("NewStaticRegistry: %v", err)
	}
	members[0] = Member{}
	if got, err := registry.Node(group, 7); err != nil || got != testNode(1) {
		t.Fatalf("Node after input mutation = %x, %v; want %x, nil", got, err, testNode(1))
	}
}

func TestStaticRegistryLookupErrors(t *testing.T) {
	group := testGroup(1)
	registry, err := NewStaticRegistry(testNode(1), []Member{{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter}}, Limits{MaxGroups: 1, MaxMembers: 1})
	if err != nil {
		t.Fatalf("NewStaticRegistry: %v", err)
	}
	if _, err := registry.LocalMember(testGroup(2)); !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("LocalMember error = %v, want ErrGroupNotFound", err)
	}
	if _, err := registry.Node(group, 2); !errors.Is(err, ErrMemberNotFound) {
		t.Fatalf("Node error = %v, want ErrMemberNotFound", err)
	}
	if _, err := registry.Member(group, testNode(2)); !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("Member error = %v, want ErrNodeNotFound", err)
	}
}

func TestStaticRegistryLookupsAllocateNothing(t *testing.T) {
	group := testGroup(1)
	node := testNode(1)
	registry, err := NewStaticRegistry(node, []Member{{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: node, Role: MemberVoter}}, Limits{MaxGroups: 1, MaxMembers: 1})
	if err != nil {
		t.Fatalf("NewStaticRegistry: %v", err)
	}
	if got := testing.AllocsPerRun(1000, func() {
		_, _ = registry.LocalMember(group)
		_, _ = registry.Node(group, 1)
		_, _ = registry.Member(group, node)
	}); got != 0 {
		t.Fatalf("lookup allocations = %v, want 0", got)
	}
}

func testGroup(seed byte) raftmember.GroupKey {
	return raftmember.GroupKey{
		ClusterID:             [16]byte{seed, 1},
		ClusterIncarnation:    [16]byte{seed, 2},
		TopologyRecoveryEpoch: uint64(seed),
		ShardIncarnation:      [16]byte{seed, 3},
		GroupID:               [16]byte{seed, 4},
	}
}

func testNode(seed byte) NodeID { return NodeID{seed} }

func TestAcceptsEnrollmentRosterDigestForExactPredeclaredTarget(t *testing.T) {
	group := testGroup(250)
	serving := []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: testNode(2), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 3, Node: testNode(3), Role: MemberVoter},
	}
	predeclared := append(append([]Member(nil), serving...), Member{
		Group: group, ReplicaSetVersion: 1, MemberID: 4, Node: testNode(4), Role: MemberEnrolled,
	})
	registry, err := NewStaticRegistry(testNode(1), predeclared, Limits{MaxGroups: 1, MaxMembers: 4, MaxPeers: 4})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := StableRosterDigest(serving)
	if err != nil {
		t.Fatal(err)
	}
	if !registry.AcceptsEnrollmentRosterDigest(group, digest, 4, testNode(4), [3]uint64{1, 2, 3}) {
		t.Fatal("exact three-voter roster was rejected for matching predeclared target")
	}
	if registry.AcceptsEnrollmentRosterDigest(group, digest, 4, testNode(9), [3]uint64{1, 2, 3}) ||
		registry.AcceptsEnrollmentRosterDigest(group, digest, 5, testNode(4), [3]uint64{1, 2, 3}) ||
		registry.AcceptsEnrollmentRosterDigest(group, digest, 4, testNode(4), [3]uint64{1, 2, 9}) {
		t.Fatal("foreign target or initial voter set was accepted")
	}
	extra := append(append([]Member(nil), predeclared...), Member{
		Group: group, ReplicaSetVersion: 1, MemberID: 5, Node: testNode(5), Role: MemberEnrolled,
	})
	withExtra, err := NewStaticRegistry(testNode(1), extra, Limits{MaxGroups: 1, MaxMembers: 5, MaxPeers: 5})
	if err != nil {
		t.Fatal(err)
	}
	if withExtra.AcceptsEnrollmentRosterDigest(group, digest, 4, testNode(4), [3]uint64{1, 2, 3}) {
		t.Fatal("predeclared roster with unrelated member was accepted")
	}
}

func testPeerIdentity(registry *StaticRegistry, node NodeID) PeerIdentity {
	return PeerIdentity{TrustDomain: registry.TrustDomain(), Node: node}
}

func testNode16(seed int) NodeID {
	return NodeID{byte(seed), byte(seed >> 8)}
}

func testGroup16(seed int) raftmember.GroupKey {
	group := testGroup(byte(seed))
	group.ClusterID[2] = byte(seed >> 8)
	group.ClusterIncarnation[2] = byte(seed >> 8)
	group.ShardIncarnation[2] = byte(seed >> 8)
	group.GroupID[2] = byte(seed >> 8)
	group.TopologyRecoveryEpoch = uint64(seed)
	return group
}

func testGroupInDomain(domain raftmember.GroupKey, seed int) raftmember.GroupKey {
	group := testGroup16(seed)
	group.ClusterID = domain.ClusterID
	group.ClusterIncarnation = domain.ClusterIncarnation
	return group
}

func BenchmarkTransportRegistryLookupParallel(b *testing.B) {
	const groupCount = 64
	domain := testGroup(1)
	local := testNode(1)
	peer2 := testNode(2)
	peer3 := testNode(3)
	members := make([]Member, 0, groupCount*3)
	groups := make([]raftmember.GroupKey, groupCount)
	for i := 0; i < groupCount; i++ {
		g := testGroupInDomain(domain, i+1)
		groups[i] = g
		members = append(members,
			Member{Group: g, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
			Member{Group: g, ReplicaSetVersion: 1, MemberID: 2, Node: peer2, Role: MemberVoter},
			Member{Group: g, ReplicaSetVersion: 1, MemberID: 3, Node: peer3, Role: MemberVoter},
		)
	}
	registry, err := NewStaticRegistry(local, members, Limits{MaxGroups: 128, MaxMembers: 512})
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Node", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			idx := 0
			for pb.Next() {
				if _, err := registry.Node(groups[idx&63], 2); err != nil {
					b.Fatal(err)
				}
				idx++
			}
		})
	})
	b.Run("Member", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			idx := 0
			for pb.Next() {
				if _, err := registry.Member(groups[idx&63], peer2); err != nil {
					b.Fatal(err)
				}
				idx++
			}
		})
	})
	b.Run("PhysicalPeer", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := registry.PhysicalPeer(peer2); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
	b.Run("Role", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			idx := 0
			for pb.Next() {
				if _, err := registry.Role(groups[idx&63], 2); err != nil {
					b.Fatal(err)
				}
				idx++
			}
		})
	})
}

func TestStaticRegistryConcurrentCOWReadWrite(t *testing.T) {
	domain := testGroup(1)
	local := testNode(1)
	peer2 := testNode(2)
	peer3 := testNode(3)
	staticGroup := testGroupInDomain(domain, 1)
	members := []Member{
		{Group: staticGroup, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
		{Group: staticGroup, ReplicaSetVersion: 1, MemberID: 2, Node: peer2, Role: MemberVoter},
		{Group: staticGroup, ReplicaSetVersion: 1, MemberID: 3, Node: peer3, Role: MemberVoter},
	}
	registry, err := NewStaticRegistry(local, members, Limits{MaxGroups: 16, MaxMembers: 64})
	if err != nil {
		t.Fatal(err)
	}
	staticDigest, ok := registry.RosterDigest(staticGroup)
	if !ok {
		t.Fatal("missing static roster digest")
	}
	churnGroup := testGroupInDomain(domain, 9)

	var stop atomic.Bool
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if id, err := registry.LocalMember(staticGroup); err != nil || id != 1 {
					t.Errorf("LocalMember(static) = (%d, %v)", id, err)
					return
				}
				if node, err := registry.Node(staticGroup, 2); err != nil || node != peer2 {
					t.Errorf("Node(static, 2) = (%x, %v)", node, err)
					return
				}
				if memberID, err := registry.Member(staticGroup, peer2); err != nil || memberID != 2 {
					t.Errorf("Member(static, peer2) = (%d, %v)", memberID, err)
					return
				}
				if _, err := registry.PhysicalPeer(peer2); err != nil {
					t.Errorf("PhysicalPeer(peer2) = %v", err)
					return
				}
				if role, err := registry.Role(staticGroup, 2); err != nil || role != MemberVoter {
					t.Errorf("Role(static, 2) = (%v, %v)", role, err)
					return
				}
				if !registry.AcceptsRosterDigest(staticGroup, staticDigest) {
					t.Errorf("AcceptsRosterDigest(static) = false")
					return
				}
				if registry.PeerDirectoryDigest() == ([sha256.Size]byte{}) {
					t.Errorf("zero PeerDirectoryDigest")
					return
				}
				_ = registry.PeerDirectoryRevision()
				// Also probe the churned group concurrently with InstallGroup/RemoveGroup.
				_, _ = registry.LocalMember(churnGroup)
				_, _ = registry.Node(churnGroup, 1)
				_, _ = registry.Node(churnGroup, 2)
				_, _ = registry.Member(churnGroup, peer2)
				_, _ = registry.Role(churnGroup, 1)
				_ = registry.AcceptsRosterDigest(churnGroup, staticDigest)
			}
		}()
	}

	allow := EnrollmentVerifierFunc(allowEnrollment)
	for round := 0; round < 16; round++ {
		churnMembers := []Member{
			{Group: churnGroup, ReplicaSetVersion: 1, MemberID: 1, Node: local, Role: MemberVoter},
			{Group: churnGroup, ReplicaSetVersion: 1, MemberID: 2, Node: peer2},
		}
		if err := registry.InstallGroup(churnMembers, func(publish func()) error { publish(); return nil }); err != nil {
			t.Fatalf("round %d InstallGroup: %v", round, err)
		}
		roster, ok := registry.RosterDigest(churnGroup)
		if !ok {
			t.Fatalf("round %d missing churnGroup roster digest", round)
		}
		intent := dynamicPeerIntent(registry, peer2, byte(round+10), churnGroup, 2, roster)
		if err := registry.EnrollMember(intent, allow); err != nil {
			t.Fatalf("round %d EnrollMember: %v", round, err)
		}
		if err := registry.RetireMember(MemberRetirementProof{
			Group:             churnGroup,
			MemberID:          2,
			Node:              peer2,
			AuthorityVersion:  1,
			RosterDigest:      roster,
			DirectoryRevision: registry.PeerDirectoryRevision(),
		}); err != nil {
			t.Fatalf("round %d RetireMember: %v", round, err)
		}
		if _, err := registry.Node(churnGroup, 2); !errors.Is(err, ErrMemberNotFound) {
			t.Fatalf("round %d retired node still visible: %v", round, err)
		}
		if _, err := registry.Member(churnGroup, peer2); !errors.Is(err, ErrNodeNotFound) {
			t.Fatalf("round %d retired member still visible: %v", round, err)
		}
		if err := registry.RemoveGroup(churnGroup, func(withdraw func()) error { withdraw(); return nil }); err != nil {
			t.Fatalf("round %d RemoveGroup: %v", round, err)
		}
	}
	stop.Store(true)
	wg.Wait()
}
