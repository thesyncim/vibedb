package raftservice

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func ownershipQuiesceFixture(t *testing.T) (*Owner, *ownershipRetryHost, ServingFence, []byte) {
	t.Helper()
	group := peerServerTestGroup()
	fence := ServingFence{Group: group, AllocationGeneration: 3,
		Command: CommandFence{ReplicaSetVersion: 7, ActivePolicyGeneration: 5,
			ProtectionEpoch: 6, OwnershipEpoch: 8, SchemaGeneration: 9,
			RelationManifestDigest: [32]byte{4}, RoutingVersion: 10, RouteGeneration: 11},
		MemberID: 2, StoreID: [16]byte{3}, NodeIncarnation: 4, Term: 12}
	binding := replicatedstate.Binding{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch, Distribution: "d", Shard: "s",
		OwnedRange:           distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		AllocationGeneration: fence.AllocationGeneration, ShardIncarnation: group.ShardIncarnation,
		GroupID: group.GroupID, ActivePolicyGeneration: fence.Command.ActivePolicyGeneration,
		ProtectionEpoch: fence.Command.ProtectionEpoch, OwnershipEpoch: fence.Command.OwnershipEpoch,
		SchemaGeneration: fence.Command.SchemaGeneration, RoutingVersion: fence.Command.RoutingVersion,
		RouteGeneration: fence.Command.RouteGeneration}
	command, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: binding, ExpectedReplicaSetVersion: fence.Command.ReplicaSetVersion,
		SourceMember: 1, TargetMember: 2, ToOwnershipEpoch: 9,
		ToRoutingVersion: 11, ToRouteGeneration: 12, ToOwnedRange: binding.OwnedRange})
	if err != nil {
		t.Fatal(err)
	}
	host := &ownershipRetryHost{retirementHost: retirementHost{
		state:  replicatedstate.State{ReplicaSetVersion: fence.Command.ReplicaSetVersion},
		status: raftmember.RuntimeStatus{MemberID: fence.MemberID, LeaderID: fence.MemberID, Term: fence.Term},
	}}
	member := ownerMember{identity: raftmember.RuntimeIdentity{
		Group: group, AllocationGeneration: fence.AllocationGeneration,
		MemberID: fence.MemberID, StoreID: fence.StoreID, NodeIncarnation: fence.NodeIncarnation,
	}, command: fence.Command}
	return &Owner{host: host, members: ownerMembersWith(group, member)}, host, fence, command
}

func refuse(host *ownershipRetryHost, command []byte, applied uint64) {
	host.state.TransitionRefusal = replicatedstate.TransitionRefusal{
		Applied: applied, Reason: replicatedstate.TransitionRefusedActiveTransactions,
		Digest: replicatedstate.TransitionCommandDigest(command),
	}
}

// A same-term retry of an accepted ownership proposal stays out of the log
// only while that proposal can still apply. Once the group durably refused
// the exact bytes, the retry proposes again instead of waiting forever.
func TestOwnershipRetryReproposesAfterDurableRefusal(t *testing.T) {
	owner, host, fence, command := ownershipQuiesceFixture(t)
	if err := owner.applyOwnershipTransition(fence, command, true); err != nil || host.proposals != 1 {
		t.Fatalf("first proposal = %v, proposals=%d", err, host.proposals)
	}
	if err := owner.applyOwnershipTransition(fence, command, true); err != nil || host.proposals != 1 {
		t.Fatalf("in-flight retry = %v, proposals=%d", err, host.proposals)
	}
	refuse(host, command, 5)
	if err := owner.applyOwnershipTransition(fence, command, true); err != nil || host.proposals != 2 {
		t.Fatalf("retry after refusal = %v, proposals=%d, want a new proposal", err, host.proposals)
	}
	// The second copy was proposed above the refusal's index: the old
	// refusal record cannot settle it.
	host.state.Applied = 5
	owner.members.put(fence.Group, func() ownerMember {
		member, _ := owner.members.get(fence.Group)
		member.ownershipProposal.applied = 5
		return member
	}())
	if err := owner.applyOwnershipTransition(fence, command, true); err != nil || host.proposals != 2 {
		t.Fatalf("retry of the new copy = %v, proposals=%d", err, host.proposals)
	}
}

func TestOwnershipQuiesceLatchReleasedWhenNoProposalBacksIt(t *testing.T) {
	t.Run("cancelled before admission", func(t *testing.T) {
		owner, _, fence, _ := ownershipQuiesceFixture(t)
		member, _ := owner.members.get(fence.Group)
		member.state, member.quiescedTerm = memberProposalQuiesced, fence.Term
		owner.members.put(fence.Group, member)
		owner.releaseOwnershipQuiesce(fence)
		if got := func() ownerMemberState { m, _ := owner.members.get(fence.Group); return m.state }(); got != memberServing {
			t.Fatalf("latch after cancelled drain = %d, want serving", got)
		}
	})
	t.Run("in-flight proposal keeps the latch", func(t *testing.T) {
		owner, _, fence, command := ownershipQuiesceFixture(t)
		if err := owner.applyOwnershipTransition(fence, command, true); err != nil {
			t.Fatal(err)
		}
		owner.releaseOwnershipQuiesce(fence)
		if got := func() ownerMemberState { m, _ := owner.members.get(fence.Group); return m.state }(); got != memberProposalQuiesced {
			t.Fatalf("latch with in-flight proposal = %d, want quiesced", got)
		}
	})
	t.Run("refused proposal releases the latch", func(t *testing.T) {
		owner, host, fence, command := ownershipQuiesceFixture(t)
		if err := owner.applyOwnershipTransition(fence, command, true); err != nil {
			t.Fatal(err)
		}
		refuse(host, command, 9)
		owner.releaseOwnershipQuiesce(fence)
		member, _ := owner.members.get(fence.Group)
		if member.state != memberServing || member.ownershipProposal != nil {
			t.Fatalf("latch after refusal = %d pending=%v", member.state, member.ownershipProposal)
		}
	})
	t.Run("leadership moved", func(t *testing.T) {
		owner, host, fence, command := ownershipQuiesceFixture(t)
		if err := owner.applyOwnershipTransition(fence, command, true); err != nil {
			t.Fatal(err)
		}
		member, _ := owner.members.get(fence.Group)
		if owner.ownershipQuiesceSuperseded(fence.Group, &member) {
			t.Fatal("live latch reported superseded")
		}
		host.status.Term++
		if !owner.ownershipQuiesceSuperseded(fence.Group, &member) {
			t.Fatal("latch from an earlier term was not superseded")
		}
	})
	t.Run("refused proposal supersedes the latch on the data path", func(t *testing.T) {
		owner, host, fence, command := ownershipQuiesceFixture(t)
		if err := owner.applyOwnershipTransition(fence, command, true); err != nil {
			t.Fatal(err)
		}
		member, _ := owner.members.get(fence.Group)
		host.status.Applied = 2
		before := host.snapshotCalls
		for range 8 {
			if owner.ownershipQuiesceSuperseded(fence.Group, &member) {
				t.Fatal("in-flight proposal reported superseded")
			}
		}
		if got := host.snapshotCalls - before; got != 1 {
			t.Fatalf("latched data path read state %d times at one applied index, want 1", got)
		}
		refuse(host, command, 3)
		host.status.Applied = 3
		if !owner.ownershipQuiesceSuperseded(fence.Group, &member) || member.ownershipProposal != nil {
			t.Fatal("refused proposal did not supersede the latch")
		}
	})
}
