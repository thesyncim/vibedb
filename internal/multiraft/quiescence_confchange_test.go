package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestRealHostsConfigChangeOnQuiescedGroupReagreesUnderNewConfig promotes a
// learner while the whole group, learner included, is quiesced. Every frame
// goes through the real registries' encode and decode, markers included. The
// promotion wakes the group, commits and applies everywhere, and the group
// then re-agrees: all four members, now all voters, hold one marker under
// the unchanged term and leader, so the new voter's echo was required.
func TestRealHostsConfigChangeOnQuiescedGroupReagreesUnderNewConfig(t *testing.T) {
	preflightRealTransferLearnerGrant(t)
	identities := realTransferIdentities()
	voters := []uint64{identities[0].MemberID, identities[1].MemberID, identities[2].MemberID}
	hosts := make([]*Host, 4)
	nodes := [4]rafttransport.NodeID{{1}, {2}, {3}, {4}}
	members := make([]rafttransport.Member, 4)
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = DefaultIdleQuiescenceTicks
	for index := range hosts {
		runtime, _, _ := newRealTransferRuntimeWithLearners(
			t, identities[index], voters, []uint64{identities[3].MemberID})
		host, err := NewHost(limits)
		if err != nil {
			t.Fatal(err)
		}
		if err := host.Add(runtime); err != nil {
			t.Fatal(err)
		}
		hosts[index] = host
		t.Cleanup(func() { _ = host.Close() })
		role := rafttransport.MemberVoter
		if index == 3 {
			role = rafttransport.MemberLearner
		}
		members[index] = rafttransport.Member{Group: runtime.Identity().Group,
			ReplicaSetVersion: 2, MemberID: identities[index].MemberID,
			Node: nodes[index], Role: role}
	}
	registries := make([]*rafttransport.StaticRegistry, 0, 4)
	for index := range hosts {
		registry, err := rafttransport.NewStaticRegistry(nodes[index], members,
			rafttransport.Limits{MaxGroups: 1, MaxMembers: 4})
		if err != nil {
			t.Fatal(err)
		}
		if err := registry.InstallTransitionGrant(realTransferMembershipGrant(members[0].Group)); err != nil {
			t.Fatal(err)
		}
		registries = append(registries, registry)
	}
	group := members[0].Group
	cluster := realTransferCluster{t: t, hosts: hosts, registries: registries,
		memberIndex: map[uint64]int{1: 0, 2: 1, 3: 2, 4: 3}, inactive: make(map[int]bool),
		group: group, syncAuthority: true, promotionTarget: 4}
	if err := hosts[0].RequestCampaign(group); err != nil {
		t.Fatal(err)
	}
	learnerConf := &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}
	cluster.driveUntilConvergedIdle(func() bool {
		for _, host := range hosts {
			publication, err := host.Publication(group)
			if err != nil || publication.Applied < 3 || publication.ConfState.Equivalent(learnerConf) != nil {
				return false
			}
		}
		progress, found, err := hosts[0].Progress(group, 4)
		return err == nil && found && progress.Match >= 3
	})
	quiesce := func() raftmember.QuiescenceMarker {
		t.Helper()
		for range 8 * raftmodel.ElectionTick {
			for _, host := range hosts {
				if _, _, err := host.RequestTickActive(); err != nil {
					t.Fatal(err)
				}
			}
			step := 0
			cluster.driveUntilIdle(func() bool { return false }, &step)
			all := true
			for _, host := range hosts {
				if q, _ := host.IsIdleQuiescent(group); !q {
					all = false
				}
			}
			if all {
				leader, err := hosts[0].lookup(group)
				if err != nil {
					t.Fatal(err)
				}
				marker := leader.agreement.agreed
				for index, host := range hosts {
					state, err := host.lookup(group)
					if err != nil {
						t.Fatal(err)
					}
					if state.agreement.agreed != marker {
						t.Fatalf("host %d agreed %+v, leader %+v", index, state.agreement.agreed, marker)
					}
				}
				return marker
			}
		}
		t.Fatalf("group did not quiesce: %s", cluster.diagnostic())
		return raftmember.QuiescenceMarker{}
	}
	before := quiesce()

	target := uint64(4)
	digest := realTransferMembershipGrant(group).Digest()
	if err := hosts[0].ProposeConfChange(group, &pb.ConfChange{
		Type: pb.ConfChangeAddNode.Enum(), NodeId: &target, Context: append([]byte(nil), digest[:]...),
	}); err != nil {
		t.Fatal(err)
	}
	voterConf := &pb.ConfState{Voters: []uint64{1, 2, 3, 4}}
	cluster.driveUntilWithLeaderTicks(func() bool {
		for _, host := range hosts {
			publication, err := host.Publication(group)
			if err != nil || publication.ConfState.Equivalent(voterConf) != nil {
				return false
			}
		}
		return true
	})
	after := quiesce()
	if after.Term != before.Term || after.Leader != before.Leader || after.Commit <= before.Commit ||
		after.Epoch == before.Epoch {
		t.Fatalf("re-agreement after the promotion = %+v, before %+v", after, before)
	}
}
