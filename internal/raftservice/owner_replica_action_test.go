package raftservice

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type retirementHost struct {
	ownerHost
	state              replicatedstate.State
	status             raftmember.RuntimeStatus
	removed            bool
	snapshotCalls      int
	authorizationCalls int
	manifestDigest     [32]byte
}

type ownershipRetryHost struct {
	retirementHost
	proposals    int
	admissionErr error
}

func (host *ownershipRetryHost) ProposeControl(raftmember.GroupKey, []byte) error {
	host.proposals++
	return host.admissionErr
}

func (host *retirementHost) Publication(raftmember.GroupKey) (raftmodel.Publication, error) {
	return raftmodel.Publication{ReplicaSetVersion: host.state.ReplicaSetVersion}, nil
}

func (host *retirementHost) SnapshotState(raftmember.GroupKey) (replicatedstate.State, error) {
	host.snapshotCalls++
	return host.state, nil
}

func (host *retirementHost) SnapshotAuthorizationFence(raftmember.GroupKey) (replicatedstate.SnapshotFence, error) {
	host.authorizationCalls++
	return replicatedstate.SnapshotFence{
		Binding:                host.state.Binding,
		RelationManifestDigest: host.manifestDigest,
		ReplicaSetVersion:      host.state.ReplicaSetVersion,
		Applied:                host.state.Applied,
		LastTerm:               host.state.LastTerm,
		LastEntryDigest:        host.state.LastEntryDigest,
		DataChainDigest:        host.state.DataChainDigest,
		SnapshotBaseDigest:     host.state.SnapshotBaseDigest,
	}, nil
}

func (host *retirementHost) Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	return host.status, nil
}

type healthProbeHost struct {
	ownerHost
	publication       raftmodel.Publication
	status            raftmember.RuntimeStatus
	fence             replicatedstate.SnapshotFence
	authorizationCall int
	snapshotCalls     int
	authorizationErr  error
}

func (host *healthProbeHost) Publication(raftmember.GroupKey) (raftmodel.Publication, error) {
	return host.publication, nil
}

func (host *healthProbeHost) Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	return host.status, nil
}

func (host *healthProbeHost) SnapshotAuthorizationFence(raftmember.GroupKey) (replicatedstate.SnapshotFence, error) {
	host.authorizationCall++
	return host.fence, host.authorizationErr
}

func (host *healthProbeHost) SnapshotState(raftmember.GroupKey) (replicatedstate.State, error) {
	host.snapshotCalls++
	return replicatedstate.State{}, errors.New("health observation acquired a full snapshot")
}

func newHealthProbeOwner() (*Owner, *healthProbeHost, raftmember.GroupKey) {
	group := peerServerTestGroup()
	digest := [32]byte{4}
	binding := replicatedstate.Binding{ClusterID: group.ClusterID,
		ClusterIncarnation: group.ClusterIncarnation, TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
		ShardIncarnation: group.ShardIncarnation, GroupID: group.GroupID,
		AllocationGeneration: 3, ActivePolicyGeneration: 5, ProtectionEpoch: 6,
		OwnershipEpoch: 8, SchemaGeneration: 9, RoutingVersion: 10, RouteGeneration: 11}
	host := &healthProbeHost{
		publication: raftmodel.Publication{Applied: 19, DataChainDigest: digest,
			ConfState: &raftpb.ConfState{Voters: []uint64{2, 3, 4}}, ReplicaSetVersion: 7},
		status: raftmember.RuntimeStatus{MemberID: 2, LeaderID: 2, Term: 12,
			Commit: 19, Applied: 19, RaftState: raft.StateLeader},
		fence: replicatedstate.SnapshotFence{Binding: binding, RelationManifestDigest: digest,
			Applied: 19, DataChainDigest: digest, ReplicaSetVersion: 7},
	}
	member := ownerMember{identity: raftmember.RuntimeIdentity{Group: group,
		AllocationGeneration: 3, MemberID: 2, StoreID: [16]byte{3}, NodeIncarnation: 4,
		RelationManifestDigest: digest}, command: CommandFence{ReplicaSetVersion: 6,
		ActivePolicyGeneration: 5, ProtectionEpoch: 6, OwnershipEpoch: 8,
		SchemaGeneration: 9, RoutingVersion: 10, RouteGeneration: 11,
		RelationManifestDigest: digest}}
	owner := &Owner{host: host, members: ownerMembersWith(group, member)}
	return owner, host, group
}

func TestReplicaHealthObservationUsesOnlyAuthorizationFence(t *testing.T) {
	owner, host, group := newHealthProbeOwner()
	member, _ := owner.members.get(group)
	reply := newOwnerReplySlot()
	request := ownerRequest{kind: requestReplicaHealthObservation, group: group,
		targetMember: 2, reply: reply}
	if err := owner.handle(request); err != nil {
		t.Fatalf("health handle err=%v", err)
	}
	got := reply.recv().health
	if got.Identity != member.identity || got.Status != host.status ||
		got.Publication.Applied != host.publication.Applied ||
		got.Publication.ReplicaSetVersion != host.publication.ReplicaSetVersion {
		t.Fatalf("health observation=%+v", got)
	}
	if host.authorizationCall != 1 || host.snapshotCalls != 0 {
		t.Fatalf("authorization=%d snapshot=%d", host.authorizationCall, host.snapshotCalls)
	}
	if func() uint64 { m, _ := owner.members.get(group); return m.command.ReplicaSetVersion }() != 7 {
		t.Fatalf("command fence=%+v", func() CommandFence { m, _ := owner.members.get(group); return m.command }())
	}
	if err := owner.handle(ownerRequest{kind: requestReplicaHealthObservation, group: group,
		targetMember: 3, reply: reply}); !errors.Is(err, ErrServingFence) {
		t.Fatalf("wrong target err=%v", err)
	}
	if _, err := owner.ObserveReplicaHealth(context.Background(), raftmember.GroupKey{}, 2); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("empty group err=%v", err)
	}
}

func TestReplicaHealthObservationPreservesRejectionFences(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*healthProbeHost, *ownerRequest)
		want   error
	}{
		{"wrong target", func(_ *healthProbeHost, request *ownerRequest) { request.targetMember++ }, ErrServingFence},
		{"wrong group", func(_ *healthProbeHost, request *ownerRequest) { request.group.GroupID[0]++ }, multiraft.ErrGroupNotFound},
		{"pending settlement", func(host *healthProbeHost, _ *ownerRequest) {
			host.authorizationErr = raftmember.ErrResultSettlementPending
		}, raftmember.ErrResultSettlementPending},
		{"pending schema", func(host *healthProbeHost, _ *ownerRequest) {
			host.authorizationErr = replicatedstate.ErrSchemaTransitionPending
		}, replicatedstate.ErrSchemaTransitionPending},
		{"fence group", func(host *healthProbeHost, _ *ownerRequest) { host.fence.Binding.GroupID[0]++ }, ErrServingFence},
		{"fence allocation", func(host *healthProbeHost, _ *ownerRequest) { host.fence.Binding.AllocationGeneration++ }, ErrServingFence},
		{"fence version", func(host *healthProbeHost, _ *ownerRequest) { host.fence.ReplicaSetVersion++ }, ErrServingFence},
		{"publication applied", func(host *healthProbeHost, _ *ownerRequest) { host.publication.Applied-- }, ErrServingFence},
		{"fence applied", func(host *healthProbeHost, _ *ownerRequest) { host.fence.Applied-- }, ErrServingFence},
		{"fence digest", func(host *healthProbeHost, _ *ownerRequest) { host.fence.DataChainDigest[0]++ }, ErrServingFence},
		{"fence manifest", func(host *healthProbeHost, _ *ownerRequest) { host.fence.RelationManifestDigest[0]++ }, ErrServingFence},
	} {
		t.Run(test.name, func(t *testing.T) {
			owner, host, group := newHealthProbeOwner()
			before := func() CommandFence { m, _ := owner.members.get(group); return m.command }()
			replies := newOwnerReplySlot()
			request := ownerRequest{kind: requestReplicaHealthObservation, group: group, targetMember: 2, reply: replies}
			test.mutate(host, &request)
			if err := owner.handle(request); !errors.Is(err, test.want) {
				t.Fatalf("handle=%v want=%v", err, test.want)
			}
			if reply := replies.recv(); !errors.Is(reply.err, test.want) {
				t.Fatalf("reply=%v want=%v", reply.err, test.want)
			}
			if host.snapshotCalls != 0 || func() CommandFence { m, _ := owner.members.get(group); return m.command }() != before {
				t.Fatalf("rejected health cut acquired a snapshot or changed the command fence: snapshots=%d", host.snapshotCalls)
			}
		})
	}
}

func (host *retirementHost) Remove(raftmember.GroupKey) error {
	host.removed = true
	return nil
}

func TestReplicaActionFencesOwnershipAndRetirementExactly(t *testing.T) {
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
	transition, err := replicatedstate.OpenOwnershipTransition(command)
	if err != nil || !ownershipTransitionMatchesFence(transition, fence) {
		t.Fatalf("transition fence=%v", err)
	}
	stale := fence
	stale.Command.OwnershipEpoch--
	if ownershipTransitionMatchesFence(transition, stale) {
		t.Fatal("stale ownership fence accepted")
	}

	t.Run("exact retry before apply", func(t *testing.T) {
		host := &ownershipRetryHost{retirementHost: retirementHost{
			state:  replicatedstate.State{ReplicaSetVersion: fence.Command.ReplicaSetVersion},
			status: raftmember.RuntimeStatus{MemberID: fence.MemberID, LeaderID: fence.MemberID, Term: fence.Term},
		}}
		member := ownerMember{identity: raftmember.RuntimeIdentity{
			Group: group, AllocationGeneration: fence.AllocationGeneration,
			MemberID: fence.MemberID, StoreID: fence.StoreID, NodeIncarnation: fence.NodeIncarnation,
		}, command: fence.Command}
		owner := &Owner{host: host, members: ownerMembersWith(group, member)}
		for range 3 {
			if err := owner.applyOwnershipTransition(fence, command, false); err != nil {
				t.Fatal(err)
			}
		}
		if host.proposals != 1 {
			t.Fatalf("exact in-flight retry queued %d ownership transitions, want one", host.proposals)
		}
		conflict, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
			From: binding, ExpectedReplicaSetVersion: fence.Command.ReplicaSetVersion,
			SourceMember: 1, TargetMember: 3, ToOwnershipEpoch: 9,
			ToRoutingVersion: 11, ToRouteGeneration: 12, ToOwnedRange: binding.OwnedRange,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := owner.applyOwnershipTransition(fence, conflict, false); !errors.Is(err, ErrServingFence) || host.proposals != 1 {
			t.Fatalf("conflicting in-flight transition = %v, proposals=%d", err, host.proposals)
		}
		// A definite core refusal must not suppress a later successful retry.
		owner.members.put(group, member)
		host.admissionErr = raftmodel.ErrReadyPending
		if err := owner.applyOwnershipTransition(fence, command, false); !errors.Is(err, host.admissionErr) {
			t.Fatal(err)
		}
		host.admissionErr = nil
		if err := owner.applyOwnershipTransition(fence, command, false); err != nil || host.proposals != 3 {
			t.Fatalf("retry after core refusal = %v, proposals=%d", err, host.proposals)
		}
		// A successor term must be able to retry if the prior term lost its
		// uncommitted proposal. Replacing the member also clears local state.
		nextTerm := fence
		nextTerm.Term++
		host.status.Term = nextTerm.Term
		if err := owner.applyOwnershipTransition(nextTerm, command, false); err != nil || host.proposals != 4 {
			t.Fatalf("successor term retry = %v, proposals=%d", err, host.proposals)
		}
	})

	retired := binding
	retired.OwnershipEpoch = 9
	retired.RoutingVersion = 11
	retired.RouteGeneration = 12
	retireFence := fence
	retireFence.Command.OwnershipEpoch = 9
	retireFence.Command.RoutingVersion = 11
	retireFence.Command.RouteGeneration = 12
	retireFence.Command.ReplicaSetVersion = 8
	state := replicatedstate.State{Binding: retired, ReplicaSetVersion: 8,
		ConfState: &raftpb.ConfState{Voters: []uint64{2, 3, 4}}}
	if !retirementStateMatches(state, retireFence, 1, 2) {
		t.Fatal("exact retired state rejected")
	}
	state.ConfState.Voters = []uint64{1, 2, 3, 4}
	if retirementStateMatches(state, retireFence, 1, 2) {
		t.Fatal("still-voting source accepted")
	}

	member := ownerMember{identity: raftmember.RuntimeIdentity{Group: group,
		AllocationGeneration: fence.AllocationGeneration, MemberID: fence.MemberID,
		StoreID: fence.StoreID, NodeIncarnation: fence.NodeIncarnation,
		RelationManifestDigest: fence.Command.RelationManifestDigest}, command: fence.Command, state: memberRetiring}
	if servingFenceMatchesIdentity(fence, member) {
		t.Fatal("retiring member served")
	}
	member.state = memberServing
	owner := &Owner{members: ownerMembersWith(group, member)}
	if err := owner.syncCommandFenceFromState(group, ReplicaObservation{
		Publication: raftmodel.Publication{ReplicaSetVersion: 8}, State: state,
	}); err != nil {
		t.Fatal(err)
	}
	updated := func() CommandFence { m, _ := owner.members.get(group); return m.command }()
	if updated.ReplicaSetVersion != 8 || updated.OwnershipEpoch != 9 ||
		updated.RoutingVersion != 11 || updated.RouteGeneration != 12 {
		t.Fatalf("updated command=%+v", updated)
	}

	// A removed source need not have received an observation RPC since the
	// ownership and membership changes applied. Retirement must validate the
	// durable cut, not a command-fence cache refreshed only by such an RPC.
	state.ConfState.Voters = []uint64{2, 3, 4}
	retireFence.MemberID = 1
	probeHost := &retirementHost{state: state, manifestDigest: member.identity.RelationManifestDigest}
	probeOwner := &Owner{host: probeHost, members: ownerMembersWith(group, member)}
	reply := newOwnerReplySlot()
	if err := probeOwner.handle(ownerRequest{kind: requestStatus, group: group, reply: reply}); err != nil {
		t.Fatal(err)
	}
	if observed := reply.recv(); observed.err != nil || observed.state.Command != retireFence.Command {
		t.Fatalf("probe returned pre-transition command fence: %+v", observed)
	}
	if probeHost.authorizationCalls != 1 || probeHost.snapshotCalls != 0 {
		t.Fatalf("probe cuts: authorization=%d snapshot=%d",
			probeHost.authorizationCalls, probeHost.snapshotCalls)
	}
	probeHost.manifestDigest = [32]byte{99}
	reply = newOwnerReplySlot()
	if err := probeOwner.handle(ownerRequest{kind: requestStatus, group: group, reply: reply}); !errors.Is(err, ErrServingFence) {
		t.Fatalf("manifest-mismatched handle = %v", err)
	}
	if observed := reply.recv(); !errors.Is(observed.err, ErrServingFence) ||
		observed.state.Command != retireFence.Command {
		t.Fatalf("manifest-mismatched probe = %+v", observed)
	}
	if probeHost.authorizationCalls != 2 || probeHost.snapshotCalls != 0 {
		t.Fatalf("manifest-mismatched cuts: authorization=%d snapshot=%d",
			probeHost.authorizationCalls, probeHost.snapshotCalls)
	}
	for _, staleRequest := range []bool{false, true} {
		member.identity.MemberID = 1
		member.command = fence.Command
		host := &retirementHost{state: state, status: raftmember.RuntimeStatus{MemberID: 1, LeaderID: 2, Term: retireFence.Term}}
		owner := &Owner{host: host, groups: []raftmember.GroupKey{group},
			members: ownerMembersWith(group, member)}
		requestFence := retireFence
		if staleRequest {
			requestFence.Command = fence.Command
		}
		err := owner.retireReplica(ownerRequest{group: group, fence: requestFence,
			operation: [32]byte{1}, step: [32]byte{2}, sourceMember: 1, targetMember: 2})
		if staleRequest {
			if !errors.Is(err, ErrServingFence) || host.removed {
				t.Fatalf("stale retirement: removed=%t err=%v", host.removed, err)
			}
		} else if err != nil || !host.removed || owner.members.len != 0 {
			t.Fatalf("current retirement without observation: removed=%t err=%v", host.removed, err)
		}
	}
}

func TestProbeBeforeReplicaSetPublicationPreservesBootstrapState(t *testing.T) {
	group := peerServerTestGroup()
	command := CommandFence{
		ReplicaSetVersion: 4, ActivePolicyGeneration: 5, ProtectionEpoch: 6,
		OwnershipEpoch: 7, SchemaGeneration: 8, RelationManifestDigest: [32]byte{9},
		RoutingVersion: 10, RouteGeneration: 11,
	}
	member := ownerMember{identity: raftmember.RuntimeIdentity{
		Group: group, AllocationGeneration: 3, MemberID: 2,
		StoreID: [16]byte{4}, NodeIncarnation: 5,
		RelationManifestDigest: command.RelationManifestDigest,
	}, command: command}
	host := &retirementHost{status: raftmember.RuntimeStatus{
		MemberID: member.identity.MemberID, LeaderID: member.identity.MemberID,
		Term: 12, Commit: 1, Applied: 1,
	}}
	owner := &Owner{host: host, members: ownerMembersWith(group, member)}
	reply := newOwnerReplySlot()
	if err := owner.handle(ownerRequest{kind: requestStatus, group: group, reply: reply}); err != nil {
		t.Fatal(err)
	}
	observed := reply.recv()
	if observed.err != nil || observed.state.Command != command || observed.state.Status != host.status {
		t.Fatalf("pre-publication probe = %+v", observed)
	}
	if host.authorizationCalls != 0 || host.snapshotCalls != 0 {
		t.Fatalf("pre-publication cuts: authorization=%d snapshot=%d",
			host.authorizationCalls, host.snapshotCalls)
	}
}
