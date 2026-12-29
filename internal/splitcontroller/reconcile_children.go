package splitcontroller

import (
	"fmt"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"go.etcd.io/raft/v3"
)

func (p *Plan) stageAction(
	observed *Observation,
	initial rangesplit.TailCursor,
) (Action, bool, error) {
	placement := initial.PlacementDigest()
	for child := 0; child < int(p.childCount); child++ {
		descriptor := p.children[child]
		if descriptor.Retained {
			if observed.Stages[child] != nil {
				return Action{}, false, ErrTopologyConflict
			}
			continue
		}
		cursor := observed.Stages[child]
		artifact := observed.Artifacts.Children[child]
		if cursor == nil {
			return Action{Kind: ActionStageChild, Child: uint8(child)}, true, nil
		}
		if cursor.Child() != uint8(child) || cursor.PlanDigest() != p.partitioner.Digest() ||
			cursor.PlacementDigest() != placement || cursor.ArtifactDigest() != artifact.Digest ||
			cursor.SourceCut().Applied < artifact.Source.Applied {
			return Action{}, false, fmt.Errorf("%w: child %d staged artifact=%x applied=%d source artifact=%x applied=%d", ErrTopologyConflict, child, cursor.ArtifactDigest(), cursor.SourceCut().Applied, artifact.Digest, artifact.Source.Applied)
		}
		switch cursor.Phase() {
		case rangesplit.ChildStageArtifact:
			if cursor.SourceCut() != artifact.Source {
				return Action{}, false, ErrTopologyConflict
			}
			return Action{Kind: ActionStageChild, Child: uint8(child)}, true, nil
		case rangesplit.ChildStageTail, rangesplit.ChildStageSealed:
		default:
			return Action{}, false, ErrTopologyConflict
		}
	}
	return Action{}, false, nil
}

func (p *Plan) stagesMatchTail(observed *Observation, tail rangesplit.TailCursor) bool {
	phase := rangesplit.ChildStageTail
	if tail.Sealed() {
		phase = rangesplit.ChildStageSealed
	}
	cut := tail.SourceCut()
	for child := range p.childCount {
		if p.children[child].Retained {
			continue
		}
		cursor := observed.Stages[child]
		if cursor == nil || cursor.SourceCut() != cut || cursor.Phase() != phase {
			return false
		}
	}
	return true
}

func validChildApplyProfile(
	profile *clusterdriver.ReplicatedApplyCapacityProfile,
	identity *clusterdriver.ReplicatedApplyIdentity,
	applied uint64,
) bool {
	return profile.Initialized && profile.Applied >= applied &&
		profile.SessionEpochHighWater == applied &&
		profile.MaxSessions == identity.MaxSessions && profile.RetryWindow == identity.RetryWindow
}

func (p *Plan) childAction(
	observed Observation,
	certificate rangesplit.CutoverCertificate,
) (Action, bool, error) {
	applied := certificate.SourceCut().Applied
	for child := 0; child < int(p.childCount); child++ {
		descriptor := p.children[child]
		if descriptor.Retained {
			if observed.Children[child] != nil {
				return Action{}, false, ErrTopologyConflict
			}
			continue
		}
		target := p.targets[child]
		status := observed.Children[child]
		if status == nil {
			return Action{Kind: ActionActivateChild, Child: uint8(child)}, true, nil
		}
		if len(status.Members) != 0 {
			action, needed, err := replicatedChildAction(target, *status, certificate)
			if needed || err != nil {
				return action, needed, err
			}
			continue
		}
		if status.Child != uint8(child) ||
			status.Phase < ChildPhaseActivated || status.Phase > ChildPhaseRuntimeAdopted ||
			status.ApplyIdentity.Storage == "" ||
			status.ApplyIdentity.ValidationDigest == ([32]byte{}) ||
			status.ApplyProfile.Binding != target.SQL.Binding ||
			!validChildApplyProfile(&status.ApplyProfile, &status.ApplyIdentity, applied) {
			return Action{}, false, ErrTopologyConflict
		}
		if status.Phase == ChildPhaseActivated {
			if status.WALBinding != (clusterdriver.ReplicatedShardStoreBinding{}) ||
				status.RuntimeIdentity != (raftmember.RuntimeIdentity{}) ||
				len(status.ReadyReplicas) != 0 ||
				status.ApplyProfile.Applied != applied ||
				status.ApplyProfile.SessionCount != 0 ||
				status.ApplyProfile.SessionSlotCount != 0 {
				return Action{}, false, ErrTopologyConflict
			}
			return Action{Kind: ActionCreateChildWAL, Child: uint8(child)}, true, nil
		}
		if status.WALBinding != target.SQL.Binding {
			return Action{}, false, ErrTopologyConflict
		}
		if status.Phase == ChildPhaseWALCreated {
			if status.RuntimeIdentity != (raftmember.RuntimeIdentity{}) ||
				len(status.ReadyReplicas) != 0 {
				return Action{}, false, ErrTopologyConflict
			}
			return Action{Kind: ActionAdoptChildRuntime, Child: uint8(child)}, true, nil
		}
		if !runtimeIdentityMatches(target, status.RuntimeIdentity) {
			return Action{}, false, ErrTopologyConflict
		}
		ready, valid := childQuorumReady(
			target, status.ApplyProfile, status.ReadyReplicas,
			int(p.leaderCounts[child]), applied,
		)
		if !valid {
			return Action{}, false, ErrTopologyConflict
		}
		if !ready {
			return Action{Kind: ActionAwaitChildReady, Child: uint8(child)}, true, nil
		}
	}
	return Action{}, false, nil
}

func replicatedChildAction(target ChildTarget, status ChildObservation, certificate rangesplit.CutoverCertificate) (Action, bool, error) {
	if status.Child != target.Child || len(status.Members) > len(target.Replicas) || len(target.Replicas) != gateway.ServingReplicaCount {
		return Action{}, false, ErrTopologyConflict
	}
	minimumPhase := ChildPhaseRuntimeAdopted
	var profile clusterdriver.ReplicatedApplyCapacityProfile
	applied := certificate.SourceCut().Applied
	for index := range status.Members {
		member := &status.Members[index]
		slot := target.replicaIndex(member.Member)
		if slot < 0 {
			return Action{}, false, ErrTopologyConflict
		}
		replica := &target.Replicas[slot]
		if member.Phase < ChildPhaseActivated || member.Phase > ChildPhaseRuntimeAdopted ||
			!member.ApplyIdentity.Equal(replica.Apply) || member.ApplyProfile.Binding != replica.SQL.Binding ||
			member.ApplyProfile.RelationManifestDigest != target.RelationManifestDigest ||
			!validChildApplyProfile(&member.ApplyProfile, &member.ApplyIdentity, applied) {
			return Action{}, false, fmt.Errorf(
				"%w: child member=%d phase=%d applied=%d epoch=%d cut=%d identity=%t binding=%t digest=%t sessions=%d/%d retry=%d/%d",
				ErrTopologyConflict, member.Member, member.Phase, member.ApplyProfile.Applied,
				member.ApplyProfile.SessionEpochHighWater, applied, member.ApplyIdentity.Equal(replica.Apply),
				member.ApplyProfile.Binding == replica.SQL.Binding,
				member.ApplyProfile.RelationManifestDigest == target.RelationManifestDigest,
				member.ApplyProfile.MaxSessions, member.ApplyIdentity.MaxSessions,
				member.ApplyProfile.RetryWindow, member.ApplyIdentity.RetryWindow,
			)
		}
		for prior := 0; prior < index; prior++ {
			if status.Members[prior].Member == member.Member {
				return Action{}, false, ErrTopologyConflict
			}
		}
		if member.Phase == ChildPhaseActivated {
			if member.WALBinding != (clusterdriver.ReplicatedShardStoreBinding{}) || member.RuntimeIdentity != (raftmember.RuntimeIdentity{}) ||
				member.ApplyProfile.Applied != applied || member.ApplyProfile.SessionCount != 0 || member.ApplyProfile.SessionSlotCount != 0 {
				return Action{}, false, ErrTopologyConflict
			}
		} else if member.WALBinding != replica.SQL.Binding {
			return Action{}, false, ErrTopologyConflict
		}
		if member.Phase == ChildPhaseWALCreated && member.RuntimeIdentity != (raftmember.RuntimeIdentity{}) {
			return Action{}, false, ErrTopologyConflict
		}
		if member.Phase == ChildPhaseRuntimeAdopted {
			local := target
			local.WAL, local.SQL = replica.WAL, replica.SQL
			if !runtimeIdentityMatches(local, member.RuntimeIdentity) {
				return Action{}, false, ErrTopologyConflict
			}
		}
		minimumPhase = min(minimumPhase, member.Phase)
		profile = member.ApplyProfile
	}
	action := Action{Child: target.Child}
	if minimumPhase != ChildPhaseRuntimeAdopted && len(status.Members) != len(target.Replicas) {
		action.Kind = ActionActivateChild
		return action, true, nil
	}
	switch minimumPhase {
	case ChildPhaseActivated:
		action.Kind = ActionCreateChildWAL
	case ChildPhaseWALCreated:
		action.Kind = ActionAdoptChildRuntime
	case ChildPhaseRuntimeAdopted:
		for index := range status.ReadyReplicas {
			found := false
			for i := range status.Members {
				if status.Members[i].RuntimeIdentity == status.ReadyReplicas[index].Identity {
					found = true
					break
				}
			}
			if !found {
				return Action{}, false, ErrTopologyConflict
			}
		}
		// RF3 may elect any prepared voter. The first target owns no special
		// publication authority; bind the quorum check to the independently
		// observed leader, whose exact local identity was validated above.
		quorumTarget := target
		if len(status.ReadyReplicas) != 0 {
			if slot := target.replicaIndex(status.ReadyReplicas[0].Status.LeaderID); slot >= 0 {
				replica := &target.Replicas[slot]
				quorumTarget.WAL, quorumTarget.SQL = replica.WAL, replica.SQL
			}
		}
		ready, valid := childQuorumReady(quorumTarget, profile, status.ReadyReplicas, len(target.Replicas), applied)
		if !valid {
			return Action{}, false, ErrTopologyConflict
		}
		if ready {
			return Action{}, false, nil
		}
		action.Kind = ActionAwaitChildReady
	}
	return action, true, nil
}

func childQuorumReady(
	target ChildTarget,
	profile clusterdriver.ReplicatedApplyCapacityProfile,
	replicas []raftservice.ServingState,
	replicaCount int,
	minimumApplied uint64,
) (ready bool, valid bool) {
	if replicaCount <= 0 || len(replicas) > replicaCount {
		return false, false
	}
	quorum := replicaCount/2 + 1
	var leader, term, replicaSet uint64
	for index := range replicas {
		candidate := replicas[index]
		identity, status, command := candidate.Identity, candidate.Status, candidate.Command
		if !runtimeGroupMatches(target, identity) || status.MemberID != identity.MemberID ||
			status.MemberID == 0 || status.LeaderID == 0 || status.Term == 0 ||
			status.Applied > status.Commit || !command.Valid() ||
			command.ActivePolicyGeneration != target.Authority.ActivePolicyGeneration ||
			command.ProtectionEpoch != target.Authority.ProtectionEpoch ||
			command.OwnershipEpoch != target.Authority.OwnershipEpoch ||
			command.SchemaGeneration != target.Authority.SchemaGeneration ||
			command.RoutingVersion != target.Authority.RoutingVersion ||
			command.RouteGeneration != target.Authority.RouteGeneration ||
			command.RelationManifestDigest != profile.RelationManifestDigest {
			return false, false
		}
		if index == 0 {
			leader, term, replicaSet = status.LeaderID, status.Term, command.ReplicaSetVersion
		} else if status.LeaderID != leader || status.Term != term ||
			command.ReplicaSetVersion != replicaSet {
			return false, true
		}
		for prior := 0; prior < index; prior++ {
			other := replicas[prior].Identity
			if identity.MemberID == other.MemberID || identity.StoreID == other.StoreID {
				return false, false
			}
		}
		if status.Applied < minimumApplied {
			return false, true
		}
	}
	if len(replicas) < quorum {
		return false, true
	}
	if leader != target.WAL.MemberID {
		return false, true
	}
	for index := range replicas {
		status := replicas[index].Status
		if status.MemberID == leader {
			return status.RaftState == raft.StateLeader, true
		}
	}
	return false, true
}

func runtimeGroupMatches(target ChildTarget, identity raftmember.RuntimeIdentity) bool {
	return identity.Group == groupFromChildTarget(target) &&
		identity.Distribution == target.WAL.Distribution &&
		identity.Shard == target.WAL.Shard &&
		identity.AllocationGeneration == target.WAL.AllocationGeneration &&
		identity.MemberID != 0 && identity.StoreID != ([16]byte{}) &&
		identity.NodeIncarnation != 0
}

func runtimeIdentityMatches(target ChildTarget, identity raftmember.RuntimeIdentity) bool {
	return runtimeGroupMatches(target, identity) &&
		identity.MemberID == target.WAL.MemberID && identity.StoreID == target.WAL.StoreID
}
