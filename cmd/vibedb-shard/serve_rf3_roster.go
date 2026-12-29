package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibekit/serviceerrors"
	"google.golang.org/protobuf/proto"
	"net"
	"slices"
	"time"
)

func buildRF3Roster(
	manifest rf3Manifest,
	group raftmember.GroupKey,
	localMember uint64,
	publication raftmodel.Publication,
) ([]rafttransport.Member, []rafttransport.NodeID, rafttransport.RawPeerDialFunc, bool, error) {
	return buildRF3RosterWithEnrolledTarget(manifest, group, localMember, publication, nil)
}

func buildRF3RosterWithEnrolledTarget(
	manifest rf3Manifest,
	group raftmember.GroupKey,
	localMember uint64,
	publication raftmodel.Publication,
	dynamicTarget *rf3ManifestEnrolledTarget,
) ([]rafttransport.Member, []rafttransport.NodeID, rafttransport.RawPeerDialFunc, bool, error) {
	conf := publication.ConfState
	if publication.ReplicaSetVersion == 0 ||
		raftmodel.ValidateConfState(conf, publication.ReplicaSetVersion) != nil ||
		len(conf.GetVotersOutgoing()) != 0 || len(conf.GetLearnersNext()) != 0 || conf.GetAutoLeave() {
		return nil, nil, nil, false, fmt.Errorf("%w: unsupported durable membership cut", errRF3Serving)
	}
	voters, learners := conf.GetVoters(), conf.GetLearners()
	target := manifest.EnrolledTarget
	if dynamicTarget != nil {
		if target != nil && *target != *dynamicTarget {
			return nil, nil, nil, false, fmt.Errorf("%w: enrolled target differs from durable endpoint receipt", errRF3Serving)
		}
		target = dynamicTarget
	}
	configured := make([]rf3ManifestMember, 0, rf3ManifestMembers+1)
	configured = append(configured, manifest.memberRoster()...)
	if target != nil {
		configured = append(configured, rf3ManifestMember{
			MemberID: target.MemberID, NodeID: target.NodeID, PeerAddress: target.PeerAddress,
		})
	}
	if !supportedRF3MembershipCutWithTarget(manifest, target, voters, learners) {
		return nil, nil, nil, false, fmt.Errorf("%w: durable membership differs from enrolled roster", errRF3Serving)
	}
	members := make([]rafttransport.Member, len(configured))
	remote := make([]rafttransport.NodeID, 0, len(configured)-1)
	localFound := false
	localNativeAuthorized := false
	nodes := make([]rafttransport.NodeID, len(configured))
	addresses := make([]string, len(configured))
	for index, configured := range configured {
		role := rafttransport.MemberEnrolled
		if slices.Contains(voters, configured.MemberID) {
			role = rafttransport.MemberVoter
		} else if slices.Contains(learners, configured.MemberID) {
			role = rafttransport.MemberLearner
		}
		members[index] = rafttransport.Member{
			Group: group, ReplicaSetVersion: publication.ReplicaSetVersion,
			MemberID: configured.MemberID, Node: configured.NodeID,
			Role: role,
		}
		nodes[index], addresses[index] = configured.NodeID, configured.PeerAddress
		if configured.MemberID == localMember {
			localFound = true
			localNativeAuthorized = role == rafttransport.MemberVoter ||
				target != nil && configured.MemberID == target.MemberID
		} else {
			remote = append(remote, configured.NodeID)
		}
	}
	if !localFound {
		return nil, nil, nil, false, fmt.Errorf("%w: retained member is absent from enrolled roster", errRF3Serving)
	}
	dialer := net.Dialer{Timeout: rf3NetworkTimeout}
	dial := func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
		for index := range nodes {
			if nodes[index] == node {
				return dialer.DialContext(ctx, "tcp", addresses[index])
			}
		}
		return nil, rafttransport.ErrNodeNotFound
	}
	return members, remote, dial, localNativeAuthorized, nil
}

func supportedRF3MembershipCutWithTarget(
	manifest rf3Manifest,
	target *rf3ManifestEnrolledTarget,
	voters, learners []uint64,
) bool {
	base := make([]uint64, len(manifest.memberRoster()))
	for index, member := range manifest.memberRoster() {
		base[index] = member.MemberID
	}
	if manifest.DevelopmentOnly {
		return target == nil && len(learners) == 0 && slices.Equal(voters, base)
	}
	if len(base) != rf3ManifestMembers {
		return false
	}
	if target != nil {
		if len(learners) == 1 && learners[0] == target.MemberID && slices.Equal(voters, base) {
			return true
		}
		if len(learners) != 0 {
			return false
		}
		all := append(slices.Clone(base), target.MemberID)
		slices.Sort(all)
		if slices.Equal(voters, base) || slices.Equal(voters, all) {
			return true
		}
		if len(voters) != rf3ManifestMembers || !slices.Contains(voters, target.MemberID) {
			return false
		}
		for _, voter := range voters {
			if voter != target.MemberID && !slices.Contains(base, voter) {
				return false
			}
		}
		return true
	}
	return len(learners) == 0 && slices.Equal(voters, base)
}

func commandFenceFromPublication(
	authority clusterdriver.ReplicatedAuthorityProfile,
	identity raftmember.RuntimeIdentity,
	replicaSetVersion uint64,
) raftservice.CommandFence {
	return raftservice.CommandFence{
		ReplicaSetVersion:      replicaSetVersion,
		ActivePolicyGeneration: authority.ActivePolicyGeneration,
		ProtectionEpoch:        authority.ProtectionEpoch, OwnershipEpoch: authority.OwnershipEpoch,
		SchemaGeneration:       authority.SchemaGeneration,
		RelationManifestDigest: identity.RelationManifestDigest,
		RoutingVersion:         authority.RoutingVersion, RouteGeneration: authority.RouteGeneration,
	}
}

// currentRF3CommandFence derives the serving command from the machine's
// authenticated durable fence. The SQL catalog binding remains the
// immutable physical identity, while ownership and routing generations may
// advance in the applied state after a membership or range transition.
func currentRF3CommandFence(
	apply *clusterdriver.ReplicatedApply,
	identity raftmember.RuntimeIdentity,
	publication raftmodel.Publication,
) (raftservice.CommandFence, error) {
	if apply == nil {
		return raftservice.CommandFence{}, errRF3Serving
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return raftservice.CommandFence{}, err
	}
	livePublication, fence, err := apply.PublishedWithSnapshotAuthorizationFence()
	if err != nil {
		return raftservice.CommandFence{}, err
	}
	if livePublication.ReplicaSetVersion != publication.ReplicaSetVersion ||
		!proto.Equal(livePublication.ConfState, publication.ConfState) {
		return raftservice.CommandFence{}, fmt.Errorf("%w: live publication changed during command fence capture", errRF3Serving)
	}
	return commandFenceFromSnapshotFence(profile, fence, identity, livePublication)
}

func commandFenceFromSnapshotFence(
	profile clusterdriver.ReplicatedApplyCapacityProfile,
	fence replicatedstate.SnapshotFence,
	identity raftmember.RuntimeIdentity,
	publication raftmodel.Publication,
) (raftservice.CommandFence, error) {
	if fence.ReplicaSetVersion != publication.ReplicaSetVersion ||
		fence.RelationManifestDigest != profile.RelationManifestDigest ||
		fence.RelationManifestDigest != identity.RelationManifestDigest ||
		!rf3CurrentFenceMatchesProfile(fence.Binding, profile.Binding, identity) {
		return raftservice.CommandFence{}, fmt.Errorf("%w: live applied fence differs from immutable profile", errRF3Serving)
	}
	authority := profile.Binding.Authority
	authority.ActivePolicyGeneration = fence.Binding.ActivePolicyGeneration
	authority.ProtectionEpoch = fence.Binding.ProtectionEpoch
	authority.OwnershipEpoch = fence.Binding.OwnershipEpoch
	authority.SchemaGeneration = fence.Binding.SchemaGeneration
	authority.RoutingVersion = fence.Binding.RoutingVersion
	authority.RouteGeneration = fence.Binding.RouteGeneration
	return commandFenceFromPublication(authority, identity, fence.ReplicaSetVersion), nil
}

func rf3CurrentFenceMatchesProfile(
	current replicatedstate.Binding,
	expected clusterdriver.ReplicatedShardStoreBinding,
	identity raftmember.RuntimeIdentity,
) bool {
	return current.ClusterID == replication.ID128(expected.ClusterID) &&
		current.ClusterIncarnation == replication.ID128(expected.ClusterIncarnation) &&
		current.TopologyRecoveryEpoch == expected.TopologyRecoveryEpoch &&
		current.Distribution == expected.Distribution && current.Shard == expected.Shard &&
		current.AllocationGeneration == expected.AllocationGeneration &&
		current.ShardIncarnation == replication.ID128(expected.ShardIncarnation) &&
		current.GroupID == replication.ID128(expected.GroupID) &&
		identity.MemberID == expected.MemberID && identity.StoreID == expected.StoreID
}

func rf3RegistryLimitsForGroups(groups int) raftserve.Limits {
	maxIdentitiesByBytes := int(raftserve.AbsoluteMaxRetainedCompletionBytes / int64(replicatedstate.MaxCompletionEnvelopeBytes))
	identities := min(32*groups, raftserve.AbsoluteMaxOutstandingIdentities, maxIdentitiesByBytes)
	attempts := min(max(64*groups, identities), raftserve.AbsoluteMaxOutstandingAttempts)
	waiters := min(max(64*groups, identities), raftserve.AbsoluteMaxWaiters)
	retainedBytes := min(
		int64(identities)*int64(replicatedstate.MaxCompletionEnvelopeBytes),
		raftserve.AbsoluteMaxRetainedCompletionBytes,
	)
	return raftserve.Limits{
		MaxGroups:                  groups,
		MaxOutstandingIdentities:   identities,
		MaxOutstandingAttempts:     attempts,
		MaxWaiters:                 waiters,
		MaxAttemptsPerIdentity:     4,
		MaxRetainedCompletionBytes: retainedBytes,
	}
}

func rf3HostLimits() multiraft.Limits {
	return rf3HostLimitsForGroups(1)
}

func rf3HostLimitsForGroups(groups int) multiraft.Limits {
	return multiraft.Limits{
		MaxGroups: groups, MaxQueueItems: 256, MaxQueueBytes: 128 << 20,
		MaxGroupItems: 256, MaxGroupBytes: 128 << 20,
		MaxOutboxItems: 256, MaxOutboxBytes: 128 << 20, MaxPendingTicks: 16,
	}
}

func rf3OwnerLimits() raftservice.Limits {
	return raftservice.Limits{
		MaxIngressItems: 128, MaxIngressBytes: 64 << 20,
		MaxPendingProposalItems: 64, MaxPendingProposalBytes: 64 << 20,
		MaxPendingReadItems: 64, MaxPendingReadBytes: 64 << 20,
		MaxPendingOutboundBytes: 64 << 20,
	}
}

func rf3TransportOptions(
	peers []rafttransport.NodeID,
	deadline rafttransport.DeadlineFunc,
) rafttransport.OrdinaryTransportOptions {
	return rafttransport.OrdinaryTransportOptions{
		Queue: rafttransport.QueueLimits{
			// One maximum command rounds to a 32 MiB owned frame. Each
			// follower can retain one without making a valid proposal fatal.
			PerPeerFrames: 32, PerPeerBytes: 32 << 20,
			// Frame slots cover each distinct remote, including enrolled
			// learners, multigroup rosters, and dynamic cluster scale-out
			// (at least rf3MinTransportGlobalFrames / PerPeerFrames = 128 peers
			// before startup roster growth). The shared byte admission ceiling
			// stays fixed; more peers do not multiply payload memory. Queues
			// are allocated on authorized sends after durable role recovery.
			// Historical bootstrap/enrollment identities reserve no slots;
			// queues with no current group participants are reclaimed.
			GlobalFrames: min(rafttransport.AbsoluteMaxQueuedFrames, max(rf3MinTransportGlobalFrames, 32*len(peers))),
			GlobalBytes:  64 << 20,
		},
		Coalesce: rafttransport.CoalesceLimits{
			MaxFrames: 8,
			MaxBytes: rafttransport.StreamRecordHeaderBytes +
				rafttransport.MaxFrameBytes,
			RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
		},
		Wait: rafttransport.WaitWithTimer, Backoff: rf3ReconnectBackoff,
		MaxReconnectDelay: time.Second, WriteDeadline: deadline,
		RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
	}
}

func rf3ReconnectBackoff(failures uint32) time.Duration {
	shift := min(failures, 10)
	return time.Duration(uint64(1)<<shift) * time.Millisecond
}

func runRF3Pulse(ctx context.Context, pulse chan<- struct{}, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(rf3TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			select {
			case pulse <- struct{}{}:
			default:
			}
		}
	}
}

func componentShutdownError(err error, shutdownCause ...error) error {
	return serviceerrors.Without(err, append(shutdownCause, context.Canceled, net.ErrClosed)...)
}

func validRF3ExecutionLanes(count int) bool {
	return count > 0 && count <= multiraft.AbsoluteMaxExecutionLanes && count&(count-1) == 0
}

func finishRF3Serving(primary error, lanes *multiraft.ExecutionLanes, registry *raftserve.Registry) error {
	return errors.Join(primary, lanes.Close(), registry.Close())
}
