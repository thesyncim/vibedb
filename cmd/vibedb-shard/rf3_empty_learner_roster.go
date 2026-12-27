package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
)

func rf3DynamicRoster(spec nodecontrol.PreparationSpec, descriptor snapshottransfer.Descriptor) []rafttransport.Member {
	roster := make([]rafttransport.Member, 0, len(spec.InitialVoters)+1)
	for _, member := range spec.InitialVoters {
		roster = append(roster, rafttransport.Member{Group: descriptor.Group,
			ReplicaSetVersion: descriptor.ReplicaSetVersion, MemberID: member.MemberID,
			Node: member.Node, Role: rafttransport.MemberVoter})
	}
	roster = append(roster, rafttransport.Member{Group: descriptor.Group,
		ReplicaSetVersion: descriptor.ReplicaSetVersion, MemberID: descriptor.TargetMember,
		Node: spec.Target.Node, Role: rafttransport.MemberLearner})
	return roster
}

func rf3RecoveredRoster(spec nodecontrol.PreparationSpec, descriptor snapshottransfer.Descriptor, publication raftmodel.Publication,
	command raftservice.CommandFence, cut *nodecontrol.BootstrapReadReply, grant membershipgrant.Grant,
) ([]rafttransport.Member, raftservice.CommandFence, error) {
	conf := publication.ConfState
	if conf == nil || publication.ReplicaSetVersion == 0 || len(conf.VotersOutgoing) != 0 || len(conf.LearnersNext) != 0 || conf.GetAutoLeave() {
		return nil, command, nodecontrol.ErrStale
	}
	roster := rf3DynamicRoster(spec, descriptor)
	for index := range roster {
		roster[index].ReplicaSetVersion = publication.ReplicaSetVersion
		roster[index].Role = rafttransport.MemberEnrolled
	}
	if cut != nil {
		if !cut.TargetServing() {
			return nil, command, nodecontrol.ErrStale
		}
		command = cut.CurrentRoute.Serving.Command
		members := slices.Clone(cut.CurrentRoute.Serving.Replicas)
		if cut.CurrentRoute.HasEnrolledTarget {
			members = append(members, cut.CurrentRoute.EnrolledTarget)
		}
		for _, replica := range members {
			index := slices.IndexFunc(roster, func(member rafttransport.Member) bool { return member.MemberID == replica.Member })
			if index >= 0 {
				if roster[index].Node != replica.Node {
					return nil, command, nodecontrol.ErrConflict
				}
				continue
			}
			roster = append(roster, rafttransport.Member{Group: descriptor.Group, ReplicaSetVersion: publication.ReplicaSetVersion,
				MemberID: replica.Member, Node: replica.Node, Role: rafttransport.MemberEnrolled})
		}
	}
	for _, members := range []struct {
		ids  []uint64
		role rafttransport.MemberRole
	}{{conf.Voters, rafttransport.MemberVoter}, {conf.Learners, rafttransport.MemberLearner}} {
		for _, id := range members.ids {
			index := slices.IndexFunc(roster, func(member rafttransport.Member) bool { return member.MemberID == id })
			if index < 0 || roster[index].Role != rafttransport.MemberEnrolled {
				return nil, command, nodecontrol.ErrConflict
			}
			roster[index].Role = members.role
		}
	}
	// Only durable Raft membership and the committed route require mappings.
	// A retained operation grant does not keep a removed member alive: its
	// physical node may already be enrolled again under a new member identity.
	if cut != nil {
		roster = slices.DeleteFunc(roster, func(member rafttransport.Member) bool {
			if member.Role != rafttransport.MemberEnrolled {
				return false
			}
			if grant != (membershipgrant.Grant{}) && (slices.Contains(grant.InitialVoters[:], member.MemberID) || grant.TargetMember == member.MemberID) {
				return false
			}
			// A future enrolled target can reuse a node still present in this
			// lagging local ConfState. Its mapping is installed after replay.
			if slices.ContainsFunc(roster, func(other rafttransport.Member) bool {
				return other.Node == member.Node && other.Role != rafttransport.MemberEnrolled
			}) {
				return true
			}
			return !slices.ContainsFunc(cut.CurrentRoute.Serving.Replicas, func(replica gateway.ReplicatedEndpoint) bool { return replica.Member == member.MemberID }) &&
				(!cut.CurrentRoute.HasEnrolledTarget || cut.CurrentRoute.EnrolledTarget.Member != member.MemberID)
		})
	}
	return roster, command, nil
}

func (installer *rf3DynamicLearnerInstaller) enrollRecoveryPeers(ctx context.Context) error {
	if installer.recovery == nil || !installer.recovery.TargetServing() {
		return nodecontrol.ErrStale
	}
	cut := installer.recovery
	registry := installer.factory.runtime.registry
	enroller := installer.factory.runtime.peer.Transport()
	verifier := rafttransport.EnrollmentVerifierFunc(func(intent rafttransport.EnrollmentIntent) error {
		if intent.Group != (raftmember.GroupKey{}) {
			return rafttransport.ErrInvalidGroup
		}
		for _, node := range cut.CurrentNodes {
			if node.NodeID == intent.Peer.NodeID && node.Incarnation == intent.Peer.Incarnation &&
				node.Revision == intent.Peer.Revision && node.DataAddress == intent.Peer.Endpoint &&
				node.ServiceKeyDigest == intent.Peer.ServiceKeyDigest {
				return nil
			}
		}
		return nodecontrol.ErrStale
	})
	for _, node := range cut.CurrentNodes {
		intent := rafttransport.EnrollmentIntent{
			Domain: installer.factory.profile.LocalIdentity().TrustDomain,
			Digest: rf3EmptyNodePeerEnrollmentDigest(cut.DirectoryCutDigest, node.NodeID),
			Peer: rafttransport.PhysicalPeer{NodeID: node.NodeID, TrustDomain: installer.factory.profile.LocalIdentity().TrustDomain,
				Incarnation: node.Incarnation, Revision: node.Revision, ServiceKeyDigest: node.ServiceKeyDigest,
				Endpoint: node.DataAddress, State: rafttransport.PeerEnrolled}, DirectoryRevision: registry.PeerDirectoryRevision()}
		if node.NodeID == registry.LocalNode() {
			if err := registry.BindLocalPeerContext(ctx, intent, installer.factory.profile, installer.factory.incarnation, verifier); err != nil {
				return err
			}
		} else if err := rf3EnrollPhysicalPeer(ctx, enroller, registry, intent, verifier); err != nil {
			return err
		}
	}
	return nil
}

type rf3PhysicalPeerEnroller interface {
	EnrollPeerContext(context.Context, rafttransport.EnrollmentIntent, rafttransport.EnrollmentVerifier) error
}

// Independent group preparations may certify the same physical peer. Keep
// its current directory proof when the physical binding is unchanged;
// the caller still verifies its own committed preparation or recovery cut,
// and ordinary queues follow subsequent authorized replication traffic.
func rf3EnrollPhysicalPeer(
	ctx context.Context,
	enroller rf3PhysicalPeerEnroller,
	registry *rafttransport.StaticRegistry,
	intent rafttransport.EnrollmentIntent,
	verifier rafttransport.EnrollmentVerifier,
) error {
	peer := intent.Peer
	if existing, err := registry.PhysicalPeer(peer.NodeID); err == nil &&
		existing.EnrollmentDigest != ([32]byte{}) && existing.NodeID == peer.NodeID &&
		existing.TrustDomain == peer.TrustDomain && existing.State == peer.State &&
		existing.Incarnation == peer.Incarnation && existing.Revision >= peer.Revision &&
		existing.ServiceKeyDigest == peer.ServiceKeyDigest && existing.Endpoint == peer.Endpoint {
		intent.Digest = existing.EnrollmentDigest
	}
	return enroller.EnrollPeerContext(ctx, intent, verifier)
}

func (installer *rf3DynamicLearnerInstaller) enrollCertifiedRosterPeers(ctx context.Context, rosters ...[]rafttransport.Member) error {
	if installer == nil || installer.factory == nil || installer.factory.runtime == nil ||
		installer.factory.runtime.peer == nil || installer.factory.profile == nil || len(rosters) > 1 {
		return nodecontrol.ErrControl
	}
	include := func(node rafttransport.NodeID) bool {
		if installer.recovery != nil {
			for _, current := range installer.recovery.CurrentNodes {
				if current.NodeID == node {
					return false // The authenticated current directory supplies it.
				}
			}
		}
		if len(rosters) == 0 {
			return true
		}
		for _, member := range rosters[0] {
			if member.Node == node {
				return true
			}
		}
		return false
	}
	// A current recovery directory supersedes the original target revision.
	// Fresh installation binds only the source-certified target identity.
	if installer.recovery == nil {
		if err := installer.bindCertifiedLocalPeer(ctx); err != nil {
			return fmt.Errorf("bind certified local peer %x incarnation=%d process_incarnation=%d: %w", installer.spec.Target.Node, installer.spec.Target.NodeIncarnation, installer.factory.incarnation, err)
		}
	}
	return rf3EnrollCertifiedRosterPeersFiltered(
		ctx,
		installer.factory.runtime.peer.Transport(),
		installer.factory.runtime.registry,
		installer.spec,
		installer.intent.ExpectedManifestDigest,
		installer.factory.profile.LocalIdentity().TrustDomain,
		include,
	)
}

// rf3EnrollCertifiedRosterPeers publishes the source-certified voter identities
// into an empty-node directory. InstallGroup refuses any roster node that is
// not already physically enrolled, so snapshot install cannot publish the
// learner group until these peers exist.
func rf3EnrollCertifiedRosterPeers(
	ctx context.Context,
	enroller rf3PhysicalPeerEnroller,
	registry *rafttransport.StaticRegistry,
	spec nodecontrol.PreparationSpec,
	certified replication.Digest,
	domain rafttransport.TrustDomain,
) error {
	return rf3EnrollCertifiedRosterPeersFiltered(ctx, enroller, registry, spec, certified, domain, nil)
}

func rf3EnrollCertifiedRosterPeersFiltered(
	ctx context.Context,
	enroller rf3PhysicalPeerEnroller,
	registry *rafttransport.StaticRegistry,
	spec nodecontrol.PreparationSpec,
	certified replication.Digest,
	domain rafttransport.TrustDomain,
	include func(rafttransport.NodeID) bool,
) error {
	if ctx == nil || enroller == nil || registry == nil || certified == (replication.Digest{}) ||
		domain == (rafttransport.TrustDomain{}) {
		return nodecontrol.ErrControl
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	local := registry.LocalNode()
	if spec.Target.Node == local && spec.Target.ServiceKeyDigest != (replication.Digest{}) {
		peer, err := registry.PhysicalPeer(local)
		if err == nil && peer.ServiceKeyDigest != ([32]byte{}) &&
			peer.ServiceKeyDigest != [32]byte(spec.Target.ServiceKeyDigest) {
			return nodecontrol.ErrConflict
		}
	}
	verifier := rafttransport.EnrollmentVerifierFunc(func(intent rafttransport.EnrollmentIntent) error {
		if intent.Group != (raftmember.GroupKey{}) {
			return rafttransport.ErrInvalidGroup
		}
		for _, voter := range spec.InitialVoters {
			if voter.Node != intent.Peer.NodeID {
				continue
			}
			if [32]byte(voter.ServiceKeyDigest) != intent.Peer.ServiceKeyDigest ||
				voter.PeerAddress != intent.Peer.Endpoint ||
				voter.NodeIncarnation != intent.Peer.Incarnation ||
				voter.NodeRevision != intent.Peer.Revision {
				return nodecontrol.ErrStale
			}
			return nil
		}
		return nodecontrol.ErrConflict
	})
	for _, voter := range spec.InitialVoters {
		if voter.Node == local || include != nil && !include(voter.Node) {
			continue
		}
		if voter.ServiceKeyDigest == (replication.Digest{}) || voter.NodeIncarnation == 0 ||
			voter.NodeRevision == 0 || voter.PeerAddress == "" {
			return nodecontrol.ErrControl
		}
		intent := rafttransport.EnrollmentIntent{
			Digest: rf3EmptyNodePeerEnrollmentDigest(certified, voter.Node),
			Domain: domain,
			Peer: rafttransport.PhysicalPeer{
				NodeID: voter.Node, TrustDomain: domain,
				Incarnation: voter.NodeIncarnation, Revision: voter.NodeRevision,
				ServiceKeyDigest: [32]byte(voter.ServiceKeyDigest),
				Endpoint:         voter.PeerAddress,
				State:            rafttransport.PeerEnrolled,
			},
			DirectoryRevision: registry.PeerDirectoryRevision(),
		}
		if err := rf3EnrollPhysicalPeer(ctx, enroller, registry, intent, verifier); err != nil {
			return fmt.Errorf("RF3 empty-node roster enrollment: %w", err)
		}
	}
	return nil
}

func rf3EmptyNodePeerEnrollmentDigest(certified replication.Digest, node rafttransport.NodeID) [32]byte {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/rf3-empty-node/physical-peer/v1\x00"))
	_, _ = hash.Write(certified[:])
	_, _ = hash.Write(node[:])
	var digest [32]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}
