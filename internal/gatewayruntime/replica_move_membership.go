package gatewayruntime

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/shardservice"
)

type gatewayMembershipGrantInstaller interface {
	InstallMembershipGrant(context.Context, rafttransport.NodeID, membershipgrant.Grant) error
}

// gatewayNodeRecordReader resolves the catalog-committed physical identity
// (service key, endpoint, incarnation) an AddLearner enrollment certifies to
// every current voter. It is deliberately narrow: only ListNodes, the same
// bounded read the physical-scaling controller already performs.
type gatewayNodeRecordReader interface {
	ListNodes(context.Context) ([]gateway.NodeRecord, error)
}

// gatewayMembershipEnrollmentInstaller publishes one certified physical-peer
// enrollment on a single current voter, ahead of the membership grant that
// references the enrolling node.
type gatewayMembershipEnrollmentInstaller interface {
	EnrollMember(context.Context, rafttransport.NodeID, rafttransport.EnrollmentIntent) (rafttransport.EnrollmentAck, error)
}

type gatewayMembershipApplier interface {
	ApplyMembership(context.Context, gateway.ReplicatedMembershipRoute,
		shardservice.ReplicatedMembershipRequest) (gateway.ReplicatedMembershipResult, error)
}

// gatewayGrantedMembershipClient installs the exact catalog-Raft grant on a
// quorum of the current RF3 voters and the target before proposing ConfChange.
// It still attempts every endpoint. Requiring all three would make replacement
// impossible precisely when one voter has failed; requiring fewer than quorum
// could admit a command which cannot commit.
type gatewayGrantedMembershipClient struct {
	grants    membershipgrant.Source
	installer gatewayMembershipGrantInstaller
	applier   gatewayMembershipApplier
	nodes     gatewayNodeRecordReader
	enroller  gatewayMembershipEnrollmentInstaller
}

func (client gatewayGrantedMembershipClient) ApplyMembership(
	ctx context.Context,
	route gateway.ReplicatedMembershipRoute,
	request shardservice.ReplicatedMembershipRequest,
) (gateway.ReplicatedMembershipResult, error) {
	if ctx == nil || client.grants == nil || client.installer == nil || client.applier == nil {
		return gateway.ReplicatedMembershipResult{}, errGatewayReplicaControl
	}
	grant, found, err := client.grants.ReadMembershipGrant(ctx, route.Serving.Group)
	if err != nil || !found || !grant.Valid() || grant.TransitionID != request.TransitionID ||
		grant.MetadataEpoch != request.MetadataEpoch ||
		grant.CatalogGeneration != request.CatalogGeneration ||
		grant.SourceMember != request.SourceMember || grant.TargetMember != request.TargetMember {
		return gateway.ReplicatedMembershipResult{}, errors.Join(err, errGatewayReplicaControl)
	}
	if err = installGatewayMembershipGrant(
		ctx, route, grant, client.installer, request.Kind, client.nodes, client.enroller,
	); err != nil {
		return gateway.ReplicatedMembershipResult{}, err
	}
	return client.applier.ApplyMembership(ctx, route, request)
}

// installGatewayMembershipGrant makes a pre-change grant available to the
// reachable voter quorum and the exact enrolled target. It always attempts
// every current voter so a certified failed-replica replacement can tolerate
// the absent source without silently reducing the quorum requirement.
//
// AddLearner is the one exception: the enrolled target is, by construction,
// not yet a member of the group when AddLearner is proposed, so it cannot
// hold group authority to accept an install. Requiring its confirmation before
// AddLearner would deadlock empty-node provisioning, so AddLearner's install is
// voters-only. The catch-up preflight delivers the target's grant once snapshot
// bootstrap has registered its execution group, before waiting for replication.
//
// Every current voter's own registry independently requires the enrolling
// target to already be a known member-to-node mapping before it will accept
// a grant naming that target (StaticRegistry.InstallTransitionGrant rejects
// an unenrolled target). For AddLearner specifically that fact does not yet
// exist anywhere: the target has never belonged to this group. This function
// therefore certifies and fans out that one physical-peer enrollment to every
// voter first, deriving it from the same catalog NodeRecord and grant the
// membership-grant install itself already trusts, before attempting install.
func installGatewayMembershipGrant(
	ctx context.Context,
	route gateway.ReplicatedMembershipRoute,
	grant membershipgrant.Grant,
	installer gatewayMembershipGrantInstaller,
	kind raftservice.MembershipKind,
	nodes gatewayNodeRecordReader,
	enroller gatewayMembershipEnrollmentInstaller,
) error {
	if ctx == nil || installer == nil || route.Serving.Group != grant.Group ||
		len(route.Serving.Replicas) != gateway.ServingReplicaCount {
		return errGatewayReplicaControl
	}
	target := route.EnrolledTarget
	if !route.HasEnrolledTarget {
		for _, endpoint := range route.Serving.Replicas {
			if endpoint.Member == grant.TargetMember {
				target = endpoint
			}
		}
	}
	if target.Member != grant.TargetMember || [16]byte(target.Node) != grant.TargetNode {
		return errGatewayReplicaControl
	}
	if kind == raftservice.MembershipAddLearner {
		if nodes == nil || enroller == nil {
			return errGatewayReplicaControl
		}
		intent, err := buildGatewayEnrollmentIntent(ctx, nodes, grant, route.Serving.Replicas)
		if err != nil {
			return errors.Join(err, errGatewayReplicaControl)
		}
		var enrollErrors error
		enrolledVoters := 0
		requiredVoters := 0
		requiredEnrolled := 0
		for _, endpoint := range route.Serving.Replicas {
			optional := endpoint.Member == grant.SourceMember
			if !optional {
				requiredVoters++
			}
			if _, err := enroller.EnrollMember(ctx, endpoint.Node, intent); err != nil {
				enrollErrors = errors.Join(enrollErrors, err)
				continue
			}
			enrolledVoters++
			if !optional {
				requiredEnrolled++
			}
		}
		// The retiring replica may be down. Every other current voter must
		// admit the learner, including the snapshot donor whose TLS allowlist
		// is updated only by this Merge.
		if enrolledVoters < gateway.ServingReplicaCount/2+1 ||
			requiredVoters == 0 || requiredEnrolled != requiredVoters {
			return errors.Join(enrollErrors, errGatewayReplicaControl)
		}
	}
	installedVoters := 0
	targetInstalled := kind == raftservice.MembershipAddLearner
	var installErrors error
	for _, endpoint := range route.Serving.Replicas {
		installErr := installer.InstallMembershipGrant(ctx, endpoint.Node, grant)
		if installErr == nil {
			installedVoters++
			targetInstalled = targetInstalled || endpoint == target
		} else {
			installErrors = errors.Join(installErrors, installErr)
		}
	}
	if route.HasEnrolledTarget && kind != raftservice.MembershipAddLearner {
		// AddLearner cannot install on an in-process empty node: its registry
		// has no group yet, so every attempt is node-not-found and crowds out
		// snapshot bootstrap. The catch-up preflight installs the target grant
		// after RegisterExecutionGroup; later membership actions reconfirm it.
		installErr := installer.InstallMembershipGrant(ctx, target.Node, grant)
		if installErr == nil {
			targetInstalled = true
		} else {
			installErrors = errors.Join(installErrors, installErr)
		}
	}
	if installedVoters < gateway.ServingReplicaCount/2+1 || !targetInstalled {
		return errors.Join(installErrors, errGatewayReplicaControl)
	}
	return nil
}

// gatewayEnrollmentDirectoryRevision is only a starting guess: StaticRegistry
// initializes a voter's peer-directory fencing revision to 1, so this is
// correct without a remote read for a voter's first enrollment ever (e.g. a
// 3-to-4-to-3 scale). A voter that has already committed a later enrollment -
// the ordinary case once a cluster has more than one group - rejects this
// guess, and rafttransport.EnrollmentControlClient.EnrollMember retries once
// using the current revision the rejection itself reports back.
const gatewayEnrollmentDirectoryRevision = 1

// buildGatewayEnrollmentIntent derives the one certified physical-peer
// enrollment intent an AddLearner fanout sends to every current voter, from
// the same catalog NodeRecord and membership grant the install step already
// trusts. It scans the bounded node directory once, without an intermediate
// index, since MaxScalingNodes keeps that walk cheap relative to the network
// round trip it prepares for.
func buildGatewayEnrollmentIntent(
	ctx context.Context, nodes gatewayNodeRecordReader, grant membershipgrant.Grant,
	voters []gateway.ReplicatedEndpoint,
) (rafttransport.EnrollmentIntent, error) {
	rosterMembers := make([]rafttransport.Member, len(voters))
	for index, voter := range voters {
		rosterMembers[index] = rafttransport.Member{
			Group: grant.Group, ReplicaSetVersion: grant.InitialReplicaSetVersion,
			MemberID: voter.Member, Node: rafttransport.NodeID(voter.Node), Role: rafttransport.MemberVoter,
		}
	}
	rosterDigest, err := rafttransport.StableRosterDigest(rosterMembers)
	if err != nil {
		return rafttransport.EnrollmentIntent{}, err
	}
	records, err := nodes.ListNodes(ctx)
	if err != nil {
		return rafttransport.EnrollmentIntent{}, err
	}
	targetNode := rafttransport.NodeID(grant.TargetNode)
	var record gateway.NodeRecord
	found := false
	for index := range records {
		if records[index].NodeID == targetNode {
			record, found = records[index], true
			break
		}
	}
	if !found || record.Lifecycle != gateway.NodeActive {
		return rafttransport.EnrollmentIntent{}, errGatewayReplicaControl
	}
	domain := rafttransport.TrustDomain{
		ClusterID: grant.Group.ClusterID, ClusterIncarnation: grant.Group.ClusterIncarnation,
	}
	peer := rafttransport.PhysicalPeer{
		NodeID: record.NodeID, TrustDomain: domain,
		Incarnation: record.Incarnation, Revision: record.Revision,
		ServiceKeyDigest: [32]byte(record.ServiceKeyDigest), Endpoint: record.DataAddress,
		State: rafttransport.PeerEnrolled,
	}
	member := rafttransport.Member{
		Group: grant.Group, ReplicaSetVersion: grant.InitialReplicaSetVersion,
		MemberID: grant.TargetMember, Node: targetNode, Role: rafttransport.MemberEnrolled,
	}
	return rafttransport.EnrollmentIntent{
		Digest: grant.Digest(), Domain: domain, Peer: peer, Group: grant.Group, Member: member,
		ExpectedRosterDigest: rosterDigest, Grant: grant,
		DirectoryRevision: gatewayEnrollmentDirectoryRevision,
	}, nil
}
