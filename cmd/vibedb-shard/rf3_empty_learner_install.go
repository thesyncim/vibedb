package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type rf3DynamicLearnerInstaller struct {
	mu              sync.Mutex
	factory         *rf3DynamicLearnerFactory
	intent          gateway.GroupEnrollmentIntent
	proof           gateway.PreparedReplicaProof
	spec            nodecontrol.PreparationSpec
	reservationRoot string
	repository      *snapshottransfer.Repository
	cursor          *replicatedstate.SnapshotCursorStore
	base            clusterdriver.ReplicatedShardStoreIdentity
	applyIdentity   clusterdriver.ReplicatedApplyIdentity
	staticBootstrap *pb.Snapshot
	installed       *raftmember.RuntimeIdentity
	recovery        *nodecontrol.BootstrapReadReply
	settlement      snapshottransfer.LearnerInstallSettlement
	database        *sqldriver.Database
}

func (installer *rf3DynamicLearnerInstaller) close() error {
	if installer == nil {
		return nil
	}
	installer.mu.Lock()
	defer installer.mu.Unlock()
	return installer.settleLocked()
}

// A failed transfer can retain a stage reference to the database. Close that
// owner first, and keep every unfinished owner reachable until cleanup succeeds.
// Only a successful shared-runtime adoption transfers database ownership away.
func (installer *rf3DynamicLearnerInstaller) settleLocked() error {
	if err := installer.settlement.Close(); err != nil {
		return err
	}
	if installer.database != nil {
		if err := installer.database.Close(); err != nil {
			return err
		}
		installer.database = nil
	}
	return nil
}

func (installer *rf3DynamicLearnerInstaller) ObserveInstalled(
	_ context.Context, descriptor snapshottransfer.Descriptor,
) (raftmember.RuntimeIdentity, bool, error) {
	installer.mu.Lock()
	defer installer.mu.Unlock()
	if installer.installed == nil || installer.installed.Group != descriptor.Group ||
		installer.installed.MemberID != descriptor.TargetMember || installer.installed.StoreID != descriptor.TargetStore ||
		installer.installed.NodeIncarnation != descriptor.TargetIncarnation {
		return raftmember.RuntimeIdentity{}, false, nil
	}
	return *installer.installed, true, nil
}

// RecoverInstalled repairs the process-local runtime after a crash that
// happened after the node-log checkpoint and shared peer publication.  It
// reopens the exact reserved SQL/apply identities, verifies the node-log
// checkpoint against the durable descriptor, and publishes the runtime only
// through the same shared peer path used by a first install.
func (installer *rf3DynamicLearnerInstaller) RecoverInstalled(
	ctx context.Context, descriptor snapshottransfer.Descriptor,
) error {
	if installer == nil || installer.factory == nil || ctx == nil {
		return nodecontrol.ErrControl
	}
	installer.mu.Lock()
	defer installer.mu.Unlock()
	return installer.recoverInstalledLocked(ctx, descriptor)
}

func (installer *rf3DynamicLearnerInstaller) recoverInstalledLocked(ctx context.Context, descriptor snapshottransfer.Descriptor) error {
	if err := installer.settleLocked(); err != nil {
		return err
	}
	if retired, err := installer.factory.sourceRetired(ctx, installer.intent); err != nil {
		return err
	} else if retired {
		return nodecontrol.ErrConflict
	}
	if installer.installed != nil {
		if installer.installed.Group == descriptor.Group && installer.installed.MemberID == descriptor.TargetMember &&
			installer.installed.StoreID == descriptor.TargetStore && installer.installed.NodeIncarnation == descriptor.TargetIncarnation {
			return nil
		}
		return nodecontrol.ErrConflict
	}
	runtime, apply, found, err := installer.recoverRuntime(ctx, descriptor)
	if err != nil || !found {
		return err
	}
	actual := runtime.Identity()
	grant, _, err := installer.factory.runtime.grants.Register(descriptor.Group, filepath.Join(installer.reservationRoot, "membership-grant"))
	if err != nil {
		return errors.Join(err, runtime.Close())
	}
	publication, err := runtime.Publication()
	if err != nil {
		return errors.Join(err, runtime.Close())
	}
	if installer.recovery != nil {
		grant, err = installer.factory.runtime.grants.Recover(descriptor.Group, publication, installer.recovery)
		if err != nil {
			return errors.Join(err, runtime.Close())
		}
	}
	roster, command, err := rf3RecoveredRoster(installer.spec, descriptor, publication, installer.intent.ExpectedCommand, installer.recovery, grant)
	var recoveredPeers []rafttransport.PhysicalPeer
	if installer.recovery == nil {
		var recovered rf3EnrollmentRoster
		recovered, err = installer.retainedRoster(descriptor, publication)
		roster, recoveredPeers = recovered.members, recovered.peers
	}
	if err != nil {
		return errors.Join(err, runtime.Close())
	}
	profile, err := apply.CapacityQualificationProfile()
	if err == nil {
		if installer.recovery != nil {
			command, err = rf3RecoveredCommand(command, profile.Binding.Authority.SchemaGeneration, profile.RelationManifestDigest)
		} else {
			authority := profile.Binding.Authority
			command = raftservice.CommandFence{ReplicaSetVersion: publication.ReplicaSetVersion,
				ActivePolicyGeneration: authority.ActivePolicyGeneration, ProtectionEpoch: authority.ProtectionEpoch,
				OwnershipEpoch: authority.OwnershipEpoch, SchemaGeneration: authority.SchemaGeneration,
				RoutingVersion: authority.RoutingVersion, RouteGeneration: authority.RouteGeneration,
				RelationManifestDigest: profile.RelationManifestDigest}
		}
	}
	if err != nil {
		return errors.Join(err, runtime.Close())
	}
	// The retained roster supplies historical member mappings needed to
	// replay an already committed removal. Current placement supplies any
	// later peers and the current command fence.
	err = installer.enrollCertifiedRosterPeers(ctx, roster)
	if err != nil {
		err = fmt.Errorf("recover certified physical roster: %w", err)
	} else if err = rf3EnrollRetainedPeers(ctx, installer.factory.runtime.peer.Transport(), installer.factory.runtime.registry, recoveredPeers); err != nil {
		err = fmt.Errorf("recover retained physical roster: %w", err)
	}
	if installer.recovery != nil {
		if err == nil {
			err = installer.enrollRecoveryPeers(ctx)
		}
	}
	if err != nil {
		_ = runtime.Close()
		return err
	}
	rollbackServices, err := installer.registerDonorServices(actual, apply)
	if err != nil {
		return errors.Join(err, runtime.Close())
	}
	if err = installer.factory.runtime.RegisterExecutionGroupWithGrant(roster, raftservice.ExecutionGroup{
		Runtime: runtime, Identity: actual, Command: command, Read: apply, Recovery: apply,
	}, grant); err != nil {
		return errors.Join(err, rollbackServices(), runtime.Close())
	}
	installer.installed = &actual
	return nil
}

// retainedRoster uses the same authenticated enrollment chain as original
// members. Local ConfState is the authority for roles; receipts only map IDs
// to physical peers, including successors of this member's initial roster.
func (installer *rf3DynamicLearnerInstaller) retainedRoster(descriptor snapshottransfer.Descriptor, publication raftmodel.Publication) (rf3EnrollmentRoster, error) {
	store, err := openRF3EnrollmentPeerStore(installer.factory.root)
	if err != nil {
		return rf3EnrollmentRoster{}, err
	}
	manifest := rf3Manifest{MemberCount: 3,
		Route:          rf3ManifestGroupRoute{Group: descriptor.Group, MembershipGrantPath: filepath.Join(installer.reservationRoot, "membership-grant")},
		EnrolledTarget: &rf3ManifestEnrolledTarget{MemberID: descriptor.TargetMember, NodeID: installer.spec.Target.Node, PeerAddress: installer.spec.Target.PeerAddress}}
	for index, member := range installer.spec.InitialVoters {
		manifest.Members[index] = rf3ManifestMember{MemberID: member.MemberID, NodeID: member.Node, PeerAddress: member.PeerAddress}
	}
	return rf3RecoveredEnrollmentRoster(manifest, descriptor.Group, descriptor.TargetMember, publication, store.snapshot())
}

func rf3EnrollRetainedPeers(ctx context.Context, enroller rf3PhysicalPeerEnroller, registry *rafttransport.StaticRegistry, peers []rafttransport.PhysicalPeer) error {
	for _, peer := range peers {
		intent := rafttransport.EnrollmentIntent{Domain: peer.TrustDomain, Digest: peer.EnrollmentDigest,
			Peer: peer, DirectoryRevision: registry.PeerDirectoryRevision()}
		verifier := rafttransport.EnrollmentVerifierFunc(func(candidate rafttransport.EnrollmentIntent) error {
			// Distinct group receipts can certify the same physical identity.
			// rf3EnrollPhysicalPeer retains its first directory proof; that
			// provenance does not change the identity certified by this receipt.
			if candidate.Group != (raftmember.GroupKey{}) || !sameRF3PhysicalPeerIdentity(candidate.Peer, peer) {
				return nodecontrol.ErrStale
			}
			return nil
		})
		if err := rf3EnrollPhysicalPeer(ctx, enroller, registry, intent, verifier); err != nil {
			return fmt.Errorf("retained physical peer %x incarnation=%d revision=%d local=%t: %w", peer.NodeID, peer.Incarnation, peer.Revision, peer.NodeID == registry.LocalNode(), err)
		}
	}
	return nil
}

// recoverRuntime uses the authenticated node registration as the installation
// commit point. The local receipt may be absent if the process died before
// publication; in that case only the original certified checkpoint can prove
// the install. A receipt permits later checkpoints, which must never be reset
// to the snapshot that originally enrolled this member.
func (installer *rf3DynamicLearnerInstaller) recoverRuntime(
	ctx context.Context, descriptor snapshottransfer.Descriptor,
) (*raftmember.Runtime, *clusterdriver.ReplicatedApply, bool, error) {
	identity, receiptFound, err := readRF3EnrollmentRuntime(installer.reservationRoot, installer.intent, installer.proof, descriptor)
	if err != nil {
		return nil, nil, false, fmt.Errorf("read recovered enrollment receipt: %w", err)
	}
	registered, found := installer.factory.owner.store.GroupByID(descriptor.Group.GroupID)
	if found {
		previous, err := registered.Descriptor()
		if err != nil {
			return nil, nil, false, err
		}
		if previous.MemberID != descriptor.TargetMember || previous.StoreID != descriptor.TargetStore {
			retired, err := installer.factory.owner.descriptorRetired(ctx, previous)
			if err != nil {
				return nil, nil, false, err
			}
			if !retired {
				return nil, nil, false, nodecontrol.ErrConflict
			}
			found = false
		}
	}
	if !found {
		if receiptFound || installer.recovery != nil {
			return nil, nil, false, nodecontrol.ErrJournalCorrupt
		}
		return nil, nil, false, nil
	}
	group, err := installer.factory.owner.group(installer.base.Binding)
	if err != nil {
		return nil, nil, false, err
	}
	incarnation, err := group.NodeIncarnation()
	if err != nil || incarnation != descriptor.TargetIncarnation {
		return nil, nil, false, errors.Join(nodecontrol.ErrConflict, err)
	}
	checkpoint, err := group.Snapshot()
	if err != nil {
		return nil, nil, false, err
	}
	expectedConfState := &pb.ConfState{Voters: []uint64{
		installer.spec.InitialVoters[0].MemberID, installer.spec.InitialVoters[1].MemberID,
		installer.spec.InitialVoters[2].MemberID,
	}, Learners: []uint64{descriptor.TargetMember}}
	if !rf3RecoveredCheckpointMatches(checkpoint, descriptor, expectedConfState, receiptFound) {
		return nil, nil, false, nodecontrol.ErrStale
	}
	// Snapshot-target opens are for incomplete transfer staging. Once the
	// registration is durable the ordinary retained-log opener must recover
	// SQL progress, including checkpoint rotation and schema settlement.
	_, _, database, apply, err := openRF3RetainedApply(filepath.Join(installer.reservationRoot, "member.vdb"),
		group, installer.base, installer.applyIdentity, clusterdriver.ReplicatedOpenOptions{
			WriterLockContext: ctx, WriterLockDeadline: installer.factory.deadline(),
		})
	if err != nil {
		return nil, nil, false, err
	}
	runtime, err := installer.factory.owner.adoptRegistered(group, database, apply)
	if err != nil {
		if runtime != nil {
			return nil, nil, false, errors.Join(err, runtime.Close())
		}
		return nil, nil, false, errors.Join(err, apply.Close(), database.Close())
	}
	actual := runtime.Identity()
	expectedIdentity := identity
	// The retained opener authenticates any published schema successor. Its
	// local generation can still lag the current catalog while Raft catches up;
	// the enrollment receipt fences the immutable replica identity, not schema.
	expectedIdentity.RelationManifestDigest = actual.RelationManifestDigest
	if actual.Group != descriptor.Group || actual.MemberID != descriptor.TargetMember ||
		actual.StoreID != descriptor.TargetStore || actual.NodeIncarnation != descriptor.TargetIncarnation ||
		receiptFound && actual != expectedIdentity {
		return nil, nil, false, errors.Join(nodecontrol.ErrConflict, runtime.Close())
	}
	if !receiptFound {
		if err = persistRF3EnrollmentRuntime(installer.reservationRoot, installer.intent, installer.proof, descriptor, actual); err != nil {
			return nil, nil, false, errors.Join(fmt.Errorf("persist recovered enrollment receipt: %w", err), runtime.Close())
		}
	}
	return runtime, apply, true, nil
}

func rf3RecoveredCheckpointMatches(checkpoint *pb.Snapshot, descriptor snapshottransfer.Descriptor, initial *pb.ConfState, receiptFound bool) bool {
	metadata := checkpoint.GetMetadata()
	if metadata == nil || metadata.GetConfState() == nil || metadata.GetIndex() < descriptor.SnapshotIndex || metadata.GetTerm() < descriptor.SnapshotTerm {
		return false
	}
	if metadata.GetIndex() == descriptor.SnapshotIndex {
		return metadata.GetTerm() == descriptor.SnapshotTerm && metadata.GetConfState().Equivalent(initial) == nil
	}
	return receiptFound
}

func rf3RecoveredCommand(command raftservice.CommandFence, schema uint64, manifest replication.Digest) (raftservice.CommandFence, error) {
	if !command.Valid() || schema == 0 || schema > command.SchemaGeneration || manifest == (replication.Digest{}) ||
		schema == command.SchemaGeneration && manifest != command.RelationManifestDigest {
		return command, nodecontrol.ErrStale
	}
	// Retain current placement fences, but expose only the schema durably
	// selected by this replica. The owner advances it after Raft schema replay.
	command.SchemaGeneration, command.RelationManifestDigest = schema, manifest
	return command, nil
}

func (installer *rf3DynamicLearnerInstaller) InstallPublishedLearner(
	ctx context.Context, descriptor snapshottransfer.Descriptor,
) (raftmember.RuntimeIdentity, error) {
	if installer == nil || installer.factory == nil || ctx == nil {
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrControl
	}
	installer.mu.Lock()
	defer installer.mu.Unlock()
	if descriptor.Group != installer.intent.Group || descriptor.TargetMember != installer.intent.Target.Member ||
		descriptor.TargetStore != installer.intent.Target.StoreID || descriptor.TargetIncarnation != installer.intent.Target.NodeIncarnation {
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrStale
	}
	if retired, err := installer.factory.sourceRetired(ctx, installer.intent); err != nil {
		return raftmember.RuntimeIdentity{}, err
	} else if retired {
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrConflict
	}
	if installer.installed != nil {
		return *installer.installed, nil
	}
	if err := installer.recoverInstalledLocked(ctx, descriptor); err != nil {
		return raftmember.RuntimeIdentity{}, err
	}
	if installer.installed != nil {
		return *installer.installed, nil
	}
	planManifest, err := installer.repository.ManifestContext(ctx, descriptor)
	if err != nil {
		return raftmember.RuntimeIdentity{}, err
	}
	database, err := clusterdriver.OpenReplicatedSnapshotTarget(filepath.Join(installer.reservationRoot, "member.vdb"),
		installer.base, installer.applyIdentity, clusterdriver.ReplicatedOpenOptions{
			WriterLockContext: ctx, WriterLockDeadline: installer.factory.deadline(),
		})
	if err != nil {
		return raftmember.RuntimeIdentity{}, err
	}
	installer.database = database
	plan := snapshottransfer.LearnerInstallPlan{
		Repository: installer.repository, Descriptor: descriptor, Cursor: installer.cursor,
		Database: database, Context: ctx, Budget: installer.factory.budget,
		SQLIdentity: installer.base, ApplyOptions: replicatedApplyOptions(installer.applyIdentity),
		StageOptions: replicatedstate.SnapshotArtifactStageOptions{}, StaticBootstrap: installer.staticBootstrap,
		ExpectedConfState: planManifest.State.ConfState,
		Settlement:        &installer.settlement,
		NodeInstall:       installer.installNode,
	}
	identity, err := snapshottransfer.InstallPublishedLearner(plan)
	if err != nil {
		return raftmember.RuntimeIdentity{}, errors.Join(err, installer.settleLocked())
	}
	installer.database = nil
	installer.installed = &identity
	return identity, nil
}

func (installer *rf3DynamicLearnerInstaller) installNode(
	ctx context.Context, descriptor snapshottransfer.Descriptor,
	manifest replicatedstate.SnapshotArtifactManifest, snapshot *pb.Snapshot,
	database *sqldriver.Database, apply *clusterdriver.ReplicatedApply,
) (raftmember.RuntimeIdentity, error) {
	// The callback is entered after snapshottransfer has activated the exact
	// SQL apply image. Build the node descriptor from that authenticated apply
	// identity; no path or key is accepted from the controller payload.
	if installer == nil || ctx == nil || database == nil || apply == nil || snapshot == nil {
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrControl
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return raftmember.RuntimeIdentity{}, err
	}
	descriptorForNode := raftstore.GroupDescriptor{
		TopologyRecoveryEpoch: profile.Binding.TopologyRecoveryEpoch,
		AllocationGeneration:  profile.Binding.AllocationGeneration, MemberID: profile.Binding.MemberID,
		GroupID: profile.Binding.GroupID, ShardIncarnation: profile.Binding.ShardIncarnation,
		StoreID: profile.Binding.StoreID, Distribution: profile.Binding.Distribution, Shard: profile.Binding.Shard,
	}
	if descriptorForNode.GroupID != descriptor.Group.GroupID || descriptorForNode.StoreID != descriptor.TargetStore ||
		descriptorForNode.MemberID != descriptor.TargetMember {
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrConflict
	}
	if snapshot.GetMetadata() == nil || !proto.Equal(snapshot.GetMetadata().GetConfState(), manifest.State.ConfState) ||
		descriptor.SnapshotIndex != manifest.State.Applied || descriptor.SnapshotTerm != manifest.State.LastTerm {
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrStale
	}
	runtime, err := installer.factory.owner.registerAndAdoptDynamic(
		descriptorForNode, snapshot, descriptor.TargetIncarnation, database, apply,
	)
	if err != nil {
		if runtime != nil {
			_ = runtime.Close()
		}
		return raftmember.RuntimeIdentity{}, err
	}
	identity := runtime.Identity()
	if identity.Group != descriptor.Group || identity.MemberID != descriptor.TargetMember ||
		identity.StoreID != descriptor.TargetStore || identity.NodeIncarnation != descriptor.TargetIncarnation {
		_ = runtime.Close()
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrConflict
	}
	roster := rf3DynamicRoster(installer.spec, descriptor)
	if len(roster) != 4 {
		_ = runtime.Close()
		return raftmember.RuntimeIdentity{}, nodecontrol.ErrControl
	}
	// Persist installation evidence before the runtime can advance its Raft
	// checkpoint. Recovery can then distinguish a completed install from an
	// interrupted transfer even if publication or the response fails.
	if err = persistRF3EnrollmentRuntime(installer.reservationRoot, installer.intent, installer.proof, descriptor, identity); err != nil {
		_ = runtime.Close()
		return raftmember.RuntimeIdentity{}, err
	}
	if err = installer.enrollCertifiedRosterPeers(ctx); err != nil {
		_ = runtime.Close()
		return raftmember.RuntimeIdentity{}, err
	}
	grant, _, err := installer.factory.runtime.grants.Register(descriptor.Group, filepath.Join(installer.reservationRoot, "membership-grant"))
	if err != nil {
		return raftmember.RuntimeIdentity{}, errors.Join(err, runtime.Close())
	}
	rollbackServices, err := installer.registerDonorServices(identity, apply)
	if err != nil {
		return raftmember.RuntimeIdentity{}, errors.Join(err, runtime.Close())
	}
	if err = installer.factory.runtime.RegisterExecutionGroupWithGrant(roster, raftservice.ExecutionGroup{
		Runtime: runtime, Identity: identity, Command: installer.intent.ExpectedCommand,
		Read: apply, Recovery: apply,
	}, grant); err != nil {
		return raftmember.RuntimeIdentity{}, errors.Join(err, rollbackServices(), runtime.Close())
	}
	return identity, nil
}

var _ snapshottransfer.BootstrapInstaller = (*rf3DynamicLearnerInstaller)(nil)
