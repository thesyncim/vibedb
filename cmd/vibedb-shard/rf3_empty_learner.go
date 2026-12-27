package main

// This file composes the certified snapshot path for an already running
// empty physical node. Preparation reserves only SQL/schema state. Once the
// source publishes a descriptor after AddLearner, this factory opens the
// durable receiver, streams the artifact, registers the exact checkpoint in
// the node log, and hands the adopted runtime to the shared execution peer.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	rf3DynamicRepositoryMaxBytes        = uint64(1) << 50
	rf3EnrollmentRecoveryTimeout        = 3 * rf3NetworkTimeout
	rf3EnrollmentRecoveryAttemptTimeout = rf3NetworkTimeout
	rf3EnrollmentRecoveryRetryDelay     = 25 * time.Millisecond
)

type rf3DynamicLearnerFactory struct {
	mu          sync.Mutex
	runtime     *rf3NodeRuntime
	owner       *rf3NodeOwner
	root        string
	profile     *rafttransport.PeerTLS
	incarnation uint64
	policy      *serviceauthz.Policy
	gate        *serviceauthz.Gate
	budget      *migrationbudget.Budget
	deadline    rafttransport.DeadlineFunc
	services    map[raftmember.GroupKey]*rf3DynamicLearnerService
	closed      bool
}

type rf3DynamicLearnerService struct {
	service     *snapshottransfer.BootstrapControlService
	repository  *snapshottransfer.Repository
	cursor      *replicatedstate.SnapshotCursorStore
	journal     *snapshottransfer.BootstrapFileJournal
	descriptor  snapshottransfer.Descriptor
	reservation string
	installer   *rf3DynamicLearnerInstaller
}

func newRF3DynamicLearnerFactory(
	runtime *rf3NodeRuntime, owner *rf3NodeOwner, manifest rf3Manifest,
	profile *rafttransport.PeerTLS, policy *serviceauthz.Policy, gate *serviceauthz.Gate,
	budget *migrationbudget.Budget, deadline rafttransport.DeadlineFunc,
) (*rf3DynamicLearnerFactory, error) {
	if runtime == nil || runtime.actionJournal == nil || owner == nil || manifest.ReplicaControl.SourceDataRoot == "" ||
		profile == nil || policy == nil || gate == nil || budget == nil || deadline == nil {
		return nil, nodecontrol.ErrControl
	}
	return &rf3DynamicLearnerFactory{
		runtime: runtime, owner: owner, root: manifest.ReplicaControl.SourceDataRoot,
		profile: profile, incarnation: manifest.NodeIncarnation, policy: policy, gate: gate, budget: budget, deadline: deadline,
		services: make(map[raftmember.GroupKey]*rf3DynamicLearnerService),
	}, nil
}

func (factory *rf3DynamicLearnerFactory) Close() error {
	if factory == nil {
		return nil
	}
	factory.mu.Lock()
	defer factory.mu.Unlock()
	factory.closed = true
	var result error
	for group, item := range factory.services {
		if err := item.close(); err != nil {
			result = errors.Join(result, err)
			continue
		}
		delete(factory.services, group)
	}
	return result
}

func (factory *rf3DynamicLearnerFactory) Unregister(identity raftmember.RuntimeIdentity) error {
	factory.mu.Lock()
	defer factory.mu.Unlock()
	item := factory.services[identity.Group]
	if item == nil {
		return nil
	}
	if item.descriptor.TargetMember != identity.MemberID || item.descriptor.TargetStore != identity.StoreID {
		return nodecontrol.ErrConflict
	}
	if err := factory.runtime.receivers.Remove(context.Background(), item.installer.intent, item.installer.proof); err != nil {
		return err
	}
	if err := item.close(); err != nil {
		return err
	}
	delete(factory.services, identity.Group)
	return nil
}

// Register publishes one real bootstrap service for the exact currently
// activated reservation. It is called by the post-AddLearner descriptor
// path; Prepare/Adopt only activate the receiver reservation and cannot use
// this method without a certified descriptor.
func (factory *rf3DynamicLearnerFactory) Register(
	ctx context.Context, intent gateway.GroupEnrollmentIntent,
	proof gateway.PreparedReplicaProof,
	descriptor snapshottransfer.Descriptor,
) error {
	if factory == nil || ctx == nil || !rf3BootstrapIntentProofMatches(intent, proof) ||
		descriptor.Group != intent.Group || descriptor.TargetMember != intent.Target.Member ||
		descriptor.TargetStore != intent.Target.StoreID || descriptor.TargetIncarnation != intent.Target.NodeIncarnation {
		return nodecontrol.ErrInvalidProof
	}
	if retired, err := factory.sourceRetired(ctx, intent); err != nil {
		return err
	} else if retired {
		return nodecontrol.ErrConflict
	}
	factory.mu.Lock()
	if factory.closed {
		factory.mu.Unlock()
		return nodecontrol.ErrControl
	}
	if prior := factory.services[intent.Group]; prior != nil {
		if prior.descriptor != descriptor {
			factory.mu.Unlock()
			return nodecontrol.ErrConflict
		}
		factory.mu.Unlock()
		return factory.runtime.receivers.Register(ctx, intent, proof, prior.service)
	}
	factory.mu.Unlock()

	service, resources, err := factory.openService(ctx, intent, proof, descriptor)
	if err != nil {
		return err
	}
	if err = persistRF3EnrollmentDescriptor(
		rf3EnrollmentReservationPath(factory.root, intent.IntentID), intent, descriptor,
	); err != nil {
		_ = resources.close()
		return err
	}
	if err = factory.runtime.receivers.Register(ctx, intent, proof, service); err != nil {
		_ = resources.close()
		return err
	}
	factory.mu.Lock()
	if factory.closed {
		factory.mu.Unlock()
		_ = resources.close()
		return nodecontrol.ErrControl
	}
	if prior := factory.services[intent.Group]; prior != nil {
		factory.mu.Unlock()
		_ = resources.close()
		return nil
	}
	factory.services[intent.Group] = resources
	factory.mu.Unlock()
	return nil
}

func (factory *rf3DynamicLearnerFactory) openService(
	ctx context.Context, intent gateway.GroupEnrollmentIntent,
	proof gateway.PreparedReplicaProof,
	descriptor snapshottransfer.Descriptor,
) (*snapshottransfer.BootstrapControlService, *rf3DynamicLearnerService, error) {
	reservationRoot := rf3EnrollmentReservationPath(factory.root, intent.IntentID)
	reservation, found, err := readRF3EnrollmentReservation(reservationRoot)
	if err != nil || !found {
		return nil, nil, nodecontrol.ErrNotPrepared
	}
	if reservation.IntentID != intent.IntentID || reservation.IntentDigest != intent.Digest() ||
		reservation.Group != intent.Group || reservation.TargetMember != intent.Target.Member ||
		reservation.TargetNode != intent.Target.Node || reservation.TargetNodeIncarnation != intent.Target.NodeIncarnation ||
		reservation.TargetStoreID != intent.Target.StoreID || proof.EnrollmentDigest != proof.ComputedEnrollmentDigest() {
		return nil, nil, nodecontrol.ErrConflict
	}
	rawSpec, err := readRF3BoundedFile(filepath.Join(reservationRoot, rf3EnrollmentSpecFile), maxRF3EnrollmentPayloadBytes)
	if err != nil {
		return nil, nil, err
	}
	spec, err := nodecontrol.OpenPreparationSpec(rawSpec)
	if err != nil {
		return nil, nil, err
	}
	if err = spec.ValidateAgainst(intent); err != nil {
		return nil, nil, err
	}
	if len(spec.SourceBootstrap) == 0 || sha256.Sum256(spec.SourceBootstrap) != spec.SourceBootstrapDigest {
		return nil, nil, nodecontrol.ErrStale
	}
	var staticBootstrap pb.Snapshot
	if err = proto.Unmarshal(spec.SourceBootstrap, &staticBootstrap); err != nil ||
		staticBootstrap.GetMetadata() == nil || staticBootstrap.GetMetadata().GetConfState() == nil {
		return nil, nil, errors.Join(nodecontrol.ErrControl, err)
	}
	canonicalBootstrap, err := proto.MarshalOptions{Deterministic: true}.Marshal(&staticBootstrap)
	if err != nil || !bytes.Equal(canonicalBootstrap, spec.SourceBootstrap) {
		return nil, nil, nodecontrol.ErrControl
	}
	sourceNode, sourceAddress, ok := rf3DynamicSource(spec, descriptor.SourceMember)
	if !ok || sourceAddress == "" {
		// Snapshot addresses are explicit input. A peer/control address is not
		// silently reused for bulk transfer.
		return nil, nil, snapshottransfer.ErrBootstrapUnauthorized
	}
	if descriptor.SchemaGeneration != reservation.SQL.Binding.Authority.SchemaGeneration ||
		descriptor.TargetMember != reservation.SQL.Binding.MemberID ||
		descriptor.TargetStore != reservation.SQL.Binding.StoreID {
		return nil, nil, nodecontrol.ErrConflict
	}
	repository, err := snapshottransfer.OpenRepository(filepath.Join(reservationRoot, "snapshot-repository"), snapshottransfer.Limits{
		MaxArtifacts: 1, MaxArtifactBytes: rf3DynamicRepositoryMaxBytes,
		MaxDiskBytes: rf3DynamicRepositoryMaxBytes + snapshottransfer.DescriptorBytes + 2<<20,
		Budget:       factory.budget,
	})
	if err != nil {
		return nil, nil, err
	}
	cursor, err := replicatedstate.OpenSnapshotCursorStore(filepath.Join(reservationRoot, "snapshot.cursor"))
	if err != nil {
		_ = repository.Close()
		return nil, nil, err
	}
	journal, err := snapshottransfer.OpenBootstrapFileJournal(filepath.Join(reservationRoot, "bootstrap-journal"), 4)
	if err != nil {
		_ = cursor.Close()
		_ = repository.Close()
		return nil, nil, err
	}
	snapshotIO := func() time.Time { return time.Now().Add(rf3SnapshotBootstrapTimeout) }
	opener := rafttransport.TLSSnapshotStreamOpener{
		TLS: factory.profile,
		Open: func(openCtx context.Context, node rafttransport.NodeID) (net.Conn, error) {
			if node != sourceNode {
				return nil, snapshottransfer.ErrBootstrapUnauthorized
			}
			conn, err := (&net.Dialer{Timeout: rf3NetworkTimeout}).DialContext(openCtx, "tcp", sourceAddress)
			if err != nil {
				return nil, fmt.Errorf("snapshot source %s: %w", sourceAddress, err)
			}
			return conn, nil
		},
		HandshakeDeadline: factory.deadline,
	}
	receiver := &snapshottransfer.Receiver{Repository: repository, Opener: opener, Budget: factory.budget,
		ReadDeadline: snapshotIO, WriteDeadline: snapshotIO}
	installer := &rf3DynamicLearnerInstaller{
		factory: factory, intent: intent, proof: proof, spec: spec,
		reservationRoot: reservationRoot, repository: repository, cursor: cursor,
		base: reservation.SQL, applyIdentity: reservation.Apply, staticBootstrap: &staticBootstrap,
	}
	service, err := snapshottransfer.NewBootstrapControlService(snapshottransfer.BootstrapControlOptions{
		Journal: journal, Receiver: receiver, Installer: installer, Releaser: repository,
		Authorize: func(identity rafttransport.PeerIdentity, request snapshottransfer.BootstrapRequest) bool {
			return identity.TrustDomain == factory.profile.LocalIdentity().TrustDomain &&
				factory.gate.Check(identity.Node, factory.gate.Generation(), serviceauthz.CapabilityTopology) == serviceauthz.DecisionAllow &&
				request.Descriptor.Group == intent.Group && request.Descriptor.TargetMember == intent.Target.Member &&
				request.Descriptor.TargetStore == intent.Target.StoreID && request.Descriptor.TargetIncarnation == intent.Target.NodeIncarnation
		},
		SourceNode: func(candidate snapshottransfer.Descriptor) (rafttransport.NodeID, bool) {
			return sourceNode, candidate.Group == descriptor.Group && candidate.SourceMember == descriptor.SourceMember
		},
		ReadDeadline: snapshotIO, WriteDeadline: snapshotIO, MaxConcurrent: 1,
	})
	if err != nil {
		_ = journal.Close()
		_ = cursor.Close()
		_ = repository.Close()
		return nil, nil, err
	}
	resources := &rf3DynamicLearnerService{service: service, repository: repository, cursor: cursor, journal: journal,
		descriptor: descriptor, reservation: reservationRoot, installer: installer}
	return service, resources, nil
}

func rf3DynamicSource(spec nodecontrol.PreparationSpec, member uint64) (rafttransport.NodeID, string, bool) {
	for _, candidate := range spec.InitialVoters {
		if candidate.MemberID == member {
			return candidate.Node, candidate.SnapshotAddress, true
		}
	}
	return rafttransport.NodeID{}, "", false
}

func (resources *rf3DynamicLearnerService) close() error {
	if resources == nil {
		return nil
	}
	if err := resources.installer.close(); err != nil {
		return err
	}
	return errors.Join(resources.journal.Close(), resources.cursor.Close(), resources.repository.Close())
}
