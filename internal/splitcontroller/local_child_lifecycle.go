package splitcontroller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// ChildRuntimeAdopter is the live multi-Raft ownership boundary. AdoptChild
// must take ownership of runtime only when it returns nil. A failed call leaves
// ownership with the caller so it can close the runtime before recovery.
type ChildRuntimeAdopter interface {
	AdoptSplitChild(context.Context, OperationID, uint8, PreparedChildRuntime) error
}

// PreparedChildRuntime keeps the adopted Runtime and its exact activated
// state-machine read capabilities in one ownership handoff. These references
// all originate from the same certified child activation.
type PreparedChildRuntime struct {
	Runtime *raftmember.Runtime
	Apply   *clusterdriver.ReplicatedApply
	// WAL is the exact file handle adopted into Runtime at this certified
	// handoff. Serving metadata may borrow it; ownership stays with Runtime.
	// Nil when the child uses the shared node-wide NodeStore WAL.
	WAL *raftstore.Store
	// NodeGroup is the exact shared NodeStore group view adopted into Runtime
	// when the child uses the node-wide WAL. Ownership of NodeStore stays with
	// the node owner.
	NodeGroup *raftstore.GroupView
}

// LocalChildLifecycleOptions freezes every local resource needed to transfer a
// sealed, non-serving child into its final Raft group. The SQL stage and
// database are the exact exclusive handles opened for the child's final store;
// no row image is copied at this boundary.
type LocalChildLifecycleOptions struct {
	Child    uint8
	Replica  *ChildReplicaTarget
	Stage    *clusterdriver.ReplicatedChildStage
	Database *sqldriver.Database

	StaticBootstrap *pb.Snapshot
	ArtifactOptions replicatedstate.SnapshotArtifactOptions

	// NodeStore is the optional shared node-wide WAL. When non-nil, split
	// children register their Raft group directly into NodeStore instead of
	// opening a standalone per-child WAL file.
	NodeStore *raftstore.NodeStore
	// NodeSequencer is the optional sequencer owning NodeStore. When NodeStore
	// is owned by a sequencer, registration, retirement, and runtime adoption
	// submit through NodeSequencer.
	NodeSequencer *raftstore.NodeSubmissionSequencer
	// NodeCheckpoints and NodeCheckpointOptions optionally configure periodic
	// checkpointing on adopted NodeStore-backed runtimes.
	NodeCheckpoints       *raftmember.NodeCheckpointCoordinator
	NodeCheckpointOptions raftmember.NodeCheckpointOptions

	WALPath               string
	WALIdentity           raftstore.Identity
	WALKey                raftstore.Key
	WALOptions            raftstore.Options
	TopologyRecoveryEpoch uint64
	Authority             clusterdriver.ReplicatedAuthorityProfile
	SQL                   clusterdriver.ReplicatedShardStoreIdentity

	Adopter ChildRuntimeAdopter
}

// LocalChildLifecycle executes the three ownership-changing child actions in
// order. Durable SQL and WAL authorities remain the recovery journal; these
// process-local pointers only prevent duplicate ownership inside one process.
type LocalChildLifecycle struct {
	mu sync.Mutex

	options           LocalChildLifecycleOptions
	activation        clusterdriver.ReplicatedChildActivation
	certificateDigest [32]byte
	wal               *raftstore.Store
	nodeGroup         *raftstore.GroupView
	adopted           raftmember.RuntimeIdentity
	applyID           clusterdriver.ReplicatedApplyIdentity
	profile           clusterdriver.ReplicatedApplyCapacityProfile
	walBinding        clusterdriver.ReplicatedShardStoreBinding
}

func NewLocalChildLifecycle(options LocalChildLifecycleOptions) (*LocalChildLifecycle, error) {
	if options.Stage == nil || options.Database == nil || options.StaticBootstrap == nil ||
		options.Adopter == nil || options.Child >= autosplit.MaxSplitChildren ||
		options.TopologyRecoveryEpoch == 0 || options.SQL.LogID == ([16]byte{}) {
		return nil, ErrRuntimeStore
	}
	if options.NodeStore == nil {
		if options.NodeSequencer != nil || options.WALPath == "" ||
			!filepath.IsAbs(options.WALPath) || filepath.Clean(options.WALPath) != options.WALPath {
			return nil, ErrRuntimeStore
		}
	} else {
		if options.WALPath != "" && (!filepath.IsAbs(options.WALPath) || filepath.Clean(options.WALPath) != options.WALPath) {
			return nil, ErrRuntimeStore
		}
		node := options.NodeStore.NodeIdentity()
		if node.ClusterID != options.WALIdentity.ClusterID || node.ClusterIncarnation != options.WALIdentity.ClusterIncarnation {
			return nil, ErrRuntimeStore
		}
		if options.NodeSequencer != nil && !options.NodeSequencer.Owns(options.NodeStore) {
			return nil, ErrRuntimeStore
		}
	}
	if err := replicatedstate.ValidateSnapshotArtifactOptions(options.ArtifactOptions); err != nil {
		return nil, errors.Join(ErrRuntimeStore, err)
	}
	options.StaticBootstrap = proto.Clone(options.StaticBootstrap).(*pb.Snapshot)
	if options.Replica != nil {
		copy := *options.Replica
		copy.SQL = options.Replica.SQL.Clone()
		options.Replica = &copy
	}
	options.WALPath = strings.Clone(options.WALPath)
	options.WALIdentity.Distribution = strings.Clone(options.WALIdentity.Distribution)
	options.WALIdentity.Shard = strings.Clone(options.WALIdentity.Shard)
	options.WALKey.ID = strings.Clone(options.WALKey.ID)
	options.WALKey.Wrapped = bytes.Clone(options.WALKey.Wrapped)
	options.SQL = options.SQL.Clone()
	return &LocalChildLifecycle{options: options}, nil
}

// ExecuteActivateChild performs the O(1) certified-image handoff into normal
// replicated apply. An exact retry in the same process is a read-only proof
// even after this replica has advanced to WAL creation or runtime adoption
// while a peer replica still needs activation; after a crash
// OpenReplicatedChildStage reconstructs the durable activation intent and
// Activate settles the same state.
func (l *LocalChildLifecycle) ExecuteActivateChild(
	plan *Plan,
	certificate rangesplit.CutoverCertificate,
) error {
	if l == nil || plan == nil {
		return ErrInvalidPlan
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	target, ok := plan.Target(l.options.Child)
	if !ok || !l.matchesTarget(target) ||
		plan.partitioner.VerifyCutoverCertificate(certificate) != nil {
		return ErrTopologyConflict
	}
	if l.adopted != (raftmember.RuntimeIdentity{}) {
		return l.validateAdopted(target, certificate)
	}
	if l.activation.Apply != nil {
		if err := l.validateActivation(target, certificate); err != nil {
			return err
		}
		if (l.wal != nil || l.nodeGroup != nil) && l.walBinding != l.options.SQL.Binding {
			return ErrTopologyConflict
		}
		return nil
	}
	if l.wal != nil || l.nodeGroup != nil {
		return ErrTopologyConflict
	}
	activation, err := l.options.Stage.Activate(
		certificate, l.options.StaticBootstrap, l.options.ArtifactOptions,
	)
	if err != nil {
		return err
	}
	l.activation = activation
	l.certificateDigest = certificate.Digest()
	l.applyID = activation.ApplyIdentity
	l.profile, err = activation.Apply.CapacityQualificationProfile()
	if err != nil {
		return err
	}
	return l.validateActivation(target, certificate)
}

// ExecuteCreateChildWAL publishes or reopens the exact immutable WAL base. It
// never mints a runtime incarnation and therefore remains non-serving. Replays
// for the same verified cutover certificate succeed read-only after WAL
// creation or runtime adoption so partial multi-replica waves converge.
func (l *LocalChildLifecycle) ExecuteCreateChildWAL(
	plan *Plan,
	certificate rangesplit.CutoverCertificate,
) error {
	if l == nil || plan == nil {
		return ErrInvalidPlan
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	target, ok := plan.Target(l.options.Child)
	if !ok || !l.matchesTarget(target) ||
		plan.partitioner.VerifyCutoverCertificate(certificate) != nil {
		return ErrTopologyConflict
	}
	if l.adopted != (raftmember.RuntimeIdentity{}) {
		return l.validateAdopted(target, certificate)
	}
	if l.validateActivation(target, certificate) != nil {
		return ErrTopologyConflict
	}
	if l.nodeGroup != nil {
		binding, err := raftmember.BindingFromNodeGroup(l.nodeGroup, l.options.Authority)
		if err != nil || binding != l.options.SQL.Binding || l.walBinding != l.options.SQL.Binding {
			return errors.Join(ErrTopologyConflict, err)
		}
		return nil
	}
	if l.wal != nil {
		binding, err := raftmember.BindingFromWAL(l.wal, l.options.Authority)
		if err != nil || binding != l.options.SQL.Binding || l.walBinding != l.options.SQL.Binding {
			return errors.Join(ErrTopologyConflict, err)
		}
		return nil
	}
	if l.options.NodeStore != nil {
		group, binding, err := l.registerStagedNodeGroupLocked()
		if err != nil {
			return err
		}
		l.nodeGroup = group
		l.walBinding = binding
		return nil
	}
	wal, err := raftmember.OpenOrCreateStagedChildWAL(
		l.options.WALPath, l.options.WALIdentity, l.options.WALKey,
		l.options.TopologyRecoveryEpoch, l.options.Authority, l.options.SQL,
		l.activation, l.options.WALOptions,
	)
	if err != nil {
		return err
	}
	l.wal = wal
	l.walBinding, err = raftmember.BindingFromWAL(wal, l.options.Authority)
	if err != nil {
		return err
	}
	return nil
}

func (l *LocalChildLifecycle) registerStagedNodeGroupLocked() (*raftstore.GroupView, clusterdriver.ReplicatedShardStoreBinding, error) {
	planned, err := raftmember.BindingForNewWAL(l.options.WALIdentity, l.options.TopologyRecoveryEpoch, l.options.Authority)
	if err != nil {
		return nil, clusterdriver.ReplicatedShardStoreBinding{}, err
	}
	if l.options.SQL.Binding != planned || l.options.SQL.LogID == ([16]byte{}) {
		return nil, clusterdriver.ReplicatedShardStoreBinding{}, raftmember.ErrBindingMismatch
	}
	descriptor := raftstore.GroupDescriptor{
		TopologyRecoveryEpoch: l.options.TopologyRecoveryEpoch,
		AllocationGeneration:  l.options.WALIdentity.AllocationGeneration,
		MemberID:              l.options.WALIdentity.MemberID,
		GroupID:               l.options.WALIdentity.GroupID,
		ShardIncarnation:      l.options.WALIdentity.ShardIncarnation,
		StoreID:               l.options.WALIdentity.StoreID,
		Distribution:          l.options.WALIdentity.Distribution,
		Shard:                 l.options.WALIdentity.Shard,
	}
	if existing, ok := l.options.NodeStore.GroupByID(descriptor.GroupID); ok {
		gotDesc, descErr := existing.Descriptor()
		wantDesc := descriptor
		wantDesc.LogKey = gotDesc.LogKey
		if descErr != nil || gotDesc != wantDesc {
			return nil, clusterdriver.ReplicatedShardStoreBinding{}, errors.Join(raftmember.ErrBindingMismatch, descErr)
		}
		binding, bindErr := l.verifyNodeGroupBinding(existing)
		if bindErr != nil {
			return nil, clusterdriver.ReplicatedShardStoreBinding{}, bindErr
		}
		return existing, binding, nil
	}
	if l.options.NodeSequencer != nil {
		var submission raftstore.Submission
		if err = submission.Initialize(); err != nil {
			return nil, clusterdriver.ReplicatedShardStoreBinding{}, err
		}
		if err = submission.PrepareRegisterGroupWithSnapshot(descriptor, l.activation.SnapshotBase); err != nil {
			return nil, clusterdriver.ReplicatedShardStoreBinding{}, err
		}
		if _, err = l.options.NodeSequencer.TrySubmit(&submission); err != nil {
			return nil, clusterdriver.ReplicatedShardStoreBinding{}, err
		}
		if _, err = submission.Wait(); err != nil {
			return nil, clusterdriver.ReplicatedShardStoreBinding{}, err
		}
	} else {
		if _, err = l.options.NodeStore.RegisterGroupWithSnapshot(descriptor, l.activation.SnapshotBase); err != nil {
			return nil, clusterdriver.ReplicatedShardStoreBinding{}, err
		}
	}
	group, ok := l.options.NodeStore.GroupByID(descriptor.GroupID)
	if !ok {
		return nil, clusterdriver.ReplicatedShardStoreBinding{}, ErrRuntimeStore
	}
	binding, err := l.verifyNodeGroupBinding(group)
	if err != nil {
		return nil, clusterdriver.ReplicatedShardStoreBinding{}, err
	}
	return group, binding, nil
}

func (l *LocalChildLifecycle) verifyNodeGroupBinding(group *raftstore.GroupView) (clusterdriver.ReplicatedShardStoreBinding, error) {
	binding, err := raftmember.BindingFromNodeGroup(group, l.options.Authority)
	if err != nil || binding != l.options.SQL.Binding {
		return clusterdriver.ReplicatedShardStoreBinding{}, errors.Join(raftmember.ErrBindingMismatch, err)
	}
	base, err := group.Snapshot()
	if err != nil || !proto.Equal(base, l.activation.SnapshotBase) {
		return clusterdriver.ReplicatedShardStoreBinding{}, errors.Join(raftmember.ErrBindingMismatch, err)
	}
	return binding, nil
}

// ObserveChild returns the monotonic, bounded local lifecycle proof without
// reopening SQL or WAL state. The proof remains available after ownership is
// transferred to the serving multi-Raft runtime.
func (l *LocalChildLifecycle) ObserveChild(child uint8) (*ChildObservation, error) {
	if l == nil || child != l.options.Child {
		return nil, ErrRuntimeStore
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.applyID.Storage == "" {
		return nil, nil
	}
	result := &ChildObservation{Child: child, Phase: ChildPhaseActivated,
		ApplyIdentity: l.applyID, ApplyProfile: l.profile}
	if l.walBinding != (clusterdriver.ReplicatedShardStoreBinding{}) {
		result.Phase, result.WALBinding = ChildPhaseWALCreated, l.walBinding
	}
	if l.adopted != (raftmember.RuntimeIdentity{}) {
		result.Phase, result.RuntimeIdentity = ChildPhaseRuntimeAdopted, l.adopted
	}
	return result, nil
}

// ExecuteAdoptChildRuntime mints one runtime incarnation and transfers it to
// the serving multi-Raft owner. Publication is still forbidden until
// Reconcile observes an applied quorum for the exact child group.
func (l *LocalChildLifecycle) ExecuteAdoptChildRuntime(
	ctx context.Context,
	plan *Plan,
) error {
	if l == nil || ctx == nil || plan == nil {
		return ErrInvalidPlan
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	target, ok := plan.Target(l.options.Child)
	if !ok || !l.matchesTarget(target) {
		return ErrTopologyConflict
	}
	if l.adopted != (raftmember.RuntimeIdentity{}) {
		if l.runtimeIdentityMatches(target, l.adopted) {
			return nil
		}
		return ErrTopologyConflict
	}
	if l.activation.Apply == nil || (l.options.NodeStore == nil && l.wal == nil) || (l.options.NodeStore != nil && l.nodeGroup == nil) {
		return ErrTopologyConflict
	}
	var runtime *raftmember.Runtime
	var err error
	if l.options.NodeStore != nil {
		if l.options.NodeSequencer == nil {
			return ErrRuntimeStore
		}
		if err = raftmember.ValidateNodeApplyCapacity(l.nodeGroup, l.activation.Apply); err != nil {
			return err
		}
		var identity raftmember.RuntimeIdentity
		identity, err = raftmember.RuntimeIdentityFromNodeGroup(l.nodeGroup, l.activation.Apply)
		if err != nil {
			return err
		}
		var persistence *raftmember.NodeRuntimePersistence
		persistence, err = raftmember.BindNodeRuntimePersistence(
			l.options.NodeStore, l.options.NodeSequencer, identity,
		)
		if err != nil {
			return err
		}
		runtime, err = raftmember.AdoptNodeRuntime(persistence, l.options.Database, l.activation.Apply)
		if err != nil {
			if runtime != nil {
				_ = runtime.Close()
			}
			return err
		}
		if l.options.NodeCheckpoints != nil {
			if err = runtime.ConfigureNodeCheckpointing(
				l.options.NodeCheckpoints, l.options.NodeCheckpointOptions,
			); err != nil {
				l.activation.Apply = nil
				l.options.Database = nil
				return errors.Join(err, runtime.Close())
			}
		}
	} else {
		runtime, err = raftmember.AdoptPipelinedRuntime(l.wal, l.options.Database, l.activation.Apply)
		if err != nil {
			if runtime != nil {
				_ = runtime.Close()
			}
			return err
		}
	}
	identity := runtime.Identity()
	if !l.runtimeIdentityMatches(target, identity) {
		l.wal = nil
		l.activation.Apply = nil
		l.options.Database = nil
		return errors.Join(fmt.Errorf("%w: adopted runtime identity does not match child %d member %d", ErrTopologyConflict, l.options.Child, identity.MemberID), runtime.Close())
	}
	if err = l.options.Adopter.AdoptSplitChild(
		ctx, plan.OperationID(), l.options.Child, PreparedChildRuntime{
			Runtime: runtime, Apply: l.activation.Apply, WAL: l.wal, NodeGroup: l.nodeGroup,
		},
	); err != nil {
		l.wal = nil
		l.activation.Apply = nil
		l.options.Database = nil
		return errors.Join(err, runtime.Close())
	}
	// Ownership moved to Adopter. Clear every transferred handle before
	// publishing the process-local observation.
	l.adopted = identity
	l.wal = nil
	l.nodeGroup = nil
	l.activation.Apply = nil
	l.options.Database = nil
	return nil
}

// Close releases only handles still owned by the pre-serving child lifecycle.
// After successful adoption all serving ownership has moved to the Multi-Raft
// registrar and this method deliberately becomes a no-op for those handles.
// When backed by a shared NodeStore and closed before adoption, the child group
// is retired from NodeStore so aborted or rolled-back splits do not leak slots.
func (l *LocalChildLifecycle) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.adopted != (raftmember.RuntimeIdentity{}) {
		return nil
	}
	var result error
	if l.nodeGroup != nil && l.options.NodeStore != nil {
		if retireErr := l.retireNodeGroupLocked(); retireErr != nil && !errors.Is(retireErr, raftstore.ErrClosed) {
			result = errors.Join(result, retireErr)
		}
		l.nodeGroup = nil
	}
	if l.wal != nil {
		result = errors.Join(result, l.wal.Close())
		l.wal = nil
	}
	if l.activation.Apply != nil {
		result = errors.Join(result, l.activation.Apply.Close())
		l.activation.Apply = nil
	}
	if l.options.Stage != nil {
		result = errors.Join(result, l.options.Stage.Close())
		l.options.Stage = nil
	}
	if l.options.Database != nil {
		result = errors.Join(result, l.options.Database.Close())
		l.options.Database = nil
	}
	return result
}

func (l *LocalChildLifecycle) retireNodeGroupLocked() error {
	groupID := l.options.WALIdentity.GroupID
	if l.options.NodeSequencer != nil {
		var submission raftstore.Submission
		if err := submission.Initialize(); err != nil {
			return err
		}
		if err := submission.PrepareRetireGroup(groupID); err != nil {
			return err
		}
		if _, err := l.options.NodeSequencer.TrySubmit(&submission); err != nil {
			return err
		}
		_, err := submission.Wait()
		return err
	}
	return l.options.NodeStore.RetireGroup(groupID)
}

func (l *LocalChildLifecycle) matchesTarget(target ChildTarget) bool {
	if l == nil || target.Child != l.options.Child ||
		target.TopologyRecoveryEpoch != l.options.TopologyRecoveryEpoch ||
		target.Authority != l.options.Authority {
		return false
	}
	if l.options.Replica == nil {
		return target.WAL == l.options.WALIdentity && target.SQL.Equal(l.options.SQL)
	}
	return l.options.Replica.WAL == l.options.WALIdentity &&
		l.options.Replica.SQL.Equal(l.options.SQL) &&
		targetMatchesPreparedReplica(target, *l.options.Replica)
}

func (l *LocalChildLifecycle) runtimeIdentityMatches(
	target ChildTarget, identity raftmember.RuntimeIdentity,
) bool {
	if l.options.Replica == nil {
		return runtimeIdentityMatches(target, identity)
	}
	local := cloneChildTarget(target)
	local.WAL = l.options.Replica.WAL
	local.SQL = l.options.Replica.SQL.Clone()
	return runtimeIdentityMatches(local, identity)
}

func (l *LocalChildLifecycle) validateActivation(
	target ChildTarget,
	certificate rangesplit.CutoverCertificate,
) error {
	activation := l.activation
	if activation.Apply == nil || activation.SnapshotBase == nil ||
		activation.ApplyIdentity.IsZero() ||
		l.certificateDigest == ([32]byte{}) ||
		l.certificateDigest != certificate.Digest() {
		return ErrTopologyConflict
	}
	identity, identityErr := activation.Apply.Identity()
	profile, profileErr := activation.Apply.CapacityQualificationProfile()
	base, baseErr := replicatedstate.OpenSnapshotBase(activation.SnapshotBase)
	if identityErr != nil || profileErr != nil || baseErr != nil ||
		!identity.Equal(activation.ApplyIdentity) || profile.Binding != l.options.SQL.Binding ||
		!profile.Initialized || profile.Applied != certificate.SourceCut().Applied ||
		profile.SessionEpochHighWater != certificate.SourceCut().Applied ||
		profile.SessionCount != 0 || profile.SessionSlotCount != 0 ||
		base.Manifest.State.Applied != certificate.SourceCut().Applied ||
		activation.ArtifactManifest.Digest != base.Manifest.Digest {
		return errors.Join(ErrTopologyConflict, identityErr, profileErr, baseErr)
	}
	return nil
}

func (l *LocalChildLifecycle) validateAdopted(
	target ChildTarget,
	certificate rangesplit.CutoverCertificate,
) error {
	if l.adopted == (raftmember.RuntimeIdentity{}) ||
		!l.runtimeIdentityMatches(target, l.adopted) ||
		l.walBinding != l.options.SQL.Binding ||
		l.applyID.IsZero() ||
		l.certificateDigest == ([32]byte{}) ||
		l.certificateDigest != certificate.Digest() ||
		l.profile.Binding != l.options.SQL.Binding ||
		!l.profile.Initialized ||
		l.profile.Applied != certificate.SourceCut().Applied ||
		l.profile.SessionEpochHighWater != certificate.SourceCut().Applied ||
		l.profile.SessionCount != 0 || l.profile.SessionSlotCount != 0 {
		return ErrTopologyConflict
	}
	return nil
}
