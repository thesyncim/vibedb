//go:build !norepl

package driver

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

// BeginRangeSplitCapture installs or recovers the exact source transition log
// in the capture target reserved at first apply activation. The database
// lock orders this cold control operation before subsequent committed apply.
func (a *ReplicatedApply) BeginRangeSplitCapture(
	partitioner *rangesplit.Partitioner,
) (*rangesplit.SourceCapture, error) {
	if a == nil || a.database == nil || partitioner == nil {
		return nil, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil ||
		a.database.catalog.ReplicatedShardStore == nil {
		return nil, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	if err := validateReplicatedSplitRelations(
		a.database.replicatedBundleIdentityLocked(*a.database.catalog.ReplicatedShardStore),
		partitioner, ErrReplicatedApplyMismatch,
	); err != nil {
		return nil, err
	}
	if attached := a.machine.ActiveTransitionCapture(); attached != nil {
		active, ok := attached.(*rangesplit.SourceCapture)
		if !ok || active.PartitionerDigest() != partitioner.Digest() {
			return nil, replicatedstate.ErrSplitCaptureActivation
		}
		return active, nil
	}
	captureTable, err := a.database.ensureReplicatedCaptureStorageLocked()
	if err != nil {
		return nil, err
	}
	if err := a.machine.AttachTransitionCaptureTarget(replicatedstate.TransitionCaptureTarget{
		Name:  replicatedstate.TransitionCaptureTableName,
		Table: captureTable,
	}); err != nil {
		return nil, err
	}
	capture, err := rangesplit.NewSourceCapture(
		partitioner, replicatedstate.TransitionCaptureTableName,
		captureTable,
	)
	if err != nil {
		return nil, err
	}
	if err = a.machine.BeginTransitionCapture(capture); err != nil {
		return nil, err
	}
	return capture, nil
}

// RangeSplitSourceCut returns one coherent apply cut. When ancestor names the
// plan of the split capture attached at that cut, it also returns the capture
// head proven at exactly that cut. Apply holds the database write lock, so the
// cut and the capture cannot straddle an applied entry. A capture recording
// another plan, or none, yields head zero.
func (a *ReplicatedApply) RangeSplitSourceCut(ancestor *rangesplit.SourceCaptureDescriptor) (*replicatedstate.ReadSnapshot, uint64, error) {
	if a == nil || a.database == nil {
		return nil, 0, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, 0, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, 0, err
	}
	if base := a.database.catalog.ReplicatedShardStore; base == nil || base.RelationCount == 0 {
		return nil, 0, ErrReplicatedApplyMismatch
	}
	cut, err := a.machine.Snapshot()
	if err != nil || ancestor == nil {
		return cut, 0, err
	}
	capture, ok := a.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
	if !ok || capture == nil || capture.PartitionerDigest() != ancestor.PlanDigest {
		return cut, 0, nil
	}
	head, err := rangeSplitCaptureHeadAtLocked(capture, cut.State(), *ancestor)
	if err != nil {
		return nil, 0, errors.Join(err, cut.Close())
	}
	return cut, head, nil
}

// rangeSplitCaptureHeadAtLocked proves a retained descriptor is an ancestor of
// the exact observed source publication. Controller files can lag committed
// Raft entries (including the terminal seal); they are not the live capture
// head.
func rangeSplitCaptureHeadAtLocked(
	capture *rangesplit.SourceCapture, state replicatedstate.State, ancestor rangesplit.SourceCaptureDescriptor,
) (uint64, error) {
	current, err := capture.Descriptor()
	if err != nil {
		return 0, err
	}
	if current.Head.Applied != state.Applied || current.Head.Term != state.LastTerm ||
		current.Head.EntryDigest != state.LastEntryDigest || current.Head.DataChainDigest != state.DataChainDigest ||
		current.Head.BaseDigest != state.SnapshotBaseDigest || current.Head.RouteGeneration != state.Binding.RouteGeneration ||
		current.Coordinates.OwnershipEpoch != state.Binding.OwnershipEpoch ||
		current.Coordinates.RoutingVersion != state.Binding.RoutingVersion || current.Coordinates.RouteGeneration != state.Binding.RouteGeneration {
		return 0, rangesplit.ErrSourceCapture
	}
	var workspace rangesplit.SourceCaptureWorkspace
	if err := capture.ValidateDescriptorAncestor(ancestor, &workspace); err != nil {
		return 0, err
	}
	return current.Head.Applied, nil
}

// PointReadInto serves one dense relation from an exact replicated publication
// cut. It does not resolve table names and the applied floor is explicit.
func (a *ReplicatedApply) PointReadInto(
	relation replication.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
) (replicatedstate.PointReadResult, error) {
	return a.PointReadAdmittedInto(relation, key, minimumApplied, maxValueBytes, dst, nil)
}

// PointReadAdmittedInto is PointReadInto with the machine's exact response
// admission; see replicatedstate.Machine.PointReadAdmittedInto.
func (a *ReplicatedApply) PointReadAdmittedInto(
	relation replication.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
	admission replicatedstate.PointReadAdmission,
) (replicatedstate.PointReadResult, error) {
	if a == nil || a.database == nil {
		return replicatedstate.PointReadResult{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.PointReadResult{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.PointReadResult{}, err
	}
	return a.machine.PointReadAdmittedInto(relation, key, minimumApplied, maxValueBytes, dst, admission)
}

// TransactionRecoveryReadInto forwards the closed hidden-state recovery read
// to the replicated machine under the same live apply/activation fence as an
// ordinary replicated point read. The caller owns both bounded arenas; SQL
// names, planning, and the legacy local transaction journal are not involved.
func (a *ReplicatedApply) TransactionRecoveryReadInto(
	request replicatedstate.TransactionRecoveryReadRequest,
	records []replicatedstate.TransactionRecoveryRecord,
	payload []byte,
) (replicatedstate.TransactionRecoveryReadResult, error) {
	if a == nil || a.database == nil {
		return replicatedstate.TransactionRecoveryReadResult{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.TransactionRecoveryReadResult{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.TransactionRecoveryReadResult{}, err
	}
	return a.machine.TransactionRecoveryReadInto(request, records, payload)
}

// RequestLedgerReadInto forwards one full-key hidden request-ledger read under
// the same live apply/activation fence as transaction recovery. The result
// aliases dst and never exposes the private system table or relation ID.
func (a *ReplicatedApply) RequestLedgerReadInto(
	request replicatedstate.RequestLedgerReadRequest,
	dst []byte,
) (replicatedstate.RequestLedgerReadResult, error) {
	if a == nil || a.database == nil {
		return replicatedstate.RequestLedgerReadResult{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.RequestLedgerReadResult{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.RequestLedgerReadResult{}, err
	}
	return a.machine.RequestLedgerReadInto(request, dst)
}

// DataReadCutInto captures a data-only cut under the live apply and catalog
// activation fences. The caller supplies a quorum-derived floor and reusable
// storage, and must enforce the captured ownership range before SQL evaluation.
func (a *ReplicatedApply) DataReadCutInto(
	relations []replication.RelationID, minimumApplied uint64, dst *replicatedstate.DataReadCut,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return err
	}
	return a.machine.DataReadCutInto(relations, minimumApplied, dst)
}

// CommittedReadCutInto is DataReadCutInto of every relation under read's intent
// rule.
func (a *ReplicatedApply) CommittedReadCutInto(
	read replicatedstate.CommittedRead, minimumApplied uint64, dst *replicatedstate.DataReadCut,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return err
	}
	return a.machine.CommittedReadCutInto(read, minimumApplied, dst)
}

// ArmAsOf arms the underlying replicated state machine's before-image history
// window and returns its history floor timestamp.
func (a *ReplicatedApply) ArmAsOf() (hlc.Timestamp, error) {
	if a == nil || a.database == nil {
		return hlc.Timestamp{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return hlc.Timestamp{}, err
	}
	return a.machine.ArmAsOf()
}

// AsOfFloor reports the underlying state machine's before-image history floor
// and whether the before-image window is currently armed.
func (a *ReplicatedApply) AsOfFloor() (hlc.Timestamp, bool) {
	if a == nil || a.database == nil {
		return hlc.Timestamp{}, false
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return hlc.Timestamp{}, false
	}
	return a.machine.AsOfFloor()
}

// DataReadCutAsOfInto captures a timestamped historical cut at at under the
// live apply and catalog activation fences.
func (a *ReplicatedApply) DataReadCutAsOfInto(
	relations []replication.RelationID, at hlc.Timestamp, minimumApplied uint64, dst *replicatedstate.AsOfReadCut,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return err
	}
	return a.machine.DataReadCutAsOfInto(relations, at, minimumApplied, dst)
}

// SnapshotArtifactCut captures one coherent, read-only system/relation/capture
// cut for streaming snapshot export. The returned handle owns every durable
// table snapshot until Close; it carries no SQL session or serving authority.
func (a *ReplicatedApply) SnapshotArtifactCut() (*replicatedstate.ReadSnapshot, error) {
	if a == nil || a.database == nil {
		return nil, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return nil, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || base.RelationCount == 0 {
		return nil, ErrReplicatedApplyMismatch
	}
	// An artifact cut is exported, backed up, or split from: it must name the
	// group's durable cut. A snapshot cut alone is device-silent and may sit
	// above the certificate, so certify first.
	if group := a.database.checkpointGroup; group != nil {
		if err := group.Checkpoint(); err != nil {
			return nil, err
		}
	}
	return a.machine.Snapshot()
}

// SnapshotArtifactCutAt is the live-backup source boundary. The floor must be
// obtained from the serving leader's quorum ReadIndex; a behind local apply is
// rejected rather than silently weakening the cut.
func (a *ReplicatedApply) SnapshotArtifactCutAt(minimumApplied uint64) (*replicatedstate.ReadSnapshot, error) {
	if minimumApplied == 0 {
		return nil, replicatedstate.ErrReadBehind
	}
	cut, err := a.SnapshotArtifactCut()
	if err != nil {
		return nil, err
	}
	if cut.Fence().Applied < minimumApplied {
		_ = cut.Close()
		return nil, replicatedstate.ErrReadBehind
	}
	return cut, nil
}

// RangeSplitSnapshot returns the same coherent full apply cut through the
// narrow split-source capability consumed by the distributed split runtime.
func (a *ReplicatedApply) RangeSplitSnapshot() (*replicatedstate.ReadSnapshot, error) {
	return a.SnapshotArtifactCut()
}

// RangeSplitRelationManifestDigest returns the machine-authenticated logical
// relation bundle identity without exposing the machine itself.
func (a *ReplicatedApply) RangeSplitRelationManifestDigest() ([sha256.Size]byte, error) {
	if a == nil || a.database == nil {
		return [sha256.Size]byte{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return [sha256.Size]byte{}, err
	}
	return a.machine.RelationManifestDigest()
}

// SchemaApplyContractDigest returns the exact replicated command/result
// contract for schema rollout fencing. It never exposes the underlying state
// machine and fails once an ordered schema transition has fenced this bundle.
func (a *ReplicatedApply) SchemaApplyContractDigest() ([sha256.Size]byte, error) {
	if a == nil || a.database == nil {
		return [sha256.Size]byte{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return [sha256.Size]byte{}, err
	}
	return a.machine.ApplyContractDigest()
}

// RangeSplitCaptureCount is an O(1) recovery guard for a persisted capture
// descriptor. Zero proves that no matching capture target exists locally.
func (a *ReplicatedApply) RangeSplitCaptureCount() (uint64, error) {
	if a == nil || a.database == nil {
		return 0, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return 0, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	if a.database.replicatedCaptureTable == nil {
		return 0, nil
	}
	return a.database.replicatedCaptureTable.Len(), nil
}

// ActiveRangeSplitCapture returns the currently attached split capture when it
// matches partitioner, nil when no capture is attached, or an error if another
// capture is active or the apply handle is unusable.
func (a *ReplicatedApply) ActiveRangeSplitCapture(
	partitioner *rangesplit.Partitioner,
) (*rangesplit.SourceCapture, error) {
	if a == nil || a.database == nil {
		return nil, ErrReplicatedApplyClosed
	}
	if partitioner == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, err
	}
	attached := a.machine.ActiveTransitionCapture()
	if attached == nil {
		return nil, nil
	}
	active, ok := attached.(*rangesplit.SourceCapture)
	if !ok || active == nil || active.PartitionerDigest() != partitioner.Digest() {
		return nil, replicatedstate.ErrSplitCaptureActivation
	}
	return active, nil
}

// ReclaimRetiredSplitCapture removes one bounded batch of records from the
// retired split capture table once CommandSplitCaptureRetire has detached
// the capture and the shard's ownership epoch has advanced past
// sourceOwnershipEpoch. Apply drains the same backlog one batch per entry.
func (a *ReplicatedApply) ReclaimRetiredSplitCapture(
	header [32]byte,
	sourceOwnershipEpoch uint64,
	limit int,
) (bool, error) {
	if a == nil || a.database == nil {
		return false, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return false, err
	}
	return a.machine.ReclaimRetiredSplitCapture(header, sourceOwnershipEpoch, limit)
}

// RangeSplitCaptureHeaderDigest verifies the persisted split capture header
// against partitioner and returns its SHA-256 digest for fenced reclamation.
func (a *ReplicatedApply) RangeSplitCaptureHeaderDigest(
	partitioner *rangesplit.Partitioner,
) ([32]byte, bool, error) {
	if a == nil || a.database == nil {
		return [32]byte{}, false, ErrReplicatedApplyClosed
	}
	if partitioner == nil {
		return [32]byte{}, false, ErrReplicatedApplyMismatch
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return [32]byte{}, false, err
	}
	if a.database.replicatedCaptureTable == nil {
		return [32]byte{}, false, nil
	}
	var zero [8]byte
	raw, found, err := a.database.replicatedCaptureTable.AppendRaw(nil, zero[:])
	if err != nil || !found {
		return [32]byte{}, false, err
	}
	digest, err := partitioner.VerifyCaptureHeaderDigest(raw)
	if err != nil {
		return [32]byte{}, false, err
	}
	return digest, true, nil
}

// BuildBundleSnapshotBase captures and certifies the hidden apply image plus
// every fixed bundle relation at one database-snapshot cut. The certificate is
// small; the durable member images are transported under its authenticated
// relation manifest and checkpoint-group membership.
func (a *ReplicatedApply) BuildBundleSnapshotBase() (
	*pb.Snapshot,
	replicatedstate.SnapshotArtifactManifest,
	error,
) {
	if a == nil || a.database == nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || base.RelationCount == 0 {
		return nil, replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedApplyMismatch
	}
	return a.machine.BuildBundleSnapshotBase()
}
