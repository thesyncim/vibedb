package replapply

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// ApplyRead runs fn under host's read lock and active/activation fence.
func ApplyRead[R any](host ApplyHost, activeOnly bool, fn func() (R, error)) (R, error) {
	var zero R
	if !host.Valid() {
		return zero, host.Errors().Closed
	}
	host.RLock()
	defer host.RUnlock()
	if activeOnly {
		if err := host.CheckActiveLocked(); err != nil {
			return zero, err
		}
	} else {
		if err := host.CheckLocked(); err != nil {
			return zero, err
		}
		if err := host.CheckActivationBaseLocked(); err != nil {
			return zero, err
		}
	}
	return fn()
}

// CapacityQualification returns the binding and constant-size durable apply cut.
func CapacityQualification(host ApplyHost) (StoreBinding, uint16, [sha256.Size]byte, replicatedstate.SessionCapacityState, uint64, error) {
	errs := host.Errors()
	if !host.Valid() {
		return StoreBinding{}, 0, [sha256.Size]byte{}, replicatedstate.SessionCapacityState{}, 0, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return StoreBinding{}, 0, [sha256.Size]byte{}, replicatedstate.SessionCapacityState{}, 0, err
	}
	base, ok := host.BaseIdentity()
	if !ok {
		return StoreBinding{}, 0, [sha256.Size]byte{}, replicatedstate.SessionCapacityState{}, 0, errs.Mismatch
	}
	machine := host.Machine()
	state, err := machine.SessionCapacityState()
	if err != nil {
		return StoreBinding{}, 0, [sha256.Size]byte{}, replicatedstate.SessionCapacityState{}, 0, err
	}
	manifestDigest, err := machine.RelationManifestDigest()
	if err != nil {
		return StoreBinding{}, 0, [sha256.Size]byte{}, replicatedstate.SessionCapacityState{}, 0, err
	}
	return base.Binding, ApplyFormat, manifestDigest, state, machine.CheckpointAppliedIndex(), nil
}

// DurabilityStats returns detached checkpoint-group counters.
func DurabilityStats(host ApplyHost) (durable.CheckpointGroupStats, error) {
	errs := host.Errors()
	if !host.Valid() {
		return durable.CheckpointGroupStats{}, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return durable.CheckpointGroupStats{}, err
	}
	group := host.CheckpointGroup()
	if group == nil {
		return durable.CheckpointGroupStats{}, errs.Mismatch
	}
	return group.Stats(), nil
}

// ResourceStats returns exact table I/O and space counters without exposing handles.
func ResourceStats(host ApplyHost) (ApplyResourceStats, error) {
	errs := host.Errors()
	if !host.Valid() {
		return ApplyResourceStats{}, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return ApplyResourceStats{}, err
	}
	identity, ok := host.BaseIdentity()
	applyTable := host.ApplyTable()
	if !ok || identity.RelationCount == 0 ||
		identity.RelationCount > uint16(len((ApplyResourceStats{}).Relations)) ||
		applyTable == nil {
		return ApplyResourceStats{}, errs.Mismatch
	}
	var captureStats durable.Stats
	if capture := host.CaptureTable(); capture != nil {
		captureStats = capture.Stats()
	}
	result := ApplyResourceStats{
		Publication:   host.Machine().Published(),
		System:        applyTable.Stats(),
		Capture:       captureStats,
		RelationCount: identity.RelationCount,
	}
	for ordinal := uint16(0); ordinal < identity.RelationCount; ordinal++ {
		relation := identity.Relations[ordinal]
		table := host.RelationTable(relation.Table)
		if table == nil {
			return ApplyResourceStats{}, errs.Mismatch
		}
		result.Relations[ordinal] = table.Stats()
	}
	return result, nil
}

// ApplyNormal runs one normal apply entry under host's write lock.
func ApplyNormal(
	host ApplyHost,
	meta raftmodel.ApplyMeta,
	data []byte,
	captureCompletion bool,
) (raftmodel.Publication, []byte, error) {
	if !host.Valid() {
		return raftmodel.Publication{}, nil, host.Errors().Closed
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return raftmodel.Publication{}, nil, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return raftmodel.Publication{}, nil, err
	}
	host.SetAttempt(AttemptSingle, host.UserGeneration())
	var (
		publication raftmodel.Publication
		completion  []byte
		err         error
	)
	if captureCompletion {
		publication, completion, err = host.Machine().ApplyNormalWithCompletion(meta, data)
	} else {
		publication, err = host.Machine().ApplyNormal(meta, data)
	}
	host.SetAttempt(AttemptIdle, 0)
	return publication, completion, err
}

// ApplyNormalBatch runs a batch of normal apply entries under one write lock.
func ApplyNormalBatch(
	host ApplyHost,
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
	completions *raftmodel.NormalApplyBatchCompletions,
) (int, raftmodel.Publication, error) {
	clear(dataChainWitnesses[:min(len(entries), len(dataChainWitnesses))])
	if !host.Valid() {
		return 0, raftmodel.Publication{}, host.Errors().Closed
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	host.SetAttempt(AttemptBatch, host.UserGeneration())
	var (
		applied     int
		publication raftmodel.Publication
		err         error
	)
	if completions != nil {
		applied, publication, err = host.Machine().ApplyNormalBatchWithCompletions(
			entries, dataChainWitnesses, completions,
		)
		if err == nil && applied > 0 {
			captured := 0
			complete := true
			for index := 0; index < applied; index++ {
				if len(entries[index].Data) == 0 {
					continue
				}
				if _, ok := completions.Completion(index); ok {
					captured++
				} else {
					complete = false
				}
			}
			host.RecordBatchCompletionStats(uint64(captured), complete)
		}
	} else {
		applied, publication, err = host.Machine().ApplyNormalBatch(entries, dataChainWitnesses)
	}
	host.SetAttempt(AttemptIdle, 0)
	return applied, publication, err
}

// ApplyConfiguration applies a Raft configuration change under host's write lock.
func ApplyConfiguration(host ApplyHost, meta raftmodel.ApplyMeta, conf *pb.ConfState) (raftmodel.Publication, error) {
	if !host.Valid() {
		return raftmodel.Publication{}, host.Errors().Closed
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	return host.Machine().ApplyConfiguration(meta, conf)
}

// InstallSnapshot installs a static bootstrap or certified snapshot base.
func InstallSnapshot(host ApplyHost, snapshot *pb.Snapshot) (raftmodel.Publication, error) {
	errs := host.Errors()
	if !host.Valid() {
		return raftmodel.Publication{}, errs.Closed
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	if host.WALBaseState() >= WALBaseSelectActive {
		return raftmodel.Publication{}, errs.Busy
	}
	pending := host.ActivationBasePending()
	if pending != ([sha256.Size]byte{}) {
		certificate, err := replicatedstate.OpenSnapshotBase(snapshot)
		if err != nil || certificate.Digest != pending {
			return raftmodel.Publication{}, errors.Join(errs.BasePending, err)
		}
	}
	publication, err := host.Machine().InstallSnapshot(snapshot)
	if err == nil && pending != ([sha256.Size]byte{}) {
		group := host.CheckpointGroup()
		if group == nil {
			return publication, errs.Mismatch
		}
		if err = group.Checkpoint(); err != nil {
			return publication, err
		}
		host.ClearActivationBasePending()
		host.SetSeedPending(false)
	}
	return publication, err
}

// AdmitCommandAt runs the non-reserving admission check and joins health errors if poisoned.
func AdmitCommandAt(host ApplyHost, data []byte, leaderClock hlc.Timestamp) error {
	if !host.Valid() {
		return host.Errors().Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckActiveLocked(); err != nil {
		return err
	}
	err := host.Machine().AdmitCommandAt(data, leaderClock)
	if err == nil {
		return nil
	}
	if _, healthErr := host.Machine().SessionCapacityState(); healthErr != nil {
		return errors.Join(err, healthErr)
	}
	return err
}

// BeginRangeSplitCapture installs or recovers the exact source transition log.
func BeginRangeSplitCapture(host ApplyHost, partitioner *rangesplit.Partitioner) (*rangesplit.SourceCapture, error) {
	errs := host.Errors()
	if !host.Valid() || partitioner == nil {
		return nil, errs.Closed
	}
	host.Lock()
	defer host.Unlock()
	base, ok := host.BaseIdentity()
	if err := host.CheckLocked(); err != nil || !ok {
		return nil, errors.Join(err, errs.Mismatch)
	}
	if err := ValidateSplitRelations(host.BundleIdentityLocked(base), partitioner, errs.Mismatch); err != nil {
		return nil, err
	}
	machine := host.Machine()
	if attached := machine.ActiveTransitionCapture(); attached != nil {
		active, ok := attached.(*rangesplit.SourceCapture)
		if !ok || active.PartitionerDigest() != partitioner.Digest() {
			return nil, replicatedstate.ErrSplitCaptureActivation
		}
		return active, nil
	}
	captureTable, err := host.EnsureCaptureStorageLocked()
	if err != nil {
		return nil, err
	}
	if err := machine.AttachTransitionCaptureTarget(replicatedstate.TransitionCaptureTarget{
		Name:  replicatedstate.TransitionCaptureTableName,
		Table: captureTable,
	}); err != nil {
		return nil, err
	}
	capture, err := rangesplit.NewSourceCapture(
		partitioner, replicatedstate.TransitionCaptureTableName, captureTable,
	)
	if err != nil {
		return nil, err
	}
	if err = machine.BeginTransitionCapture(capture); err != nil {
		return nil, err
	}
	return capture, nil
}

// RangeSplitSourceCut returns a coherent apply cut and optional capture head.
func RangeSplitSourceCut(
	host ApplyHost,
	ancestor *rangesplit.SourceCaptureDescriptor,
) (*replicatedstate.ReadSnapshot, uint64, error) {
	errs := host.Errors()
	if !host.Valid() {
		return nil, 0, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return nil, 0, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return nil, 0, err
	}
	if base, ok := host.BaseIdentity(); !ok || base.RelationCount == 0 {
		return nil, 0, errs.Mismatch
	}
	machine := host.Machine()
	cut, err := machine.Snapshot()
	if err != nil || ancestor == nil {
		return cut, 0, err
	}
	capture, ok := machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
	if !ok || capture == nil || capture.PartitionerDigest() != ancestor.PlanDigest {
		return cut, 0, nil
	}
	head, err := RangeSplitCaptureHeadAt(capture, cut.State(), *ancestor)
	if err != nil {
		return nil, 0, errors.Join(err, cut.Close())
	}
	return cut, head, nil
}

// RangeSplitCaptureHeadAt proves ancestor is an ancestor of state's live capture head.
func RangeSplitCaptureHeadAt(
	capture *rangesplit.SourceCapture,
	state replicatedstate.State,
	ancestor rangesplit.SourceCaptureDescriptor,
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

// SnapshotArtifactCut captures one coherent, durable cut for streaming snapshot export.
func SnapshotArtifactCut(host ApplyHost) (*replicatedstate.ReadSnapshot, error) {
	errs := host.Errors()
	if !host.Valid() {
		return nil, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckActiveLocked(); err != nil {
		return nil, err
	}
	base, ok := host.BaseIdentity()
	if !ok || base.RelationCount == 0 {
		return nil, errs.Mismatch
	}
	if group := host.CheckpointGroup(); group != nil {
		if err := group.Checkpoint(); err != nil {
			return nil, err
		}
	}
	return host.Machine().Snapshot()
}

// SnapshotArtifactCutAt captures a durable cut meeting at least minimumApplied.
func SnapshotArtifactCutAt(host ApplyHost, minimumApplied uint64) (*replicatedstate.ReadSnapshot, error) {
	if minimumApplied == 0 {
		return nil, replicatedstate.ErrReadBehind
	}
	cut, err := SnapshotArtifactCut(host)
	if err != nil {
		return nil, err
	}
	if cut.Fence().Applied < minimumApplied {
		_ = cut.Close()
		return nil, replicatedstate.ErrReadBehind
	}
	return cut, nil
}

// RangeSplitCaptureCount returns the capture table record count (0 if absent).
func RangeSplitCaptureCount(host ApplyHost) (uint64, error) {
	errs := host.Errors()
	if !host.Valid() {
		return 0, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return 0, errors.Join(err, errs.Mismatch)
	}
	capture := host.CaptureTable()
	if capture == nil {
		return 0, nil
	}
	return capture.Len(), nil
}

// ActiveRangeSplitCapture returns the currently attached split capture if matching partitioner.
func ActiveRangeSplitCapture(host ApplyHost, partitioner *rangesplit.Partitioner) (*rangesplit.SourceCapture, error) {
	errs := host.Errors()
	if !host.Valid() {
		return nil, errs.Closed
	}
	if partitioner == nil {
		return nil, errs.Mismatch
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return nil, err
	}
	attached := host.Machine().ActiveTransitionCapture()
	if attached == nil {
		return nil, nil
	}
	active, ok := attached.(*rangesplit.SourceCapture)
	if !ok || active == nil || active.PartitionerDigest() != partitioner.Digest() {
		return nil, replicatedstate.ErrSplitCaptureActivation
	}
	return active, nil
}

// ReclaimRetiredSplitCapture drains one bounded batch of retired split capture records.
func ReclaimRetiredSplitCapture(host ApplyHost, header [32]byte, sourceOwnershipEpoch uint64, limit int) (bool, error) {
	if !host.Valid() {
		return false, host.Errors().Closed
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return false, err
	}
	return host.Machine().ReclaimRetiredSplitCapture(header, sourceOwnershipEpoch, limit)
}

// RangeSplitCaptureHeaderDigest verifies the persisted split capture header against partitioner.
func RangeSplitCaptureHeaderDigest(host ApplyHost, partitioner *rangesplit.Partitioner) ([32]byte, bool, error) {
	errs := host.Errors()
	if !host.Valid() {
		return [32]byte{}, false, errs.Closed
	}
	if partitioner == nil {
		return [32]byte{}, false, errs.Mismatch
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return [32]byte{}, false, err
	}
	capture := host.CaptureTable()
	if capture == nil {
		return [32]byte{}, false, nil
	}
	var zero [8]byte
	raw, found, err := capture.AppendRaw(nil, zero[:])
	if err != nil || !found {
		return [32]byte{}, false, err
	}
	digest, err := partitioner.VerifyCaptureHeaderDigest(raw)
	if err != nil {
		return [32]byte{}, false, err
	}
	return digest, true, nil
}

// BuildBundleSnapshotBase captures and certifies the bundle snapshot base.
func BuildBundleSnapshotBase(host ApplyHost) (*pb.Snapshot, replicatedstate.SnapshotArtifactManifest, error) {
	errs := host.Errors()
	if !host.Valid() {
		return nil, replicatedstate.SnapshotArtifactManifest{}, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	base, ok := host.BaseIdentity()
	if !ok || base.RelationCount == 0 {
		return nil, replicatedstate.SnapshotArtifactManifest{}, errs.Mismatch
	}
	return host.Machine().BuildBundleSnapshotBase()
}

// SplitReceiptCut returns positive direct-write evidence for a co-located child.
func SplitReceiptCut(host ApplyHost) (*replicatedstate.SplitReceiptCut, error) {
	if !host.Valid() {
		return nil, host.Errors().Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckActiveLocked(); err != nil {
		return nil, err
	}
	return host.Machine().SplitReceiptCut()
}

// DirectCommitReceipt returns a positive exact applied witness while live.
func DirectCommitReceipt(host ApplyHost, command replication.CommandView, manifest [32]byte) (int64, bool) {
	if !host.Valid() {
		return 0, false
	}
	host.RLock()
	defer host.RUnlock()
	if host.CheckLocked() != nil || host.CheckActivationBaseLocked() != nil {
		return 0, false
	}
	return host.Machine().DirectCommitReceipt(command, manifest)
}
