package replapply

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// WALBasePreparationData holds the validated fields of a non-activating WAL-base
// preparation.
type WALBasePreparationData struct {
	Retention          durable.CheckpointRetentionWitness
	SnapshotBase       *pb.Snapshot
	SnapshotBaseDigest [sha256.Size]byte
	ArtifactDigest     [sha256.Size]byte
	ImageDigest        [sha256.Size]byte
	Binding            [sha256.Size]byte
	EncodedBytes       uint64
	CaptureGeneration  uint64
	ScanPasses         uint8
}

// SnapshotBaseClone returns an owned copy of the compact base certificate.
func (p *WALBasePreparationData) SnapshotBaseClone(errInvalid error) (*pb.Snapshot, error) {
	if p == nil || p.SnapshotBase == nil || p.ScanPasses != 1 {
		return nil, errInvalid
	}
	return proto.Clone(p.SnapshotBase).(*pb.Snapshot), nil
}

// GenerationInput returns a detached sealed input for raftstore generation construction.
func (p *WALBasePreparationData) GenerationInput(errInvalid error) (raftstore.GenerationInput, error) {
	if p == nil || p.SnapshotBase == nil || p.Retention.IsZero() ||
		p.ScanPasses != 1 || p.Binding == ([sha256.Size]byte{}) {
		return raftstore.GenerationInput{}, errInvalid
	}
	commitment := p.Retention.Commitment()
	if commitment == ([sha256.Size]byte{}) {
		return raftstore.GenerationInput{}, errInvalid
	}
	return raftstore.GenerationInput{
		Snapshot:            proto.Clone(p.SnapshotBase).(*pb.Snapshot),
		SnapshotBaseDigest:  p.SnapshotBaseDigest,
		RetentionCommitment: commitment,
		PublicationCommit:   p.SnapshotBase.GetMetadata().GetIndex(),
	}, nil
}

// Open verifies p's internal binding and reopens its compact snapshot-base certificate.
func (p *WALBasePreparationData) Open(errInvalid error) (replicatedstate.SnapshotBaseCertificate, error) {
	if p == nil || p.SnapshotBase == nil || p.Retention.IsZero() || p.ScanPasses != 1 {
		return replicatedstate.SnapshotBaseCertificate{}, errInvalid
	}
	certificate, err := replicatedstate.OpenSnapshotBase(p.SnapshotBase)
	if err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, errors.Join(errInvalid, err)
	}
	if certificate.Digest != p.SnapshotBaseDigest ||
		certificate.Manifest.Digest != p.ArtifactDigest ||
		certificate.Manifest.ImageDigest != p.ImageDigest ||
		certificate.Manifest.EncodedBytes != p.EncodedBytes ||
		!p.Retention.BindsAppliedIndex(certificate.Manifest.State.Applied) ||
		p.Binding != BindWALBasePreparation(certificate.Digest, p.Retention) {
		return replicatedstate.SnapshotBaseCertificate{}, errInvalid
	}
	return certificate, nil
}

// CaptureWALBase seals the current applied cut into both checkpoint slots and
// performs exactly one bounded scan into io.Discard.
func CaptureWALBase(
	host WALBaseHost,
	workspace []byte,
	sealed func(),
) (resultData WALBasePreparationData, resultErr error) {
	errs := host.Errors()
	if !host.Valid() {
		return WALBasePreparationData{}, errs.Closed
	}
	endSeal := func() {
		if sealed != nil {
			sealed()
			sealed = nil
		}
	}
	defer endSeal()
	artifactOptions := replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: replicatedstate.DefaultSnapshotArtifactChunkBytes,
		PayloadBuffer:    workspace,
	}
	if err := replicatedstate.ValidateSnapshotArtifactOptions(artifactOptions); err != nil {
		return WALBasePreparationData{}, err
	}

	host.Lock()
	if err := host.CheckLocked(); err != nil {
		host.Unlock()
		return WALBasePreparationData{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		host.Unlock()
		return WALBasePreparationData{}, err
	}
	if host.WALBaseState() != WALBaseIdle {
		host.Unlock()
		return WALBasePreparationData{}, errs.Busy
	}
	group := host.CheckpointGroup()
	base, ok := host.BaseIdentity()
	if group == nil || !ok || base.RelationCount == 0 {
		host.Unlock()
		return WALBasePreparationData{}, errs.Mismatch
	}
	bundle := host.BundleIdentityLocked(base)
	requiredWorkspaceBytes, err := WALBaseRequiredWorkspaceBytes(bundle, host.ApplyIdentity(), errs.Mismatch)
	if err != nil {
		host.Unlock()
		return WALBasePreparationData{}, err
	}
	if cap(workspace) < requiredWorkspaceBytes {
		host.Unlock()
		return WALBasePreparationData{}, fmt.Errorf(
			"%w: WAL-base workspace capacity %d below no-growth requirement %d",
			replicatedstate.ErrSnapshotArtifactBound,
			cap(workspace),
			requiredWorkspaceBytes,
		)
	}
	machine := host.Machine()
	applied := machine.Applied()
	witness, err := group.SealRetentionFloor(applied)
	if err != nil {
		host.Unlock()
		return WALBasePreparationData{}, err
	}
	if !witness.BindsAppliedIndex(applied) {
		host.Unlock()
		return WALBasePreparationData{}, errors.Join(errs.WALBaseInvalid, durable.ErrCheckpointRetentionWitness)
	}
	if err := group.ValidateRetentionWitness(witness); err != nil {
		host.Unlock()
		return WALBasePreparationData{}, errors.Join(errs.WALBaseInvalid, err)
	}
	cut, err := machine.Snapshot()
	if err != nil {
		host.Unlock()
		return WALBasePreparationData{}, err
	}
	if !witness.BindsAppliedIndex(cut.Fence().Applied) || cut.Fence().Applied != applied {
		closeErr := cut.Close()
		host.Unlock()
		return WALBasePreparationData{}, errors.Join(errs.WALBaseInvalid, closeErr)
	}
	captureGeneration := host.CaptureGenerationLocked()
	host.SetWALBaseState(WALBaseCaptureActive)
	host.Unlock()
	endSeal()

	defer func() {
		closeErr := cut.Close()
		host.Lock()
		if host.WALBaseState() == WALBaseCaptureActive {
			host.SetWALBaseState(WALBaseIdle)
		}
		host.Unlock()
		if closeErr != nil {
			resultErr = errors.Join(resultErr, closeErr)
			resultData = WALBasePreparationData{}
		}
	}()

	if hook := host.ScanHook(); hook != nil {
		hook()
	}
	manifest, err := replicatedstate.WriteSnapshotArtifact(io.Discard, cut, artifactOptions)
	if err != nil {
		return WALBasePreparationData{}, err
	}
	if !witness.BindsAppliedIndex(manifest.State.Applied) ||
		manifest.State.Applied != applied ||
		manifest.TargetChunkBytes != replicatedstate.DefaultSnapshotArtifactChunkBytes ||
		!EqualWALBaseManifest(manifest, bundle, cut.Fence().RelationManifestDigest) {
		return WALBasePreparationData{}, errs.WALBaseInvalid
	}
	snapshotBase, err := machine.BuildSnapshotBaseForManifest(manifest)
	if err != nil {
		return WALBasePreparationData{}, err
	}
	certificate, err := replicatedstate.OpenSnapshotBase(snapshotBase)
	if err != nil {
		return WALBasePreparationData{}, err
	}
	if !witness.BindsAppliedIndex(certificate.Manifest.State.Applied) ||
		certificate.Manifest.Digest != manifest.Digest ||
		certificate.Manifest.ImageDigest != manifest.ImageDigest ||
		certificate.Manifest.EncodedBytes != manifest.EncodedBytes {
		return WALBasePreparationData{}, errs.WALBaseInvalid
	}

	host.RLock()
	validationErr := host.CheckLocked()
	if validationErr == nil {
		validationErr = host.CheckActivationBaseLocked()
	}
	if validationErr == nil && host.CheckpointGroup() != group {
		validationErr = errs.Mismatch
	}
	if validationErr == nil {
		validationErr = group.ValidateRetentionWitness(witness)
	}
	if validationErr == nil && machine.Applied() == applied && host.CaptureGenerationLocked() != captureGeneration {
		validationErr = ErrCaptureMoved
	}
	host.RUnlock()
	if validationErr != nil {
		return WALBasePreparationData{}, errors.Join(errs.WALBaseInvalid, validationErr)
	}

	result := WALBasePreparationData{
		Retention:          witness,
		SnapshotBase:       snapshotBase,
		SnapshotBaseDigest: certificate.Digest,
		ArtifactDigest:     manifest.Digest,
		ImageDigest:        manifest.ImageDigest,
		EncodedBytes:       manifest.EncodedBytes,
		CaptureGeneration:  captureGeneration,
		ScanPasses:         1,
	}
	result.Binding = BindWALBasePreparation(result.SnapshotBaseDigest, result.Retention)
	return result, nil
}

// ValidateWALBasePreparation reopens the compact certificate and re-reads both
// authenticated checkpoint slots through their live owner.
func ValidateWALBasePreparation(host WALBaseHost, data *WALBasePreparationData) error {
	errs := host.Errors()
	if !host.Valid() {
		return errs.Closed
	}
	certificate, err := data.Open(errs.WALBaseInvalid)
	if err != nil {
		return err
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return err
	}
	base, ok := host.BaseIdentity()
	group := host.CheckpointGroup()
	if group == nil || !ok || !MatchesWALBaseManifest(host, certificate.Manifest, base) {
		return errs.Mismatch
	}
	if err := group.ValidateRetentionWitness(data.Retention); err != nil {
		return errors.Join(errs.WALBaseInvalid, err)
	}
	return nil
}

// PublishWALGenerationSelection creates one short SQL/WAL quiescence lease.
func PublishWALGenerationSelection(
	host WALBaseHost,
	data *WALBasePreparationData,
	wal *raftstore.Store,
	builder *raftstore.GenerationBuilder,
) error {
	errs := host.Errors()
	if !host.Valid() {
		return errs.Closed
	}
	if wal == nil || builder == nil {
		return errs.WALBaseInvalid
	}
	walIdentity := wal.Identity()
	walTopologyRecoveryEpoch := wal.TopologyRecoveryEpoch()
	certificate, err := data.Open(errs.WALBaseInvalid)
	if err != nil {
		return err
	}
	input, err := data.GenerationInput(errs.WALBaseInvalid)
	if err != nil || !builder.BindsInput(input) {
		return errors.Join(errs.WALBaseInvalid, err)
	}
	host.Lock()
	if err := host.CheckLocked(); err != nil {
		host.Unlock()
		return err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		host.Unlock()
		return err
	}
	if host.WALBaseState() != WALBaseIdle {
		host.Unlock()
		return errs.Busy
	}
	base, ok := host.BaseIdentity()
	group := host.CheckpointGroup()
	if group == nil || !ok || !MatchesWALBaseManifest(host, certificate.Manifest, base) {
		host.Unlock()
		return errs.Mismatch
	}
	if !WALMatchesReplicatedBinding(walIdentity, walTopologyRecoveryEpoch, base.Binding) {
		host.Unlock()
		return errs.Mismatch
	}
	if err := group.ValidateRetentionWitness(data.Retention); err != nil {
		host.Unlock()
		return errors.Join(errs.WALBaseInvalid, err)
	}
	if host.Machine().Applied() != certificate.Manifest.State.Applied {
		host.Unlock()
		return errs.WALBaseInvalid
	}
	if host.CaptureGenerationLocked() != data.CaptureGeneration {
		host.Unlock()
		return errors.Join(errs.WALBaseInvalid, ErrCaptureMoved)
	}
	host.SetWALBaseState(WALBaseSelectActive)
	host.Unlock()
	selectionIdentity, selectionErr := wal.PublishGenerationSelection(builder)
	host.Lock()
	if selectionIdentity.Valid() {
		host.SetWALBaseState(WALBaseSelectPending)
		host.SetWALBasePending(selectionIdentity)
	} else {
		host.SetWALBaseState(WALBaseIdle)
		host.WakeWALBaseWaitersLocked()
	}
	host.Unlock()
	return selectionErr
}

// SettleGenerationActivation implements the durable state-machine half of
// generation replacement.
func SettleGenerationActivation(host WALBaseHost, activation raftstore.GenerationActivation) error {
	errs := host.Errors()
	if !host.Valid() {
		return errs.Closed
	}
	certificate, err := OpenGenerationActivation(activation, errs.WALBaseInvalid)
	if err != nil {
		return err
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return err
	}
	if host.ActivationBasePending() != ([sha256.Size]byte{}) {
		return errs.BasePending
	}
	state := host.WALBaseState()
	if state == WALBaseCaptureActive || state == WALBaseSelectActive {
		return errs.Busy
	}
	group := host.CheckpointGroup()
	base, ok := host.BaseIdentity()
	if group == nil || !ok || base.RelationCount == 0 ||
		!MatchesWALBaseManifest(host, certificate.Manifest, base) ||
		!WALBaseBindingMatches(certificate.Manifest.State.Binding, base, host.PlacementRange()) {
		return errs.Mismatch
	}
	if state != WALBaseSelectPending {
		return errs.Busy
	}
	pending := host.WALBasePending()
	if !pending.Matches(activation.Info) {
		return errs.Mismatch
	}
	witness, err := group.SealRetentionFloor(certificate.Manifest.State.Applied)
	if err != nil {
		return errors.Join(errs.WALBaseInvalid, err)
	}
	if witness.Commitment() != activation.Info.RetentionCommitment {
		return errs.WALBaseInvalid
	}
	publication, err := host.Machine().InstallSnapshot(activation.Snapshot)
	if err != nil || publication.Applied != certificate.Manifest.State.Applied {
		return errors.Join(errs.WALBaseInvalid, err)
	}
	if err := group.Checkpoint(); err != nil {
		return err
	}
	if err := group.ValidateRetentionWitness(witness); err != nil {
		return errors.Join(errs.WALBaseInvalid, err)
	}
	return nil
}

// LatchGenerationActivation fences a reopened SQL apply claim before it is
// returned to the activation coordinator.
func LatchGenerationActivation(host WALBaseHost, activation raftstore.GenerationActivation) error {
	errs := host.Errors()
	if !host.Valid() {
		return errs.Closed
	}
	certificate, err := OpenGenerationActivation(activation, errs.WALBaseInvalid)
	if err != nil {
		return err
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return err
	}
	state := host.WALBaseState()
	if state == WALBaseCaptureActive || state == WALBaseSelectActive {
		return errs.Busy
	}
	base, ok := host.BaseIdentity()
	if host.CheckpointGroup() == nil || !ok || base.RelationCount == 0 ||
		!MatchesWALBaseManifest(host, certificate.Manifest, base) ||
		!WALBaseBindingMatches(certificate.Manifest.State.Binding, base, host.PlacementRange()) ||
		host.Machine().Applied() != certificate.Manifest.State.Applied {
		return errs.Mismatch
	}
	if state == WALBaseSelectPending {
		pending := host.WALBasePending()
		if pending.Matches(activation.Info) {
			return nil
		}
		return errs.Mismatch
	}
	host.SetWALBaseState(WALBaseSelectPending)
	host.SetWALBasePending(raftstore.GenerationActivationIdentity{
		FamilyID:            activation.Info.FamilyID,
		Generation:          activation.Info.Generation,
		BindingDigest:       activation.Info.BindingDigest,
		SnapshotBaseDigest:  activation.Info.SnapshotBaseDigest,
		RetentionCommitment: activation.Info.RetentionCommitment,
	})
	return nil
}

// CompleteGenerationActivation releases the in-memory SQL fence once raftstore
// has durably published the exact selected generation as active.
func CompleteGenerationActivation(host WALBaseHost, completion raftstore.GenerationActivationCompletion) {
	if !host.Valid() {
		return
	}
	host.Lock()
	pending := host.WALBasePending()
	if host.CheckLocked() == nil && host.WALBaseState() == WALBaseSelectPending && completion.Matches(
		pending.FamilyID, pending.Generation, pending.BindingDigest,
	) {
		host.SetWALBaseState(WALBaseIdle)
		host.SetWALBasePending(raftstore.GenerationActivationIdentity{})
		host.WakeWALBaseWaitersLocked()
	}
	host.Unlock()
}

// OpenGenerationActivation validates and opens an activation snapshot certificate.
func OpenGenerationActivation(
	activation raftstore.GenerationActivation,
	errInvalid error,
) (replicatedstate.SnapshotBaseCertificate, error) {
	if activation.Snapshot == nil || activation.Info.Generation == 0 ||
		activation.Info.FamilyID == ([16]byte{}) ||
		activation.Info.BindingDigest == ([sha256.Size]byte{}) ||
		activation.Info.SnapshotBaseDigest == ([sha256.Size]byte{}) ||
		activation.Info.RetentionCommitment == ([sha256.Size]byte{}) ||
		activation.Info.BaseIndex != activation.Snapshot.GetMetadata().GetIndex() ||
		activation.Info.BaseTerm != activation.Snapshot.GetMetadata().GetTerm() ||
		activation.Info.HardCommit < activation.Info.BaseIndex {
		return replicatedstate.SnapshotBaseCertificate{}, errInvalid
	}
	certificate, err := replicatedstate.OpenSnapshotBase(activation.Snapshot)
	if err != nil || certificate.Digest != activation.Info.SnapshotBaseDigest ||
		certificate.Manifest.State.Applied != activation.Info.BaseIndex {
		return replicatedstate.SnapshotBaseCertificate{}, errors.Join(errInvalid, err)
	}
	return certificate, nil
}

// WALMatchesReplicatedBinding checks that a raftstore WAL identity matches binding.
func WALMatchesReplicatedBinding(
	identity raftstore.Identity,
	topologyRecoveryEpoch uint64,
	binding StoreBinding,
) bool {
	return identity.ClusterID == binding.ClusterID &&
		identity.ClusterIncarnation == binding.ClusterIncarnation &&
		topologyRecoveryEpoch == binding.TopologyRecoveryEpoch &&
		identity.Distribution == binding.Distribution && identity.Shard == binding.Shard &&
		identity.AllocationGeneration == binding.AllocationGeneration &&
		identity.ShardIncarnation == binding.ShardIncarnation &&
		identity.GroupID == binding.GroupID && identity.MemberID == binding.MemberID &&
		identity.StoreID == binding.StoreID
}

// BindWALBasePreparation binds a snapshot-base digest and retention witness.
func BindWALBasePreparation(
	snapshotBaseDigest [sha256.Size]byte,
	witness durable.CheckpointRetentionWitness,
) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(WALBasePreparationDomain)
	_, _ = h.Write(snapshotBaseDigest[:])
	witnessCommitment := witness.Commitment()
	_, _ = h.Write(witnessCommitment[:])
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}

// EqualWALBaseTable compares raw bytes against name without allocating.
func EqualWALBaseTable(raw []byte, name string) bool {
	if len(raw) != len(name) {
		return false
	}
	for index := range raw {
		if raw[index] != name[index] {
			return false
		}
	}
	return true
}

// WALBaseRequiredWorkspaceBytes computes the required no-growth workspace capacity.
func WALBaseRequiredWorkspaceBytes(base StoreIdentity, apply ApplyIdentity, errMismatch error) (int, error) {
	requiredFor := func(limits Limits) (int, error) {
		capacity, err := replicatedstate.RequiredSnapshotArtifactPayloadCapacity(
			replicatedstate.DefaultSnapshotArtifactChunkBytes,
			limits.MaxKeyBytes,
			limits.MaxDocumentBytes,
		)
		if err != nil {
			return 0, errors.Join(errMismatch, err)
		}
		return capacity, nil
	}
	required, err := replicatedstate.RequiredSnapshotArtifactSystemPayloadCapacity(
		replicatedstate.DefaultSnapshotArtifactChunkBytes,
		apply.SystemLimits.MaxKeyBytes, apply.SystemLimits.MaxDocumentBytes)
	if err != nil {
		return 0, err
	}
	for ordinal := range base.Relations {
		capacity, err := requiredFor(base.Relations[ordinal].Limits)
		if err != nil {
			return 0, err
		}
		required = max(required, capacity)
	}
	if apply.CaptureLimits.MaxKeyBytes <= 0 ||
		apply.CaptureLimits.MaxKeyBytes > replication.MaxMutationKeyBytes ||
		apply.CaptureLimits.MaxDocumentBytes <= 0 ||
		apply.CaptureLimits.MaxDocumentBytes > replicatedstate.MaxTransitionCaptureRecordBytes {
		return 0, errMismatch
	}
	required = max(required, replicatedstate.DefaultSnapshotArtifactChunkBytes)
	return required, nil
}

// EqualWALBaseManifestShape binds a streamed certificate to the catalog's
// complete logical relation shape.
func EqualWALBaseManifestShape(manifest replicatedstate.SnapshotArtifactManifest, base StoreIdentity) bool {
	if base.RelationCount == 0 || len(base.Relations) != int(base.RelationCount) ||
		!EqualWALBaseTable(manifest.UserTable, base.UserTable) {
		return false
	}
	if base.RelationCount == 1 {
		return !manifest.Bundle && len(manifest.Relations) == 0 &&
			manifest.RelationManifestDigest == ([sha256.Size]byte{})
	}
	if !manifest.Bundle || len(manifest.Relations) != int(base.RelationCount) ||
		manifest.RelationManifestDigest == ([sha256.Size]byte{}) {
		return false
	}
	for ordinal := range base.Relations {
		stored := base.Relations[ordinal]
		artifact := manifest.Relations[ordinal]
		var kind replicatedstate.RelationKind
		switch stored.Kind {
		case RelationJSON:
			kind = replicatedstate.RelationJSON
		case RelationGlobalIndex:
			kind = replicatedstate.RelationGlobalIndex
		default:
			return false
		}
		if artifact.Relation != replication.RelationID(stored.Relation) ||
			artifact.Kind != kind ||
			!EqualWALBaseTable(artifact.Table, stored.Table) {
			return false
		}
	}
	return true
}

// EqualWALBaseManifest adds the exact Machine schema digest to the shape proof.
func EqualWALBaseManifest(
	manifest replicatedstate.SnapshotArtifactManifest,
	base StoreIdentity,
	machineDigest [sha256.Size]byte,
) bool {
	if !EqualWALBaseManifestShape(manifest, base) || machineDigest == ([sha256.Size]byte{}) {
		return false
	}
	if base.RelationCount == 1 {
		return true
	}
	return manifest.RelationManifestDigest == machineDigest
}

// WALBaseBindingMatches binds a certificate to this store, allowing monotonic
// schema generation advancement from metadata-only manifest steps.
func WALBaseBindingMatches(
	certified replicatedstate.Binding, base StoreIdentity, owned distribution.KeyRange,
) bool {
	want := StateBindingAt(base, owned)
	if certified.SchemaGeneration < want.SchemaGeneration {
		return false
	}
	want.SchemaGeneration = certified.SchemaGeneration
	return certified == want
}

// MatchesWALBaseManifest checks manifest against host's live machine digest
// and full bundle identity.
func MatchesWALBaseManifest(
	host WALBaseHost,
	manifest replicatedstate.SnapshotArtifactManifest,
	base StoreIdentity,
) bool {
	machine := host.Machine()
	if machine == nil {
		return false
	}
	digest, err := machine.RelationManifestDigest()
	return err == nil && EqualWALBaseManifest(manifest, host.BundleIdentityLocked(base), digest)
}
