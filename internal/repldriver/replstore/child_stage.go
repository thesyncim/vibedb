package replstore

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// ExpectedTxnLogOptions returns the exact sealed transaction-marker profile for expected.
func ExpectedTxnLogOptions(expected StoreIdentity) durable.TxnLogOptions {
	return durable.TxnLogOptions{
		Capacity:         expected.Sidecars.TransactionMarkerBytes,
		SealedCapacity:   true,
		PortableCapacity: true,
	}
}

// ValidateChildArtifactProfile verifies split artifact coordinates and placement
// program digest against expected identity and shard keys.
func ValidateChildArtifactProfile(
	expected StoreIdentity,
	partitioner *rangesplit.Partitioner,
	artifact rangesplit.ChildArtifactManifest,
	shardKeys []string,
	ownedRange distribution.KeyRange,
	proofErr error,
	validateSplitRelations func() error,
) error {
	if partitioner == nil || !artifact.Present || artifact.PlanDigest != partitioner.Digest() ||
		partitioner.TableName() != expected.UserTable ||
		string(partitioner.SourceDistribution()) != expected.Binding.Distribution ||
		string(artifact.Descriptor.Shard) != expected.Binding.Shard ||
		uint64(artifact.Descriptor.AllocationGeneration) != expected.Binding.AllocationGeneration ||
		uint64(artifact.Descriptor.OwnershipEpoch) != expected.Binding.Authority.OwnershipEpoch ||
		uint64(artifact.TargetRoutingVersion) != expected.Binding.Authority.RoutingVersion ||
		artifact.Descriptor.Range != ownedRange {
		return proofErr
	}
	program, err := distribution.CompileDocumentPointProgram(
		shardKeys, distribution.DefaultVirtualBucketBits,
	)
	if err != nil || program.Digest() != artifact.PlacementDigest {
		return errors.Join(proofErr, err)
	}
	return validateSplitRelations()
}

// OpenChildStage claims the bound user table (or bundle) for exclusive child staging.
func OpenChildStage(
	h ChildStageOpenHost,
	expected StoreIdentity,
	partitioner *rangesplit.Partitioner,
	artifact rangesplit.ChildArtifactManifest,
	persistedCursor []byte,
	stageOptions rangesplit.ChildStageOptions,
) error {
	errs := h.Errors()
	if err := h.ValidateApplyOptions(expected); err != nil {
		return err
	}
	expected = OwnedIdentity(expected)
	h.ConnectorLock()
	defer h.ConnectorUnlock()
	if h.ConnectorClosed() {
		return errs.DatabaseClosed
	}
	if refs := h.ConnectorRefs(); refs != 0 || h.ConnectorExclusive() {
		return fmt.Errorf("%w: %d live SQL/apply owner(s)", errs.ChildStageBusy, refs)
	}
	h.CoreLock()
	defer h.CoreUnlock()
	if h.CoreClosed() {
		return errs.DatabaseClosed
	}
	if h.HasStageOrApplyClaim() {
		return errs.ChildStageBusy
	}
	if !h.MatchesBaseIdentity(expected) {
		return errs.StoreIdentity
	}
	if err := h.SettleCatalogLocked(); err != nil {
		return fmt.Errorf("vibedb: settle SQL catalog before child staging: %w", err)
	}
	txnLog := h.TxnLog()
	if txnLog == nil || txnLog.Options() != ExpectedTxnLogOptions(expected) {
		return fmt.Errorf("%w: transaction-marker profile", errs.ApplyMismatch)
	}
	if err := h.QualifyMarker(); err != nil {
		return fmt.Errorf("vibedb: qualify replicated transaction marker: %w", err)
	}
	userColl := h.RelationCollection(expected.UserTable)
	if userColl == nil {
		return fmt.Errorf("%w: replicated user table is unavailable", errs.ApplyMismatch)
	}
	var stage *rangesplit.ChildStage
	var err error
	if expected.RelationCount == 1 {
		stage, err = rangesplit.NewChildStageWithOptions(
			partitioner, artifact, userColl, persistedCursor, stageOptions,
		)
	} else {
		collections := make([]*durable.Table, len(expected.Relations))
		for ordinal := range expected.Relations {
			coll := h.RelationCollection(expected.Relations[ordinal].Table)
			if coll == nil {
				return fmt.Errorf("%w: replicated relation %q is unavailable", errs.ApplyMismatch, expected.Relations[ordinal].Table)
			}
			collections[ordinal] = coll
		}
		stage, err = rangesplit.NewChildStageBundleWithOptions(
			partitioner, artifact, collections, persistedCursor, stageOptions,
		)
	}
	if err != nil {
		return errors.Join(errs.ChildStageProof, err)
	}
	if err := h.ValidatePublishedApplyForStage(expected, stage); err != nil {
		return err
	}
	h.InstallStageClaim(stage, artifact.Descriptor.Range)
	return nil
}

// ActivateChildStage publishes or reuses the hidden apply target, initializes
// its state row against the sealed child image, and transfers ownership.
func ActivateChildStage(
	h ChildStageActivateHost,
	certificate rangesplit.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
) (*pb.Snapshot, replicatedstate.SnapshotArtifactManifest, error) {
	errs := h.Errors()
	if err := replicatedstate.ValidateSnapshotArtifactOptions(artifactOptions); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	stage := h.Stage()
	if stage == nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, errs.ChildStageClosed
	}
	if err := stage.CheckActivationCoordinates(certificate, h.StateBinding()); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, errors.Join(errs.ChildStageProof, err)
	}
	ok, err := h.LockAndVerifyForActivate()
	if err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	if !ok {
		return nil, replicatedstate.SnapshotArtifactManifest{}, errs.ChildStageClosed
	}
	defer h.UnlockAfterActivate()

	if err := h.SettleCatalogLocked(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, fmt.Errorf("vibedb: settle SQL catalog before child activation: %w", err)
	}
	txnLog := h.TxnLog()
	base := h.Base()
	if txnLog == nil || txnLog.Options() != ExpectedTxnLogOptions(base) {
		return nil, replicatedstate.SnapshotArtifactManifest{}, errs.ApplyMismatch
	}
	if err := h.QualifyMarker(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, fmt.Errorf("vibedb: qualify replicated transaction marker: %w", err)
	}
	identityZero, systemTable, captureTable, systemLimits, txnLimits, err := h.PrepareApplyStorage()
	if !identityZero {
		h.MarkSeedPending()
	}
	if err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	system := replicatedstate.TableTarget{
		Table:      systemTable,
		Validation: replicatedstate.ValidationOpaqueBinary,
		Limits: replicatedstate.TableLimits{
			MaxKeyBytes:          systemLimits.MaxKeyBytes,
			MaxDocumentBytes:     systemLimits.MaxDocumentBytes,
			MaxDistinctMutations: systemLimits.MaxBatchDocuments,
			MaxBatchBytes:        systemLimits.MaxBatchBytes,
		},
	}
	var groupMembers []durable.NamedTable
	var prepared *replicatedstate.StagedSnapshotPreparation
	var seedImages []durable.CheckpointGroupSeedImage
	if base.RelationCount == 1 {
		var userTable *durable.Table
		prepared, groupMembers, userTable, err = h.PrepareSingleTarget(certificate, staticBootstrap, system, artifactOptions)
		if err != nil {
			return nil, replicatedstate.SnapshotArtifactManifest{}, err
		}
		seedImages = []durable.CheckpointGroupSeedImage{{
			Table: userTable, Generation: prepared.UserGeneration(),
		}}
		if captureTable != nil {
			seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
				Table:      captureTable,
				Generation: prepared.CaptureGeneration(),
			})
		}
	} else {
		var relations []replicatedstate.RelationTable
		prepared, groupMembers, relations, err = h.PrepareBundleTarget(certificate, staticBootstrap, system, artifactOptions)
		if err != nil {
			return nil, replicatedstate.SnapshotArtifactManifest{}, err
		}
		seedImages = make([]durable.CheckpointGroupSeedImage, 0, len(relations)+1)
		for ordinal := range relations {
			generation, ok := prepared.RelationGeneration(ordinal)
			if !ok {
				return nil, replicatedstate.SnapshotArtifactManifest{}, errs.ChildStageProof
			}
			seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
				Table: relations[ordinal].Target.Table, Generation: generation,
			})
		}
		if captureTable != nil {
			seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
				Table:      captureTable,
				Generation: prepared.CaptureGeneration(),
			})
		}
	}
	seedEnvelope := prepared.AppendSeedEnvelope(nil)
	seedKey := prepared.AppendSeedKey(nil)
	seed := durable.CheckpointGroupSeed{
		Applied: prepared.AppliedIndex(), Member: prepared.SeedMember(),
		Envelope: seedEnvelope, Images: seedImages,
	}
	group := h.CheckpointGroup()
	if group == nil {
		group, err = durable.NewSeededCheckpointGroup(
			txnLog, groupMembers, seed, durable.CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true},
		)
		if err != nil {
			return nil, replicatedstate.SnapshotArtifactManifest{}, fmt.Errorf("vibedb: certify replicated child seed: %w", err)
		}
		h.SetCheckpointGroup(group)
	} else if !group.Owns(groupMembers) {
		return nil, replicatedstate.SnapshotArtifactManifest{}, fmt.Errorf("%w: checkpoint-group membership", errs.ApplyMismatch)
	}
	if group.SeedActivationPending() {
		if err := group.Seed(seed, groupMembers[0], txnLimits, seedKey); err != nil {
			return nil, replicatedstate.SnapshotArtifactManifest{}, fmt.Errorf("vibedb: publish replicated child seed: %w", err)
		}
	}
	machine, baseSnap, manifest, err := prepared.Finish(group)
	if err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, fmt.Errorf("vibedb: finish replicated child: %w", err)
	}
	baseCertificate, err := replicatedstate.OpenSnapshotBase(baseSnap)
	if err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, fmt.Errorf("vibedb: authenticate replicated child base: %w", err)
	}
	h.InstallActivatedClaim(machine, baseCertificate.Digest)
	return baseSnap, manifest, nil
}
