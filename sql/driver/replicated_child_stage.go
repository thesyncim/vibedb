//go:build !norepl

package driver

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	ErrReplicatedChildStageBusy   = errors.New("vibedb: replicated child stage already has an owner")
	ErrReplicatedChildStageClosed = errors.New("vibedb: replicated child stage is closed")
	ErrReplicatedChildStageProof  = errors.New("vibedb: replicated child stage proof mismatch")
)

// ReplicatedChildStage is the exclusive, non-serving SQL ownership claim used
// while one split child is streamed directly into its final user table.
// It exposes proof-carrying range-split operations but never the table,
// transaction log, or underlying replicated-state machine.
type ReplicatedChildStage struct {
	mu sync.Mutex

	owner    *dbConnector
	database *database
	table    *table
	base     ReplicatedShardStoreIdentity
	options  ReplicatedApplyOptions
	stage    *rangesplit.ChildStage
	owned    distribution.KeyRange
	closed   bool
}

// ReplicatedChildActivation is the no-copy handoff from a sealed child stage
// to normal SQL replicated apply. SnapshotBase is the small immutable Raft
// prefix certificate that a new raftstore must use before the claim can serve.
type ReplicatedChildActivation struct {
	Apply            *ReplicatedApply
	ApplyIdentity    ReplicatedApplyIdentity
	SnapshotBase     *pb.Snapshot
	ArtifactManifest replicatedstate.SnapshotArtifactManifest
}

// OpenReplicatedChildStage exclusively claims the already-bound final user
// table for one exact child artifact. A published apply descriptor is
// accepted only for recovery with an exact sealed cursor and matching options.
func (d *Database) OpenReplicatedChildStage(
	expected ReplicatedShardStoreIdentity,
	partitioner *rangesplit.Partitioner,
	artifact rangesplit.ChildArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
	stageOptions rangesplit.ChildStageOptions,
) (*ReplicatedChildStage, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return nil, err
	}
	if err := validateReplicatedChildArtifactProfile(
		expected, partitioner, artifact, applyOptions,
	); err != nil {
		return nil, err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	applyOptions.Placement = ownedReplicatedPlacementProfile(applyOptions.Placement)
	if d == nil || d.connector == nil {
		return nil, ErrDatabaseClosed
	}

	connector := d.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil {
		return nil, ErrDatabaseClosed
	}
	if connector.refs != 0 || connector.isExclusive() {
		return nil, fmt.Errorf(
			"%w: %d live SQL/apply owner(s)", ErrReplicatedChildStageBusy, connector.refs,
		)
	}
	core := connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed {
		return nil, ErrDatabaseClosed
	}
	if core.getReplicatedChildStageClaim() != nil || core.getReplicatedApplyClaim() != nil {
		return nil, ErrReplicatedChildStageBusy
	}
	if core.catalog.getReplicatedShardStore() == nil ||
		!core.catalog.getReplicatedShardStore().Equal(expected) {
		return nil, ErrReplicatedShardStoreIdentityMismatch
	}
	if err := core.settleCatalogLocked(); err != nil {
		return nil, fmt.Errorf(
			"vibedb: settle SQL catalog before child staging: %w", err,
		)
	}
	wantTxnOptions := expectedTxnLogOptions(expected)
	if core.txnLog == nil || core.txnLog.Options() != wantTxnOptions {
		return nil, fmt.Errorf(
			"%w: transaction-marker profile", ErrReplicatedApplyMismatch,
		)
	}
	var markerErr error
	if core.checkpointGroup != nil || core.isReplicatedSeedPending() ||
		core.catalog.getReplicatedApply() != nil {
		markerErr = core.txnLog.QualifyMinted()
	} else {
		markerErr = core.txnLog.EnsureMinted()
	}
	if markerErr != nil {
		return nil, fmt.Errorf(
			"vibedb: qualify replicated transaction marker: %w", markerErr,
		)
	}
	t := core.tables.get(expected.UserTable)
	if t == nil || t.collection == nil {
		return nil, fmt.Errorf(
			"%w: replicated user table is unavailable", ErrReplicatedApplyMismatch,
		)
	}
	var stage *rangesplit.ChildStage
	var err error
	if expected.RelationCount == 1 {
		stage, err = rangesplit.NewChildStageWithOptions(
			partitioner, artifact, t.collection, persistedCursor, stageOptions,
		)
	} else {
		collections := make([]*durable.Table, len(expected.Relations))
		for ordinal := range expected.Relations {
			relation := core.tables.get(expected.Relations[ordinal].Table)
			if relation == nil || relation.collection == nil {
				return nil, fmt.Errorf(
					"%w: replicated relation %q is unavailable",
					ErrReplicatedApplyMismatch, expected.Relations[ordinal].Table,
				)
			}
			collections[ordinal] = relation.collection
		}
		stage, err = rangesplit.NewChildStageBundleWithOptions(
			partitioner, artifact, collections, persistedCursor, stageOptions,
		)
	}
	if err != nil {
		return nil, errors.Join(ErrReplicatedChildStageProof, err)
	}
	if apply := core.catalog.getReplicatedApply(); apply != nil {
		cursor, ok := stage.Cursor()
		if !ok || cursor.Phase() != rangesplit.ChildStageSealed ||
			!apply.matchesOptions(expected, applyOptions) || core.getReplicatedApplyTable() == nil {
			return nil, ErrReplicatedChildStageProof
		}
	}
	claim := &ReplicatedChildStage{
		owner: connector, database: core, table: t, base: expected,
		options: applyOptions, stage: stage, owned: artifact.Descriptor.Range,
	}
	core.setReplicatedChildStageClaim(claim)
	connector.setExclusive(true)
	connector.refs++
	return claim, nil
}

func validateReplicatedChildArtifactProfile(
	expected ReplicatedShardStoreIdentity,
	partitioner *rangesplit.Partitioner,
	artifact rangesplit.ChildArtifactManifest,
	options ReplicatedApplyOptions,
) error {
	if partitioner == nil || !artifact.Present || artifact.PlanDigest != partitioner.Digest() ||
		partitioner.TableName() != expected.UserTable ||
		string(partitioner.SourceDistribution()) != expected.Binding.Distribution ||
		string(artifact.Descriptor.Shard) != expected.Binding.Shard ||
		uint64(artifact.Descriptor.AllocationGeneration) != expected.Binding.AllocationGeneration ||
		uint64(artifact.Descriptor.OwnershipEpoch) != expected.Binding.Authority.OwnershipEpoch ||
		uint64(artifact.TargetRoutingVersion) != expected.Binding.Authority.RoutingVersion ||
		artifact.Descriptor.Range != options.Placement.Range {
		return ErrReplicatedChildStageProof
	}
	program, err := distribution.CompileDocumentPointProgram(
		options.Placement.ShardKeys, distribution.DefaultVirtualBucketBits,
	)
	if err != nil || program.Digest() != artifact.PlacementDigest {
		return errors.Join(ErrReplicatedChildStageProof, err)
	}
	// A recipe that routes only the base relation of a multi-relation store
	// would stage a child without its index rows; refuse before the claim.
	return validateReplicatedSplitRelations(expected, partitioner, ErrReplicatedChildStageProof)
}

func expectedTxnLogOptions(
	expected ReplicatedShardStoreIdentity,
) (result durable.TxnLogOptions) {
	result.Capacity = expected.Sidecars.TransactionMarkerBytes
	result.SealedCapacity = true
	result.PortableCapacity = true
	return result
}

// Cursor returns the detached current durable stage cursor.
func (s *ReplicatedChildStage) Cursor() (rangesplit.ChildStageCursor, bool) {
	if s == nil {
		return rangesplit.ChildStageCursor{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return rangesplit.ChildStageCursor{}, false
	}
	return s.stage.Cursor()
}

// ArtifactComplete reports whether the complete artifact has entered tail
// catch-up. It grants no serving or apply authority.
func (s *ReplicatedChildStage) ArtifactComplete() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.stage != nil && s.stage.ArtifactComplete()
}

// ReceiveArtifact streams verified child chunks directly into the final user
// table while the exclusive non-serving claim is held.
func (s *ReplicatedChildStage) ReceiveArtifact(
	r io.Reader,
	persist rangesplit.ChildStageCursorPersistence,
) (rangesplit.ChildArtifactManifest, error) {
	if s == nil {
		return rangesplit.ChildArtifactManifest{}, ErrReplicatedChildStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return rangesplit.ChildArtifactManifest{}, ErrReplicatedChildStageClosed
	}
	return s.stage.ReceiveArtifact(r, persist)
}

// ApplyTailBatch applies one verified consecutive translated batch directly to
// the final user table and persists its caller-owned progress cursor.
func (s *ReplicatedChildStage) ApplyTailBatch(
	batch rangesplit.TailBatch,
	persist rangesplit.ChildStageCursorPersistence,
) error {
	if s == nil {
		return ErrReplicatedChildStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return ErrReplicatedChildStageClosed
	}
	return s.stage.ApplyTailBatch(batch, persist)
}

// Activate publishes or reuses the hidden apply target, initializes its
// state row against the sealed child image, and atomically transfers this
// exclusive claim to normal ReplicatedApply. The returned snapshot base still
// must initialize the destination raftstore before serving.
func (s *ReplicatedChildStage) Activate(
	certificate rangesplit.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
) (ReplicatedChildActivation, error) {
	return s.activate(certificate, staticBootstrap, artifactOptions, nil)
}

func (s *ReplicatedChildStage) activate(
	certificate rangesplit.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
	persist func(*database) (bool, error),
) (ReplicatedChildActivation, error) {
	if s == nil {
		return ReplicatedChildActivation{}, ErrReplicatedChildStageClosed
	}
	if err := replicatedstate.ValidateSnapshotArtifactOptions(artifactOptions); err != nil {
		return ReplicatedChildActivation{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil || s.owner == nil || s.database == nil {
		return ReplicatedChildActivation{}, ErrReplicatedChildStageClosed
	}
	if err := s.stage.CheckActivationCoordinates(
		certificate, replicatedStateBindingAt(s.base, s.owned),
	); err != nil {
		return ReplicatedChildActivation{}, errors.Join(
			ErrReplicatedChildStageProof, err,
		)
	}

	connector := s.owner
	connector.mu.Lock()
	defer connector.mu.Unlock()
	core := s.database
	core.mu.Lock()
	defer core.mu.Unlock()
	if connector.closed || connector.db != core || !connector.isExclusive() ||
		connector.refs != 1 || core.closed || core.getReplicatedChildStageClaim() != s ||
		core.getReplicatedApplyClaim() != nil || core.catalog.getReplicatedShardStore() == nil ||
		!core.catalog.getReplicatedShardStore().Equal(s.base) ||
		core.tables.get(s.base.UserTable) != s.table {
		return ReplicatedChildActivation{}, ErrReplicatedChildStageClosed
	}
	if err := core.settleCatalogLocked(); err != nil {
		return ReplicatedChildActivation{}, fmt.Errorf(
			"vibedb: settle SQL catalog before child activation: %w", err,
		)
	}
	if core.txnLog == nil || core.txnLog.Options() != expectedTxnLogOptions(s.base) {
		return ReplicatedChildActivation{}, ErrReplicatedApplyMismatch
	}
	var markerErr error
	if core.checkpointGroup != nil || core.isReplicatedSeedPending() ||
		core.catalog.getReplicatedApply() != nil {
		markerErr = core.txnLog.QualifyMinted()
	} else {
		markerErr = core.txnLog.EnsureMinted()
	}
	if markerErr != nil {
		return ReplicatedChildActivation{}, fmt.Errorf(
			"vibedb: qualify replicated transaction marker: %w", markerErr,
		)
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(
		s.base, s.options, persist,
	)
	result := ReplicatedChildActivation{ApplyIdentity: identity}
	// Once the apply descriptor is durable or its publication outcome is
	// unknown, the staged user image has durable activation intent. Keep it
	// non-serving even if this stage is later closed after any activation error.
	// A zero identity means descriptor publication failed definitively and the
	// unpublished participant was discharged, so that case remains resumable as
	// an ordinary pre-activation stage.
	if !identity.IsZero() {
		core.setReplicatedSeedPending(true)
	}
	if err != nil {
		return result, err
	}
	claim := &ReplicatedApply{
		owner: connector, database: core, table: s.table, identity: identity,
		exclusiveConnector: true,
	}
	system := replicatedstate.TableTarget{
		Table:      core.getReplicatedApplyTable(),
		Validation: replicatedstate.ValidationOpaqueBinary,
		Limits:     replicatedStateTableLimits(identity.SystemLimits),
	}
	machineOptions := claim.servingMachineOptions(s.base)
	var groupMembers []durable.NamedTable
	var prepared *replicatedstate.StagedSnapshotPreparation
	var seedImages []durable.CheckpointGroupSeedImage
	if s.base.RelationCount == 1 {
		validator := newReplicatedSQLMutationValidator(
			s.base, s.table, identity.Placement,
		)
		groupMembers, err = replicatedApplyCheckpointMembers(s.base, core)
		if err != nil {
			return result, err
		}
		prepared, err = s.stage.PrepareReplicatedChild(
			certificate,
			rangesplit.ChildActivationTarget{
				Binding: replicatedStateBindingAt(s.base, s.owned), StaticBootstrap: staticBootstrap,
				System: system,
				User: replicatedstate.UserTable{
					Name:         s.base.UserTable,
					LocalIndexes: s.table.replicatedApplyLocalIndexes(),
					Target: replicatedstate.TableTarget{
						Table:            s.table.collection,
						Validation:       replicatedstate.ValidationProfile(identity.ValidationProfile),
						ValidationDigest: identity.ValidationDigest,
						Validator:        validator, ObserveMutationAttempt: claim.observeMutationAttempt,
						Limits: replicatedStateTableLimits(s.base.UserLimits),
					},
				},
				TxnLog: core.txnLog, MachineOptions: machineOptions,
				ArtifactOptions: artifactOptions,
			},
		)
		if err != nil {
			return result, fmt.Errorf("vibedb: activate replicated child: %w", err)
		}
		seedImages = []durable.CheckpointGroupSeedImage{{
			Table: s.table.collection, Generation: prepared.UserGeneration(),
		}}
		if capture := core.getReplicatedCaptureTable(); capture != nil {
			seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
				Table:      capture,
				Generation: prepared.CaptureGeneration(),
			})
		}
	} else {
		groupMembers, err = replicatedApplyCheckpointMembers(s.base, core)
		if err != nil {
			return result, err
		}
		relations, relationErr := replicatedApplyRelations(s.base, identity, core, claim)
		if relationErr != nil {
			return result, relationErr
		}
		prepared, err = s.stage.PrepareReplicatedChildBundle(
			certificate,
			rangesplit.ChildBundleActivationTarget{
				Binding: replicatedStateBindingAt(s.base, s.owned), StaticBootstrap: staticBootstrap,
				System: system, Relations: relations,
				TxnLog: core.txnLog, MachineOptions: machineOptions,
				ArtifactOptions: artifactOptions,
			},
		)
		if err != nil {
			return result, fmt.Errorf("vibedb: activate replicated child: %w", err)
		}
		// Every fixed member except the seed owner is an imported image whose
		// exact scanned generation fences the scan-to-ownership handoff.
		seedImages = make([]durable.CheckpointGroupSeedImage, 0, len(relations)+1)
		for ordinal := range relations {
			generation, ok := prepared.RelationGeneration(ordinal)
			if !ok {
				return result, ErrReplicatedChildStageProof
			}
			seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
				Table: relations[ordinal].Target.Table, Generation: generation,
			})
		}
		if capture := core.getReplicatedCaptureTable(); capture != nil {
			seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
				Table:      capture,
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
	if core.checkpointGroup == nil {
		core.checkpointGroup, err = durable.NewSeededCheckpointGroup(core.txnLog, groupMembers, seed, durable.CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true})
		if err != nil {
			return result, fmt.Errorf(
				"vibedb: certify replicated child seed: %w", err,
			)
		}
	} else if !core.checkpointGroup.Owns(groupMembers) {
		return result, fmt.Errorf(
			"%w: checkpoint-group membership", ErrReplicatedApplyMismatch,
		)
	}
	if core.checkpointGroup.SeedActivationPending() {
		if err := core.checkpointGroup.Seed(
			seed, groupMembers[0], identity.TxnLimits, seedKey,
		); err != nil {
			return result, fmt.Errorf("vibedb: publish replicated child seed: %w", err)
		}
	}
	machine, base, manifest, err := prepared.Finish(core.checkpointGroup)
	if err != nil {
		return result, fmt.Errorf("vibedb: finish replicated child: %w", err)
	}
	baseCertificate, err := replicatedstate.OpenSnapshotBase(base)
	if err != nil {
		return result, fmt.Errorf("vibedb: authenticate replicated child base: %w", err)
	}
	claim.machine = machine
	claim.activationBasePending = baseCertificate.Digest
	core.setReplicatedChildStageClaim(nil)
	core.setReplicatedApplyClaim(claim)
	s.closed = true
	s.stage = nil
	result.Apply = claim
	result.SnapshotBase = base
	result.ArtifactManifest = manifest
	return result, nil
}

// Close releases an unactivated stage and its exclusive connector reference.
// It never removes staged rows or durable progress; an exact reopen resumes it.
func (s *ReplicatedChildStage) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	connector := s.owner
	core := s.database
	if connector == nil || core == nil {
		s.closed = true
		return nil
	}
	connector.mu.Lock()
	core.mu.Lock()
	if core.getReplicatedChildStageClaim() != s || !connector.isExclusive() {
		core.mu.Unlock()
		connector.mu.Unlock()
		return ErrReplicatedChildStageClosed
	}
	core.setReplicatedChildStageClaim(nil)
	connector.setExclusive(false)
	s.closed = true
	s.stage = nil
	core.mu.Unlock()
	connector.mu.Unlock()
	return connector.release()
}
