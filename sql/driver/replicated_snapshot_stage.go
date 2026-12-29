//go:build !norepl

package driver

import (
	"errors"
	"fmt"
	"io"

	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	ErrReplicatedSnapshotStageBusy   = repldriver.ErrSnapshotStageBusy
	ErrReplicatedSnapshotStageClosed = repldriver.ErrSnapshotStageClosed
	ErrReplicatedSnapshotStageProof  = repldriver.ErrSnapshotStageProof
)

type replicatedSnapshotStageFaultPoint = repldriver.SnapshotStageFaultPoint

const (
	replicatedSnapshotStageAfterGroupCreate     = repldriver.SnapshotStageAfterGroupCreate
	replicatedSnapshotStageAfterSeed            = repldriver.SnapshotStageAfterSeed
	replicatedSnapshotStageAfterMachineOpen     = repldriver.SnapshotStageAfterMachineOpen
	replicatedSnapshotStageAfterSnapshotInstall = repldriver.SnapshotStageAfterSnapshotInstall
)

// ResumeReplicatedSnapshotActivation reclaims an already-certified snapshot
// activation after process restart. resumed is false only while no complete
// snapshot-base transition exists, in which case the caller must resume the
// artifact stage. A completed but non-matching transition fails closed.
func (d *Database) ResumeReplicatedSnapshotActivation(
	expected ReplicatedShardStoreIdentity,
	manifest replicatedstate.SnapshotArtifactManifest,
	staticBootstrap *pb.Snapshot,
	applyOptions ReplicatedApplyOptions,
) (activation ReplicatedChildActivation, resumed bool, err error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return activation, false, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return activation, false, err
	}
	if d == nil || d.connector == nil {
		return activation, false, ErrDatabaseClosed
	}
	connector := d.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil || connector.refs != 0 || connector.isExclusive() {
		return activation, false, ErrReplicatedSnapshotStageBusy
	}
	core := connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed || core.getReplicatedApplyClaim() != nil || core.getReplicatedChildStageClaim() != nil ||
		core.getReplicatedSnapshotStageClaim() != nil {
		return activation, false, ErrReplicatedSnapshotStageBusy
	}
	if core.checkpointGroup == nil {
		return activation, false, nil
	}
	seedApplied, seeded := core.checkpointGroup.SeedAppliedIndex()
	if !seeded || seedApplied != manifest.State.Applied {
		return activation, false, fmt.Errorf(
			"%w: durable seed cut %d/%d seeded=%v",
			ErrReplicatedSnapshotStageProof, seedApplied, manifest.State.Applied, seeded,
		)
	}
	if core.checkpointGroup.SeedActivationPending() {
		return activation, false, nil
	}
	if core.catalog.getReplicatedShardStore() == nil ||
		!core.catalog.getReplicatedShardStore().Equal(expected) ||
		core.catalog.getReplicatedApply() == nil ||
		manifest.State.Binding != replicatedStateBindingAt(expected, applyOptions.Placement.Range) ||
		!equalWALBaseManifestShape(manifest, expected) {
		return activation, false, fmt.Errorf("%w: durable activation identity", ErrReplicatedSnapshotStageProof)
	}
	if err := core.settleCatalogLocked(); err != nil {
		return activation, false, err
	}
	table := core.tables.get(expected.UserTable)
	if table == nil || table.collection == nil || core.getReplicatedApplyTable() == nil {
		return activation, false, fmt.Errorf("%w: durable activation tables", ErrReplicatedSnapshotStageProof)
	}
	members, err := replicatedApplyCheckpointMembers(expected, core)
	if err != nil || !core.checkpointGroup.Owns(members) {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(expected, applyOptions, nil)
	if err != nil {
		return activation, false, err
	}
	snapshotBase, err := replicatedstate.BuildSnapshotBase(manifest, staticBootstrap)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	certificate, err := replicatedstate.OpenSnapshotBase(snapshotBase)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	claim := &ReplicatedApply{owner: connector, database: core, table: table,
		identity: identity, exclusiveConnector: true}
	relations, err := replicatedApplyRelations(expected, identity, core, claim)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	machine, err := replicatedstate.OpenBundle(
		replicatedStateBindingAt(expected, applyOptions.Placement.Range), staticBootstrap,
		replicatedstate.TableTarget{Table: core.getReplicatedApplyTable(),
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(identity.SystemLimits)},
		relations, core.txnLog, claim.servingMachineOptions(expected),
	)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	if err := repldriver.VerifyResumedSnapshotMachine(
		machine, manifest, certificate.Digest, core.getReplicatedCaptureTable() != nil,
	); err != nil {
		return activation, false, err
	}
	claim.machine = machine
	claim.activationBasePending = certificate.Digest
	core.setReplicatedApplyClaim(claim)
	core.setReplicatedSeedPending(true)
	connector.setExclusive(true)
	connector.refs++
	return ReplicatedChildActivation{Apply: claim, ApplyIdentity: identity,
		SnapshotBase: snapshotBase, ArtifactManifest: repldriver.OwnedSnapshotManifest(manifest)}, true, nil
}

// ReplicatedSnapshotStage is the exclusive non-serving owner of an empty
// replica while one authenticated snapshot artifact is written directly into
// its final hidden and dense relation tables.
type ReplicatedSnapshotStage struct {
	owner    *dbConnector
	database *database
	table    *table
	base     ReplicatedShardStoreIdentity
	identity ReplicatedApplyIdentity
	expected replicatedstate.SnapshotArtifactManifest
	core     *repldriver.SnapshotStage
}

type replSnapshotStageHost struct {
	stage *ReplicatedSnapshotStage
}

func (h replSnapshotStageHost) ConnectorLock()   { h.stage.owner.mu.Lock() }
func (h replSnapshotStageHost) ConnectorUnlock() { h.stage.owner.mu.Unlock() }
func (h replSnapshotStageHost) DriverLock()      { h.stage.database.mu.Lock() }
func (h replSnapshotStageHost) DriverUnlock()    { h.stage.database.mu.Unlock() }

func (h replSnapshotStageHost) ActiveForActivate() bool {
	c, core := h.stage.owner, h.stage.database
	return !c.closed && c.db == core && c.isExclusive() && c.refs == 1 &&
		!core.closed && core.getReplicatedSnapshotStageClaim() == h.stage && core.getReplicatedApplyClaim() == nil
}

func (h replSnapshotStageHost) ActiveForClose() bool {
	return h.stage.database.getReplicatedSnapshotStageClaim() == h.stage && h.stage.owner.isExclusive()
}

func (h replSnapshotStageHost) ApplyTable() *durable.Table {
	return h.stage.database.getReplicatedApplyTable()
}
func (h replSnapshotStageHost) CaptureTable() *durable.Table {
	return h.stage.database.getReplicatedCaptureTable()
}
func (h replSnapshotStageHost) TxnLog() *durable.TxnLog { return h.stage.database.txnLog }
func (h replSnapshotStageHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.stage.database.checkpointGroup
}
func (h replSnapshotStageHost) SetCheckpointGroup(group *durable.CheckpointGroup) {
	h.stage.database.checkpointGroup = group
}
func (h replSnapshotStageHost) CheckpointMembers() ([]durable.NamedTable, error) {
	return replicatedApplyCheckpointMembers(h.stage.base, h.stage.database)
}
func (h replSnapshotStageHost) EnsureClaim() any {
	s := h.stage
	return &ReplicatedApply{owner: s.owner, database: s.database, table: s.table,
		identity: s.identity, exclusiveConnector: true}
}
func (h replSnapshotStageHost) OpenMachine(claimAny any, staticBootstrap *pb.Snapshot) (*replicatedstate.Machine, error) {
	s := h.stage
	claim := claimAny.(*ReplicatedApply)
	relations, err := replicatedApplyRelations(s.base, s.identity, s.database, claim)
	if err != nil {
		return nil, err
	}
	return replicatedstate.OpenBundle(
		replicatedStateBindingAt(s.base, s.identity.Placement.Range), staticBootstrap,
		replicatedstate.TableTarget{
			Table:      s.database.getReplicatedApplyTable(),
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(s.identity.SystemLimits),
		},
		relations,
		s.database.txnLog, claim.servingMachineOptions(s.base),
	)
}
func (h replSnapshotStageHost) CommitActivation(claimAny any, machine *replicatedstate.Machine, activationBaseDigest [32]byte) {
	claim := claimAny.(*ReplicatedApply)
	claim.machine = machine
	claim.activationBasePending = activationBaseDigest
	h.stage.database.setReplicatedSnapshotStageClaim(nil)
	h.stage.database.setReplicatedApplyClaim(claim)
	h.stage.database.setReplicatedSeedPending(true)
}
func (h replSnapshotStageHost) ClearClaim() {
	h.stage.database.setReplicatedSnapshotStageClaim(nil)
	h.stage.owner.setExclusive(false)
}
func (h replSnapshotStageHost) Release() error {
	return h.stage.owner.release()
}

// OpenReplicatedSnapshotStage creates or resumes the sole non-serving snapshot
// receiver. A durable apply descriptor may already exist only through the
// explicit child/snapshot-stage recovery open policy; ordinary SQL/apply opens
// remain fail-closed until Activate installs the exact immutable snapshot base.
func (d *Database) OpenReplicatedSnapshotStage(
	expected ReplicatedShardStoreIdentity,
	manifest replicatedstate.SnapshotArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
	stageOptions replicatedstate.SnapshotArtifactStageOptions,
) (*ReplicatedSnapshotStage, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if !equalWALBaseManifestShape(manifest, expected) ||
		manifest.State.Binding != replicatedStateBindingAt(expected, applyOptions.Placement.Range) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	applyOptions.Placement = ownedReplicatedPlacementProfile(applyOptions.Placement)
	if d == nil || d.connector == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}
	connector := d.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}
	if connector.refs != 0 || connector.isExclusive() {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageBusy
	}
	core := connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed || core.getReplicatedApplyClaim() != nil ||
		core.getReplicatedChildStageClaim() != nil || core.getReplicatedSnapshotStageClaim() != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageBusy
	}
	if core.catalog.getReplicatedShardStore() == nil ||
		!core.catalog.getReplicatedShardStore().Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	if err := core.settleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if core.txnLog == nil || core.txnLog.Options() != expectedTxnLogOptions(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	t := core.tables.get(expected.UserTable)
	if t == nil || t.collection == nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if core.catalog.getReplicatedApply() == nil {
		for ordinal := range expected.Relations {
			table := core.tables.get(expected.Relations[ordinal].Table)
			if table == nil || table.collection == nil || table.collection.Len() != 0 {
				return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
			}
		}
		if len(persistedCursor) != 0 {
			return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
		}
	}
	if core.checkpointGroup != nil {
		cursor, cursorErr := replicatedstate.OpenSnapshotArtifactCursor(persistedCursor)
		members, membersErr := replicatedApplyCheckpointMembers(expected, core)
		offset := cursor.Offset()
		owns := membersErr == nil && core.checkpointGroup.Owns(members)
		footerOffset, footerBound := uint64(0), manifest.EncodedBytes >= replicatedstate.SnapshotArtifactFooterBytes
		if footerBound {
			footerOffset = manifest.EncodedBytes - replicatedstate.SnapshotArtifactFooterBytes
		}
		if !footerBound || cursorErr != nil || membersErr != nil || offset != footerOffset || !owns {
			return nil, ReplicatedApplyIdentity{}, errors.Join(
				fmt.Errorf("%w: resumed cursor %d/%d group-owned=%v",
					ErrReplicatedSnapshotStageProof, offset, manifest.EncodedBytes, owns),
				cursorErr, membersErr,
			)
		}
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(expected, applyOptions, nil)
	if err != nil {
		return nil, identity, err
	}
	if core.getReplicatedApplyTable() == nil {
		return nil, identity, ErrReplicatedApplyMismatch
	}
	if manifest.CaptureRows > 0 && core.getReplicatedCaptureTable() == nil {
		if _, err := core.ensureReplicatedCaptureStorageLocked(); err != nil {
			return nil, identity, err
		}
	}
	validatorClaim := &ReplicatedApply{owner: connector, database: core, table: t, identity: identity}
	relations, err := replicatedApplyRelations(expected, identity, core, validatorClaim)
	if err != nil {
		return nil, identity, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	if capture := core.getReplicatedCaptureTable(); capture != nil {
		stageOptions.Capture = replicatedstate.TableTarget{
			Table:      capture,
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits: replicatedstate.TableLimits{
				MaxKeyBytes:          capture.MaxKeyBytes(),
				MaxDocumentBytes:     capture.MaxDocumentBytes(),
				MaxDistinctMutations: capture.MaxBatchDocuments(),
				MaxBatchBytes:        capture.MaxBatchBytes(),
			},
		}
	}
	systemTarget := replicatedstate.TableTarget{
		Table:      core.getReplicatedApplyTable(),
		Validation: replicatedstate.ValidationOpaqueBinary,
		Limits:     replicatedStateTableLimits(identity.SystemLimits),
	}
	var stage *replicatedstate.SnapshotArtifactStage
	if expected.RelationCount == 1 {
		stageOptions.LocalIndexes = relations[0].LocalIndexes
		stage, err = replicatedstate.NewSnapshotArtifactStageWithOptions(
			manifest, systemTarget, relations[0].Target, persistedCursor, stageOptions,
		)
	} else {
		stage, err = replicatedstate.NewBundleSnapshotArtifactStageWithOptions(
			manifest, systemTarget, relations, persistedCursor, stageOptions,
		)
	}
	if err != nil {
		return nil, identity, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	manifest = repldriver.OwnedSnapshotManifest(manifest)
	claim := &ReplicatedSnapshotStage{
		owner: connector, database: core, table: t,
		base: expected, identity: identity, expected: manifest,
	}
	config := repldriver.SnapshotStageConfig{
		RelationCount: int(expected.RelationCount),
		Expected:      manifest,
		TxnLimits:     identity.TxnLimits,
		MaxSessions:   identity.MaxSessions,
		RetryWindow:   identity.RetryWindow,
		Ledger:        snapshotLedgerContract(identity),
	}
	claim.core = repldriver.NewSnapshotStage(replSnapshotStageHost{stage: claim}, config, stage)
	core.setReplicatedSnapshotStageClaim(claim)
	core.setReplicatedSeedPending(true)
	connector.setExclusive(true)
	connector.refs++
	return claim, identity, nil
}

func (s *ReplicatedSnapshotStage) Offset() uint64 {
	if s == nil || s.core == nil {
		return 0
	}
	return s.core.Offset()
}

func (s *ReplicatedSnapshotStage) Receive(
	r io.Reader,
	persist replicatedstate.SnapshotCursorPersistence,
) (replicatedstate.SnapshotArtifactManifest, error) {
	if s == nil || s.core == nil {
		return replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedSnapshotStageClosed
	}
	return s.core.Receive(r, persist)
}

// Activate authenticates every final table image, installs the exact
// snapshot base, and transfers the exclusive stage to ReplicatedApply.
func (s *ReplicatedSnapshotStage) Activate(
	staticBootstrap *pb.Snapshot,
) (ReplicatedChildActivation, error) {
	if s == nil || s.core == nil {
		return ReplicatedChildActivation{}, ErrReplicatedSnapshotStageClosed
	}
	res, err := s.core.Activate(staticBootstrap)
	if err != nil {
		return ReplicatedChildActivation{}, err
	}
	claim, _ := res.Claim.(*ReplicatedApply)
	return ReplicatedChildActivation{
		Apply:            claim,
		ApplyIdentity:    s.identity,
		SnapshotBase:     res.SnapshotBase,
		ArtifactManifest: res.ArtifactManifest,
	}, nil
}

func (s *ReplicatedSnapshotStage) Close() error {
	if s == nil || s.core == nil {
		return nil
	}
	return s.core.Close()
}
