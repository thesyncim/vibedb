package clusterdriver

import (
	"errors"
	"fmt"
	"io"

	"github.com/thesyncim/vibedb/internal/repldriver"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
	manifest repldriver.SnapshotArtifactManifest,
	staticBootstrap *pb.Snapshot,
	applyOptions ReplicatedApplyOptions,
) (activation ReplicatedChildActivation, resumed bool, err error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return activation, false, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return activation, false, err
	}
	connector := d.ConnectorHost()
	if connector == nil {
		return activation, false, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	defer connector.Unlock()
	if connector.Closed() || connector.Driver() == nil || connector.Refs() != 0 || connector.Exclusive() {
		return activation, false, ErrReplicatedSnapshotStageBusy
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	if !ok {
		return activation, false, sqldriver.ErrDatabaseClosed
	}
	core.Lock()
	defer core.Unlock()
	if core.Closed() || core.GetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim) != nil ||
		core.GetClusterSlot(sqldriver.ClusterSlotReplicatedChildStageClaim) != nil ||
		core.GetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim) != nil {
		return activation, false, ErrReplicatedSnapshotStageBusy
	}
	if core.CheckpointGroup() == nil {
		return activation, false, nil
	}
	seedApplied, seeded := core.CheckpointGroup().SeedAppliedIndex()
	if !seeded || seedApplied != manifest.State.Applied {
		return activation, false, fmt.Errorf(
			"%w: durable seed cut %d/%d seeded=%v",
			ErrReplicatedSnapshotStageProof, seedApplied, manifest.State.Applied, seeded,
		)
	}
	if core.CheckpointGroup().SeedActivationPending() {
		return activation, false, nil
	}
	if rs := catalogGetReplicatedShardStore(core.Catalog()); rs == nil ||
		!rs.Equal(expected) ||
		catalogGetReplicatedApply(core.Catalog()) == nil ||
		manifest.State.Binding != replicatedStateBindingAt(expected, applyOptions.Placement.Range) ||
		!equalWALBaseManifestShape(manifest, expected) {
		return activation, false, fmt.Errorf("%w: durable activation identity", ErrReplicatedSnapshotStageProof)
	}
	if err := core.SettleCatalogLocked(); err != nil {
		return activation, false, err
	}
	table, ok := core.LookupTableHost(expected.UserTable)
	if !ok || table == nil || table.Durable() == nil || core.ReplicatedApplyTable() == nil {
		return activation, false, fmt.Errorf("%w: durable activation tables", ErrReplicatedSnapshotStageProof)
	}
	members, err := replicatedApplyCheckpointMembers(expected, core)
	if err != nil || !core.CheckpointGroup().Owns(members) {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	identity, err := prepareReplicatedApplyStorageLocked(core, expected, applyOptions, nil)
	if err != nil {
		return activation, false, err
	}
	snapshotBase, err := repldriver.BuildSnapshotBase(manifest, staticBootstrap)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	certificate, err := repldriver.OpenSnapshotBase(snapshotBase)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	claim := &ReplicatedApply{owner: connector, database: core, table: table,
		identity: identity, exclusiveConnector: true}
	relations, err := replicatedApplyRelations(expected, identity, core, claim)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	machine, err := repldriver.OpenBundle(
		replicatedStateBindingAt(expected, applyOptions.Placement.Range), staticBootstrap,
		repldriver.TableTarget{Table: core.ReplicatedApplyTable(),
			Validation: repldriver.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(identity.SystemLimits)},
		relations, core.TxnLog(), claim.servingMachineOptions(expected),
	)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	if err := repldriver.VerifyResumedSnapshotMachine(
		machine, manifest, certificate.Digest, core.ReplicatedCaptureTable() != nil,
	); err != nil {
		return activation, false, err
	}
	claim.machine = machine
	claim.activationBasePending = certificate.Digest
	core.SetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim, claim)
	core.SetReplicatedSeedPending(true)
	connector.SetExclusive(true)
	connector.AddRef()
	return ReplicatedChildActivation{Apply: claim, ApplyIdentity: identity,
		SnapshotBase: snapshotBase, ArtifactManifest: repldriver.OwnedSnapshotManifest(manifest)}, true, nil
}

// ReplicatedSnapshotStage is the exclusive non-serving owner of an empty
// replica while one authenticated snapshot artifact is written directly into
// its final hidden and dense relation tables.
type ReplicatedSnapshotStage struct {
	owner    sqldriver.ConnectorHost
	database sqldriver.DriverStoreOps
	table    sqldriver.TableHost
	base     ReplicatedShardStoreIdentity
	identity ReplicatedApplyIdentity
	expected repldriver.SnapshotArtifactManifest
	core     *repldriver.SnapshotStage
}

type replSnapshotStageHost struct {
	stage *ReplicatedSnapshotStage
}

func (h replSnapshotStageHost) ConnectorLock()   { h.stage.owner.Lock() }
func (h replSnapshotStageHost) ConnectorUnlock() { h.stage.owner.Unlock() }
func (h replSnapshotStageHost) DriverLock()      { h.stage.database.Lock() }
func (h replSnapshotStageHost) DriverUnlock()    { h.stage.database.Unlock() }

func (h replSnapshotStageHost) ActiveForActivate() bool {
	c, core := h.stage.owner, h.stage.database
	snapClaim, _ := core.GetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim).(*ReplicatedSnapshotStage)
	applyClaim, _ := core.GetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim).(*ReplicatedApply)
	return !c.Closed() && c.Driver() == core && c.Exclusive() && c.Refs() == 1 &&
		!core.Closed() && snapClaim == h.stage && applyClaim == nil
}

func (h replSnapshotStageHost) ActiveForClose() bool {
	snapClaim, _ := h.stage.database.GetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim).(*ReplicatedSnapshotStage)
	return snapClaim == h.stage && h.stage.owner.Exclusive()
}

func (h replSnapshotStageHost) ApplyTable() *durable.Table {
	return h.stage.database.ReplicatedApplyTable()
}
func (h replSnapshotStageHost) CaptureTable() *durable.Table {
	return h.stage.database.ReplicatedCaptureTable()
}
func (h replSnapshotStageHost) TxnLog() *durable.TxnLog { return h.stage.database.TxnLog() }
func (h replSnapshotStageHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.stage.database.CheckpointGroup()
}
func (h replSnapshotStageHost) SetCheckpointGroup(group *durable.CheckpointGroup) {
	h.stage.database.SetCheckpointGroup(group)
}
func (h replSnapshotStageHost) CheckpointMembers() ([]durable.NamedTable, error) {
	return replicatedApplyCheckpointMembers(h.stage.base, h.stage.database)
}
func (h replSnapshotStageHost) EnsureClaim() any {
	s := h.stage
	return &ReplicatedApply{owner: s.owner, database: s.database, table: s.table,
		identity: s.identity, exclusiveConnector: true}
}
func (h replSnapshotStageHost) OpenMachine(claimAny any, staticBootstrap *pb.Snapshot) (*repldriver.Machine, error) {
	s := h.stage
	claim := claimAny.(*ReplicatedApply)
	relations, err := replicatedApplyRelations(s.base, s.identity, s.database, claim)
	if err != nil {
		return nil, err
	}
	return repldriver.OpenBundle(
		replicatedStateBindingAt(s.base, s.identity.Placement.Range), staticBootstrap,
		repldriver.TableTarget{
			Table:      s.database.ReplicatedApplyTable(),
			Validation: repldriver.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(s.identity.SystemLimits),
		},
		relations,
		s.database.TxnLog(), claim.servingMachineOptions(s.base),
	)
}
func (h replSnapshotStageHost) CommitActivation(claimAny any, machine *repldriver.Machine, activationBaseDigest [32]byte) {
	claim := claimAny.(*ReplicatedApply)
	claim.machine = machine
	claim.activationBasePending = activationBaseDigest
	h.stage.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim, nil)
	h.stage.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim, claim)
	h.stage.database.SetReplicatedSeedPending(true)
}
func (h replSnapshotStageHost) ClearClaim() {
	h.stage.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim, nil)
	h.stage.owner.SetExclusive(false)
}
func (h replSnapshotStageHost) Release() error {
	h.stage.owner.Lock()
	defer h.stage.owner.Unlock()
	return h.stage.owner.ReleaseLocked()
}

// OpenReplicatedSnapshotStage creates or resumes the sole non-serving snapshot
// receiver. A durable apply descriptor may already exist only through the
// explicit child/snapshot-stage recovery open policy; ordinary SQL/apply opens
// remain fail-closed until Activate installs the exact immutable snapshot base.
func (d *Database) OpenReplicatedSnapshotStage(
	expected ReplicatedShardStoreIdentity,
	manifest repldriver.SnapshotArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
	stageOptions repldriver.SnapshotArtifactStageOptions,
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
	connector := d.ConnectorHost()
	if connector == nil {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	defer connector.Unlock()
	if connector.Closed() || connector.Driver() == nil {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	if connector.Refs() != 0 || connector.Exclusive() {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageBusy
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	if !ok {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	core.Lock()
	defer core.Unlock()
	if core.Closed() || core.GetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim) != nil ||
		core.GetClusterSlot(sqldriver.ClusterSlotReplicatedChildStageClaim) != nil ||
		core.GetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim) != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageBusy
	}
	if rs := catalogGetReplicatedShardStore(core.Catalog()); rs == nil ||
		!rs.Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	if err := core.SettleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if core.TxnLog() == nil || core.TxnLog().Options() != expectedTxnLogOptions(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	t, ok := core.LookupTableHost(expected.UserTable)
	if !ok || t == nil || t.Durable() == nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if catalogGetReplicatedApply(core.Catalog()) == nil {
		for ordinal := range expected.Relations {
			tbl, ok := core.LookupTableHost(expected.Relations[ordinal].Table)
			if !ok || tbl == nil || tbl.Durable() == nil || tbl.Durable().Len() != 0 {
				return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
			}
		}
		if len(persistedCursor) != 0 {
			return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
		}
	}
	if core.CheckpointGroup() != nil {
		cursor, cursorErr := repldriver.OpenSnapshotArtifactCursor(persistedCursor)
		members, membersErr := replicatedApplyCheckpointMembers(expected, core)
		offset := cursor.Offset()
		owns := membersErr == nil && core.CheckpointGroup().Owns(members)
		footerOffset, footerBound := uint64(0), manifest.EncodedBytes >= repldriver.SnapshotArtifactFooterBytes
		if footerBound {
			footerOffset = manifest.EncodedBytes - repldriver.SnapshotArtifactFooterBytes
		}
		if !footerBound || cursorErr != nil || membersErr != nil || offset != footerOffset || !owns {
			return nil, ReplicatedApplyIdentity{}, errors.Join(
				fmt.Errorf("%w: resumed cursor %d/%d group-owned=%v",
					ErrReplicatedSnapshotStageProof, offset, manifest.EncodedBytes, owns),
				cursorErr, membersErr,
			)
		}
	}
	identity, err := prepareReplicatedApplyStorageLocked(core, expected, applyOptions, nil)
	if err != nil {
		return nil, identity, err
	}
	if core.ReplicatedApplyTable() == nil {
		return nil, identity, ErrReplicatedApplyMismatch
	}
	if manifest.CaptureRows > 0 && core.ReplicatedCaptureTable() == nil {
		if _, err := ensureReplicatedCaptureStorageLocked(core); err != nil {
			return nil, identity, err
		}
	}
	validatorClaim := &ReplicatedApply{owner: connector, database: core, table: t, identity: identity}
	relations, err := replicatedApplyRelations(expected, identity, core, validatorClaim)
	if err != nil {
		return nil, identity, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	if capture := core.ReplicatedCaptureTable(); capture != nil {
		stageOptions.Capture = repldriver.TableTarget{
			Table:      capture,
			Validation: repldriver.ValidationOpaqueBinary,
			Limits: repldriver.TableLimits{
				MaxKeyBytes:          capture.MaxKeyBytes(),
				MaxDocumentBytes:     capture.MaxDocumentBytes(),
				MaxDistinctMutations: capture.MaxBatchDocuments(),
				MaxBatchBytes:        capture.MaxBatchBytes(),
			},
		}
	}
	systemTarget := repldriver.TableTarget{
		Table:      core.ReplicatedApplyTable(),
		Validation: repldriver.ValidationOpaqueBinary,
		Limits:     replicatedStateTableLimits(identity.SystemLimits),
	}
	var stage *repldriver.SnapshotArtifactStage
	if expected.RelationCount == 1 {
		stageOptions.LocalIndexes = relations[0].LocalIndexes
		stage, err = repldriver.NewSnapshotArtifactStageWithOptions(
			manifest, systemTarget, relations[0].Target, persistedCursor, stageOptions,
		)
	} else {
		stage, err = repldriver.NewBundleSnapshotArtifactStageWithOptions(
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
	core.SetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim, claim)
	core.SetReplicatedSeedPending(true)
	connector.SetExclusive(true)
	connector.AddRef()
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
	persist repldriver.SnapshotCursorPersistence,
) (repldriver.SnapshotArtifactManifest, error) {
	if s == nil || s.core == nil {
		return repldriver.SnapshotArtifactManifest{}, ErrReplicatedSnapshotStageClosed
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
