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
	ErrReplicatedRestoreStageBusy   = repldriver.ErrRestoreStageBusy
	ErrReplicatedRestoreStageClosed = repldriver.ErrRestoreStageClosed
	ErrReplicatedRestoreStageProof  = repldriver.ErrRestoreStageProof
)

// ReplicatedRestoreStage is a non-serving import owner. It authenticates the
// complete source artifact but materializes only user relation chunks. Source
// state, sessions, ledgers, route gates, transaction intents, and transition
// capture are never written into the destination store.
type ReplicatedRestoreStage struct {
	owner    sqldriver.ConnectorHost
	database sqldriver.DriverStoreOps
	table    sqldriver.TableHost
	base     ReplicatedShardStoreIdentity
	identity ReplicatedApplyIdentity
	core     *repldriver.RestoreStage
}

type replRestoreStageHost struct {
	stage *ReplicatedRestoreStage
}

func (h replRestoreStageHost) ConnectorLock()   { h.stage.owner.Lock() }
func (h replRestoreStageHost) ConnectorUnlock() { h.stage.owner.Unlock() }
func (h replRestoreStageHost) DriverLock()      { h.stage.database.Lock() }
func (h replRestoreStageHost) DriverUnlock()    { h.stage.database.Unlock() }

func (h replRestoreStageHost) ActiveForActivate() bool {
	c, core := h.stage.owner, h.stage.database
	restoreClaim, _ := core.GetClusterSlot(sqldriver.ClusterSlotReplicatedRestoreStageClaim).(*ReplicatedRestoreStage)
	applyClaim, _ := core.GetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim).(*ReplicatedApply)
	return !c.Closed() && c.Driver() == core && c.Exclusive() && c.Refs() == 1 &&
		!core.Closed() && restoreClaim == h.stage && applyClaim == nil
}

func (h replRestoreStageHost) ActiveForClose() bool {
	restoreClaim, _ := h.stage.database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRestoreStageClaim).(*ReplicatedRestoreStage)
	return restoreClaim == h.stage && h.stage.owner.Exclusive()
}

func (h replRestoreStageHost) RelationTable(name string) *durable.Table {
	return h.stage.database.TableDurable(name)
}

func (h replRestoreStageHost) UserTable() *durable.Table { return h.stage.table.Durable() }
func (h replRestoreStageHost) ApplyTable() *durable.Table {
	return h.stage.database.ReplicatedApplyTable()
}
func (h replRestoreStageHost) TxnLog() *durable.TxnLog { return h.stage.database.TxnLog() }
func (h replRestoreStageHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.stage.database.CheckpointGroup()
}
func (h replRestoreStageHost) SetCheckpointGroup(group *durable.CheckpointGroup) {
	h.stage.database.SetCheckpointGroup(group)
}

func (h replRestoreStageHost) PrepareActivation(_ repldriver.RestoreActivationSpec) (
	any, []repldriver.RelationTable, []durable.NamedTable, repldriver.Options, error,
) {
	s := h.stage
	claim := &ReplicatedApply{
		owner: s.owner, database: s.database, table: s.table,
		identity: s.identity, exclusiveConnector: true,
	}
	relations, err := replicatedApplyRelations(s.base, s.identity, s.database, claim)
	if err != nil {
		return nil, nil, nil, repldriver.Options{}, err
	}
	members, err := replicatedApplyCheckpointMembers(s.base, s.database)
	if err != nil {
		return nil, nil, nil, repldriver.Options{}, err
	}
	return claim, relations, members, claim.servingMachineOptions(s.base), nil
}

func (h replRestoreStageHost) ValidateProjectionRow(validator repldriver.MutationValidator, key, value []byte) bool {
	image, ok := validator.(*replicatedSQLMutationValidator)
	return ok && image.ValidateImageRow(key, value) == repldriver.MutationValidationAccept
}

func (h replRestoreStageHost) CommitActivation(claimAny any, machine *repldriver.Machine, activationBaseDigest [32]byte) {
	claim := claimAny.(*ReplicatedApply)
	claim.machine = machine
	claim.activationBasePending = activationBaseDigest
	h.stage.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedRestoreStageClaim, nil)
	h.stage.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim, claim)
	h.stage.database.SetReplicatedSeedPending(true)
}

func (h replRestoreStageHost) ClearClaim() {
	h.stage.database.SetClusterSlot(sqldriver.ClusterSlotReplicatedRestoreStageClaim, nil)
	h.stage.owner.SetExclusive(false)
}

func (h replRestoreStageHost) Release() error {
	h.stage.owner.Lock()
	defer h.stage.owner.Unlock()
	return h.stage.owner.ReleaseLocked()
}

// OpenReplicatedRestoreStage opens or resumes a fresh destination import.
// source may describe another cluster/group/member, but its logical dense
// relation schema must match expected. persistedCursor is the exact verifier
// cursor durably ordered after previously materialized relation chunks.
func (d *Database) OpenReplicatedRestoreStage(
	expected ReplicatedShardStoreIdentity,
	source repldriver.SnapshotArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
) (*ReplicatedRestoreStage, ReplicatedApplyIdentity, error) {
	return d.openReplicatedRestoreStage(expected, source, persistedCursor, applyOptions, nil)
}

// OpenReplicatedRestoreProjection authenticates but discards every source row
// and installs only the caller's operation-bound, ordered singleton projection.
// The caller must authenticate the projection before acquiring this owner.
func (d *Database) OpenReplicatedRestoreProjection(expected ReplicatedShardStoreIdentity,
	source repldriver.SnapshotArtifactManifest, persistedCursor []byte,
	applyOptions ReplicatedApplyOptions, rows []repldriver.ProjectionRow,
) (*ReplicatedRestoreStage, ReplicatedApplyIdentity, error) {
	owned, err := repldriver.ValidateAndCloneProjectionRows(
		int(expected.RelationCount), applyOptions.TxnLimits.MaxDocuments, int64(applyOptions.TxnLimits.MaxBytes), rows,
	)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	return d.openReplicatedRestoreStage(expected, source, persistedCursor, applyOptions, owned)
}

func (d *Database) openReplicatedRestoreStage(expected ReplicatedShardStoreIdentity,
	source repldriver.SnapshotArtifactManifest, persistedCursor []byte,
	applyOptions ReplicatedApplyOptions, projection []repldriver.ProjectionRow,
) (*ReplicatedRestoreStage, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if !equalWALBaseManifestShape(source, expected) || source.Seeded ||
		source.Digest == ([32]byte{}) || source.State.Binding == replicatedStateBindingAt(expected, applyOptions.Placement.Range) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageProof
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
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageBusy
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	if !ok {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	core.Lock()
	defer core.Unlock()
	if core.Closed() || core.GetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim) != nil ||
		core.GetClusterSlot(sqldriver.ClusterSlotReplicatedChildStageClaim) != nil ||
		core.GetClusterSlot(sqldriver.ClusterSlotReplicatedSnapshotStageClaim) != nil ||
		core.GetClusterSlot(sqldriver.ClusterSlotReplicatedRestoreStageClaim) != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageBusy
	}
	if rs := catalogGetReplicatedShardStore(core.Catalog()); rs == nil || !rs.Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	if expected.RelationCount > 1 {
		sourcePlacement := applyOptions.Placement
		sourcePlacement.Range = source.State.Binding.OwnedRange
		digest, err := replicatedRestoreManifestAt(core, expected, sourcePlacement, restoreSourceSchemaBinding(expected.Binding, source.State.Binding))
		if err != nil || digest != source.RelationManifestDigest {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: authenticated source machine relation manifest: %v", ErrReplicatedRestoreStageProof, err)
		}
	}
	if err := core.SettleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if core.TxnLog() == nil || core.TxnLog().Options() != expectedTxnLogOptions(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	var cursor *repldriver.SnapshotArtifactCursor
	var err error
	if len(persistedCursor) != 0 {
		cursor, err = repldriver.OpenSnapshotArtifactCursor(persistedCursor)
		if err != nil || !repldriver.RestorePrefixMatchesSource(cursor, source) {
			return nil, ReplicatedApplyIdentity{}, errors.Join(ErrReplicatedRestoreStageProof, err)
		}
	}
	if catalogGetReplicatedApply(core.Catalog()) == nil {
		for i := range expected.Relations {
			tbl := core.TableDurable(expected.Relations[i].Table)
			if tbl == nil || tbl.Len() != 0 {
				return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageProof
			}
		}
		if cursor != nil {
			return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageProof
		}
	}
	identity, err := prepareReplicatedApplyStorageLocked(core, expected, applyOptions, nil)
	if err != nil {
		return nil, identity, err
	}
	applyTable := core.ReplicatedApplyTable()
	captureTable := core.ReplicatedCaptureTable()
	if applyTable == nil ||
		(captureTable != nil && captureTable.Len() != 0) {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	if core.CheckpointGroup() == nil && applyTable.Len() != 0 {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	if projection == nil && cursor != nil && !restoreRowsCoverPrefix(core, expected, cursor.PrefixManifest()) {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	table, ok := core.LookupTableHost(expected.UserTable)
	if !ok || table == nil || table.Durable() == nil {
		return nil, identity, ErrReplicatedApplyMismatch
	}
	if projection != nil && !repldriver.RestoreProjectionPrefix(table.Durable(), projection) {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	if projection != nil {
		validator := newReplicatedSQLMutationValidator(expected, table, identity.Placement)
		for _, row := range projection {
			if validator.ValidateImageRow(row.Key, row.Value) != repldriver.MutationValidationAccept {
				return nil, identity, ErrReplicatedRestoreStageProof
			}
		}
	}
	relations := make([]repldriver.StageRelationSpec, len(expected.Relations))
	for i, rel := range expected.Relations {
		relations[i] = repldriver.StageRelationSpec{
			Relation: uint32(rel.Relation),
			Kind:     uint8(rel.Kind),
			Table:    rel.Table,
		}
	}
	spec := repldriver.RestoreActivationSpec{
		Binding:       replicatedStateBindingAt(expected, identity.Placement.Range),
		RelationCount: int(expected.RelationCount),
		UserTable:     expected.UserTable,
		Relations:     relations,
		TxnLimits:     identity.TxnLimits,
		SystemLimits:  replicatedStateTableLimits(identity.SystemLimits),
		MaxSessions:   identity.MaxSessions,
		RetryWindow:   identity.RetryWindow,
		Ledger:        snapshotLedgerContract(identity),
	}
	stage := &ReplicatedRestoreStage{
		owner: connector, database: core, table: table, base: expected, identity: identity,
	}
	stage.core = repldriver.NewRestoreStage(replRestoreStageHost{stage: stage}, spec, source, cursor, projection)
	core.SetClusterSlot(sqldriver.ClusterSlotReplicatedRestoreStageClaim, stage)
	core.SetReplicatedSeedPending(true)
	connector.SetExclusive(true)
	connector.AddRef()
	return stage, identity, nil
}

func restoreRowsCoverPrefix(core sqldriver.DriverStoreOps, base ReplicatedShardStoreIdentity, prefix repldriver.SnapshotArtifactManifest) bool {
	if core == nil {
		return false
	}
	if base.RelationCount == 1 {
		t := core.TableDurable(base.UserTable)
		return t != nil && t.Len() >= prefix.UserRows
	}
	if len(prefix.Relations) != len(base.Relations) {
		return false
	}
	for i := range base.Relations {
		t := core.TableDurable(base.Relations[i].Table)
		if t == nil || t.Len() < prefix.Relations[i].Rows {
			return false
		}
	}
	return true
}

// Offset returns the next exact source byte required by Receive.
func (s *ReplicatedRestoreStage) Offset() uint64 {
	if s == nil || s.core == nil {
		return 0
	}
	return s.core.Offset()
}

// Receive authenticates the source range at Offset, applies only user
// relation rows, and persists a cursor after each fully durable chunk.
func (s *ReplicatedRestoreStage) Receive(r io.Reader, persist repldriver.SnapshotCursorPersistence) (
	repldriver.SnapshotArtifactManifest, error,
) {
	if s == nil || s.core == nil {
		return repldriver.SnapshotArtifactManifest{}, ErrReplicatedRestoreStageClosed
	}
	return s.core.Receive(r, persist)
}

// Activate audits the imported relation image, synthesizes destination-owned
// state at cut, certifies it with a fresh checkpoint group, and returns a
// non-serving apply claim plus snapshot base.
func (s *ReplicatedRestoreStage) Activate(
	staticBootstrap *pb.Snapshot,
	cut repldriver.StagedSnapshotCut,
	artifactOptions repldriver.SnapshotArtifactOptions,
) (ReplicatedChildActivation, error) {
	if s == nil || s.core == nil {
		return ReplicatedChildActivation{}, ErrReplicatedRestoreStageClosed
	}
	res, err := s.core.Activate(staticBootstrap, cut, artifactOptions)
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

// Close releases an unactivated restore owner. Durable relation rows and the
// verifier cursor remain caller-owned recovery state and are never deleted.
func (s *ReplicatedRestoreStage) Close() error {
	if s == nil || s.core == nil {
		return nil
	}
	return s.core.Close()
}
