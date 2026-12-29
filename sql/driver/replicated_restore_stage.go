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
	ErrReplicatedRestoreStageBusy   = repldriver.ErrRestoreStageBusy
	ErrReplicatedRestoreStageClosed = repldriver.ErrRestoreStageClosed
	ErrReplicatedRestoreStageProof  = repldriver.ErrRestoreStageProof
)

// ReplicatedRestoreStage is a non-serving import owner. It authenticates the
// complete source artifact but materializes only user relation chunks. Source
// state, sessions, ledgers, route gates, transaction intents, and transition
// capture are never written into the destination store.
type ReplicatedRestoreStage struct {
	owner    *dbConnector
	database *database
	table    *table
	base     ReplicatedShardStoreIdentity
	identity ReplicatedApplyIdentity
	core     *repldriver.RestoreStage
}

type replRestoreStageHost struct {
	stage *ReplicatedRestoreStage
}

func (h replRestoreStageHost) ConnectorLock()   { h.stage.owner.mu.Lock() }
func (h replRestoreStageHost) ConnectorUnlock() { h.stage.owner.mu.Unlock() }
func (h replRestoreStageHost) DriverLock()      { h.stage.database.mu.Lock() }
func (h replRestoreStageHost) DriverUnlock()    { h.stage.database.mu.Unlock() }

func (h replRestoreStageHost) ActiveForActivate() bool {
	c, core := h.stage.owner, h.stage.database
	return !c.closed && c.db == core && c.isExclusive() && c.refs == 1 &&
		!core.closed && core.getReplicatedRestoreStageClaim() == h.stage && core.getReplicatedApplyClaim() == nil
}

func (h replRestoreStageHost) ActiveForClose() bool {
	return h.stage.database.getReplicatedRestoreStageClaim() == h.stage && h.stage.owner.isExclusive()
}

func (h replRestoreStageHost) RelationTable(name string) *durable.Table {
	t := h.stage.database.tables.get(name)
	if t == nil {
		return nil
	}
	return t.collection
}

func (h replRestoreStageHost) UserTable() *durable.Table { return h.stage.table.collection }
func (h replRestoreStageHost) ApplyTable() *durable.Table {
	return h.stage.database.getReplicatedApplyTable()
}
func (h replRestoreStageHost) TxnLog() *durable.TxnLog { return h.stage.database.txnLog }
func (h replRestoreStageHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.stage.database.checkpointGroup
}
func (h replRestoreStageHost) SetCheckpointGroup(group *durable.CheckpointGroup) {
	h.stage.database.checkpointGroup = group
}

func (h replRestoreStageHost) PrepareActivation(_ repldriver.RestoreActivationSpec) (
	any, []replicatedstate.RelationTable, []durable.NamedTable, replicatedstate.Options, error,
) {
	s := h.stage
	claim := &ReplicatedApply{
		owner: s.owner, database: s.database, table: s.table,
		identity: s.identity, exclusiveConnector: true,
	}
	relations, err := replicatedApplyRelations(s.base, s.identity, s.database, claim)
	if err != nil {
		return nil, nil, nil, replicatedstate.Options{}, err
	}
	members, err := replicatedApplyCheckpointMembers(s.base, s.database)
	if err != nil {
		return nil, nil, nil, replicatedstate.Options{}, err
	}
	return claim, relations, members, claim.servingMachineOptions(s.base), nil
}

func (h replRestoreStageHost) ValidateProjectionRow(validator replicatedstate.MutationValidator, key, value []byte) bool {
	image, ok := validator.(*replicatedSQLMutationValidator)
	return ok && image.ValidateImageRow(key, value) == replicatedstate.MutationValidationAccept
}

func (h replRestoreStageHost) CommitActivation(claimAny any, machine *replicatedstate.Machine, activationBaseDigest [32]byte) {
	claim := claimAny.(*ReplicatedApply)
	claim.machine = machine
	claim.activationBasePending = activationBaseDigest
	h.stage.database.setReplicatedRestoreStageClaim(nil)
	h.stage.database.setReplicatedApplyClaim(claim)
	h.stage.database.setReplicatedSeedPending(true)
}

func (h replRestoreStageHost) ClearClaim() {
	h.stage.database.setReplicatedRestoreStageClaim(nil)
	h.stage.owner.setExclusive(false)
}

func (h replRestoreStageHost) Release() error {
	return h.stage.owner.release()
}

// OpenReplicatedRestoreStage opens or resumes a fresh destination import.
// source may describe another cluster/group/member, but its logical dense
// relation schema must match expected. persistedCursor is the exact verifier
// cursor durably ordered after previously materialized relation chunks.
func (d *Database) OpenReplicatedRestoreStage(
	expected ReplicatedShardStoreIdentity,
	source replicatedstate.SnapshotArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
) (*ReplicatedRestoreStage, ReplicatedApplyIdentity, error) {
	return d.openReplicatedRestoreStage(expected, source, persistedCursor, applyOptions, nil)
}

// OpenReplicatedRestoreProjection authenticates but discards every source row
// and installs only the caller's operation-bound, ordered singleton projection.
// The caller must authenticate the projection before acquiring this owner.
func (d *Database) OpenReplicatedRestoreProjection(expected ReplicatedShardStoreIdentity,
	source replicatedstate.SnapshotArtifactManifest, persistedCursor []byte,
	applyOptions ReplicatedApplyOptions, rows []replicatedstate.ProjectionRow,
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
	source replicatedstate.SnapshotArtifactManifest, persistedCursor []byte,
	applyOptions ReplicatedApplyOptions, projection []replicatedstate.ProjectionRow,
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
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageBusy
	}
	core := connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed || core.getReplicatedApplyClaim() != nil || core.getReplicatedChildStageClaim() != nil ||
		core.getReplicatedSnapshotStageClaim() != nil || core.getReplicatedRestoreStageClaim() != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageBusy
	}
	if core.catalog.getReplicatedShardStore() == nil || !core.catalog.getReplicatedShardStore().Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	if expected.RelationCount > 1 {
		sourcePlacement := applyOptions.Placement
		sourcePlacement.Range = source.State.Binding.OwnedRange
		digest, err := core.replicatedRestoreManifestAt(expected, sourcePlacement, restoreSourceSchemaBinding(expected.Binding, source.State.Binding))
		if err != nil || digest != source.RelationManifestDigest {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: authenticated source machine relation manifest: %v", ErrReplicatedRestoreStageProof, err)
		}
	}
	if err := core.settleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if core.txnLog == nil || core.txnLog.Options() != expectedTxnLogOptions(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	var cursor *replicatedstate.SnapshotArtifactCursor
	var err error
	if len(persistedCursor) != 0 {
		cursor, err = replicatedstate.OpenSnapshotArtifactCursor(persistedCursor)
		if err != nil || !repldriver.RestorePrefixMatchesSource(cursor, source) {
			return nil, ReplicatedApplyIdentity{}, errors.Join(ErrReplicatedRestoreStageProof, err)
		}
	}
	if core.catalog.getReplicatedApply() == nil {
		for i := range expected.Relations {
			t := core.tables.get(expected.Relations[i].Table)
			if t == nil || t.collection == nil || t.collection.Len() != 0 {
				return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageProof
			}
		}
		if cursor != nil {
			return nil, ReplicatedApplyIdentity{}, ErrReplicatedRestoreStageProof
		}
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(expected, applyOptions, nil)
	if err != nil {
		return nil, identity, err
	}
	applyTable := core.getReplicatedApplyTable()
	captureTable := core.getReplicatedCaptureTable()
	if applyTable == nil ||
		(captureTable != nil && captureTable.Len() != 0) {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	if core.checkpointGroup == nil && applyTable.Len() != 0 {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	if projection == nil && cursor != nil && !core.restoreRowsCoverPrefix(expected, cursor.PrefixManifest()) {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	table := core.tables.get(expected.UserTable)
	if table == nil || table.collection == nil {
		return nil, identity, ErrReplicatedApplyMismatch
	}
	if projection != nil && !repldriver.RestoreProjectionPrefix(table.collection, projection) {
		return nil, identity, ErrReplicatedRestoreStageProof
	}
	if projection != nil {
		validator := newReplicatedSQLMutationValidator(expected, table, identity.Placement)
		for _, row := range projection {
			if validator.ValidateImageRow(row.Key, row.Value) != replicatedstate.MutationValidationAccept {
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
	core.setReplicatedRestoreStageClaim(stage)
	core.setReplicatedSeedPending(true)
	connector.setExclusive(true)
	connector.refs++
	return stage, identity, nil
}

func (core *database) restoreRowsCoverPrefix(base ReplicatedShardStoreIdentity, prefix replicatedstate.SnapshotArtifactManifest) bool {
	if core == nil {
		return false
	}
	if base.RelationCount == 1 {
		t := core.tables.get(base.UserTable)
		return t != nil && t.collection != nil && t.collection.Len() >= prefix.UserRows
	}
	if len(prefix.Relations) != len(base.Relations) {
		return false
	}
	for i := range base.Relations {
		t := core.tables.get(base.Relations[i].Table)
		if t == nil || t.collection == nil || t.collection.Len() < prefix.Relations[i].Rows {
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
func (s *ReplicatedRestoreStage) Receive(r io.Reader, persist replicatedstate.SnapshotCursorPersistence) (
	replicatedstate.SnapshotArtifactManifest, error,
) {
	if s == nil || s.core == nil {
		return replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedRestoreStageClosed
	}
	return s.core.Receive(r, persist)
}

// Activate audits the imported relation image, synthesizes destination-owned
// state at cut, certifies it with a fresh checkpoint group, and returns a
// non-serving apply claim plus snapshot base.
func (s *ReplicatedRestoreStage) Activate(
	staticBootstrap *pb.Snapshot,
	cut replicatedstate.StagedSnapshotCut,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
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
