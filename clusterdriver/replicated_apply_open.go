package clusterdriver

import (
	"fmt"
	"os"
	"strings"

	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// OpenReplicatedShardStoreWithApply opens an activated root only when both the
// retained base SQL/WAL identity and the complete private apply identity match.
func OpenReplicatedShardStoreWithApply(
	path string,
	expected ReplicatedShardStoreIdentity,
	expectedApply ReplicatedApplyIdentity,
	opening ...ReplicatedOpenOptions,
) (*Database, error) {
	absolute, openOptions, err := validateReplicatedOpenRequest(path, expected, expectedApply, opening)
	if err != nil {
		return nil, err
	}
	if schemaRecovery, recoveryErr := replicatedSchemaActivationMatchesCatalog(absolute); recoveryErr != nil {
		return nil, recoveryErr
	} else if schemaRecovery {
		return OpenReplicatedShardStoreWithSchemaTransition(path, expected, expectedApply, openOptions)
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		return nil, err
	}
	policy := sqldriver.OpenPolicy{
		Mode:                    sqldriver.ShardStoreOpenReplicatedApplyExisting,
		OpenOptions:             openOptions,
		ExpectedReplicated:      ownedReplicatedShardStoreIdentity(expected),
		ExpectedReplicatedApply: expectedApply,
	}
	if lineage, selected, err := selectedSchemaLineage(absolute); err != nil {
		return nil, err
	} else if selected {
		transition, err := replapply.OpenSchemaTransition(lineage.activation.command)
		if err != nil {
			return nil, err
		}
		machineCommand, machineTransition, err := resolveCommittedSchemaTransition(
			transition, lineage.activation.command, openOptions.SchemaCommittedTransition,
		)
		if err != nil {
			return nil, err
		}
		policy.SchemaMembershipSelected = true
		policy.SchemaTransition = machineCommand
		policy.SchemaMembership = lineage.marker.membership
		policy.SchemaAuthorization = machineTransition.AuthorizationDigest
		policy.SchemaCatalogCAS = machineTransition.CatalogCASDigest
	}
	// TODO(seam): OpenWithPolicySpec does not yet type-assert OpenOptions/ExpectedReplicated/ExpectedReplicatedApply to clusterdriver types.
	core, err := sqldriver.OpenWithPolicySpec(path, nil, policy)
	if err != nil {
		return nil, err
	}
	return wrapOpenedDatabase(core), nil
}

func openReplicatedShardStoreWithApplyMode(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	mode sqldriver.ShardStoreOpenMode,
) (*Database, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, options); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	absolute, err := sqldriver.CanonicalCatalogPath(path)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		return nil, ReplicatedApplyIdentity{}, err
	}
	// TODO(seam): OpenWithPolicySpec does not yet type-assert ExpectedReplicated/ExpectedReplicatedOptions to clusterdriver types.
	core, err := sqldriver.OpenWithPolicySpec(path, nil, sqldriver.OpenPolicy{
		Mode:                      mode,
		ExpectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		ExpectedReplicatedOptions: options,
	})
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	applyMeta := catalogGetReplicatedApply(core.Catalog())
	if applyMeta == nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyUninitialized
	}
	return wrapOpenedDatabase(core), applyMeta.identity(), nil
}

func OpenReplicatedShardStoreWithApplyForSettlement(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*Database, ReplicatedApplyIdentity, error) {
	return openReplicatedShardStoreWithApplyMode(path, expected, options, sqldriver.ShardStoreOpenReplicatedApplySettlement)
}

func OpenReplicatedShardStoreForChildStageResume(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*Database, ReplicatedApplyIdentity, error) {
	return openReplicatedShardStoreWithApplyMode(path, expected, options, sqldriver.ShardStoreOpenReplicatedChildStageResume)
}

// OpenReplicatedApply creates or acquires the sole trusted apply claim over an
// exactly bound root.
func (d *Database) OpenReplicatedApply(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApply(expected, bootstrap, options, nil)
}

func (d *Database) openReplicatedApply(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(sqldriver.DriverStoreOps) (bool, error),
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApplyWithSchemaAudit(expected, bootstrap, options, persist, nil, 0)
}

func (d *Database) openReplicatedApplyWithSchemaAudit(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(sqldriver.DriverStoreOps) (bool, error),
	audit *replapply.SchemaImageAudit, bootstrapRows uint64,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApplyMachine(expected, bootstrap, options, persist, audit, bootstrapRows, false)
}

// OpenPrivateLedgerSplitApply opens an exclusively owned, non-serving voter.
func (d *Database) OpenPrivateLedgerSplitApply(
	expected ReplicatedShardStoreIdentity, bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions, child replapply.RequestLedgerRange,
) (*ReplicatedApply, ReplicatedApplyIdentity, *replapply.Machine, error) {
	if !options.WALBacked || child.Identity == ([32]byte{}) || expected.UserTable != "request_ledger" ||
		options.RequestLedgerRangeIdentity != child.Identity || options.RequestLedgerRangeStart != child.Start ||
		options.RequestLedgerRangeEnd != child.End {
		return nil, ReplicatedApplyIdentity{}, nil, ErrReplicatedApplyMismatch
	}
	claim, id, err := d.openReplicatedApplyMachine(expected, bootstrap, options, nil, nil, 0, true)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, nil, err
	}
	return claim, id, claim.machine, nil
}

func (d *Database) openReplicatedApplyMachine(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(sqldriver.DriverStoreOps) (bool, error),
	audit *replapply.SchemaImageAudit, bootstrapRows uint64, resumeLedger bool,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, options); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	if d == nil {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	connector := d.ConnectorHost()
	if connector == nil {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	defer connector.Unlock()
	if connector.Closed() || connector.Driver() == nil {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	if connector.Refs() != 0 {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: %d live SQL session(s)", ErrReplicatedApplyBusy, connector.Refs(),
		)
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	if !ok {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	core.Lock()
	defer core.Unlock()
	if core.Closed() {
		return nil, ReplicatedApplyIdentity{}, sqldriver.ErrDatabaseClosed
	}
	if core.ReplicatedSeedPending() {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedChildStageBusy
	}
	if core.GetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim) != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyBusy
	}
	storedRS := catalogGetReplicatedShardStore(core.Catalog())
	if storedRS == nil || !storedRS.Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	if err := core.SettleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"vibedb: settle SQL catalog before replicated apply: %w", err,
		)
	}
	wantTxnOptions := durable.TxnLogOptions{
		Capacity:       expected.Sidecars.TransactionMarkerBytes,
		SealedCapacity: true, PortableCapacity: true,
	}
	if core.TxnLog() == nil || core.TxnLog().Options() != wantTxnOptions {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: transaction-marker profile", ErrReplicatedApplyMismatch)
	}
	if core.CheckpointGroup() == nil {
		if err := core.TxnLog().EnsureMinted(); err != nil {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf("vibedb: qualify replicated transaction marker: %w", err)
		}
	}
	t, tOK := core.LookupTableHost(expected.UserTable)
	if !tOK || t == nil || t.Durable() == nil {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: replicated user table is unavailable", ErrReplicatedApplyMismatch)
	}
	if bootstrapRows != 0 && (catalogGetReplicatedApply(core.Catalog()) != nil || expected.RelationCount != 1) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if catalogGetReplicatedApply(core.Catalog()) == nil {
		for ordinal := 0; ordinal < int(expected.RelationCount); ordinal++ {
			relation := expected.Relations[ordinal]
			table, ok := core.LookupTableHost(relation.Table)
			if !ok || table == nil || table.Durable() == nil || table.Durable().Len() != bootstrapRows {
				return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
					"%w: first activation requires empty relation %q",
					ErrReplicatedApplyMismatch, relation.Table,
				)
			}
		}
	}
	identity, err := prepareReplicatedApplyStorageLocked(core, expected, options, persist)
	if err != nil {
		return nil, identity, err
	}
	if core.ReplicatedApplyTable() == nil {
		return nil, identity, fmt.Errorf("%w: hidden table is not open", ErrReplicatedApplyMismatch)
	}
	groupMembers, err := replicatedApplyCheckpointMembers(expected, core)
	if err != nil {
		return nil, identity, err
	}
	if core.CheckpointGroup() == nil {
		cgOpts := replapply.BuildCheckpointGroupOptions(options.WALBacked, bootstrapRows, t.Durable())
		cg, cgErr := durable.NewCheckpointGroup(core.TxnLog(), groupMembers, cgOpts)
		if cgErr != nil {
			return nil, identity, fmt.Errorf("vibedb: activate replicated checkpoint group: %w", cgErr)
		}
		core.SetCheckpointGroup(cg)
	} else if !core.CheckpointGroup().Owns(groupMembers) {
		return nil, identity, fmt.Errorf("%w: checkpoint-group membership", ErrReplicatedApplyMismatch)
	}
	claim := &ReplicatedApply{
		owner: connector, database: core, table: t, identity: identity,
	}
	relations, err := replicatedApplyRelations(expected, identity, core, claim)
	if err != nil {
		return nil, identity, err
	}
	initialBinding := replicatedStateBindingAt(expected, options.Placement.Range)
	machineOptions := claim.servingMachineOptions(expected)
	machineOptions.SchemaTransition = core.GetSchemaTransition()
	machineOptions.SchemaMembershipWitness = core.GetSchemaMembership()
	machineOptions.SchemaAuthorizationDigest = core.GetSchemaAuthorization()
	machineOptions.SchemaCatalogCASDigest = core.GetSchemaCatalogCAS()
	if raw := core.SchemaSourceRecovery(); raw != nil {
		machineOptions.SchemaSourceRecovery = raw.(*replapply.SchemaSourceRecoveryProof)
	}
	machineOptions.SchemaImageAudit = audit
	machineOptions.BootstrapRows = bootstrapRows
	machineOptions.ResumeLedgerBootstrap = resumeLedger
	machine, err := replapply.OpenBundle(
		initialBinding, bootstrap,
		replapply.TableTarget{
			Table:      core.ReplicatedApplyTable(),
			Validation: replapply.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(identity.SystemLimits),
		},
		relations, core.TxnLog(), machineOptions,
	)
	if err != nil {
		return nil, identity, fmt.Errorf("vibedb: open replicated state machine: %w", err)
	}
	claim.machine = machine
	if err := claim.restoreSchemaCaptureLocked(); err != nil {
		return nil, identity, fmt.Errorf("vibedb: recover schema capture: %w", err)
	}
	core.SetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim, claim)
	connector.AddRef()
	return claim, identity, nil
}

func replicatedApplyLocalIndexes(t sqldriver.TableHost) []store.IndexDefinition {
	if t == nil || t.MetaOps() == nil || t.MetaOps().IsColumnar() {
		return nil
	}
	indexes := t.MetaOps().Indexes()
	if len(indexes) == 0 {
		return nil
	}
	result := make([]store.IndexDefinition, len(indexes))
	for i := range indexes {
		result[i] = store.IndexDefinition{
			Name:   strings.Clone(indexes[i].Name),
			Paths:  append([]string(nil), indexes[i].Paths...),
			Unique: indexes[i].Unique,
		}
		// TODO(seam): IndexMetaView does not expose Method (compare against sqldriver.IndexMethodTin).
	}
	return result
}

func replicatedApplyRelations(
	base ReplicatedShardStoreIdentity,
	apply ReplicatedApplyIdentity,
	database sqldriver.DriverStoreOps,
	claim *ReplicatedApply,
) ([]replapply.RelationTable, error) {
	baseTable, ok := database.LookupTableHost(base.UserTable)
	if !ok || baseTable == nil || baseTable.Durable() == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	result, err := replicatedRelationSchemas(base, apply, replicatedApplyLocalIndexes(baseTable))
	if err != nil {
		return nil, err
	}
	for ordinal := range result {
		relation := base.Relations[ordinal]
		table, ok := database.LookupTableHost(relation.Table)
		if !ok || table == nil || table.Durable() == nil {
			return nil, fmt.Errorf("%w: relation %q is unavailable", ErrReplicatedApplyMismatch, relation.Table)
		}
		spec := &result[ordinal]
		spec.Target.Table = table.Durable()
		switch relation.Kind {
		case ReplicatedShardRelationJSON:
			spec.Target.Validator = newReplicatedSQLMutationValidator(base, baseTable, apply.Placement)
			spec.Target.ObserveMutationAttempt = claim.observeMutationAttempt
		case ReplicatedShardRelationGlobalIndex:
			spec.Target.Validator = replicatedGlobalIndexMutationValidator{
				relation: relation, placement: apply.Placement.Range,
			}
		default:
			return nil, ErrReplicatedApplyMismatch
		}
	}
	relations, _ := database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation)
	for i := range relations {
		slot := len(base.Relations) + i + 1
		if slot > replapply.MaxRelationsPerBundle {
			return nil, ErrReplicatedApplyMismatch
		}
		result = append(result, relations[i].relationTable(uint16(slot), apply.Placement.Range))
	}
	return result, nil
}

func replicatedApplyCheckpointMembers(
	base ReplicatedShardStoreIdentity,
	database sqldriver.DriverStoreOps,
) ([]durable.NamedTable, error) {
	if database == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	openRels, _ := database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation)
	return replapply.ApplyCheckpointMembers(
		toReplStoreIdentity(base),
		database.ReplicatedApplyTable(),
		database.ReplicatedCaptureTable(),
		func(name string) *durable.Table {
			return database.TableDurable(name)
		},
		toReplOpenRelations(openRels),
		ErrReplicatedApplyMismatch,
	)
}

func replicatedStateBindingAt(
	identity ReplicatedShardStoreIdentity,
	owned replapply.KeyRange,
) replapply.Binding {
	return replapply.StateBindingAt(toReplStoreIdentity(identity), owned)
}

func replicatedStateTableLimits(limits ReplicatedShardStoreLimits) replapply.TableLimits {
	return replapply.StateTableLimits(toReplLimits(limits))
}
