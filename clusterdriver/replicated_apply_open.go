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
) (*sqldriver.Database, error) {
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
	policy := sqldriver.ShardStoreOpenPolicy{
		// TODO(seam): shardStoreOpenPolicy fields and mode constants are unexported in sql/driver.
		mode:                    shardStoreOpenReplicatedApplyExisting,
		openOptions:             openOptions,
		expectedReplicated:      ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedApply: expectedApply,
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
		policy.schemaMembershipSelected = true
		policy.schemaTransition = machineCommand
		policy.schemaMembership = lineage.marker.membership
		policy.schemaAuthorization = machineTransition.AuthorizationDigest
		policy.schemaCatalogCAS = machineTransition.CatalogCASDigest
	}
	core, err := sqldriver.OpenWithPolicy(path, nil, policy)
	if err != nil {
		return nil, err
	}
	// TODO(seam): construct *sqldriver.Database from DriverStoreOps (or OpenDatabaseWithPolicy returning *sqldriver.Database).
	return wrapOpenedDatabase(core), nil
}

func openReplicatedShardStoreWithApplyMode(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	mode shardStoreOpenMode,
) (*sqldriver.Database, ReplicatedApplyIdentity, error) {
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
	core, err := sqldriver.OpenWithPolicy(path, nil, sqldriver.ShardStoreOpenPolicy{
		mode:                      mode,
		expectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedOptions: options,
	})
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	identity := core.catalog.getReplicatedApply().identity()
	return wrapOpenedDatabase(core), identity, nil
}

func OpenReplicatedShardStoreWithApplyForSettlement(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*sqldriver.Database, ReplicatedApplyIdentity, error) {
	return openReplicatedShardStoreWithApplyMode(path, expected, options, shardStoreOpenReplicatedApplySettlement)
}

func OpenReplicatedShardStoreForChildStageResume(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*sqldriver.Database, ReplicatedApplyIdentity, error) {
	return openReplicatedShardStoreWithApplyMode(path, expected, options, shardStoreOpenReplicatedChildStageResume)
}

// OpenReplicatedApply creates or acquires the sole trusted apply claim over an
// exactly bound root.
func OpenReplicatedApply(
	d *sqldriver.Database,
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return openReplicatedApply(d, expected, bootstrap, options, nil)
}

func openReplicatedApply(
	d *sqldriver.Database,
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(sqldriver.DriverStoreOps) (bool, error),
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return openReplicatedApplyWithSchemaAudit(d, expected, bootstrap, options, persist, nil, 0)
}

func openReplicatedApplyWithSchemaAudit(
	d *sqldriver.Database,
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(sqldriver.DriverStoreOps) (bool, error),
	audit *replapply.SchemaImageAudit, bootstrapRows uint64,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return openReplicatedApplyMachine(d, expected, bootstrap, options, persist, audit, bootstrapRows, false)
}

// OpenPrivateLedgerSplitApply opens an exclusively owned, non-serving voter.
func OpenPrivateLedgerSplitApply(
	d *sqldriver.Database,
	expected ReplicatedShardStoreIdentity, bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions, child replapply.RequestLedgerRange,
) (*ReplicatedApply, ReplicatedApplyIdentity, *replapply.Machine, error) {
	if !options.WALBacked || child.Identity == ([32]byte{}) || expected.UserTable != "request_ledger" ||
		options.RequestLedgerRangeIdentity != child.Identity || options.RequestLedgerRangeStart != child.Start ||
		options.RequestLedgerRangeEnd != child.End {
		return nil, ReplicatedApplyIdentity{}, nil, ErrReplicatedApplyMismatch
	}
	claim, id, err := openReplicatedApplyMachine(d, expected, bootstrap, options, nil, nil, 0, true)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, nil, err
	}
	return claim, id, claim.machine, nil
}

func openReplicatedApplyMachine(
	d *sqldriver.Database,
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
	// TODO(seam): Database does not expose ConnectorHost(); ConnectorHost does not expose IncrementRefs/SetCheckpointGroup.
	connector := d.connectorHost()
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
	if core.isReplicatedSeedPending() {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedChildStageBusy
	}
	if core.getReplicatedApplyClaim() != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyBusy
	}
	if core.catalog.getReplicatedShardStore() == nil ||
		!core.catalog.getReplicatedShardStore().Equal(expected) {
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
	if bootstrapRows != 0 && (core.catalog.getReplicatedApply() != nil || expected.RelationCount != 1) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if core.catalog.getReplicatedApply() == nil {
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
	if core.getReplicatedApplyTable() == nil {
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
		core.setCheckpointGroup(cg)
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
	machineOptions.SchemaTransition = core.getSchemaTransition()
	machineOptions.SchemaMembershipWitness = core.getSchemaMembership()
	machineOptions.SchemaAuthorizationDigest = core.getSchemaAuthorization()
	machineOptions.SchemaCatalogCASDigest = core.getSchemaCatalogCAS()
	if raw := core.getSchemaSourceRecovery(); raw != nil {
		machineOptions.SchemaSourceRecovery = raw.(*replapply.SchemaSourceRecoveryProof)
	}
	machineOptions.SchemaImageAudit = audit
	machineOptions.BootstrapRows = bootstrapRows
	machineOptions.ResumeLedgerBootstrap = resumeLedger
	machine, err := replapply.OpenBundle(
		initialBinding, bootstrap,
		replapply.TableTarget{
			Table:      core.getReplicatedApplyTable(),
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
	core.setReplicatedApplyClaim(claim)
	connector.refs++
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
	relations := database.getReplicatedRelations()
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
	return replapply.ApplyCheckpointMembers(
		toReplStoreIdentity(base),
		database.getReplicatedApplyTable(),
		database.getReplicatedCaptureTable(),
		func(name string) *durable.Table {
			return database.TableDurable(name)
		},
		toReplOpenRelations(database.getReplicatedRelations()),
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
