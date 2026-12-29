//go:build !norepl

package driver

import (
	"fmt"
	"os"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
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
	policy := shardStoreOpenPolicy{
		mode:                    shardStoreOpenReplicatedApplyExisting,
		openOptions:             openOptions,
		expectedReplicated:      ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedApply: expectedApply,
	}
	if lineage, selected, err := selectedSchemaLineage(absolute); err != nil {
		return nil, err
	} else if selected {
		transition, err := replicatedstate.OpenSchemaTransition(lineage.activation.command)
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
	core, err := openDatabaseWithShardStorePolicy(path, nil, policy)
	if err != nil {
		return nil, err
	}
	return &Database{connector: &dbConnector{db: core}}, nil
}

func openReplicatedShardStoreWithApplyMode(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	mode shardStoreOpenMode,
) (*Database, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, options); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		return nil, ReplicatedApplyIdentity{}, err
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode:                      mode,
		expectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedOptions: options,
	})
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	identity := core.catalog.getReplicatedApply().identity()
	return &Database{connector: &dbConnector{db: core}}, identity, nil
}

func OpenReplicatedShardStoreWithApplyForSettlement(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*Database, ReplicatedApplyIdentity, error) {
	return openReplicatedShardStoreWithApplyMode(path, expected, options, shardStoreOpenReplicatedApplySettlement)
}

func OpenReplicatedShardStoreForChildStageResume(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*Database, ReplicatedApplyIdentity, error) {
	return openReplicatedShardStoreWithApplyMode(path, expected, options, shardStoreOpenReplicatedChildStageResume)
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
	persist func(*database) (bool, error),
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApplyWithSchemaAudit(expected, bootstrap, options, persist, nil, 0)
}

func (d *Database) openReplicatedApplyWithSchemaAudit(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(*database) (bool, error),
	audit *replicatedstate.SchemaImageAudit, bootstrapRows uint64,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApplyMachine(expected, bootstrap, options, persist, audit, bootstrapRows, false)
}

// OpenPrivateLedgerSplitApply opens an exclusively owned, non-serving voter.
func (d *Database) OpenPrivateLedgerSplitApply(
	expected ReplicatedShardStoreIdentity, bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions, child replicatedstate.RequestLedgerRange,
) (*ReplicatedApply, ReplicatedApplyIdentity, *replicatedstate.Machine, error) {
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
	persist func(*database) (bool, error),
	audit *replicatedstate.SchemaImageAudit, bootstrapRows uint64, resumeLedger bool,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, options); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	if d == nil || d.connector == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}

	d.connector.mu.Lock()
	defer d.connector.mu.Unlock()
	if d.connector.closed || d.connector.db == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}
	if d.connector.refs != 0 {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: %d live SQL session(s)", ErrReplicatedApplyBusy, d.connector.refs,
		)
	}
	core := d.connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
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
	if err := core.settleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"vibedb: settle SQL catalog before replicated apply: %w", err,
		)
	}
	wantTxnOptions := durable.TxnLogOptions{
		Capacity:       expected.Sidecars.TransactionMarkerBytes,
		SealedCapacity: true, PortableCapacity: true,
	}
	if core.txnLog == nil || core.txnLog.Options() != wantTxnOptions {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: transaction-marker profile", ErrReplicatedApplyMismatch)
	}
	if core.checkpointGroup == nil {
		if err := core.txnLog.EnsureMinted(); err != nil {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf("vibedb: qualify replicated transaction marker: %w", err)
		}
	}
	t := core.tables.get(expected.UserTable)
	if t == nil || t.collection == nil {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf("%w: replicated user table is unavailable", ErrReplicatedApplyMismatch)
	}
	if bootstrapRows != 0 && (core.catalog.getReplicatedApply() != nil || expected.RelationCount != 1) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if core.catalog.getReplicatedApply() == nil {
		for ordinal := 0; ordinal < int(expected.RelationCount); ordinal++ {
			relation := expected.Relations[ordinal]
			table := core.tables.get(relation.Table)
			if table == nil || table.collection == nil || table.collection.Len() != bootstrapRows {
				return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
					"%w: first activation requires empty relation %q",
					ErrReplicatedApplyMismatch, relation.Table,
				)
			}
		}
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(expected, options, persist)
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
	if core.checkpointGroup == nil {
		cgOpts := replapply.BuildCheckpointGroupOptions(options.WALBacked, bootstrapRows, t.collection)
		core.checkpointGroup, err = durable.NewCheckpointGroup(core.txnLog, groupMembers, cgOpts)
		if err != nil {
			return nil, identity, fmt.Errorf("vibedb: activate replicated checkpoint group: %w", err)
		}
	} else if !core.checkpointGroup.Owns(groupMembers) {
		return nil, identity, fmt.Errorf("%w: checkpoint-group membership", ErrReplicatedApplyMismatch)
	}
	claim := &ReplicatedApply{
		owner: d.connector, database: core, table: t, identity: identity,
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
	machineOptions.SchemaSourceRecovery = core.getSchemaSourceRecovery()
	machineOptions.SchemaImageAudit = audit
	machineOptions.BootstrapRows = bootstrapRows
	machineOptions.ResumeLedgerBootstrap = resumeLedger
	machine, err := replicatedstate.OpenBundle(
		initialBinding, bootstrap,
		replicatedstate.TableTarget{
			Table:      core.getReplicatedApplyTable(),
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(identity.SystemLimits),
		},
		relations, core.txnLog, machineOptions,
	)
	if err != nil {
		return nil, identity, fmt.Errorf("vibedb: open replicated state machine: %w", err)
	}
	claim.machine = machine
	if err := claim.restoreSchemaCaptureLocked(); err != nil {
		return nil, identity, fmt.Errorf("vibedb: recover schema capture: %w", err)
	}
	core.setReplicatedApplyClaim(claim)
	d.connector.refs++
	return claim, identity, nil
}

func (t *table) replicatedApplyLocalIndexes() []store.IndexDefinition {
	if t == nil || t.meta == nil || t.meta.Columnar || len(t.meta.Indexes) == 0 {
		return nil
	}
	result := make([]store.IndexDefinition, len(t.meta.Indexes))
	for i := range t.meta.Indexes {
		result[i] = store.IndexDefinition{
			Name:   strings.Clone(t.meta.Indexes[i].Name),
			Paths:  append([]string(nil), t.meta.Indexes[i].Paths...),
			Unique: t.meta.Indexes[i].Unique,
		}
		if t.meta.Indexes[i].Method == indexMethodTin {
			result[i].Kind = store.IndexTin
		}
	}
	return result
}

func replicatedApplyRelations(
	base ReplicatedShardStoreIdentity,
	apply ReplicatedApplyIdentity,
	database *database,
	claim *ReplicatedApply,
) ([]replicatedstate.RelationTable, error) {
	baseTable := database.tables.get(base.UserTable)
	if baseTable == nil || baseTable.collection == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	result, err := replicatedRelationSchemas(base, apply, baseTable.replicatedApplyLocalIndexes())
	if err != nil {
		return nil, err
	}
	for ordinal := range result {
		relation := base.Relations[ordinal]
		table := database.tables.get(relation.Table)
		if table == nil || table.collection == nil {
			return nil, fmt.Errorf("%w: relation %q is unavailable", ErrReplicatedApplyMismatch, relation.Table)
		}
		spec := &result[ordinal]
		spec.Target.Table = table.collection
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
		if slot > replication.MaxRelationsPerBundle {
			return nil, ErrReplicatedApplyMismatch
		}
		result = append(result, relations[i].relationTable(uint16(slot), apply.Placement.Range))
	}
	return result, nil
}

func replicatedApplyCheckpointMembers(
	base ReplicatedShardStoreIdentity,
	database *database,
) ([]durable.NamedTable, error) {
	if database == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	return replapply.ApplyCheckpointMembers(
		toReplStoreIdentity(base),
		database.getReplicatedApplyTable(),
		database.getReplicatedCaptureTable(),
		func(name string) *durable.Table {
			t := database.tables.get(name)
			if t == nil {
				return nil
			}
			return t.collection
		},
		toReplOpenRelations(database.getReplicatedRelations()),
		ErrReplicatedApplyMismatch,
	)
}

func replicatedStateBindingAt(
	identity ReplicatedShardStoreIdentity,
	owned distribution.KeyRange,
) replicatedstate.Binding {
	return replapply.StateBindingAt(toReplStoreIdentity(identity), owned)
}

func replicatedStateTableLimits(limits ReplicatedShardStoreLimits) replicatedstate.TableLimits {
	return replapply.StateTableLimits(toReplLimits(limits))
}
