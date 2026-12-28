//go:build !norepl

package driver

import (
	"fmt"
	"os"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// OpenReplicatedShardStoreWithApply opens an activated root only when both the
// retained base SQL/WAL identity and the complete private apply identity match.
// Both comparisons occur before namespace or transaction recovery.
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

// OpenReplicatedShardStoreWithApplyForSettlement recovers the crash window in
// which activation's catalog publication became durable but the random hidden
// storage identity did not reach its caller. The retained base identity and
// complete intended options are checked before recovery; success returns the
// full identity that must be durably retained for ordinary future opens.
func OpenReplicatedShardStoreWithApplyForSettlement(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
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
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
				"%w: %s", ErrReplicatedApplyUninitialized, absolute,
			)
		}
		return nil, ReplicatedApplyIdentity{}, err
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode:                      shardStoreOpenReplicatedApplySettlement,
		expectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedOptions: options,
	})
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	identity := core.catalog.ReplicatedApply.identity()
	return &Database{connector: &dbConnector{db: core}}, identity, nil
}

// OpenReplicatedShardStoreForChildStageResume recovers only the non-serving
// split-child activation interval after the apply descriptor is durable. It is
// the sole SQL open policy allowed to admit a missing checkpoint certificate
// beside an exact clean staged user image. NewSession and ordinary apply stay
// fenced until OpenReplicatedChildStage reclaims a sealed cursor and completes
// or reuses the authenticated seed transition.
func OpenReplicatedShardStoreForChildStageResume(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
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
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
				"%w: %s", ErrReplicatedApplyUninitialized, absolute,
			)
		}
		return nil, ReplicatedApplyIdentity{}, err
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode:                      shardStoreOpenReplicatedChildStageResume,
		expectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedOptions: options,
	})
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	identity := core.catalog.ReplicatedApply.identity()
	return &Database{connector: &dbConnector{db: core}}, identity, nil
}

// OpenReplicatedApply creates or acquires the sole trusted apply claim over an
// exactly bound root. First activation requires an empty user table and
// publishes the hidden system target before its catalog descriptor. The
// returned identity must be retained for exact restart. If catalog publication
// is indeterminate, the identity is returned with the error and no claim; an
// exact same-handle retry or the settlement open resolves the outcome.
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
// The machine is borrowed from the claim only until adoption into its Raft
// runtime. A partially imported machine refuses every normal operation.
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

	// Keep connector.mu through activation and claim publication. Connect takes
	// the same lock, so no SQL session can slip between the refs==0 proof and
	// the lifetime reference installed below.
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
	if core.replicatedSeedPending {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedChildStageBusy
	}
	if core.replicatedApplyClaim != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyBusy
	}
	if core.catalog.ReplicatedShardStore == nil ||
		!core.catalog.ReplicatedShardStore.Equal(expected) {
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
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: transaction-marker profile", ErrReplicatedApplyMismatch,
		)
	}
	if core.checkpointGroup == nil {
		if err := core.txnLog.EnsureMinted(); err != nil {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
				"vibedb: qualify replicated transaction marker: %w", err,
			)
		}
	}

	t := core.tables.get(expected.UserTable)
	if t == nil || t.collection == nil {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: replicated user table is unavailable", ErrReplicatedApplyMismatch,
		)
	}
	if bootstrapRows != 0 && (core.catalog.ReplicatedApply != nil || expected.RelationCount != 1) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if core.catalog.ReplicatedApply == nil {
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
	if core.replicatedApplyTable == nil {
		return nil, identity, fmt.Errorf(
			"%w: hidden table is not open", ErrReplicatedApplyMismatch,
		)
	}
	groupMembers, err := replicatedApplyCheckpointMembers(expected, core)
	if err != nil {
		return nil, identity, err
	}
	if core.checkpointGroup == nil {
		cgOpts := durable.CheckpointGroupOptions{
			CheckpointEvery:       replicatedCheckpointEvery,
			BufferedJournalWrites: true,
			OverlaySlotGeometry:   true,
		}
		if options.WALBacked {
			cgOpts = durable.CheckpointGroupOptions{
				WALBacked:              true,
				WALBackedAdoptExisting: true,
				OverlaySlotGeometry:    true,
			}
		}
		if bootstrapRows != 0 {
			cgOpts.BootstrapTable = t.collection
		}
		core.checkpointGroup, err = durable.NewCheckpointGroup(
			core.txnLog, groupMembers, cgOpts,
		)
		if err != nil {
			return nil, identity, fmt.Errorf(
				"vibedb: activate replicated checkpoint group: %w", err,
			)
		}
	} else if !core.checkpointGroup.Owns(groupMembers) {
		return nil, identity, fmt.Errorf(
			"%w: checkpoint-group membership", ErrReplicatedApplyMismatch,
		)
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
	machineOptions.SchemaTransition = core.schemaTransition
	machineOptions.SchemaMembershipWitness = core.schemaMembership
	machineOptions.SchemaAuthorizationDigest = core.schemaAuthorization
	machineOptions.SchemaCatalogCASDigest = core.schemaCatalogCAS
	machineOptions.SchemaSourceRecovery = core.schemaSourceRecovery
	machineOptions.SchemaImageAudit = audit
	machineOptions.BootstrapRows = bootstrapRows
	machineOptions.ResumeLedgerBootstrap = resumeLedger
	machine, err := replicatedstate.OpenBundle(
		initialBinding, bootstrap,
		replicatedstate.TableTarget{
			Table:      core.replicatedApplyTable,
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(identity.SystemLimits),
		},
		relations,
		core.txnLog,
		machineOptions,
	)
	if err != nil {
		return nil, identity, fmt.Errorf("vibedb: open replicated state machine: %w", err)
	}
	claim.machine = machine
	// Recover the replica-local schema stream before publishing the claim.
	// Unlike a serving mutation, installing a private artifact capture does
	// not require all replicas to start from the same applied cut.
	if err := claim.restoreSchemaCaptureLocked(); err != nil {
		return nil, identity, fmt.Errorf("vibedb: recover schema capture: %w", err)
	}
	core.replicatedApplyClaim = claim
	d.connector.refs++
	return claim, identity, nil
}

// replicatedApplyLocalIndexes converts the cold SQL catalog into the native
// exact-index manifest consumed by replicatedstate.Open. No name or pointer is
// resolved while applying a command: Open canonicalizes these definitions,
// authenticates them in the schema-generation contract, and binds them to the
// already-open table handle.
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
		// A replicated USING tin declaration must stay tin when applied:
		// an exact index over the same path answers a different question.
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
			return nil, fmt.Errorf(
				"%w: relation %q is unavailable", ErrReplicatedApplyMismatch, relation.Table,
			)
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
	// Added relations follow the base relations in the order their steps
	// added them, which is the overlay's slot order.
	for i := range database.replicatedRelations {
		slot := len(base.Relations) + i + 1
		if slot > replication.MaxRelationsPerBundle {
			return nil, ErrReplicatedApplyMismatch
		}
		result = append(result, database.replicatedRelations[i].relationTable(uint16(slot), apply.Placement.Range))
	}
	return result, nil
}

// replicatedApplyCheckpointMembers returns the exact dense ownership set used
// by apply, snapshot capture, receiver activation, and restart. Keeping this
// construction in one place prevents a newly added relation from escaping the
// checkpoint cut while still preserving the singleton member order.
func replicatedApplyCheckpointMembers(
	base ReplicatedShardStoreIdentity,
	database *database,
) ([]durable.NamedTable, error) {
	if database == nil || database.replicatedApplyTable == nil ||
		base.RelationCount == 0 ||
		len(base.Relations) != int(base.RelationCount) {
		return nil, ErrReplicatedApplyMismatch
	}
	capacity := int(base.RelationCount) + 1 + len(database.replicatedRelations)
	if database.replicatedCaptureTable != nil {
		capacity++
	}
	members := make([]durable.NamedTable, 0, capacity)
	members = append(members, durable.NamedTable{
		Name: replicatedstate.SystemTableName, Table: database.replicatedApplyTable,
	})
	for ordinal := range base.Relations {
		relation := base.Relations[ordinal]
		table := database.tables.get(relation.Table)
		if table == nil || table.collection == nil {
			return nil, fmt.Errorf(
				"%w: relation %q is unavailable", ErrReplicatedApplyMismatch, relation.Table,
			)
		}
		members = append(members, durable.NamedTable{
			Name: relation.Table, Table: table.collection,
		})
	}
	for i := range database.replicatedRelations {
		members = append(members, durable.NamedTable{
			Name: database.replicatedRelations[i].entry.Name, Table: database.replicatedRelations[i].table,
		})
	}
	if database.replicatedCaptureTable != nil {
		members = append(members, durable.NamedTable{
			Name:  replicatedstate.TransitionCaptureTableName,
			Table: database.replicatedCaptureTable,
		})
	}
	return members, nil
}

func replicatedStateBindingAt(
	identity ReplicatedShardStoreIdentity,
	owned distribution.KeyRange,
) replicatedstate.Binding {
	b := identity.Binding
	return replicatedstate.Binding{
		ClusterID:             replication.ID128(b.ClusterID),
		ClusterIncarnation:    replication.ID128(b.ClusterIncarnation),
		TopologyRecoveryEpoch: b.TopologyRecoveryEpoch,
		Distribution:          b.Distribution, Shard: b.Shard,
		AllocationGeneration:   b.AllocationGeneration,
		ShardIncarnation:       replication.ID128(b.ShardIncarnation),
		GroupID:                replication.ID128(b.GroupID),
		ActivePolicyGeneration: b.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        b.Authority.ProtectionEpoch,
		OwnershipEpoch:         b.Authority.OwnershipEpoch,
		SchemaGeneration:       b.Authority.SchemaGeneration,
		RoutingVersion:         b.Authority.RoutingVersion,
		RouteGeneration:        b.Authority.RouteGeneration,
		OwnedRange:             owned,
	}
}

func replicatedStateTableLimits(limits ReplicatedShardStoreLimits) replicatedstate.TableLimits {
	return replicatedstate.TableLimits{
		MaxKeyBytes:          limits.MaxKeyBytes,
		MaxDocumentBytes:     limits.MaxDocumentBytes,
		MaxDistinctMutations: limits.MaxBatchDocuments,
		MaxBatchBytes:        limits.MaxBatchBytes,
	}
}
