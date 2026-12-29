//go:build !norepl

package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// BindReplicatedShardStore permanently converts one opened, prepared local
// shard root into replicated mode. It requires no live Sessions, exactly one
// schema-free/view-free unmaterialized table, an absent transaction
// marker, and no prior local serving fence. Bind creates a fresh sealed user
// storage incarnation and publishes it with the complete identity in one
// catalog cut; already-materialized or marker-bearing roots are rejected rather
// than converted in place.
// Before calling, the orchestrator must call ShardStoreIdentity and durably
// retain its LogID together with binding and userTable; a crash after catalog
// publication but before this method returns can then be settled through
// OpenReplicatedShardStoreForSettlement. On success the returned full identity
// replaces or augments that pre-bind recovery record.
func (d *Database) BindReplicatedShardStore(
	binding ReplicatedShardStoreBinding,
	userTable string,
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStore(binding, userTable, nil)
}

// BindReplicatedShardStoreStorageIdentity is the topology-preparation form of
// BindReplicatedShardStore. The allocation authority supplies the exact user
// storage namespace before a split plan is published; this method never mints
// or substitutes that identity. An exact retry returns the durable binding.
func (d *Database) BindReplicatedShardStoreStorageIdentity(
	binding ReplicatedShardStoreBinding,
	userTable string,
	userStorage string,
) (ReplicatedShardStoreIdentity, error) {
	if err := validateStorageIdentity(userStorage); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: user storage identity: %v", ErrReplicatedShardStoreProfile, err,
		)
	}
	return d.bindReplicatedShardStoreCore(binding, userTable, nil, nil, strings.Clone(userStorage), false, nil)
}

// BindReplicatedShardStoreBundle permanently binds one base JSON table and a
// dense list of independently stored global-index relations to one replicated
// shard group. All named tables must be the complete, unmaterialized catalog;
// they are created, transaction-log adopted, and catalog-published as one
// activation.
func (d *Database) BindReplicatedShardStoreBundle(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreBundle(binding, userTable, globalIndexes, nil)
}

// BindReplicatedShardStoreBundleIdentity provisions a complete bundle using the
// retained identity of every relation. The identity and catalog schema must
// agree before any storage is created; an exact retry settles the same binding.
// An empty globalIndexes list provisions the base relation alone, including its
// exact local-index manifest.
func (d *Database) BindReplicatedShardStoreBundleIdentity(
	expected ReplicatedShardStoreIdentity,
	globalIndexes []ReplicatedGlobalIndexRelation,
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if !replicatedBundleProvisioningMatches(expected, globalIndexes) {
		return ReplicatedShardStoreIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	return d.bindReplicatedShardStoreBundleExact(
		expected.Binding, expected.UserTable, globalIndexes, &expected, nil,
	)
}

func (d *Database) bindReplicatedShardStoreBundle(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreCore(binding, userTable, globalIndexes, nil, "", true, persist)
}

func (d *Database) bindReplicatedShardStoreBundleExact(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	expected *ReplicatedShardStoreIdentity,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreCore(binding, userTable, globalIndexes, expected, "", true, persist)
}

func (d *Database) bindReplicatedShardStoreCore(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	expected *ReplicatedShardStoreIdentity,
	reservedUserStorage string,
	isBundle bool,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreBinding(binding); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if err := validateReplicatedBundleRelationName(userTable); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if isBundle && ((len(globalIndexes) == 0 && expected == nil) || len(globalIndexes)+1 > replication.MaxRelationsPerBundle) {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: global relation count", ErrReplicatedShardStoreProfile,
		)
	}
	var ownedGlobals []ReplicatedGlobalIndexRelation
	if isBundle {
		ownedGlobals = make([]ReplicatedGlobalIndexRelation, len(globalIndexes))
		for i := range globalIndexes {
			relation := globalIndexes[i]
			if relation.Relation != uint16(i+2) ||
				validateReplicatedBundleRelationName(relation.Table) != nil ||
				relation.IndexID == 0 || relation.Incarnation == 0 ||
				relation.LocatorCount == 0 || relation.LocatorCount > 8 ||
				!validReplicatedGlobalIndexPlacement(
					relation.KeyEncoding, relation.KeyArity, relation.TupleVersion,
					relation.MapperVersion, relation.BucketBits,
				) {
				return ReplicatedShardStoreIdentity{}, fmt.Errorf(
					"%w: invalid global relation slot %d", ErrReplicatedShardStoreProfile, i+2,
				)
			}
			duplicate := relation.Table == userTable
			for prior := 0; !duplicate && prior < i; prior++ {
				duplicate = relation.Table == ownedGlobals[prior].Table
			}
			if duplicate {
				return ReplicatedShardStoreIdentity{}, fmt.Errorf(
					"%w: duplicate relation table", ErrReplicatedShardStoreProfile,
				)
			}
			relation.Table = strings.Clone(relation.Table)
			ownedGlobals[i] = relation
		}
	}
	sidecars := canonicalReplicatedShardStoreSidecars()
	binding = ownedReplicatedShardStoreBinding(binding)
	userTable = strings.Clone(userTable)
	if d == nil || d.connector == nil {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}

	// Keep connector.mu continuously through publication. Connect takes the same
	// lock, so either it establishes a live ref first (and bind returns Busy), or
	// it receives a connection whose immutable direct-write flag is fenced.
	d.connector.mu.Lock()
	defer d.connector.mu.Unlock()
	if d.connector.closed || d.connector.db == nil {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	if d.connector.refs != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: %d live SQL session(s)", ErrReplicatedShardStoreBusy, d.connector.refs,
		)
	}
	core := d.connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	bindLabel := "replicated"
	if isBundle {
		bindLabel = "replicated bundle"
	}
	if current := core.catalog.getReplicatedShardStore(); current != nil {
		mismatch := current.Binding != binding || current.UserTable != userTable || current.Sidecars != sidecars
		if isBundle {
			mismatch = mismatch || (expected != nil && !current.Equal(*expected)) || !replicatedBundleProvisioningMatches(*current, ownedGlobals)
		} else {
			mismatch = mismatch || (reservedUserStorage != "" && current.UserStorage != reservedUserStorage)
		}
		if mismatch {
			return ReplicatedShardStoreIdentity{}, fmt.Errorf(
				"%w: catalog is already bound", ErrReplicatedShardStoreIdentityMismatch,
			)
		}
		if err := core.settleCatalogLocked(); err != nil {
			return ownedReplicatedShardStoreIdentity(*current), fmt.Errorf(
				"vibedb: settle replicated shard store binding: %w", err,
			)
		}
		if err := core.txnLog.EnsureMinted(); err != nil {
			return ownedReplicatedShardStoreIdentity(*current), fmt.Errorf(
				"vibedb: qualify replicated transaction marker: %w", err,
			)
		}
		return ownedReplicatedShardStoreIdentity(*current), nil
	}
	if err := core.settleCatalogLocked(); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"vibedb: settle SQL catalog before %s bind: %w", bindLabel, err,
		)
	}
	if core.getServingClaim() != nil || core.catalog.getShardStoreFence() != nil || len(core.retired) != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: local serving, a durable serving fence, or table retirement is present",
			ErrReplicatedShardStoreBusy,
		)
	}
	if core.catalog.getShardStore() == nil {
		return ReplicatedShardStoreIdentity{}, &ShardStoreError{
			Op: "bind " + bindLabel, Path: core.path, Err: ErrShardStoreUnbound,
		}
	}
	local := *core.catalog.getShardStore()
	if string(local.Distribution) != binding.Distribution ||
		string(local.Shard) != binding.Shard ||
		uint64(local.AllocationGeneration) != binding.AllocationGeneration {
		return ReplicatedShardStoreIdentity{}, &ShardStoreError{
			Op: "bind " + bindLabel, Path: core.path,
			Expected: ShardStoreBinding{
				Distribution: distribution.DistributionName(binding.Distribution),
				Shard:        distribution.ShardID(binding.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(
					binding.AllocationGeneration,
				),
			},
			Actual: local, Err: ErrReplicatedShardStoreIdentityMismatch,
		}
	}
	if core.catalog.Tables.len() != len(ownedGlobals)+1 || core.catalog.Views.len() != 0 {
		if isBundle {
			return ReplicatedShardStoreIdentity{}, fmt.Errorf(
				"%w: relation manifest must name the complete table catalog",
				ErrReplicatedShardStoreProfile,
			)
		}
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: require exactly one table and no views", ErrReplicatedShardStoreProfile,
		)
	}
	type pendingRelation struct {
		name      string
		original  *table
		candidate *table
		global    *ReplicatedGlobalIndexRelation
	}
	pending := make([]pendingRelation, 0, len(ownedGlobals)+1)
	appendInput := func(name string, global *ReplicatedGlobalIndexRelation) error {
		t := core.tables.get(name)
		if t == nil || core.catalog.Tables.get(name) == nil {
			if isBundle {
				return fmt.Errorf("%w: missing relation table %q", ErrReplicatedShardStoreProfile, name)
			}
			return fmt.Errorf("%w: user table %q is not the sole catalog table", ErrReplicatedShardStoreProfile, name)
		}
		if err := validateReplicatedTableCatalogProfile(name, t); err != nil {
			return err
		}
		if global != nil && (len(t.meta.Indexes) != 0 || t.meta.Schema != nil) {
			return fmt.Errorf(
				"%w: global relation %q must be locally unindexed",
				ErrReplicatedShardStoreProfile, name,
			)
		}
		if t.collection != nil || t.file != nil || t.meta.Materialized {
			return fmt.Errorf(
				"%w: relation table %q must be unmaterialized",
				ErrReplicatedShardStoreProfile, name,
			)
		}
		pending = append(pending, pendingRelation{name: name, original: t, global: global})
		return nil
	}
	if err := appendInput(userTable, nil); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	for i := range ownedGlobals {
		if err := appendInput(ownedGlobals[i].Table, &ownedGlobals[i]); err != nil {
			return ReplicatedShardStoreIdentity{}, err
		}
	}
	if expected != nil {
		if err := core.validateReservedReplicatedBundleLocked(*expected, sidecars, local.LogID); err != nil {
			return ReplicatedShardStoreIdentity{}, err
		}
	}
	if err := core.checkRetirementCapacityLocked(len(pending)); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if core.txnLog == nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: transaction log is unavailable", ErrReplicatedShardStoreProfile,
		)
	}
	previousTxnOptions := core.txnLog.Options()
	sealedTxnOptions := durable.TxnLogOptions{
		Capacity: sidecars.TransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
	}
	if err := core.txnLog.ReconfigureUnminted(sealedTxnOptions); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: transaction marker must be absent before bind: %w",
			ErrReplicatedShardStoreProfile, err,
		)
	}
	if !isBundle && reservedUserStorage != "" {
		path := filepath.Join(core.dataDir, reservedUserStorage+".vjc")
		journal := durable.RecoveryJournalPath(path)
		if core.storagePathInUseLocked(path) {
			return ReplicatedShardStoreIdentity{}, errors.Join(
				ErrReplicatedShardStoreProfile,
				core.txnLog.ReconfigureUnminted(previousTxnOptions),
			)
		}
		for _, candidate := range [...]string{path, journal} {
			if _, statErr := os.Lstat(candidate); statErr == nil || !os.IsNotExist(statErr) {
				return ReplicatedShardStoreIdentity{}, errors.Join(
					ErrReplicatedShardStoreProfile, statErr,
					core.txnLog.ReconfigureUnminted(previousTxnOptions),
				)
			}
		}
	}
	unpubTag := " (unpublished replicated bind)"
	if isBundle {
		unpubTag = " (unpublished replicated bundle bind)"
	}
	rollback := func(cause error) error {
		errs := []error{cause}
		for i := len(pending) - 1; i >= 0; i-- {
			candidate := pending[i].candidate
			if candidate == nil || candidate.collection == nil {
				continue
			}
			if detachErr := core.txnLog.DetachTable(candidate.collection); detachErr != nil {
				candPath := core.tablePathForMeta(candidate.meta)
				core.retired = append(core.retired, retiredTable{
					name: pending[i].name + unpubTag, path: candPath,
					journal: durable.RecoveryJournalPath(candPath),
					file:    candidate.file, collection: candidate.collection,
				})
				candidate.file = nil
				candidate.collection = nil
				errs = append(errs, detachErr)
				continue
			}
			errs = append(errs, core.discardTableStorageLocked(pending[i].name, candidate))
		}
		errs = append(errs, core.txnLog.ReconfigureUnminted(previousTxnOptions))
		return errors.Join(errs...)
	}
	for i := range pending {
		var storage string
		switch {
		case expected != nil:
			storage = expected.Relations[i].Storage
		case !isBundle && reservedUserStorage != "":
			storage = reservedUserStorage
		default:
			var err error
			storage, err = core.newStorageIdentityLocked()
			if err != nil {
				return ReplicatedShardStoreIdentity{}, rollback(err)
			}
		}
		meta := pending[i].original.meta.clone()
		if err := meta.bindReplicatedTriggers(); err != nil {
			return ReplicatedShardStoreIdentity{}, rollback(err)
		}
		meta.Storage = storage
		meta.Materialized = false
		meta.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
		candidate := &table{
			meta: meta, schema: pending[i].original.schema, primary: pending[i].original.primary,
			primaries: pending[i].original.primaries,
		}
		pending[i].candidate = candidate
		if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
			return ReplicatedShardStoreIdentity{}, rollback(fmt.Errorf(
				"%w: relation %q sealed options: %v",
				ErrReplicatedShardStoreProfile, pending[i].name, err,
			))
		}
		if err := core.buildReplacementStorageLocked(
			context.Background(), pending[i].name, pending[i].original, candidate, false,
		); err != nil {
			return ReplicatedShardStoreIdentity{}, rollback(err)
		}
		if err := core.txnLog.AdoptTable(candidate.collection); err != nil {
			cleanupErr := core.discardTableStorageLocked(pending[i].name, candidate)
			candidate.collection = nil
			candidate.file = nil
			return ReplicatedShardStoreIdentity{}, rollback(errors.Join(err, cleanupErr))
		}
	}
	identity, err := replicatedIdentityForTable(
		binding, local.LogID, userTable, pending[0].candidate, sidecars, true,
	)
	if err != nil {
		return ReplicatedShardStoreIdentity{}, rollback(err)
	}
	if isBundle {
		identity.RelationCount = uint16(len(pending))
		identity.RelationSchemaGeneration = binding.Authority.SchemaGeneration
		identity.Relations = make([]ReplicatedShardRelationIdentity, len(pending))
		for i := range pending {
			candidate := pending[i].candidate
			relation := ReplicatedShardRelationIdentity{
				Relation: uint16(i + 1), Table: strings.Clone(pending[i].name),
				Storage: strings.Clone(candidate.meta.Storage),
				Limits: ReplicatedShardStoreLimits{
					MaxKeyBytes:       candidate.collection.MaxKeyBytes(),
					MaxDocumentBytes:  candidate.collection.MaxDocumentBytes(),
					MaxBatchDocuments: candidate.collection.MaxBatchDocuments(),
					MaxBatchBytes:     candidate.collection.MaxBatchBytes(),
				},
			}
			if pending[i].global == nil {
				relation.Kind = ReplicatedShardRelationJSON
				relation.LocalIndexDigest = replicatedLocalIndexDigest(candidate.meta.Indexes)
				relation.SchemaDigest = candidate.meta.replicatedDigest()
				relation.Columnar = candidate.meta.Columnar
			} else {
				relation.Kind = ReplicatedShardRelationGlobalIndex
				relation.IndexID = pending[i].global.IndexID
				relation.Incarnation = pending[i].global.Incarnation
				relation.LocatorCount = pending[i].global.LocatorCount
				relation.Unique = pending[i].global.Unique
				relation.KeyEncoding = pending[i].global.KeyEncoding
				relation.KeyArity = pending[i].global.KeyArity
				relation.TupleVersion = pending[i].global.TupleVersion
				relation.MapperVersion = pending[i].global.MapperVersion
				relation.BucketBits = pending[i].global.BucketBits
			}
			identity.Relations[i] = relation
		}
		identity.RelationManifestDigest = replicatedRelationManifestDigest(identity)
		if err := validateReplicatedShardStoreIdentity(identity); err != nil {
			return ReplicatedShardStoreIdentity{}, rollback(err)
		}
		if expected != nil && !expected.Equal(identity) {
			return ReplicatedShardStoreIdentity{}, rollback(ErrReplicatedShardStoreIdentityMismatch)
		}
	}
	members := make([]durable.NamedTable, len(pending))
	for i := range pending {
		members[i] = durable.NamedTable{
			Name: pending[i].name, Table: pending[i].candidate.collection,
		}
	}
	if err := core.txnLog.ValidateTables(members); err != nil {
		return ReplicatedShardStoreIdentity{}, rollback(fmt.Errorf(
			"%w: transaction-log bundle membership: %v",
			ErrReplicatedShardStoreProfile, err,
		))
	}
	previousPending := core.catalogWritePending
	for i := range pending {
		core.catalog.Tables.set(pending[i].name, pending[i].candidate.meta)
		core.tables.set(pending[i].name, pending[i].candidate)
	}
	stored := ownedReplicatedShardStoreIdentity(identity)
	core.catalog.setReplicatedShardStore(&stored)
	core.catalogWritePending = true
	core.advanceLayoutEpochLocked()
	var published bool
	if persist != nil {
		published, err = persist(core)
	} else {
		published, err = core.persistCatalogLocked()
	}
	if err == nil && !published {
		err = errors.New("catalog persistence returned without publication")
	}
	if err != nil {
		pubErr := fmt.Errorf("vibedb: publish replicated shard store binding: %w", err)
		if isBundle {
			pubErr = fmt.Errorf("vibedb: publish replicated shard bundle binding: %w", err)
		}
		if !published && !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			for i := range pending {
				core.catalog.Tables.set(pending[i].name, pending[i].original.meta)
				core.tables.set(pending[i].name, pending[i].original)
			}
			core.catalog.setReplicatedShardStore(nil)
			core.catalogWritePending = previousPending
			core.advanceLayoutEpochLocked()
			return ReplicatedShardStoreIdentity{}, rollback(pubErr)
		}
		if !published {
			core.catalogWritePending = true
		}
		return ownedReplicatedShardStoreIdentity(identity), pubErr
	}
	if err := core.txnLog.EnsureMinted(); err != nil {
		return ownedReplicatedShardStoreIdentity(identity), fmt.Errorf(
			"vibedb: qualify replicated transaction marker: %w", err,
		)
	}
	return ownedReplicatedShardStoreIdentity(identity), nil
}

// validateReservedReplicatedBundleLocked checks the schema-dependent identity
// fields and every reserved namespace before materializing the first relation.
// The public entry point already validates the manifest and global specs.
func (d *database) validateReservedReplicatedBundleLocked(
	expected ReplicatedShardStoreIdentity,
	sidecars ReplicatedShardStoreSidecarProfile,
	logID [16]byte,
) error {
	if expected.LogID != logID || expected.Sidecars != sidecars ||
		!slices.Equal(expected.UserPrimaryKeys, d.tables.get(expected.UserTable).meta.primaryKeyPaths()) {
		return ErrReplicatedShardStoreIdentityMismatch
	}
	for i, relation := range expected.Relations {
		t := d.tables.get(relation.Table)
		sealedOptions := t.durableOptions()
		sealedOptions.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
		sealedOptions.PortableSealedCapacity = true
		sealedOptions.MaxBatchDocuments = replicatedMaxDistinctMutations
		sealedOptions.MaxBatchBytes = replicatedMaxBatchBytes
		normalized, err := durable.NormalizeOptions(sealedOptions)
		if err != nil {
			return fmt.Errorf("%w: relation options: %v", ErrReplicatedShardStoreProfile, err)
		}
		limits := ReplicatedShardStoreLimits{
			MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
			MaxBatchDocuments: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
		}
		profile := t.meta
		for _, n := range profile.CheckNames {
			if strings.HasPrefix(n, ReplicatedTriggerPrefix) {
				profile = profile.clone()
				if err := profile.bindReplicatedTriggers(); err != nil {
					return err
				}
				break
			}
		}
		if relation.Limits != limits || relation.SchemaDigest != profile.replicatedDigest() ||
			relation.Columnar != t.meta.Columnar ||
			i == 0 && relation.LocalIndexDigest != replicatedLocalIndexDigest(t.meta.Indexes) {
			return ErrReplicatedShardStoreIdentityMismatch
		}
		for prior := 0; prior < i; prior++ {
			if expected.Relations[prior].Storage == relation.Storage {
				return fmt.Errorf("%w: duplicate reserved relation storage", ErrReplicatedShardStoreIdentityMismatch)
			}
		}
		path := filepath.Join(d.dataDir, relation.Storage+".vjc")
		if d.storagePathInUseLocked(path) {
			return fmt.Errorf("%w: reserved relation storage is in use", ErrReplicatedShardStoreIdentityMismatch)
		}
		for _, candidate := range [...]string{path, durable.RecoveryJournalPath(path)} {
			if _, err := os.Lstat(candidate); err == nil || !os.IsNotExist(err) {
				return errors.Join(ErrReplicatedShardStoreIdentityMismatch, err)
			}
		}
	}
	return nil
}

func replicatedBundleProvisioningMatches(
	identity ReplicatedShardStoreIdentity,
	globalIndexes []ReplicatedGlobalIndexRelation,
) bool {
	if int(identity.RelationCount) != len(globalIndexes)+1 {
		return false
	}
	for i := range globalIndexes {
		got := identity.Relations[i+1]
		want := globalIndexes[i]
		if got.Relation != want.Relation ||
			got.Kind != ReplicatedShardRelationGlobalIndex || got.Table != want.Table ||
			got.IndexID != want.IndexID || got.Incarnation != want.Incarnation ||
			got.LocatorCount != want.LocatorCount || got.Unique != want.Unique ||
			got.KeyEncoding != want.KeyEncoding || got.KeyArity != want.KeyArity ||
			got.TupleVersion != want.TupleVersion ||
			got.MapperVersion != want.MapperVersion || got.BucketBits != want.BucketBits {
			return false
		}
	}
	return true
}

func (d *Database) bindReplicatedShardStore(
	binding ReplicatedShardStoreBinding,
	userTable string,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreCore(binding, userTable, nil, nil, "", false, persist)
}

func validateReplicatedTableCatalogProfile(name string, t *table) error {
	if t == nil || t.meta == nil || !t.replicatedSchemaMatches() ||
		t.meta.Storage == "" {
		return fmt.Errorf(
			"%w: table %q catalog metadata must match its schema and have an explicit storage identity",
			ErrReplicatedShardStoreProfile, name,
		)
	}
	if err := t.meta.validateReplicatedTriggers(); err != nil {
		return err
	}
	if err := validateReplicatedPrimaryKeyPointers(t.meta.primaryKeyPaths()); err != nil {
		return fmt.Errorf(
			"%w: table %q has an invalid primary key", ErrReplicatedShardStoreProfile, name,
		)
	}
	normalized, err := durable.NormalizeOptions(t.durableOptions())
	if err != nil {
		return fmt.Errorf("%w: table %q options: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	limits := ReplicatedShardStoreLimits{
		MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
		MaxBatchDocuments: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
	}
	if err := validateReplicatedShardStoreLimits(limits); err != nil {
		return fmt.Errorf("%w: table %q limits: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	return nil
}
