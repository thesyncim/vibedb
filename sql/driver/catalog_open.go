package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

func openDatabase(path string) (*database, error) {
	return openDatabaseWithSync(path, nil)
}

// openDatabaseWithSync is openDatabase with an injectable directory fence for
// crash-consistency tests. Production callers always pass nil.
func openDatabaseWithSync(
	path string,
	syncDir func(string) error,
) (*database, error) {
	return openDatabaseWithShardStorePolicy(path, syncDir, shardStoreOpenPolicy{
		mode: shardStoreOpenGeneric,
	})
}

func openDatabaseWithShardStorePolicy(
	path string,
	syncDir func(string) error,
	shardPolicy shardStoreOpenPolicy,
) (*database, error) {
	if path == "" {
		return nil, errors.New("vibedb: the DSN must be a file path")
	}
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return nil, err
	}
	lockFile, err := os.OpenFile(absolute+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := shardPolicy.openOptions.lockWriter(lockFile); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("vibedb: lock SQL catalog %s: %w", absolute, err)
	}
	if err := checkBulkLoadMarker(absolute); err != nil {
		_ = lockFile.Close()
		return nil, err
	}
	d := &database{
		path: absolute, dataDir: absolute + ".tables", lockFile: lockFile,
		catalog: catalogFile{Version: catalogVersion},
		tables:  newNameTable[*table](0), syncDir: syncDir,
		txnLimits:                  defaultDriverTxnLimits(),
		replicatedSeedRecovery:     shardPolicy.mode == shardStoreOpenReplicatedChildStageResume || shardPolicy.mode == shardStoreOpenReplicatedSnapshotTarget,
		replicatedSeedPending:      shardPolicy.mode == shardStoreOpenReplicatedChildStageResume || shardPolicy.mode == shardStoreOpenReplicatedSnapshotTarget,
		replicatedSnapshotRecovery: shardPolicy.mode == shardStoreOpenReplicatedSnapshotTarget,
		schemaTransition:           bytes.Clone(shardPolicy.schemaTransition),
		schemaMembershipSelected:   shardPolicy.schemaMembershipSelected,
		schemaMembership:           shardPolicy.schemaMembership,
		schemaCheckpointAuthority:  shardPolicy.schemaCheckpointAuthority,
		schemaAuthorization:        shardPolicy.schemaAuthorization,
		schemaCatalogCAS:           shardPolicy.schemaCatalogCAS,
		schemaSourceRecovery:       shardPolicy.schemaSourceRecovery,
	}
	d.layoutEpoch.Store(newCatalogLayoutEpoch(nil, nil))
	d.propertyGraphs = newNameTable[*propertyGraph](0)
	opened := false
	defer func() {
		if !opened {
			// A failed open has no caller that can retry cleanup. Completed
			// teardown releases the catalog writer immediately; a retryable
			// collection phase is transferred to the process retirement registry
			// so this stack frame never becomes its last owner.
			_ = d.closeTerminal()
			if !d.closeCompleted() {
				d.retainTerminal()
			}
		}
	}()
	journal := &dbjob.FileStore{Path: absolute + ".jobs"}
	d.jobs.Store = journal
	raw, exists, err := readCatalogWithJobs(absolute, journal)
	if err != nil {
		return nil, err
	}
	if exists {
		if !utf8.Valid(raw) {
			return nil, fmt.Errorf(
				"vibedb: read SQL catalog %s: catalog text is not valid UTF-8",
				absolute,
			)
		}
		if err := decodeCatalogJSON(raw, (*catalogFileVibe)(&d.catalog)); err != nil {
			return nil, fmt.Errorf("vibedb: read SQL catalog %s: %w", absolute, err)
		}
		if d.catalog.Version != catalogVersion || d.catalog.Tables == nil {
			return nil, fmt.Errorf("vibedb: unsupported SQL catalog version %d", d.catalog.Version)
		}
		if _, err := d.catalog.migrateFormatOnOpen(); err != nil {
			return nil, fmt.Errorf("vibedb: SQL catalog %s: %w", absolute, err)
		}
	}
	d.catalog.ensureObjectMaps()
	var initializeIdentity *ShardStoreIdentity
	switch shardPolicy.mode {
	case shardStoreOpenGeneric:
		if d.catalog.ShardStore != nil {
			return nil, &ShardStoreError{
				Op: "open generic catalog", Path: absolute,
				Actual: *d.catalog.ShardStore,
				Err:    ErrShardStoreIdentityMismatch,
			}
		}
	case shardStoreOpenInitialize:
		if shardPolicy.expectedIdentity != (ShardStoreIdentity{}) &&
			(shardPolicy.expectedIdentity.Binding() != shardPolicy.expected ||
				validateShardStoreIdentity(shardPolicy.expectedIdentity) != nil) {
			return nil, ErrShardStoreIdentityMismatch
		}
		if d.catalog.ReplicatedShardStore != nil {
			return nil, fmt.Errorf(
				"vibedb: initialize local shard store %s: %w",
				absolute, ErrDirectWriteFenced,
			)
		}
		if d.catalog.ShardStore != nil &&
			(d.catalog.ShardStore.Binding() != shardPolicy.expected ||
				shardPolicy.expectedIdentity != (ShardStoreIdentity{}) &&
					*d.catalog.ShardStore != shardPolicy.expectedIdentity) {
			return nil, &ShardStoreError{
				Op: "initialize", Path: absolute, Expected: shardPolicy.expected,
				Actual: *d.catalog.ShardStore,
				Err:    ErrShardStoreIdentityMismatch,
			}
		}
		if d.catalog.ShardStore == nil {
			if exists {
				return nil, &ShardStoreError{
					Op: "initialize existing unbound catalog", Path: absolute,
					Expected: shardPolicy.expected,
					Err:      ErrShardStoreIdentityMismatch,
				}
			}
			if _, statErr := os.Lstat(d.dataDir); statErr == nil {
				return nil, &ShardStoreError{
					Op: "initialize existing unbound storage root", Path: absolute,
					Expected: shardPolicy.expected,
					Err:      ErrShardStoreIdentityMismatch,
				}
			} else if !os.IsNotExist(statErr) {
				return nil, statErr
			}
			identity := shardPolicy.expectedIdentity
			if identity == (ShardStoreIdentity{}) {
				var identityErr error
				identity, identityErr = randomShardStoreIdentity(shardPolicy.expected)
				if identityErr != nil {
					return nil, identityErr
				}
			}
			initializeIdentity = &identity
		}
	case shardStoreOpenExisting:
		if !exists || d.catalog.ShardStore == nil {
			return nil, &ShardStoreError{
				Op: "open", Path: absolute, Expected: shardPolicy.expected,
				Err: ErrShardStoreUnbound,
			}
		}
		if d.catalog.ReplicatedShardStore != nil {
			return nil, fmt.Errorf(
				"vibedb: open local shard store %s: %w",
				absolute, ErrDirectWriteFenced,
			)
		}
		if d.catalog.ShardStore.Binding() != shardPolicy.expected {
			return nil, &ShardStoreError{
				Op: "open", Path: absolute, Expected: shardPolicy.expected,
				Actual: *d.catalog.ShardStore,
				Err:    ErrShardStoreIdentityMismatch,
			}
		}
	case shardStoreOpenReplicatedExisting:
		if !exists || d.catalog.ReplicatedShardStore == nil {
			return nil, fmt.Errorf(
				"%w: %s", ErrReplicatedShardStoreUnbound, absolute,
			)
		}
		if !d.catalog.ReplicatedShardStore.Equal(shardPolicy.expectedReplicated) {
			return nil, fmt.Errorf(
				"%w: %s", ErrReplicatedShardStoreIdentityMismatch, absolute,
			)
		}
		if d.catalog.ReplicatedApply != nil {
			return nil, fmt.Errorf(
				"%w: activated root requires exact replicated apply identity",
				ErrReplicatedApplyMismatch,
			)
		}
	case shardStoreOpenReplicatedSettlement:
		if !exists || d.catalog.ReplicatedShardStore == nil {
			return nil, fmt.Errorf(
				"%w: %s", ErrReplicatedShardStoreUnbound, absolute,
			)
		}
		actual := d.catalog.ReplicatedShardStore
		if actual.Binding != shardPolicy.expectedReplicated.Binding ||
			actual.LogID != shardPolicy.expectedReplicatedLogID ||
			actual.UserTable != shardPolicy.expectedReplicatedUserTable ||
			actual.Sidecars != shardPolicy.expectedReplicated.Sidecars {
			return nil, fmt.Errorf(
				"%w: %s", ErrReplicatedShardStoreIdentityMismatch, absolute,
			)
		}
		if d.catalog.ReplicatedApply != nil {
			return nil, fmt.Errorf(
				"%w: activated root requires replicated apply settlement",
				ErrReplicatedApplyMismatch,
			)
		}
	case shardStoreOpenReplicatedApplyExisting, shardStoreOpenReplicatedSchemaTransition:
		if !exists || d.catalog.ReplicatedShardStore == nil || d.catalog.ReplicatedApply == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		if !d.catalog.ReplicatedShardStore.Equal(shardPolicy.expectedReplicated) ||
			!d.catalog.ReplicatedApply.identity().Equal(shardPolicy.expectedReplicatedApply) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyMismatch, absolute)
		}
	case shardStoreOpenReplicatedSnapshotTarget:
		if !exists || d.catalog.ReplicatedShardStore == nil ||
			!d.catalog.ReplicatedShardStore.Equal(shardPolicy.expectedReplicated) {
			return nil, ErrReplicatedShardStoreIdentityMismatch
		}
		retained := d.catalog.ReplicatedChildApply
		if d.catalog.ReplicatedApply != nil {
			retained = d.catalog.ReplicatedApply
		}
		if retained == nil || !retained.identity().Equal(shardPolicy.expectedReplicatedApply) {
			return nil, ErrReplicatedApplyMismatch
		}
	case shardStoreOpenReplicatedApplySettlement, shardStoreOpenReplicatedChildStageResume:
		if !exists || d.catalog.ReplicatedShardStore == nil || d.catalog.ReplicatedApply == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		if !d.catalog.ReplicatedShardStore.Equal(shardPolicy.expectedReplicated) ||
			!d.catalog.ReplicatedApply.matchesOptions(*d.catalog.ReplicatedShardStore,
				shardPolicy.expectedReplicatedOptions,
			) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyMismatch, absolute)
		}
	default:
		return nil, errors.New("vibedb: invalid shard store open policy")
	}
	if initializeIdentity != nil {
		// The binding is the first durable record in a new shard root. Publish it
		// before namespace fencing creates the private table directory, before
		// transaction recovery, and before any durable table can be opened or
		// repaired. A published-but-unfenced error is intentionally retryable only
		// through an exact-coordinate InitializeShardStore call.
		d.catalog.ShardStore = initializeIdentity
		d.catalogWritePending = true
		var published bool
		if shardPolicy.persistIdentity != nil {
			published, err = shardPolicy.persistIdentity(d)
		} else {
			published, err = d.persistCatalogLocked()
		}
		if err != nil {
			if !published {
				// The binding is still tentative. Failed-open teardown normally
				// settles committed catalog mirrors; do not let that generic path
				// retry a definitely unpublished initialization after its caller
				// has already received an ordinary failure.
				d.catalog.ShardStore = nil
				d.catalogWritePending = false
			}
			return nil, fmt.Errorf("vibedb: initialize shard store identity: %w", err)
		}
	}

	if err := d.recoverVisibleNamespace(); err != nil {
		return nil, err
	}
	// The transaction recovery path pins an os.Root to the private table
	// directory. On a brand-new SQL catalog that directory is still absent;
	// publish it through the same namespace-fenced helper used by first table
	// materialization before asking durable recovery to open the root.
	if err := d.ensureDataDir(); err != nil {
		return nil, err
	}
	if err := checkCatalogTableCount(d.catalog.Tables.len()); err != nil {
		return nil, err
	}
	if err := checkCatalogViewCount(d.catalog.Views.len()); err != nil {
		return nil, err
	}
	var paths protectedStoragePaths
	paths.reserve(d.catalog.Tables.len())
	for name, meta := range d.catalog.Tables.all {
		if nameErr := validateCatalogTableName(name); nameErr != nil {
			return nil, fmt.Errorf(
				"vibedb: SQL catalog table name %q: %w", name, nameErr)
		}
		if meta == nil {
			return nil, fmt.Errorf("vibedb: SQL catalog table %q has null metadata", name)
		}
		if storageErr := validateStorageIdentity(meta.Storage); storageErr != nil {
			return nil, fmt.Errorf(
				"vibedb: SQL catalog table %q storage identity: %w",
				name, storageErr,
			)
		}
		primary, primaryErr := vibejson.CompilePointer(meta.PrimaryKey)
		if primaryErr != nil || len(primary.Tokens) == 0 {
			if primaryErr == nil {
				primaryErr = errors.New("the primary-key path is empty")
			}
			return nil, fmt.Errorf(
				"vibedb: SQL catalog table %q primary key %q: %w",
				name, meta.PrimaryKey, primaryErr)
		}
		var primaries []vibejson.CompiledPointer
		if len(meta.PrimaryKeys) > 1 {
			primaries = make([]vibejson.CompiledPointer, len(meta.PrimaryKeys))
			for i, pkPtr := range meta.PrimaryKeys {
				cp, cpErr := vibejson.CompilePointer(pkPtr)
				if cpErr != nil || len(cp.Tokens) == 0 {
					return nil, fmt.Errorf("vibedb: SQL catalog table %q primary key %q: %v", name, pkPtr, cpErr)
				}
				primaries[i] = cp
			}
		}
		schema, schemaErr := meta.Schema.compile()
		if schemaErr != nil {
			return nil, fmt.Errorf("vibedb: SQL catalog table %q schema: %w", name, schemaErr)
		}
		for _, pkPtr := range meta.primaryKeyPaths() {
			if schemaErr := validatePrimarySchema(pkPtr, schema); schemaErr != nil {
				return nil, fmt.Errorf(
					"vibedb: SQL catalog table %q primary key: %w",
					name, schemaErr)
			}
		}
		for _, index := range meta.Indexes {
			if _, indexErr := store.CompileExactIndex(store.IndexDefinition{
				Name: index.Name, Paths: index.Paths,
			}); indexErr != nil {
				return nil, fmt.Errorf("vibedb: SQL catalog table %q index %q: %w", name, index.Name, indexErr)
			}
		}
		t := &table{meta: meta, schema: schema, primary: primary, primaries: primaries}
		if colErr := t.initColumnarLayout(); colErr != nil {
			return nil, fmt.Errorf("vibedb: SQL catalog table %q columnar layout: %w", name, colErr)
		}
		if optionsErr := durable.ValidateOptions(t.durableOptions()); optionsErr != nil {
			return nil, fmt.Errorf(
				"vibedb: SQL catalog table %q durable definition: %w",
				name, optionsErr)
		}
		dataPath := d.tablePathForMeta(meta)
		if previous, duplicate := paths.get(dataPath); duplicate {
			return nil, fmt.Errorf(
				"vibedb: SQL catalog tables %q and %q share storage identity %q",
				previous, name, filepath.Base(dataPath),
			)
		}
		paths.set(dataPath, name)
		d.tables.set(name, t)
	}
	registerAlias := func(path, owner string) error {
		if previous, duplicate := paths.get(path); duplicate {
			return fmt.Errorf(
				"vibedb: SQL catalog storage %q aliases %s storage %q",
				previous, owner, filepath.Base(path),
			)
		}
		paths.set(path, owner)
		return nil
	}
	if apply := d.catalog.ReplicatedApply; apply != nil {
		if err := registerAlias(d.replicatedApplyPath(apply), "replicated apply"); err != nil {
			return nil, err
		}
		if err := registerAlias(d.replicatedCapturePath(apply), "replicated capture"); err != nil {
			return nil, err
		}
	}
	if reserved := d.catalog.ReplicatedChildApply; reserved != nil {
		if d.catalog.ReplicatedApply != nil {
			return nil, ErrReplicatedApplyMismatch
		}
		if err := reserved.validate(d.catalog.ReplicatedShardStore); err != nil {
			return nil, err
		}
		if err := registerAlias(d.replicatedApplyPath(reserved), "reserved replicated apply"); err != nil {
			return nil, err
		}
		if err := registerAlias(d.replicatedCapturePath(reserved), "reserved replicated capture"); err != nil {
			return nil, err
		}
	}
	for name, meta := range d.catalog.Views.all {
		if err := validateCatalogViewMeta(name, meta); err != nil {
			return nil, err
		}
		if _, exists := d.tables.find(name); exists {
			return nil, fmt.Errorf(
				"vibedb: SQL catalog relation %q is both a table and a view",
				name,
			)
		}
	}
	if err := d.validateViewCatalog(); err != nil {
		return nil, err
	}
	if err := d.loadSequenceCatalog(); err != nil {
		return nil, err
	}
	d.publishSequencesLocked()
	if err := d.validatePropertyGraphCatalog(); err != nil {
		return nil, err
	}
	if err := d.loadRBACCatalogLocked(); err != nil {
		return nil, err
	}
	// We already own the catalog. A crashed Linux io_uring process can
	// leave table descriptors registered briefly after waitpid. Share one
	// deadline across all tables and never retry recovery or steal a lease.
	admission := shardPolicy.openOptions
	if shardPolicy.mode == shardStoreOpenGeneric && admission.WriterLockContext == nil {
		admission.WriterLockContext = shardPolicy.localOpenContext
		if admission.WriterLockContext == nil {
			admission.WriterLockContext = context.Background()
		}
		admission.WriterLockDeadline = time.Now().Add(time.Second)
	}
	if err := d.openCatalogTablesWithTransactionsLocked(admission); err != nil {
		return nil, err
	}
	if err := d.recoverStagedCommitLocked(); err != nil {
		return nil, err
	}
	if err := removeStaleTxSpills(d.path); err != nil {
		return nil, fmt.Errorf("vibedb: remove stale transaction spill files: %w", err)
	}
	if err := addReplicatedSchemaStageProtection(d.dataDir, &paths); err != nil {
		return nil, fmt.Errorf("vibedb: recover prepared schema target: %w", err)
	}
	// Namespace cleanup follows complete transaction membership validation and
	// recovery. Before that proof, a catalog-omitted path may still be an
	// unretired decision participant and must not be deleted as an orphan.
	if err := d.recoverOrphanedTableStorage(&paths); err != nil {
		return nil, err
	}
	if d.catalog.ReplicatedShardStore != nil {
		if err := d.validateReplicatedCatalog(); err != nil {
			return nil, fmt.Errorf("vibedb: open replicated SQL catalog: %w", err)
		}
		// Bind publishes the complete catalog identity before it mints the
		// transaction marker. An exact settlement open is the only reopen path
		// allowed to finish that interrupted bind; every ordinary replicated open
		// must continue to reject an absent marker. EnsureMinted retains the same
		// pinned-directory and complete-catalog proofs as qualification before it
		// creates the marker.
		var markerErr error
		if shardPolicy.mode == shardStoreOpenReplicatedSettlement {
			markerErr = d.txnLog.EnsureMinted()
		} else {
			markerErr = d.txnLog.QualifyMinted()
		}
		if markerErr != nil {
			return nil, fmt.Errorf(
				"vibedb: qualify replicated transaction marker: %w", markerErr,
			)
		}
	}
	if d.catalogWritePending {
		if _, err := d.persistCatalogLocked(); err != nil {
			return nil, fmt.Errorf(
				"vibedb: persist recovered SQL table identity: %w", err,
			)
		}
	}
	if _, err := d.extensionManagerLocked(); err != nil {
		return nil, err
	}
	if _, err := d.wasmFuncRegistryLocked(); err != nil {
		return nil, err
	}
	if _, err := d.hnswRegistryLocked(); err != nil {
		return nil, err
	}
	if err := d.initSidecarRegistriesLocked(); err != nil {
		return nil, err
	}
	// Publish the first immutable in-process layout only after catalog recovery,
	// durable opens, and any index-mirror repair have all completed.

	if err := d.jobs.Recover(context.Background()); err != nil {
		return nil, fmt.Errorf("recover schema jobs: %w", err)
	}
	d.advanceLayoutEpochLocked()
	opened = true
	return d, nil
}
