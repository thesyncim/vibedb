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

	"github.com/thesyncim/vibedb/pkg/dbjob"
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
	if openSeam := currentClusterOpenSeam(); openSeam != nil && shardPolicy.rawPolicy != nil {
		if err := openSeam.LockWriter(shardPolicy.rawPolicy.OpenOptions, lockFile); err != nil {
			_ = lockFile.Close()
			return nil, fmt.Errorf("vibedb: lock SQL catalog %s: %w", absolute, err)
		}
	} else if err := lockReplicatedWriter(shardPolicy.openOptions, lockFile); err != nil {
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
		txnLimits: defaultDriverTxnLimits(),
	}
	seedRecovery := shardPolicy.mode == shardStoreOpenReplicatedChildStageResume || shardPolicy.mode == shardStoreOpenReplicatedSnapshotTarget
	if seedRecovery ||
		shardPolicy.mode == shardStoreOpenReplicatedSnapshotTarget ||
		len(shardPolicy.schemaTransition) != 0 ||
		shardPolicy.schemaMembershipSelected ||
		shardPolicy.schemaMembership != (durable.CheckpointMembershipWitness{}) ||
		shardPolicy.schemaCheckpointAuthority != ([32]byte{}) ||
		shardPolicy.schemaAuthorization != ([32]byte{}) ||
		shardPolicy.schemaCatalogCAS != ([32]byte{}) ||
		shardPolicy.schemaSourceRecovery != nil {
		d.setReplicatedSeedRecovery(seedRecovery)
		d.setReplicatedSeedPending(seedRecovery)
		d.setReplicatedSnapshotRecovery(shardPolicy.mode == shardStoreOpenReplicatedSnapshotTarget)
		d.setSchemaTransition(bytes.Clone(shardPolicy.schemaTransition))
		d.setSchemaMembershipSelected(shardPolicy.schemaMembershipSelected)
		d.setSchemaMembership(shardPolicy.schemaMembership)
		d.setSchemaCheckpointAuthority(shardPolicy.schemaCheckpointAuthority)
		d.setSchemaAuthorization(shardPolicy.schemaAuthorization)
		d.setSchemaCatalogCAS(shardPolicy.schemaCatalogCAS)
		if shardPolicy.schemaSourceRecovery != nil {
			d.setSchemaSourceRecovery(shardPolicy.schemaSourceRecovery)
		}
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
	var (
		initializeIdentity *ShardStoreIdentity
		initializeRaw      []byte
	)
	if openSeam := currentClusterOpenSeam(); openSeam != nil {
		policy := OpenPolicy{Mode: shardPolicy.mode}
		if shardPolicy.rawPolicy != nil {
			policy = *shardPolicy.rawPolicy
		}
		initializeRaw, err = openSeam.VerifyOpenPolicy(absolute, d.dataDir, d.catalog.catalogHost(), exists, policy)
		if err != nil {
			return nil, err
		}
	} else {
		initializeIdentity, err = verifyShardStoreOpenPolicy(absolute, d.dataDir, &d.catalog, exists, shardPolicy)
		if err != nil {
			return nil, err
		}
	}
	if len(initializeRaw) != 0 || initializeIdentity != nil {
		if len(initializeRaw) != 0 {
			d.catalog.setClusterExtensionRaw(clusterExtShardStore, initializeRaw)
		} else {
			d.catalog.setShardStore(initializeIdentity)
		}
		d.catalogWritePending = true
		var published bool
		if shardPolicy.persistIdentity != nil {
			published, err = shardPolicy.persistIdentity(d)
		} else {
			published, err = d.persistCatalogLocked()
		}
		if err != nil {
			if !published {
				d.catalog.setClusterExtensionRaw(clusterExtShardStore, nil)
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
	if err := d.loadCatalogTableMetasLocked(&paths); err != nil {
		return nil, err
	}
	if err := d.registerReplicatedCatalogAliases(&paths); err != nil {
		return nil, err
	}
	if err := d.finalizeOpenDatabaseLocked(shardPolicy, &paths); err != nil {
		return nil, err
	}
	opened = true
	return d, nil
}

func verifyShardStoreOpenPolicy(
	absolute, dataDir string,
	catalog *catalogFile,
	exists bool,
	shardPolicy shardStoreOpenPolicy,
) (*ShardStoreIdentity, error) {
	shardStore := catalog.getShardStore()
	replicatedShardStore := catalog.getReplicatedShardStore()
	replicatedApply := catalog.getReplicatedApply()
	replicatedChildApply := catalog.getReplicatedChildApply()
	ssErr := func(op string, expected ShardStoreBinding, actual ShardStoreIdentity, cause error) error {
		return &ShardStoreError{Op: op, Path: absolute, Expected: expected, Actual: actual, Err: cause}
	}
	switch shardPolicy.mode {
	case shardStoreOpenGeneric:
		if shardStore != nil {
			return nil, ssErr("open generic catalog", ShardStoreBinding{}, *shardStore, ErrShardStoreIdentityMismatch)
		}
	case shardStoreOpenInitialize:
		if shardPolicy.expectedIdentity != (ShardStoreIdentity{}) &&
			(shardPolicy.expectedIdentity.Binding() != shardPolicy.expected ||
				validateShardStoreIdentity(shardPolicy.expectedIdentity) != nil) {
			return nil, ErrShardStoreIdentityMismatch
		}
		if replicatedShardStore != nil {
			return nil, fmt.Errorf("vibedb: initialize local shard store %s: %w", absolute, ErrDirectWriteFenced)
		}
		if shardStore != nil &&
			(shardStore.Binding() != shardPolicy.expected ||
				shardPolicy.expectedIdentity != (ShardStoreIdentity{}) && *shardStore != shardPolicy.expectedIdentity) {
			return nil, ssErr("initialize", shardPolicy.expected, *shardStore, ErrShardStoreIdentityMismatch)
		}
		if shardStore == nil {
			if exists {
				return nil, ssErr("initialize existing unbound catalog", shardPolicy.expected, ShardStoreIdentity{}, ErrShardStoreIdentityMismatch)
			}
			if _, statErr := os.Lstat(dataDir); statErr == nil {
				return nil, ssErr("initialize existing unbound storage root", shardPolicy.expected, ShardStoreIdentity{}, ErrShardStoreIdentityMismatch)
			} else if !os.IsNotExist(statErr) {
				return nil, statErr
			}
			identity := shardPolicy.expectedIdentity
			if identity == (ShardStoreIdentity{}) {
				var identityErr error
				if identity, identityErr = randomShardStoreIdentity(shardPolicy.expected); identityErr != nil {
					return nil, identityErr
				}
			}
			return &identity, nil
		}
	case shardStoreOpenExisting:
		if !exists || shardStore == nil {
			return nil, ssErr("open", shardPolicy.expected, ShardStoreIdentity{}, ErrShardStoreUnbound)
		}
		if replicatedShardStore != nil {
			return nil, fmt.Errorf("vibedb: open local shard store %s: %w", absolute, ErrDirectWriteFenced)
		}
		if shardStore.Binding() != shardPolicy.expected {
			return nil, ssErr("open", shardPolicy.expected, *shardStore, ErrShardStoreIdentityMismatch)
		}
	case shardStoreOpenReplicatedExisting:
		if !exists || replicatedShardStore == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreUnbound, absolute)
		}
		if !replicatedShardStore.Equal(shardPolicy.expectedReplicated) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreIdentityMismatch, absolute)
		}
		if replicatedApply != nil {
			return nil, fmt.Errorf("%w: activated root requires exact replicated apply identity", ErrReplicatedApplyMismatch)
		}
	case shardStoreOpenReplicatedSettlement:
		if !exists || replicatedShardStore == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreUnbound, absolute)
		}
		if actual := replicatedShardStore; actual.Binding != shardPolicy.expectedReplicated.Binding ||
			actual.LogID != shardPolicy.expectedReplicatedLogID ||
			actual.UserTable != shardPolicy.expectedReplicatedUserTable ||
			actual.Sidecars != shardPolicy.expectedReplicated.Sidecars {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreIdentityMismatch, absolute)
		}
		if replicatedApply != nil {
			return nil, fmt.Errorf("%w: activated root requires replicated apply settlement", ErrReplicatedApplyMismatch)
		}
	case shardStoreOpenReplicatedApplyExisting, shardStoreOpenReplicatedSchemaTransition:
		if !exists || replicatedShardStore == nil || replicatedApply == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		if !replicatedShardStore.Equal(shardPolicy.expectedReplicated) ||
			!replicatedApply.identity().Equal(shardPolicy.expectedReplicatedApply) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyMismatch, absolute)
		}
	case shardStoreOpenReplicatedSnapshotTarget:
		if !exists || replicatedShardStore == nil || !replicatedShardStore.Equal(shardPolicy.expectedReplicated) {
			return nil, ErrReplicatedShardStoreIdentityMismatch
		}
		retained := replicatedChildApply
		if replicatedApply != nil {
			retained = replicatedApply
		}
		if retained == nil || !retained.identity().Equal(shardPolicy.expectedReplicatedApply) {
			return nil, ErrReplicatedApplyMismatch
		}
	case shardStoreOpenReplicatedApplySettlement, shardStoreOpenReplicatedChildStageResume:
		if !exists || replicatedShardStore == nil || replicatedApply == nil {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		if !replicatedShardStore.Equal(shardPolicy.expectedReplicated) ||
			!replicatedApply.matchesOptions(*replicatedShardStore, shardPolicy.expectedReplicatedOptions) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyMismatch, absolute)
		}
	default:
		return nil, errors.New("vibedb: invalid shard store open policy")
	}
	return nil, nil
}

func (d *database) loadCatalogTableMetasLocked(paths *protectedStoragePaths) error {
	for name, meta := range d.catalog.Tables.all {
		if nameErr := validateCatalogTableName(name); nameErr != nil {
			return fmt.Errorf(
				"vibedb: SQL catalog table name %q: %w", name, nameErr)
		}
		if meta == nil {
			return fmt.Errorf("vibedb: SQL catalog table %q has null metadata", name)
		}
		if storageErr := validateStorageIdentity(meta.Storage); storageErr != nil {
			return fmt.Errorf(
				"vibedb: SQL catalog table %q storage identity: %w",
				name, storageErr,
			)
		}
		primary, primaryErr := vibejson.CompilePointer(meta.PrimaryKey)
		if primaryErr != nil || len(primary.Tokens) == 0 {
			if primaryErr == nil {
				primaryErr = errors.New("the primary-key path is empty")
			}
			return fmt.Errorf(
				"vibedb: SQL catalog table %q primary key %q: %w",
				name, meta.PrimaryKey, primaryErr)
		}
		var primaries []vibejson.CompiledPointer
		if len(meta.PrimaryKeys) > 1 {
			primaries = make([]vibejson.CompiledPointer, len(meta.PrimaryKeys))
			for i, pkPtr := range meta.PrimaryKeys {
				cp, cpErr := vibejson.CompilePointer(pkPtr)
				if cpErr != nil || len(cp.Tokens) == 0 {
					return fmt.Errorf("vibedb: SQL catalog table %q primary key %q: %v", name, pkPtr, cpErr)
				}
				primaries[i] = cp
			}
		}
		schema, schemaErr := meta.Schema.compile()
		if schemaErr != nil {
			return fmt.Errorf("vibedb: SQL catalog table %q schema: %w", name, schemaErr)
		}
		for _, pkPtr := range meta.primaryKeyPaths() {
			if schemaErr := validatePrimarySchema(pkPtr, schema); schemaErr != nil {
				return fmt.Errorf(
					"vibedb: SQL catalog table %q primary key: %w",
					name, schemaErr)
			}
		}
		for _, index := range meta.Indexes {
			if _, indexErr := store.CompileExactIndex(store.IndexDefinition{
				Name: index.Name, Paths: index.Paths,
			}); indexErr != nil {
				return fmt.Errorf("vibedb: SQL catalog table %q index %q: %w", name, index.Name, indexErr)
			}
		}
		t := &table{meta: meta, schema: schema, primary: primary, primaries: primaries}
		if colErr := t.initColumnarLayout(); colErr != nil {
			return fmt.Errorf("vibedb: SQL catalog table %q columnar layout: %w", name, colErr)
		}
		if optionsErr := durable.ValidateOptions(t.durableOptions()); optionsErr != nil {
			return fmt.Errorf(
				"vibedb: SQL catalog table %q durable definition: %w",
				name, optionsErr)
		}
		dataPath := d.tablePathForMeta(meta)
		if previous, duplicate := paths.get(dataPath); duplicate {
			return fmt.Errorf(
				"vibedb: SQL catalog tables %q and %q share storage identity %q",
				previous, name, filepath.Base(dataPath),
			)
		}
		paths.set(dataPath, name)
		d.tables.set(name, t)
	}
	return nil
}

func (d *database) registerReplicatedCatalogAliases(paths *protectedStoragePaths) error {
	rs := currentReplicatedStorageSeam()
	if rs == nil {
		return nil
	}
	registerPair := func(spec ReplicatedStorageSpec, prefix string) error {
		for _, pair := range [...]struct{ path, owner string }{
			{spec.ApplyPath, prefix + "apply"},
			{spec.CapturePath, prefix + "capture"},
		} {
			if pair.path == "" {
				continue
			}
			if previous, duplicate := paths.get(pair.path); duplicate {
				return fmt.Errorf("vibedb: SQL catalog storage %q aliases %s storage %q", previous, pair.owner, filepath.Base(pair.path))
			}
			paths.set(pair.path, pair.owner)
		}
		return nil
	}
	active, hasActive, err := rs.ActiveApplySpec(d.dataDir, d.catalog.catalogHost())
	if err != nil {
		return err
	}
	reserved, hasReserved, err := rs.ReservedApplySpec(d.dataDir, d.catalog.catalogHost())
	if err != nil {
		return err
	}
	if hasActive && hasReserved {
		return ErrReplicatedApplyMismatch
	}
	if hasActive {
		return registerPair(active, "replicated ")
	}
	if hasReserved {
		return registerPair(reserved, "reserved replicated ")
	}
	return nil
}

func (d *database) finalizeOpenDatabaseLocked(
	shardPolicy shardStoreOpenPolicy,
	paths *protectedStoragePaths,
) error {
	for name, meta := range d.catalog.Views.all {
		if err := validateCatalogViewMeta(name, meta); err != nil {
			return err
		}
		if _, exists := d.tables.find(name); exists {
			return fmt.Errorf(
				"vibedb: SQL catalog relation %q is both a table and a view",
				name,
			)
		}
	}
	if err := d.validateViewCatalog(); err != nil {
		return err
	}
	if err := d.loadSequenceCatalog(); err != nil {
		return err
	}
	d.publishSequencesLocked()
	if err := d.validatePropertyGraphCatalog(); err != nil {
		return err
	}
	if err := d.loadRBACCatalogLocked(); err != nil {
		return err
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
		return err
	}
	if err := d.recoverStagedCommitLocked(); err != nil {
		return err
	}
	if err := removeStaleTxSpills(d.path); err != nil {
		return fmt.Errorf("vibedb: remove stale transaction spill files: %w", err)
	}
	if rs := currentReplicatedStorageSeam(); rs != nil {
		if err := rs.AddSchemaStageProtection(d.dataDir, paths.set); err != nil {
			return fmt.Errorf("vibedb: recover prepared schema target: %w", err)
		}
	}
	// Namespace cleanup follows complete transaction membership validation and
	// recovery. Before that proof, a catalog-omitted path may still be an
	// unretired decision participant and must not be deleted as an orphan.
	if err := d.recoverOrphanedTableStorage(paths); err != nil {
		return err
	}
	if d.catalog.hasReplicatedShardStore() {
		if err := d.validateReplicatedCatalog(); err != nil {
			return fmt.Errorf("vibedb: open replicated SQL catalog: %w", err)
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
			return fmt.Errorf(
				"vibedb: qualify replicated transaction marker: %w", markerErr,
			)
		}
	}
	if d.catalogWritePending {
		if _, err := d.persistCatalogLocked(); err != nil {
			return fmt.Errorf(
				"vibedb: persist recovered SQL table identity: %w", err,
			)
		}
	}
	if _, err := d.extensionManagerLocked(); err != nil {
		return err
	}
	if _, err := d.functionRegistryLocked(); err != nil {
		return err
	}
	if _, err := d.hnswRegistryLocked(); err != nil {
		return err
	}
	if err := d.initSidecarRegistriesLocked(); err != nil {
		return err
	}
	// Publish the first immutable in-process layout only after catalog recovery,
	// durable opens, and any index-mirror repair have all completed.
	if err := d.jobs.Recover(context.Background()); err != nil {
		return fmt.Errorf("recover schema jobs: %w", err)
	}
	d.advanceLayoutEpochLocked()
	return nil
}

// CatalogTableFiles reads the SQL catalog at path, without opening the
// database or taking its lock, and returns each table's primary store file
// under path+".tables". Offline tools such as vibedb-verify use it to check
// every table the catalog names. found is false when no catalog exists at
// path.
func CatalogTableFiles(path string) (files map[string]string, found bool, err error) {
	raw, found, err := readCatalogFile(path)
	if err != nil || !found {
		return nil, found, err
	}
	if !utf8.Valid(raw) {
		return nil, true, fmt.Errorf("vibedb: read SQL catalog %s: catalog text is not valid UTF-8", path)
	}
	var catalog catalogFile
	if err := decodeCatalogJSON(raw, (*catalogFileVibe)(&catalog)); err != nil {
		return nil, true, fmt.Errorf("vibedb: read SQL catalog %s: %w", path, err)
	}
	if catalog.Version != catalogVersion || catalog.Tables == nil {
		return nil, true, fmt.Errorf("vibedb: unsupported SQL catalog version %d", catalog.Version)
	}
	dir := path + ".tables"
	files = make(map[string]string, catalog.Tables.len())
	for name, meta := range catalog.Tables.all {
		if meta == nil || meta.Storage == "" {
			return nil, true, fmt.Errorf("vibedb: SQL catalog %s: table %q has no storage identity", path, name)
		}
		if err := validateStorageIdentity(meta.Storage); err != nil {
			return nil, true, fmt.Errorf("vibedb: SQL catalog %s: table %q: %w", path, name, err)
		}
		files[name] = filepath.Join(dir, meta.Storage+".vjc")
	}
	return files, true, nil
}
