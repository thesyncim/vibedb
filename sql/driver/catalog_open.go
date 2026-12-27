package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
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
		catalog: catalogFile{Version: catalogVersion, Tables: make(map[string]*tableMeta)},
		tables:  make(map[string]*table), syncDir: syncDir,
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
	d.catalog.Views = make(map[string]*viewMeta)
	d.catalog.PropertyGraphs = make(map[string]*propertyGraphMeta)
	d.propertyGraphs = make(map[string]*propertyGraph)
	d.catalog.Sequences = make(map[string]*sequenceMeta)
	opened := false
	defer func() {
		if !opened {
			// A failed open has no caller that can retry cleanup. Completed
			// teardown releases the catalog writer immediately; a retryable
			// collection phase is transferred to the process retirement registry
			// so this stack frame never becomes its last owner.
			_ = d.closeTerminal()
			if !d.closeCompleted() {
				retainTerminalDatabase(d)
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
		if _, err := migrateCatalogFormatOnOpen(&d.catalog); err != nil {
			return nil, fmt.Errorf("vibedb: SQL catalog %s: %w", absolute, err)
		}
		if d.catalog.Views == nil {
			d.catalog.Views = make(map[string]*viewMeta)
		}
		if d.catalog.PropertyGraphs == nil {
			d.catalog.PropertyGraphs = make(map[string]*propertyGraphMeta)
		}
		if d.catalog.Sequences == nil {
			d.catalog.Sequences = make(map[string]*sequenceMeta)
		}
	}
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
			!replicatedApplyMetaMatchesOptions(
				d.catalog.ReplicatedApply,
				*d.catalog.ReplicatedShardStore,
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
	if err := checkCatalogTableCount(len(d.catalog.Tables)); err != nil {
		return nil, err
	}
	if err := checkCatalogViewCount(len(d.catalog.Views)); err != nil {
		return nil, err
	}
	var paths protectedStoragePaths
	paths.reserve(len(d.catalog.Tables))
	for name, meta := range d.catalog.Tables {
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
		schema, schemaErr := compileSchemaMeta(meta.Schema)
		if schemaErr != nil {
			return nil, fmt.Errorf("vibedb: SQL catalog table %q schema: %w", name, schemaErr)
		}
		for _, pkPtr := range tableMetaPrimaryKeys(meta) {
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
		if optionsErr := durable.ValidateOptions(durableOptions(t)); optionsErr != nil {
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
		d.tables[name] = t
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
		if err := validateReplicatedApplyMeta(reserved, d.catalog.ReplicatedShardStore); err != nil {
			return nil, err
		}
		if err := registerAlias(d.replicatedApplyPath(reserved), "reserved replicated apply"); err != nil {
			return nil, err
		}
		if err := registerAlias(d.replicatedCapturePath(reserved), "reserved replicated capture"); err != nil {
			return nil, err
		}
	}
	for name, meta := range d.catalog.Views {
		if err := validateCatalogViewMeta(name, meta); err != nil {
			return nil, err
		}
		if _, exists := d.tables[name]; exists {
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
		if err := validateOpenedReplicatedCatalog(d); err != nil {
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

// recoverVisibleNamespace re-establishes every namespace fence that a prior
// process may have lost after publishing a rename but before a terminal close.
// Pending-fence flags are necessarily in-memory, so a reopen cannot know which
// one failed. Fencing both possible directories is the bounded recovery record:
// the catalog parent first, then the table directory before any visible table
// file is opened.
func (d *database) recoverVisibleNamespace() error {
	parent := filepath.Dir(d.path)
	if err := d.directorySync(parent); err != nil {
		return fmt.Errorf(
			"%w: recover SQL catalog namespace fence: %w",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	info, err := os.Stat(d.dataDir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("vibedb: inspect SQL table directory: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf(
			"vibedb: SQL table path %s is not a directory",
			d.dataDir,
		)
	}
	if err := d.directorySync(d.dataDir); err != nil {
		return fmt.Errorf(
			"%w: recover SQL table namespace fence: %w",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	return nil
}

type protectedStoragePath struct {
	path string
	name string
}

type protectedStoragePaths struct {
	idx     bytemap.Table[uint32]
	entries []protectedStoragePath
}

func (p *protectedStoragePaths) reserve(n int) {
	if n <= 0 {
		return
	}
	p.idx.Reserve(n)
	if cap(p.entries) < n {
		p.entries = make([]protectedStoragePath, 0, n)
	}
}

func (p *protectedStoragePaths) get(path string) (string, bool) {
	idx, ok := p.idx.GetString(path)
	if !ok || int(idx) >= len(p.entries) {
		return "", false
	}
	return p.entries[idx].name, true
}

func (p *protectedStoragePaths) set(path, name string) {
	if idx, ok := p.idx.GetString(path); ok && int(idx) < len(p.entries) {
		p.entries[idx].name = name
		return
	}
	p.idx.PutString(path, uint32(len(p.entries)))
	p.entries = append(p.entries, protectedStoragePath{path: path, name: name})
}

type catalogTableOpen struct {
	name        string
	table       *table
	file        *os.File
	apply       bool
	capture     bool
	distributed bool
	// relation is 1 + the relation-directory index of an added relation.
	relation int
}

func (d *database) openCatalogTablesWithTransactionsLocked(openOptions ReplicatedOpenOptions) error {
	requests := make([]durable.TransactionTableOpen, 0, len(d.tables)+3)
	opened := make([]catalogTableOpen, 0, len(d.tables)+3)
	abortFiles := func(cause error) error {
		for i := range opened {
			cause = errors.Join(cause, opened[i].file.Close())
		}
		return cause
	}
	if path := d.distributedTransactionStatePath(); path != "" {
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err == nil {
			opened = append(opened, catalogTableOpen{file: file, distributed: true})
			requests = append(requests, durable.TransactionTableOpen{
				File: file, Options: distributedTransactionStateOptions(),
			})
		} else if !os.IsNotExist(err) {
			return abortFiles(err)
		}
	}
	if meta := d.catalog.ReplicatedApply; meta != nil {
		path := d.replicatedApplyPath(meta)
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if os.IsNotExist(err) {
			return fmt.Errorf(
				"%w: hidden table %s is missing",
				ErrReplicatedApplyMismatch, path,
			)
		}
		if err != nil {
			return err
		}
		opened = append(opened, catalogTableOpen{file: file, apply: true})
		requests = append(requests, durable.TransactionTableOpen{
			File: file, Options: replicatedApplyDurableOptions(meta.SystemLimits),
		})
		capturePath := d.replicatedCapturePath(meta)
		hasSidecar, hasCaptureMember, sidecarErr := durable.CheckpointGroupHasMember(
			d.dataDir, driverTransitionCaptureTableName,
		)
		captureFile, captureErr := os.OpenFile(capturePath, os.O_RDWR, 0)
		if os.IsNotExist(captureErr) {
			if sidecarErr == nil && hasSidecar && hasCaptureMember {
				return abortFiles(fmt.Errorf(
					"%w: hidden capture table %s is missing",
					ErrReplicatedApplyMismatch, capturePath,
				))
			}
		} else if captureErr != nil {
			return abortFiles(captureErr)
		} else if sidecarErr == nil && hasSidecar && !hasCaptureMember {
			// A crash between publishing a lazily created capture file and
			// atomically adding it to the checkpoint sidecar leaves an empty
			// generation-1 residue outside the group. Clean only that exact
			// residue; fail closed on any non-empty or modified file.
			report, verifyErr := durable.Verify(captureFile)
			closeErr := captureFile.Close()
			if verifyErr != nil || closeErr != nil || len(report.Findings) != 0 ||
				report.Documents != 0 || report.Generation != 1 {
				return abortFiles(errors.Join(
					fmt.Errorf("%w: unattached hidden capture table %s", ErrReplicatedApplyMismatch, capturePath),
					verifyErr, closeErr,
				))
			}
			if rmErr := os.Remove(capturePath); rmErr != nil && !os.IsNotExist(rmErr) {
				return abortFiles(rmErr)
			}
			if rmErr := os.Remove(durable.RecoveryJournalPath(capturePath)); rmErr != nil && !os.IsNotExist(rmErr) {
				return abortFiles(rmErr)
			}
			if syncErr := d.directorySync(d.dataDir); syncErr != nil {
				return abortFiles(syncErr)
			}
		} else {
			opened = append(opened, catalogTableOpen{file: captureFile, capture: true})
			requests = append(requests, durable.TransactionTableOpen{
				File: captureFile, Options: replicatedCaptureDurableOptions(meta.CaptureLimits),
			})
		}
		// Open exactly the added relations the durable membership names. An
		// entry it does not name belongs to a step past the recovered cut:
		// the step re-applies and creates the member again, and the group
		// settles any file its interrupted first attempt left behind.
		directory, err := readReplicatedRelationDirectory(d.dataDir)
		if err != nil {
			return abortFiles(err)
		}
		d.replicatedRelationDirectory = directory
		names := make([]string, len(directory))
		for i := range directory {
			names[i] = directory[i].Name
		}
		var named []bool
		if len(names) != 0 {
			if _, named, err = durable.CheckpointGroupNamesMembers(d.dataDir, names); err != nil {
				return abortFiles(err)
			}
		}
		for i := range directory {
			entry := &directory[i]
			if i >= len(named) || !named[i] {
				continue
			}
			file, err := os.OpenFile(d.replicatedRelationPath(entry.Storage), os.O_RDWR, 0)
			if err != nil {
				return abortFiles(fmt.Errorf("%w: added relation %q storage: %w",
					ErrReplicatedApplyMismatch, entry.Name, err))
			}
			opened = append(opened, catalogTableOpen{file: file, relation: i + 1})
			requests = append(requests, durable.TransactionTableOpen{
				File: file, Options: entry.durableOptions(),
			})
		}
	}
	names := make([]string, 0, len(d.tables))
	for name := range d.tables {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		t := d.tables[name]
		path := d.tablePathForMeta(t.meta)
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if os.IsNotExist(err) {
			if t.meta.Materialized {
				return abortFiles(fmt.Errorf(
					"vibedb: materialized SQL table %q is missing its data file",
					name,
				))
			}
			continue
		}
		if err != nil {
			return abortFiles(err)
		}
		options := durableOptions(t)
		// The durable page catalog is authoritative after an interrupted online
		// index publication. Nil rehydrates that complete durable definition.
		options.Indexes = nil
		opened = append(opened, catalogTableOpen{
			name: name, table: t, file: file,
		})
		requests = append(requests, durable.TransactionTableOpen{
			File: file, Options: options,
		})
	}
	for i := range requests {
		requests[i].Options.OpenWriterLockContext = openOptions.WriterLockContext
		requests[i].Options.OpenWriterLockDeadline = openOptions.WriterLockDeadline
	}
	txnOptions := durable.TxnLogOptions{}
	if replicated := d.catalog.ReplicatedShardStore; replicated != nil {
		txnOptions = durable.TxnLogOptions{
			Capacity:       replicated.Sidecars.TransactionMarkerBytes,
			SealedCapacity: true, PortableCapacity: true,
		}
	}
	var retention startupRetention
	defer retention.release()
	if d.catalog.ReplicatedApply == nil && d.catalog.ReplicatedShardStore == nil && len(requests) > 0 {
		retention.dir = d.dataDir
		match := retention.matches
		for i := range requests {
			if opened[i].table != nil {
				requests[i].RetainJournal = match
			}
		}
	}
	var collections []*durable.Table
	var txnLog *durable.TxnLog
	var checkpointGroup *durable.CheckpointGroup
	var err error
	if d.catalog.ReplicatedApply != nil {
		groupNames := make([]string, len(opened))
		for i, entry := range opened {
			switch {
			case entry.apply:
				groupNames[i] = driverSystemTableName
			case entry.capture:
				groupNames[i] = driverTransitionCaptureTableName
			case entry.relation != 0:
				groupNames[i] = d.replicatedRelationDirectory[entry.relation-1].Name
			case entry.name != "":
				groupNames[i] = entry.name
			default:
				return abortFiles(fmt.Errorf(
					"%w: unsupported checkpoint-group participant",
					ErrReplicatedApplyMismatch,
				))
			}
		}
		replicatedCheckpointOpts := durable.CheckpointGroupOptions{
			CheckpointEvery:       replicatedCheckpointEvery,
			BufferedJournalWrites: true,
			OverlaySlotGeometry:   true,
		}
		if len(d.schemaTransition) != 0 && !d.schemaMembershipSelected {
			collections, txnLog, checkpointGroup, err =
				durable.OpenTablesWithCheckpointMembershipTransition(
					d.dataDir, txnOptions, requests, groupNames,
					d.schemaMembership, d.schemaCheckpointAuthority,
					durable.CheckpointGroupOptions{},
				)
		} else if d.replicatedSnapshotRecovery {
			collections, txnLog, checkpointGroup, err =
				durable.OpenTablesWithSnapshotCheckpointGroup(
					d.dataDir, txnOptions, requests, groupNames,
					driverSystemTableName,
					replicatedCheckpointOpts,
				)
			if errors.Is(err, durable.ErrCheckpointGroupSeedChanged) {
				err = errors.Join(ErrReplicatedSnapshotStageProof, err)
			}
		} else if d.replicatedSeedRecovery {
			collections, txnLog, checkpointGroup, err =
				durable.OpenTablesWithSeededCheckpointGroup(
					d.dataDir, txnOptions, requests, groupNames,
					driverSystemTableName,
					replicatedCheckpointOpts,
				)
		} else {
			collections, txnLog, checkpointGroup, err =
				durable.OpenTablesWithCheckpointGroup(
					d.dataDir, txnOptions, requests, groupNames,
					replicatedCheckpointOpts,
				)
		}
		if errors.Is(err, durable.ErrCheckpointGroupMissing) {
			d.replicatedSeedPending = d.replicatedSeedRecovery
			collections, txnLog, err = durable.OpenTablesWithTransactions(
				d.dataDir, txnOptions, requests,
			)
		}
	} else {
		collections, txnLog, err = durable.OpenTablesWithTransactions(
			d.dataDir, txnOptions, requests,
		)
	}
	if err != nil {
		return abortFiles(err)
	}
	// Transfer every successful batch-open resource before the first fallible
	// profile or catalog-mirror validation. Failed-open teardown then owns the
	// complete set and cannot leak a later table or the transaction log.
	var recoveredImage bool
	for i := range opened {
		entry := opened[i]
		collection := collections[i]
		if entry.distributed {
			d.distributedTxnFile = entry.file
			d.distributedTxnTable = collection
			continue
		}
		if entry.apply {
			d.replicatedApplyFile = entry.file
			d.replicatedApplyTable = collection
			continue
		}
		if entry.capture {
			d.replicatedCaptureFile = entry.file
			d.replicatedCaptureTable = collection
			continue
		}
		if entry.relation != 0 {
			d.replicatedRelations = append(d.replicatedRelations, replicatedOpenRelation{
				entry: d.replicatedRelationDirectory[entry.relation-1], file: entry.file, table: collection,
			})
			continue
		}
		entry.table.file = entry.file
		entry.table.collection = collection
		attachSQLTypedTupleSchema(entry.table)
		// After a crash the publisher may reconnect after ordinary SQL
		// writers. Preserve the journal path for recovered columnar redo.
		if checkpointGroup == nil && d.catalog.ReplicatedShardStore == nil {
			recoveredImage = recoveredImage || collection.CanRecoverFold()
			if entry.table.isColumnar() && (collection.HasRecoveredImage() || collection.LiveReplayWindow()) {
				entry.table.columnarCursors.Or(keepColumnarRedo)
			}
		}
	}
	if recoveredImage && retention.dir != "" {
		retention.preservePublisherWindows(opened)
	}
	d.txnLog = txnLog
	d.checkpointGroup = checkpointGroup
	if checkpointGroup != nil && checkpointGroup.SeedActivationPending() {
		d.replicatedSeedPending = true
	}
	for i := range opened {
		entry := opened[i]
		collection := collections[i]
		if entry.distributed {
			if err := validateDistributedTransactionStateTable(collection); err != nil {
				return err
			}
			continue
		}
		if entry.apply {
			if err := validateReplicatedApplyTable(
				collection, d.catalog.ReplicatedApply.SystemLimits,
				d.catalog.ReplicatedApply.Sidecars,
			); err != nil {
				return err
			}
			continue
		}
		if entry.capture {
			options := replicatedCaptureDurableOptions(d.catalog.ReplicatedApply.CaptureLimits)
			if collection == nil || !collection.HasOpaqueValues() ||
				!collection.HasSynchronousDurability() || !collection.SupportsUpdate() ||
				collection.MaxKeyBytes() != options.MaxKeyBytes ||
				collection.MaxDocumentBytes() != options.MaxDocumentBytes ||
				collection.MaxBatchDocuments() != options.MaxBatchDocuments ||
				collection.MaxBatchBytes() != options.MaxBatchBytes {
				return ErrReplicatedApplyMismatch
			}
			continue
		}
		if d.catalog.ReplicatedShardStore != nil {
			continue
		}
		if !entry.table.meta.Materialized {
			entry.table.meta.Materialized = true
			d.catalogWritePending = true
		}
		changed, syncErr := syncTableIndexMeta(entry.table)
		if syncErr != nil {
			return fmt.Errorf(
				"vibedb: read durable table %q index catalog: %w",
				entry.name, syncErr,
			)
		}
		if changed {
			d.catalogWritePending = true
		}
	}
	return nil
}

func readCatalogFile(path string) ([]byte, bool, error) {
	return readCatalogWithJobs(path, nil)
}
func readCatalogWithJobs(path string, journal *dbjob.FileStore) ([]byte, bool, error) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, false, err
	}
	if info.Size() > maxCatalogBytes {
		_ = file.Close()
		return nil, false, fmt.Errorf(
			"%w: %s is %d bytes, maximum is %d",
			ErrCatalogTooLarge, path, info.Size(), maxCatalogBytes,
		)
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxCatalogBytes+1))
	closeErr := file.Close()
	if readErr != nil {
		return nil, false, readErr
	}
	if closeErr != nil {
		return nil, false, closeErr
	}
	if len(raw) > maxCatalogBytes {
		return nil, false, fmt.Errorf(
			"%w: %s grew beyond %d bytes while it was read",
			ErrCatalogTooLarge, path, maxCatalogBytes,
		)
	}
	payload, frame, err := splitCatalogCommit(raw)
	if err == nil && journal != nil {
		err = journal.RestoreCatalog(frame)
	}
	if err != nil {
		return nil, false, fmt.Errorf("vibedb: read SQL catalog %s: %w", path, err)
	}
	return payload, true, nil
}

// canonicalCatalogPath gives the catalog, writer lock, and table directory one
// filesystem identity. An existing catalog is resolved through every symlink;
// a new catalog resolves its already-existing parent before the three sibling
// paths are derived. Silently creating missing ancestors would make CREATE
// TABLE acknowledge data whose ancestor directory entries were never fenced,
// and a lexical path through a symlink would permit a second lock beside the
// same real catalog.
func canonicalCatalogPath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if _, err := os.Lstat(absolute); err == nil {
		resolved, resolveErr := filepath.EvalSymlinks(absolute)
		if resolveErr != nil {
			return "", fmt.Errorf(
				"vibedb: resolve SQL catalog path %s: %w",
				absolute, resolveErr,
			)
		}
		return resolved, nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	parent := filepath.Dir(absolute)
	resolvedParent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return "", fmt.Errorf(
			"vibedb: SQL catalog parent directory must already exist: %w",
			err,
		)
	}
	info, err := os.Stat(resolvedParent)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf(
			"vibedb: SQL catalog parent %s is not a directory",
			resolvedParent,
		)
	}
	return filepath.Join(resolvedParent, filepath.Base(absolute)), nil
}
