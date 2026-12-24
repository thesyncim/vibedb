package durable

import (
	"crypto/rand"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// checkpointGroupGenericOpenBeforeNamespaceHook is a package-test seam for the
// activation-to-generic-namespace admission race. Production leaves it nil.
var checkpointGroupGenericOpenBeforeNamespaceHook func()
var checkpointGroupGenericCreateBeforeNamespaceHook func()

// collectionOpenConfig threads the decision resolver into the shared open path.
// Standalone Open leaves every field zero.
type collectionOpenConfig struct {
	decisions *storeio.TxnDecisions
	// checkpointGroupRecovery is set only after the authenticated format-0
	// certificate has been opened and selected. Every ordinary opener rejects a
	// sibling certificate before journal replay or physical publication.
	checkpointGroupRecovery bool
	// checkpointGroupNamespaceHeld tells the shared generic open path that its
	// caller already holds checkpointGroupNamespaceLease.RLock across the whole
	// catalog recovery. It prevents a recursive read acquisition, which can
	// deadlock behind a queued activation writer. The post-LockWriter
	// certificate and descriptor-identity recheck still runs.
	checkpointGroupNamespaceHeld bool
	// deferJournalReplay leaves an already paired and scan-validated journal
	// unopened for mutation until a catalog-wide transaction preflight succeeds.
	// OpenDatabase owns the returned private table and runs phase two before
	// publishing the Database.
	deferJournalReplay bool
	// absentLog selects the L1/L3 resolver that returns ErrTransactionLogMissing
	// for every retained kind-4 lookup. Used when the database directory has
	// no txn.vtm. Mutually exclusive with a non-nil decisions pointer.
	absentLog bool
	// exactRoot is supplied only by the authenticated group-vector opener. It
	// is repaired into both mutable root slots before bootstrap discovers page
	// geometry or exposes allocator state, so ordinary root selection cannot
	// combine a member's ahead root with the selected group cut.
	exactRoot               *storeio.InlineSuperblock
	exactRootStoreID        [16]byte
	exactRecoveryFloor      uint64
	exactRecoveryMaxFileEnd uint64
	skipRecoveryJournal     bool
}

// Create initializes an empty durable table in file and fences its first
// root before returning.
func Create(file *os.File, options Options) (*Table, error) {
	return createTable(file, options)
}

func createTable(
	file *os.File, options Options,
) (*Table, error) {
	return createTableWithNamespace(file, options, false)
}

func createTableWithNamespace(
	file *os.File, options Options, checkpointGroupOwned bool,
) (*Table, error) {
	if file == nil {
		return nil, fmt.Errorf("vibedb: nil table file")
	}
	if !checkpointGroupOwned {
		if checkpointGroupGenericCreateBeforeNamespaceHook != nil {
			checkpointGroupGenericCreateBeforeNamespaceHook()
		}
		releaseNamespace, err := acquireCheckpointGroupGenericNamespace(file)
		if err != nil {
			return nil, err
		}
		defer releaseNamespace()
	}
	if err := storeio.LockWriter(file); err != nil {
		return nil, err
	}
	locked := true
	defer func() {
		if locked {
			_ = storeio.UnlockWriter(file)
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != 0 {
		return nil, ErrNotEmpty
	}
	normalized, share, grant, err := reserveResidentAndNormalize(options, Options.normalized)
	if err != nil {
		return nil, err
	}
	var storeID [16]byte
	if _, err := rand.Read(storeID[:]); err != nil {
		share.Release(grant)
		return nil, fmt.Errorf("vibedb: create table identity: %w", err)
	}
	// A freshly created store is ordered-primary from its first byte:
	// createInitialState publishes an empty primary graph, and the committer's
	// deferred-root checkpoint mode is selected for the buffered and journal-backed
	// synchronous lanes exactly as it is for an opened primary store.
	collection, err := newTableResources(
		file, normalized, storeID,
		normalized.Durability != DurabilityAsyncVisible,
	)
	if err != nil {
		share.Release(grant)
		return nil, err
	}
	collection.residentShare, collection.residentGrant = share, grant
	collection.registerResidentHolder()
	collection.writerLocked = true
	locked = false
	if err := collection.createInitialState(); err != nil {
		_ = collection.closeResources()
		return nil, err
	}
	if len(collection.options.tinIndexes) != 0 && file.Name() != "" {
		collection.setTinSidecarPath(tinSidecarPath(file.Name()))
	}
	if file.Name() != "" {
		collection.setAutoSidecarPath(autoSidecarPath(file.Name()))
	}
	return collection, nil
}

// Open performs bounded recovery from the selected state root and validates the
// ordered-primary graph. It rebuilds the resident router; an indexed table
// also derives live slots from the primary graph and opens the exact-index
// catalog and leaves. Other data pages enter the read cache on demand.
//
// Standalone Open passes a nil decision resolver into journal replay. An
// kind-4 conditional batch in the live journal window fails closed
// with ErrTableInDoubt: the file participates in a database transaction
// and must be opened through its complete database-directory recovery batch.
// The refusal is transient — a resolver-backed open folds and recycles every
// conditional record, including one whose generation the selected root covers.
func Open(file *os.File, options Options) (*Table, error) {
	return openTable(file, options, collectionOpenConfig{})
}

func openTable(
	file *os.File, options Options, cfg collectionOpenConfig,
) (*Table, error) {
	if file == nil {
		return nil, fmt.Errorf("vibedb: nil table file")
	}
	if !cfg.checkpointGroupRecovery && !cfg.checkpointGroupNamespaceHeld {
		if checkpointGroupGenericOpenBeforeNamespaceHook != nil {
			checkpointGroupGenericOpenBeforeNamespaceHook()
		}
	}
	var releaseNamespace func()
	if !cfg.checkpointGroupRecovery && !cfg.checkpointGroupNamespaceHeld {
		var err error
		releaseNamespace, err = acquireCheckpointGroupGenericNamespace(file)
		if err != nil {
			return nil, err
		}
		defer releaseNamespace()
	}
	if err := storeio.LockWriterUntil(file, options.OpenWriterLockContext, options.OpenWriterLockDeadline); err != nil {
		return nil, err
	}
	locked := true
	defer func() {
		if locked {
			_ = storeio.UnlockWriter(file)
		}
	}()
	if cfg.exactRoot != nil {
		if cfg.exactRootStoreID != ([16]byte{}) &&
			cfg.exactRoot.StoreID != cfg.exactRootStoreID {
			return nil, fmt.Errorf("%w: exact-root member identity", storeio.ErrRootVectorMember)
		}
		if cfg.exactRecoveryFloor == 0 ||
			cfg.exactRecoveryFloor > cfg.exactRoot.Generation ||
			cfg.exactRoot.State.MaxPageSize < cfg.exactRoot.PageSize ||
			cfg.exactRoot.State.MaxPageSize > storeio.MaxPhysicalPageSize {
			return nil, fmt.Errorf("%w: exact-root recovery bounds", storeio.ErrRootVectorMember)
		}
		exactScratch := make([]byte, int(cfg.exactRoot.State.MaxPageSize))
		if err := storeio.ValidateInlineSuperblockForRecovery(
			file, *cfg.exactRoot, exactScratch,
		); err != nil {
			return nil, fmt.Errorf("%w: exact-root file identity: %w", storeio.ErrRootVectorMember, err)
		}
		// The vector has already authenticated this complete image. Repair before
		// DiscoverMutableInlineBootstrap so no ordinary root/resource/allocator
		// selector can observe a different member generation.
		if err := storeio.RewriteInlineSuperblockCopies(file, *cfg.exactRoot); err != nil {
			return nil, err
		}
	}
	// A catalog-held opener already owns the process namespace lease but still
	// proves that this caller descriptor names an entry in the pinned catalog
	// directory. A standalone opener performed the same proof atomically inside
	// acquireCheckpointGroupGenericNamespace and retains that lease here.
	if !cfg.checkpointGroupRecovery && cfg.checkpointGroupNamespaceHeld {
		if err := rejectCheckpointGroupCertificateForFile(file); err != nil {
			return nil, err
		}
	}
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(file)
	if err != nil {
		return nil, err
	}
	if bootstrap.PhysicalCapacityBytes != 0 &&
		(options.Durability != DurabilityAsyncVisible || options.RecoveryJournal ||
			options.MaterializationDamageGranule != 0 ||
			bootstrap.MaterializationDamageGranule != 0) {
		return nil, fmt.Errorf(
			"%w: sealed physical capacity requires rooted DurabilityAsyncVisible without a recovery journal or canonical materialization",
			ErrPhysicalCapacity,
		)
	}
	if options.PageSize != 0 &&
		options.PageSize != int(bootstrap.PageSize) ||
		options.MaxPageSize != 0 &&
			options.MaxPageSize != int(bootstrap.MaxPageSize) ||
		options.MaterializationDamageGranule !=
			int(bootstrap.MaterializationDamageGranule) ||
		options.PhysicalCapacityBytes != 0 &&
			options.PhysicalCapacityBytes != bootstrap.PhysicalCapacityBytes {
		return nil, fmt.Errorf(
			"vibedb: table persisted geometry mismatch",
		)
	}
	physicalHighWater, err := restorePhysicalAllocation(
		file, bootstrap.FileEnd, bootstrap.PhysicalCapacityBytes,
		uint64(bootstrap.PageSize),
	)
	if err != nil {
		return nil, err
	}
	scratch := make([]byte, int(bootstrap.MaxPageSize))
	recovery, err := storeio.RecoverMutableInlineStateRoot(
		file, bootstrap.PageSize,
		bootstrap.MaterializationDamageGranule, scratch,
	)
	if err != nil {
		return nil, err
	}
	inline, root := recovery.Root, recovery.State
	rootSlot, fallbackGeneration :=
		recovery.RootSlot, recovery.FallbackGeneration
	normalized, share, grant, err := reserveResidentAndNormalize(
		options, func(options Options) (normalizedFileStoreOptions, error) {
			return normalizeOpenedFileStoreOptions(options, root, recovery.Catalog)
		},
	)
	if err != nil {
		return nil, err
	}
	granted := false
	defer func() {
		if !granted {
			share.Release(grant)
		}
	}()
	if normalized.SealedRecoveryJournalBytes != 0 &&
		root.JournalID == ([16]byte{}) {
		return nil, fmt.Errorf(
			"%w: sealed recovery-journal profile requires a rooted journal identity",
			ErrSealedJournalCapacity,
		)
	}
	// The ordered-primary root is mandatory in the sole current format.
	if root.PrimaryRoot == (storeio.PageRef{}) {
		return nil, fmt.Errorf(
			"vibedb: table has no ordered-primary root",
		)
	}
	if root.PageSize != uint32(normalized.PageSize) ||
		root.MaxPageSize != uint32(normalized.MaxPageSize) {
		return nil, fmt.Errorf("vibedb: table options or unsupported durable catalog mismatch")
	}
	collection, err := newTableResources(
		file, normalized, root.StoreID,
		root.JournalID != ([16]byte{}),
	)
	if err != nil {
		return nil, err
	}
	collection.residentShare, collection.residentGrant = share, grant
	collection.registerResidentHolder()
	granted = true
	collection.physicalHighWater = physicalHighWater
	if cfg.exactRecoveryFloor != 0 {
		var floorErr error
		if cfg.exactRecoveryMaxFileEnd != 0 {
			floorErr = collection.installExactRootRecoveryFloorAndFileEnd(
				cfg.exactRecoveryFloor, cfg.exactRecoveryMaxFileEnd,
			)
		} else {
			floorErr = collection.installExactRootRecoveryFloor(cfg.exactRecoveryFloor)
		}
		if floorErr != nil {
			_ = collection.closeResources()
			return nil, floorErr
		}
	}
	collection.writerLocked = true
	locked = false
	if err := collection.committer.InitializeRecovery(
		root.Generation, rootSlot, fallbackGeneration,
	); err != nil {
		_ = collection.closeResources()
		return nil, err
	}
	fallbackFileEnd := inline.FileEnd
	if info, statErr := file.Stat(); statErr == nil && info.Size() > 0 {
		fileBytes := uint64(info.Size())
		collection.observedFileSize = fileBytes
		if fallbackGeneration != root.Generation && fileBytes > fallbackFileEnd {
			fallbackFileEnd = fileBytes
		}
	}
	collection.committer.InitializeRecoveryFileEnd(rootSlot, inline.FileEnd, fallbackFileEnd)
	collection.lastFlushReclaimGen = root.Generation
	if recovery.JournalSequence != 0 {
		if err := collection.committer.InitializeMaterializationRecovery(
			recovery.JournalSequence, recovery.JournalSlot,
		); err != nil {
			_ = collection.closeResources()
			return nil, err
		}
	}
	freeHead := inline.FreeDelta.ExternalPrev()
	state := &fileStoreState{
		root: root, fileEnd: inline.FileEnd,
		freeHead: freeHead,
	}
	collection.inlineFree = inline.FreeDelta
	collection.pageValidator.update(state)
	if err := validateOpenedPrimaryGraph(
		collection.cache, root, state.fileEnd,
	); err != nil {
		_ = collection.closeResources()
		return nil, err
	}
	if err := collection.setupResidentPrimaryLocked(state); err != nil {
		_ = collection.closeResources()
		return nil, err
	}
	collection.initializeFileState(state)
	if err := collection.reconcileOnlineMigrationOnOpenLocked(state); err != nil {
		_ = collection.closeResources()
		return nil, err
	}
	// A root that names a journal must pair, replay, and recycle it before the
	// table is reachable. A non-zero JournalID is authoritative regardless of
	// the caller's option: the store may have acknowledged mutations only the
	// journal records, so a missing or mismatched file fails closed here.
	if root.JournalID != ([16]byte{}) && !cfg.skipRecoveryJournal {
		// A journaled root reopens only on a lane that consults the journal:
		// buffered-visible (its opt-in) or the synchronous lane (where the journal
		// is how sync acknowledges). Async-visible has no journal lane, so it must
		// not adopt a root that may reference acknowledgements only the journal
		// records.
		if !collection.buffered() && !collection.synchronous() {
			_ = collection.closeResources()
			return nil, fmt.Errorf(
				"vibedb: journaled store must reopen buffered-visible or synchronous")
		}
		if err := collection.openRecoveryJournalLocked(
			root.JournalID, root.Generation,
		); err != nil {
			_ = collection.closeResources()
			return nil, err
		}
		if cfg.deferJournalReplay {
			return collection, nil
		}
		// Catalog-owned opens thread an explicit resolver. Standalone Open
		// goes through replayRecoveryJournalLocked so the test resolver hook
		// (and nil-resolver ErrTableInDoubt) remain the single path.
		if cfg.decisions != nil || cfg.absentLog {
			resolve, markerEpoch, resolveErr := collectionOpenResolver(
				cfg, collection.storeID, root.JournalID, file.Name(),
			)
			if resolveErr != nil {
				_ = collection.closeResources()
				return nil, resolveErr
			}
			if err := collection.replayRecoveryJournalResolvedLocked(
				root.Generation, resolve, markerEpoch,
			); err != nil {
				_ = collection.closeResources()
				return nil, err
			}
		} else if err := collection.replayRecoveryJournalLocked(
			root.Generation,
		); err != nil {
			_ = collection.closeResources()
			return nil, err
		}
	}
	if len(collection.options.tinIndexes) != 0 && file.Name() != "" {
		collection.setTinSidecarPath(tinSidecarPath(file.Name()))
	}
	if file.Name() != "" {
		collection.setAutoSidecarPath(autoSidecarPath(file.Name()))
		collection.tryLoadAutoSidecar()
	}
	if !cfg.checkpointGroupRecovery {
		// A WAL-backed group releases its members' regions once it owns them.
		if err := collection.releaseStagingRegionAtOpen(indexDDLOwner{}); err != nil {
			_ = collection.closeResources()
			return nil, err
		}
	}
	return collection, nil
}

// collectionOpenResolver builds the per-table decision resolver. The
// resolver closes over this table's (StoreID, JournalID) so a decision
// commits the record only when its target list names them.
func collectionOpenResolver(
	cfg collectionOpenConfig,
	storeID, journalID [16]byte,
	primaryPath string,
) (recoveryJournalDecisionResolver, uint64, error) {
	if cfg.decisions != nil {
		return targetBindingResolver(
			cfg.decisions, storeID, journalID,
		), cfg.decisions.Epoch(), nil
	}
	if cfg.absentLog {
		epoch, _, err := peekTableConditionalEpoch(primaryPath)
		if err != nil {
			return nil, 0, err
		}
		return absentLogResolver(), epoch, nil
	}
	// Standalone Open: nil resolver → ErrTableInDoubt on retained kind-4.
	return nil, 0, nil
}

// createInitialState builds a fresh, empty ordered-primary table. A newly
// created store is primary-layout from its first byte: the root names an empty
// primary graph (one empty leaf spanning the whole key range) and, when the
// table is indexed, an empty exact-index root. The first Put routes to that
// empty leaf and fills it. A configured schema is recorded in the root's option
// flags and catalog and enforced on every primary Put.
func (c *Table) createInitialState() error {
	if c.options.PageSize != 4096 {
		return fmt.Errorf(
			"vibedb: ordered-primary table requires 4 KiB pages",
		)
	}
	if uint32(c.options.MaxPageSize) < storeio.GlobalTabletCatalogRootBytes {
		return fmt.Errorf(
			"vibedb: ordered-primary table requires a %d-byte maximum page",
			storeio.GlobalTabletCatalogRootBytes,
		)
	}
	layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if err != nil {
		return err
	}
	catalog, err := planFilePageCatalog(
		c.options.pageCatalog, c.cacheStoreID(), 1,
		uint32(c.options.PageSize), layout.DataStart,
		storeio.PrimaryFirstDynamicLogicalID,
	)
	if err != nil {
		return err
	}
	initialFileEnd := catalog.fileEnd
	initialPhysicalEnd, err := initialTablePhysicalFileEnd(c.options)
	if err != nil {
		return err
	}
	if c.options.PhysicalCapacityBytes != 0 {
		// Strictly provision the complete exact generation-one graph before the
		// first catalog or root byte is written. Transaction staging below is
		// memory-only until PublishInline.
		if err := c.ensurePhysicalAllocationLocked(initialPhysicalEnd); err != nil {
			return err
		}
	} else if err := c.file.Truncate(int64(initialFileEnd)); err != nil {
		return err
	}
	if catalog.segments != 0 {
		catalogScratch := make([]byte, c.options.PageSize)
		if err := catalog.write(
			c.file, initialFileEnd, catalog.nextID, catalogScratch,
		); err != nil {
			return err
		}
		if err := pageio.DataSync(c.file); err != nil {
			return err
		}
	}
	// One leaf/tablet/catalog for the empty graph, plus one exact-index root when
	// indexed. PublishInline uses the Batch's dedicated alternate-root buffer, so
	// it does not consume a transaction-page slot.
	reserve := storeio.EmptyPrimaryGraphPageCount
	if len(c.options.indexes) != 0 {
		reserve++
	}
	// The primary graph draws its dynamically allocated pages from the reserved
	// primary namespace, so the transaction starts at PrimaryFirstDynamicLogicalID
	// exactly as CreateFromPrimary does; the page catalog's own logical IDs live
	// below that range and are written with catalog.nextID above.
	tx, err := c.beginWriteTransaction(reserve, storeio.WriteTransactionOptions{
		StoreID: c.cacheStoreID(), Generation: 1, PageSize: uint32(c.options.PageSize),
		FileEnd: initialFileEnd, NextLogicalID: catalog.nextID,
	})
	if err != nil {
		return err
	}
	primaryRoot, err := storeio.BuildEmptyPrimaryGraphSummarized(
		tx, c.options.skipIndexes,
	)
	if err != nil {
		_ = tx.Abort()
		return err
	}
	exactIndexRoot, err := buildPrimaryExactIndexes(
		tx, nil, nil, c.options.indexes,
		uint32(c.options.PageSize), uint32(c.options.MaxPageSize),
	)
	if err != nil {
		_ = tx.Abort()
		return err
	}
	root := storeio.StateRoot{
		StoreID: c.cacheStoreID(), Generation: 1, PageSize: uint32(c.options.PageSize),
		NextLogicalID: tx.NextLogicalID(),
		IndexCount:    uint32(len(c.options.indexes)), IndexCatalogHash: c.options.indexCatalogHash,
		IndexMaxDepth:         uint32(max(c.options.Table.IndexOptions.MaxDepth, 0)),
		MaxKeyBytes:           uint32(c.options.MaxKeyBytes),
		InlineValueBytes:      uint32(c.options.InlineValueBytes),
		MaxDocumentBytes:      uint32(c.options.MaxDocumentBytes),
		PhysicalCapacityBytes: c.options.PhysicalCapacityBytes,
		PrimaryRoot:           primaryRoot,
		ExactIndexRoot:        exactIndexRoot,
	}
	root.Options = fileStoreTableOptionFlags(
		c.options.Table, len(c.options.SkipIndexes) != 0,
		len(c.options.tinIndexes) != 0, c.options.OpaqueValues,
	)
	if c.options.MaterializationDamageGranule != 0 {
		root.Options |= storeio.StateOptionCanonicalMaterialization
		root.MaterializationDamageGranule =
			uint32(c.options.MaterializationDamageGranule)
	}
	if err := catalog.apply(&root, uint32(c.options.MaxPageSize)); err != nil {
		_ = tx.Abort()
		return err
	}
	// Mint the paired journal before the root that names it is published, so a
	// crash after the root is durable finds the journal file present. The
	// synchronous lane is journal-backed on the primary graph unconditionally --
	// it is how sync acknowledges -- and explicit RecoveryJournal mode needs one
	// before its first acknowledged mutation. Ordinary buffered-visible stores
	// defer the sibling until their first valid mutation. Async-visible never
	// carries one. This is the
	// creation-time counterpart of CreateFromPrimary's journal mint.
	journalRequired := c.options.Durability == DurabilitySync ||
		c.journalConfigured()
	if journalRequired {
		var journalID [16]byte
		if _, err := rand.Read(journalID[:]); err != nil {
			_ = tx.Abort()
			return fmt.Errorf("vibedb: mint recovery journal identity: %w", err)
		}
		header := recoveryJournalHeaderFor(
			c.cacheStoreID(), journalID, uint32(c.options.PageSize),
			c.options.MaxKeyBytes, c.options.InlineValueBytes,
			recoveryJournalInitialDocumentBytes(
				c.options.Durability,
				c.options.InlineValueBytes,
				c.options.MaxDocumentBytes,
			), 1,
			func() int {
				if c.buffered() && !c.options.RecoveryJournal {
					return c.options.primaryUnifiedOverlayBytes
				}
				return 0
			}(), c.options.SealedRecoveryJournalBytes, c.options.PortableSealedCapacity,
		)
		if err := createSiblingRecoveryJournal(c.file.Name(), header); err != nil {
			_ = tx.Abort()
			return err
		}
		root.JournalID = journalID
	}
	if c.options.PhysicalCapacityBytes != 0 &&
		(tx.FileEnd() != initialPhysicalEnd ||
			tx.FileEnd() > c.physicalHighWater) {
		_ = tx.Abort()
		return fmt.Errorf(
			"%w: planned initial high-water=%d expected=%d allocated=%d",
			ErrPhysicalCapacity, tx.FileEnd(), initialPhysicalEnd,
			c.physicalHighWater,
		)
	}
	inlineFree := storeio.NewInlineFreeDelta(storeio.PageRef{}, storeio.PageRef{})
	if err := tx.PublishInline(root, inlineFree); err != nil {
		_ = tx.Abort()
		return err
	}
	if err := c.committer.Flush(); err != nil {
		return err
	}
	c.cache.MarkDurable(1)
	state := &fileStoreState{root: root, fileEnd: tx.FileEnd()}
	c.inlineFree = inlineFree
	c.pageValidator.update(state)
	c.initializeFileState(state)
	c.freeLoaded = true
	if err := c.setupResidentPrimaryLocked(state); err != nil {
		return err
	}
	// Pair, replay, and recycle the fresh journal exactly as Open does, so a
	// created and an opened journaled table reach an identical live state.
	// A freshly minted journal holds no records, so replay is a clean no-op.
	if journalRequired {
		if err := c.openRecoveryJournalLocked(root.JournalID, root.Generation); err != nil {
			return err
		}
		if err := c.replayRecoveryJournalLocked(root.Generation); err != nil {
			return err
		}
	}
	return nil
}

func (c *Table) cacheStoreID() [16]byte {
	return c.storeID
}
