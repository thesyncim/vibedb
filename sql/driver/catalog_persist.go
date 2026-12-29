package driver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func (d *database) directorySync(path string) error {
	if d.syncDir != nil {
		return d.syncDir(path)
	}
	return syncDirectory(path)
}

func (d *database) collectionClose(collection *durable.Table) error {
	if d.closeTable != nil {
		return d.closeTable(collection)
	}
	return collection.Close()
}

func (d *database) collectionCloseState(
	collection *durable.Table,
) (error, bool) {
	err := d.collectionClose(collection)
	if d.closeTable != nil {
		// The injection seam predates CloseCompleted. A nil injected result means
		// the test double consumed the resource; a non-nil result models a
		// retryable phase. Production always consults the engine's exact state.
		return err, err == nil || collection.CloseCompleted()
	}
	return err, collection.CloseCompleted()
}

func (d *database) collectionCloseDiscardState(
	collection *durable.Table,
) (error, bool) {
	if d.closeTable != nil {
		return d.collectionCloseState(collection)
	}
	err := collection.CloseDiscard()
	return err, collection.CloseCompleted()
}

// retryNamespaceFencesLocked closes the crash-consistency dependency chain
// after a published namespace mutation whose directory sync failed. No later
// mutation may acknowledge success while either fence is pending: a durable
// table file is useless if its table-directory entry can disappear, and that
// directory is useless if the catalog parent can recover without it.
func (d *database) retryNamespaceFencesLocked() error {
	if d.catalogFencePending {
		if err := d.directorySync(filepath.Dir(d.path)); err != nil {
			return fmt.Errorf(
				"%w: retry SQL catalog namespace fence: %w",
				durable.ErrCommitOutcomeUnknown, err,
			)
		}
		d.catalogFencePending = false
	}
	if d.tableDirFencePending {
		if err := d.directorySync(d.dataDir); err != nil {
			return fmt.Errorf(
				"%w: retry SQL table namespace fence: %w",
				durable.ErrCommitOutcomeUnknown, err,
			)
		}
		d.tableDirFencePending = false
	}
	return nil
}

// settleDroppedTablesLocked finishes physical retirement after DROP TABLE,
// TRUNCATE, or a storage-replacing DROP INDEX has durably published its catalog
// state. A live snapshot may keep the old table from closing immediately;
// that is not a catalog failure and is retried on a later catalog operation or
// final database close. The old file is never removed before catalog
// publication, so a crash in this cleanup window leaves only an unreachable
// orphan, not a catalog entry whose data file disappeared.
func (d *database) settleDroppedTablesLocked() error {
	if err := d.settleTxnReattachLocked(); err != nil {
		return err
	}
	if len(d.retired) == 0 {
		return nil
	}
	remaining := d.retired[:0]
	removedAny := false
	retainFailure := func(at int, err error) error {
		d.retired = append(remaining, d.retired[at:]...)
		if removedAny {
			// At least one namespace deletion happened before this later cleanup
			// failed. Preserve its durability fence so retryNamespaceFencesLocked
			// syncs the directory before any removed marker can be discarded.
			d.tableDirFencePending = true
		}
		return err
	}
	for i := range d.retired {
		retired := &d.retired[i]
		if retired.collection != nil {
			// Normal DROP/replacement already detached before catalog publication.
			// An unpublished candidate retained after a failed detach may still be
			// registered; retry that ownership barrier before any Close/unlink.
			if d.txnLog != nil {
				if err := d.txnLog.DetachTable(retired.collection); err != nil {
					return retainFailure(i, fmt.Errorf(
						"%w: detach retiring SQL table incarnation %q: %w",
						durable.ErrCommitOutcomeUnknown, retired.name, err,
					))
				}
			}
			var closeErr error
			var completed bool
			if d.closeTable == nil &&
				d.checkpointGroup == nil &&
				!d.catalogWritePending &&
				!d.catalogFencePending &&
				!retired.removed &&
				retired.path != "" {
				closeErr, completed = d.collectionCloseDiscardState(retired.collection)
			} else {
				closeErr, completed = d.collectionCloseState(retired.collection)
			}
			if !completed {
				if errors.Is(closeErr, storeio.ErrLeasesActive) {
					remaining = append(remaining, *retired)
					continue
				}
				return retainFailure(i, fmt.Errorf(
					"%w: finish retiring SQL table incarnation %q: %w",
					durable.ErrCommitOutcomeUnknown, retired.name, closeErr,
				))
			}
			retired.collection = nil
			if closeErr != nil {
				return retainFailure(i, fmt.Errorf(
					"%w: retired SQL table incarnation %q closed with a terminal error: %w",
					durable.ErrCommitOutcomeUnknown, retired.name, closeErr,
				))
			}
		}
		if retired.file != nil {
			if err := retired.file.Close(); err != nil {
				return retainFailure(i, fmt.Errorf(
					"%w: close retired SQL table incarnation %q: %v",
					durable.ErrCommitOutcomeUnknown, retired.name, err,
				))
			}
			retired.file = nil
		}
		if retired.removed {
			continue
		}
		var removeErr error
		allRemoved, anyRemoved := d.removeRetiredPaths(retired, func(candidate string, err error) bool {
			removeErr = retainFailure(i, fmt.Errorf(
				"%w: remove retired SQL storage %q for %q: %v",
				durable.ErrCommitOutcomeUnknown,
				filepath.Base(candidate), retired.name, err,
			))
			return false
		})
		if !allRemoved {
			return removeErr
		}
		if anyRemoved {
			removedAny = true
		}
		retired.removed = true
		remaining = append(remaining, *retired)
	}
	if removedAny {
		d.tableDirFencePending = true
		if err := d.directorySync(d.dataDir); err != nil {
			d.retired = remaining
			return fmt.Errorf(
				"%w: sync SQL table directory after table retirement: %w",
				durable.ErrCommitOutcomeUnknown, err,
			)
		}
		d.tableDirFencePending = false
	}
	// Entries marked removed have crossed both namespace fences and no longer
	// own a resource. Entries retained above are only the ones waiting on a
	// live snapshot or a retryable cleanup error.
	if len(remaining) != 0 {
		kept := remaining[:0]
		for _, retired := range remaining {
			if !retired.removed || retired.collection != nil || retired.file != nil {
				kept = append(kept, retired)
			}
		}
		remaining = kept
	}
	d.retired = remaining
	return nil
}

func (d *database) removeRetiredPaths(retired *retiredTable, onErr func(candidate string, err error) bool) (allRemoved, removedAny bool) {
	allRemoved = true
	for _, candidate := range [...]string{
		retired.path, retired.journal,
		retired.extraPath, retired.extraJournal,
	} {
		if candidate == "" {
			continue
		}
		if err := os.Remove(candidate); err != nil {
			if !os.IsNotExist(err) {
				allRemoved = false
				if onErr != nil && !onErr(candidate, err) {
					return false, removedAny
				}
			}
		} else {
			removedAny = true
		}
	}
	return allRemoved, removedAny
}

func (d *database) retainTxnReattachLocked(collection *durable.Table) {
	if collection == nil {
		return
	}
	for _, pending := range d.txnReattach {
		if pending == collection {
			return
		}
	}
	d.txnReattach = append(d.txnReattach, collection)
}

// settleTxnReattachLocked restores transaction-log ownership for authoritative
// tables detached by a catalog mutation that definitely did not publish.
// Until this succeeds, allowing even an unrelated write could create decisions
// whose poison/discharge scope omits a live catalog member.
func (d *database) settleTxnReattachLocked() error {
	if len(d.txnReattach) == 0 {
		return nil
	}
	if d.txnLog == nil {
		return fmt.Errorf(
			"%w: transaction log is unavailable for %d pending table registration(s)",
			durable.ErrCommitOutcomeUnknown, len(d.txnReattach),
		)
	}
	for len(d.txnReattach) != 0 {
		collection := d.txnReattach[0]
		if err := d.txnLog.AdoptTable(collection); err != nil {
			return fmt.Errorf(
				"%w: restore authoritative table transaction ownership: %w",
				durable.ErrCommitOutcomeUnknown, err,
			)
		}
		copy(d.txnReattach, d.txnReattach[1:])
		d.txnReattach[len(d.txnReattach)-1] = nil
		d.txnReattach = d.txnReattach[:len(d.txnReattach)-1]
	}
	return nil
}

// settleCatalogLocked completes any full-catalog rewrite that became required
// only after a table file was already committed. This ordering prevents a
// durable catalog from claiming a data file that was never published, while
// ensuring later acknowledged writes cannot depend on an unrecorded file.
func (d *database) settleCatalogLocked() error {
	if err := d.retryNamespaceFencesLocked(); err != nil {
		return err
	}
	if err := d.settleDroppedTablesLocked(); err != nil {
		return err
	}
	if !d.catalogWritePending {
		return nil
	}
	published, err := d.persistCatalogLocked()
	if err == nil {
		return nil
	}
	if published || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return err
	}
	return fmt.Errorf(
		"%w: persist committed SQL table identity: %w",
		durable.ErrCommitOutcomeUnknown, err,
	)
}

// persistCatalogLocked returns published once the rename has made the new
// catalog visible. A later directory-fence failure has an unknown crash
// outcome, so callers must retain the matching in-memory definition.
func (d *database) persistCatalogLocked() (published bool, err error) {
	return d.persistCatalogJobLocked(0)
}
func (d *database) persistCatalogJobLocked(id uint64) (published bool, err error) {
	if d.closed {
		return false, ErrDatabaseClosed
	}
	if err := d.retryNamespaceFencesLocked(); err != nil {
		return false, err
	}
	bound, err := catalogSizeUpperBound(d.catalog)
	if err != nil {
		return false, err
	}
	payload, err := appendCatalogJSON(make([]byte, 0, bound), d.catalog)
	if err != nil {
		return false, err
	}
	var frame []byte
	if f, ok := d.jobs.Store.(*dbjob.FileStore); ok && d.catalog.ShardStore == nil && d.catalog.ReplicatedShardStore == nil {
		frame, err = f.PrepareCatalog(id)
		if err != nil {
			return false, err
		}
		defer func() { f.FinishCatalog(id, published) }()
	}
	raw, err := wrapCatalogCommit(d.catalogCommitBuf, payload, frame)
	if err != nil {
		return false, err
	}
	// Do not retain oversized schema or job snapshots after a large DDL.
	if len(frame) > 0 && cap(raw) <= 32<<10 {
		d.catalogCommitBuf = raw[:0]
	}
	if len(raw) > maxCatalogBytes {
		// checkCatalogSize is deliberately conservative, so reaching this
		// branch means its structural allowance needs to be strengthened.
		return false, fmt.Errorf(
			"%w: encoded catalog is %d bytes, maximum is %d",
			ErrCatalogTooLarge, len(raw), maxCatalogBytes,
		)
	}
	tmp, err := os.CreateTemp(filepath.Dir(d.path), "."+filepath.Base(d.path)+".tmp-*")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return false, err
	}
	if _, err := tmp.Write(raw); err != nil {
		return false, err
	}
	if err := pageio.DataSync(tmp); err != nil {
		return false, err
	}
	if err := tmp.Close(); err != nil {
		return false, err
	}
	if err := replaceCatalogFile(tmpName, d.path); err != nil {
		return false, err
	}
	ok = true
	d.catalogWritePending = false
	d.catalogFencePending = true
	if err := d.directorySync(filepath.Dir(d.path)); err != nil {
		return true, fmt.Errorf(
			"%w: sync SQL catalog directory: %w",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	d.catalogFencePending = false
	return true, nil
}

type seedDocument struct {
	key      string
	document []byte
}

func (d *database) ensureDataDir() error {
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	info, err := os.Stat(d.dataDir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf(
				"vibedb: SQL table path %s is not a directory",
				d.dataDir,
			)
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return err
	}
	parent := filepath.Dir(d.dataDir)
	tmp, err := os.MkdirTemp(parent, "."+filepath.Base(d.dataDir)+".tmp-")
	if err != nil {
		return err
	}
	published := false
	defer func() {
		if !published {
			_ = os.Remove(tmp)
		}
	}()
	if err := os.Chmod(tmp, 0o700); err != nil {
		return err
	}
	if err := publishNewPath(tmp, d.dataDir); err != nil {
		return fmt.Errorf("vibedb: publish SQL table directory: %w", err)
	}
	published = true
	d.catalogFencePending = true
	if err := d.directorySync(parent); err != nil {
		return fmt.Errorf(
			"%w: sync SQL table parent directory: %w",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	d.catalogFencePending = false
	return nil
}

func (d *database) materializeLocked(name string, documents []seedDocument) (*table, error) {
	if err := d.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if d.catalog.ReplicatedShardStore != nil {
		return nil, ErrDirectWriteFenced
	}
	t, ok := d.tables.find(name)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if t.collection != nil {
		return t, nil
	}
	// A candidate whose engine Close stops at a retryable lifecycle phase must
	// remain owned by the database. Reserve its bounded cleanup slot before any
	// engine resource is created, so no error path can strand a writer lock or
	// caller-owned descriptor.
	if err := d.checkRetirementCapacityLocked(1); err != nil {
		return nil, err
	}
	if err := d.ensureDataDir(); err != nil {
		return nil, err
	}
	path := d.tablePath(name)
	file, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(path)+".tmp-",
	)
	if err != nil {
		return nil, err
	}
	tmpPath := file.Name()
	options := t.durableOptions()
	collection, err := durable.Create(file, options)
	if err == nil {
		if !t.isColumnar() && !t.meta.isMaterializedView() && !t.meta.isUnpopulatedMatView() {
			if s, ok := t.meta.compileSQLTypedTupleSchema(); ok {
				collection.SetTypedTupleSchema(s)
			}
		}
		switch {
		case len(documents) == 0:
		case t.isColumnar():
			err = t.putColumnarSeeds(collection, documents)
		default:
			err = putSeedsAtomic(collection, documents)
		}
	}
	if err != nil {
		return nil, errors.Join(err, d.discardUnpublishedStorageLocked(
			collection, file, tmpPath,
		))
	}
	return d.publishMaterializedTableLocked(t, tmpPath, path, file, collection)
}

// materializeColumnarBatchesLocked publishes a newly-materialized "VCSB"
// columnar table seeded directly from typed column batches (zero JSON roundtrip).
func (d *database) materializeColumnarBatchesLocked(
	name string,
	keys [][]byte,
	batches []*columnbatch.Batch,
) (*table, error) {
	t := d.tables.get(name)
	if t == nil || t.collection != nil || !t.isColumnar() {
		return t, nil
	}
	if err := d.checkRetirementCapacityLocked(1); err != nil {
		return nil, err
	}
	if err := d.ensureDataDir(); err != nil {
		return nil, err
	}
	path := d.tablePath(name)
	file, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(path)+".tmp-",
	)
	if err != nil {
		return nil, err
	}
	tmpPath := file.Name()
	options := t.durableOptions()
	collection, err := durable.Create(file, options)
	if err == nil && len(keys) > 0 {
		err = collection.PutColumnarBatches(keys, batches)
	}
	if err != nil {
		return nil, errors.Join(err, d.discardUnpublishedStorageLocked(
			collection, file, tmpPath,
		))
	}
	return d.publishMaterializedTableLocked(t, tmpPath, path, file, collection)
}

func (d *database) publishMaterializedTableLocked(
	t *table,
	tmpPath, path string,
	file *os.File,
	collection *durable.Table,
) (*table, error) {
	file, collection, err := d.publishTableStorageLocked(
		tmpPath, path, file, collection, t.durableOptions(),
	)
	if err != nil {
		return nil, fmt.Errorf("vibedb: publish first SQL table: %w", err)
	}
	if err := d.txnLog.AdoptTable(collection); err != nil {
		return nil, errors.Join(err,
			d.discardUnpublishedStorageLocked(collection, file, path))
	}
	t.file, t.collection = file, collection
	t.attachSQLTypedTupleSchema()
	t.meta.Materialized = true
	d.catalogWritePending = true
	// First materialization changes the readable physical layout while retaining
	// the same logical table object. Dependency-scoped Read Committed capture
	// resolves that object directly, while the epoch records the retained
	// nil-to-live transition for catalog-generation fencing.
	d.advanceLayoutEpochLocked()
	if err := d.settleCatalogLocked(); err != nil {
		return t, err
	}
	return t, nil
}

// publishJournalSibling relocates a store file's recovery-journal sibling when
// the store file is published from fromStore to toStore. An async table
// writes no journal, so an absent source is a no-op rather than an error; a
// present one is moved with the same platform-atomic rename the store file uses,
// because a journaled root cannot reopen without its journal at the store file's
// path.
func publishJournalSibling(fromStore, toStore string) error {
	from := durable.RecoveryJournalPath(fromStore)
	if _, err := os.Stat(from); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return publishNewPath(from, durable.RecoveryJournalPath(toStore))
}

// close is the retryable close used by direct database owners. A pending
// namespace fence or a table with an outstanding lease leaves the
// database intact so the caller can clear the condition and retry.
func (d *database) close() error {
	return d.closeWithPolicy(false)
}

// closeTerminal is the terminal close attempted after a database/sql connector
// loses its final connection reference, and while unwinding a failed open.
// Completed table teardown releases every descriptor and the catalog
// writer even when it reports a sticky persistence error. Retryable incomplete
// teardown retains ownership instead: closing its caller-owned descriptor or
// dropping the final Go reference would violate durable.Table's lifecycle
// contract and can strand engine resources invisibly.
//
// The connector reference invariant proves there are no row or transaction
// snapshots at this point: conn.Close rejects open rows and rolls back an open
// transaction before releasing its reference. SQL tables use synchronous
// durability, so the no-reader invariant makes retryable teardown exceptional;
// CloseCompleted remains the authoritative ownership boundary rather than an
// assumption about a particular error.
func (d *database) closeTerminal() error {
	return d.closeWithPolicy(true)
}

func (d *database) closeCompleted() bool {
	if d == nil {
		return true
	}
	d.mu.Lock()
	done := d.closeDone
	d.mu.Unlock()
	return done
}

func (d *database) closeWithPolicy(terminal bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closeDone {
		return nil
	}
	var result error
	if err := d.settleCatalogLocked(); err != nil {
		if !terminal {
			return err
		}
		result = errors.Join(result, err)
	}
	if d.checkpointGroup != nil {
		closeErr := d.checkpointGroup.Close()
		if closeErr != nil && !d.checkpointGroup.CloseCompleted() {
			// A checkpoint failure precedes the terminal transition, so the group
			// remains attached and member resource close is still forbidden.
			return errors.Join(result, closeErr)
		}
		// A certificate-descriptor Close error is sticky but occurs after the
		// retired fence. Preserve it while releasing every member resource.
		result = errors.Join(result, closeErr)
		d.checkpointGroup = nil
	}
	d.closed = true
	d.closedAtomic.Store(true)
	if f, ok := d.jobs.Store.(*dbjob.FileStore); ok {
		result = errors.Join(result, f.Close())
	}
	if err := d.flushHNSWIndexesLocked(); err != nil {
		result = errors.Join(result, err)
	}
	if err := d.flushSidecarIndexesLocked(); err != nil {
		result = errors.Join(result, err)
	}
	d.closeWASMFuncsLocked()
	retryable := false
	if d.replicatedApplyTable != nil {
		closeErr, completed := d.collectionCloseState(d.replicatedApplyTable)
		result = errors.Join(result, closeErr)
		if completed {
			d.replicatedApplyTable = nil
		} else {
			retryable = true
		}
	}
	if d.replicatedCaptureTable != nil {
		closeErr, completed := d.collectionCloseState(d.replicatedCaptureTable)
		result = errors.Join(result, closeErr)
		if completed {
			d.replicatedCaptureTable = nil
		} else {
			retryable = true
		}
	}
	for i := range d.replicatedRelations {
		if d.replicatedRelations[i].table != nil {
			closeErr, completed := d.collectionCloseState(d.replicatedRelations[i].table)
			result = errors.Join(result, closeErr)
			if completed {
				d.replicatedRelations[i].table = nil
			} else {
				retryable = true
			}
		}
	}
	if d.distributedTxnTable != nil {
		closeErr, completed := d.collectionCloseState(d.distributedTxnTable)
		result = errors.Join(result, closeErr)
		if completed {
			d.distributedTxnTable = nil
		} else {
			retryable = true
		}
	}
	for _, t := range d.tables.all {
		if t.collection != nil {
			closeErr, completed := d.collectionCloseState(t.collection)
			result = errors.Join(result, closeErr)
			if completed {
				t.collection = nil
			} else {
				retryable = true
			}
		}
	}
	for i := range d.retired {
		if d.retired[i].collection != nil {
			closeErr, completed := d.collectionCloseState(d.retired[i].collection)
			result = errors.Join(result, closeErr)
			if completed {
				d.retired[i].collection = nil
			} else {
				retryable = true
			}
		}
	}
	if retryable {
		// Table.Close is retryable after outstanding leases or transient
		// checkpoint failures clear. This applies even to a terminal connector
		// attempt: invalidating its descriptor or dropping the last Go owner while
		// engine teardown is incomplete would violate the table lifecycle.
		return result
	}
	if d.replicatedApplyFile != nil {
		result = errors.Join(result, d.replicatedApplyFile.Close())
		d.replicatedApplyFile = nil
	}
	if d.replicatedCaptureFile != nil {
		result = errors.Join(result, d.replicatedCaptureFile.Close())
		d.replicatedCaptureFile = nil
	}
	for i := range d.replicatedRelations {
		if d.replicatedRelations[i].file != nil {
			result = errors.Join(result, d.replicatedRelations[i].file.Close())
		}
	}
	d.replicatedRelations = nil
	if d.distributedTxnFile != nil {
		result = errors.Join(result, d.distributedTxnFile.Close())
		d.distributedTxnFile = nil
	}
	for _, t := range d.tables.all {
		if t.file != nil {
			result = errors.Join(result, t.file.Close())
			t.file = nil
		}
	}
	if terminal {
		completed, cleanupErr := d.settleTerminalRetiredLocked()
		result = errors.Join(result, cleanupErr)
		if !completed {
			if result == nil {
				result = fmt.Errorf(
					"%w: terminal SQL storage retirement remains incomplete",
					durable.ErrCommitOutcomeUnknown,
				)
			}
			return result
		}
	} else {
		for i := range d.retired {
			if d.retired[i].file != nil {
				result = errors.Join(result, d.retired[i].file.Close())
				d.retired[i].file = nil
			}
		}
	}
	if d.txnLog != nil {
		result = errors.Join(result, d.txnLog.Close())
		d.txnLog = nil
	}
	if d.lockFile != nil {
		result = errors.Join(result, storeio.UnlockWriter(d.lockFile))
		result = errors.Join(result, d.lockFile.Close())
		d.lockFile = nil
	}
	d.closeDone = true
	return result
}

// settleTerminalRetiredLocked is the best-effort, retryable retirement drain
// used after every table has completed engine teardown. Unlike the normal
// mutation path it keeps visiting later paths after one removal fails: terminal
// ownership must not detach merely because an earlier sticky close error made
// settleDroppedTablesLocked return before namespace cleanup.
//
// A false result means d still owns either an undeleted path or an unfenced
// namespace mutation. The terminal-retirement registry retains d and retries;
// the catalog writer lock is deliberately released only after this drain
// completes, preventing a new opener from racing the old owner's cleanup.
func (d *database) settleTerminalRetiredLocked() (bool, error) {
	if len(d.retired) == 0 && !d.tableDirFencePending {
		return true, nil
	}
	remaining := d.retired[:0]
	removedAny := false
	var result error
	for i := range d.retired {
		retired := d.retired[i]
		if retired.collection != nil {
			remaining = append(remaining, retired)
			continue
		}
		if retired.file != nil {
			// os.File.Close renders the descriptor unusable even when it reports
			// an error. Clear the pointer, preserve the sticky error, and continue
			// removing every namespace entry owned by this retirement.
			result = errors.Join(result, retired.file.Close())
			retired.file = nil
		}
		if !retired.removed {
			removed, anyRemoved := d.removeRetiredPaths(&retired, func(candidate string, err error) bool {
				result = errors.Join(result, fmt.Errorf(
					"remove terminal SQL storage %q for %q: %w",
					filepath.Base(candidate), retired.name, err,
				))
				return true
			})
			if anyRemoved {
				removedAny = true
			}
			retired.removed = removed
		}
		if !retired.removed {
			remaining = append(remaining, retired)
		}
	}
	d.retired = remaining
	if removedAny {
		d.tableDirFencePending = true
	}
	if d.tableDirFencePending {
		if err := d.directorySync(d.dataDir); err != nil {
			return false, errors.Join(result, fmt.Errorf(
				"%w: fence terminal SQL storage retirement: %w",
				durable.ErrCommitOutcomeUnknown, err,
			))
		}
		d.tableDirFencePending = false
	}
	return len(d.retired) == 0, result
}
