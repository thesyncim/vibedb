package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

type rawSeedBatch struct {
	keys  [][]byte
	docs  [][]byte
	bytes int
	limit int
}

func newRawSeedBatch(capacity, maxBatchBytes int) rawSeedBatch {
	return rawSeedBatch{
		keys:  make([][]byte, 0, capacity),
		docs:  make([][]byte, 0, capacity),
		limit: maxBatchBytes,
	}
}

func (b *rawSeedBatch) reset() {
	clear(b.keys)
	clear(b.docs)
	b.keys = b.keys[:0]
	b.docs = b.docs[:0]
	b.bytes = 0
}

func (b *rawSeedBatch) flush(candidate *table, collection *durable.Table) error {
	if len(b.keys) == 0 {
		return nil
	}
	var err error
	if candidate != nil && candidate.isColumnar() {
		err = candidate.putColumnarDocsToStore(collection, b.keys, b.docs)
	} else {
		err = collection.Update(func(write *durable.WriteBatch) error {
			for i := range b.keys {
				if putErr := write.Put(b.keys[i], b.docs[i]); putErr != nil {
					return putErr
				}
			}
			return nil
		})
	}
	b.reset()
	return err
}

func (b *rawSeedBatch) flushContext(ctx context.Context, candidate *table, collection *durable.Table) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return b.flush(candidate, collection)
}

func (b *rawSeedBatch) add(candidate *table, collection *durable.Table, key, doc []byte) error {
	return b.addContext(nil, candidate, collection, key, doc)
}

func (b *rawSeedBatch) addContext(ctx context.Context, candidate *table, collection *durable.Table, key, doc []byte) error {
	size := len(key) + len(doc)
	if size > b.limit {
		return durable.ErrBatchTooLarge
	}
	if len(b.keys) == cap(b.keys) || b.bytes > b.limit-size {
		if err := b.flushContext(ctx, candidate, collection); err != nil {
			return err
		}
	}
	b.keys = append(b.keys, key)
	b.docs = append(b.docs, doc)
	b.bytes += size
	return nil
}

func (d *database) replaceTableStorageLockedContext(
	ctx context.Context,
	name string,
	indexes []indexMeta,
	schema *store.Schema,
	copyDocuments bool,
) error {
	return d.replaceTableStorageWithGeneratedLockedContext(
		ctx, name, indexes, schema, copyDocuments, nil, nil, nil,
	)
}

func (d *database) reattachTxnTableLocked(col *durable.Table) error {
	err := d.txnLog.AdoptTable(col)
	if err != nil {
		d.retainTxnReattachLocked(col)
	}
	return err
}

func (d *database) fenceTableDirLocked(label string) error {
	d.tableDirFencePending = true
	if err := d.directorySync(d.dataDir); err != nil {
		return fmt.Errorf(
			"%w: fence %s: %w",
			durable.ErrCommitOutcomeUnknown, label, err,
		)
	}
	d.tableDirFencePending = false
	return nil
}

// swapTableIncarnationLocked detaches old from the txnLog, adopts candidate,
// swaps catalog/table maps, persists the catalog, and rolls back cleanly if
// publication fails with a known-unpublished outcome.
func (d *database) swapTableIncarnationLocked(
	name string,
	old *table,
	candidate *table,
	adoptWhenOldNil bool,
	label string,
	unpublishedLabel string,
	onPublished func(),
) error {
	retire := old.collection != nil || old.file != nil
	detachedOld := false
	adoptedCandidate := false
	if old.collection != nil {
		if d.txnLog == nil {
			return errors.Join(
				errors.New("vibedb: database transaction log is not open"),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		if err := d.txnLog.DetachTable(old.collection); err != nil {
			return errors.Join(
				fmt.Errorf("vibedb: detach %s %q from transaction log: %w", label, name, err),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		detachedOld = true
		if candidate.collection == nil {
			adoptErr := d.reattachTxnTableLocked(old.collection)
			return errors.Join(
				errors.New("vibedb: replacement table has no durable table"),
				adoptErr,
				d.discardTableStorageLocked(name, candidate),
			)
		}
		if err := d.txnLog.AdoptTable(candidate.collection); err != nil {
			adoptErr := d.reattachTxnTableLocked(old.collection)
			return errors.Join(
				fmt.Errorf("vibedb: attach %s %q to transaction log: %w", label, name, err),
				adoptErr,
				d.discardTableStorageLocked(name, candidate),
			)
		}
		adoptedCandidate = true
	} else if adoptWhenOldNil && d.txnLog != nil && candidate.collection != nil {
		if err := d.txnLog.AdoptTable(candidate.collection); err != nil {
			return errors.Join(
				fmt.Errorf("vibedb: attach %s %q to transaction log: %w", label, name, err),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		adoptedCandidate = true
	}

	oldMeta := d.catalog.Tables.get(name)
	oldPath := d.tablePathForMeta(oldMeta)
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	d.catalog.Tables.set(name, candidate.meta)
	d.tables.set(name, candidate)
	if retire {
		d.retired = append(d.retired, retiredTable{
			name: name, path: oldPath,
			journal: durable.RecoveryJournalPath(oldPath),
			file:    old.file, collection: old.collection,
		})
	}
	published, persistErr := d.persistCatalogLocked()
	if persistErr != nil && !published {
		d.catalog.Tables.set(name, oldMeta)
		d.tables.set(name, old)
		d.retired = d.retired[:retiredBefore]
		d.catalogWritePending = previousPending
		var candidateDetachErr error
		if adoptedCandidate {
			candidateDetachErr = d.txnLog.DetachTable(candidate.collection)
		}
		var oldAdoptErr error
		if detachedOld {
			oldAdoptErr = d.reattachTxnTableLocked(old.collection)
		}
		if candidateDetachErr != nil {
			candPath := d.tablePathForMeta(candidate.meta)
			d.retired = append(d.retired, retiredTable{
				name: name + unpublishedLabel, path: candPath,
				journal: durable.RecoveryJournalPath(candPath),
				file:    candidate.file, collection: candidate.collection,
			})
			candidate.file = nil
			candidate.collection = nil
			return errors.Join(persistErr, candidateDetachErr, oldAdoptErr)
		}
		return errors.Join(persistErr, oldAdoptErr, d.discardTableStorageLocked(name, candidate))
	}
	// The new incarnation remains authoritative on success and on a catalog
	// publication with unknown durability outcome.
	d.advanceLayoutEpochLocked()
	if onPublished != nil {
		onPublished()
	}
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
}

func (d *database) replaceTableStorageWithGeneratedLockedContext(
	ctx context.Context,
	name string,
	indexes []indexMeta,
	schema *store.Schema,
	copyDocuments bool,
	mutateMeta func(*tableMeta),
	transform *schemaDDLTransform,
	beforePublish func(candidate *table) error,
) error {
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	old, ok := d.tables.find(name)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if err := validatePrimarySchema(old.meta.PrimaryKey, schema); err != nil {
		return fmt.Errorf("vibedb: replacement table %q primary key: %w", name, err)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if old.collection != nil || old.file != nil {
		if err := d.checkRetirementCapacityLocked(1); err != nil {
			return err
		}
	}
	identity, err := d.newStorageIdentityLocked()
	if err != nil {
		return err
	}
	meta := old.meta.clone()
	meta.Storage = identity
	meta.Indexes = cloneIndexMeta(indexes)
	meta.Schema = schemaMetaFrom(schema)
	meta.Schema.preserveFieldMetadata(old.meta.Schema)
	if mutateMeta != nil && meta.Schema != nil {
		mutateMeta(meta)
	}
	meta.Materialized = false
	candidate := &table{
		meta: meta, schema: schema, primary: old.primary, primaries: old.primaries,
		schemaRev: d.nextTableSchemaRevLocked(),
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return fmt.Errorf("vibedb: replacement table %q: %w", name, err)
	}
	if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
		return fmt.Errorf("vibedb: replacement table %q: %w", name, err)
	}
	if old.collection != nil {
		if err := d.buildReplacementStorageWithGeneratedLocked(
			ctx, name, old, candidate, copyDocuments,
			old.meta.typedAssignmentChangesTo(candidate.meta), transform,
		); err != nil {
			return err
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return errors.Join(err, d.discardTableStorageLocked(name, candidate))
	}
	if beforePublish != nil {
		if err := beforePublish(candidate); err != nil {
			return errors.Join(err, d.discardTableStorageLocked(name, candidate))
		}
	}
	return d.swapTableIncarnationLocked(name, old, candidate, false, "replaced table", " (unpublished replacement)", nil)
}

func cloneIndexMeta(source []indexMeta) []indexMeta {
	clone := make([]indexMeta, len(source))
	for i := range source {
		clone[i] = indexMeta{
			Name:   source[i].Name,
			Paths:  append([]string(nil), source[i].Paths...),
			Unique: source[i].Unique,
			Method: source[i].Method,
		}
	}
	return clone
}

func (d *database) buildReplacementStorageLocked(
	ctx context.Context,
	name string,
	old *table,
	candidate *table,
	copyDocuments bool,
) error {
	return d.buildReplacementStorageWithGeneratedLocked(
		ctx, name, old, candidate, copyDocuments, false, nil,
	)
}

func (d *database) buildReplacementStorageCoreLocked(
	ctx context.Context,
	old *table,
	candidate *table,
	copyDocuments bool,
	deferSyncs bool,
	publishLabel string,
	rewrite func(col *durable.Table, key, doc []byte) (newKey string, docCopy []byte, err error),
	afterCopy func(col *durable.Table, copied uint64) error,
) error {
	if err := d.ensureDataDir(); err != nil {
		return err
	}
	path := d.tablePathForMeta(candidate.meta)
	file, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(path)+".tmp-",
	)
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	collection, err := durable.Create(file, candidate.durableOptions())
	if err == nil && deferSyncs {
		err = collection.DeferSyncs()
	}
	var copied uint64
	if err == nil && copyDocuments && old.collection != nil {
		var snapshot *durable.Snapshot
		snapshot, err = old.collection.Snapshot()
		if err == nil {
			batch := newRawSeedBatch(collection.MaxBatchDocuments(), collection.MaxBatchBytes())
			err = old.rangeSnapshotRaw(snapshot, collection.MaxKeyBytes(), func(key, document []byte) error {
				if checkpointErr := contextCheckpoint(ctx); checkpointErr != nil {
					return checkpointErr
				}
				newKey, docCopy, rewriteErr := rewrite(collection, key, document)
				if rewriteErr != nil {
					return rewriteErr
				}
				copied++
				return batch.add(candidate, collection, byteview.Bytes(newKey), docCopy)
			})
			if err == nil {
				err = batch.flush(candidate, collection)
			}
			if closeErr := snapshot.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}
	if err == nil && afterCopy != nil {
		err = afterCopy(collection, copied)
	}
	if err == nil && deferSyncs {
		err = collection.ResumeSyncs()
	}
	if err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	if _, statErr := os.Lstat(path); statErr == nil || !os.IsNotExist(statErr) {
		if statErr == nil {
			statErr = errors.New("storage identity path already exists")
		}
		return errors.Join(statErr, d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.publishTableStorageLocked(
		tmpPath, path, file, collection, candidate.durableOptions(),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish %s: %w", publishLabel, err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
}

func (d *database) buildReplacementStorageWithGeneratedLocked(
	ctx context.Context,
	name string,
	old *table,
	candidate *table,
	copyDocuments bool,
	recomputeGenerated bool,
	transform *schemaDDLTransform,
) error {
	var added *addedColumn
	if transform != nil && transform.added != nil {
		added = transform.added
		if err := added.prepare(candidate.meta); err != nil {
			return err
		}
	}
	hasTypeConv := transform != nil && transform.typeConv != nil
	recomputeGenerated = recomputeGenerated || hasTypeConv
	var seenKeys bytemap.Set
	var tape []vibejson.IndexEntry
	recomputePK := hasTypeConv && !isSyntheticRowID(candidate.meta.PrimaryKey)
	return d.buildReplacementStorageCoreLocked(
		ctx, old, candidate, copyDocuments, false, "replacement SQL storage",
		func(collection *durable.Table, key, document []byte) (string, []byte, error) {
			var docCopy []byte
			var rewriteErr error
			if added != nil {
				docCopy, rewriteErr = added.rewrite(document, candidate.schema, collection.MaxDocumentBytes())
			} else {
				docCopy, rewriteErr = transform.copyDocument(document, collection.MaxDocumentBytes())
			}
			if rewriteErr != nil {
				return "", nil, rewriteErr
			}
			if recomputeGenerated && added == nil {
				docCopy, rewriteErr = applyGeneratedColumns(docCopy, candidate.meta, collection.MaxDocumentBytes(), false)
				if rewriteErr != nil {
					return "", nil, rewriteErr
				}
			}
			newKey := string(key)
			if recomputePK {
				if err := validateDocument(candidate.schema, docCopy, collection.MaxDocumentBytes(), &tape); err != nil {
					return "", nil, err
				}
				var keyErr error
				newKey, keyErr = candidate.documentKey(docCopy, collection.MaxKeyBytes())
				if keyErr != nil {
					return "", nil, keyErr
				}
				if !seenKeys.AddString(newKey) {
					return "", nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, newKey)
				}
			}
			return newKey, docCopy, nil
		},
		nil,
	)
}

// publishTableStorageLocked publishes a fully built durable table without
// retaining any open store or recovery-journal handle across the namespace
// moves. Windows rename semantics require that stronger ownership boundary for
// the journal; using it on every platform also makes the publication protocol
// uniform and easy to audit:
//
//  1. checkpoint and close the unpublished table and descriptor,
//  2. publish and fence the recovery journal,
//  3. publish and fence the store file,
//  4. reopen the final name before any catalog cutover.
//
// A crash before the catalog cutover leaves either catalog-owned first-table
// storage (adopted by openDatabase) or an unreferenced replacement identity
// (removed by bounded orphan recovery). An in-process failure attempts a
// fenced cleanup and never returns a live half-published candidate.
func (d *database) publishTableStorageLocked(
	tmpPath string,
	path string,
	file *os.File,
	collection *durable.Table,
	options durable.Options,
) (*os.File, *durable.Table, error) {
	if err, completed := d.collectionCloseState(collection); err != nil {
		if !completed {
			return nil, nil, errors.Join(err, d.retainUnpublishedStorageLocked(
				collection, file, tmpPath,
			))
		}
		// A completed Close may retain a sticky persistence error. Ownership
		// nevertheless ended, so the candidate is not publishable and its private
		// descriptor and names can be removed safely.
		return nil, nil, errors.Join(err, d.discardUnpublishedStorageLocked(
			nil, file, tmpPath,
		))
	}
	collection = nil
	if err := file.Close(); err != nil {
		return nil, nil, errors.Join(err, d.discardUnpublishedStorageLocked(
			nil, nil, tmpPath,
		))
	}
	file = nil

	cleanup := func(err error) (*os.File, *durable.Table, error) {
		return nil, nil, errors.Join(err, d.discardUnpublishedStorageLocked(
			nil, nil, tmpPath, path,
		))
	}
	if err := publishJournalSibling(tmpPath, path); err != nil {
		return cleanup(err)
	}
	if err := d.fenceTableDirLocked("published SQL recovery journal"); err != nil {
		return cleanup(err)
	}
	if err := publishNewPath(tmpPath, path); err != nil {
		return cleanup(err)
	}
	if err := d.fenceTableDirLocked("published SQL store"); err != nil {
		return cleanup(err)
	}

	finalFile, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return cleanup(err)
	}
	// The durable page catalog is authoritative for exact-index definitions;
	// this is the same recovery contract used by openDatabase after an online
	// index publication races the SQL metadata mirror.
	options.Indexes = nil
	finalTable, err := durable.Open(finalFile, options)
	if err != nil {
		closeErr := finalFile.Close()
		_, _, cleanupErr := cleanup(errors.Join(err, closeErr))
		return nil, nil, cleanupErr
	}
	d.deferPublishedSyncsLocked(finalTable)
	return finalFile, finalTable, nil
}

func (d *database) discardTableStorageLocked(name string, t *table) error {
	if t == nil || (t.collection == nil && t.file == nil) {
		return nil
	}
	path := d.tablePathForMeta(t.meta)
	err := d.discardUnpublishedStorageLocked(t.collection, t.file, path)
	t.collection = nil
	t.file = nil
	return err
}

func (d *database) discardUnpublishedStorageLocked(
	collection *durable.Table,
	file *os.File,
	paths ...string,
) error {
	var result error
	if collection != nil {
		closeErr, completed := d.collectionCloseState(collection)
		if !completed {
			return errors.Join(closeErr, d.retainUnpublishedStorageLocked(
				collection, file, paths...,
			))
		}
		result = errors.Join(result, closeErr)
		collection = nil
	}
	if file != nil {
		result = errors.Join(result, file.Close())
	}
	removed := false
	removeFailed := false
	var seen bytemap.Set
	seen.Reserve(len(paths) * 2)
	for _, path := range paths {
		for _, candidate := range []string{path, durable.RecoveryJournalPath(path)} {
			if !seen.AddString(candidate) {
				continue
			}
			if err := os.Remove(candidate); err != nil && !os.IsNotExist(err) {
				result = errors.Join(result, err)
				removeFailed = true
			} else if err == nil {
				removed = true
			}
		}
	}
	if removed {
		if err := d.fenceTableDirLocked("unpublished SQL storage cleanup"); err != nil {
			result = errors.Join(result, err)
		}
	}
	if removeFailed {
		// Close completion ends engine and descriptor ownership, but it does not
		// end ownership of names that could not be unlinked. Keep those names in
		// the same bounded retirement slot that callers reserve before creating an
		// unpublished store. Catalog settlement must drain this entry before a
		// later mutation can allocate another candidate.
		result = errors.Join(result, d.retainUnpublishedNamespaceLocked(paths...))
	}
	return result
}

func (d *database) retainUnpublishedEntryLocked(collection *durable.Table, file *os.File, paths ...string) error {
	if len(paths) == 0 || len(paths) > 2 {
		return errors.New("vibedb: invalid unpublished storage cleanup path count")
	}
	entry := retiredTable{
		name: "unpublished SQL storage", path: paths[0],
		journal: durable.RecoveryJournalPath(paths[0]),
		file:    file, collection: collection,
	}
	if len(paths) == 2 {
		entry.extraPath = paths[1]
		entry.extraJournal = durable.RecoveryJournalPath(paths[1])
	}
	d.retired = append(d.retired, entry)
	if len(d.retired) > maxRetiredTables {
		// Production callers pre-reserve this slot. Preserve the only retry
		// ownership record if an internal caller violates that invariant, while
		// ensuring every later catalog mutation fails at the typed bound.
		return ErrTooManyRetiredTables
	}
	if collection != nil {
		return fmt.Errorf(
			"%w: unpublished SQL storage cleanup is pending retry",
			durable.ErrCommitOutcomeUnknown,
		)
	}
	return fmt.Errorf(
		"%w: unpublished SQL storage namespace cleanup is pending retry",
		durable.ErrCommitOutcomeUnknown,
	)
}

func (d *database) retainUnpublishedNamespaceLocked(paths ...string) error {
	return d.retainUnpublishedEntryLocked(nil, nil, paths...)
}

// retainUnpublishedStorageLocked transfers a candidate whose engine teardown
// is incomplete into the bounded retry queue used by replaced table
// incarnations.
func (d *database) retainUnpublishedStorageLocked(
	collection *durable.Table,
	file *os.File,
	paths ...string,
) error {
	if collection == nil || collection.CloseCompleted() {
		return errors.New("vibedb: cannot retain completed unpublished storage")
	}
	return d.retainUnpublishedEntryLocked(collection, file, paths...)
}
