package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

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
	retire := old.collection != nil || old.file != nil
	if retire {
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
				fmt.Errorf(
					"vibedb: detach replaced table %q from transaction log: %w",
					name, err,
				),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		detachedOld = true
		if candidate.collection == nil {
			adoptErr := d.txnLog.AdoptTable(old.collection)
			if adoptErr != nil {
				d.retainTxnReattachLocked(old.collection)
			}
			return errors.Join(
				errors.New("vibedb: replacement table has no durable table"),
				adoptErr,
				d.discardTableStorageLocked(name, candidate),
			)
		}
		if err := d.txnLog.AdoptTable(candidate.collection); err != nil {
			adoptErr := d.txnLog.AdoptTable(old.collection)
			if adoptErr != nil {
				d.retainTxnReattachLocked(old.collection)
			}
			return errors.Join(
				fmt.Errorf(
					"vibedb: attach replacement table %q to transaction log: %w",
					name, err,
				),
				adoptErr,
				d.discardTableStorageLocked(name, candidate),
			)
		}
		adoptedCandidate = true
	}

	oldMeta := d.catalog.Tables.get(name)
	oldPath := d.tablePathForMeta(oldMeta)
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	d.catalog.Tables.set(name, meta)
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
			oldAdoptErr = d.txnLog.AdoptTable(old.collection)
			if oldAdoptErr != nil {
				d.retainTxnReattachLocked(old.collection)
			}
		}
		if candidateDetachErr != nil {
			// A failed detach keeps the candidate registered by contract. Preserve
			// its complete resource/path ownership in the retirement registry;
			// closing or unlinking it here would strand a stale TxnLog handle. A
			// later catalog settlement or terminal close can retry cleanup after
			// transaction-log recovery has become possible.
			d.retired = append(d.retired, retiredTable{
				name: name + " (unpublished replacement)",
				path: d.tablePathForMeta(candidate.meta),
				journal: durable.RecoveryJournalPath(
					d.tablePathForMeta(candidate.meta),
				),
				file: candidate.file, collection: candidate.collection,
			})
			candidate.file = nil
			candidate.collection = nil
			return errors.Join(persistErr, candidateDetachErr, oldAdoptErr)
		}
		return errors.Join(
			persistErr,
			oldAdoptErr,
			d.discardTableStorageLocked(name, candidate),
		)
	}
	// The new incarnation remains authoritative on success and on a catalog
	// publication with unknown durability outcome.
	d.advanceLayoutEpochLocked()
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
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

func (d *database) buildReplacementStorageWithGeneratedLocked(
	ctx context.Context,
	name string,
	old *table,
	candidate *table,
	copyDocuments bool,
	recomputeGenerated bool,
	transform *schemaDDLTransform,
) error {
	if err := d.ensureDataDir(); err != nil {
		return err
	}
	var added *addedColumn
	if transform != nil && transform.added != nil {
		added = transform.added
		if err := added.prepare(candidate.meta); err != nil {
			return err
		}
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
	if err == nil && copyDocuments {
		var snapshot *durable.Snapshot
		snapshot, err = old.collection.Snapshot()
		if err == nil {
			batch := make([]seedDocument, 0, collection.MaxBatchDocuments())
			batchBytes := 0
			flush := func() error {
				if len(batch) == 0 {
					return nil
				}
				if candidate.isColumnar() {
					if putErr := candidate.putColumnarSeeds(collection, batch); putErr != nil {
						return putErr
					}
				} else if updateErr := collection.Update(func(write *durable.WriteBatch) error {
					for i := range batch {
						if putErr := write.Put(
							[]byte(batch[i].key), batch[i].document,
						); putErr != nil {
							return putErr
						}
					}
					return nil
				}); updateErr != nil {
					return updateErr
				}
				for i := range batch {
					batch[i] = seedDocument{}
				}
				batch = batch[:0]
				batchBytes = 0
				return nil
			}
			err = old.rangeSnapshotRaw(snapshot, collection.MaxKeyBytes(), func(key, document []byte) error {
				if checkpointErr := contextCheckpoint(ctx); checkpointErr != nil {
					return checkpointErr
				}
				var docCopy []byte
				var rewriteErr error
				if added != nil {
					docCopy, rewriteErr = added.rewrite(document, candidate.schema, collection.MaxDocumentBytes())
				} else {
					docCopy, rewriteErr = transform.copyDocument(document, collection.MaxDocumentBytes())
				}
				if rewriteErr != nil {
					return rewriteErr
				}
				if recomputeGenerated && added == nil {
					var genErr error
					docCopy, genErr = applyGeneratedColumns(docCopy, candidate.meta, collection.MaxDocumentBytes(), false)
					if genErr != nil {
						return genErr
					}
				}
				entryBytes := len(key) + len(docCopy)
				if entryBytes > collection.MaxBatchBytes() {
					return durable.ErrBatchTooLarge
				}
				if len(batch) == collection.MaxBatchDocuments() ||
					batchBytes > collection.MaxBatchBytes()-entryBytes {
					if flushErr := flush(); flushErr != nil {
						return flushErr
					}
				}
				batch = append(batch, seedDocument{
					key: string(key), document: docCopy,
				})
				batchBytes += entryBytes
				return nil
			})
			if err == nil {
				err = flush()
			}
			if closeErr := snapshot.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}
	if err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(
			collection, file, tmpPath,
		))
	}
	if _, statErr := os.Lstat(path); statErr == nil || !os.IsNotExist(statErr) {
		if statErr == nil {
			statErr = errors.New("storage identity path already exists")
		}
		return errors.Join(statErr, d.discardUnpublishedStorageLocked(
			collection, file, tmpPath,
		))
	}
	file, collection, err = d.publishTableStorageLocked(
		tmpPath, path, file, collection, candidate.durableOptions(),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish replacement SQL storage: %w", err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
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
	d.tableDirFencePending = true
	if err := d.directorySync(d.dataDir); err != nil {
		return cleanup(fmt.Errorf(
			"%w: fence published SQL recovery journal: %w",
			durable.ErrCommitOutcomeUnknown, err,
		))
	}
	d.tableDirFencePending = false
	if err := publishNewPath(tmpPath, path); err != nil {
		return cleanup(err)
	}
	d.tableDirFencePending = true
	if err := d.directorySync(d.dataDir); err != nil {
		return cleanup(fmt.Errorf(
			"%w: fence published SQL store: %w",
			durable.ErrCommitOutcomeUnknown, err,
		))
	}
	d.tableDirFencePending = false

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
		d.tableDirFencePending = true
		if err := d.directorySync(d.dataDir); err != nil {
			result = errors.Join(result, fmt.Errorf(
				"%w: fence unpublished SQL storage cleanup: %w",
				durable.ErrCommitOutcomeUnknown, err,
			))
		} else {
			d.tableDirFencePending = false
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

func (d *database) retainUnpublishedNamespaceLocked(paths ...string) error {
	if len(paths) == 0 || len(paths) > 2 {
		return errors.New("vibedb: invalid unpublished storage cleanup path count")
	}
	entry := retiredTable{
		name: "unpublished SQL storage", path: paths[0],
		journal: durable.RecoveryJournalPath(paths[0]),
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
	return fmt.Errorf(
		"%w: unpublished SQL storage namespace cleanup is pending retry",
		durable.ErrCommitOutcomeUnknown,
	)
}

// retainUnpublishedStorageLocked transfers a candidate whose engine teardown
// is incomplete into the bounded retry queue used by replaced table
// incarnations. Callers reserve one retirement slot before constructing the
// candidate. At most two store names exist around publication (temporary and
// final), so the queue entry remains fixed-size.
func (d *database) retainUnpublishedStorageLocked(
	collection *durable.Table,
	file *os.File,
	paths ...string,
) error {
	if collection == nil || collection.CloseCompleted() {
		return errors.New("vibedb: cannot retain completed unpublished storage")
	}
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
		// Candidate construction pre-reserves this slot. Preserve ownership even
		// if an internal caller violated that invariant, but stop later DDL with
		// the typed resource bound.
		return ErrTooManyRetiredTables
	}
	return fmt.Errorf(
		"%w: unpublished SQL storage cleanup is pending retry",
		durable.ErrCommitOutcomeUnknown,
	)
}
