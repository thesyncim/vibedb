package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// replaceTablePrimaryKeyLockedContext promotes a PK-less table (whose storage
// key is syntheticRowIDPath) to a declared 1..4 column PRIMARY KEY, validating
// NOT NULL and uniqueness across all existing rows and atomically rekeying the
// durable table when materialized.
func (d *database) replaceTablePrimaryKeyLockedContext(
	ctx context.Context,
	name string,
	pkPaths []*sqlast.PathExpr,
) error {
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	old, ok := d.tables.find(name)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if !isSyntheticRowID(old.meta.PrimaryKey) {
		return fmt.Errorf("%w: multiple primary keys for table %q are not allowed", ErrInvalidTableDefinition, name)
	}
	if len(pkPaths) == 0 || len(pkPaths) > maxPrimaryKeyColumns {
		return fmt.Errorf("%w: PRIMARY KEY requires between 1 and %d columns", ErrInvalidTableDefinition, maxPrimaryKeyColumns)
	}
	pointers := make([]string, len(pkPaths))
	primaries := make([]vibejson.CompiledPointer, len(pkPaths))
	var seenPtr bytemap.Set
	seenPtr.Reserve(len(pkPaths))
	var ptrBuf []byte
	for i, path := range pkPaths {
		if path == nil {
			return fmt.Errorf("%w: invalid PRIMARY KEY column", ErrInvalidTableDefinition)
		}
		ptrBuf = path.AppendPointer(ptrBuf[:0])
		if !seenPtr.Add(ptrBuf) {
			return fmt.Errorf("%w: duplicate PRIMARY KEY column %q", ErrInvalidTableDefinition, string(ptrBuf))
		}
		ptr := string(ptrBuf)
		compiled, err := vibejson.CompilePointer(ptr)
		if err != nil {
			return fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, err)
		}
		pointers[i] = ptr
		primaries[i] = compiled
	}
	if err := d.cluster.validatePlacementLocality(name, pointers); err != nil {
		return err
	}

	const scalarTypes = store.SchemaBool | store.SchemaNumber | store.SchemaInteger | store.SchemaString
	var newSchema *store.Schema
	if old.meta.Schema != nil {
		fields := make([]store.SchemaField, len(old.meta.Schema.Fields))
		for i, f := range old.meta.Schema.Fields {
			fields[i] = store.SchemaField{
				Path:     f.Path,
				Types:    store.SchemaType(f.Types),
				Required: f.Required,
			}
		}
		for _, ptr := range pointers {
			found := false
			for i := range fields {
				if fields[i].Path != ptr {
					continue
				}
				found = true
				cleaned := fields[i].Types &^ store.SchemaNull
				if cleaned == 0 || cleaned&^scalarTypes != 0 {
					return fmt.Errorf("%w: PRIMARY KEY column %q has non-scalar type %s", ErrInvalidTableDefinition, ptr, fields[i].Types)
				}
				fields[i].Types = cleaned
				fields[i].Required = true
				break
			}
			if !found {
				return fmt.Errorf("%w: %q", query.ErrUndefinedColumn, strings.TrimPrefix(ptr, "/"))
			}
		}
		compiled, err := store.CompileSchema(store.SchemaDefinition{
			Root:   store.SchemaType(old.meta.Schema.Root),
			Fields: fields,
		})
		if err != nil {
			return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY: %w", err)
		}
		for _, ptr := range pointers {
			if err := validatePrimarySchema(ptr, compiled); err != nil {
				return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY: %w", err)
			}
		}
		newSchema = compiled
	}

	var primaryKeysMeta []string
	var compiledPrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		compiledPrimaries = primaries
	}

	// Fast path: table has not yet materialized durable storage (e.g. --schema-only).
	if old.collection == nil && old.file == nil {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		prevMeta := old.meta.clone()
		prevSchema := old.schema
		prevPrimary := old.primary
		prevPrimaries := old.primaries

		old.meta.PrimaryKey = pointers[0]
		old.meta.PrimaryKeys = primaryKeysMeta
		if newSchema != nil {
			nextSM := schemaMetaFrom(newSchema)
			nextSM.preserveFieldMetadata(prevMeta.Schema)
			old.meta.Schema = nextSM
			old.schema = newSchema
		}
		old.primary = primaries[0]
		old.primaries = compiledPrimaries
		old.meta.invalidateCompiledConstraints()

		published, err := d.persistCatalogLocked()
		if err != nil {
			if !published {
				old.meta = prevMeta
				d.catalog.Tables.set(name, prevMeta)
				old.schema = prevSchema
				old.primary = prevPrimary
				old.primaries = prevPrimaries
			} else {
				d.advanceLayoutEpochLocked()
			}
			return err
		}
		old.schemaRev = d.nextTableSchemaRevLocked()
		d.advanceLayoutEpochLocked()
		return nil
	}

	// Populated table path: atomically build a replacement storage incarnation
	// rekeyed by the declared PRIMARY KEY while checking NOT NULL & uniqueness.
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if err := d.checkRetirementCapacityLocked(1); err != nil {
		return err
	}
	identity, err := d.newStorageIdentityLocked()
	if err != nil {
		return err
	}
	meta := old.meta.clone()
	meta.Storage = identity
	meta.PrimaryKey = pointers[0]
	meta.PrimaryKeys = primaryKeysMeta
	if newSchema != nil {
		meta.Schema = schemaMetaFrom(newSchema)
		meta.Schema.preserveFieldMetadata(old.meta.Schema)
	}
	meta.Materialized = false

	candidate := &table{
		meta:      meta,
		schema:    newSchema,
		primary:   primaries[0],
		primaries: compiledPrimaries,
		schemaRev: d.nextTableSchemaRevLocked(),
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY %q: %w", name, err)
	}
	if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
		return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY %q: %w", name, err)
	}
	if err := d.buildRekeyedReplacementStorageLocked(ctx, name, old, candidate); err != nil {
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return errors.Join(err, d.discardTableStorageLocked(name, candidate))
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
				fmt.Errorf("vibedb: detach replaced table %q from transaction log: %w", name, err),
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
				fmt.Errorf("vibedb: attach replacement table %q to transaction log: %w", name, err),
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
	d.retired = append(d.retired, retiredTable{
		name:       name,
		path:       oldPath,
		journal:    durable.RecoveryJournalPath(oldPath),
		file:       old.file,
		collection: old.collection,
	})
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
			d.retired = append(d.retired, retiredTable{
				name:       name + " (unpublished replacement)",
				path:       d.tablePathForMeta(candidate.meta),
				journal:    durable.RecoveryJournalPath(d.tablePathForMeta(candidate.meta)),
				file:       candidate.file,
				collection: candidate.collection,
			})
			candidate.file = nil
			candidate.collection = nil
			return errors.Join(persistErr, candidateDetachErr, oldAdoptErr)
		}
		return errors.Join(persistErr, oldAdoptErr, d.discardTableStorageLocked(name, candidate))
	}
	d.advanceLayoutEpochLocked()
	d.primaryKeyRewrites.Add(1)
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
}

func (d *database) buildRekeyedReplacementStorageLocked(
	ctx context.Context,
	name string,
	old *table,
	candidate *table,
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
	// The replacement stays private until publishTableStorageLocked renames it
	// into place, so its bounded batches need no per-batch barrier: they are
	// deferred and ResumeSyncs fences the whole file once before publication.
	if err == nil {
		err = collection.DeferSyncs()
	}
	var copied uint64
	if err == nil && old.collection != nil {
		var snapshot *durable.Snapshot
		snapshot, err = old.collection.Snapshot()
		if err == nil {
			batch := make([]seedDocument, 0, collection.MaxBatchDocuments())
			batchBytes := 0
			var tape []vibejson.IndexEntry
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
						if putErr := write.Put([]byte(batch[i].key), batch[i].document); putErr != nil {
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
			err = old.rangeSnapshotRaw(snapshot, collection.MaxKeyBytes(), func(_, document []byte) error {
				if checkpointErr := contextCheckpoint(ctx); checkpointErr != nil {
					return checkpointErr
				}
				if candidate.schema != nil {
					if valErr := validateDocument(candidate.schema, document, collection.MaxDocumentBytes(), &tape); valErr != nil {
						return valErr
					}
				}
				newKey, keyErr := candidate.documentKey(document, collection.MaxKeyBytes())
				if keyErr != nil {
					return keyErr
				}
				copied++
				docCopy := append([]byte(nil), document...)
				entryBytes := len(newKey) + len(docCopy)
				if entryBytes > collection.MaxBatchBytes() {
					return durable.ErrBatchTooLarge
				}
				if len(batch) == collection.MaxBatchDocuments() ||
					batchBytes > collection.MaxBatchBytes()-entryBytes {
					if flushErr := flush(); flushErr != nil {
						return flushErr
					}
				}
				batch = append(batch, seedDocument{key: newKey, document: docCopy})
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
	// A repeated new key overwrites its earlier row, so the replacement holds
	// fewer rows than were copied exactly when the new key is not unique. This
	// costs no per-row memory, unlike a set of every key seen.
	if err == nil && collection.Len() != copied {
		err = fmt.Errorf("%w: table %q contains duplicate primary key values", ErrDuplicatePrimaryKey, name)
	}
	if err == nil {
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
		return fmt.Errorf("vibedb: publish rekeyed SQL storage: %w", err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
}
