package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const matViewPrimaryKey = "/__vibedb_mv_row"

func encodeMatViewRowKey(row uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], row)
	return buf[:]
}

func (c *conn) collectMaterializedViewRows(
	ctx context.Context,
	querySQL string,
	outputs []string,
) ([]seedDocument, error) {
	s, err := c.prepareContext(ctx, querySQL)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()

	r, err := s.QueryContext(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()

	rs, ok := r.(*rows)
	if !ok {
		return nil, errors.New("vibedb: materialized view query did not return a driver cursor")
	}
	return c.encodeMaterializedRows(ctx, rs, outputs)
}

func (c *conn) encodeMaterializedRows(ctx context.Context, rs *rows, outputs []string) ([]seedDocument, error) {
	if gotCols := len(rs.Columns()); gotCols != len(outputs) {
		return nil, fmt.Errorf(
			"vibedb: materialized view query returned %d columns, expected %d",
			gotCols, len(outputs),
		)
	}

	colKeyJSON := make([][]byte, len(outputs))
	for i, col := range outputs {
		colKeyJSON[i] = appendJSONString(nil, col)
	}

	var (
		docs      []seedDocument
		rowDocBuf []byte
		rowIdx    uint64
	)
	for {
		next, nextErr := rs.cursor.NextWithCancel(c.exec.Options.Cancel)
		if nextErr != nil {
			return nil, nextErr
		}
		if !next {
			break
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		rowDocBuf = appendMaterializedRow(rowDocBuf, &rs.cursor, colKeyJSON)
		docs = append(docs, seedDocument{
			key:      string(encodeMatViewRowKey(rowIdx)),
			document: append([]byte(nil), rowDocBuf...),
		})
		rowIdx++
	}
	return docs, nil
}

func (c *conn) execCreateMaterializedView(
	ctx context.Context,
	definition *sqlast.CreateViewStmt,
) (sqldriver.Result, error) {
	name := definition.Name
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE MATERIALIZED VIEW: %w", err)
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	if c.db.closed {
		c.db.mu.RUnlock()
		return nil, sqldriver.ErrBadConn
	}
	if t, exists := c.db.tables[name]; exists {
		c.db.mu.RUnlock()
		if t.meta.isMaterializedView() && definition.IfNotExists {
			return result{}, nil
		}
		if !t.meta.isMaterializedView() {
			return nil, fmt.Errorf("%w: relation %q is a table", ErrMaterializedViewExists, name)
		}
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewExists, name)
	}
	if _, exists := c.db.catalog.Views[name]; exists {
		c.db.mu.RUnlock()
		return nil, fmt.Errorf("%w: relation %q is a view", ErrMaterializedViewExists, name)
	}
	if _, exists := c.db.catalog.PropertyGraphs[name]; exists {
		c.db.mu.RUnlock()
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrMaterializedViewExists, name)
	}
	validated, err := buildViewMeta(
		ctx, c.exec.Options.Cancel, name, definition.QuerySQL, definition.Columns,
		c.db.catalog.Views, c.db.tables, definition.QueryPos,
	)
	c.db.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	var docs []seedDocument
	if !definition.WithNoData {
		docs, err = c.collectMaterializedViewRows(ctx, definition.QuerySQL, validated.Outputs)
		if err != nil {
			return nil, err
		}
	}

	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := c.db.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if t, exists := c.db.tables[name]; exists {
		if t.meta.isMaterializedView() && definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewExists, name)
	}
	if _, exists := c.db.catalog.Views[name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a view", ErrMaterializedViewExists, name)
	}
	if _, exists := c.db.catalog.PropertyGraphs[name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrMaterializedViewExists, name)
	}
	if len(c.db.tables)+1 > maxCatalogTables {
		return nil, fmt.Errorf("%w: maximum is %d", ErrTooManyTables, maxCatalogTables)
	}

	primary, err := vibejson.CompilePointer(matViewPrimaryKey)
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile materialized view key pointer: %w", err)
	}
	identity, err := c.db.newStorageIdentityLocked()
	if err != nil {
		return nil, err
	}
	meta := &tableMeta{
		PrimaryKey: matViewPrimaryKey,
		Storage:    identity,
		MaterializedView: &materializedViewMeta{
			Query:     strings.Clone(definition.QuerySQL),
			Columns:   cloneStrings(definition.Columns),
			Outputs:   cloneStrings(validated.Outputs),
			Populated: !definition.WithNoData,
		},
	}
	candidate := &table{
		meta:    meta,
		primary: primary,
	}
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE MATERIALIZED VIEW %q: %w", name, err)
	}
	if err := c.db.buildSeededTableLocked(ctx, candidate, docs); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, errors.Join(err, c.db.discardTableStorageLocked(name, candidate))
	}

	adopted := false
	if c.db.txnLog != nil && candidate.collection != nil {
		if err := c.db.txnLog.AdoptTable(candidate.collection); err != nil {
			return nil, errors.Join(
				fmt.Errorf("vibedb: attach materialized view %q to transaction log: %w", name, err),
				c.db.discardTableStorageLocked(name, candidate),
			)
		}
		adopted = true
	}

	previousPending := c.db.catalogWritePending
	c.db.catalog.Tables[name] = meta
	c.db.tables[name] = candidate
	published, persistErr := c.db.persistCatalogLocked()
	if persistErr != nil && !published {
		delete(c.db.catalog.Tables, name)
		delete(c.db.tables, name)
		c.db.catalogWritePending = previousPending
		var detachErr error
		if adopted {
			detachErr = c.db.txnLog.DetachTable(candidate.collection)
		}
		if detachErr != nil {
			c.db.retired = append(c.db.retired, retiredTable{
				name:    name + " (unpublished materialized view)",
				path:    c.db.tablePathForMeta(candidate.meta),
				journal: durable.RecoveryJournalPath(c.db.tablePathForMeta(candidate.meta)),
				file:    candidate.file, collection: candidate.collection,
			})
			candidate.file = nil
			candidate.collection = nil
			return nil, errors.Join(persistErr, detachErr)
		}
		return nil, errors.Join(persistErr, c.db.discardTableStorageLocked(name, candidate))
	}
	c.db.advanceLayoutEpochLocked()
	if persistErr != nil {
		return nil, persistErr
	}
	return result{}, nil
}

func (c *conn) execRefreshMaterializedView(
	ctx context.Context,
	refresh *sqlast.RefreshMaterializedViewStmt,
) (sqldriver.Result, error) {
	name := refresh.Name
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	if c.db.closed {
		c.db.mu.RUnlock()
		return nil, sqldriver.ErrBadConn
	}
	if _, viewExists := c.db.catalog.Views[name]; viewExists {
		c.db.mu.RUnlock()
		return nil, wrongRefreshMaterializedViewObjectType(name, refresh.Pos, "view")
	}
	t, exists := c.db.tables[name]
	if !exists {
		c.db.mu.RUnlock()
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, name)
	}
	if !t.meta.isMaterializedView() {
		c.db.mu.RUnlock()
		return nil, wrongRefreshMaterializedViewObjectType(name, refresh.Pos, "table")
	}
	querySQL := t.meta.MaterializedView.Query
	outputs := cloneStrings(t.meta.MaterializedView.Outputs)
	c.db.mu.RUnlock()

	var (
		docs []seedDocument
		err  error
	)
	if !refresh.WithNoData {
		docs, err = c.collectMaterializedViewRows(ctx, querySQL, outputs)
		if err != nil {
			return nil, err
		}
	}

	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := c.db.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if err := c.db.replaceMaterializedViewStorageLockedContext(
		ctx, name, docs, !refresh.WithNoData,
	); err != nil {
		return nil, err
	}
	return result{}, nil
}

func (d *database) replaceMaterializedViewStorageLockedContext(
	ctx context.Context,
	name string,
	docs []seedDocument,
	populated bool,
) error {
	old, ok := d.tables[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, name)
	}
	if !old.meta.isMaterializedView() {
		return wrongRefreshMaterializedViewObjectType(name, 0, "table")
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
	meta := cloneTableMeta(old.meta)
	meta.Storage = identity
	meta.Materialized = false
	meta.MaterializedView.Populated = populated
	if !populated {
		meta.Stats = nil
	}

	candidate := &table{
		meta:      meta,
		schema:    old.schema,
		primary:   old.primary,
		primaries: old.primaries,
	}
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return fmt.Errorf("vibedb: refresh materialized view %q: %w", name, err)
	}
	if err := d.buildSeededTableLocked(ctx, candidate, docs); err != nil {
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return errors.Join(err, d.discardTableStorageLocked(name, candidate))
	}

	if err := dbjob.Publish(ctx, uint64(len(docs))); err != nil {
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
				fmt.Errorf("vibedb: detach refreshed materialized view %q from transaction log: %w", name, err),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		detachedOld = true
		if err := d.txnLog.AdoptTable(candidate.collection); err != nil {
			adoptErr := d.txnLog.AdoptTable(old.collection)
			if adoptErr != nil {
				d.retainTxnReattachLocked(old.collection)
			}
			return errors.Join(
				fmt.Errorf("vibedb: attach refreshed materialized view %q to transaction log: %w", name, err),
				adoptErr,
				d.discardTableStorageLocked(name, candidate),
			)
		}
		adoptedCandidate = true
	} else if d.txnLog != nil && candidate.collection != nil {
		if err := d.txnLog.AdoptTable(candidate.collection); err != nil {
			return errors.Join(
				fmt.Errorf("vibedb: attach refreshed materialized view %q to transaction log: %w", name, err),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		adoptedCandidate = true
	}

	oldMeta := d.catalog.Tables[name]
	oldPath := d.tablePathForMeta(oldMeta)
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	d.catalog.Tables[name] = meta
	d.tables[name] = candidate
	if retire {
		d.retired = append(d.retired, retiredTable{
			name: name, path: oldPath,
			journal: durable.RecoveryJournalPath(oldPath),
			file:    old.file, collection: old.collection,
		})
	}
	published, persistErr := d.persistCatalogLocked()
	if persistErr != nil && !published {
		d.catalog.Tables[name] = oldMeta
		d.tables[name] = old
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
				name:    name + " (unpublished materialized view refresh)",
				path:    d.tablePathForMeta(candidate.meta),
				journal: durable.RecoveryJournalPath(d.tablePathForMeta(candidate.meta)),
				file:    candidate.file, collection: candidate.collection,
			})
			candidate.file = nil
			candidate.collection = nil
			return errors.Join(persistErr, candidateDetachErr, oldAdoptErr)
		}
		return errors.Join(persistErr, oldAdoptErr, d.discardTableStorageLocked(name, candidate))
	}
	d.advanceLayoutEpochLocked()
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
}

func (d *database) buildSeededTableLocked(
	ctx context.Context,
	candidate *table,
	docs []seedDocument,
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
	collection, err := durable.Create(file, durableOptions(candidate))
	if err == nil && len(docs) > 0 {
		maxDocs := collection.MaxBatchDocuments()
		maxBytes := collection.MaxBatchBytes()
		i := 0
		for i < len(docs) {
			if checkpointErr := contextCheckpoint(ctx); checkpointErr != nil {
				err = checkpointErr
				break
			}
			end := i
			batchBytes := 0
			for end < len(docs) && end-i < maxDocs {
				entryBytes := len(docs[end].key) + len(docs[end].document)
				if entryBytes > maxBytes {
					err = durable.ErrBatchTooLarge
					break
				}
				if end > i && batchBytes > maxBytes-entryBytes {
					break
				}
				batchBytes += entryBytes
				end++
			}
			if err != nil {
				break
			}
			chunk := docs[i:end]
			if updateErr := collection.Update(func(write *durable.WriteBatch) error {
				for j := range chunk {
					if putErr := write.Put([]byte(chunk[j].key), chunk[j].document); putErr != nil {
						return putErr
					}
				}
				return nil
			}); updateErr != nil {
				err = updateErr
				break
			}
			i = end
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
		tmpPath, path, file, collection, durableOptions(candidate),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish materialized view SQL storage: %w", err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
}

func (d *database) dropMaterializedViewLocked(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP MATERIALIZED VIEW descriptor")
	}
	name := drop.Name
	t, exists := d.tables[name]
	if !exists {
		if _, viewExists := d.catalog.Views[name]; viewExists {
			return nil, wrongDropMaterializedViewObjectType(name, drop.Pos, "view")
		}
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, name)
	}
	if !t.meta.isMaterializedView() {
		return nil, wrongDropMaterializedViewObjectType(name, drop.Pos, "table")
	}
	if dependent := d.firstDependentViewLocked(name, false); dependent != "" {
		return nil, fmt.Errorf(
			"%w: materialized view %q is required by view %q; DROP dependent views first",
			ErrDependentObjects, name, dependent,
		)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	retire := t.collection != nil || t.file != nil
	if retire {
		if err := d.checkRetirementCapacityLocked(1); err != nil {
			return nil, err
		}
	}
	detached := false
	if t.collection != nil {
		if d.txnLog == nil {
			return nil, errors.New("vibedb: database transaction log is not open")
		}
		if err := d.txnLog.DetachTable(t.collection); err != nil {
			return nil, fmt.Errorf(
				"vibedb: detach dropped materialized view %q from transaction log: %w",
				name, err,
			)
		}
		detached = true
	}
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	meta := d.catalog.Tables[name]
	storagePath := d.tablePathForMeta(meta)
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	grantsChanged := d.removeObjectGrantsLocked(name)
	delete(d.catalog.Tables, name)
	delete(d.tables, name)
	if retire {
		d.retired = append(d.retired, retiredTable{
			name: name, path: storagePath,
			journal: durable.RecoveryJournalPath(storagePath),
			file:    t.file, collection: t.collection,
		})
	}
	published, persistErr := d.persistCatalogLocked()
	if persistErr != nil && !published {
		if grantsChanged {
			d.catalog.Grants = savedGrants
		}
		d.catalog.Tables[name] = meta
		d.tables[name] = t
		d.retired = d.retired[:retiredBefore]
		d.catalogWritePending = previousPending
		var adoptErr error
		if detached {
			adoptErr = d.txnLog.AdoptTable(t.collection)
			if adoptErr != nil {
				d.retainTxnReattachLocked(t.collection)
			}
		}
		return nil, errors.Join(persistErr, adoptErr)
	}
	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	d.advanceLayoutEpochLocked()
	if persistErr != nil {
		return nil, persistErr
	}
	if err := d.settleDroppedTablesLocked(); err != nil {
		return nil, err
	}
	return result{}, nil
}

func appendMaterializedRow(dst []byte, cursor *query.Cursor, colKeyJSON [][]byte) []byte {
	dst = append(dst[:0], '{')
	for ci, keyBytes := range colKeyJSON {
		if ci > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, keyBytes...)
		dst = append(dst, ':')
		cell := cursor.Cell(ci)
		if cell.IsNull() {
			dst = append(dst, "null"...)
		} else {
			dst = cell.AppendJSON(dst)
		}
	}
	dst = append(dst, '}')
	return dst
}
