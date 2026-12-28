package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const matViewPrimaryKey = "/__vibedb_mv_row"

func appendMatViewRowKey(dst []byte, row uint64) []byte {
	return binary.BigEndian.AppendUint64(dst, row)
}

// rowDrain hands a query's rows to a sink, a page at a time where the query
// can page. A query that cannot is evaluated whole first.
type rowDrain struct {
	sink  pageRowSink
	pages localCursorPages
}

func (d *rowDrain) openPaged(ctx context.Context, s *stmt, args []any, m *memoryRows, t *txTable) error {
	q := &d.pages
	q.ctx, q.step, q.args, q.mem, q.disk = ctx, s, args, m, t
	err := q.drainInto(d.sink)
	if closeErr := q.Close(); err == nil {
		err = closeErr
	}
	return err
}

// run runs s, which takes no arguments. The sink may not use the connection.
func (d *rowDrain) run(ctx context.Context, s *stmt, sink pageRowSink) error {
	d.sink = sink
	defer func() { d.sink = nil }()
	r, err := s.queryRowsCandidates(ctx, nil, nil, nil, d)
	if err != nil || r == nil {
		return err
	}
	cancel := s.conn.exec.Options.Cancel
	for {
		var ok bool
		if ok, err = r.cursor.NextWithCancel(cancel); err != nil || !ok {
			break
		}
		if err = contextCheckpoint(ctx); err != nil {
			break
		}
		if err = sink.consume(&r.cursor); err != nil {
			break
		}
	}
	if closeErr := r.Close(); err == nil {
		err = closeErr
	}
	return err
}

// matViewRows produces the rows of a materialized view, numbered in the order
// of its query, as the changes of one write statement.
type matViewRows struct {
	conn     *conn
	query    string
	outputs  []string
	maxRows  int // to a batch
	maxBytes int

	keys    [][]byte
	changes *tableaccess.Changes
	emit    func() error
	batch   []byte // the rows the changes lend
	next    uint64
}

func (r *matViewRows) Each(ctx context.Context, c *tableaccess.Changes, emit func() error) error {
	r.changes, r.emit = c, emit
	r.keys = make([][]byte, len(r.outputs))
	for i, name := range r.outputs {
		r.keys[i] = appendJSONString(nil, name)
	}
	s, err := r.conn.prepareContext(ctx, r.query)
	if err != nil {
		return err
	}
	if got := len(s.query.Columns()); got != len(r.outputs) {
		err = fmt.Errorf("vibedb: materialized view query returned %d columns, expected %d", got, len(r.outputs))
	} else {
		err = new(rowDrain).run(ctx, s, r)
	}
	if closeErr := s.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (r *matViewRows) consume(cursor *query.Cursor) error {
	start := len(r.batch)
	r.batch = appendMatViewRowKey(r.batch, r.next)
	r.batch = appendMaterializedRow(r.batch, cursor, r.keys)
	if n := r.changes.Len(); n == r.maxRows || n > 0 && len(r.batch) > r.maxBytes {
		if err := r.emit(); err != nil {
			return err
		}
		r.batch = append(r.batch[:0], r.batch[start:]...)
		start = 0
	}
	key := start + 8
	r.changes.Insert(r.batch[start:key:key], r.batch[key:len(r.batch):len(r.batch)])
	r.next++
	return nil
}

// privateTable writes a table that no catalog names yet, so each batch may
// commit by itself.
type privateTable struct{ *durable.Table }

func (t privateTable) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	err := t.Update(func(batch *durable.WriteBatch) error {
		for i := range c.Len() {
			if err := batch.Put(c.New(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return c.Len(), nil
}

func (privateTable) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return tableaccess.ErrUnsupported
}

// matViewStore is a materialized view's storage before the catalog names it.
type matViewStore struct {
	table      *table
	file       *os.File
	collection *durable.Table
	path       string
	rows       int64
}

// buildMaterializedView stores the view's rows in a file of its own, a batch
// at a time. It holds the database lock only to name the file.
func (c *conn) buildMaterializedView(ctx context.Context, candidate *table) (*matViewStore, error) {
	d, meta := c.db, candidate.meta
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	err := sqldriver.ErrBadConn
	if !d.closed {
		if meta.Storage, err = d.newStorageIdentityLocked(); err == nil {
			if err = durable.ValidateOptions(candidate.durableOptions()); err == nil {
				err = d.ensureDataDir()
			}
		}
	}
	path := d.tablePathForMeta(meta)
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	file, err := createPublishableTableTemp(d.dataDir, "."+filepath.Base(path)+".tmp-")
	if err != nil {
		return nil, err
	}
	b := &matViewStore{table: candidate, file: file, path: file.Name()}
	b.collection, err = durable.Create(file, candidate.durableOptions())
	if err == nil && meta.MaterializedView.Populated {
		err = c.fillMaterializedView(ctx, b)
	}
	if err != nil {
		d.mu.Lock()
		defer d.mu.Unlock()
		return nil, errors.Join(err, b.discardLocked(d))
	}
	return b, nil
}

// fillMaterializedView reads the view's query in a transaction, whose scans
// deliver pages.
func (c *conn) fillMaterializedView(ctx context.Context, b *matViewStore) error {
	if c.implicitTx == nil {
		c.implicitTx = new(tx)
	}
	read, err := c.beginDriverTx(ctx, sqldriver.TxOptions{}, c.implicitTx)
	if err != nil {
		c.implicitTx = nil
		return err
	}
	view := b.table.meta.MaterializedView
	b.rows, err = new(dml.Write).Run(ctx, &matViewRows{
		conn: c, query: view.Query, outputs: view.Outputs,
		maxRows: b.collection.MaxBatchDocuments(), maxBytes: b.collection.MaxBatchBytes(),
	}, dml.Target{Writer: privateTable{b.collection}})
	if err != nil {
		if undo := read.Rollback(); undo != nil {
			err = errors.Join(err, undo)
		}
		return err
	}
	return read.Commit()
}

func (b *matViewStore) discardLocked(d *database) error {
	return d.discardUnpublishedStorageLocked(b.collection, b.file, b.path)
}

// publishLocked moves the storage to its final name. The storage is gone if
// it fails.
func (b *matViewStore) publishLocked(d *database) error {
	path := d.tablePathForMeta(b.table.meta)
	if _, err := os.Lstat(path); err == nil || !os.IsNotExist(err) {
		if err == nil {
			err = errors.New("storage identity path already exists")
		}
		return errors.Join(err, b.discardLocked(d))
	}
	file, collection, err := d.publishTableStorageLocked(
		b.path, path, b.file, b.collection, b.table.durableOptions(),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish materialized view SQL storage: %w", err)
	}
	b.table.file, b.table.collection = file, collection
	b.table.meta.Materialized = true
	return nil
}

// collectMaterializedViewRows holds the rows for a transaction, which stages
// them only once the whole query succeeded.
func (c *conn) collectMaterializedViewRows(ctx context.Context, querySQL string, outputs []string) ([]seedDocument, error) {
	var docs matViewDocuments
	_, err := new(dml.Write).Run(ctx, &matViewRows{
		conn: c, query: querySQL, outputs: outputs, maxRows: tableaccess.DefaultBatchRows, maxBytes: 1 << 20,
	}, dml.Target{Writer: &docs})
	return docs, err
}

type matViewDocuments []seedDocument

func (d *matViewDocuments) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	for i := range c.Len() {
		key, doc := c.New(i)
		*d = append(*d, seedDocument{key: string(key), document: bytes.Clone(doc)})
	}
	return c.Len(), nil
}

func (*matViewDocuments) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return tableaccess.ErrUnsupported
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
	if t, exists := c.db.tables.find(name); exists {
		c.db.mu.RUnlock()
		if t.meta.isMaterializedView() && definition.IfNotExists {
			return result{}, nil
		}
		if !t.meta.isMaterializedView() {
			return nil, fmt.Errorf("%w: relation %q is a table", ErrMaterializedViewExists, name)
		}
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewExists, name)
	}
	if _, exists := c.db.catalog.Views.find(name); exists {
		c.db.mu.RUnlock()
		return nil, fmt.Errorf("%w: relation %q is a view", ErrMaterializedViewExists, name)
	}
	if _, exists := c.db.catalog.PropertyGraphs.find(name); exists {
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

	primary, err := vibejson.CompilePointer(matViewPrimaryKey)
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile materialized view key pointer: %w", err)
	}
	meta := &tableMeta{
		PrimaryKey: matViewPrimaryKey,
		MaterializedView: &materializedViewMeta{
			Query:     strings.Clone(definition.QuerySQL),
			Columns:   cloneStringSlice(definition.Columns),
			Outputs:   cloneStringSlice(validated.Outputs),
			Populated: !definition.WithNoData,
		},
	}
	candidate := &table{meta: meta, primary: primary}
	built, err := c.buildMaterializedView(ctx, candidate)
	if err != nil {
		return nil, err
	}

	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	if err := c.db.checkNewMaterializedViewLocked(ctx, name); err != nil {
		err = errors.Join(err, built.discardLocked(c.db))
		if t := c.db.tables.get(name); t != nil && t.meta.isMaterializedView() && definition.IfNotExists && errors.Is(err, ErrMaterializedViewExists) {
			return result{}, nil
		}
		return nil, err
	}
	if err := built.publishLocked(c.db); err != nil {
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
	c.db.catalog.Tables.set(name, meta)
	c.db.tables.set(name, candidate)
	published, persistErr := c.db.persistCatalogLocked()
	if persistErr != nil && !published {
		c.db.catalog.Tables.remove(name)
		c.db.tables.remove(name)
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

// checkNewMaterializedViewLocked checks again that name is free, now that the
// view's rows are stored.
func (d *database) checkNewMaterializedViewLocked(ctx context.Context, name string) error {
	if d.closed {
		return sqldriver.ErrBadConn
	}
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if _, exists := d.tables.find(name); exists {
		return fmt.Errorf("%w: %q", ErrMaterializedViewExists, name)
	}
	if _, exists := d.catalog.Views.find(name); exists {
		return fmt.Errorf("%w: relation %q is a view", ErrMaterializedViewExists, name)
	}
	if _, exists := d.catalog.PropertyGraphs.find(name); exists {
		return fmt.Errorf("%w: relation %q is a property graph", ErrMaterializedViewExists, name)
	}
	if d.tables.len()+1 > maxCatalogTables {
		return fmt.Errorf("%w: maximum is %d", ErrTooManyTables, maxCatalogTables)
	}
	return nil
}

func (c *conn) execRefreshMaterializedView(
	ctx context.Context,
	refresh *sqlast.RefreshMaterializedViewStmt,
) (sqldriver.Result, error) {
	for {
		done, err := c.refreshMaterializedView(ctx, refresh)
		if err != nil {
			return nil, err
		}
		if done {
			return result{}, nil
		}
	}
}

// refreshMaterializedView builds the view's next rows beside the current ones
// and swaps them in. It reports false when the view changed meanwhile: another
// refresh finished, whose rows may be newer, or its indexes are others now.
func (c *conn) refreshMaterializedView(ctx context.Context, refresh *sqlast.RefreshMaterializedViewStmt) (bool, error) {
	d, name := c.db, refresh.Name
	if err := rlockContext(ctx, &d.mu); err != nil {
		return false, err
	}
	old, err := d.refreshTargetLocked(refresh)
	if err != nil {
		d.mu.RUnlock()
		return false, err
	}
	meta := old.meta.clone()
	d.mu.RUnlock()
	meta.Materialized = false
	meta.MaterializedView.Populated = !refresh.WithNoData
	if refresh.WithNoData {
		meta.Stats = nil
	}
	built, err := c.buildMaterializedView(ctx, &table{
		meta: meta, schema: old.schema, primary: old.primary, primaries: old.primaries,
	})
	if err != nil {
		return false, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	current, err := d.refreshTargetLocked(refresh)
	if err == nil {
		err = d.settleCatalogLocked()
	}
	if err == nil {
		err = contextCheckpoint(ctx)
	}
	if err != nil || current != old || !slices.EqualFunc(old.meta.Indexes, meta.Indexes, sameIndexMeta) {
		return false, errors.Join(err, built.discardLocked(d))
	}
	if !refresh.WithNoData {
		meta.Stats = old.meta.Stats
	}
	return true, d.replaceMaterializedViewLocked(ctx, name, old, built)
}

func sameIndexMeta(a, b indexMeta) bool {
	return a.Name == b.Name && a.Unique == b.Unique && a.Method == b.Method && slices.Equal(a.Paths, b.Paths)
}

func (d *database) refreshTargetLocked(refresh *sqlast.RefreshMaterializedViewStmt) (*table, error) {
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, viewExists := d.catalog.Views.find(refresh.Name); viewExists {
		return nil, wrongRefreshMaterializedViewObjectType(refresh.Name, refresh.Pos, "view")
	}
	t := d.tables.get(refresh.Name)
	if t == nil {
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, refresh.Name)
	}
	if !t.meta.isMaterializedView() {
		return nil, wrongRefreshMaterializedViewObjectType(refresh.Name, refresh.Pos, "table")
	}
	return t, nil
}

func (d *database) replaceMaterializedViewLocked(ctx context.Context, name string, old *table, built *matViewStore) error {
	candidate, meta := built.table, built.table.meta
	retire := old.collection != nil || old.file != nil
	if retire {
		if err := d.checkRetirementCapacityLocked(1); err != nil {
			return errors.Join(err, built.discardLocked(d))
		}
	}
	if err := built.publishLocked(d); err != nil {
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return errors.Join(err, d.discardTableStorageLocked(name, candidate))
	}

	if err := dbjob.Publish(ctx, uint64(built.rows)); err != nil {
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

func (d *database) dropMaterializedViewLocked(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP MATERIALIZED VIEW descriptor")
	}
	name := drop.Name
	t, exists := d.tables.find(name)
	if !exists {
		if _, viewExists := d.catalog.Views.find(name); viewExists {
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
	meta := d.catalog.Tables.get(name)
	storagePath := d.tablePathForMeta(meta)
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	grantsChanged := d.removeObjectGrantsLocked(name)
	d.catalog.Tables.remove(name)
	d.tables.remove(name)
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
		d.catalog.Tables.set(name, meta)
		d.tables.set(name, t)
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
	dst = append(dst, '{')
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
