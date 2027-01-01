package driver

import (
	"context"
	"errors"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (s *stmt) queryStoredRows(ctx context.Context, args []any, primaryPaths, candidateKeys [][]byte) (*rows, error) {
	candidateRead := candidateKeys != nil
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		s.conn.db.mu.RUnlock()
		return nil, err
	}
	execution, span := s.query, s.primaryRange
	if scan := s.joinScan; scan != nil && !candidateRead && s.conn.tx == nil {
		// Recheck the key contract under the same catalog lock used to
		// pin the snapshot. A replacement table may have a different key.
		t := s.conn.db.tables.get(execution.Table())
		if t != nil && t.meta != nil && !t.isColumnar() && len(t.primaries) <= 1 && t.meta.PrimaryKey == scan.bounds.path {
			execution, span = scan.query, scan.bounds
		}
	}
	if execution == s.query && s.requiresCatalogSource() {
		if candidateRead {
			s.conn.db.mu.RUnlock()
			return nil, errors.New("vibedb: candidate keys do not support catalog joins")
		}
		return s.queryCatalogRowsLocked(ctx, args)
	}
	t, ok := s.conn.db.tables.find(s.query.Table())
	if !ok {
		s.conn.db.mu.RUnlock()
		return nil, s.missingDependency(s.query.Table(), false)
	}
	if t.meta.isUnpopulatedMatView() {
		s.conn.db.mu.RUnlock()
		return nil, errUnpopulatedMatView(s.query.Table())
	}
	if t.meta.Partitioning.isParent() {
		return s.queryPartitionedRows(ctx, t, args)
	}
	if candidateRead && !primaryPathsMatchTable(primaryPaths, t.meta.PrimaryKey, t.meta.PrimaryKeys) {
		s.conn.db.mu.RUnlock()
		return nil, errors.New("vibedb: candidate primary path does not match the live table")
	}
	primaryPath := ""
	if len(t.meta.PrimaryKeys) <= 1 {
		primaryPath = t.meta.PrimaryKey
	}
	if t.isColumnar() && !candidateRead {
		r, handled, relocked, cdErr := s.tryExecColumnarCountDistinctLocked(ctx, t, args)
		if handled {
			return r, cdErr
		}
		if relocked {
			if err := s.validateViewDependenciesLocked(); err != nil {
				s.conn.db.mu.RUnlock()
				return nil, err
			}
			t, ok = s.conn.db.tables.find(s.query.Table())
			if !ok {
				s.conn.db.mu.RUnlock()
				return nil, s.missingDependency(s.query.Table(), false)
			}
			if t.meta.isUnpopulatedMatView() {
				s.conn.db.mu.RUnlock()
				return nil, errUnpopulatedMatView(s.query.Table())
			}
			if t.meta.Partitioning.isParent() {
				return s.queryPartitionedRows(ctx, t, args)
			}
			primaryPath = ""
			if len(t.meta.PrimaryKeys) <= 1 {
				primaryPath = t.meta.PrimaryKey
			}
		}
	}
	var read tableRead
	err := s.bindTableRead(ctx, args, t, span, candidateKeys, &read)
	s.conn.db.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return s.runTableRead(ctx, args, execution, primaryPath, &read)
}

// tableRead carries the source and snapshot ownership from catalog lookup
// through execution. Only the query snapshot can pass to the result rows.
type tableRead struct {
	source             query.Source
	snapshot           *durable.Snapshot
	inlineColumnarSnap bool
	inlineQuerySnap    bool
	needVectorExt      bool
}

func (s *stmt) bindTableRead(ctx context.Context, args []any, t *table, span *primaryRangeProgram, candidateKeys [][]byte, r *tableRead) error {
	if candidateKeys != nil || s.pointCandidate && s.pointPath == t.rowKeyPath() {
		return s.bindPointRead(ctx, args, t, candidateKeys, r)
	}
	if !t.isColumnar() && span != nil && span.path == t.meta.PrimaryKey {
		return s.bindRangeRead(args, t, span, r)
	}
	if t.isColumnar() && span != nil && span.exactPoint && span.path == t.meta.PrimaryKey {
		return s.bindColumnarExactPointRead(ctx, args, t, span, r)
	}
	if t.collection == nil {
		r.source = query.FromSnapshot(store.Snapshot{})
		return nil
	}
	var used bool
	var err error
	r.source, used, r.needVectorExt, err = s.queryIndexSource(ctx, args, t, nil)
	if used || err != nil {
		return err
	}
	if t.isColumnar() {
		if err := t.collection.SnapshotInto(&s.conn.columnarSnap); err != nil {
			return err
		}
		r.inlineColumnarSnap = true
		r.source = query.FromFileColumnar(&s.conn.columnarSnap, t.columnarSchema)
		return nil
	}
	return r.bindSnapshot(s.conn, t, s.indexLookup)
}
func (r *tableRead) bindSnapshot(c *conn, t *table, live bool) error {
	var err error
	r.snapshot, r.inlineQuerySnap, err = c.acquireQuerySnapshot(t.collection, live)
	if err != nil {
		return err
	}
	if t.isColumnar() {
		r.source = query.FromFileColumnar(r.snapshot, t.columnarSchema)
	} else {
		r.source = query.FromFile(r.snapshot)
	}
	return nil
}

func (s *stmt) bindPointRead(ctx context.Context, args []any, t *table, candidateKeys [][]byte, r *tableRead) error {
	limits, err := t.mutationLimits()
	if err != nil {
		return err
	}
	keys, err := s.queryPointKeys(args, candidateKeys, limits.MaxKeyBytes)
	if err != nil {
		return err
	}
	if t.collection == nil {
		r.source = query.FromSnapshot(store.Snapshot{})
		return nil
	}
	r.source, err = s.conn.pointTableSource(ctx, t, keys, s.views == nil && !s.query.RequiresCatalog())
	if err == nil && s.query.UsesFullText() {
		// Point results borrow the full-text index from a separate snapshot.
		r.snapshot, r.inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, false)
		if err == nil {
			r.source = r.source.WithFullTextSnapshot(r.snapshot)
		}
	}
	if candidateKeys == nil && errors.Is(err, errPointMaterializationTooLarge) {
		return r.bindSnapshot(s.conn, t, false)
	}
	return err
}
func (c *conn) bindFileRange(bounds primaryRangeBinding, span *primaryRangeProgram) {
	c.fileRange.Bind(bounds.lower, bounds.upper, bounds.lowerExclusive)
	c.fileRange.BindPrimaryOrder(span.path)
	if span.coversPredicate {
		c.fileRange.BindPrimaryPredicate(span.path)
	}
}

func (s *stmt) runJoinIndexCursor(args []any, src query.Source, joinIdxSrc query.IndexedJoinSource, rows uint64) (query.Cursor, error) {
	prevWorkers := s.conn.exec.Options.Workers
	if w := driverDynamicWorkers(prevWorkers, rows, false); w != prevWorkers {
		s.conn.exec.Options.Workers = w
	}
	s.conn.exec.Options.JoinIndexSource = joinIdxSrc
	cursor, err := s.query.RunInto(&s.conn.exec, src, args)
	s.conn.exec.Options.JoinIndexSource = nil
	s.conn.exec.Options.Workers = prevWorkers
	s.conn.unbindJoinIndexSource()
	return cursor, err
}

func (s *stmt) bindColumnarExactPointRead(ctx context.Context, args []any, t *table, span *primaryRangeProgram, r *tableRead) error {
	if t.collection == nil {
		r.source = query.FromSnapshot(store.Snapshot{})
		return nil
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return err
	}
	bounds, eligible, empty, err := s.conn.bindPrimaryRangeProgram(span, args, limits.MaxKeyBytes)
	if err != nil {
		return err
	}
	if empty {
		r.source = query.FromSnapshot(store.Snapshot{})
		return nil
	}
	if !eligible || len(bounds.lower) == 0 {
		return r.bindSnapshot(s.conn, t, false)
	}
	c := s.conn
	if cap(c.pointKeys) < 1 {
		c.pointKeys = make([]string, 1)
	} else {
		c.pointKeys = c.pointKeys[:1]
	}
	c.pointKeys[0] = byteview.String(bounds.lower)
	r.source, err = c.pointTableSource(ctx, t, c.pointKeys[:1], false)
	if err == nil && s.query.UsesFullText() {
		r.snapshot, r.inlineQuerySnap, err = c.acquireQuerySnapshot(t.collection, false)
		if err == nil {
			r.source = r.source.WithFullTextSnapshot(r.snapshot)
		}
	}
	if errors.Is(err, errPointMaterializationTooLarge) {
		return r.bindSnapshot(c, t, false)
	}
	return err
}

func (s *stmt) bindRangeRead(args []any, t *table, span *primaryRangeProgram, r *tableRead) error {
	limits, err := t.mutationLimits()
	if err != nil {
		return err
	}
	bounds, eligible, empty, err := s.conn.bindPrimaryRangeProgram(span, args, limits.MaxKeyBytes)
	if err != nil {
		return err
	}
	if empty || t.collection == nil {
		r.source = query.FromSnapshot(store.Snapshot{})
		return nil
	}
	if !eligible {
		return r.bindSnapshot(s.conn, t, false)
	}
	short := s.rowQuery && bounds.lower != nil && bounds.upper != nil
	r.snapshot, r.inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, short)
	if err != nil {
		return err
	}
	s.conn.bindFileRange(bounds, span)
	r.source = query.FromFileRange(r.snapshot, &s.conn.fileRange)
	return nil
}

func (s *stmt) runTableRead(ctx context.Context, args []any, execution *query.Statement, primaryPath string, r *tableRead) (*rows, error) {
	var scanRows uint64
	if r.snapshot != nil {
		scanRows = r.snapshot.Len()
	} else if r.inlineColumnarSnap {
		scanRows = s.conn.columnarSnap.Len()
	}
	prevWorkers := s.conn.exec.Options.Workers
	if w := driverDynamicWorkers(prevWorkers, scanRows, false); w != prevWorkers {
		s.conn.exec.Options.Workers = w
		defer func() { s.conn.exec.Options.Workers = prevWorkers }()
	}
	if r.needVectorExt {
		prevExt := s.conn.exec.Options.Extensions
		s.conn.exec.Options.Extensions = s.conn.db.hnsw.vectorFallbackExt(prevExt)
		defer func() { s.conn.exec.Options.Extensions = prevExt }()
	}
	s.conn.exec.Options.PrimaryPath = primaryPath
	cursor, err := execution.RunInto(&s.conn.exec, r.source, args)
	s.conn.exec.Options.PrimaryPath = ""
	if r.inlineColumnarSnap {
		closeErr := s.conn.columnarSnap.Close()
		if err == nil {
			err = closeErr
		}
	}
	if err != nil {
		s.conn.releaseQuerySnapshot(r.snapshot, r.inlineQuerySnap)
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.conn.releaseQuerySnapshot(r.snapshot, r.inlineQuerySnap)
		return nil, err
	}
	s.conn.open = true
	rowset := s.conn.resetRows(s, cursor, r.snapshot)
	if r.inlineQuerySnap {
		s.conn.querySnapInUse = false
	}
	return rowset, nil
}

// queryCatalogRowsLocked takes ownership of the catalog read lock.
func (s *stmt) queryCatalogRowsLocked(ctx context.Context, args []any) (*rows, error) {
	if r, ok, err := s.tryExecColumnarEquiJoinLocked(ctx, args); ok {
		return r, err
	}
	if r, ok, err := s.tryExecColumnarSemiJoinLocked(ctx, args); ok {
		return r, err
	}
	hasPartitionedDep := false
	for _, dep := range s.dependencies {
		if dt, ok := s.conn.db.tables.find(dep.name); ok && dt.meta != nil && dt.meta.Partitioning.isParent() {
			hasPartitionedDep = true
			break
		}
	}
	if hasPartitionedDep {
		return s.queryPartitionedJoinRowsLocked(ctx, args)
	}
	hasColumnarDep := false
	var depKeyMetaBuf [8]joinTableKeyMeta
	var depKeyMeta []joinTableKeyMeta
	collectJoinMeta := !s.usesDirectDurableCatalog() && s.tree != nil &&
		s.tree.Kind == sqlast.KindSelect && s.tree.Select != nil && s.tree.Select.Where != nil
	if collectJoinMeta {
		if len(s.dependencies) <= len(depKeyMetaBuf) {
			depKeyMeta = depKeyMetaBuf[:0]
		} else {
			depKeyMeta = make([]joinTableKeyMeta, 0, len(s.dependencies))
		}
	}
	for _, dep := range s.dependencies {
		dt, ok := s.conn.db.tables.find(dep.name)
		if !ok {
			continue
		}
		if dt.isColumnar() {
			hasColumnarDep = true
		}
		if collectJoinMeta {
			km := joinTableKeyMeta{table: dep.name, columnar: dt.isColumnar(), primaryKey: dt.rowKeyPath()}
			if limits, lerr := dt.mutationLimits(); lerr == nil {
				km.maxKeyBytes = limits.MaxKeyBytes
			}
			depKeyMeta = append(depKeyMeta, km)
		}
	}
	if collectJoinMeta {
		sortJoinTableKeyMeta(depKeyMeta)
	}
	if s.usesDirectDurableCatalog() && !hasColumnarDep {
		s.conn.prepareJoinIndexSourceMetaLocked(s.dependencies)
	}
	catalog, snapshotErr := s.snapshotCatalogDependenciesLocked(ctx)
	s.conn.db.mu.RUnlock()
	if snapshotErr != nil {
		s.conn.unbindJoinIndexSource()
		return nil, snapshotErr
	}
	if s.usesDirectDurableCatalog() && !hasColumnarDep {
		return s.runDurableCatalog(ctx, args, catalog)
	}
	if len(s.dependencies) == 0 && s.query.Table() == "" {
		if closeErr := catalog.Close(); closeErr != nil {
			return nil, closeErr
		}
		return s.runQuerySource(ctx, args, query.Source{})
	}
	catalogRows := maxCatalogDependencyRows(catalog, s.dependencies)
	pointKeys := s.extractJoinPrimaryPointKeys(depKeyMeta, args)
	source, materializeErr := s.conn.materializeDurableJoinSourceFiltered(
		ctx, catalog, s.query.Table(), s.dependencies, pointKeys, s.joinedPrimaryRange(depKeyMeta, args))
	closeErr := catalog.Close()
	if err := errors.Join(materializeErr, closeErr); err != nil {
		return nil, err
	}
	prevWorkers := s.conn.exec.Options.Workers
	if w := driverDynamicWorkers(prevWorkers, catalogRows, false); w != prevWorkers {
		s.conn.exec.Options.Workers = w
		defer func() { s.conn.exec.Options.Workers = prevWorkers }()
	}
	return s.runQuerySource(ctx, args, source)
}

func (s *stmt) runDurableCatalogCursor(args []any, catalog *durable.DatabaseSnapshot) (query.Cursor, error) {
	joinIdxSrc := s.conn.bindDurableJoinIndexSource(catalog)
	cursor, runErr := s.runJoinIndexCursor(args, query.FromFileDatabase(*catalog, s.query.Table()), joinIdxSrc, maxCatalogDependencyRows(catalog, s.dependencies))
	closeErr := catalog.Close()
	if runErr != nil || closeErr != nil {
		return query.Cursor{}, errors.Join(runErr, closeErr)
	}
	return cursor, nil
}

func (s *stmt) runDurableCatalog(ctx context.Context, args []any, catalog *durable.DatabaseSnapshot) (*rows, error) {
	// Generalized SQL joins materialize their physical, derived, and CTE
	// operands inside the query runtime. Give that runtime the coherent
	// durable catalog directly so every physical operand can retain its
	// durable scan/index path. The catalog is needed only until RunInto
	// returns: durable cells are copied into result- or relation-owned
	// storage before then.
	cursor, err := s.runDurableCatalogCursor(args, catalog)
	if err != nil {
		return nil, err
	}
	return s.openRowsChecked(ctx, cursor)
}
