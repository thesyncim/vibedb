//go:build !noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb-ext/indexcodec"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibetin/trgm"
)

const trgmCatalogSidecarFilename = indexcodec.TrgmCatalogSidecarFilename

var trgmMapMagic = indexcodec.TrgmMapMagic

type trgmSearchScratchPtr = *trgm.SearchScratch

type trgmIndexMeta struct {
	Table         string `json:"table"`
	Name          string `json:"name"`
	ColumnPath    string `json:"column_path"`
	CaseSensitive bool   `json:"case_sensitive,omitempty"`
	Unaccent      bool   `json:"unaccent,omitempty"`
	FileBase      string `json:"file_base"`
}

type trgmIndexEntry struct {
	mu         sync.RWMutex
	meta       trgmIndexMeta
	vtrgmPath  string
	mapPath    string
	colPtr     vibejson.CompiledPointer
	idx        *trgm.TrigramIndex
	nextDocID  uint64
	docIDToKey *bytemap.OrderedSlab
	docIDDead  []uint64
	keyToDocID *bytemap.Table[uint64]
	strBuf     []byte
	dirty      bool
	dirtyOps   int
}

type trgmRegistry struct {
	sidecarRegistry[trgmIndexEntry]
}

func newTrgmRegistry() *trgmRegistry {
	return &trgmRegistry{}
}

func (r *trgmRegistry) hasTableIndexes(tableName string) bool {
	return r != nil && r.hasTableEntries(tableName)
}

func (r *trgmRegistry) lookup(tableName, colPath string) *trgmIndexEntry {
	if r == nil {
		return nil
	}
	return sidecarFindByColumn(&r.sidecarRegistry, tableName, func(e *trgmIndexEntry) bool {
		return e.meta.ColumnPath == colPath
	})
}

func (r *trgmRegistry) addEntry(e *trgmIndexEntry) {
	r.sidecarRegistry.addEntry(e.meta.Name, e.meta.Table, 0, e)
}

func (r *trgmRegistry) removeEntry(name string) *trgmIndexEntry {
	return r.sidecarRegistry.removeEntry(name)
}

func readTrgmIndexMeta(e *trgmIndexEntry) trgmIndexMeta {
	e.mu.RLock()
	m := e.meta
	e.mu.RUnlock()
	return m
}

func cmpTrgmIndexMeta(a, b trgmIndexMeta) int {
	if c := strings.Compare(a.Table, b.Table); c != 0 {
		return c
	}
	return strings.Compare(a.Name, b.Name)
}

func (r *trgmRegistry) snapshotMetas() []trgmIndexMeta {
	return snapshotSidecarMetas(&r.sidecarRegistry, readTrgmIndexMeta, cmpTrgmIndexMeta)
}

func (d *database) trgmCatalogPath() string {
	return filepath.Join(d.dataDir, trgmCatalogSidecarFilename)
}

func (d *database) persistTrgmCatalogLocked() error {
	if d.trgmIdx == nil {
		return nil
	}
	return persistSidecarCatalog(d, &d.trgmIdx.sidecarRegistry, d.trgmCatalogPath(), "trgm index catalog", readTrgmIndexMeta, cmpTrgmIndexMeta)
}

func newTrgmIndexEntry(dataDir string, meta trgmIndexMeta) (*trgmIndexEntry, error) {
	ptr, err := vibejson.CompilePointer(meta.ColumnPath)
	if err != nil {
		return nil, fmt.Errorf("vibedb: invalid trgm column %q: %w", meta.ColumnPath, err)
	}
	return &trgmIndexEntry{
		meta:       meta,
		vtrgmPath:  filepath.Join(dataDir, meta.FileBase+".vtrgm"),
		mapPath:    filepath.Join(dataDir, meta.FileBase+".vtmap"),
		colPtr:     ptr,
		idx:        trgm.New(trgm.Config{CaseSensitive: meta.CaseSensitive, Unaccent: meta.Unaccent}),
		docIDToKey: newDocIDKeySlab(1, 0),
		keyToDocID: bytemap.NewTable[uint64](0),
	}, nil
}

func (e *trgmIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.idx != nil {
		if err := e.idx.Save(e.vtrgmPath); err != nil {
			return fmt.Errorf("vibedb: save trgm index %q: %w", e.meta.Name, err)
		}
	}
	if err := saveSidecarMapSlab(e.mapPath, trgmMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.docIDDead, e.keyToDocID, syncDirFn); err != nil {
		return fmt.Errorf("vibedb: save trgm map %q: %w", e.meta.Name, err)
	}
	e.dirty = false
	e.dirtyOps = 0
	return nil
}

func (d *database) trgmRegistryLocked() (*trgmRegistry, error) {
	if d.trgmIdx != nil {
		return d.trgmIdx, nil
	}
	reg := newTrgmRegistry()
	d.trgmIdx = reg
	if err := sidecarLoadCatalog(d, d.trgmCatalogPath(), "trgm index catalog",
		func(m trgmIndexMeta) string { return m.Table },
		func(m trgmIndexMeta) {
			_ = os.Remove(filepath.Join(d.dataDir, m.FileBase+".vtrgm"))
			_ = os.Remove(filepath.Join(d.dataDir, m.FileBase+".vtmap"))
		},
		func(meta trgmIndexMeta, t *table, tableGen uint64) error {
			entry, err := newTrgmIndexEntry(d.dataDir, meta)
			if err != nil {
				return err
			}
			loaded := false
			mapGen, nextID, idToKey, idDead, mErr := loadSidecarMapSlab(entry.mapPath, trgmMapMagic)
			if mErr == nil && mapGen == tableGen {
				if idx, oErr := trgm.Open(entry.vtrgmPath); oErr == nil {
					entry.idx = idx
					entry.nextDocID = nextID
					entry.docIDToKey = idToKey
					entry.docIDDead = idDead
					entry.keyToDocID, _ = buildSidecarKeyToDocID(idToKey, idDead)
					loaded = true
				}
			}
			if !loaded {
				if err := d.rebuildTrgmEntryLocked(entry, t); err != nil {
					return err
				}
				_ = entry.persistLocked(tableGen, d.directorySync)
			}
			reg.addEntry(entry)
			return nil
		},
		d.persistTrgmCatalogLocked,
	); err != nil {
		return nil, err
	}
	return reg, nil
}

func (d *database) rebuildTrgmEntryLocked(e *trgmIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextDocID = 0
	e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
	e.docIDDead = e.docIDDead[:0]
	e.keyToDocID = bytemap.NewTable[uint64](0)
	e.idx = trgm.New(trgm.Config{CaseSensitive: e.meta.CaseSensitive, Unaccent: e.meta.Unaccent})
	if err := t.forEachSnapshotRaw(func(key, doc []byte) error {
		var hasStr bool
		var exErr error
		e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
		if exErr != nil || !hasStr {
			return nil
		}
		e.nextDocID++
		docID := e.nextDocID
		e.docIDToKey.Append(key)
		e.keyToDocID.Put(key, docID)
		e.idx.Insert(docID, byteview.String(e.strBuf))
		return nil
	}); err != nil {
		return err
	}
	e.idx.Compact()
	return nil
}

func (c *conn) execTrgmIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	var reg *trgmRegistry
	meta := trgmIndexMeta{
		Table:      ddl.tableName,
		Name:       ddl.indexName,
		ColumnPath: ddl.colPath,
		FileBase:   sidecarFileBase("trgm", ddl.tableName, ddl.indexName),
	}
	for _, p := range ddl.withParams {
		switch {
		case eqFoldASCII(p.Name, "unaccent"):
			meta.Unaccent = eqFoldASCII(p.Value, "true") || eqFoldASCII(p.Value, "on") || p.Value == "1"
		case eqFoldASCII(p.Name, "case_sensitive"):
			meta.CaseSensitive = eqFoldASCII(p.Value, "true") || eqFoldASCII(p.Value, "on") || p.Value == "1"
		}
	}
	return sidecarCreateIndex(ctx, c, ddl,
		func() (bool, error) {
			var err error
			reg, err = c.db.trgmRegistryLocked()
			if err != nil {
				return false, err
			}
			return reg.hasIndexName(ddl.indexName), nil
		},
		func(t *table, tableGen uint64) (*trgmIndexEntry, []string, error) {
			entry, err := newTrgmIndexEntry(c.db.dataDir, meta)
			if err != nil {
				return nil, nil, err
			}
			if err := c.db.rebuildTrgmEntryLocked(entry, t); err != nil {
				return nil, nil, err
			}
			if err := entry.persistLocked(tableGen, c.db.directorySync); err != nil {
				return nil, nil, err
			}
			return entry, []string{entry.vtrgmPath, entry.mapPath}, nil
		},
		func(entry *trgmIndexEntry) { reg.addEntry(entry) },
		func() { reg.removeEntry(meta.Name) },
		c.db.persistTrgmCatalogLocked,
	)
}

func (d *database) tryDropTrgmIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.trgmIdx == nil {
		return false, nil
	}
	return tryDropSidecarIndex(d, &d.trgmIdx.sidecarRegistry, drop.Name, d.persistTrgmCatalogLocked, d.trgmIdx.addEntry, func(e *trgmIndexEntry) []string {
		return []string{e.vtrgmPath, e.mapPath}
	})
}

// --- Live Mutation Maintenance -----------------------------------------------

func (e *trgmIndexEntry) upsertDocLocked(key string, doc []byte) {
	var hasStr bool
	var err error
	e.strBuf, hasStr, err = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
	if err != nil || !hasStr {
		e.deleteKeyLocked(key)
		return
	}
	if oldID, exists := e.keyToDocID.Get(byteview.Bytes(key)); exists {
		e.idx.Update(oldID, byteview.String(e.strBuf))
		e.dirty = true
		e.dirtyOps++
		return
	}
	keyBytes := byteview.Bytes(key)
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(keyBytes)
	e.keyToDocID.Put(keyBytes, docID)
	e.idx.Insert(docID, byteview.String(e.strBuf))
	e.dirty = true
	e.dirtyOps++
}

func (e *trgmIndexEntry) deleteKeyLocked(key string) {
	oldID, exists := e.keyToDocID.Delete(byteview.Bytes(key))
	if !exists {
		return
	}
	if e.docIDToKey != nil && int(oldID) < e.docIDToKey.Len() {
		e.docIDDead = bitsetSet(e.docIDDead, oldID)
	}
	e.idx.Delete(oldID)
	e.dirty = true
	e.dirtyOps++
}

func (d *database) maybeFlushTrgmEntryLocked(e *trgmIndexEntry, t *table) {
	sidecarMaybeFlush(d, &e.dirty, &e.dirtyOps, t, func(g uint64) error { return e.persistLocked(g, d.directorySync) })
}

func (d *database) trgmOps() sidecarOps[trgmIndexEntry] {
	return sidecarOps[trgmIndexEntry]{
		lock:          func(e *trgmIndexEntry) { e.mu.Lock() },
		unlock:        func(e *trgmIndexEntry) { e.mu.Unlock() },
		del:           (*trgmIndexEntry).deleteKeyLocked,
		upsert:        (*trgmIndexEntry).upsertDocLocked,
		rebuild:       d.rebuildTrgmEntryLocked,
		markTruncated: func(e *trgmIndexEntry) { e.dirty = true; e.dirtyOps = sidecarFlushDirtyThreshold },
		after:         d.maybeFlushTrgmEntryLocked,
	}
}

func (d *database) trgmOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.trgmIdx != nil {
		d.trgmOps().onPutSeeds(&d.trgmIdx.sidecarRegistry, tableName, t, seeds)
	}
}

func (d *database) trgmOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.trgmIdx != nil {
		d.trgmOps().onDeleteKeys(&d.trgmIdx.sidecarRegistry, tableName, t, keys)
	}
}

func (d *database) trgmOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.trgmIdx != nil {
		d.trgmOps().onTxTableCommit(&d.trgmIdx.sidecarRegistry, tableName, t, state)
	}
}

func (d *database) trgmOnFKEditsLocked(tableName string, t *table, tp *fkTablePlan) {
	if d.trgmIdx != nil {
		d.trgmOps().onFKEdits(&d.trgmIdx.sidecarRegistry, tableName, t, tp)
	}
}

func (d *database) trgmOnTruncateTableLocked(tableName string, t *table) {
	if d.trgmIdx == nil {
		return
	}
	sidecarOnTruncateTable(&d.trgmIdx.sidecarRegistry, tableName, t, func(e *trgmIndexEntry, tableGen uint64) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
		e.docIDDead = nil
		e.keyToDocID = bytemap.NewTable[uint64](0)
		e.idx = trgm.New(trgm.Config{CaseSensitive: e.meta.CaseSensitive, Unaccent: e.meta.Unaccent})
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	})
}

func (d *database) trgmOnDropTableLocked(tableName string) {
	if d.trgmIdx == nil {
		return
	}
	sidecarDropTableEntries(&d.trgmIdx.sidecarRegistry, tableName,
		func(e *trgmIndexEntry) string { return e.meta.Name },
		func(e *trgmIndexEntry) { _ = os.Remove(e.vtrgmPath); _ = os.Remove(e.mapPath) },
		d.persistTrgmCatalogLocked,
	)
}

func (d *database) trgmOnRenameTableLocked(oldName, newName string) {
	if d.trgmIdx == nil {
		return
	}
	sidecarRenameTableEntries(&d.trgmIdx.sidecarRegistry, oldName, newName,
		func(e *trgmIndexEntry) string {
			e.mu.Lock()
			e.meta.Table = newName
			e.mu.Unlock()
			return ""
		},
		d.persistTrgmCatalogLocked,
	)
}

func (d *database) trgmOnDropColumnLocked(tableName, colPath string) {
	if d.trgmIdx == nil {
		return
	}
	sidecarDropColumnEntries(&d.trgmIdx.sidecarRegistry, tableName,
		func(e *trgmIndexEntry) bool { return e.meta.ColumnPath == colPath },
		func(e *trgmIndexEntry) string { return e.meta.Name },
		func(e *trgmIndexEntry) { _ = os.Remove(e.vtrgmPath); _ = os.Remove(e.mapPath) },
		d.persistTrgmCatalogLocked,
	)
}

func (d *database) trgmRebuildColumnLocked(tableName string, t *table, colPath string) {
	if d.trgmIdx == nil || t == nil || t.collection == nil {
		return
	}
	sidecarVisitTableEntries(&d.trgmIdx.sidecarRegistry, tableName, func(e *trgmIndexEntry) {
		if e.meta.ColumnPath == colPath {
			_ = d.rebuildTrgmEntryLocked(e, t)
		}
	})
}

func (d *database) flushTrgmIndexesLocked() error {
	if d.trgmIdx == nil {
		return nil
	}
	return flushSidecarIndexes(d, &d.trgmIdx.sidecarRegistry, func(e *trgmIndexEntry) string { return e.meta.Table }, func(e *trgmIndexEntry, tableGen uint64) error {
		e.mu.Lock()
		defer e.mu.Unlock()
		if !e.dirty {
			return nil
		}
		return e.persistLocked(tableGen, d.directorySync)
	})
}

// --- Trigram Query Pushdown (ILIKE/LIKE, %, ORDER BY <-> LIMIT K) ------------

type trgmQueryKind uint8

const (
	trgmQuerySubstring trgmQueryKind = iota + 1 // col ILIKE/LIKE '%...%'
	trgmQuerySimilar                            // col % 'query'
	trgmQueryTopK                               // ORDER BY col <-> 'query' LIMIT K
)

type trgmQueryPlan struct {
	tableName       string
	colPath         string
	kind            trgmQueryKind
	caseInsensitive bool
	constText       string
	paramOrdinal    int // -1 when constText is used
	constLimit      int
	limitOrdinal    int // -1 when constLimit is used
	constOffset     int
	offsetOrdinal   int // -1 when constOffset is used
}

func (p *trgmQueryPlan) release() {}

func compileTrgmQueryPlan(_ string, sel *sqlast.SelectStmt) *trgmQueryPlan {
	if sel == nil || len(sel.From) != 1 || sel.FetchWithTies() {
		return nil
	}
	tableName := sel.From[0].Name
	// 1. Check ORDER BY col <-> $query [ASC] LIMIT K (only when no WHERE, or let WHERE be checked via similarity/substring).
	if sel.Where == nil && sel.Limit != nil && len(sel.OrderBy) > 0 && !sel.OrderBy[0].Desc &&
		sel.OrderBy[0].Nulls != sqlast.WindowNullsFirst {
		if colPath, qExpr, ok := matchSidecarBinaryPathOperand(unwrapScalarCast(sel.OrderBy[0].Scalar), sqlast.ScalarVecL2Dist); ok && qExpr.Kind == sqlast.ScalarLiteral {
			qOp := qExpr.Value
			if (qOp.Kind == sqlast.OperandString || qOp.Kind == sqlast.OperandParam) &&
				(qOp.Kind != sqlast.OperandString || (len(qOp.Text) > 0 && qOp.Text[0] != '[' && qOp.Text[0] != '{')) {
				if constLim, limOrd, constOff, offOrd, limOK := parseSidecarLimitOffset(sel); limOK {
					p := &trgmQueryPlan{
						tableName:     tableName,
						colPath:       colPath,
						kind:          trgmQueryTopK,
						paramOrdinal:  -1,
						constLimit:    constLim,
						limitOrdinal:  limOrd,
						constOffset:   constOff,
						offsetOrdinal: offOrd,
					}
					if qOp.Kind == sqlast.OperandString {
						p.constText = qOp.Text
					} else {
						p.paramOrdinal = qOp.Ordinal
					}
					return p
				}
			}
		}
	}

	// 2. Check WHERE conjuncts for `col ILIKE/LIKE pattern` or `col % query`.
	if sel.Where == nil {
		return nil
	}
	var found *trgmQueryPlan
	sidecarWalkAndExprs(sel.Where, func(e *sqlast.Expr) bool {
		switch e.Kind {
		case sqlast.ExprLike:
			if !e.Negated && e.Path != nil && e.Path.Source == 0 && len(e.Path.Segments) > 0 {
				if e.Value.Kind == sqlast.OperandString || e.Value.Kind == sqlast.OperandParam {
					p := &trgmQueryPlan{
						tableName:       tableName,
						colPath:         string(e.Path.AppendPointer(nil)),
						kind:            trgmQuerySubstring,
						caseInsensitive: e.Insensitive,
						paramOrdinal:    -1,
					}
					if e.Value.Kind == sqlast.OperandString {
						p.constText = e.Value.Text
					} else {
						p.paramOrdinal = e.Value.Ordinal
					}
					found = p
					return true
				}
			}
		case sqlast.ExprScalarTruth:
			if colPath, qExpr, ok := matchSidecarBinaryPathOperand(unwrapScalarCast(e.ScalarLeft), sqlast.ScalarModulo); ok && qExpr.Kind == sqlast.ScalarLiteral {
				q := qExpr.Value
				if q.Kind == sqlast.OperandString || q.Kind == sqlast.OperandParam {
					p := &trgmQueryPlan{
						tableName:    tableName,
						colPath:      colPath,
						kind:         trgmQuerySimilar,
						paramOrdinal: -1,
					}
					if q.Kind == sqlast.OperandString {
						p.constText = q.Text
					} else {
						p.paramOrdinal = q.Ordinal
					}
					found = p
					return true
				}
			}
		}
		return false
	})
	return found
}

func (c *conn) trgmQuerySource(
	ctx context.Context,
	plan *trgmQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
	if plan == nil || c.db == nil || c.db.trgmIdx == nil || t == nil {
		return query.Source{}, false, nil
	}
	entry := c.db.trgmIdx.lookup(plan.tableName, plan.colPath)
	if entry == nil {
		return query.Source{}, false, nil
	}
	qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
	if !ok {
		return query.Source{}, false, nil
	}
	qStr := byteview.String(qBytes)
	sc := c.ensureSidecars()
	if sc.trgmScratch == nil {
		sc.trgmScratch = trgm.NewSearchScratch()
	}

	entry.mu.RLock()
	idx := entry.idx
	if idx == nil {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	var docIDs []uint64
	switch plan.kind {
	case trgmQuerySubstring:
		docIDs = idx.SearchSubstringInto(qStr, plan.caseInsensitive, nil, sc.trgmScratch)
	case trgmQuerySimilar:
		th, _ := c.effectiveTrgmSimilarityThreshold()
		hits := idx.SearchSimilarInto(qStr, th, nil, sc.trgmScratch)
		docIDs = sc.docIDs[:0]
		for i := range hits {
			docIDs = append(docIDs, hits[i].DocID)
		}
		sc.docIDs = docIDs
	case trgmQueryTopK:
		if len(qBytes) > 0 && (qBytes[0] == '[' || qBytes[0] == '{') {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		limit, ok := bindHNSWIntOperand(plan.constLimit, plan.limitOrdinal, args)
		if !ok {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		offset, ok := bindHNSWIntOperand(plan.constOffset, plan.offsetOrdinal, args)
		if !ok {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		if limit == 0 {
			entry.mu.RUnlock()
			return query.FromSnapshot(store.Snapshot{}), true, nil
		}
		k := limit + offset
		if k <= 0 {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		hits := idx.SearchTopKInto(qStr, k, nil, sc.trgmScratch)
		// Fall back if table has more rows than indexed (e.g. NULLs) and fewer than k hits.
		if len(hits) < k && t.collection != nil && idx.Len() < int(t.collection.Len()) {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		docIDs = sc.docIDs[:0]
		for i := range hits {
			docIDs = append(docIDs, hits[i].DocID)
		}
		sc.docIDs = docIDs
	default:
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}

	return c.materializeSidecarDocIDsSource(ctx, t, snap, &sc.snap, &entry.mu, entry.docIDToKey, entry.docIDDead, docIDs)
}
