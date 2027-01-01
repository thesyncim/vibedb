//go:build !noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb-corpus/rangeidx"
	"github.com/thesyncim/vibedb-ext/indexcodec"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

const rangeCatalogSidecarFilename = indexcodec.RangeCatalogSidecarFilename

var rangeMapMagic = indexcodec.RangeMapMagic

type rangeIndexMeta = indexcodec.RangeIndexMeta

type rangeIndexEntry struct {
	mu            sync.RWMutex
	meta          rangeIndexMeta
	vrngPath      string
	mapPath       string
	partPtrs      []vibejson.CompiledPointer
	rangePtr      vibejson.CompiledPointer
	hasRangePtr   bool
	wherePool     *compiledStmtPool
	rangeIdx      *rangeidx.RangeIndex
	partIdx       *rangeidx.PartitionedRangeIndex
	nextDocID     uint64
	docIDToKey    *bytemap.OrderedSlab // 1-based docID -> storage key (pointer-free)
	docIDDead     []uint64
	partSlab      *bytemap.OrderedSlab
	docPartSlot   []int32 // 1-based docID -> partSlab index + 1 (0 = empty)
	partDeadBytes int
	keyMap        *bytemap.Table[uint64]
	partBuf       []byte
	strBuf        []byte
	overlapBuf    []uint64
	dirty         bool
	dirtyOps      int
}

const rangeEntryExclude uint8 = 1 << 0

type rangeRegistry struct {
	sidecarRegistry[rangeIndexEntry]
}

func newRangeRegistry() *rangeRegistry {
	return &rangeRegistry{}
}

func (r *rangeRegistry) hasExcludes(tableName string) bool {
	if r == nil {
		return false
	}
	sp := r.snap.Load().findTable(tableName)
	return sp != nil && sp.flags&rangeEntryExclude != 0
}

func (r *rangeRegistry) tableExcludes(tableName string) sidecarEntrySlice[rangeIndexEntry] {
	if r == nil {
		return sidecarEntrySlice[rangeIndexEntry]{}
	}
	return r.snap.Load().flaggedTableEntries(tableName)
}

func (r *rangeRegistry) lookupGiST(tableName, colPath string) *rangeIndexEntry {
	if r == nil {
		return nil
	}
	entries := r.snap.Load().unflaggedTableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if e.meta.RangeColumn == colPath {
			return e
		}
	}
	return nil
}

func (r *rangeRegistry) addEntry(e *rangeIndexEntry) {
	var flags uint8
	if e.meta.Kind == "exclude" {
		flags = rangeEntryExclude
	}
	r.sidecarRegistry.addEntry(rangeRegistryKey(e.meta), e.meta.Table, flags, e)
}

func rangeRegistryKey(m rangeIndexMeta) string {
	if m.Kind == "exclude" {
		return m.Table + "\x00exclude\x00" + m.Name
	}
	return m.Name
}

func (r *rangeRegistry) removeByKey(key string) *rangeIndexEntry {
	return r.removeEntry(key)
}

func readRangeIndexMeta(e *rangeIndexEntry) rangeIndexMeta {
	e.mu.RLock()
	m := e.meta
	e.mu.RUnlock()
	return m
}

func cmpRangeIndexMeta(a, b rangeIndexMeta) int {
	if c := strings.Compare(a.Table, b.Table); c != 0 {
		return c
	}
	if c := strings.Compare(a.Kind, b.Kind); c != 0 {
		return c
	}
	return strings.Compare(a.Name, b.Name)
}

func (r *rangeRegistry) snapshotMetas() []rangeIndexMeta {
	return snapshotSidecarMetas(&r.sidecarRegistry, readRangeIndexMeta, cmpRangeIndexMeta)
}

func (d *database) rangeCatalogPath() string {
	return filepath.Join(d.dataDir, rangeCatalogSidecarFilename)
}

func (d *database) persistRangeCatalogLocked() error {
	if d.rangeIdx == nil {
		return nil
	}
	return persistSidecarCatalog(d, &d.rangeIdx.sidecarRegistry, d.rangeCatalogPath(), "range index catalog", readRangeIndexMeta, cmpRangeIndexMeta)
}

func newRangeIndexEntry(dataDir string, meta rangeIndexMeta, table *tableMeta) (*rangeIndexEntry, error) {
	partPtrs := make([]vibejson.CompiledPointer, len(meta.PartitionColumns))
	for i, col := range meta.PartitionColumns {
		ptr, err := vibejson.CompilePointer(col)
		if err != nil {
			return nil, fmt.Errorf("vibedb: invalid range partition column %q: %w", col, err)
		}
		partPtrs[i] = ptr
	}
	var rangePtr vibejson.CompiledPointer
	hasRangePtr := false
	if meta.RangeColumn != "" {
		ptr, err := vibejson.CompilePointer(meta.RangeColumn)
		if err != nil {
			return nil, fmt.Errorf("vibedb: invalid range column %q: %w", meta.RangeColumn, err)
		}
		rangePtr = ptr
		hasRangePtr = true
	}
	var wherePool *compiledStmtPool
	if strings.TrimSpace(meta.WhereSQL) != "" {
		wherePool = &compiledStmtPool{}
		wherePool.init("SELECT ("+meta.WhereSQL+") FROM _exclude_where", table)
	}
	e := &rangeIndexEntry{
		meta:        meta,
		vrngPath:    filepath.Join(dataDir, meta.FileBase+".vrng"),
		mapPath:     filepath.Join(dataDir, meta.FileBase+".vrmap"),
		partPtrs:    partPtrs,
		rangePtr:    rangePtr,
		hasRangePtr: hasRangePtr,
		wherePool:   wherePool,
		docIDToKey:  newDocIDKeySlab(1, 0),
		partSlab:    bytemap.NewOrderedSlab(0, 0),
		docPartSlot: make([]int32, 1),
		keyMap:      bytemap.NewTable[uint64](0),
	}
	if meta.Kind == "exclude" {
		e.partIdx = rangeidx.NewPartitionedRangeIndex()
	} else {
		e.rangeIdx = rangeidx.NewRangeIndex()
	}
	return e, nil
}

func (e *rangeIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.meta.Kind == "exclude" {
		if e.partIdx != nil {
			if err := e.partIdx.SaveToFile(e.vrngPath); err != nil {
				return fmt.Errorf("vibedb: save EXCLUDE range index %q: %w", e.meta.Name, err)
			}
		}
	} else {
		if e.rangeIdx != nil {
			if err := e.rangeIdx.SaveToFile(e.vrngPath); err != nil {
				return fmt.Errorf("vibedb: save GiST range index %q: %w", e.meta.Name, err)
			}
		}
	}
	if err := e.saveMapLocked(tableGen, syncDirFn); err != nil {
		return fmt.Errorf("vibedb: save range map %q: %w", e.meta.Name, err)
	}
	e.dirty = false
	e.dirtyOps = 0
	return nil
}

func (d *database) rangeRegistryLocked() (*rangeRegistry, error) {
	if d.rangeIdx != nil {
		return d.rangeIdx, nil
	}
	reg := newRangeRegistry()
	d.rangeIdx = reg
	if err := sidecarLoadCatalog(d, d.rangeCatalogPath(), "range index catalog",
		func(m rangeIndexMeta) string { return m.Table },
		func(m rangeIndexMeta) {
			_ = os.Remove(filepath.Join(d.dataDir, m.FileBase+".vrng"))
			_ = os.Remove(filepath.Join(d.dataDir, m.FileBase+".vrmap"))
		},
		func(meta rangeIndexMeta, t *table, tableGen uint64) error {
			entry, err := newRangeIndexEntry(d.dataDir, meta, t.meta)
			if err != nil {
				return err
			}
			loaded := false
			if meta.Kind == "exclude" {
				mapGen, nextID, idToKey, partSlab, docPartSlot, keyMap, mErr := loadRangeExcludeMapFile(entry.mapPath)
				if mErr == nil && mapGen == tableGen {
					if idx, oErr := rangeidx.OpenPartitionedRangeIndex(entry.vrngPath); oErr == nil {
						entry.partIdx = idx
						entry.nextDocID = nextID
						entry.docIDToKey = idToKey
						entry.partSlab = partSlab
						entry.docPartSlot = docPartSlot
						entry.keyMap = keyMap
						loaded = true
					}
				}
			} else {
				mapGen, nextID, idToKey, idDead, mErr := loadSidecarMapSlab(entry.mapPath, rangeMapMagic)
				if mErr == nil && mapGen == tableGen {
					if idx, oErr := rangeidx.OpenRangeIndex(entry.vrngPath); oErr == nil {
						entry.rangeIdx = idx
						entry.nextDocID = nextID
						entry.docIDToKey = idToKey
						entry.docIDDead = idDead
						entry.keyMap, _ = buildSidecarKeyToDocID(idToKey, idDead)
						loaded = true
					}
				}
			}
			if !loaded {
				if err := d.rebuildRangeEntryLocked(entry, t); err != nil {
					return err
				}
				_ = entry.persistLocked(tableGen, d.directorySync)
			}
			reg.addEntry(entry)
			return nil
		},
		d.persistRangeCatalogLocked,
	); err != nil {
		return nil, err
	}
	return reg, nil
}

func (pool *compiledStmtPool) evalRangeWhere(doc []byte) (bool, error) {
	if pool == nil {
		return true, nil
	}
	r, err := pool.acquire()
	if err != nil {
		return false, err
	}
	defer pool.release(r)
	r.rawSrc.Bind(doc)
	cursor, err := r.stmt.RunInto(&r.exec, query.FromValidatedRaw(&r.rawSrc), nil)
	if err != nil {
		return false, err
	}
	if !cursor.Next() {
		return false, nil
	}
	b, ok := cursor.Cell(0).Bool()
	return ok && b, nil
}

// extractTuple extracts (partKey, dateRange, include) for an exclude or
// gist range entry. include==false means the row is NULL/empty/filtered-out.
func (e *rangeIndexEntry) extractTuple(doc []byte) (partKey []byte, dr rangeidx.DateRange, include bool, err error) {
	if e.wherePool != nil {
		ok, wErr := e.wherePool.evalRangeWhere(doc)
		if wErr != nil || !ok {
			return nil, rangeidx.EmptyRange, false, wErr
		}
	}
	if e.meta.Kind == "exclude" && len(e.partPtrs) > 0 {
		var hasPart bool
		e.partBuf, hasPart, err = appendExcludePartitionKey(e.partBuf, doc, e.partPtrs)
		if err != nil || !hasPart {
			return nil, rangeidx.EmptyRange, false, err
		}
		partKey = e.partBuf
	}
	if !e.hasRangePtr {
		return partKey, sentinelEqualityRange, true, nil
	}
	var hasStr bool
	e.strBuf, hasStr, err = extractJSONStringBytes(e.rangePtr, doc, e.strBuf)
	if err != nil || !hasStr {
		return nil, rangeidx.EmptyRange, false, err
	}
	dr, err = rangeidx.ParseDateRange(e.strBuf)
	if err != nil {
		return nil, rangeidx.EmptyRange, false, err
	}
	if dr.IsEmpty() && e.meta.Kind == "exclude" {
		return nil, rangeidx.EmptyRange, false, nil
	}
	return partKey, dr, true, nil
}

func (d *database) rebuildRangeEntryLocked(e *rangeIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextDocID = 0
	e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
	e.docIDDead = e.docIDDead[:0]
	e.resetPartStorage()
	e.keyMap.Reset()
	if e.meta.Kind == "exclude" {
		e.partIdx = rangeidx.NewPartitionedRangeIndex()
	} else {
		e.rangeIdx = rangeidx.NewRangeIndex()
	}
	return t.forEachSnapshotRaw(func(key, doc []byte) error {
		partKey, dr, include, err := e.extractTuple(doc)
		if err != nil {
			if e.meta.Kind == "gist" {
				return nil // ignore malformed rows in non-constraint GiST index
			}
			return err
		}
		if !include {
			return nil
		}
		e.nextDocID++
		docID := e.nextDocID
		e.docIDToKey.Append(key)
		e.keyMap.Put(key, docID)
		if e.meta.Kind == "exclude" {
			e.setDocPart(docID, partKey)
			if err := e.partIdx.InsertChecked(partKey, docID, dr); err != nil {
				return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
			}
		} else {
			e.rangeIdx.Insert(docID, dr)
		}
		return nil
	})
}

// --- CREATE INDEX ... USING gist (range_col) ---------------------------------

func (c *conn) execRangeGiSTIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	var reg *rangeRegistry
	meta := rangeIndexMeta{
		Kind:        "gist",
		Table:       ddl.tableName,
		Name:        ddl.indexName,
		RangeColumn: ddl.colPath,
		FileBase:    sidecarFileBase("rnggist", ddl.tableName, ddl.indexName),
	}
	return sidecarCreateIndex(ctx, c, ddl,
		func() (bool, error) {
			var err error
			reg, err = c.db.rangeRegistryLocked()
			if err != nil {
				return false, err
			}
			return reg.hasIndexName(ddl.indexName), nil
		},
		func(t *table, tableGen uint64) (*rangeIndexEntry, []string, error) {
			entry, err := newRangeIndexEntry(c.db.dataDir, meta, t.meta)
			if err != nil {
				return nil, nil, err
			}
			if err := c.db.rebuildRangeEntryLocked(entry, t); err != nil {
				return nil, nil, err
			}
			if err := entry.persistLocked(tableGen, c.db.directorySync); err != nil {
				return nil, nil, err
			}
			return entry, []string{entry.vrngPath, entry.mapPath}, nil
		},
		func(entry *rangeIndexEntry) { reg.addEntry(entry) },
		func() { reg.removeByKey(rangeRegistryKey(meta)) },
		c.db.persistRangeCatalogLocked,
	)
}

func (d *database) tryDropRangeIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.rangeIdx == nil {
		return false, nil
	}
	return tryDropSidecarIndex(d, &d.rangeIdx.sidecarRegistry, drop.Name, d.persistRangeCatalogLocked, d.rangeIdx.addEntry, func(e *rangeIndexEntry) []string {
		return []string{e.vrngPath, e.mapPath}
	})
}

// --- Live Mutation Maintenance -----------------------------------------------

func (e *rangeIndexEntry) upsertDocLocked(key string, doc []byte) {
	partKey, dr, include, err := e.extractTuple(doc)
	if err != nil || !include {
		e.deleteKeyLocked(key)
		return
	}
	keyBytes := byteview.Bytes(key)
	if oldID, exists := e.keyMap.Get(keyBytes); exists {
		if e.meta.Kind == "exclude" {
			oldPart := e.getDocPart(oldID)
			e.partIdx.Delete(oldPart, oldID)
			e.partIdx.Insert(partKey, oldID, dr)
			e.setDocPart(oldID, partKey)
		} else {
			e.rangeIdx.Update(oldID, dr)
		}
		e.dirty = true
		e.dirtyOps++
		return
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(keyBytes)
	e.keyMap.Put(keyBytes, docID)
	if e.meta.Kind == "exclude" {
		e.setDocPart(docID, partKey)
		e.partIdx.Insert(partKey, docID, dr)
	} else {
		e.rangeIdx.Insert(docID, dr)
	}
	e.dirty = true
	e.dirtyOps++
}

func (e *rangeIndexEntry) deleteKeyLocked(key string) {
	keyBytes := byteview.Bytes(key)
	oldID, exists := e.keyMap.Delete(keyBytes)
	if !exists {
		return
	}
	if e.docIDToKey != nil && int(oldID) < e.docIDToKey.Len() {
		e.docIDDead = bitsetSet(e.docIDDead, oldID)
	}
	if e.meta.Kind == "exclude" {
		e.partIdx.Delete(e.getDocPart(oldID), oldID)
		if int(oldID) < len(e.docPartSlot) {
			e.setDocPart(oldID, nil)
		}
	} else {
		e.rangeIdx.Delete(oldID)
	}
	e.dirty = true
	e.dirtyOps++
}

func (d *database) maybeFlushRangeEntryLocked(e *rangeIndexEntry, t *table) {
	sidecarMaybeFlush(d, &e.dirty, &e.dirtyOps, t, func(g uint64) error { return e.persistLocked(g, d.directorySync) })
}

func (d *database) rangeOps() sidecarOps[rangeIndexEntry] {
	return sidecarOps[rangeIndexEntry]{
		lock:          func(e *rangeIndexEntry) { e.mu.Lock() },
		unlock:        func(e *rangeIndexEntry) { e.mu.Unlock() },
		del:           (*rangeIndexEntry).deleteKeyLocked,
		upsert:        (*rangeIndexEntry).upsertDocLocked,
		rebuild:       d.rebuildRangeEntryLocked,
		markTruncated: func(e *rangeIndexEntry) { e.dirty = true; e.dirtyOps = sidecarFlushDirtyThreshold },
		after:         d.maybeFlushRangeEntryLocked,
	}
}

func (d *database) rangeOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.rangeIdx != nil {
		d.rangeOps().onPutSeeds(&d.rangeIdx.sidecarRegistry, tableName, t, seeds)
	}
}

func (r *rangeRegistry) tableHasDirtyColumn(tableName, colName string) bool {
	if r == nil || !r.hasTableEntries(tableName) {
		return false
	}
	entries := r.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if e.meta.WhereSQL != "" {
			return true
		}
		if len(e.meta.RangeColumn) == len(colName)+1 && e.meta.RangeColumn[0] == '/' && e.meta.RangeColumn[1:] == colName {
			return true
		}
		for _, p := range e.meta.PartitionColumns {
			if len(p) == len(colName)+1 && p[0] == '/' && p[1:] == colName {
				return true
			}
		}
	}
	return false
}

func (d *database) rangeOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.rangeIdx != nil {
		d.rangeOps().onDeleteKeys(&d.rangeIdx.sidecarRegistry, tableName, t, keys)
	}
}

func (d *database) rangeOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.rangeIdx != nil {
		d.rangeOps().onTxTableCommit(&d.rangeIdx.sidecarRegistry, tableName, t, state)
	}
}

func (d *database) rangeOnFKEditsLocked(tableName string, t *table, tp *fkTablePlan) {
	if d.rangeIdx != nil {
		d.rangeOps().onFKEdits(&d.rangeIdx.sidecarRegistry, tableName, t, tp)
	}
}

func (d *database) rangeOnTruncateTableLocked(tableName string, t *table) {
	if d.rangeIdx == nil {
		return
	}
	sidecarOnTruncateTable(&d.rangeIdx.sidecarRegistry, tableName, t, func(e *rangeIndexEntry, tableGen uint64) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
		e.docIDDead = nil
		e.resetPartStorage()
		e.keyMap.Reset()
		if e.meta.Kind == "exclude" {
			e.partIdx = rangeidx.NewPartitionedRangeIndex()
		} else {
			e.rangeIdx = rangeidx.NewRangeIndex()
		}
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	})
}

func (d *database) rangeOnDropTableLocked(tableName string) {
	if d.rangeIdx == nil {
		return
	}
	sidecarDropTableEntries(&d.rangeIdx.sidecarRegistry, tableName,
		func(e *rangeIndexEntry) string { return rangeRegistryKey(e.meta) },
		func(e *rangeIndexEntry) { _ = os.Remove(e.vrngPath); _ = os.Remove(e.mapPath) },
		d.persistRangeCatalogLocked,
	)
}

func (d *database) rangeOnRenameTableLocked(oldName, newName string) {
	if d.rangeIdx == nil {
		return
	}
	sidecarRenameTableEntries(&d.rangeIdx.sidecarRegistry, oldName, newName,
		func(e *rangeIndexEntry) string {
			e.mu.Lock()
			e.meta.Table = newName
			key := rangeRegistryKey(e.meta)
			e.mu.Unlock()
			return key
		},
		d.persistRangeCatalogLocked,
	)
}

func (d *database) excludeConstraintReferencesColumnLocked(tableName, colPath string) (string, bool) {
	if d.rangeIdx == nil || !d.rangeIdx.hasExcludes(tableName) {
		return "", false
	}
	colName := strings.TrimPrefix(colPath, "/")
	excludes := d.rangeIdx.tableExcludes(tableName)
	for i := range excludes.len() {
		e := excludes.at(i)
		e.mu.RLock()
		meta := e.meta
		e.mu.RUnlock()
		if meta.RangeColumn == colPath || slices.Contains(meta.PartitionColumns, colPath) ||
			(meta.WhereSQL != "" && CheckReferencesColumn(meta.WhereSQL, colName)) {
			return meta.Name, true
		}
	}
	return "", false
}

func (d *database) rangeOnDropColumnLocked(tableName, colPath string) {
	if d.rangeIdx == nil {
		return
	}
	sidecarDropColumnEntries(&d.rangeIdx.sidecarRegistry, tableName,
		func(e *rangeIndexEntry) bool { return e.meta.Kind != "exclude" && e.meta.RangeColumn == colPath },
		func(e *rangeIndexEntry) string { return rangeRegistryKey(e.meta) },
		func(e *rangeIndexEntry) { _ = os.Remove(e.vrngPath); _ = os.Remove(e.mapPath) },
		d.persistRangeCatalogLocked,
	)
}

func (d *database) rangeRebuildColumnLocked(tableName string, t *table, colPath string) {
	if d.rangeIdx == nil || t == nil || t.collection == nil {
		return
	}
	colName := strings.TrimPrefix(colPath, "/")
	sidecarVisitTableEntries(&d.rangeIdx.sidecarRegistry, tableName, func(e *rangeIndexEntry) {
		if e.meta.RangeColumn == colPath || slices.Contains(e.meta.PartitionColumns, colPath) ||
			(e.meta.WhereSQL != "" && CheckReferencesColumn(e.meta.WhereSQL, colName)) {
			_ = d.rebuildRangeEntryLocked(e, t)
		}
	})
}

func (d *database) flushRangeIndexesLocked() error {
	if d.rangeIdx == nil {
		return nil
	}
	return flushSidecarIndexes(d, &d.rangeIdx.sidecarRegistry, func(e *rangeIndexEntry) string { return e.meta.Table }, func(e *rangeIndexEntry, tableGen uint64) error {
		e.mu.Lock()
		defer e.mu.Unlock()
		if !e.dirty {
			return nil
		}
		return e.persistLocked(tableGen, d.directorySync)
	})
}

// --- GiST Range Query Pushdown (@>, &&, <@) ----------------------------------

type rangeQueryOp uint8

const (
	rangeOpContains    rangeQueryOp = iota + 1 // col @> date OR col @> range
	rangeOpOverlaps                            // col && range
	rangeOpContainedBy                         // col <@ range
)

type rangeQueryPlan struct {
	tableName    string
	colPath      string
	op           rangeQueryOp
	constText    string
	paramOrdinal int // -1 when constText is used
}

func compileRangeQueryPlan(sel *sqlast.SelectStmt) *rangeQueryPlan {
	if sel == nil || sel.Where == nil || len(sel.From) != 1 {
		return nil
	}
	var found *rangeQueryPlan
	sidecarWalkAndExprs(sel.Where, func(e *sqlast.Expr) bool {
		if p := matchRangeExpr(sel.From[0].Name, e); p != nil {
			found = p
			return true
		}
		return false
	})
	return found
}

func matchRangeExpr(tableName string, e *sqlast.Expr) *rangeQueryPlan {
	switch e.Kind {
	case sqlast.ExprContains:
		if e.Path != nil && e.Path.Source == 0 && len(e.Path.Segments) > 0 {
			if p := planFromOperand(tableName, string(e.Path.AppendPointer(nil)), rangeOpContains, e.Value); p != nil {
				return p
			}
		}
	case sqlast.ExprScalarTruth:
		sc := unwrapScalarCast(e.ScalarLeft)
		if sc == nil {
			return nil
		}
		if colPath, q, ok := matchSidecarBinaryPathOperand(sc, sqlast.ScalarOverlaps); ok && q.Kind == sqlast.ScalarLiteral {
			return planFromOperand(tableName, colPath, rangeOpOverlaps, q.Value)
		}
		if sc.Kind == sqlast.ScalarFunc && len(sc.Whens) == 2 {
			var op rangeQueryOp
			var fold foldBuffer
			switch fold.lower(sc.Value.Text) {
			case "daterange_contains_date", "daterange_contains_range":
				op = rangeOpContains
			case "daterange_overlaps":
				op = rangeOpOverlaps
			default:
				return nil
			}
			a0 := unwrapScalarCast(sc.Whens[0].Result)
			a1 := unwrapScalarCast(sc.Whens[1].Result)
			if a0 != nil && a1 != nil && a0.Kind == sqlast.ScalarPath && a0.Path != nil && a0.Path.Source == 0 && a1.Kind == sqlast.ScalarLiteral {
				return planFromOperand(tableName, string(a0.Path.AppendPointer(nil)), op, a1.Value)
			}
		}
	}
	return nil
}

func planFromOperand(tableName, colPath string, op rangeQueryOp, val sqlast.Operand) *rangeQueryPlan {
	switch val.Kind {
	case sqlast.OperandString, sqlast.OperandJSON:
		return &rangeQueryPlan{
			tableName:    tableName,
			colPath:      colPath,
			op:           op,
			constText:    val.Text,
			paramOrdinal: -1,
		}
	case sqlast.OperandParam:
		return &rangeQueryPlan{
			tableName:    tableName,
			colPath:      colPath,
			op:           op,
			paramOrdinal: val.Ordinal,
		}
	default:
		return nil
	}
}

func (c *conn) rangeQuerySource(
	ctx context.Context,
	plan *rangeQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
	if plan == nil || c.db == nil || c.db.rangeIdx == nil || t == nil {
		return query.Source{}, false, nil
	}
	entry := c.db.rangeIdx.lookupGiST(plan.tableName, plan.colPath)
	if entry == nil {
		return query.Source{}, false, nil
	}
	qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
	if !ok || len(qBytes) == 0 {
		return query.Source{}, false, nil
	}
	sc := c.ensureSidecars()

	entry.mu.RLock()
	idx := entry.rangeIdx
	if idx == nil {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	var docIDs []uint64
	switch plan.op {
	case rangeOpContains:
		if day, err := rangeidx.ParseDate(qBytes); err == nil {
			docIDs = idx.LookupPointInto(day, sc.docIDs[:0])
		} else if dr, err := rangeidx.ParseDateRange(qBytes); err == nil {
			docIDs = idx.LookupContainsRangeInto(dr, sc.docIDs[:0])
		} else {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
	case rangeOpOverlaps:
		dr, err := rangeidx.ParseDateRange(qBytes)
		if err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		docIDs = idx.LookupOverlapInto(dr, sc.docIDs[:0])
	case rangeOpContainedBy:
		dr, err := rangeidx.ParseDateRange(qBytes)
		if err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		docIDs = idx.LookupContainedByInto(dr, sc.docIDs[:0])
	default:
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	sc.docIDs = docIDs
	return c.materializeSidecarDocIDsSource(ctx, t, snap, &sc.snap, &entry.mu, entry.docIDToKey, entry.docIDDead, docIDs)
}
