//go:build !noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const rangeCatalogSidecarFilename = "range_indexes.json"

var rangeMapMagic = [8]byte{'V', 'R', 'M', 'A', 'P', '0', '0', '1'}

type rangeIndexMeta struct {
	Kind             string   `json:"kind"` // "exclude" or "gist"
	Table            string   `json:"table"`
	Name             string   `json:"name"`
	PartitionColumns []string `json:"partition_columns,omitempty"` // WITH = pointers
	RangeColumn      string   `json:"range_column,omitempty"`      // WITH && or gist column pointer
	WhereSQL         string   `json:"where_sql,omitempty"`
	FileBase         string   `json:"file_base"`
}

type rangeCatalogFile struct {
	Version int              `json:"version"`
	Indexes []rangeIndexMeta `json:"indexes,omitempty"`
}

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

func (r *rangeRegistry) hasIndexName(name string) bool {
	if r == nil {
		return false
	}
	return r.snap.Load().findName(name) != nil
}

func (r *rangeRegistry) hasTableEntries(tableName string) bool {
	if r == nil {
		return false
	}
	return r.snap.Load().findTable(tableName) != nil
}

func (r *rangeRegistry) hasExcludes(tableName string) bool {
	if r == nil {
		return false
	}
	sp := r.snap.Load().findTable(tableName)
	return sp != nil && sp.flags&rangeEntryExclude != 0
}

func (r *rangeRegistry) tableEntries(tableName string) sidecarEntrySlice[rangeIndexEntry] {
	if r == nil {
		return sidecarEntrySlice[rangeIndexEntry]{}
	}
	return r.snap.Load().tableEntries(tableName)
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
	r.mu.Lock()
	r.addLocked(rangeRegistryKey(e.meta), e.meta.Table, flags, e)
	r.mu.Unlock()
}

func rangeRegistryKey(m rangeIndexMeta) string {
	if m.Kind == "exclude" {
		return m.Table + "\x00exclude\x00" + m.Name
	}
	return m.Name
}

func (r *rangeRegistry) removeByKey(key string) *rangeIndexEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.removeLocked(key)
}

func (r *rangeRegistry) snapshotMetas() []rangeIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]rangeIndexMeta, 0, len(r.entries))
	for i := range r.entries {
		e := r.entries[i].entry
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b rangeIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (d *database) rangeCatalogPath() string {
	return filepath.Join(d.dataDir, rangeCatalogSidecarFilename)
}

func (d *database) persistRangeCatalogLocked() error {
	if d.rangeIdx == nil {
		return nil
	}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create directory for range index catalog: %w", err)
	}
	payload, err := json.Marshal(rangeCatalogFile{
		Version: 1,
		Indexes: d.rangeIdx.snapshotMetas(),
	})
	if err != nil {
		return fmt.Errorf("vibedb: encode range index catalog: %w", err)
	}
	return atomicWriteFile(d.rangeCatalogPath(), payload, d.directorySync)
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

	raw, err := os.ReadFile(d.rangeCatalogPath())
	if os.IsNotExist(err) {
		return reg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: read range index catalog: %w", err)
	}
	var cat rangeCatalogFile
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("vibedb: decode range index catalog: %w", err)
	}
	pruned := false
	for _, meta := range cat.Indexes {
		t, exists := d.tables.find(meta.Table)
		if !exists {
			pruned = true
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vrng"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vrmap"))
			continue
		}
		entry, err := newRangeIndexEntry(d.dataDir, meta, t.meta)
		if err != nil {
			return nil, err
		}
		var tableGen uint64
		if t.collection != nil {
			tableGen = t.collection.Generation()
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
					n := idToKey.Len()
					km := bytemap.NewTable[uint64](n)
					for i := 1; i < n; i++ {
						if k := docIDSlabKey(idToKey, idDead, uint64(i)); len(k) > 0 {
							km.Put(k, uint64(i))
						}
					}
					entry.keyMap = km
					loaded = true
				}
			}
		}
		if !loaded {
			if err := d.rebuildRangeEntryLocked(entry, t); err != nil {
				return nil, err
			}
			_ = entry.persistLocked(tableGen, d.directorySync)
		}
		reg.addEntry(entry)
	}
	if pruned {
		_ = d.persistRangeCatalogLocked()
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
	if dr.IsEmpty() {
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
	if t == nil || t.collection == nil {
		return nil
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	return t.rangeSnapshotRaw(snap, limits.MaxKeyBytes, func(key, doc []byte) error {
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
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables.find(ddl.tableName)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.rangeRegistryLocked()
	if err != nil {
		return nil, err
	}
	if reg.hasIndexName(ddl.indexName) || c.db.sidecarIndexNameExistsLocked(ddl.indexName) ||
		(c.db.hnsw != nil && c.db.hnsw.hasIndexName(ddl.indexName)) {
		if ddl.ifNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, ddl.indexName)
	}
	if t.meta.hasIndexName(ddl.indexName) {
		if ddl.ifNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, ddl.indexName)
	}
	meta := rangeIndexMeta{
		Kind:        "gist",
		Table:       ddl.tableName,
		Name:        ddl.indexName,
		RangeColumn: ddl.colPath,
		FileBase:    sidecarFileBase("rnggist", ddl.tableName, ddl.indexName),
	}
	entry, err := newRangeIndexEntry(c.db.dataDir, meta, t.meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildRangeEntryLocked(entry, t); err != nil {
		return nil, err
	}
	var tableGen uint64
	if t.collection != nil {
		tableGen = t.collection.Generation()
	}
	if err := entry.persistLocked(tableGen, c.db.directorySync); err != nil {
		return nil, err
	}
	reg.addEntry(entry)
	if err := c.db.persistRangeCatalogLocked(); err != nil {
		reg.removeByKey(rangeRegistryKey(meta))
		_ = os.Remove(entry.vrngPath)
		_ = os.Remove(entry.mapPath)
		return nil, err
	}
	c.db.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) tryDropRangeIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.rangeIdx == nil {
		return false, nil
	}
	removed := d.rangeIdx.removeByKey(drop.Name)
	if removed == nil {
		return false, nil
	}
	if err := d.persistRangeCatalogLocked(); err != nil {
		d.rangeIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vrngPath)
	_ = os.Remove(removed.mapPath)
	d.advanceLayoutEpochLocked()
	return true, nil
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
		if oldPart := e.getDocPart(oldID); len(oldPart) > 0 {
			e.partIdx.Delete(oldPart, oldID)
		}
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
	if !e.dirty || e.dirtyOps < sidecarFlushDirtyThreshold {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	_ = e.persistLocked(tableGen, d.directorySync)
}

func (d *database) rangeOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.rangeIdx == nil || len(seeds) == 0 || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	entries := d.rangeIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		for i := range seeds {
			e.upsertDocLocked(seeds[i].key, seeds[i].document)
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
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
	if d.rangeIdx == nil || len(keys) == 0 || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	entries := d.rangeIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.rangeIdx == nil || state == nil || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	entries := d.rangeIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if state.truncated {
			_ = d.rebuildRangeEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			d.maybeFlushRangeEntryLocked(e, t)
			e.mu.Unlock()
			continue
		}
		e.mu.Lock()
		for wi := range state.writes.count() {
			k, mut := state.writes.at(wi)
			if !mut.existed && mut.remove {
				continue
			}
			if mut.remove || len(mut.document()) == 0 {
				e.deleteKeyLocked(k)
			} else {
				e.upsertDocLocked(k, mut.document())
			}
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnFKEditsLocked(tableName string, t *table, tp *fkTablePlan) {
	if d.rangeIdx == nil || tp == nil || len(tp.edits) == 0 || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	entries := d.rangeIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		for i := range tp.edits {
			ed := &tp.edits[i]
			if !ed.existed && ed.remove {
				continue
			}
			k := tp.KeyString(i)
			if ed.remove || len(ed.newDoc) == 0 {
				e.deleteKeyLocked(k)
			} else {
				e.upsertDocLocked(k, ed.newDoc)
			}
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnTruncateTableLocked(tableName string, t *table) {
	if d.rangeIdx == nil || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	entries := d.rangeIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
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
	}
}

func (d *database) rangeOnDropTableLocked(tableName string) {
	if d.rangeIdx == nil || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	entries := d.rangeIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		d.rangeIdx.removeByKey(rangeRegistryKey(e.meta))
		_ = os.Remove(e.vrngPath)
		_ = os.Remove(e.mapPath)
	}
	_ = d.persistRangeCatalogLocked()
}

func (d *database) flushRangeIndexesLocked() error {
	if d.rangeIdx == nil {
		return nil
	}
	entries := d.rangeIdx.snapshotEntries()
	var firstErr error
	for _, e := range entries {
		t := d.tables.get(e.meta.Table)
		var tableGen uint64
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		e.mu.Lock()
		if e.dirty {
			if err := e.persistLocked(tableGen, d.directorySync); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		e.mu.Unlock()
	}
	return firstErr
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
	var walk func(e *sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil || found != nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				walk(kid)
			}
			return
		}
		if p := matchRangeExpr(sel.From[0].Name, e); p != nil {
			found = p
		}
	}
	walk(sel.Where)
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
		if sc.Kind == sqlast.ScalarBinary && sc.Op == sqlast.ScalarOverlaps {
			l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
			if l != nil && r != nil {
				if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && r.Kind == sqlast.ScalarLiteral {
					return planFromOperand(tableName, string(l.Path.AppendPointer(nil)), rangeOpOverlaps, r.Value)
				}
				if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && l.Kind == sqlast.ScalarLiteral {
					return planFromOperand(tableName, string(r.Path.AppendPointer(nil)), rangeOpOverlaps, l.Value)
				}
			}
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

	if len(docIDs) == 0 {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	if t.collection == nil && snap == nil {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	var ownSnap bool
	if snap == nil {
		if err := t.collection.SnapshotInto(&sc.snap); err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, err
		}
		snap = &sc.snap
		ownSnap = true
	}
	if ownSnap {
		defer sc.snap.Close()
	}
	src, err := c.materializeDocIDSlabToSegment(ctx, t, snap, entry.docIDToKey, entry.docIDDead, docIDs)
	entry.mu.RUnlock()
	if err != nil {
		return query.Source{}, false, err
	}
	return src, true, nil
}
