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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/trgm"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const trgmCatalogSidecarFilename = "trgm_indexes.json"

var trgmMapMagic = [8]byte{'V', 'T', 'M', 'A', 'P', '0', '0', '1'}

type (
	trgmSearchScratchPtr = *trgm.SearchScratch
	trgmHitSlice         = []trgm.Hit
)

type trgmIndexMeta struct {
	Table         string `json:"table"`
	Name          string `json:"name"`
	ColumnPath    string `json:"column_path"`
	CaseSensitive bool   `json:"case_sensitive,omitempty"`
	Unaccent      bool   `json:"unaccent,omitempty"`
	FileBase      string `json:"file_base"`
}

type trgmCatalogFile struct {
	Version int             `json:"version"`
	Indexes []trgmIndexMeta `json:"indexes,omitempty"`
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

type trgmRegistrySnap struct {
	byName  map[string]*trgmIndexEntry
	byTable map[string][]*trgmIndexEntry
}

type trgmRegistry struct {
	mu      sync.RWMutex
	snap    atomic.Pointer[trgmRegistrySnap]
	byName  map[string]*trgmIndexEntry
	byTable map[string][]*trgmIndexEntry
}

func (r *trgmRegistry) publishLocked() {
	if len(r.byName) == 0 {
		r.snap.Store(nil)
		return
	}
	byName := make(map[string]*trgmIndexEntry, len(r.byName))
	for k, v := range r.byName {
		byName[k] = v
	}
	var byTable map[string][]*trgmIndexEntry
	if len(r.byTable) != 0 {
		byTable = make(map[string][]*trgmIndexEntry, len(r.byTable))
		for k, v := range r.byTable {
			cp := make([]*trgmIndexEntry, len(v))
			copy(cp, v)
			byTable[k] = cp[:len(cp):len(cp)]
		}
	}
	r.snap.Store(&trgmRegistrySnap{byName: byName, byTable: byTable})
}

func newTrgmRegistry() *trgmRegistry {
	return &trgmRegistry{
		byName:  make(map[string]*trgmIndexEntry),
		byTable: make(map[string][]*trgmIndexEntry),
	}
}

func (r *trgmRegistry) hasIndexName(name string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	_, ok := snap.byName[name]
	return ok
}

func (r *trgmRegistry) hasTableIndexes(tableName string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	return len(snap.byTable[tableName]) > 0
}

func (r *trgmRegistry) tableEntries(tableName string) []*trgmIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.byTable[tableName]
}

func (r *trgmRegistry) lookup(tableName, colPath string) *trgmIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	for _, e := range snap.byTable[tableName] {
		if e.meta.ColumnPath == colPath {
			return e
		}
	}
	return nil
}

func (r *trgmRegistry) addEntry(e *trgmIndexEntry) {
	r.mu.Lock()
	r.byName[e.meta.Name] = e
	r.byTable[e.meta.Table] = append(r.byTable[e.meta.Table], e)
	r.publishLocked()
	r.mu.Unlock()
}

func (r *trgmRegistry) removeEntry(name string) *trgmIndexEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.byName[name]
	if !ok {
		return nil
	}
	delete(r.byName, name)
	list := r.byTable[e.meta.Table]
	for i := range list {
		if list[i] == e {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(r.byTable, e.meta.Table)
	} else {
		r.byTable[e.meta.Table] = list
	}
	r.publishLocked()
	return e
}

func (r *trgmRegistry) snapshotMetas() []trgmIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.byName) == 0 {
		return nil
	}
	out := make([]trgmIndexMeta, 0, len(r.byName))
	for _, e := range r.byName {
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b trgmIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (d *database) trgmCatalogPath() string {
	return filepath.Join(d.dataDir, trgmCatalogSidecarFilename)
}

func (d *database) persistTrgmCatalogLocked() error {
	if d.trgmIdx == nil {
		return nil
	}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create directory for trgm index catalog: %w", err)
	}
	payload, err := json.Marshal(trgmCatalogFile{
		Version: 1,
		Indexes: d.trgmIdx.snapshotMetas(),
	})
	if err != nil {
		return fmt.Errorf("vibedb: encode trgm index catalog: %w", err)
	}
	return atomicWriteFile(d.trgmCatalogPath(), payload, d.directorySync)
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

	raw, err := os.ReadFile(d.trgmCatalogPath())
	if os.IsNotExist(err) {
		return reg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: read trgm index catalog: %w", err)
	}
	var cat trgmCatalogFile
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("vibedb: decode trgm index catalog: %w", err)
	}
	pruned := false
	for _, meta := range cat.Indexes {
		t, exists := d.tables[meta.Table]
		if !exists {
			pruned = true
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vtrgm"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vtmap"))
			continue
		}
		entry, err := newTrgmIndexEntry(d.dataDir, meta)
		if err != nil {
			return nil, err
		}
		var tableGen uint64
		if t.collection != nil {
			tableGen = t.collection.Generation()
		}
		loaded := false
		mapGen, nextID, idToKey, idDead, mErr := loadSidecarMapSlab(entry.mapPath, trgmMapMagic)
		if mErr == nil && mapGen == tableGen {
			if idx, oErr := trgm.Open(entry.vtrgmPath); oErr == nil {
				entry.idx = idx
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
				entry.keyToDocID = km
				loaded = true
			}
		}
		if !loaded {
			if err := d.rebuildTrgmEntryLocked(entry, t); err != nil {
				return nil, err
			}
			_ = entry.persistLocked(tableGen, d.directorySync)
		}
		reg.addEntry(entry)
	}
	if pruned {
		_ = d.persistTrgmCatalogLocked()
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
	if t == nil || t.collection == nil {
		return nil
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	if err := rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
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
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables[ddl.tableName]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.trgmRegistryLocked()
	if err != nil {
		return nil, err
	}
	if reg.hasIndexName(ddl.indexName) || c.db.sidecarIndexNameExistsLocked(ddl.indexName) ||
		(c.db.hnsw != nil && c.db.hnsw.byName[ddl.indexName] != nil) {
		if ddl.ifNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, ddl.indexName)
	}
	if tableMetaHasIndexName(t.meta, ddl.indexName) {
		if ddl.ifNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, ddl.indexName)
	}
	meta := trgmIndexMeta{
		Table:      ddl.tableName,
		Name:       ddl.indexName,
		ColumnPath: ddl.colPath,
		FileBase:   sidecarFileBase("trgm", ddl.tableName, ddl.indexName),
	}
	for _, p := range ddl.withParams {
		switch {
		case sota5EqFoldASCII(p.Name, "unaccent"):
			meta.Unaccent = sota5EqFoldASCII(p.Value, "true") || sota5EqFoldASCII(p.Value, "on") || p.Value == "1"
		case sota5EqFoldASCII(p.Name, "case_sensitive"):
			meta.CaseSensitive = sota5EqFoldASCII(p.Value, "true") || sota5EqFoldASCII(p.Value, "on") || p.Value == "1"
		}
	}
	entry, err := newTrgmIndexEntry(c.db.dataDir, meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildTrgmEntryLocked(entry, t); err != nil {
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
	if err := c.db.persistTrgmCatalogLocked(); err != nil {
		reg.removeEntry(meta.Name)
		_ = os.Remove(entry.vtrgmPath)
		_ = os.Remove(entry.mapPath)
		return nil, err
	}
	c.db.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) tryDropTrgmIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.trgmIdx == nil {
		return false, nil
	}
	removed := d.trgmIdx.removeEntry(drop.Name)
	if removed == nil {
		return false, nil
	}
	if err := d.persistTrgmCatalogLocked(); err != nil {
		d.trgmIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vtrgmPath)
	_ = os.Remove(removed.mapPath)
	d.advanceLayoutEpochLocked()
	return true, nil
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
	if !e.dirty || e.dirtyOps < sidecarFlushDirtyThreshold {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	_ = e.persistLocked(tableGen, d.directorySync)
}

func (d *database) trgmOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.trgmIdx == nil || len(seeds) == 0 || !d.trgmIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.trgmIdx.tableEntries(tableName) {
		e.mu.Lock()
		for i := range seeds {
			e.upsertDocLocked(seeds[i].key, seeds[i].document)
		}
		d.maybeFlushTrgmEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) trgmOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.trgmIdx == nil || len(keys) == 0 || !d.trgmIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.trgmIdx.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		d.maybeFlushTrgmEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) trgmOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.trgmIdx == nil || state == nil || !d.trgmIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.trgmIdx.tableEntries(tableName) {
		if state.truncated {
			_ = d.rebuildTrgmEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			d.maybeFlushTrgmEntryLocked(e, t)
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
		d.maybeFlushTrgmEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) trgmOnFKEditsLocked(tableName string, t *table, keys []string, edits map[string]*fkPlannedEdit) {
	if d.trgmIdx == nil || len(keys) == 0 || !d.trgmIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.trgmIdx.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			ed := edits[k]
			if ed == nil || (!ed.existed && ed.remove) {
				continue
			}
			if ed.remove || len(ed.newDoc) == 0 {
				e.deleteKeyLocked(k)
			} else {
				e.upsertDocLocked(k, ed.newDoc)
			}
		}
		d.maybeFlushTrgmEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) trgmOnTruncateTableLocked(tableName string, t *table) {
	if d.trgmIdx == nil || !d.trgmIdx.hasTableIndexes(tableName) {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	for _, e := range d.trgmIdx.tableEntries(tableName) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
		e.docIDDead = nil
		e.keyToDocID = bytemap.NewTable[uint64](0)
		e.idx = trgm.New(trgm.Config{CaseSensitive: e.meta.CaseSensitive, Unaccent: e.meta.Unaccent})
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) trgmOnDropTableLocked(tableName string) {
	if d.trgmIdx == nil || !d.trgmIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.trgmIdx.tableEntries(tableName)
	for _, e := range entries {
		d.trgmIdx.removeEntry(e.meta.Name)
		_ = os.Remove(e.vtrgmPath)
		_ = os.Remove(e.mapPath)
	}
	_ = d.persistTrgmCatalogLocked()
}

func (d *database) flushTrgmIndexesLocked() error {
	if d.trgmIdx == nil {
		return nil
	}
	d.trgmIdx.mu.RLock()
	entries := make([]*trgmIndexEntry, 0, len(d.trgmIdx.byName))
	for _, e := range d.trgmIdx.byName {
		entries = append(entries, e)
	}
	d.trgmIdx.mu.RUnlock()
	var firstErr error
	for _, e := range entries {
		t := d.tables[e.meta.Table]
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
	if sel == nil || len(sel.From) != 1 {
		return nil
	}
	tableName := sel.From[0].Name
	// 1. Check ORDER BY col <-> $query [ASC] LIMIT K (only when no WHERE, or let WHERE be checked via similarity/substring).
	if sel.Where == nil && sel.Limit != nil && len(sel.OrderBy) > 0 && !sel.OrderBy[0].Desc &&
		sel.OrderBy[0].Nulls != sqlast.WindowNullsFirst {
		if expr := unwrapScalarCast(sel.OrderBy[0].Scalar); expr != nil &&
			expr.Kind == sqlast.ScalarBinary && expr.Op == sqlast.ScalarVecL2Dist {
			l, r := unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
			var colPath string
			var qOp sqlast.Operand
			matched := false
			if l != nil && r != nil {
				if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && r.Kind == sqlast.ScalarLiteral {
					colPath, qOp, matched = string(l.Path.AppendPointer(nil)), r.Value, true
				} else if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && l.Kind == sqlast.ScalarLiteral {
					colPath, qOp, matched = string(r.Path.AppendPointer(nil)), l.Value, true
				}
			}
			if matched && (qOp.Kind == sqlast.OperandString || qOp.Kind == sqlast.OperandParam) {
				// Avoid matching dense vector `[...]` or sparsevec `{...}` literals.
				if qOp.Kind != sqlast.OperandString || (len(qOp.Text) > 0 && qOp.Text[0] != '[' && qOp.Text[0] != '{') {
					p := &trgmQueryPlan{
						tableName:     tableName,
						colPath:       colPath,
						kind:          trgmQueryTopK,
						paramOrdinal:  -1,
						limitOrdinal:  -1,
						offsetOrdinal: -1,
					}
					if qOp.Kind == sqlast.OperandString {
						p.constText = qOp.Text
					} else {
						p.paramOrdinal = qOp.Ordinal
					}
					ok := true
					switch sel.Limit.Kind {
					case sqlast.OperandNumber:
						n, err := strconv.Atoi(sel.Limit.Text)
						if err != nil || n < 0 {
							ok = false
						}
						p.constLimit = n
					case sqlast.OperandParam:
						p.limitOrdinal = sel.Limit.Ordinal
					default:
						ok = false
					}
					if ok && sel.Offset != nil {
						switch sel.Offset.Kind {
						case sqlast.OperandNumber:
							n, err := strconv.Atoi(sel.Offset.Text)
							if err != nil || n < 0 {
								ok = false
							}
							p.constOffset = n
						case sqlast.OperandParam:
							p.offsetOrdinal = sel.Offset.Ordinal
						default:
							ok = false
						}
					}
					if ok {
						return p
					}
				}
			}
		}
	}

	// 2. Check WHERE conjuncts for `col ILIKE/LIKE pattern` or `col % query`.
	if sel.Where == nil {
		return nil
	}
	var found *trgmQueryPlan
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
				}
			}
		case sqlast.ExprScalarTruth:
			sc := unwrapScalarCast(e.ScalarLeft)
			if sc != nil && sc.Kind == sqlast.ScalarBinary && sc.Op == sqlast.ScalarModulo {
				l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
				if l != nil && r != nil {
					var path *sqlast.PathExpr
					var q sqlast.Operand
					if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && r.Kind == sqlast.ScalarLiteral {
						path, q = l.Path, r.Value
					} else if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && l.Kind == sqlast.ScalarLiteral {
						path, q = r.Path, l.Value
					}
					if path != nil && (q.Kind == sqlast.OperandString || q.Kind == sqlast.OperandParam) {
						p := &trgmQueryPlan{
							tableName:    tableName,
							colPath:      string(path.AppendPointer(nil)),
							kind:         trgmQuerySimilar,
							paramOrdinal: -1,
						}
						if q.Kind == sqlast.OperandString {
							p.constText = q.Text
						} else {
							p.paramOrdinal = q.Ordinal
						}
						found = p
					}
				}
			}
		}
	}
	walk(sel.Where)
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
