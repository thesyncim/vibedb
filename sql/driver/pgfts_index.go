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
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const pgftsCatalogSidecarFilename = "pgfts_indexes.json"

var pgftsMapMagic = [8]byte{'V', 'F', 'M', 'A', 'P', '0', '0', '1'}

type pgftsIndexMeta struct {
	Table      string `json:"table"`
	Name       string `json:"name"`
	ColumnPath string `json:"column_path"`
	FileBase   string `json:"file_base"`
}

type pgftsCatalogFile struct {
	Version int              `json:"version"`
	Indexes []pgftsIndexMeta `json:"indexes,omitempty"`
}

type pgftsIndexEntry struct {
	mu         sync.RWMutex
	meta       pgftsIndexMeta
	vftsPath   string
	mapPath    string
	colPtr     vibejson.CompiledPointer
	idx        *tin.Index
	nextDocID  uint64
	docIDToKey []string
	keyToDocID map[string]uint64
	strBuf     []byte
	tsvScratch pgfts.TSVector
	tokBuf     []byte
	posSlots   []int // reusable position -> lexeme index slot table
	dirty      bool
	dirtyOps   int
}

type pgftsRegistrySnap struct {
	byName  map[string]*pgftsIndexEntry
	byTable map[string][]*pgftsIndexEntry
}

type pgftsRegistry struct {
	mu      sync.RWMutex
	snap    atomic.Pointer[pgftsRegistrySnap]
	byName  map[string]*pgftsIndexEntry
	byTable map[string][]*pgftsIndexEntry
}

func (r *pgftsRegistry) publishLocked() {
	if len(r.byName) == 0 {
		r.snap.Store(nil)
		return
	}
	byName := make(map[string]*pgftsIndexEntry, len(r.byName))
	for k, v := range r.byName {
		byName[k] = v
	}
	var byTable map[string][]*pgftsIndexEntry
	if len(r.byTable) != 0 {
		byTable = make(map[string][]*pgftsIndexEntry, len(r.byTable))
		for k, v := range r.byTable {
			cp := make([]*pgftsIndexEntry, len(v))
			copy(cp, v)
			byTable[k] = cp[:len(cp):len(cp)]
		}
	}
	r.snap.Store(&pgftsRegistrySnap{byName: byName, byTable: byTable})
}

func newPGFTSRegistry() *pgftsRegistry {
	return &pgftsRegistry{
		byName:  make(map[string]*pgftsIndexEntry),
		byTable: make(map[string][]*pgftsIndexEntry),
	}
}

func (r *pgftsRegistry) hasIndexName(name string) bool {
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

func (r *pgftsRegistry) hasTableIndexes(tableName string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	return len(snap.byTable[tableName]) > 0
}

func (r *pgftsRegistry) tableEntries(tableName string) []*pgftsIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.byTable[tableName]
}

func (r *pgftsRegistry) lookup(tableName, colPath string) *pgftsIndexEntry {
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

func (r *pgftsRegistry) addEntry(e *pgftsIndexEntry) {
	r.mu.Lock()
	r.byName[e.meta.Name] = e
	r.byTable[e.meta.Table] = append(r.byTable[e.meta.Table], e)
	r.publishLocked()
	r.mu.Unlock()
}

func (r *pgftsRegistry) removeEntry(name string) *pgftsIndexEntry {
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

func (r *pgftsRegistry) snapshotMetas() []pgftsIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.byName) == 0 {
		return nil
	}
	out := make([]pgftsIndexMeta, 0, len(r.byName))
	for _, e := range r.byName {
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b pgftsIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (d *database) pgftsCatalogPath() string {
	return filepath.Join(d.dataDir, pgftsCatalogSidecarFilename)
}

func (d *database) persistPGFTSCatalogLocked() error {
	if d.pgftsIdx == nil {
		return nil
	}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create directory for pgfts catalog: %w", err)
	}
	payload, err := json.Marshal(pgftsCatalogFile{
		Version: 1,
		Indexes: d.pgftsIdx.snapshotMetas(),
	})
	if err != nil {
		return fmt.Errorf("vibedb: encode pgfts catalog: %w", err)
	}
	return atomicWriteFile(d.pgftsCatalogPath(), payload, d.directorySync)
}

func newPGFTSIndexEntry(dataDir string, meta pgftsIndexMeta) (*pgftsIndexEntry, error) {
	ptr, err := vibejson.CompilePointer(meta.ColumnPath)
	if err != nil {
		return nil, fmt.Errorf("vibedb: invalid pgfts column %q: %w", meta.ColumnPath, err)
	}
	return &pgftsIndexEntry{
		meta:       meta,
		vftsPath:   filepath.Join(dataDir, meta.FileBase+".vfts"),
		mapPath:    filepath.Join(dataDir, meta.FileBase+".vfmap"),
		colPtr:     ptr,
		idx:        tin.NewIndexWithAnalyzer(tin.AnalyzerDefault),
		docIDToKey: make([]string, 1),
		keyToDocID: make(map[string]uint64),
	}, nil
}

// appendTSVectorLexemeStream reconstructs a position-preserving token stream
// from a parsed PostgreSQL TSVector so internal/tin (AnalyzerDefault) indexes
// the exact already-stemmed lexemes at their true relative positions across
// any language config (portuguese, english, simple) and setweight/|| builds.
func (e *pgftsIndexEntry) appendTSVectorLexemeStream(tsv *pgfts.TSVector) []byte {
	dst := e.tokBuf[:0]
	n := tsv.Len()
	if n == 0 {
		e.tokBuf = dst
		return dst
	}
	maxPos := uint16(0)
	for i := 0; i < n; i++ {
		for _, pe := range tsv.LexemePositions(i) {
			if p := pe.Pos(); p > maxPos {
				maxPos = p
			}
		}
	}
	if maxPos == 0 || maxPos > 4096 {
		// Position-stripped (or huge sparse) tsvector: emit all lexemes sequentially.
		for i := 0; i < n; i++ {
			if len(dst) > 0 {
				dst = append(dst, ' ')
			}
			dst = append(dst, tsv.LexemeBytes(i)...)
		}
		e.tokBuf = dst
		return dst
	}
	slots := e.posSlots
	need := int(maxPos) + 1
	if cap(slots) < need {
		slots = make([]int, need)
	} else {
		slots = slots[:need]
	}
	for i := range slots {
		slots[i] = -1
	}
	for i := 0; i < n; i++ {
		positions := tsv.LexemePositions(i)
		if len(positions) == 0 {
			continue
		}
		for _, pe := range positions {
			if p := int(pe.Pos()); p > 0 && p < len(slots) {
				slots[p] = i
			}
		}
	}
	e.posSlots = slots
	for pos := 1; pos <= int(maxPos); pos++ {
		if len(dst) > 0 {
			dst = append(dst, ' ')
		}
		if lexIdx := slots[pos]; lexIdx >= 0 {
			dst = append(dst, tsv.LexemeBytes(lexIdx)...)
		} else {
			// Placeholder token preserves stopword gaps for exact phrase distance.
			dst = append(dst, '_')
		}
	}
	// Append any lexemes that carried no position entries.
	for i := 0; i < n; i++ {
		if len(tsv.LexemePositions(i)) == 0 {
			if len(dst) > 0 {
				dst = append(dst, ' ')
			}
			dst = append(dst, tsv.LexemeBytes(i)...)
		}
	}
	e.tokBuf = dst
	return dst
}

func (e *pgftsIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.idx != nil {
		raw, err := e.idx.MarshalSnapshot()
		if err != nil {
			return fmt.Errorf("vibedb: marshal pgfts tin snapshot %q: %w", e.meta.Name, err)
		}
		if err := atomicWriteFile(e.vftsPath, raw, syncDirFn); err != nil {
			return fmt.Errorf("vibedb: save pgfts tin snapshot %q: %w", e.meta.Name, err)
		}
	}
	if err := saveSidecarMapFile(e.mapPath, pgftsMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.keyToDocID, syncDirFn); err != nil {
		return fmt.Errorf("vibedb: save pgfts map %q: %w", e.meta.Name, err)
	}
	e.dirty = false
	e.dirtyOps = 0
	return nil
}

func (d *database) pgftsRegistryLocked() (*pgftsRegistry, error) {
	if d.pgftsIdx != nil {
		return d.pgftsIdx, nil
	}
	reg := newPGFTSRegistry()
	d.pgftsIdx = reg

	raw, err := os.ReadFile(d.pgftsCatalogPath())
	if os.IsNotExist(err) {
		return reg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: read pgfts catalog: %w", err)
	}
	var cat pgftsCatalogFile
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("vibedb: decode pgfts catalog: %w", err)
	}
	pruned := false
	for _, meta := range cat.Indexes {
		t, exists := d.tables[meta.Table]
		if !exists {
			pruned = true
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vfts"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vfmap"))
			continue
		}
		entry, err := newPGFTSIndexEntry(d.dataDir, meta)
		if err != nil {
			return nil, err
		}
		var tableGen uint64
		if t.collection != nil {
			tableGen = t.collection.Generation()
		}
		loaded := false
		mapGen, nextID, idToKey, keyToID, mErr := loadSidecarMapFile(entry.mapPath, pgftsMapMagic)
		if mErr == nil && mapGen == tableGen {
			if rawSnap, rErr := os.ReadFile(entry.vftsPath); rErr == nil {
				if idx, uErr := tin.UnmarshalSnapshot(rawSnap); uErr == nil {
					entry.idx = idx
					entry.nextDocID = nextID
					entry.docIDToKey = idToKey
					entry.keyToDocID = keyToID
					loaded = true
				}
			}
		}
		if !loaded {
			if err := d.rebuildPGFTSEntryLocked(entry, t); err != nil {
				return nil, err
			}
			_ = entry.persistLocked(tableGen, d.directorySync)
		}
		reg.addEntry(entry)
	}
	if pruned {
		_ = d.persistPGFTSCatalogLocked()
	}
	return reg, nil
}

func (d *database) rebuildPGFTSEntryLocked(e *pgftsIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextDocID = 0
	e.docIDToKey = make([]string, 1)
	e.keyToDocID = make(map[string]uint64)
	e.idx = tin.NewIndexWithAnalyzer(tin.AnalyzerDefault)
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
	return rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		var hasStr bool
		var exErr error
		e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
		if exErr != nil || !hasStr || len(e.strBuf) == 0 {
			return nil
		}
		if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
			return nil
		}
		tokens := e.appendTSVectorLexemeStream(&e.tsvScratch)
		if len(tokens) == 0 {
			return nil
		}
		e.nextDocID++
		docID := e.nextDocID
		keyStr := string(key)
		e.docIDToKey = append(e.docIDToKey, keyStr)
		e.keyToDocID[keyStr] = docID
		e.idx.AddBytes(tin.DocID(docID), tokens)
		return nil
	})
}

func (c *conn) execPGFTSIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables[ddl.tableName]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.pgftsRegistryLocked()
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
	meta := pgftsIndexMeta{
		Table:      ddl.tableName,
		Name:       ddl.indexName,
		ColumnPath: ddl.colPath,
		FileBase:   sidecarFileBase("pgfts", ddl.tableName, ddl.indexName),
	}
	entry, err := newPGFTSIndexEntry(c.db.dataDir, meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildPGFTSEntryLocked(entry, t); err != nil {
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
	if err := c.db.persistPGFTSCatalogLocked(); err != nil {
		reg.removeEntry(meta.Name)
		_ = os.Remove(entry.vftsPath)
		_ = os.Remove(entry.mapPath)
		return nil, err
	}
	c.db.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) tryDropPGFTSIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.pgftsIdx == nil {
		return false, nil
	}
	removed := d.pgftsIdx.removeEntry(drop.Name)
	if removed == nil {
		return false, nil
	}
	if err := d.persistPGFTSCatalogLocked(); err != nil {
		d.pgftsIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vftsPath)
	_ = os.Remove(removed.mapPath)
	d.advanceLayoutEpochLocked()
	return true, nil
}

// --- Live Mutation Maintenance -----------------------------------------------

func (e *pgftsIndexEntry) upsertDocLocked(key string, doc []byte) {
	var hasStr bool
	var err error
	e.strBuf, hasStr, err = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
	if err != nil || !hasStr || len(e.strBuf) == 0 {
		e.deleteKeyLocked(key)
		return
	}
	if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
		e.deleteKeyLocked(key)
		return
	}
	tokens := e.appendTSVectorLexemeStream(&e.tsvScratch)
	if len(tokens) == 0 {
		e.deleteKeyLocked(key)
		return
	}
	if oldID, exists := e.keyToDocID[key]; exists {
		e.idx.Remove(tin.DocID(oldID))
		e.idx.AddBytes(tin.DocID(oldID), tokens)
		e.dirty = true
		e.dirtyOps++
		return
	}
	e.nextDocID++
	docID := e.nextDocID
	ownedKey := strings.Clone(key)
	e.docIDToKey = append(e.docIDToKey, ownedKey)
	e.keyToDocID[ownedKey] = docID
	e.idx.AddBytes(tin.DocID(docID), tokens)
	e.dirty = true
	e.dirtyOps++
}

func (e *pgftsIndexEntry) deleteKeyLocked(key string) {
	oldID, exists := e.keyToDocID[key]
	if !exists {
		return
	}
	delete(e.keyToDocID, key)
	if int(oldID) < len(e.docIDToKey) {
		e.docIDToKey[oldID] = ""
	}
	e.idx.Remove(tin.DocID(oldID))
	e.dirty = true
	e.dirtyOps++
}

func (d *database) maybeFlushPGFTSEntryLocked(e *pgftsIndexEntry, t *table) {
	if !e.dirty || e.dirtyOps < sidecarFlushDirtyThreshold {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	_ = e.persistLocked(tableGen, d.directorySync)
}

func (d *database) pgftsOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.pgftsIdx == nil || len(seeds) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		for i := range seeds {
			e.upsertDocLocked(seeds[i].key, seeds[i].document)
		}
		d.maybeFlushPGFTSEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.pgftsIdx == nil || len(keys) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		d.maybeFlushPGFTSEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.pgftsIdx == nil || state == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		if state.truncated {
			_ = d.rebuildPGFTSEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			d.maybeFlushPGFTSEntryLocked(e, t)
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
		d.maybeFlushPGFTSEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnFKEditsLocked(tableName string, t *table, keys []string, edits map[string]*fkPlannedEdit) {
	if d.pgftsIdx == nil || len(keys) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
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
		d.maybeFlushPGFTSEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnTruncateTableLocked(tableName string, t *table) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = make([]string, 1)
		e.keyToDocID = make(map[string]uint64)
		e.idx = tin.NewIndexWithAnalyzer(tin.AnalyzerDefault)
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnDropTableLocked(tableName string) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for _, e := range entries {
		d.pgftsIdx.removeEntry(e.meta.Name)
		_ = os.Remove(e.vftsPath)
		_ = os.Remove(e.mapPath)
	}
	_ = d.persistPGFTSCatalogLocked()
}

func (d *database) flushPGFTSIndexesLocked() error {
	if d.pgftsIdx == nil {
		return nil
	}
	d.pgftsIdx.mu.RLock()
	entries := make([]*pgftsIndexEntry, 0, len(d.pgftsIdx.byName))
	for _, e := range d.pgftsIdx.byName {
		entries = append(entries, e)
	}
	d.pgftsIdx.mu.RUnlock()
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

// --- PG FTS @@ Query Pushdown via pgfts.CompileToTINQLInto + tin.Index -------

type pgftsQueryBuilderKind uint8

const (
	pgftsBuildRaw pgftsQueryBuilderKind = iota + 1
	pgftsBuildToTSQuery
	pgftsBuildPlain
	pgftsBuildPhrase
	pgftsBuildWebsearch
)

type pgftsQueryPlan struct {
	tableName    string
	colPath      string
	builder      pgftsQueryBuilderKind
	cfg          pgfts.Config
	constText    string
	paramOrdinal int // -1 when constText is used
}

func compilePGFTSQueryPlan(sel *sqlast.SelectStmt) *pgftsQueryPlan {
	if sel == nil || sel.Where == nil || len(sel.From) != 1 {
		return nil
	}
	tableName := sel.From[0].Name
	var found *pgftsQueryPlan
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
		if e.Kind != sqlast.ExprScalarTruth {
			return
		}
		sc := unwrapScalarCast(e.ScalarLeft)
		if sc == nil || sc.Kind != sqlast.ScalarBinary || sc.Op != sqlast.ScalarTSMatch {
			return
		}
		l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
		if l == nil || r == nil {
			return
		}
		var colPath string
		var qExpr *sqlast.ScalarExpr
		if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && len(l.Path.Segments) > 0 {
			colPath, qExpr = string(l.Path.AppendPointer(nil)), r
		} else if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && len(r.Path.Segments) > 0 {
			colPath, qExpr = string(r.Path.AppendPointer(nil)), l
		} else {
			return
		}
		if p := parseTSQueryExprPlan(tableName, colPath, qExpr); p != nil {
			found = p
		}
	}
	walk(sel.Where)
	return found
}

func parseTSQueryExprPlan(tableName, colPath string, qExpr *sqlast.ScalarExpr) *pgftsQueryPlan {
	if qExpr == nil {
		return nil
	}
	if qExpr.Kind == sqlast.ScalarLiteral {
		switch qExpr.Value.Kind {
		case sqlast.OperandString:
			return &pgftsQueryPlan{
				tableName:    tableName,
				colPath:      colPath,
				builder:      pgftsBuildRaw,
				cfg:          pgfts.ConfigSimple,
				constText:    qExpr.Value.Text,
				paramOrdinal: -1,
			}
		case sqlast.OperandParam:
			return &pgftsQueryPlan{
				tableName:    tableName,
				colPath:      colPath,
				builder:      pgftsBuildRaw,
				cfg:          pgfts.ConfigSimple,
				paramOrdinal: qExpr.Value.Ordinal,
			}
		}
		return nil
	}
	if qExpr.Kind != sqlast.ScalarFunc {
		return nil
	}
	var bKind pgftsQueryBuilderKind
	switch strings.ToLower(qExpr.Value.Text) {
	case "to_tsquery":
		bKind = pgftsBuildToTSQuery
	case "plainto_tsquery":
		bKind = pgftsBuildPlain
	case "phraseto_tsquery":
		bKind = pgftsBuildPhrase
	case "websearch_to_tsquery":
		bKind = pgftsBuildWebsearch
	default:
		return nil
	}
	cfg := pgfts.ConfigSimple
	var textExpr *sqlast.ScalarExpr
	switch len(qExpr.Whens) {
	case 1:
		textExpr = unwrapScalarCast(qExpr.Whens[0].Result)
	case 2:
		cfgExpr := unwrapScalarCast(qExpr.Whens[0].Result)
		if cfgExpr == nil || cfgExpr.Kind != sqlast.ScalarLiteral || cfgExpr.Value.Kind != sqlast.OperandString {
			return nil
		}
		parsedCfg, err := pgfts.ParseConfig(cfgExpr.Value.Text)
		if err != nil {
			return nil
		}
		cfg = parsedCfg
		textExpr = unwrapScalarCast(qExpr.Whens[1].Result)
	default:
		return nil
	}
	if textExpr == nil || textExpr.Kind != sqlast.ScalarLiteral {
		return nil
	}
	p := &pgftsQueryPlan{
		tableName:    tableName,
		colPath:      colPath,
		builder:      bKind,
		cfg:          cfg,
		paramOrdinal: -1,
	}
	switch textExpr.Value.Kind {
	case sqlast.OperandString:
		p.constText = textExpr.Value.Text
	case sqlast.OperandParam:
		p.paramOrdinal = textExpr.Value.Ordinal
	default:
		return nil
	}
	return p
}

func (c *conn) pgftsQuerySource(
	ctx context.Context,
	plan *pgftsQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
	if plan == nil || c.db == nil || c.db.pgftsIdx == nil || t == nil {
		return query.Source{}, false, nil
	}
	entry := c.db.pgftsIdx.lookup(plan.tableName, plan.colPath)
	if entry == nil {
		return query.Source{}, false, nil
	}
	qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
	if !ok {
		return query.Source{}, false, nil
	}
	qText := byteview.String(qBytes)
	sc := c.ensureSidecars()

	switch plan.builder {
	case pgftsBuildRaw:
		if err := pgfts.ParseTSQueryInto(&sc.pgftsQuery, qText); err != nil {
			return query.Source{}, false, nil
		}
	case pgftsBuildToTSQuery:
		if err := pgfts.ToTSQueryInto(&sc.pgftsQuery, plan.cfg, qText); err != nil {
			return query.Source{}, false, nil
		}
	case pgftsBuildPlain:
		pgfts.PlainToTSQueryInto(&sc.pgftsQuery, plan.cfg, qText)
	case pgftsBuildPhrase:
		pgfts.PhraseToTSQueryInto(&sc.pgftsQuery, plan.cfg, qText)
	case pgftsBuildWebsearch:
		pgfts.WebsearchToTSQueryInto(&sc.pgftsQuery, plan.cfg, qText)
	default:
		return query.Source{}, false, nil
	}
	if sc.pgftsQuery.Empty() {
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	// Clear pre-stem RawLen so CompileToTINQLInto emits the stemmed lexemes
	// that match the AnalyzerDefault lexeme-stream TIN index 1-to-1.
	for i := range sc.pgftsQuery.Nodes {
		sc.pgftsQuery.Nodes[i].RawLen = 0
	}
	tinql, _ := pgfts.CompileToTINQLInto(sc.pgftsTINQL[:0], &sc.pgftsQuery)
	sc.pgftsTINQL = tinql
	if len(tinql) == 0 || (len(tinql) == 1 && tinql[0] == '*') {
		// Unselective match-all fallback: let full scan run directly.
		return query.Source{}, false, nil
	}

	entry.mu.RLock()
	idx := entry.idx
	if idx == nil {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	parsedTIN, err := idx.ParseTINQL(byteview.String(tinql))
	if err != nil {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	tinIDs := idx.Match(parsedTIN, sc.tinDocIDs[:0])
	sc.tinDocIDs = tinIDs
	if len(tinIDs) == 0 {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	docIDs := sc.docIDs[:0]
	for _, id := range tinIDs {
		docIDs = append(docIDs, uint64(id))
	}
	sc.docIDs = docIDs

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
	src, err := c.materializeDocIDsToSegment(ctx, t, snap, entry.docIDToKey, docIDs)
	entry.mu.RUnlock()
	if err != nil {
		return query.Source{}, false, err
	}
	return src, true, nil
}
