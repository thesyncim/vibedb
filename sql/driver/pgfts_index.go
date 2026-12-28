package driver

import (
	"bytes"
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
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	pgftsCatalogSidecarFilename = "pgfts_indexes.json"
	pgftsDeadCompactMinDocs     = uint64(16)
	pgftsDeadCompactNum         = uint64(3) // >= 30% dead docs triggers inline compaction
	pgftsDeadCompactDen         = uint64(10)
)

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
	mu              sync.RWMutex
	meta            pgftsIndexMeta
	vftsPath        string
	vbp1Path        string
	mapPath         string
	colPtr          vibejson.CompiledPointer
	idx             *tin.Index
	bp128           *pgfts.BP128Index
	bp128BMW        *pgfts.BP128BMWIndex
	bp128Delta      *pgfts.BP128DeltaOverlay
	mergeScratch    pgfts.BP128MergeScratch
	bp128DeltaKeys  *bytemap.Table[uint64] // keys appended via bp128Delta (bounded)
	bp128DocIDs     []uint32               // bp128DocID -> entry docID (empty when dense: docID == bpID+1)
	bp128Dead       []uint64               // bitset indexed by bp128DocID (1 = deleted since build)
	bp128HasDead    bool
	bp128Stale      bool
	bp128DirtyOps   int
	docIDBaseSorted int // docIDToKey[1 : docIDBaseSorted+1] strictly sorted (ignoring tombstones)
	nextDocID       uint64
	docIDToKey      *bytemap.OrderedSlab
	docIDDead       []uint64
	keyToDocID      *bytemap.Table[uint64]
	strBuf          []byte
	tsvScratch      pgfts.TSVector
	tokBuf          []byte
	posSlots        []int // reusable position -> lexeme index slot table
	dirty           bool
	dirtyOps        int
	deadDocs        uint64
	compactRuns     uint64
}

type pgftsRegistry struct {
	sidecarRegistry[pgftsIndexEntry]
}

func newPGFTSRegistry() *pgftsRegistry {
	return &pgftsRegistry{}
}

func (r *pgftsRegistry) hasIndexName(name string) bool {
	if r == nil {
		return false
	}
	return r.snap.Load().findName(name) != nil
}

func (r *pgftsRegistry) hasTableIndexes(tableName string) bool {
	if r == nil {
		return false
	}
	return r.snap.Load().findTable(tableName) != nil
}

func (r *pgftsRegistry) tableEntries(tableName string) sidecarEntrySlice[pgftsIndexEntry] {
	if r == nil {
		return sidecarEntrySlice[pgftsIndexEntry]{}
	}
	return r.snap.Load().tableEntries(tableName)
}

func (r *pgftsRegistry) lookup(tableName, colPath string) *pgftsIndexEntry {
	if r == nil {
		return nil
	}
	entries := r.snap.Load().tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if e.meta.ColumnPath == colPath {
			return e
		}
	}
	return nil
}

func (r *pgftsRegistry) addEntry(e *pgftsIndexEntry) {
	r.mu.Lock()
	r.addLocked(e.meta.Name, e.meta.Table, 0, e)
	r.mu.Unlock()
}

func (r *pgftsRegistry) removeEntry(name string) *pgftsIndexEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.removeLocked(name)
}

func (r *pgftsRegistry) snapshotMetas() []pgftsIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]pgftsIndexMeta, 0, len(r.entries))
	for i := range r.entries {
		e := r.entries[i].entry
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
		vbp1Path:   filepath.Join(dataDir, meta.FileBase+".vbp1"),
		mapPath:    filepath.Join(dataDir, meta.FileBase+".vfmap"),
		colPtr:     ptr,
		idx:        tin.NewIndexWithAnalyzer(tin.AnalyzerDefault),
		docIDToKey: newDocIDKeySlab(1, 0),
		keyToDocID: bytemap.NewTable[uint64](0),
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
	need := int(maxPos) + 1
	var stackSlots [64]int
	var slots []int
	useStack := need <= len(stackSlots)
	if useStack {
		slots = stackSlots[:need]
	} else {
		slots = e.posSlots
		if cap(slots) < need {
			slots = make([]int, need)
		} else {
			slots = slots[:need]
		}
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
	if !useStack {
		e.posSlots = slots
	}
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

func (e *pgftsIndexEntry) ensureKeyMapLocked() {
	if e.keyToDocID != nil {
		return
	}
	n := 0
	if e.docIDToKey != nil {
		n = e.docIDToKey.Len()
	}
	m := bytemap.NewTable[uint64](n)
	for i := 1; i < n; i++ {
		if k := docIDSlabKey(e.docIDToKey, e.docIDDead, uint64(i)); len(k) > 0 {
			m.Put(k, uint64(i))
		}
	}
	e.keyToDocID = m
}

// releaseRedundantTINLocked drops the duplicate in-RAM tin.Index, keyToDocID
// map, and build scratch buffers once a clean, dense BP128Index is live. Any
// subsequent mutation or non-BP128 fallback lazily reloads/rebuilds them via
// ensureTINLoadedLocked.
func (e *pgftsIndexEntry) releaseRedundantTINLocked() {
	if e.bp128 == nil || e.bp128Stale || e.bp128HasDead {
		return
	}
	e.idx = nil
	e.keyToDocID = nil
	e.strBuf = nil
	e.tokBuf = nil
	e.posSlots = nil
	e.tsvScratch = pgfts.TSVector{}
}

func (e *pgftsIndexEntry) ensureTINLoadedLocked(t *table) {
	e.ensureKeyMapLocked()
	if e.idx != nil {
		return
	}
	if !e.dirty && e.vftsPath != "" {
		if rawSnap, err := os.ReadFile(e.vftsPath); err == nil {
			if idx, uErr := tin.UnmarshalSnapshot(rawSnap); uErr == nil {
				e.idx = idx
				return
			}
		}
	}
	idx := tin.NewIndexWithAnalyzer(tin.AnalyzerDefault)
	if t != nil && t.collection != nil && e.keyToDocID.Len() > 0 {
		if limits, err := t.mutationLimits(); err == nil {
			if snap, sErr := t.collection.Snapshot(); sErr == nil {
				_ = t.rangeSnapshotRaw(snap, limits.MaxKeyBytes, func(key, doc []byte) error {
					docID, ok := e.keyToDocID.Get(key)
					if !ok || docID == 0 {
						return nil
					}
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
					idx.AddBytes(tin.DocID(docID), tokens)
					return nil
				})
				snap.Close()
			}
		}
	}
	if idx.Docs() >= 256 {
		idx.Seal()
	}
	e.idx = idx
}

func (e *pgftsIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.idx == nil && e.bp128 != nil && !e.bp128Stale && len(e.bp128DocIDs) == 0 && e.bp128Delta != nil && !e.bp128Delta.IsEmpty() {
		e.mergeBP128DeltaLocked()
	}
	if e.idx != nil {
		raw, err := e.idx.MarshalSnapshot()
		if err != nil {
			return fmt.Errorf("vibedb: marshal pgfts tin snapshot %q: %w", e.meta.Name, err)
		}
		if err := atomicWriteFile(e.vftsPath, raw, syncDirFn); err != nil {
			return fmt.Errorf("vibedb: save pgfts tin snapshot %q: %w", e.meta.Name, err)
		}
	} else if e.bp128 != nil && !e.bp128Stale && !e.bp128HasDead {
		_ = os.Remove(e.vftsPath)
	}
	if e.bp128 != nil && !e.bp128Stale && !e.bp128HasDead {
		if e.bp128.HasDeadPostingBytes() {
			e.mergeScratch.CompactPostings(e.bp128)
		}
		rawBP := e.bp128.MarshalAppend(nil)
		if err := atomicWriteFile(e.vbp1Path, rawBP, syncDirFn); err != nil {
			return fmt.Errorf("vibedb: save pgfts bp128 snapshot %q: %w", e.meta.Name, err)
		}
	} else {
		_ = os.Remove(e.vbp1Path)
	}
	e.ensureKeyMapLocked()
	if err := saveSidecarMapSlab(e.mapPath, pgftsMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.docIDDead, e.keyToDocID, syncDirFn); err != nil {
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
		t, exists := d.tables.find(meta.Table)
		if !exists {
			pruned = true
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vfts"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vbp1"))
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
		mapGen, nextID, idToKey, idDead, mErr := loadSidecarMapSlab(entry.mapPath, pgftsMapMagic)
		if mErr == nil && mapGen == tableGen {
			if isDenseDocIDSlab(idToKey, idDead, nextID) {
				if rawBP, bpErr := os.ReadFile(entry.vbp1Path); bpErr == nil {
					if bp, uBPErr := pgfts.UnmarshalBP128Index(rawBP); uBPErr == nil && bp.NumDocs() == int(nextID) {
						// BP128 serves all exact queries without loading the duplicate tin.Index
						// or keyToDocID map; mutations and non-BP128 fallbacks reload lazily.
						entry.setBP128Locked(bp)
						entry.nextDocID = nextID
						entry.docIDToKey = idToKey
						entry.docIDDead = idDead
						entry.docIDBaseSorted = sortedDocIDKeyPrefix(idToKey, idDead)
						entry.releaseRedundantTINLocked()
						loaded = true
					}
				}
			}
			if !loaded {
				if rawSnap, rErr := os.ReadFile(entry.vftsPath); rErr == nil {
					if idx, uErr := tin.UnmarshalSnapshot(rawSnap); uErr == nil {
						entry.idx = idx
						entry.nextDocID = nextID
						entry.docIDToKey = idToKey
						entry.docIDDead = idDead
						n := idToKey.Len()
						km := bytemap.NewTable[uint64](n)
						for i := 1; i < n; i++ {
							if k := docIDSlabKey(idToKey, idDead, uint64(i)); len(k) == 0 {
								entry.deadDocs++
							} else {
								km.Put(k, uint64(i))
							}
						}
						entry.keyToDocID = km
						loaded = true
						if rawBP, bpErr := os.ReadFile(entry.vbp1Path); bpErr == nil {
							if bp, uBPErr := pgfts.UnmarshalBP128Index(rawBP); uBPErr == nil &&
								bp.NumDocs() == int(nextID) && isDenseDocIDSlab(idToKey, idDead, nextID) {
								entry.setBP128Locked(bp)
								entry.releaseRedundantTINLocked()
							}
						}
					}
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

func (e *pgftsIndexEntry) shouldCompactDeadLocked() bool {
	if e.nextDocID == 0 || e.deadDocs < pgftsDeadCompactMinDocs {
		return false
	}
	return e.deadDocs*pgftsDeadCompactDen >= e.nextDocID*pgftsDeadCompactNum
}

func (d *database) rebuildPGFTSEntryLocked(e *pgftsIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return d.rebuildPGFTSEntryHoldLock(e, t)
}

func (d *database) rebuildPGFTSEntryHoldLock(e *pgftsIndexEntry, t *table) error {
	e.nextDocID = 0
	e.deadDocs = 0
	e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
	e.docIDDead = e.docIDDead[:0]
	e.keyToDocID = nil
	e.idx = nil
	e.bp128DocIDs = nil
	clear(e.bp128Dead)
	e.bp128Dead = e.bp128Dead[:0]
	e.bp128HasDead = false
	e.bp128Stale = false
	e.bp128DirtyOps = 0
	e.bp128Delta = nil
	e.bp128DeltaKeys = nil
	e.docIDBaseSorted = 0
	builder := pgfts.NewBP128Builder(pgfts.ConfigSimple)
	if t == nil || t.collection == nil {
		e.setBP128Locked(builder.Build())
		e.releaseRedundantTINLocked()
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
	sorted := true
	err = t.rangeSnapshotRaw(snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		var hasStr bool
		var exErr error
		e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
		if exErr != nil || !hasStr || len(e.strBuf) == 0 {
			return nil
		}
		if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
			return nil
		}
		if len(e.tsvScratch.Entries) == 0 {
			return nil
		}
		if sorted && e.nextDocID > 0 && bytes.Compare(key, e.docIDToKey.Get(int(e.nextDocID))) <= 0 {
			sorted = false
		}
		e.nextDocID++
		e.docIDToKey.Append(key)
		builder.AddTSVector(&e.tsvScratch)
		return nil
	})
	if err != nil {
		return err
	}
	if sorted && e.nextDocID > 0 {
		e.docIDBaseSorted = int(e.nextDocID)
	}
	e.setBP128Locked(builder.Build())
	e.releaseRedundantTINLocked()
	return nil
}

func (c *conn) execPGFTSIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables.find(ddl.tableName)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.pgftsRegistryLocked()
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
	entry.releaseRedundantTINLocked()
	reg.addEntry(entry)
	if err := c.db.persistPGFTSCatalogLocked(); err != nil {
		reg.removeEntry(meta.Name)
		_ = os.Remove(entry.vftsPath)
		_ = os.Remove(entry.vbp1Path)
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
	_ = os.Remove(removed.vbp1Path)
	_ = os.Remove(removed.mapPath)
	d.advanceLayoutEpochLocked()
	return true, nil
}

func (e *pgftsIndexEntry) upsertDocLocked(key []byte, doc []byte) {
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
	if oldID, exists := e.keyToDocID.Get(key); exists {
		e.idx.Remove(tin.DocID(oldID))
		e.idx.AddBytes(tin.DocID(oldID), tokens)
		e.markBP128DeadLocked(oldID)
		e.deadDocs++
		e.bp128Stale = true
		e.bp128DirtyOps++
		e.dirty = true
		e.dirtyOps++
		return
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(key)
	e.keyToDocID.Put(key, docID)
	e.idx.AddBytes(tin.DocID(docID), tokens)
	e.bp128Stale = true
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
}

func (e *pgftsIndexEntry) deleteKeyLocked(key []byte) {
	oldID, exists := e.keyToDocID.Delete(key)
	if !exists {
		return
	}
	if e.docIDToKey != nil && int(oldID) < e.docIDToKey.Len() {
		e.docIDDead = bitsetSet(e.docIDDead, oldID)
	}
	e.idx.Remove(tin.DocID(oldID))
	e.markBP128DeadLocked(oldID)
	e.deadDocs++
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
}

// pgftsAllColumnsUnchanged reports whether every pgfts index entry on a table
// sees the exact same raw JSON value in oldDoc and newDoc.
// Safe without locking entry.mu because entry.colPtr is immutable.
func pgftsAllColumnsUnchanged(entries sidecarEntrySlice[pgftsIndexEntry], oldDoc, newDoc []byte) bool {
	for i := range entries.len() {
		e := entries.at(i)
		oldVal, oldFound, oldErr := e.colPtr.GetRaw(oldDoc)
		if oldErr != nil {
			return false
		}
		newVal, newFound, newErr := e.colPtr.GetRaw(newDoc)
		if newErr != nil {
			return false
		}
		if !oldFound && !newFound {
			continue
		}
		if oldFound != newFound || oldVal.Kind() != newVal.Kind() || !bytes.Equal(oldVal.Bytes(), newVal.Bytes()) {
			return false
		}
	}
	return true
}

func (d *database) pgftsOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.pgftsIdx == nil || len(seeds) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for i := range seeds {
				e.upsertDeltaDocLocked(byteview.Bytes(seeds[i].key), seeds[i].document, false)
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for i := range seeds {
			e.upsertDocLocked(byteview.Bytes(seeds[i].key), seeds[i].document)
		}
		if len(seeds) >= 64 && e.idx != nil && e.idx.Docs() >= 256 {
			e.idx.Seal()
		}
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.pgftsIdx == nil || len(keys) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for _, k := range keys {
				e.deleteDeltaKeyLocked(byteview.Bytes(k))
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for _, k := range keys {
			e.deleteKeyLocked(byteview.Bytes(k))
		}
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.pgftsIdx == nil || state == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if state.truncated {
			_ = d.rebuildPGFTSEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			e.mu.Unlock()
			continue
		}
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for wi := range state.writes.count() {
				k, mut := state.writes.at(wi)
				if !mut.existed && mut.remove {
					continue
				}
				if mut.remove || len(mut.document()) == 0 {
					e.deleteDeltaKeyLocked(byteview.Bytes(k))
				} else {
					e.upsertDeltaDocLocked(byteview.Bytes(k), mut.document(), !mut.existed)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for wi := range state.writes.count() {
			k, mut := state.writes.at(wi)
			if !mut.existed && mut.remove {
				continue
			}
			if mut.remove || len(mut.document()) == 0 {
				e.deleteKeyLocked(byteview.Bytes(k))
			} else {
				e.upsertDocLocked(byteview.Bytes(k), mut.document())
			}
		}
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnFKEditsLocked(tableName string, t *table, tp *fkTablePlan) {
	if d.pgftsIdx == nil || tp == nil || len(tp.edits) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for i := range tp.edits {
				ed := &tp.edits[i]
				if !ed.existed && ed.remove {
					continue
				}
				k := tp.Key(i)
				if ed.remove || len(ed.newDoc) == 0 {
					e.deleteDeltaKeyLocked(k)
				} else {
					e.upsertDeltaDocLocked(k, ed.newDoc, !ed.existed)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for i := range tp.edits {
			ed := &tp.edits[i]
			if !ed.existed && ed.remove {
				continue
			}
			k := tp.Key(i)
			if ed.remove || len(ed.newDoc) == 0 {
				e.deleteKeyLocked(k)
			} else {
				e.upsertDocLocked(k, ed.newDoc)
			}
		}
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
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		e.nextDocID = 0
		e.deadDocs = 0
		e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
		e.docIDDead = nil
		e.keyToDocID = bytemap.NewTable[uint64](0)
		e.idx = tin.NewIndexWithAnalyzer(tin.AnalyzerDefault)
		e.setBP128Locked(pgfts.NewBP128Builder(pgfts.ConfigSimple).Build())
		e.bp128DocIDs = nil
		clear(e.bp128Dead)
		e.bp128Dead = e.bp128Dead[:0]
		e.bp128HasDead = false
		e.bp128Stale = false
		e.bp128DirtyOps = 0
		e.bp128Delta = nil
		e.bp128DeltaKeys = nil
		e.docIDBaseSorted = 0
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnDropTableLocked(tableName string) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		d.pgftsIdx.removeEntry(e.meta.Name)
		_ = os.Remove(e.vftsPath)
		_ = os.Remove(e.vbp1Path)
		_ = os.Remove(e.mapPath)
	}
	_ = d.persistPGFTSCatalogLocked()
}

func (d *database) flushPGFTSIndexesLocked() error {
	if d.pgftsIdx == nil {
		return nil
	}
	entries := d.pgftsIdx.snapshotEntries()
	var firstErr error
	for _, e := range entries {
		t := d.tables.get(e.meta.Table)
		var tableGen uint64
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		e.mu.Lock()
		if e.dirty {
			// Synchronous inline dead-doc compaction when >= 30% of postings
			// are dead on a flush/seal boundary (zero background goroutines).
			if e.shouldCompactDeadLocked() {
				if err := d.rebuildPGFTSEntryHoldLock(e, t); err != nil {
					if firstErr == nil {
						firstErr = err
					}
					e.mu.Unlock()
					continue
				}
				e.compactRuns++
			} else if e.dirtyOps >= 64 && e.idx != nil && e.idx.Docs() >= 256 {
				e.idx.Seal()
			}
			if err := e.persistLocked(tableGen, d.directorySync); err != nil && firstErr == nil {
				firstErr = err
			}
			e.releaseRedundantTINLocked()
		}
		e.mu.Unlock()
	}
	return firstErr
}
