//go:build !noext

package driver

import (
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const sparseCatalogSidecarFilename = "sparsevec_indexes.json"

var sparseMapMagic = [8]byte{'V', 'S', 'M', 'A', 'P', '0', '0', '1'}

type (
	sparseSearchScratchPtr = *sparsevec.SearchScratch
	sparseHitSlice         = []sparsevec.Hit
	sparseQueryVec         = sparsevec.SparseVec
)

type sparseIndexMeta struct {
	Table        string `json:"table"`
	Name         string `json:"name"`
	ColumnPath   string `json:"column_path"`
	Dim          uint32 `json:"dim"`
	Quantization string `json:"quantization"` // "u16" or "u8"
	FileBase     string `json:"file_base"`
}

type sparseCatalogFile struct {
	Version int               `json:"version"`
	Indexes []sparseIndexMeta `json:"indexes,omitempty"`
}

type sparseIndexEntry struct {
	mu         sync.RWMutex
	meta       sparseIndexMeta
	vspvPath   string
	mapPath    string
	colPtr     vibejson.CompiledPointer
	idx        *sparsevec.SparseIndex
	nextDocID  uint64
	docIDToKey []string
	keyToDocID *bytemap.Table[uint64]
	strBuf     []byte
	parseVec   sparsevec.SparseVec
	dirty      bool
	dirtyOps   int
}

type sparseRegistrySnap struct {
	byName  map[string]*sparseIndexEntry
	byTable map[string][]*sparseIndexEntry
}

type sparseRegistry struct {
	mu      sync.RWMutex
	snap    atomic.Pointer[sparseRegistrySnap]
	byName  map[string]*sparseIndexEntry
	byTable map[string][]*sparseIndexEntry
}

func (r *sparseRegistry) publishLocked() {
	if len(r.byName) == 0 {
		r.snap.Store(nil)
		return
	}
	byName := make(map[string]*sparseIndexEntry, len(r.byName))
	for k, v := range r.byName {
		byName[k] = v
	}
	var byTable map[string][]*sparseIndexEntry
	if len(r.byTable) != 0 {
		byTable = make(map[string][]*sparseIndexEntry, len(r.byTable))
		for k, v := range r.byTable {
			cp := make([]*sparseIndexEntry, len(v))
			copy(cp, v)
			byTable[k] = cp[:len(cp):len(cp)]
		}
	}
	r.snap.Store(&sparseRegistrySnap{byName: byName, byTable: byTable})
}

func newSparseRegistry() *sparseRegistry {
	return &sparseRegistry{
		byName:  make(map[string]*sparseIndexEntry),
		byTable: make(map[string][]*sparseIndexEntry),
	}
}

func (r *sparseRegistry) hasIndexName(name string) bool {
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

func (r *sparseRegistry) hasTableIndexes(tableName string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	return len(snap.byTable[tableName]) > 0
}

func (r *sparseRegistry) tableEntries(tableName string) []*sparseIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.byTable[tableName]
}

func (r *sparseRegistry) lookup(tableName, colPath string) *sparseIndexEntry {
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

func (r *sparseRegistry) addEntry(e *sparseIndexEntry) {
	r.mu.Lock()
	r.byName[e.meta.Name] = e
	r.byTable[e.meta.Table] = append(r.byTable[e.meta.Table], e)
	r.publishLocked()
	r.mu.Unlock()
}

func (r *sparseRegistry) removeEntry(name string) *sparseIndexEntry {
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

func (r *sparseRegistry) snapshotMetas() []sparseIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.byName) == 0 {
		return nil
	}
	out := make([]sparseIndexMeta, 0, len(r.byName))
	for _, e := range r.byName {
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b sparseIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (d *database) sparseCatalogPath() string {
	return filepath.Join(d.dataDir, sparseCatalogSidecarFilename)
}

func (d *database) persistSparseCatalogLocked() error {
	if d.sparseIdx == nil {
		return nil
	}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create directory for sparsevec catalog: %w", err)
	}
	payload, err := json.Marshal(sparseCatalogFile{
		Version: 1,
		Indexes: d.sparseIdx.snapshotMetas(),
	})
	if err != nil {
		return fmt.Errorf("vibedb: encode sparsevec catalog: %w", err)
	}
	return atomicWriteFile(d.sparseCatalogPath(), payload, d.directorySync)
}

func parseSparseQuant(s string) sparsevec.Quantization {
	if sota5EqFoldASCII(strings.TrimSpace(s), "u8") {
		return sparsevec.QuantU8
	}
	return sparsevec.QuantU16
}

func newSparseIndexEntry(dataDir string, meta sparseIndexMeta) (*sparseIndexEntry, error) {
	ptr, err := vibejson.CompilePointer(meta.ColumnPath)
	if err != nil {
		return nil, fmt.Errorf("vibedb: invalid sparsevec column %q: %w", meta.ColumnPath, err)
	}
	dim := meta.Dim
	if dim == 0 {
		dim = sparsevec.DefaultBGEM3Dim
	}
	idx, err := sparsevec.NewIndex(sparsevec.Config{
		Dim:          dim,
		Quantization: parseSparseQuant(meta.Quantization),
	})
	if err != nil {
		return nil, err
	}
	return &sparseIndexEntry{
		meta:       meta,
		vspvPath:   filepath.Join(dataDir, meta.FileBase+".vspv"),
		mapPath:    filepath.Join(dataDir, meta.FileBase+".vsmap"),
		colPtr:     ptr,
		idx:        idx,
		docIDToKey: make([]string, 1),
		keyToDocID: bytemap.NewTable[uint64](0),
	}, nil
}

func (e *sparseIndexEntry) resetKeyToDocID(hint int) {
	if e.keyToDocID == nil {
		e.keyToDocID = bytemap.NewTable[uint64](hint)
		return
	}
	e.keyToDocID.Reset()
	if hint > 0 {
		e.keyToDocID.Reserve(hint)
	}
}

func saveSparseMapFile(
	path string,
	magic [8]byte,
	tableGen uint64,
	nextDocID uint64,
	docIDToKey []string,
	keyToDocID *bytemap.Table[uint64],
	syncDirFn func(string) error,
) error {
	totalKeyBytes := 0
	for docID := uint64(1); docID < uint64(len(docIDToKey)); docID++ {
		totalKeyBytes += len(docIDToKey[docID])
	}
	keyCount := 0
	if keyToDocID != nil {
		keyCount = keyToDocID.Len()
	}
	const headerSize = 8 + 4 + 8 + 8 + 4
	bodySize := headerSize + keyCount*(8+4) + totalKeyBytes
	buf := make([]byte, bodySize+sha256.Size)
	copy(buf[0:8], magic[:])
	binary.LittleEndian.PutUint32(buf[8:12], 1)
	binary.LittleEndian.PutUint64(buf[12:20], tableGen)
	binary.LittleEndian.PutUint64(buf[20:28], nextDocID)

	off := headerSize
	written := uint32(0)
	for docID := uint64(1); docID < uint64(len(docIDToKey)); docID++ {
		k := docIDToKey[docID]
		if k == "" || keyToDocID == nil {
			continue
		}
		if cur, ok := keyToDocID.Get(byteview.Bytes(k)); !ok || cur != docID {
			continue
		}
		binary.LittleEndian.PutUint64(buf[off:off+8], docID)
		off += 8
		binary.LittleEndian.PutUint32(buf[off:off+4], uint32(len(k)))
		off += 4
		copy(buf[off:off+len(k)], k)
		off += len(k)
		written++
	}
	binary.LittleEndian.PutUint32(buf[28:32], written)
	buf = buf[:off+sha256.Size]
	sum := sha256.Sum256(buf[:off])
	copy(buf[off:], sum[:])
	return atomicWriteFile(path, buf, syncDirFn)
}

func loadSparseMapFile(path string, magic [8]byte) (tableGen uint64, nextDocID uint64, docIDToKey []string, keyToDocID *bytemap.Table[uint64], err error) {
	raw, err := readFileChecked(path, magic)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	payloadEnd := len(raw) - sha256.Size
	tableGen = binary.LittleEndian.Uint64(raw[12:20])
	nextDocID = binary.LittleEndian.Uint64(raw[20:28])
	count := binary.LittleEndian.Uint32(raw[28:32])
	if nextDocID > 1<<28 {
		return 0, 0, nil, nil, errors.New("vibedb: sidecar map nextDocID exceeds bounds")
	}
	docIDToKey = make([]string, nextDocID+1)
	keyToDocID = bytemap.NewTable[uint64](int(count))

	off := 32
	for i := uint32(0); i < count; i++ {
		if off+12 > payloadEnd {
			return 0, 0, nil, nil, errors.New("vibedb: truncated sidecar map entry")
		}
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if klen < 0 || off+klen > payloadEnd {
			return 0, 0, nil, nil, errors.New("vibedb: truncated sidecar map key")
		}
		rawKey := raw[off : off+klen]
		off += klen
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, errors.New("vibedb: sidecar map docID out of range")
		}
		docIDToKey[docID] = string(rawKey)
		keyToDocID.Put(rawKey, docID)
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, errors.New("vibedb: trailing bytes in sidecar map file")
	}
	return tableGen, nextDocID, docIDToKey, keyToDocID, nil
}

func (e *sparseIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.idx != nil {
		if err := e.idx.Save(e.vspvPath); err != nil {
			return fmt.Errorf("vibedb: save sparsevec index %q: %w", e.meta.Name, err)
		}
	}
	if err := saveSparseMapFile(e.mapPath, sparseMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.keyToDocID, syncDirFn); err != nil {
		return fmt.Errorf("vibedb: save sparsevec map %q: %w", e.meta.Name, err)
	}
	e.dirty = false
	e.dirtyOps = 0
	return nil
}

func (d *database) sparseRegistryLocked() (*sparseRegistry, error) {
	if d.sparseIdx != nil {
		return d.sparseIdx, nil
	}
	reg := newSparseRegistry()
	d.sparseIdx = reg

	raw, err := os.ReadFile(d.sparseCatalogPath())
	if os.IsNotExist(err) {
		return reg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: read sparsevec catalog: %w", err)
	}
	var cat sparseCatalogFile
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("vibedb: decode sparsevec catalog: %w", err)
	}
	pruned := false
	for _, meta := range cat.Indexes {
		t, exists := d.tables[meta.Table]
		if !exists {
			pruned = true
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vspv"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vsmap"))
			continue
		}
		entry, err := newSparseIndexEntry(d.dataDir, meta)
		if err != nil {
			return nil, err
		}
		var tableGen uint64
		if t.collection != nil {
			tableGen = t.collection.Generation()
		}
		loaded := false
		mapGen, nextID, idToKey, keyToID, mErr := loadSparseMapFile(entry.mapPath, sparseMapMagic)
		if mErr == nil && mapGen == tableGen {
			if idx, oErr := sparsevec.Open(entry.vspvPath); oErr == nil {
				entry.idx = idx
				entry.nextDocID = nextID
				entry.docIDToKey = idToKey
				entry.keyToDocID = keyToID
				loaded = true
			}
		}
		if !loaded {
			if err := d.rebuildSparseEntryLocked(entry, t); err != nil {
				return nil, err
			}
			_ = entry.persistLocked(tableGen, d.directorySync)
		}
		reg.addEntry(entry)
	}
	if pruned {
		_ = d.persistSparseCatalogLocked()
	}
	return reg, nil
}

func (d *database) rebuildSparseEntryLocked(e *sparseIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextDocID = 0
	e.docIDToKey = make([]string, 1)
	e.resetKeyToDocID(0)
	dim := e.meta.Dim
	if dim == 0 {
		dim = sparsevec.DefaultBGEM3Dim
	}
	idx, err := sparsevec.NewIndex(sparsevec.Config{
		Dim:          dim,
		Quantization: parseSparseQuant(e.meta.Quantization),
	})
	if err != nil {
		return err
	}
	e.idx = idx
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
	detectedDim := e.meta.Dim
	if err := rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		var hasStr bool
		var exErr error
		e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
		if exErr != nil || !hasStr || len(e.strBuf) == 0 {
			return nil
		}
		if pErr := sparsevec.ParseBytesInto(&e.parseVec, e.strBuf); pErr != nil {
			return pErr
		}
		if detectedDim == 0 && e.parseVec.Dim > 0 {
			detectedDim = e.parseVec.Dim
			e.meta.Dim = detectedDim
			reIdx, nErr := sparsevec.NewIndex(sparsevec.Config{
				Dim:          detectedDim,
				Quantization: parseSparseQuant(e.meta.Quantization),
			})
			if nErr != nil {
				return nErr
			}
			e.idx = reIdx
		}
		e.nextDocID++
		docID := e.nextDocID
		e.docIDToKey = append(e.docIDToKey, string(key))
		e.keyToDocID.Put(key, docID)
		return e.idx.Insert(docID, e.parseVec)
	}); err != nil {
		return err
	}
	e.idx.Seal()
	return nil
}

func (c *conn) execSparseIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables[ddl.tableName]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.sparseRegistryLocked()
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
	var dim uint32
	if t.meta != nil && t.meta.Schema != nil {
		for i := range t.meta.Schema.Fields {
			if t.meta.Schema.Fields[i].Path == ddl.colPath {
				st := strings.TrimSpace(t.meta.Schema.Fields[i].SQLType)
				if l := strings.IndexByte(st, '('); l >= 0 {
					if r := strings.IndexByte(st[l+1:], ')'); r > 0 {
						if v, pErr := strconv.Atoi(strings.TrimSpace(st[l+1 : l+1+r])); pErr == nil && v > 0 {
							dim = uint32(v)
						}
					}
				}
				break
			}
		}
	}
	quant := "u16"
	for _, p := range ddl.withParams {
		switch {
		case sota5EqFoldASCII(p.Name, "dim") || sota5EqFoldASCII(p.Name, "dimensions"):
			if v, pErr := strconv.Atoi(strings.TrimSpace(p.Value)); pErr == nil && v > 0 {
				dim = uint32(v)
			}
		case sota5EqFoldASCII(p.Name, "quantization"):
			if sota5EqFoldASCII(strings.TrimSpace(p.Value), "u8") {
				quant = "u8"
			}
		}
	}
	meta := sparseIndexMeta{
		Table:        ddl.tableName,
		Name:         ddl.indexName,
		ColumnPath:   ddl.colPath,
		Dim:          dim,
		Quantization: quant,
		FileBase:     sidecarFileBase("spv", ddl.tableName, ddl.indexName),
	}
	entry, err := newSparseIndexEntry(c.db.dataDir, meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildSparseEntryLocked(entry, t); err != nil {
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
	if err := c.db.persistSparseCatalogLocked(); err != nil {
		reg.removeEntry(meta.Name)
		_ = os.Remove(entry.vspvPath)
		_ = os.Remove(entry.mapPath)
		return nil, err
	}
	c.db.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) tryDropSparseIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.sparseIdx == nil {
		return false, nil
	}
	removed := d.sparseIdx.removeEntry(drop.Name)
	if removed == nil {
		return false, nil
	}
	if err := d.persistSparseCatalogLocked(); err != nil {
		d.sparseIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vspvPath)
	_ = os.Remove(removed.mapPath)
	d.advanceLayoutEpochLocked()
	return true, nil
}

// --- Live Mutation Maintenance -----------------------------------------------

func (e *sparseIndexEntry) upsertDocLocked(key string, doc []byte) {
	var hasStr bool
	var err error
	e.strBuf, hasStr, err = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
	if err != nil || !hasStr || len(e.strBuf) == 0 {
		e.deleteKeyLocked(key)
		return
	}
	if pErr := sparsevec.ParseBytesInto(&e.parseVec, e.strBuf); pErr != nil {
		return
	}
	if e.meta.Dim == 0 && e.parseVec.Dim > 0 && e.idx.Len() == 0 {
		e.meta.Dim = e.parseVec.Dim
		if reIdx, nErr := sparsevec.NewIndex(sparsevec.Config{
			Dim:          e.meta.Dim,
			Quantization: parseSparseQuant(e.meta.Quantization),
		}); nErr == nil {
			e.idx = reIdx
		}
	}
	if e.keyToDocID == nil {
		e.keyToDocID = bytemap.NewTable[uint64](0)
	}
	if oldID, exists := e.keyToDocID.Get(byteview.Bytes(key)); exists {
		e.idx.Delete(oldID)
		if err := e.idx.Insert(oldID, e.parseVec); err == nil {
			e.dirty = true
			e.dirtyOps++
		}
		return
	}
	e.nextDocID++
	docID := e.nextDocID
	ownedKey := strings.Clone(key)
	e.docIDToKey = append(e.docIDToKey, ownedKey)
	e.keyToDocID.Put(byteview.Bytes(ownedKey), docID)
	if err := e.idx.Insert(docID, e.parseVec); err == nil {
		e.dirty = true
		e.dirtyOps++
	}
}

func (e *sparseIndexEntry) deleteKeyLocked(key string) {
	if e.keyToDocID == nil {
		return
	}
	oldID, exists := e.keyToDocID.Get(byteview.Bytes(key))
	if !exists {
		return
	}
	e.keyToDocID.Delete(byteview.Bytes(key))
	if int(oldID) < len(e.docIDToKey) {
		e.docIDToKey[oldID] = ""
	}
	e.idx.Delete(oldID)
	e.dirty = true
	e.dirtyOps++
}

func (d *database) maybeFlushSparseEntryLocked(e *sparseIndexEntry, t *table) {
	if !e.dirty || e.dirtyOps < sidecarFlushDirtyThreshold {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	_ = e.persistLocked(tableGen, d.directorySync)
}

func (d *database) sparseOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.sparseIdx == nil || len(seeds) == 0 || !d.sparseIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.sparseIdx.tableEntries(tableName) {
		e.mu.Lock()
		for i := range seeds {
			e.upsertDocLocked(seeds[i].key, seeds[i].document)
		}
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) sparseOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.sparseIdx == nil || len(keys) == 0 || !d.sparseIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.sparseIdx.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) sparseOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.sparseIdx == nil || state == nil || !d.sparseIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.sparseIdx.tableEntries(tableName) {
		if state.truncated {
			_ = d.rebuildSparseEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			d.maybeFlushSparseEntryLocked(e, t)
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
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) sparseOnFKEditsLocked(tableName string, t *table, keys []string, edits map[string]*fkPlannedEdit) {
	if d.sparseIdx == nil || len(keys) == 0 || !d.sparseIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.sparseIdx.tableEntries(tableName) {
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
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) sparseOnTruncateTableLocked(tableName string, t *table) {
	if d.sparseIdx == nil || !d.sparseIdx.hasTableIndexes(tableName) {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	for _, e := range d.sparseIdx.tableEntries(tableName) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = make([]string, 1)
		e.resetKeyToDocID(0)
		dim := e.meta.Dim
		if dim == 0 {
			dim = sparsevec.DefaultBGEM3Dim
		}
		if idx, err := sparsevec.NewIndex(sparsevec.Config{
			Dim:          dim,
			Quantization: parseSparseQuant(e.meta.Quantization),
		}); err == nil {
			e.idx = idx
		}
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) sparseOnDropTableLocked(tableName string) {
	if d.sparseIdx == nil || !d.sparseIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.sparseIdx.tableEntries(tableName)
	for _, e := range entries {
		d.sparseIdx.removeEntry(e.meta.Name)
		_ = os.Remove(e.vspvPath)
		_ = os.Remove(e.mapPath)
	}
	_ = d.persistSparseCatalogLocked()
}

func (d *database) flushSparseIndexesLocked() error {
	if d.sparseIdx == nil {
		return nil
	}
	d.sparseIdx.mu.RLock()
	entries := make([]*sparseIndexEntry, 0, len(d.sparseIdx.byName))
	for _, e := range d.sparseIdx.byName {
		entries = append(entries, e)
	}
	d.sparseIdx.mu.RUnlock()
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

// --- SparseVec Query Pushdown (ORDER BY col <#> ? LIMIT K) -------------------

type sparseQueryPlan struct {
	tableName       string
	colPath         string
	constVec        sparsevec.SparseVec
	hasConstVec     bool
	vecParamOrdinal int // -1 when constVec is used
	constLimit      int
	limitOrdinal    int
	constOffset     int
	offsetOrdinal   int
	fastPred        []hnswFastPredTerm
	filterStmt      *query.Statement
}

func (p *sparseQueryPlan) release() {
	if p != nil && p.filterStmt != nil {
		p.filterStmt.Release()
		p.filterStmt = nil
	}
}

func compileSparseQueryPlan(src string, sel *sqlast.SelectStmt) *sparseQueryPlan {
	if sel == nil || len(sel.From) != 1 || sel.Limit == nil || len(sel.OrderBy) == 0 || sel.OrderBy[0].Desc ||
		sel.OrderBy[0].Nulls == sqlast.WindowNullsFirst {
		return nil
	}
	expr := unwrapScalarCast(sel.OrderBy[0].Scalar)
	if expr == nil || expr.Kind != sqlast.ScalarBinary || expr.Op != sqlast.ScalarVecInnerProduct {
		return nil
	}
	l, r := unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
	if l == nil || r == nil {
		return nil
	}
	var colPath string
	var qExpr *sqlast.ScalarExpr
	switch {
	case l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && len(l.Path.Segments) > 0:
		colPath, qExpr = string(l.Path.AppendPointer(nil)), r
	case r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && len(r.Path.Segments) > 0:
		colPath, qExpr = string(r.Path.AppendPointer(nil)), l
	default:
		return nil
	}
	if qExpr.Kind != sqlast.ScalarLiteral {
		return nil
	}

	plan := &sparseQueryPlan{
		tableName:       sel.From[0].Name,
		colPath:         colPath,
		vecParamOrdinal: -1,
		limitOrdinal:    -1,
		offsetOrdinal:   -1,
	}
	switch qExpr.Value.Kind {
	case sqlast.OperandString:
		if err := sparsevec.ParseInto(&plan.constVec, qExpr.Value.Text); err != nil {
			return nil
		}
		plan.hasConstVec = true
	case sqlast.OperandParam:
		plan.vecParamOrdinal = qExpr.Value.Ordinal
	default:
		return nil
	}
	switch sel.Limit.Kind {
	case sqlast.OperandNumber:
		n, err := strconv.Atoi(sel.Limit.Text)
		if err != nil || n < 0 {
			return nil
		}
		plan.constLimit = n
	case sqlast.OperandParam:
		plan.limitOrdinal = sel.Limit.Ordinal
	default:
		return nil
	}
	if sel.Offset != nil {
		switch sel.Offset.Kind {
		case sqlast.OperandNumber:
			n, err := strconv.Atoi(sel.Offset.Text)
			if err != nil || n < 0 {
				return nil
			}
			plan.constOffset = n
		case sqlast.OperandParam:
			plan.offsetOrdinal = sel.Offset.Ordinal
		default:
			return nil
		}
	}
	if sel.Where != nil {
		if fastPred, ok := compileHNSWFastPred(sel.Where); ok {
			plan.fastPred = fastPred
		}
		filterSel := &sqlast.SelectStmt{
			Columns: []sqlast.ResultColumn{{
				Path: &sqlast.PathExpr{
					Source:   0,
					Segments: []sqlast.Segment{{Key: "__spv_f"}},
				},
			}},
			From:   sel.From,
			Where:  sel.Where,
			Params: sel.Params,
		}
		filterStmt, err := query.PrepareParsedStatement(src, filterSel)
		if err != nil || filterStmt.RequiresCatalog() {
			if filterStmt != nil {
				filterStmt.Release()
			}
			return nil
		}
		plan.filterStmt = filterStmt
	}
	return plan
}

type sparseFilterEval struct {
	entry      *sparseIndexEntry
	table      *table
	snap       *durable.Snapshot
	fastPred   []hnswFastPredTerm
	filterStmt *query.Statement
	exec       query.Exec
	args       []any
	rawBuf     []byte
	rawSrc     query.ValidatedRawSource
	err        error
}

func (f *sparseFilterEval) match(docID uint64) bool {
	if f.err != nil {
		return false
	}
	if docID == 0 || docID >= uint64(len(f.entry.docIDToKey)) {
		return false
	}
	key := f.entry.docIDToKey[docID]
	if key == "" {
		return false
	}
	raw, found, err := snapshotAppendRawForTable(f.table, f.snap, f.rawBuf[:0], byteview.Bytes(key))
	f.rawBuf = raw
	if err != nil {
		f.err = err
		return false
	}
	if !found {
		return false
	}
	if len(f.fastPred) > 0 {
		if matched, ok := evalHNSWFastPred(f.fastPred, raw, f.args); ok {
			return matched
		}
	}
	f.rawSrc.Bind(raw)
	cursor, err := f.filterStmt.RunInto(&f.exec, query.FromValidatedRaw(&f.rawSrc), f.args)
	if err != nil {
		f.err = err
		return false
	}
	return cursor.Next()
}

func (c *conn) sparseQuerySource(
	ctx context.Context,
	plan *sparseQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
	if plan == nil || c.db == nil || c.db.sparseIdx == nil || t == nil {
		return query.Source{}, false, nil
	}
	entry := c.db.sparseIdx.lookup(plan.tableName, plan.colPath)
	if entry == nil {
		return query.Source{}, false, nil
	}
	limit, ok := bindHNSWIntOperand(plan.constLimit, plan.limitOrdinal, args)
	if !ok {
		return query.Source{}, false, nil
	}
	offset, ok := bindHNSWIntOperand(plan.constOffset, plan.offsetOrdinal, args)
	if !ok {
		return query.Source{}, false, nil
	}
	if limit == 0 {
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	searchK := limit + offset
	if searchK <= 0 {
		return query.Source{}, false, nil
	}

	sc := c.ensureSidecars()
	var qvec sparsevec.SparseVec
	if plan.vecParamOrdinal >= 0 {
		qBytes, ok := bindStringArg("", plan.vecParamOrdinal, args)
		if !ok || len(qBytes) == 0 {
			return query.Source{}, false, nil
		}
		if err := sparsevec.ParseBytesInto(&sc.sparseQuery, qBytes); err != nil {
			return query.Source{}, false, nil
		}
		qvec = sc.sparseQuery
	} else {
		qvec = plan.constVec
	}
	if sc.sparseScratch == nil {
		sc.sparseScratch = sparsevec.NewSearchScratch()
	}

	entry.mu.RLock()
	idx := entry.idx
	if idx == nil {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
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

	var filterFn func(uint64) bool
	if plan.filterStmt != nil {
		sc.sparseFilter.entry = entry
		sc.sparseFilter.table = t
		sc.sparseFilter.snap = snap
		sc.sparseFilter.fastPred = plan.fastPred
		sc.sparseFilter.filterStmt = plan.filterStmt
		sc.sparseFilter.exec.Options = c.exec.Options
		sc.sparseFilter.exec.Options.Workers = 1
		sc.sparseFilter.args = args
		sc.sparseFilter.err = nil
		if sc.sparseFilterFn == nil {
			sc.sparseFilterFn = sc.sparseFilter.match
		}
		filterFn = sc.sparseFilterFn
	}
	hits, sErr := idx.SearchInto(qvec, searchK, filterFn, sc.sparseScratch)
	var filterErr error
	if plan.filterStmt != nil {
		filterErr = sc.sparseFilter.err
		sc.sparseFilter.entry = nil
		sc.sparseFilter.table = nil
		sc.sparseFilter.snap = nil
		sc.sparseFilter.fastPred = nil
		sc.sparseFilter.filterStmt = nil
		sc.sparseFilter.args = nil
		sc.sparseFilter.rawSrc.Bind(nil)
	}
	if filterErr != nil {
		entry.mu.RUnlock()
		return query.Source{}, false, filterErr
	}
	if sErr != nil {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	// The index returns only rows with a nonzero product. Rows with a zero
	// product come before negative ones and rows without a vector after them
	// all, so scan the table when either kind can be among the first K.
	if int(snap.Len()) > len(hits) && (len(hits) < searchK || hits[len(hits)-1].Score <= 0) {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	docIDs := sc.docIDs[:0]
	for i := range hits {
		docIDs = append(docIDs, hits[i].DocID)
	}
	sc.docIDs = docIDs
	src, err := c.materializeDocIDsToSegment(ctx, t, snap, entry.docIDToKey, docIDs)
	entry.mu.RUnlock()
	if err != nil {
		return query.Source{}, false, err
	}
	return src, true, nil
}
