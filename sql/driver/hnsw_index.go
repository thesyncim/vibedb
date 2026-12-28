//go:build !noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/memlife"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	hnswCatalogSidecarFilename = "hnsw_indexes.json"

	hnswFlushDirtyThreshold = 256
	hnswMaxEfSearch         = 65536
)

var hnswMapMagic = [8]byte{'V', 'H', 'M', 'A', 'P', '0', '0', '1'}

type hnswSearchResults = []hnsw.SearchResult

type hnswIndexMeta struct {
	Table          string `json:"table"`
	Name           string `json:"name"`
	ColumnPath     string `json:"column_path"`
	Dim            int    `json:"dim"`
	Metric         string `json:"metric"`
	Quantization   string `json:"quantization"`
	KeepFloat32    bool   `json:"keep_float32"`
	M              int    `json:"m"`
	EfConstruction int    `json:"ef_construction"`
	EfSearch       int    `json:"ef_search"`
	RaBitQBits     int    `json:"rabitq_bits,omitempty"`
	UseVVR1        bool   `json:"use_vvr1,omitempty"`
	FileBase       string `json:"file_base"`
}

type hnswCatalogFile struct {
	Version int             `json:"version"`
	Indexes []hnswIndexMeta `json:"indexes,omitempty"`
}

type hnswIndexEntry struct {
	mu             sync.RWMutex
	meta           hnswIndexMeta
	metric         hnsw.Metric
	quant          hnsw.Quantization
	vhnswPath      string
	mapPath        string
	rbqPath        string
	vvr1Path       string
	vvr1MapPath    string
	colPtr         vibejson.CompiledPointer
	idx            *hnsw.Index
	rbqEx          *hnsw.IVFRaBitQEx
	rbqDirty       bool
	rbqScratchPool memlife.Pool[rbqEntryScratch]
	vvr1           *hnsw.VamanaRaBitQ
	vvr1DocIDs     []uint64
	vvr1Dirty      bool
	vvr1Pool       memlife.Pool[vvr1EntryScratch]
	nextDocID      uint64
	docIDToKey     []string // dense 1-based docID -> storage key (slot 0 unused)
	keyToDocID     *bytemap.Table[uint64]
	parseBuf       []float32
	strBuf         []byte
	dirty          bool
	metaDirty      bool
	dirtyOps       int
}

type hnswVectorFallback struct {
	gen uint64
	mgr *ext.Manager
}

type hnswRegistry struct {
	sidecarRegistry[hnswIndexEntry]
	vectorFallback    atomic.Pointer[hnswVectorFallback]
	vectorFallbackGen uint64
	vectorFallbackM   *ext.Manager // cached ext.Manager with "vector" enabled
}

func newHNSWRegistry() *hnswRegistry {
	return &hnswRegistry{}
}

func (r *hnswRegistry) hasIndexName(name string) bool {
	if r == nil {
		return false
	}
	return r.snap.Load().findName(name) != nil
}

func (r *hnswRegistry) vectorFallbackExt(base *ext.Manager) *ext.Manager {
	if base != nil && base.IsEnabled("vector") {
		return base
	}
	var gen uint64
	if base != nil {
		gen = base.Generation() + 1
	}
	if cached := r.vectorFallback.Load(); cached != nil && cached.gen == gen {
		return cached.mgr
	}
	r.mu.Lock()
	if r.vectorFallbackM == nil || r.vectorFallbackGen != gen {
		m := ext.NewManager()
		if base != nil {
			for _, inst := range base.Installed() {
				_ = m.CreateExtension(inst.Name, ext.CreateOptions{IfNotExists: true})
			}
		}
		_ = m.CreateExtension("vector", ext.CreateOptions{IfNotExists: true})
		r.vectorFallbackM = m
		r.vectorFallbackGen = gen
		r.vectorFallback.Store(&hnswVectorFallback{gen: gen, mgr: m})
	}
	cached := r.vectorFallbackM
	r.mu.Unlock()
	return cached
}

func (r *hnswRegistry) snapshotMetas() []hnswIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]hnswIndexMeta, 0, len(r.entries))
	for i := range r.entries {
		e := r.entries[i].entry
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b hnswIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *hnswRegistry) lookupForQuery(tableName, colPath string, metric hnsw.Metric) *hnswIndexEntry {
	if r == nil {
		return nil
	}
	entries := r.snap.Load().tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if e.meta.ColumnPath == colPath && e.metric == metric {
			return e
		}
	}
	return nil
}

func (r *hnswRegistry) hasTableIndexes(tableName string) bool {
	if r == nil {
		return false
	}
	return r.snap.Load().findTable(tableName) != nil
}

func (r *hnswRegistry) tableEntries(tableName string) sidecarEntrySlice[hnswIndexEntry] {
	if r == nil {
		return sidecarEntrySlice[hnswIndexEntry]{}
	}
	return r.snap.Load().tableEntries(tableName)
}

func (r *hnswRegistry) addEntryLocked(e *hnswIndexEntry) {
	r.mu.Lock()
	r.addLocked(e.meta.Name, e.meta.Table, 0, e)
	r.mu.Unlock()
}

func (r *hnswRegistry) removeEntryLocked(name string) *hnswIndexEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.removeLocked(name)
}

func (e *hnswIndexEntry) hnswConfig(dim, initialCap int) hnsw.Config {
	return hnsw.Config{
		Dim:             dim,
		Metric:          e.metric,
		Quantization:    e.quant,
		KeepFloat32:     e.meta.KeepFloat32,
		M:               e.meta.M,
		EfConstruction:  e.meta.EfConstruction,
		EfSearch:        e.meta.EfSearch,
		InitialCapacity: initialCap,
	}
}

func parseHNSWMetricName(s string) (hnsw.Metric, string, error) {
	trimmed := strings.TrimSpace(s)
	switch {
	case trimmed == "" || eqFoldASCII(trimmed, "cosine") || eqFoldASCII(trimmed, "cos") || eqFoldASCII(trimmed, "vector_cosine_ops"):
		return hnsw.MetricCosine, "cosine", nil
	case eqFoldASCII(trimmed, "l2") || eqFoldASCII(trimmed, "euclidean") || eqFoldASCII(trimmed, "vector_l2_ops"):
		return hnsw.MetricL2, "l2", nil
	case eqFoldASCII(trimmed, "ip") || eqFoldASCII(trimmed, "inner_product") || eqFoldASCII(trimmed, "dot") || eqFoldASCII(trimmed, "vector_ip_ops"):
		return hnsw.MetricInnerProduct, "ip", nil
	default:
		return 0, "", fmt.Errorf("vibedb: unsupported HNSW metric %q (expected 'cosine', 'l2', or 'ip')", s)
	}
}

func parseHNSWQuantName(s string) (hnsw.Quantization, string, error) {
	q, _, norm, err := parseHNSWQuantAndRBQ(s)
	return q, norm, err
}

func parseHNSWQuantAndRBQ(s string) (hnsw.Quantization, int, string, error) {
	q, rbqBits, _, norm, err := parseHNSWQuantOptions(s)
	return q, rbqBits, norm, err
}

func parseHNSWQuantOptions(s string) (hnsw.Quantization, int, bool, string, error) {
	trimmed := strings.TrimSpace(s)
	switch {
	case trimmed == "" || eqFoldASCII(trimmed, "sq8"):
		return hnsw.QuantSQ8, 0, false, "sq8", nil
	case eqFoldASCII(trimmed, "sq4"):
		return hnsw.QuantSQ4, 0, false, "sq4", nil
	case eqFoldASCII(trimmed, "f32") || eqFoldASCII(trimmed, "float32") || eqFoldASCII(trimmed, "none"):
		return hnsw.QuantNone, 0, false, "f32", nil
	case eqFoldASCII(trimmed, "rabitq2") || eqFoldASCII(trimmed, "rbq2"):
		return hnsw.QuantSQ4, 2, false, "rabitq2", nil
	case eqFoldASCII(trimmed, "rabitq4") || eqFoldASCII(trimmed, "rbq4") || eqFoldASCII(trimmed, "rabitq"):
		return hnsw.QuantSQ4, 4, false, "rabitq4", nil
	case eqFoldASCII(trimmed, "vamana2") || eqFoldASCII(trimmed, "vvr2"):
		return hnsw.QuantSQ4, 2, true, "vamana2", nil
	case eqFoldASCII(trimmed, "vamana") || eqFoldASCII(trimmed, "vamana4") || eqFoldASCII(trimmed, "vvr1") || eqFoldASCII(trimmed, "vvr4"):
		return hnsw.QuantSQ4, 4, true, "vamana4", nil
	default:
		return 0, 0, false, "", fmt.Errorf("vibedb: unsupported HNSW quantization %q (expected 'sq8', 'sq4', 'f32', 'rabitq2', 'rabitq4', 'vamana2', or 'vamana4')", s)
	}
}

type preparedHNSWIndexDDL struct {
	create *sqlast.CreateIndexStmt
}

func (c *conn) prepareHNSWIndexDDL(tree *sqlast.Statement) (*preparedHNSWIndexDDL, error) {
	if tree == nil || tree.Kind != sqlast.KindCreateIndex || tree.CreateIndex == nil {
		return nil, errors.New("vibedb: invalid CREATE INDEX ... USING hnsw descriptor")
	}
	if len(tree.CreateIndex.Paths) != 1 {
		return nil, errors.New("vibedb: USING hnsw requires exactly one vector column")
	}
	if tree.CreateIndex.Unique {
		return nil, errors.New("vibedb: USING hnsw does not support UNIQUE")
	}
	return &preparedHNSWIndexDDL{create: tree.CreateIndex}, nil
}

func (c *conn) execHNSWIndexDDL(ctx context.Context, ddl *preparedHNSWIndexDDL) (sqldriver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if c.tx != nil {
		return nil, ErrDDLInTransaction
	}
	if ddl == nil || ddl.create == nil {
		return nil, errors.New("vibedb: missing prepared HNSW index DDL")
	}
	spec := ddl.create
	colPtr := string(spec.Paths[0].AppendPointer(nil))
	colName := columnNameFromPointer(colPtr)
	idxName := spec.Name
	if idxName == "" {
		idxName = fmt.Sprintf("%s_%s_hnsw_idx", spec.Table, colName)
	}

	meta := hnswIndexMeta{
		Table:          spec.Table,
		Name:           idxName,
		ColumnPath:     colPtr,
		Metric:         "cosine",
		Quantization:   "sq8",
		KeepFloat32:    true,
		M:              hnsw.DefaultM,
		EfConstruction: hnsw.DefaultEfConstruction,
		EfSearch:       hnsw.DefaultEfSearch,
		FileBase:       sidecarFileBase("hnsw", spec.Table, idxName),
	}
	explicitMetric := false
	explicitKeepF32 := false
	if len(spec.OpClasses) > 0 && spec.OpClasses[0] != "" {
		if _, normMetric, err := parseHNSWMetricName(spec.OpClasses[0]); err == nil {
			meta.Metric = normMetric
		}
	}
	for _, opt := range spec.WithParams {
		var fold foldBuffer
		key := fold.lower(strings.TrimSpace(opt.Name))
		val := strings.TrimSpace(opt.Value)
		switch key {
		case "m":
			n, err := strconv.Atoi(val)
			if err != nil || n < 2 || n > 256 {
				return nil, fmt.Errorf("vibedb: HNSW option m=%q must be an integer in [2, 256]", val)
			}
			meta.M = n
		case "ef_construction":
			n, err := strconv.Atoi(val)
			if err != nil || n < 1 || n > hnswMaxEfSearch {
				return nil, fmt.Errorf("vibedb: HNSW option ef_construction=%q must be a positive integer", val)
			}
			meta.EfConstruction = n
		case "ef_search":
			n, err := strconv.Atoi(val)
			if err != nil || n < 1 || n > hnswMaxEfSearch {
				return nil, fmt.Errorf("vibedb: HNSW option ef_search=%q must be a positive integer", val)
			}
			meta.EfSearch = n
		case "quantization", "quant":
			_, rbqBits, useVVR1, normQuant, err := parseHNSWQuantOptions(val)
			if err != nil {
				return nil, err
			}
			meta.Quantization = normQuant
			meta.RaBitQBits = rbqBits
			meta.UseVVR1 = useVVR1
		case "keep_float32":
			b, err := strconv.ParseBool(fold.lower(val))
			if err != nil {
				return nil, fmt.Errorf("vibedb: HNSW option keep_float32=%q must be boolean", val)
			}
			meta.KeepFloat32 = b
			explicitKeepF32 = true
		case "metric", "distance":
			_, normMetric, err := parseHNSWMetricName(val)
			if err != nil {
				return nil, err
			}
			meta.Metric = normMetric
			explicitMetric = true
		case "opclass":
			if !explicitMetric {
				_, normMetric, err := parseHNSWMetricName(val)
				if err != nil {
					return nil, err
				}
				meta.Metric = normMetric
			}
		default:
			return nil, fmt.Errorf("vibedb: unsupported HNSW index option %q", opt.Name)
		}
	}
	if meta.Quantization == "f32" && !explicitKeepF32 {
		meta.KeepFloat32 = true
	}

	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables.find(spec.Table)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, spec.Table)
	}
	// Check duplicate name against regular indexes on all tables.
	for tblName, tbl := range c.db.tables.all {
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name == idxName {
				if spec.IfNotExists && tblName == spec.Table {
					return result{}, nil
				}
				return nil, fmt.Errorf("%w: %q", ErrIndexExists, idxName)
			}
		}
	}
	reg, err := c.db.hnswRegistryLocked()
	if err != nil {
		return nil, err
	}
	reg.mu.RLock()
	existing, dup := reg.findLocked(idxName)
	reg.mu.RUnlock()
	if dup {
		if spec.IfNotExists && existing.meta.Table == spec.Table {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, idxName)
	}

	if err := os.MkdirAll(c.db.dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("vibedb: create table directory for HNSW index: %w", err)
	}
	entry, err := c.db.newHNSWEntryFromMeta(meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildHNSWEntryLocked(entry, t); err != nil {
		return nil, err
	}
	tableGen := uint64(0)
	if t.collection != nil {
		tableGen = t.collection.Generation()
	}
	entry.mu.Lock()
	persistErr := entry.persistLocked(tableGen, c.db.directorySync)
	entry.mu.Unlock()
	if persistErr != nil {
		return nil, persistErr
	}
	reg.addEntryLocked(entry)
	if err := c.db.persistHNSWCatalogLocked(); err != nil {
		reg.removeEntryLocked(idxName)
		_ = os.Remove(entry.vhnswPath)
		_ = os.Remove(entry.mapPath)
		_ = os.Remove(entry.rbqPath)
		_ = os.Remove(entry.vvr1Path)
		_ = os.Remove(entry.vvr1MapPath)
		return nil, err
	}
	return result{}, nil
}

// validateDropHNSWIndexLocked checks during prepare-time surface validation whether
// drop targets an existing HNSW index.
func (d *database) validateDropHNSWIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.hnsw == nil {
		return false, nil
	}
	d.hnsw.mu.RLock()
	entry, ok := d.hnsw.findLocked(drop.Name)
	d.hnsw.mu.RUnlock()
	if !ok {
		return false, nil
	}
	if drop.Table != "" && entry.meta.Table != drop.Table {
		if drop.IfExists {
			return true, nil
		}
		return true, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	return true, nil
}

// tryDropHNSWIndexLocked checks if drop targets an HNSW index.
// Returns (handled, err). When handled is true, the caller skips durable table rebuild.
func (d *database) tryDropHNSWIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.hnsw == nil {
		return false, nil
	}
	d.hnsw.mu.RLock()
	entry, ok := d.hnsw.findLocked(drop.Name)
	d.hnsw.mu.RUnlock()
	if !ok {
		return false, nil
	}
	if drop.Table != "" && entry.meta.Table != drop.Table {
		if drop.IfExists {
			return true, nil
		}
		return true, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	removed := d.hnsw.removeEntryLocked(drop.Name)
	if removed == nil {
		return true, nil
	}
	if err := d.persistHNSWCatalogLocked(); err != nil {
		d.hnsw.addEntryLocked(removed)
		return true, err
	}
	_ = os.Remove(removed.vhnswPath)
	_ = os.Remove(removed.mapPath)
	_ = os.Remove(removed.rbqPath)
	_ = os.Remove(removed.vvr1Path)
	_ = os.Remove(removed.vvr1MapPath)
	_ = d.directorySync(d.dataDir)
	return true, nil
}

func (e *hnswIndexEntry) upsertKeyDocLocked(key string, doc []byte) {
	vec, strBuf, hasVec, err := extractVectorFromJSON(e.colPtr, doc, e.parseBuf, e.strBuf)
	e.parseBuf = vec
	e.strBuf = strBuf
	if err != nil || !hasVec {
		e.deleteKeyLocked(key)
		return
	}
	if e.idx == nil {
		idx, newErr := hnsw.New(e.hnswConfig(len(vec), 64))
		if newErr != nil {
			return
		}
		e.idx = idx
		e.meta.Dim = len(vec)
		e.metaDirty = true
	}
	if len(vec) != e.meta.Dim {
		e.deleteKeyLocked(key)
		return
	}
	if e.keyToDocID == nil {
		e.keyToDocID = bytemap.NewTable[uint64](0)
	}
	docID, exists := e.keyToDocID.Get(byteview.Bytes(key))
	if !exists {
		e.nextDocID++
		docID = e.nextDocID
		keyCopy := strings.Clone(key)
		for uint64(len(e.docIDToKey)) <= docID {
			e.docIDToKey = append(e.docIDToKey, "")
		}
		e.docIDToKey[docID] = keyCopy
		e.keyToDocID.Put(byteview.Bytes(keyCopy), docID)
	}
	if err := e.idx.Insert(docID, vec); err == nil {
		if exists && e.rbqEx != nil {
			e.rbqEx.MarkDeleted(docID)
		}
		if e.meta.RaBitQBits > 0 {
			e.rbqDirty = true
		}
		if e.meta.UseVVR1 {
			e.vvr1Dirty = true
		}
		e.dirty = true
		e.dirtyOps++
	}
}

func (e *hnswIndexEntry) deleteKeyLocked(key string) {
	if e.keyToDocID == nil {
		return
	}
	docID, exists := e.keyToDocID.Get(byteview.Bytes(key))
	if !exists {
		return
	}
	if e.idx != nil {
		e.idx.Delete(docID)
	}
	if e.rbqEx != nil {
		e.rbqEx.MarkDeleted(docID)
	}
	if e.meta.RaBitQBits > 0 {
		e.rbqDirty = true
	}
	if e.meta.UseVVR1 {
		e.vvr1Dirty = true
	}
	e.keyToDocID.Delete(byteview.Bytes(key))
	if docID < uint64(len(e.docIDToKey)) {
		e.docIDToKey[docID] = ""
	}
	e.dirty = true
	e.dirtyOps++
}

func (d *database) maybeFlushHNSWEntryLocked(e *hnswIndexEntry, t *table) {
	metaDirty := false
	e.mu.Lock()
	if e.metaDirty {
		metaDirty = true
		e.metaDirty = false
	}
	shouldFlush := e.dirty && (e.dirtyOps >= hnswFlushDirtyThreshold || metaDirty)
	if shouldFlush {
		tableGen := uint64(0)
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		_ = e.persistLocked(tableGen, d.directorySync)
	}
	e.mu.Unlock()
	if metaDirty {
		_ = d.persistHNSWCatalogLocked()
	}
}

func (d *database) hnswOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.hnsw == nil || len(seeds) == 0 || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	entries := d.hnsw.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		for i := range seeds {
			e.upsertKeyDocLocked(seeds[i].key, seeds[i].document)
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.hnsw == nil || len(keys) == 0 || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	entries := d.hnsw.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.hnsw == nil || state == nil || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	entries := d.hnsw.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		for wi := range state.writes.count() {
			k, m := state.writes.at(wi)
			if !m.existed && m.remove {
				continue
			}
			if m.remove {
				e.deleteKeyLocked(k)
			} else {
				e.upsertKeyDocLocked(k, m.document())
			}
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnFKEditsLocked(tableName string, t *table, tp *fkTablePlan) {
	if d.hnsw == nil || tp == nil || len(tp.edits) == 0 || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	entries := d.hnsw.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		for i := range tp.edits {
			ed := &tp.edits[i]
			if !ed.existed && ed.remove {
				continue
			}
			k := tp.KeyString(i)
			if ed.remove {
				e.deleteKeyLocked(k)
			} else {
				e.upsertKeyDocLocked(k, ed.newDoc)
			}
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnTruncateTableLocked(tableName string, t *table) {
	if d.hnsw == nil || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	tableGen := uint64(0)
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	entries := d.hnsw.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = make([]string, 1)
		e.keyToDocID = resetSidecarKeyMap(e.keyToDocID, 0)
		e.rbqEx = nil
		e.rbqDirty = false
		if e.meta.Dim > 0 {
			if idx, err := hnsw.New(e.hnswConfig(e.meta.Dim, 0)); err == nil {
				e.idx = idx
			} else {
				e.idx = nil
			}
		} else {
			e.idx = nil
		}
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) hnswOnDropTableLocked(tableName string) {
	if d.hnsw == nil || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	entries := d.hnsw.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		d.hnsw.removeEntryLocked(e.meta.Name)
		_ = os.Remove(e.vhnswPath)
		_ = os.Remove(e.mapPath)
		_ = os.Remove(e.rbqPath)
		_ = os.Remove(e.vvr1Path)
		_ = os.Remove(e.vvr1MapPath)
	}
	_ = d.persistHNSWCatalogLocked()
	_ = d.directorySync(d.dataDir)
}

func (d *database) flushHNSWIndexesLocked() error {
	if d.hnsw == nil {
		return nil
	}
	entries := d.hnsw.snapshotEntries()

	var firstErr error
	metaChanged := false
	for _, e := range entries {
		e.mu.Lock()
		if e.metaDirty {
			metaChanged = true
			e.metaDirty = false
		}
		if e.dirty {
			tableGen := uint64(0)
			if t := d.tables.get(e.meta.Table); t != nil && t.collection != nil {
				tableGen = t.collection.Generation()
			}
			if err := e.persistLocked(tableGen, d.directorySync); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		e.mu.Unlock()
	}
	if metaChanged {
		if err := d.persistHNSWCatalogLocked(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *conn) execSetConfig(stmt *sqlast.SetConfigStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing SET configuration descriptor")
	}
	var fold foldBuffer
	switch fold.lower(stmt.Name) {
	case "hnsw.ef_search":
		local := c.txLocalSettings()
		if stmt.Reset {
			if stmt.Local && local != nil {
				local.hnswEfSearch = 0
				local.hasHNSWEfSearch = true
			} else {
				c.hnswEfSearch = 0
			}
			return result{}, nil
		}
		val, err := strconv.Atoi(strings.TrimSpace(stmt.Value))
		if err != nil || val < 1 || val > hnswMaxEfSearch {
			return nil, fmt.Errorf("vibedb: invalid value %q for parameter \"hnsw.ef_search\" (expected integer in [1, %d])", stmt.Value, hnswMaxEfSearch)
		}
		if stmt.Local && local != nil {
			local.hnswEfSearch = val
			local.hasHNSWEfSearch = true
		} else if !stmt.Local {
			c.hnswEfSearch = val
		}
		return result{}, nil
	case "pg_trgm.similarity_threshold":
		local := c.txLocalSettings()
		if stmt.Reset {
			if stmt.Local && local != nil {
				local.trgmSimThreshold = 0.3
				local.hasTrgmSimThreshold = true
			} else if c.sidecars != nil {
				c.sidecars.trgmSimThreshold = 0
				c.sidecars.hasTrgmSimThreshold = false
			}
			return result{}, nil
		}
		f, err := strconv.ParseFloat(strings.TrimSpace(stmt.Value), 32)
		if err != nil || f < 0 || f > 1 {
			return nil, fmt.Errorf("vibedb: invalid value %q for parameter \"pg_trgm.similarity_threshold\" (expected float in [0, 1])", stmt.Value)
		}
		if stmt.Local && local != nil {
			local.trgmSimThreshold = float32(f)
			local.hasTrgmSimThreshold = true
		} else if !stmt.Local {
			sc := c.ensureSidecars()
			sc.trgmSimThreshold = float32(f)
			sc.hasTrgmSimThreshold = true
		}
		return result{}, nil
	case "pg_trgm.word_similarity_threshold", "ivfflat.probes":
		return result{}, nil
	case "client_encoding":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !eqFoldASCII(v, "UTF8") && !eqFoldASCII(v, "UTF-8") && !eqFoldASCII(v, "UNICODE") && !eqFoldASCII(v, "DEFAULT") {
				return nil, fmt.Errorf("vibedb: unsupported client_encoding %q (expected UTF8)", stmt.Value)
			}
		}
		return result{}, nil
	case "standard_conforming_strings":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !eqFoldASCII(v, "on") && !eqFoldASCII(v, "true") && v != "1" && !eqFoldASCII(v, "yes") && !eqFoldASCII(v, "default") {
				return nil, fmt.Errorf("vibedb: standard_conforming_strings must be on (got %q)", stmt.Value)
			}
		}
		return result{}, nil
	case "search_path":
		if !stmt.Reset {
			for _, part := range strings.Split(stmt.Value, ",") {
				p := strings.Trim(strings.TrimSpace(part), `"`)
				if p == "" || eqFoldASCII(p, "public") || eqFoldASCII(p, "pg_catalog") || eqFoldASCII(p, "$user") || eqFoldASCII(p, "default") {
					continue
				}
				return nil, fmt.Errorf("vibedb: unsupported search_path schema %q", p)
			}
		}
		return result{}, nil
	case "statement_timeout",
		"lock_timeout",
		"idle_in_transaction_session_timeout",
		"idle_session_timeout",
		"check_function_bodies",
		"xmloption",
		"client_min_messages",
		"row_security",
		"default_tablespace",
		"default_table_access_method",
		"default_transaction_isolation",
		"default_transaction_read_only",
		"application_name",
		"bytea_output",
		"datestyle",
		"extra_float_digits",
		"intervalstyle",
		"synchronous_commit",
		"timezone",
		"transaction_timeout",
		"all":
		return result{}, nil
	default:
		return nil, fmt.Errorf("vibedb: unrecognized configuration parameter %q", stmt.Name)
	}
}

func (c *conn) effectiveHNSWEfSearch() int {
	if local := c.txLocalSettings(); local != nil && local.hasHNSWEfSearch {
		return local.hnswEfSearch
	}
	return c.hnswEfSearch
}

// populatePGHNSWIndexes appends HNSW vector indexes to pg_catalog.pg_indexes.
func populatePGHNSWIndexes(col *store.Table, snap *pgCatalogSnapshot, seq int, buf []byte) (int, []byte, error) {
	if snap == nil || len(snap.hnswIndexes) == 0 {
		return seq, buf, nil
	}
	for _, idx := range snap.hnswIndexes {
		colName := columnNameFromPointer(idx.ColumnPath)
		indexDef := fmt.Sprintf(
			"CREATE INDEX %s ON public.%s USING hnsw (%s) WITH (m=%d, ef_construction=%d, quantization='%s', metric='%s')",
			idx.Name, idx.Table, colName, idx.M, idx.EfConstruction, idx.Quantization, idx.Metric,
		)
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(idx.Table).
			RawUnchecked(`,"indexname":`).String(idx.Name).
			RawUnchecked(`,"tablespace":null,"indexdef":`).String(indexDef).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return seq, buf, err
		}
	}
	return seq, buf, nil
}
