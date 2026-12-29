//go:build !noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibevec/sparsevec"
)

const sparseCatalogSidecarFilename = "sparsevec_indexes.json"

var sparseMapMagic = [8]byte{'V', 'S', 'M', 'A', 'P', '0', '0', '1'}

type (
	sparseSearchScratchPtr = *sparsevec.SearchScratch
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

type sparseRegistry struct {
	sidecarRegistry[sparseIndexEntry]
}

func newSparseRegistry() *sparseRegistry {
	return &sparseRegistry{}
}

func (r *sparseRegistry) hasTableIndexes(tableName string) bool {
	return r != nil && r.hasTableEntries(tableName)
}

func (r *sparseRegistry) lookup(tableName, colPath string) *sparseIndexEntry {
	if r == nil {
		return nil
	}
	return sidecarFindByColumn(&r.sidecarRegistry, tableName, func(e *sparseIndexEntry) bool {
		return e.meta.ColumnPath == colPath
	})
}

func (r *sparseRegistry) addEntry(e *sparseIndexEntry) {
	r.sidecarRegistry.addEntry(e.meta.Name, e.meta.Table, 0, e)
}

func (r *sparseRegistry) removeEntry(name string) *sparseIndexEntry {
	return r.sidecarRegistry.removeEntry(name)
}

func readSparseIndexMeta(e *sparseIndexEntry) sparseIndexMeta {
	e.mu.RLock()
	m := e.meta
	e.mu.RUnlock()
	return m
}

func cmpSparseIndexMeta(a, b sparseIndexMeta) int {
	if c := strings.Compare(a.Table, b.Table); c != 0 {
		return c
	}
	return strings.Compare(a.Name, b.Name)
}

func (r *sparseRegistry) snapshotMetas() []sparseIndexMeta {
	return snapshotSidecarMetas(&r.sidecarRegistry, readSparseIndexMeta, cmpSparseIndexMeta)
}

func (d *database) sparseCatalogPath() string {
	return filepath.Join(d.dataDir, sparseCatalogSidecarFilename)
}

func (d *database) persistSparseCatalogLocked() error {
	if d.sparseIdx == nil {
		return nil
	}
	return persistSidecarCatalog(d, &d.sparseIdx.sidecarRegistry, d.sparseCatalogPath(), "sparsevec catalog", readSparseIndexMeta, cmpSparseIndexMeta)
}

func parseSparseQuant(s string) sparsevec.Quantization {
	if eqFoldASCII(strings.TrimSpace(s), "u8") {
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

func (e *sparseIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.idx != nil {
		if err := e.idx.Save(e.vspvPath); err != nil {
			return fmt.Errorf("vibedb: save sparsevec index %q: %w", e.meta.Name, err)
		}
	}
	if err := saveVectorMap(e.mapPath, sparseMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.keyToDocID, syncDirFn); err != nil {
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
		t, exists := d.tables.find(meta.Table)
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
		mapGen, nextID, idToKey, keyToID, mErr := loadVectorMap(entry.mapPath, sparseMapMagic, "sidecar")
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
	e.keyToDocID = resetSidecarKeyMap(e.keyToDocID, 0)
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
	limits, err := t.mutationLimits()
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	detectedDim := e.meta.Dim
	if err := t.rangeSnapshotRaw(snap, limits.MaxKeyBytes, func(key, doc []byte) error {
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

	t, ok := c.db.tables.find(ddl.tableName)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.sparseRegistryLocked()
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
		case eqFoldASCII(p.Name, "dim") || eqFoldASCII(p.Name, "dimensions"):
			if v, pErr := strconv.Atoi(strings.TrimSpace(p.Value)); pErr == nil && v > 0 {
				dim = uint32(v)
			}
		case eqFoldASCII(p.Name, "quantization"):
			if eqFoldASCII(strings.TrimSpace(p.Value), "u8") {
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
	return tryDropSidecarIndex(d, &d.sparseIdx.sidecarRegistry, drop.Name, d.persistSparseCatalogLocked, d.sparseIdx.addEntry, func(e *sparseIndexEntry) []string {
		return []string{e.vspvPath, e.mapPath}
	})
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
	_ = e.persistLocked(sidecarTableGen(t), d.directorySync)
}

func (d *database) sparseOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.sparseIdx == nil || len(seeds) == 0 {
		return
	}
	sidecarVisitTableEntries(&d.sparseIdx.sidecarRegistry, tableName, func(e *sparseIndexEntry) {
		e.mu.Lock()
		for i := range seeds {
			e.upsertDocLocked(seeds[i].key, seeds[i].document)
		}
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	})
}

func (d *database) sparseOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.sparseIdx == nil || len(keys) == 0 {
		return
	}
	sidecarVisitTableEntries(&d.sparseIdx.sidecarRegistry, tableName, func(e *sparseIndexEntry) {
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	})
}

func (d *database) sparseOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.sparseIdx == nil || state == nil {
		return
	}
	sidecarVisitTableEntries(&d.sparseIdx.sidecarRegistry, tableName, func(e *sparseIndexEntry) {
		if state.truncated {
			_ = d.rebuildSparseEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			d.maybeFlushSparseEntryLocked(e, t)
			e.mu.Unlock()
			return
		}
		e.mu.Lock()
		sidecarApplyTxWrites(state, e.deleteKeyLocked, e.upsertDocLocked)
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	})
}

func (d *database) sparseOnFKEditsLocked(tableName string, t *table, tp *fkTablePlan) {
	if d.sparseIdx == nil || tp == nil || len(tp.edits) == 0 {
		return
	}
	sidecarVisitTableEntries(&d.sparseIdx.sidecarRegistry, tableName, func(e *sparseIndexEntry) {
		e.mu.Lock()
		sidecarApplyFKEdits(tp, e.deleteKeyLocked, e.upsertDocLocked)
		d.maybeFlushSparseEntryLocked(e, t)
		e.mu.Unlock()
	})
}

func (d *database) sparseOnTruncateTableLocked(tableName string, t *table) {
	if d.sparseIdx == nil {
		return
	}
	tableGen := sidecarTableGen(t)
	sidecarVisitTableEntries(&d.sparseIdx.sidecarRegistry, tableName, func(e *sparseIndexEntry) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = make([]string, 1)
		e.keyToDocID = resetSidecarKeyMap(e.keyToDocID, 0)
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
	})
}

func (d *database) sparseOnDropTableLocked(tableName string) {
	if d.sparseIdx == nil {
		return
	}
	sidecarDropTableEntries(&d.sparseIdx.sidecarRegistry, tableName,
		func(e *sparseIndexEntry) string { return e.meta.Name },
		func(e *sparseIndexEntry) { _ = os.Remove(e.vspvPath); _ = os.Remove(e.mapPath) },
		d.persistSparseCatalogLocked,
	)
}

func (d *database) flushSparseIndexesLocked() error {
	if d.sparseIdx == nil {
		return nil
	}
	return flushSidecarIndexes(d, &d.sparseIdx.sidecarRegistry, func(e *sparseIndexEntry) string { return e.meta.Table }, func(e *sparseIndexEntry, tableGen uint64) error {
		e.mu.Lock()
		defer e.mu.Unlock()
		if !e.dirty {
			return nil
		}
		return e.persistLocked(tableGen, d.directorySync)
	})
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
	if sel == nil || len(sel.From) != 1 || sel.Limit == nil || sel.FetchWithTies() || len(sel.OrderBy) == 0 || sel.OrderBy[0].Desc ||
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
	var limOK bool
	plan.constLimit, plan.limitOrdinal, plan.constOffset, plan.offsetOrdinal, limOK = parseSidecarLimitOffset(sel)
	if !limOK {
		return nil
	}
	var filtOK bool
	plan.fastPred, plan.filterStmt, filtOK = compileSidecarFilter(src, sel, "__spv_f")
	if !filtOK {
		return nil
	}
	return plan
}

type sparseFilterEval struct {
	entry *sparseIndexEntry
	eval  hnswFilterEval
}

func (f *sparseFilterEval) match(docID uint64) bool {
	if f.eval.err != nil || docID == 0 || docID >= uint64(len(f.entry.docIDToKey)) {
		return false
	}
	return f.eval.matchKey(f.entry.docIDToKey[docID])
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
		sc.sparseFilter.eval.table = t
		sc.sparseFilter.eval.snap = snap
		sc.sparseFilter.eval.fastPred = plan.fastPred
		sc.sparseFilter.eval.filterStmt = plan.filterStmt
		sc.sparseFilter.eval.exec.Options = c.exec.Options
		sc.sparseFilter.eval.exec.Options.Workers = 1
		sc.sparseFilter.eval.args = args
		sc.sparseFilter.eval.err = nil
		if sc.sparseFilterFn == nil {
			sc.sparseFilterFn = sc.sparseFilter.match
		}
		filterFn = sc.sparseFilterFn
	}
	hits, sErr := idx.SearchInto(qvec, searchK, filterFn, sc.sparseScratch)
	var filterErr error
	if plan.filterStmt != nil {
		filterErr = sc.sparseFilter.eval.err
		sc.sparseFilter.entry = nil
		sc.sparseFilter.eval.table = nil
		sc.sparseFilter.eval.snap = nil
		sc.sparseFilter.eval.fastPred = nil
		sc.sparseFilter.eval.filterStmt = nil
		sc.sparseFilter.eval.args = nil
		sc.sparseFilter.eval.rawSrc.Bind(nil)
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
