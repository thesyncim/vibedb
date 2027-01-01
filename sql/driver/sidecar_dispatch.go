package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibetin/pgfts"
	"github.com/thesyncim/vibetin/tin"
)

const sidecarFlushDirtyThreshold = 256

type sidecarIndexKind uint8

const (
	sidecarKindNone sidecarIndexKind = iota
	sidecarKindRangeGiST
	sidecarKindTrgmGIN
	sidecarKindSparseVec
	sidecarKindPGFTSGIN
)

type preparedSidecarIndexDDL struct {
	tableName   string
	indexName   string
	colPath     string
	opClass     string
	method      string
	withParams  []sqlast.IndexStorageParam
	kind        sidecarIndexKind
	ifNotExists bool
}

// stmtSidecarState groups all optional SIMD sidecar DDL descriptors and query
// pushdown plans behind a single lazy pointer on stmt so ordinary SQL
// statements incur zero struct bloat or preparation overhead.
type stmtSidecarState struct {
	ddl        *preparedSidecarIndexDDL
	rangePlan  *rangeQueryPlan
	trgmPlan   *trgmQueryPlan
	sparsePlan *sparseQueryPlan
	pgftsPlan  *pgftsQueryPlan
}

func (s *stmtSidecarState) release() {
	if s == nil {
		return
	}
	if s.sparsePlan != nil {
		s.sparsePlan.release()
		s.sparsePlan = nil
	}
	if s.trgmPlan != nil {
		s.trgmPlan.release()
		s.trgmPlan = nil
	}
	s.ddl = nil
	s.rangePlan = nil
	s.pgftsPlan = nil
}

// connSidecarState owns reusable per-connection scratch buffers for zero-alloc
// warm queries across rangeidx, trgm, sparsevec, and pgfts/tin sidecar indexes.
type connSidecarState struct {
	snap                durable.Snapshot
	docIDs              []uint64
	trgmScratch         trgmSearchScratchPtr
	trgmSimThreshold    float32
	hasTrgmSimThreshold bool
	sparseScratch       sparseSearchScratchPtr
	sparseQuery         sparseQueryVec
	sparseFilter        sparseFilterEval
	sparseFilterFn      func(uint64) bool
	pgftsQuery          pgfts.TSQuery
	pgftsTINQL          []byte
	tinDocIDs           []tin.DocID
}

func (c *conn) ensureSidecars() *connSidecarState {
	if c.sidecars == nil {
		c.sidecars = &connSidecarState{
			docIDs: make([]uint64, 0, 64),
		}
	}
	return c.sidecars
}

// --- Unified Lifecycle Dispatchers -------------------------------------------

func (d *database) initSidecarRegistriesLocked() error {
	for _, fn := range [4]func() error{
		func() error { _, err := d.rangeRegistryLocked(); return err },
		func() error { _, err := d.trgmRegistryLocked(); return err },
		func() error { _, err := d.sparseRegistryLocked(); return err },
		func() error { _, err := d.pgftsRegistryLocked(); return err },
	} {
		if err := fn(); err != nil {
			return err
		}
	}
	return nil
}

func (d *database) flushSidecarIndexesLocked() error {
	var firstErr error
	for _, fn := range [4]func() error{
		d.flushRangeIndexesLocked, d.flushTrgmIndexesLocked,
		d.flushSparseIndexesLocked, d.flushPGFTSIndexesLocked,
	} {
		if err := fn(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (d *database) sidecarIndexNameExistsLocked(name string) bool {
	return (d.rangeIdx != nil && d.rangeIdx.hasIndexName(name)) ||
		(d.trgmIdx != nil && d.trgmIdx.hasIndexName(name)) ||
		(d.sparseIdx != nil && d.sparseIdx.hasIndexName(name)) ||
		(d.pgftsIdx != nil && d.pgftsIdx.hasIndexName(name))
}

// checkNewSidecarIndexNameLocked returns (skip, err) when checking whether
// ddl.indexName collides with an existing sidecar, HNSW, or durable index.
func (d *database) checkNewSidecarIndexNameLocked(t *table, regHas bool, ddl *preparedSidecarIndexDDL) (bool, error) {
	if regHas || d.sidecarIndexNameExistsLocked(ddl.indexName) ||
		(d.hnsw != nil && d.hnsw.hasIndexName(ddl.indexName)) ||
		t.meta.hasIndexName(ddl.indexName) {
		if ddl.ifNotExists {
			return true, nil
		}
		return false, fmt.Errorf("%w: %q", ErrIndexExists, ddl.indexName)
	}
	return false, nil
}

func (meta *tableMeta) hasIndexName(name string) bool {
	if meta == nil {
		return false
	}
	for i := range meta.Indexes {
		if meta.Indexes[i].Name == name {
			return true
		}
	}
	return false
}

func (d *database) tryDropSidecarIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil {
		return false, nil
	}
	for _, fn := range [4]func(*sqlast.DropIndexStmt) (bool, error){
		d.tryDropRangeIndexLocked, d.tryDropTrgmIndexLocked,
		d.tryDropSparseIndexLocked, d.tryDropPGFTSIndexLocked,
	} {
		if handled, err := fn(drop); handled {
			return true, err
		}
	}
	return false, nil
}

func (d *database) sidecarsOnDropTableLocked(tableName string) {
	d.rangeOnDropTableLocked(tableName)
	d.trgmOnDropTableLocked(tableName)
	d.sparseOnDropTableLocked(tableName)
	d.pgftsOnDropTableLocked(tableName)
}

func (d *database) sidecarsOnRenameTableLocked(oldName, newName string) {
	d.rangeOnRenameTableLocked(oldName, newName)
	d.trgmOnRenameTableLocked(oldName, newName)
	d.sparseOnRenameTableLocked(oldName, newName)
	d.pgftsOnRenameTableLocked(oldName, newName)
}

func (d *database) sidecarsOnDropColumnLocked(tableName, colPath string) {
	d.rangeOnDropColumnLocked(tableName, colPath)
	d.trgmOnDropColumnLocked(tableName, colPath)
	d.sparseOnDropColumnLocked(tableName, colPath)
	d.pgftsOnDropColumnLocked(tableName, colPath)
}

func (d *database) sidecarsRebuildColumnLocked(tableName string, t *table, colPath string) {
	d.rangeRebuildColumnLocked(tableName, t, colPath)
	d.trgmRebuildColumnLocked(tableName, t, colPath)
	d.sparseRebuildColumnLocked(tableName, t, colPath)
	d.pgftsRebuildColumnLocked(tableName, t, colPath)
}

func (d *database) sidecarsOnTruncateTableLocked(tableName string, t *table) {
	d.rangeOnTruncateTableLocked(tableName, t)
	d.trgmOnTruncateTableLocked(tableName, t)
	d.sparseOnTruncateTableLocked(tableName, t)
	d.pgftsOnTruncateTableLocked(tableName, t)
}

func (d *database) sidecarsOnPutSeedsMaybeSkipPGFTSLocked(tableName string, t *table, seeds []seedDocument, skipPGFTS bool) {
	d.rangeOnPutSeedsLocked(tableName, t, seeds)
	d.trgmOnPutSeedsLocked(tableName, t, seeds)
	d.sparseOnPutSeedsLocked(tableName, t, seeds)
	if !skipPGFTS {
		d.pgftsOnPutSeedsLocked(tableName, t, seeds)
	}
}

func (d *database) sidecarsOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	d.rangeOnDeleteKeysLocked(tableName, t, keys)
	d.trgmOnDeleteKeysLocked(tableName, t, keys)
	d.sparseOnDeleteKeysLocked(tableName, t, keys)
	d.pgftsOnDeleteKeysLocked(tableName, t, keys)
}

func (d *database) sidecarsOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	d.rangeOnTxTableCommitLocked(tableName, t, state)
	d.trgmOnTxTableCommitLocked(tableName, t, state)
	d.sparseOnTxTableCommitLocked(tableName, t, state)
	d.pgftsOnTxTableCommitLocked(tableName, t, state)
}

func (d *database) sidecarsOnFKEditsLocked(tableName string, t *table, tp *fkTablePlan) {
	d.rangeOnFKEditsLocked(tableName, t, tp)
	d.trgmOnFKEditsLocked(tableName, t, tp)
	d.sparseOnFKEditsLocked(tableName, t, tp)
	d.pgftsOnFKEditsLocked(tableName, t, tp)
}

// classifySidecarCreateIndex determines whether a CREATE INDEX statement should
// be handled by one of VibeDB's specialized SIMD sidecar index engines
// (sparsevec, rangeidx GiST, trgm GIN, or pgfts TIN).
func (c *conn) classifySidecarCreateIndex(ctx context.Context, ci *sqlast.CreateIndexStmt) (sidecarIndexKind, bool) {
	if ci == nil || len(ci.Paths) != 1 || ci.Unique {
		return sidecarKindNone, false
	}
	opClass := ""
	if len(ci.OpClasses) > 0 {
		opClass = strings.TrimSpace(ci.OpClasses[0])
	}
	method := ci.Method

	// 1. SparseVec index: USING sparse OR sparsevec_*_ops on hnsw/ivfflat/gin.
	if eqFoldASCII(method, "sparse") || hasPrefixFoldASCII(opClass, "sparsevec_") {
		return sidecarKindSparseVec, true
	}
	// 2. Trigram GIN index: USING gin (col gin_trgm_ops).
	if eqFoldASCII(method, "gin") && eqFoldASCII(opClass, "gin_trgm_ops") {
		return sidecarKindTrgmGIN, true
	}
	// 3. Range GiST index: USING gist (col) on a DATERANGE column (or any single-column GiST).
	if eqFoldASCII(method, "gist") && opClass == "" {
		return sidecarKindRangeGiST, true
	}
	// 4. PG FTS GIN index: USING gin (fts) when target column is TSVECTOR.
	if eqFoldASCII(method, "gin") && opClass == "" && c.db != nil {
		colPath := string(ci.Paths[0].AppendPointer(nil))
		if err := rlockContext(ctx, &c.db.mu); err == nil {
			t := c.db.tables.get(ci.Table)
			isTSV := t != nil && t.meta.isColumnTSVector(colPath)
			c.db.mu.RUnlock()
			if isTSV {
				return sidecarKindPGFTSGIN, true
			}
		}
	}
	return sidecarKindNone, false
}

func (meta *tableMeta) isColumnTSVector(colPath string) bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.Path == colPath {
			if strings.EqualFold(f.SQLType, "TSVECTOR") {
				return true
			}
			return containsFoldASCII(f.GeneratedExpr, "to_tsvector") || containsFoldASCII(f.GeneratedExpr, "setweight")
		}
	}
	return false
}

func (c *conn) prepareSidecarIndexDDL(kind sidecarIndexKind, tree *sqlast.Statement) (*preparedSidecarIndexDDL, error) {
	ci := tree.CreateIndex
	colPath := string(ci.Paths[0].AppendPointer(nil))
	indexName := ci.Name
	if indexName == "" {
		colName := strings.TrimPrefix(colPath, "/")
		colName = strings.ReplaceAll(colName, "/", "_")
		suffix := ci.Method
		if suffix == "" {
			suffix = "idx"
		}
		indexName = fmt.Sprintf("idx_%s_%s_%s", ci.Table, colName, suffix)
	}
	opClass := ""
	if len(ci.OpClasses) > 0 {
		opClass = lowerASCIIOwned(strings.TrimSpace(ci.OpClasses[0]))
	}
	var params []sqlast.IndexStorageParam
	if len(ci.WithParams) > 0 {
		params = append([]sqlast.IndexStorageParam(nil), ci.WithParams...)
	}
	return &preparedSidecarIndexDDL{
		kind:        kind,
		tableName:   ci.Table,
		indexName:   indexName,
		colPath:     colPath,
		opClass:     opClass,
		method:      ci.Method,
		withParams:  params,
		ifNotExists: ci.IfNotExists,
	}, nil
}

func (c *conn) execSidecarIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	if ddl == nil {
		return nil, errors.New("vibedb: missing sidecar index DDL descriptor")
	}
	if c.tx != nil {
		return nil, errors.New("vibedb: CREATE INDEX on SIMD sidecar engines cannot run inside an active transaction")
	}
	switch ddl.kind {
	case sidecarKindRangeGiST:
		return c.execRangeGiSTIndexDDL(ctx, ddl)
	case sidecarKindTrgmGIN:
		return c.execTrgmIndexDDL(ctx, ddl)
	case sidecarKindSparseVec:
		return c.execSparseIndexDDL(ctx, ddl)
	case sidecarKindPGFTSGIN:
		return c.execPGFTSIndexDDL(ctx, ddl)
	default:
		return nil, fmt.Errorf("vibedb: unknown sidecar index kind %d", ddl.kind)
	}
}

// compileSidecarQueryPlans inspects a single-table SELECT and builds whichever
// sidecar pushdown plans apply (sparsevec top-K, rangeidx GiST, trgm GIN, or
// pgfts GIN->TIN). Returns nil when no pushdown applies (0 allocations).
func compileSidecarQueryPlans(src string, sel *sqlast.SelectStmt) *stmtSidecarState {
	if sel == nil || len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable {
		return nil
	}
	if sel.Set != nil || sel.With != nil || len(sel.GroupBy) != 0 ||
		sel.Having != nil || sel.Distinct || len(sel.Windows) != 0 ||
		(sel.Extensions != nil && len(sel.Extensions.DistinctOn) != 0) {
		return nil
	}
	sp := compileSparseQueryPlan(src, sel)
	rp := compileRangeQueryPlan(sel)
	tp := compileTrgmQueryPlan(src, sel)
	fp := compilePGFTSQueryPlan(sel)
	if sp == nil && rp == nil && tp == nil && fp == nil {
		return nil
	}
	return &stmtSidecarState{
		sparsePlan: sp,
		rangePlan:  rp,
		trgmPlan:   tp,
		pgftsPlan:  fp,
	}
}

// sidecarQuerySource tries the compiled sidecar pushdown plans in priority
// order (sparsevec top-K -> trgm top-K/substring/similarity -> rangeidx GiST
// -> pgfts TIN). Caller holds db.mu.RLock() (or owns a clean tx snapshot).
func (c *conn) sidecarQuerySource(ctx context.Context, sc *stmtSidecarState, t *table, snap *durable.Snapshot, args []any) (query.Source, bool, error) {
	if sc == nil || c.db == nil || t == nil {
		return query.Source{}, false, nil
	}
	if sc.sparsePlan != nil {
		if src, used, err := c.sparseQuerySource(ctx, sc.sparsePlan, t, snap, args); err != nil || used {
			return src, used, err
		}
	}
	if sc.trgmPlan != nil {
		if src, used, err := c.trgmQuerySource(ctx, sc.trgmPlan, t, snap, args); err != nil || used {
			return src, used, err
		}
	}
	if sc.rangePlan != nil {
		if src, used, err := c.rangeQuerySource(ctx, sc.rangePlan, t, snap, args); err != nil || used {
			return src, used, err
		}
	}
	if sc.pgftsPlan != nil {
		if src, used, err := c.pgftsQuerySource(ctx, sc.pgftsPlan, t, snap, args); err != nil || used {
			return src, used, err
		}
	}
	return query.Source{}, false, nil
}

// populatePGSidecarIndexes appends GiST range, gin_trgm_ops, sparsevec, and
// pgfts GIN indexes to pg_catalog.pg_indexes.
func populatePGSidecarIndexes(col *store.Table, snap *pgCatalogSnapshot, seq int, buf []byte) (int, []byte, error) {
	if snap == nil {
		return seq, buf, nil
	}
	emit := func(table, name, def string) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(table).
			RawUnchecked(`,"indexname":`).String(name).
			RawUnchecked(`,"tablespace":null,"indexdef":`).String(def).
			RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for _, idx := range snap.rangeIndexes {
		if idx.Kind == "exclude" {
			continue
		}
		def := fmt.Sprintf("CREATE INDEX %s ON public.%s USING gist (%s)", idx.Name, idx.Table, columnNameFromPointer(idx.RangeColumn))
		if err := emit(idx.Table, idx.Name, def); err != nil {
			return seq, buf, err
		}
	}
	for _, idx := range snap.trgmIndexes {
		def := fmt.Sprintf("CREATE INDEX %s ON public.%s USING gin (%s gin_trgm_ops)", idx.Name, idx.Table, columnNameFromPointer(idx.ColumnPath))
		if err := emit(idx.Table, idx.Name, def); err != nil {
			return seq, buf, err
		}
	}
	for _, idx := range snap.sparseIndexes {
		def := fmt.Sprintf("CREATE INDEX %s ON public.%s USING sparse (%s)", idx.Name, idx.Table, columnNameFromPointer(idx.ColumnPath))
		if err := emit(idx.Table, idx.Name, def); err != nil {
			return seq, buf, err
		}
	}
	for _, idx := range snap.pgftsIndexes {
		def := fmt.Sprintf("CREATE INDEX %s ON public.%s USING gin (%s)", idx.Name, idx.Table, columnNameFromPointer(idx.ColumnPath))
		if err := emit(idx.Table, idx.Name, def); err != nil {
			return seq, buf, err
		}
	}
	return seq, buf, nil
}

type sidecarCatalogFile[M any] struct {
	Version int `json:"version"`
	Indexes []M `json:"indexes"`
}

func (d *database) persistSidecarCatalogLocked(path, label string, marshal func() ([]byte, error)) error {
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create directory for %s: %w", label, err)
	}
	payload, err := marshal()
	if err != nil {
		return fmt.Errorf("vibedb: encode %s: %w", label, err)
	}
	return atomicWriteFile(path, payload, d.directorySync)
}

func persistSidecarCatalog[E, M any](d *database, r *sidecarRegistry[E], path, label string, read func(*E) M, cmp func(M, M) int) error {
	if r == nil {
		return nil
	}
	return d.persistSidecarCatalogLocked(path, label, func() ([]byte, error) {
		return json.Marshal(sidecarCatalogFile[M]{
			Version: 1,
			Indexes: snapshotSidecarMetas(r, read, cmp),
		})
	})
}

// sidecarLoadCatalog loads a JSON sidecar catalog, prunes orphaned entries,
// invokes load on each live entry, and re-persists the catalog if pruned.
func sidecarLoadCatalog[M any](d *database, path, label string, tableOf func(M) string, removeOrphans func(M), load func(M, *table, uint64) error, persistCat func() error) error {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("vibedb: read %s: %w", label, err)
	}
	var cat sidecarCatalogFile[M]
	if err := json.Unmarshal(raw, &cat); err != nil {
		return fmt.Errorf("vibedb: decode %s: %w", label, err)
	}
	pruned := false
	for _, meta := range cat.Indexes {
		t, exists := d.tables.find(tableOf(meta))
		if !exists {
			pruned = true
			removeOrphans(meta)
			continue
		}
		if err := load(meta, t, sidecarTableGen(t)); err != nil {
			return err
		}
	}
	if pruned {
		_ = persistCat()
	}
	return nil
}

// sidecarCreateIndex executes the shared CREATE INDEX lock, name-collision
// check, build/persist, registry insert, catalog persistence with rollback,
// and layout-epoch bump flow.
func sidecarCreateIndex[E any](ctx context.Context, c *conn, ddl *preparedSidecarIndexDDL, regHas func() (bool, error), build func(*table, uint64) (*E, []string, error), add func(*E), remove func(), persistCat func() error) (sqldriver.Result, error) {
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables.find(ddl.tableName)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	has, err := regHas()
	if err != nil {
		return nil, err
	}
	if skip, err := c.db.checkNewSidecarIndexNameLocked(t, has, ddl); err != nil {
		return nil, err
	} else if skip {
		return result{}, nil
	}
	entry, files, err := build(t, sidecarTableGen(t))
	if err != nil {
		return nil, err
	}
	add(entry)
	if err := persistCat(); err != nil {
		remove()
		for _, p := range files {
			_ = os.Remove(p)
		}
		return nil, err
	}
	c.db.advanceLayoutEpochLocked()
	return result{}, nil
}
