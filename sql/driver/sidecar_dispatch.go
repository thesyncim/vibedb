package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/internal/trgm"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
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
	kind        sidecarIndexKind
	tableName   string
	indexName   string
	colPath     string
	opClass     string
	method      string
	withParams  []sqlast.IndexStorageParam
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
	trgmScratch         *trgm.SearchScratch
	trgmHits            []trgm.Hit
	trgmSimThreshold    float32
	hasTrgmSimThreshold bool
	sparseScratch       *sparsevec.SearchScratch
	sparseHits          []sparsevec.Hit
	sparseQuery         sparsevec.SparseVec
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

func (c *conn) effectiveTrgmSimilarityThreshold() (float32, bool) {
	if local := c.txLocalSettings(); local != nil && local.hasTrgmSimThreshold {
		return local.trgmSimThreshold, true
	}
	if c.sidecars != nil && c.sidecars.hasTrgmSimThreshold {
		return c.sidecars.trgmSimThreshold, true
	}
	return 0.3, false
}

func (c *conn) applyTrgmExecOptions() {
	if th, set := c.effectiveTrgmSimilarityThreshold(); set {
		c.exec.Options.TrgmSimilarityThreshold = th
		c.exec.Options.TrgmSimilarityThresholdSet = true
	} else {
		c.exec.Options.TrgmSimilarityThreshold = 0
		c.exec.Options.TrgmSimilarityThresholdSet = false
	}
}

func sidecarFileBase(prefix, tableName, indexName string) string {
	h := sha256.Sum256([]byte(tableName + "\x00" + indexName))
	return prefix + "_" + hex.EncodeToString(h[:12])
}

// extractJSONStringBytes extracts a JSON string value at colPtr into dst[:0],
// decoding JSON escapes only when needed (0 allocs/op on unescaped strings).
func extractJSONStringBytes(colPtr vibejson.CompiledPointer, doc []byte, dst []byte) ([]byte, bool, error) {
	val, found, err := colPtr.GetRaw(doc)
	if err != nil || !found || val.IsNull() {
		return dst[:0], false, err
	}
	if val.Kind() != jsondoc.String {
		return dst[:0], false, nil
	}
	raw := val.Bytes()
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			return append(dst[:0], inner...), true, nil
		}
	}
	var decoded string
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return dst[:0], false, err
	}
	return append(dst[:0], decoded...), true, nil
}

// materializeDocIDsToSegment resolves a slice of sidecar docIDs against snap
// into c.pointDocs (reusing c.pointRaw) at 0 allocs/op warm, returning a
// query.Source ready for s.query.RunInto.
func (c *conn) materializeDocIDsToSegment(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	docIDToKey []string,
	docIDs []uint64,
) (query.Source, error) {
	if len(docIDs) == 0 {
		return query.FromSnapshot(store.Snapshot{}), nil
	}
	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for i, docID := range docIDs {
		if i&31 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
		}
		if docID == 0 || docID >= uint64(len(docIDToKey)) {
			continue
		}
		key := docIDToKey[docID]
		if key == "" {
			continue
		}
		var found bool
		var err error
		document, found, err = snapshotAppendRawForTable(t, snap, document[:0], byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		if !found {
			continue
		}
		if _, err := c.pointDocs.Append(document); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

// saveSidecarMapFile atomically persists a checksummed docID <-> storageKey
// mapping along with the table generation.
func saveSidecarMapFile(
	path string,
	magic [8]byte,
	tableGen uint64,
	nextDocID uint64,
	docIDToKey []string,
	keyToDocID map[string]uint64,
	syncDirFn func(string) error,
) error {
	totalKeyBytes := 0
	for k := range keyToDocID {
		totalKeyBytes += len(k)
	}
	const headerSize = 8 + 4 + 8 + 8 + 4
	bodySize := headerSize + len(keyToDocID)*(8+4) + totalKeyBytes
	buf := make([]byte, bodySize+sha256.Size)
	copy(buf[0:8], magic[:])
	binary.LittleEndian.PutUint32(buf[8:12], 1)
	binary.LittleEndian.PutUint64(buf[12:20], tableGen)
	binary.LittleEndian.PutUint64(buf[20:28], nextDocID)

	off := headerSize
	written := uint32(0)
	for docID := uint64(1); docID < uint64(len(docIDToKey)); docID++ {
		k := docIDToKey[docID]
		if k == "" {
			continue
		}
		if cur, ok := keyToDocID[k]; !ok || cur != docID {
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

func loadSidecarMapFile(path string, magic [8]byte) (tableGen uint64, nextDocID uint64, docIDToKey []string, keyToDocID map[string]uint64, err error) {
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
	keyToDocID = make(map[string]uint64, int(count))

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
		key := string(raw[off : off+klen])
		off += klen
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, errors.New("vibedb: sidecar map docID out of range")
		}
		docIDToKey[docID] = key
		keyToDocID[key] = docID
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, errors.New("vibedb: trailing bytes in sidecar map file")
	}
	return tableGen, nextDocID, docIDToKey, keyToDocID, nil
}

func readFileChecked(path string, magic [8]byte) ([]byte, error) {
	raw, err := osReadFile(path)
	if err != nil {
		return nil, err
	}
	const minSize = 8 + 4 + 8 + 8 + 4 + sha256.Size
	if len(raw) < minSize {
		return nil, errors.New("vibedb: truncated sidecar map file")
	}
	payloadEnd := len(raw) - sha256.Size
	sum := sha256.Sum256(raw[:payloadEnd])
	if !bytes.Equal(sum[:], raw[payloadEnd:]) {
		return nil, errors.New("vibedb: sidecar map checksum mismatch")
	}
	if !bytes.Equal(raw[0:8], magic[:]) {
		return nil, errors.New("vibedb: invalid sidecar map magic")
	}
	if ver := binary.LittleEndian.Uint32(raw[8:12]); ver != 1 {
		return nil, fmt.Errorf("vibedb: unsupported sidecar map version %d", ver)
	}
	return raw, nil
}

// --- Unified Lifecycle Dispatchers -------------------------------------------

func (d *database) initSidecarRegistriesLocked() error {
	if _, err := d.rangeRegistryLocked(); err != nil {
		return err
	}
	if _, err := d.trgmRegistryLocked(); err != nil {
		return err
	}
	if _, err := d.sparseRegistryLocked(); err != nil {
		return err
	}
	if _, err := d.pgftsRegistryLocked(); err != nil {
		return err
	}
	return nil
}

func (d *database) flushSidecarIndexesLocked() error {
	var firstErr error
	if err := d.flushRangeIndexesLocked(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := d.flushTrgmIndexesLocked(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := d.flushSparseIndexesLocked(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := d.flushPGFTSIndexesLocked(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (d *database) sidecarIndexNameExistsLocked(name string) bool {
	if d.rangeIdx != nil && d.rangeIdx.hasIndexName(name) {
		return true
	}
	if d.trgmIdx != nil && d.trgmIdx.hasIndexName(name) {
		return true
	}
	if d.sparseIdx != nil && d.sparseIdx.hasIndexName(name) {
		return true
	}
	if d.pgftsIdx != nil && d.pgftsIdx.hasIndexName(name) {
		return true
	}
	return false
}

func tableMetaHasIndexName(meta *tableMeta, name string) bool {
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
	if handled, err := d.tryDropRangeIndexLocked(drop); handled {
		return true, err
	}
	if handled, err := d.tryDropTrgmIndexLocked(drop); handled {
		return true, err
	}
	if handled, err := d.tryDropSparseIndexLocked(drop); handled {
		return true, err
	}
	if handled, err := d.tryDropPGFTSIndexLocked(drop); handled {
		return true, err
	}
	return false, nil
}

func (d *database) sidecarsOnDropTableLocked(tableName string) {
	d.rangeOnDropTableLocked(tableName)
	d.trgmOnDropTableLocked(tableName)
	d.sparseOnDropTableLocked(tableName)
	d.pgftsOnDropTableLocked(tableName)
}

func (d *database) sidecarsOnTruncateTableLocked(tableName string, t *table) {
	d.rangeOnTruncateTableLocked(tableName, t)
	d.trgmOnTruncateTableLocked(tableName, t)
	d.sparseOnTruncateTableLocked(tableName, t)
	d.pgftsOnTruncateTableLocked(tableName, t)
}

func (d *database) sidecarsOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	d.rangeOnPutSeedsLocked(tableName, t, seeds)
	d.trgmOnPutSeedsLocked(tableName, t, seeds)
	d.sparseOnPutSeedsLocked(tableName, t, seeds)
	d.pgftsOnPutSeedsLocked(tableName, t, seeds)
}

func (d *database) sidecarsOnPutSingleDocLocked(tableName string, t *table, keys []string, document []byte) {
	d.rangeOnPutSingleDocLocked(tableName, t, keys, document)
	d.trgmOnPutSingleDocLocked(tableName, t, keys, document)
	d.sparseOnPutSingleDocLocked(tableName, t, keys, document)
	d.pgftsOnPutSingleDocLocked(tableName, t, keys, document)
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

func (d *database) sidecarsOnFKEditsLocked(tableName string, t *table, keys []string, edits map[string]*fkPlannedEdit) {
	d.rangeOnFKEditsLocked(tableName, t, keys, edits)
	d.trgmOnFKEditsLocked(tableName, t, keys, edits)
	d.sparseOnFKEditsLocked(tableName, t, keys, edits)
	d.pgftsOnFKEditsLocked(tableName, t, keys, edits)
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
		opClass = strings.ToLower(strings.TrimSpace(ci.OpClasses[0]))
	}
	method := strings.ToLower(ci.Method)

	// 1. SparseVec index: USING sparse OR sparsevec_*_ops on hnsw/ivfflat/gin.
	if method == "sparse" || strings.HasPrefix(opClass, "sparsevec_") {
		return sidecarKindSparseVec, true
	}
	// 2. Trigram GIN index: USING gin (col gin_trgm_ops).
	if method == "gin" && opClass == "gin_trgm_ops" {
		return sidecarKindTrgmGIN, true
	}
	// 3. Range GiST index: USING gist (col) on a DATERANGE column (or any single-column GiST).
	if method == "gist" && opClass == "" {
		return sidecarKindRangeGiST, true
	}
	// 4. PG FTS GIN index: USING gin (fts) when target column is TSVECTOR.
	if method == "gin" && opClass == "" && c.db != nil {
		colPath := string(ci.Paths[0].AppendPointer(nil))
		if err := rlockContext(ctx, &c.db.mu); err == nil {
			t := c.db.tables[ci.Table]
			isTSV := t != nil && isTableColumnTSVector(t.meta, colPath)
			c.db.mu.RUnlock()
			if isTSV {
				return sidecarKindPGFTSGIN, true
			}
		}
	}
	return sidecarKindNone, false
}

func isTableColumnTSVector(meta *tableMeta, colPath string) bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.Path == colPath {
			if strings.EqualFold(f.SQLType, "TSVECTOR") {
				return true
			}
			low := strings.ToLower(f.GeneratedExpr)
			if strings.Contains(low, "to_tsvector") || strings.Contains(low, "setweight") {
				return true
			}
			return false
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
		opClass = strings.ToLower(strings.TrimSpace(ci.OpClasses[0]))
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
func (c *conn) sidecarQuerySource(
	ctx context.Context,
	sc *stmtSidecarState,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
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

// localSettings holds SET LOCAL values. They last until the transaction
// that set them ends.
type localSettings struct {
	hnswEfSearch        int
	hasHNSWEfSearch     bool
	trgmSimThreshold    float32
	hasTrgmSimThreshold bool
}

// txLocalSettings returns the open transaction's SET LOCAL values, or nil
// outside a transaction, where SET LOCAL has no effect.
func (c *conn) txLocalSettings() *localSettings {
	if c.tx != nil {
		return &c.tx.local
	}
	if c.memory != nil && c.temps != nil && c.temps.inTx {
		return &c.temps.local
	}
	return nil
}
