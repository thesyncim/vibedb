package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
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
func (c *conn) materializeSidecarKeysToSegment(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	docIDs []uint64,
	keyAt func(uint64) []byte,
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
		key := keyAt(docID)
		if len(key) == 0 {
			continue
		}
		var found bool
		var err error
		document, found, err = t.snapshotAppendRaw(snap, document[:0], key)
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

func (c *conn) materializeDocIDsToSegment(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	docIDToKey []string,
	docIDs []uint64,
) (query.Source, error) {
	return c.materializeSidecarKeysToSegment(ctx, t, snap, docIDs, func(docID uint64) []byte {
		if docID == 0 || docID >= uint64(len(docIDToKey)) {
			return nil
		}
		return byteview.Bytes(docIDToKey[docID])
	})
}

func (c *conn) materializeDocIDSlabToSegment(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	docIDToKey *bytemap.OrderedSlab,
	docIDDead []uint64,
	docIDs []uint64,
) (query.Source, error) {
	return c.materializeSidecarKeysToSegment(ctx, t, snap, docIDs, func(docID uint64) []byte {
		return docIDSlabKey(docIDToKey, docIDDead, docID)
	})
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

// decodeJSONObjectKey extracts an object member's unescaped key bytes using
// scratch only when the raw JSON key contains escapes.
func decodeJSONObjectKey(key vibejson.RawValue, scratch []byte) ([]byte, []byte, error) {
	if raw, clean := key.StringBytes(); clean {
		return raw, scratch, nil
	}
	next, _, err := key.AppendText(scratch[:0])
	if err != nil {
		return nil, scratch, err
	}
	return next, next, nil
}

// execCommonSetConfig handles PostgreSQL session SET/RESET parameters that do
// not depend on build-tagged HNSW state.
func execCommonSetConfig(stmt *sqlast.SetConfigStmt, lowerName string) (sqldriver.Result, error) {
	switch lowerName {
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
	case "pg_trgm.word_similarity_threshold",
		"ivfflat.probes",
		"statement_timeout",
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
	d.sidecarsOnPutSeedsMaybeSkipPGFTSLocked(tableName, t, seeds, false)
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

const sidecarIndexThreshold = 4

type sidecarEntryRec[E any] struct {
	key   string
	table string
	flags uint8
	entry *E
}

type sidecarTableSpan struct {
	table string
	start uint32
	len   uint32
	split uint32 // entries [start:start+split] have flags&1 != 0; [start+split:start+len] have flags&1 == 0
	flags uint8
}

// sidecarEntrySlice is a zero-alloc read-only view over one table's sidecar
// entries inside a sidecarRegistrySnap, backed by a pointer-free []uint32
// index slice into snap.all.
type sidecarEntrySlice[E any] struct {
	all []sidecarEntryRec[E]
	ids []uint32
}

func (v sidecarEntrySlice[E]) len() int    { return len(v.ids) }
func (v sidecarEntrySlice[E]) at(i int) *E { return v.all[v.ids[i]].entry }

// sidecarRegistrySnap is an immutable RCU snapshot backed by flat slices and
// lazy pointer-free bytemap tables (created only past sidecarIndexThreshold).
type sidecarRegistrySnap[E any] struct {
	nameIdx  *bytemap.Table[uint32]
	tableIdx *bytemap.Table[uint32]
	all      []sidecarEntryRec[E]
	tables   []sidecarTableSpan
	byTable  []uint32
}

func (s *sidecarRegistrySnap[E]) findName(key string) *E {
	if s == nil {
		return nil
	}
	if s.nameIdx != nil {
		if idx, ok := s.nameIdx.GetString(key); ok {
			return s.all[idx].entry
		}
		return nil
	}
	for i := range s.all {
		if s.all[i].key == key {
			return s.all[i].entry
		}
	}
	return nil
}

func (s *sidecarRegistrySnap[E]) findTable(table string) *sidecarTableSpan {
	if s == nil {
		return nil
	}
	if s.tableIdx != nil {
		if idx, ok := s.tableIdx.GetString(table); ok {
			return &s.tables[idx]
		}
		return nil
	}
	for i := range s.tables {
		if s.tables[i].table == table {
			return &s.tables[i]
		}
	}
	return nil
}

func (s *sidecarRegistrySnap[E]) tableEntries(table string) sidecarEntrySlice[E] {
	sp := s.findTable(table)
	if sp == nil {
		return sidecarEntrySlice[E]{}
	}
	return sidecarEntrySlice[E]{all: s.all, ids: s.byTable[sp.start : sp.start+sp.len : sp.start+sp.len]}
}

func (s *sidecarRegistrySnap[E]) flaggedTableEntries(table string) sidecarEntrySlice[E] {
	sp := s.findTable(table)
	if sp == nil || sp.split == 0 {
		return sidecarEntrySlice[E]{}
	}
	return sidecarEntrySlice[E]{all: s.all, ids: s.byTable[sp.start : sp.start+sp.split : sp.start+sp.split]}
}

func (s *sidecarRegistrySnap[E]) unflaggedTableEntries(table string) sidecarEntrySlice[E] {
	sp := s.findTable(table)
	if sp == nil || sp.split == sp.len {
		return sidecarEntrySlice[E]{}
	}
	return sidecarEntrySlice[E]{all: s.all, ids: s.byTable[sp.start+sp.split : sp.start+sp.len : sp.start+sp.len]}
}

// sidecarRegistry stores sidecar index entries in one flat slice with an atomic
// RCU snapshot. Callers hold mu for writes and unlocked reads use snap.Load().
type sidecarRegistry[E any] struct {
	mu      sync.RWMutex
	snap    atomic.Pointer[sidecarRegistrySnap[E]]
	entries []sidecarEntryRec[E]
}

func (r *sidecarRegistry[E]) publishLocked() {
	if len(r.entries) == 0 {
		r.snap.Store(nil)
		return
	}
	all := make([]sidecarEntryRec[E], len(r.entries))
	copy(all, r.entries)

	var nameIdx *bytemap.Table[uint32]
	if len(all) > sidecarIndexThreshold {
		nameIdx = bytemap.NewTable[uint32](len(all))
		for i := range all {
			nameIdx.PutString(all[i].key, uint32(i))
		}
	}

	// Group entries by table with flagged (flags&1 != 0) entries first per span
	// so callers slice flagged/unflagged subsets with zero extra maps or allocs.
	var tables []sidecarTableSpan
	var tablePos bytemap.Table[uint32]
	if len(all) > sidecarIndexThreshold {
		tablePos.Reserve(len(all))
	}
	findSpan := func(table string) int {
		if tablePos.Len() > 0 {
			if idx, ok := tablePos.GetString(table); ok {
				return int(idx)
			}
			return -1
		}
		for i := range tables {
			if tables[i].table == table {
				return i
			}
		}
		return -1
	}
	for i := range all {
		rec := &all[i]
		ti := findSpan(rec.table)
		if ti < 0 {
			ti = len(tables)
			tables = append(tables, sidecarTableSpan{table: rec.table})
			if len(all) > sidecarIndexThreshold {
				tablePos.PutString(rec.table, uint32(ti))
			}
		}
		sp := &tables[ti]
		sp.len++
		sp.flags |= rec.flags
		if rec.flags&1 != 0 {
			sp.split++
		}
	}
	byTable := make([]uint32, len(all))
	var cursor uint32
	for i := range tables {
		sp := &tables[i]
		sp.start = cursor
		cursor += sp.len
	}
	flaggedCursor := make([]uint32, len(tables))
	unflaggedCursor := make([]uint32, len(tables))
	for i := range tables {
		sp := &tables[i]
		flaggedCursor[i] = sp.start
		unflaggedCursor[i] = sp.start + sp.split
	}
	for i := range all {
		rec := &all[i]
		ti := findSpan(rec.table)
		if rec.flags&1 != 0 {
			byTable[flaggedCursor[ti]] = uint32(i)
			flaggedCursor[ti]++
		} else {
			byTable[unflaggedCursor[ti]] = uint32(i)
			unflaggedCursor[ti]++
		}
	}

	var tableIdx *bytemap.Table[uint32]
	if len(tables) > sidecarIndexThreshold {
		tableIdx = bytemap.NewTable[uint32](len(tables))
		for i := range tables {
			tableIdx.PutString(tables[i].table, uint32(i))
		}
	}
	r.snap.Store(&sidecarRegistrySnap[E]{
		nameIdx:  nameIdx,
		tableIdx: tableIdx,
		all:      all,
		tables:   tables,
		byTable:  byTable,
	})
}

func (r *sidecarRegistry[E]) findLocked(key string) (*E, bool) {
	if snap := r.snap.Load(); snap != nil {
		e := snap.findName(key)
		return e, e != nil
	}
	for i := range r.entries {
		if r.entries[i].key == key {
			return r.entries[i].entry, true
		}
	}
	return nil, false
}

func (r *sidecarRegistry[E]) tableEntriesLocked(table string) sidecarEntrySlice[E] {
	if snap := r.snap.Load(); snap != nil {
		return snap.tableEntries(table)
	}
	return sidecarEntrySlice[E]{}
}

func (r *sidecarRegistry[E]) addLocked(key, table string, flags uint8, e *E) {
	for i := range r.entries {
		if r.entries[i].key == key {
			r.entries[i] = sidecarEntryRec[E]{key: key, table: table, flags: flags, entry: e}
			r.publishLocked()
			return
		}
	}
	r.entries = append(r.entries, sidecarEntryRec[E]{key: key, table: table, flags: flags, entry: e})
	r.publishLocked()
}

func (r *sidecarRegistry[E]) removeLocked(key string) *E {
	for i := range r.entries {
		if r.entries[i].key == key {
			e := r.entries[i].entry
			last := len(r.entries) - 1
			r.entries[i] = r.entries[last]
			r.entries[last] = sidecarEntryRec[E]{}
			r.entries = r.entries[:last]
			r.publishLocked()
			return e
		}
	}
	return nil
}

func (r *sidecarRegistry[E]) hasIndexName(name string) bool {
	return r != nil && r.snap.Load().findName(name) != nil
}

func (r *sidecarRegistry[E]) hasTableEntries(tableName string) bool {
	return r != nil && r.snap.Load().findTable(tableName) != nil
}

func (r *sidecarRegistry[E]) tableEntries(tableName string) sidecarEntrySlice[E] {
	if r == nil {
		return sidecarEntrySlice[E]{}
	}
	return r.snap.Load().tableEntries(tableName)
}

func (r *sidecarRegistry[E]) addEntry(key, table string, flags uint8, e *E) {
	r.mu.Lock()
	r.addLocked(key, table, flags, e)
	r.mu.Unlock()
}

func (r *sidecarRegistry[E]) removeEntry(key string) *E {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.removeLocked(key)
}

func (r *sidecarRegistry[E]) snapshotEntries() []*E {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]*E, len(r.entries))
	for i := range r.entries {
		out[i] = r.entries[i].entry
	}
	return out
}

func snapshotSidecarMetas[E, M any](r *sidecarRegistry[E], read func(*E) M, cmp func(M, M) int) []M {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]M, len(r.entries))
	for i := range r.entries {
		out[i] = read(r.entries[i].entry)
	}
	slices.SortFunc(out, cmp)
	return out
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

func sidecarTableGen(t *table) uint64 {
	if t != nil && t.collection != nil {
		return t.collection.Generation()
	}
	return 0
}

func sidecarVisitTableEntries[E any](r *sidecarRegistry[E], tableName string, fn func(*E)) {
	if r == nil || !r.hasTableEntries(tableName) {
		return
	}
	entries := r.tableEntries(tableName)
	for i := range entries.len() {
		fn(entries.at(i))
	}
}

func tryDropSidecarIndex[E any](
	d *database,
	r *sidecarRegistry[E],
	name string,
	persist func() error,
	readd func(*E),
	paths func(*E) []string,
) (bool, error) {
	if r == nil {
		return false, nil
	}
	removed := r.removeEntry(name)
	if removed == nil {
		return false, nil
	}
	if err := persist(); err != nil {
		readd(removed)
		return true, err
	}
	for _, p := range paths(removed) {
		_ = os.Remove(p)
	}
	d.advanceLayoutEpochLocked()
	return true, nil
}

func flushSidecarIndexes[E any](d *database, r *sidecarRegistry[E], tableOf func(*E) string, flush func(*E, uint64) error) error {
	if r == nil {
		return nil
	}
	var firstErr error
	for _, e := range r.snapshotEntries() {
		if err := flush(e, sidecarTableGen(d.tables.get(tableOf(e)))); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func sidecarApplyTxWrites(state *txTable, del func(string), upsert func(string, []byte)) {
	for wi := range state.writes.count() {
		k, mut := state.writes.at(wi)
		if !mut.existed && mut.remove {
			continue
		}
		if mut.remove || len(mut.document()) == 0 {
			del(k)
		} else {
			upsert(k, mut.document())
		}
	}
}

func sidecarApplyFKEdits(tp *fkTablePlan, del func(string), upsert func(string, []byte)) {
	for i := range tp.edits {
		ed := &tp.edits[i]
		if !ed.existed && ed.remove {
			continue
		}
		k := tp.KeyString(i)
		if ed.remove || len(ed.newDoc) == 0 {
			del(k)
		} else {
			upsert(k, ed.newDoc)
		}
	}
}

func sidecarDropTableEntries[E any](
	r *sidecarRegistry[E],
	tableName string,
	keyOf func(*E) string,
	removeFiles func(*E),
	persist func() error,
) {
	if r == nil || !r.hasTableEntries(tableName) {
		return
	}
	entries := r.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		r.removeEntry(keyOf(e))
		removeFiles(e)
	}
	_ = persist()
}

func sidecarFindByColumn[E any](r *sidecarRegistry[E], tableName string, match func(*E) bool) *E {
	if r == nil {
		return nil
	}
	entries := r.snap.Load().tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if match(e) {
			return e
		}
	}
	return nil
}

// sidecarMaybeFlush persists an entry when dirtyOps crosses the flush threshold.
func sidecarMaybeFlush(d *database, dirty *bool, dirtyOps *int, t *table, persist func(uint64) error) {
	if !*dirty || *dirtyOps < sidecarFlushDirtyThreshold {
		return
	}
	_ = persist(sidecarTableGen(t))
}

type sidecarOps[E any] struct {
	lock          func(*E)
	unlock        func(*E)
	del           func(*E, string)
	upsert        func(*E, string, []byte)
	rebuild       func(*E, *table) error
	markTruncated func(*E)
	after         func(*E, *table)
}

func (o sidecarOps[E]) onPutSeeds(r *sidecarRegistry[E], tableName string, t *table, seeds []seedDocument) {
	if r == nil || len(seeds) == 0 {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		o.lock(e)
		for i := range seeds {
			o.upsert(e, seeds[i].key, seeds[i].document)
		}
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func (o sidecarOps[E]) onDeleteKeys(r *sidecarRegistry[E], tableName string, t *table, keys []string) {
	if r == nil || len(keys) == 0 {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		o.lock(e)
		for _, k := range keys {
			o.del(e, k)
		}
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func (o sidecarOps[E]) onTxTableCommit(r *sidecarRegistry[E], tableName string, t *table, state *txTable) {
	if r == nil || state == nil {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		if state.truncated && o.rebuild != nil {
			_ = o.rebuild(e, t)
			o.lock(e)
			if o.markTruncated != nil {
				o.markTruncated(e)
			}
			if o.after != nil {
				o.after(e, t)
			}
			o.unlock(e)
			return
		}
		o.lock(e)
		sidecarApplyTxWrites(state, func(k string) { o.del(e, k) }, func(k string, doc []byte) { o.upsert(e, k, doc) })
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func (o sidecarOps[E]) onFKEdits(r *sidecarRegistry[E], tableName string, t *table, tp *fkTablePlan) {
	if r == nil || tp == nil || len(tp.edits) == 0 {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		o.lock(e)
		sidecarApplyFKEdits(tp, func(k string) { o.del(e, k) }, func(k string, doc []byte) { o.upsert(e, k, doc) })
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func sidecarOnTruncateTable[E any](
	r *sidecarRegistry[E],
	tableName string,
	t *table,
	reset func(*E, uint64),
) {
	if r == nil {
		return
	}
	tableGen := sidecarTableGen(t)
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		reset(e, tableGen)
	})
}

// sidecarLoadCatalog loads a JSON sidecar catalog, prunes orphaned entries,
// invokes load on each live entry, and re-persists the catalog if pruned.
func sidecarLoadCatalog[M any](
	d *database,
	path, label string,
	tableOf func(M) string,
	removeOrphans func(M),
	load func(M, *table, uint64) error,
	persistCat func() error,
) error {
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
func sidecarCreateIndex[E any](
	ctx context.Context,
	c *conn,
	ddl *preparedSidecarIndexDDL,
	regHas func() (bool, error),
	build func(t *table, tableGen uint64) (*E, []string, error),
	add func(*E),
	remove func(),
	persistCat func() error,
) (sqldriver.Result, error) {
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

func sidecarWalkAndExprs(e *sqlast.Expr, visit func(*sqlast.Expr) bool) bool {
	if e == nil {
		return false
	}
	if e.Kind == sqlast.ExprAnd {
		for _, kid := range e.Kids {
			if sidecarWalkAndExprs(kid, visit) {
				return true
			}
		}
		return false
	}
	return visit(e)
}

func matchSidecarBinaryPathOperand(sc *sqlast.ScalarExpr, op sqlast.ScalarOp) (colPath string, q *sqlast.ScalarExpr, ok bool) {
	if sc == nil || sc.Kind != sqlast.ScalarBinary || sc.Op != op {
		return "", nil, false
	}
	l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
	if l == nil || r == nil {
		return "", nil, false
	}
	if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && len(l.Path.Segments) > 0 {
		return string(l.Path.AppendPointer(nil)), r, true
	}
	if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && len(r.Path.Segments) > 0 {
		return string(r.Path.AppendPointer(nil)), l, true
	}
	return "", nil, false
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

func buildSidecarKeyToDocID(idToKey *bytemap.OrderedSlab, idDead []uint64) (*bytemap.Table[uint64], uint64) {
	n := idToKey.Len()
	km := bytemap.NewTable[uint64](n)
	var deadDocs uint64
	for i := 1; i < n; i++ {
		if k := docIDSlabKey(idToKey, idDead, uint64(i)); len(k) == 0 {
			deadDocs++
		} else {
			km.Put(k, uint64(i))
		}
	}
	return km, deadDocs
}

func (c *conn) materializeSidecarDocIDsSource(
	ctx context.Context,
	t *table,
	snap, ownSnapBuf *durable.Snapshot,
	mu *sync.RWMutex,
	idToKey *bytemap.OrderedSlab,
	idDead []uint64,
	docIDs []uint64,
) (query.Source, bool, error) {
	if len(docIDs) == 0 || (t.collection == nil && snap == nil) {
		mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	if snap == nil {
		if err := t.collection.SnapshotInto(ownSnapBuf); err != nil {
			mu.RUnlock()
			return query.Source{}, false, err
		}
		snap = ownSnapBuf
		defer ownSnapBuf.Close()
	}
	src, err := c.materializeDocIDSlabToSegment(ctx, t, snap, idToKey, idDead, docIDs)
	mu.RUnlock()
	if err != nil {
		return query.Source{}, false, err
	}
	return src, true, nil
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
