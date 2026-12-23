package driver

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/parquet"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

var (
	// ErrSOTABridgeClosed is returned when operating on a closed bridge.
	ErrSOTABridgeClosed = errors.New("sota-sql: bridge closed")
	// ErrSOTABridgeTableNotFound is returned when a referenced table or view does not exist.
	ErrSOTABridgeTableNotFound = errors.New("sota-sql: table or view not found")
	// ErrSOTABridgeColNotFound is returned when a referenced column does not exist.
	ErrSOTABridgeColNotFound = errors.New("sota-sql: column not found")
	// ErrSOTABridgeSyntax is returned when ExecSOTASQL cannot parse a statement.
	ErrSOTABridgeSyntax = errors.New("sota-sql: unsupported or invalid SQL syntax")
	// ErrSOTABridgeRowNotFound is returned when an UPDATE/DELETE PK does not exist.
	ErrSOTABridgeRowNotFound = errors.New("sota-sql: row not found")
)

const (
	sotaHCSHLLPrecision = 12
	sotaHCSKLLK         = 256
	sotaHCSTopKCap      = 16
	sotaQuantileSlots   = 8
)

// SOTASQLResult holds the result set and telemetry of an ExecSOTASQL call.
type SOTASQLResult struct {
	Columns      []string
	Rows         [][]any
	RowsAffected int64
	ScanStats    parquet.ParquetScanStats
	SnapshotTx   uint64
	UsedEngine   string // "parquet", "ivm1", "dml1", or "hcs1"
	FromCache    bool
}

type sotaCachedQuantile struct {
	q     float64
	val   int64
	ok    bool
	valid bool
}

type sotaColSketchCache struct {
	dirty       bool
	moments     query.HCSMoments
	hll         *query.HCSHLL
	kll         *query.HCSKLL
	estDistinct uint64
	quantiles   [sotaQuantileSlots]sotaCachedQuantile
	nextSlot    int
}

type sotaVPKLeaf struct {
	raw      []byte
	view     storeio.VPK1View
	patch    *storeio.DML1PatchLog
	hcsBytes [][]byte // per-column HCS1 payload (populated for VPK1Int64 cols)
	minPK    int64
	maxPK    int64
	hasPK    bool
}

type sotaVPKTable struct {
	name           string
	schema         storeio.VPK1Schema
	schemaHash     uint64
	hasSortedIntPK bool
	colIndex       map[string]int
	leaves         []*sotaVPKLeaf
	sketches       []sotaColSketchCache
	encScratch     storeio.VPK1EncodeScratch
	baseRows       int
	viewsAsA       []*sotaIVMView
	viewsAsB       []*sotaIVMView
}

type sotaIVMView struct {
	name     string
	tableA   string
	tableB   string
	joinColA int
	joinColB int
	grpColB  int
	valColA  int
	topK     int
	pipeline *query.DBSPViewPipeline
	deltaA   query.ZSetBatch
	deltaB   query.ZSetBatch
}

// SOTASQLBridge wires four columnar/streaming engines behind SQL-callable APIs:
//  1. Native zero-copy Apache Parquet (COPY TO/FROM, read_parquet with pruning)
//  2. DBSP IVM1 incremental materialized views (O(|delta|) Filter->Join->GroupBy->TopK)
//  3. DML1 differential columnar MVCC over VPK1 leaves (O(1) UPDATE/DELETE + SI scans)
//  4. HCS1 homomorphic columnar sketches (APPROX_COUNT_DISTINCT, APPROX_QUANTILE)
//
// Warm typed read/scan/sketch/IVM paths allocate 0 B/op, 0 allocs/op.
type SOTASQLBridge struct {
	mu        sync.RWMutex
	dir       string
	closed    bool
	txCounter uint64
	tables    map[string]*sotaVPKTable
	views     map[string]*sotaIVMView
	pqBatch   parquet.ParquetBatch
	pqScratch parquet.ParquetScratch
	pqBuf     []byte
}

// OpenSOTASQLBridge creates a live SQL bridge rooted at dir (created if absent).
func OpenSOTASQLBridge(dir string) (*SOTASQLBridge, error) {
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	return &SOTASQLBridge{
		dir:    dir,
		tables: make(map[string]*sotaVPKTable),
		views:  make(map[string]*sotaIVMView),
	}, nil
}

// Close releases references held by the bridge.
func (b *SOTASQLBridge) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

// CurrentTxID returns the highest committed MVCC transaction ID.
func (b *SOTASQLBridge) CurrentTxID() uint64 {
	b.mu.RLock()
	tx := b.txCounter
	b.mu.RUnlock()
	return tx
}

// BeginMVCCSnapshot returns a read-only snapshot ID reflecting all commits so far.
func (b *SOTASQLBridge) BeginMVCCSnapshot() uint64 {
	return b.CurrentTxID()
}

// TableLeafCount returns the number of VPK1 leaves backing table name.
func (b *SOTASQLBridge) TableLeafCount(name string) int {
	b.mu.RLock()
	tbl := b.tables[strings.ToLower(name)]
	if tbl == nil {
		b.mu.RUnlock()
		return 0
	}
	n := len(tbl.leaves)
	b.mu.RUnlock()
	return n
}

// TableBaseRows returns the sum of base row counts across all VPK1 leaves in table name.
func (b *SOTASQLBridge) TableBaseRows(name string) int {
	b.mu.RLock()
	tbl := b.tables[strings.ToLower(name)]
	if tbl == nil {
		b.mu.RUnlock()
		return 0
	}
	n := tbl.baseRows
	b.mu.RUnlock()
	return n
}

// CreateVPKTable registers a fixed-schema VPK1 table backed by DML1 MVCC patches
// and per-leaf HCS1 columnar sketches.
func (b *SOTASQLBridge) CreateVPKTable(name string, schema storeio.VPK1Schema, hasSortedIntPK bool) error {
	if len(schema.Cols) == 0 {
		return errors.New("sota-sql: schema must have at least one column")
	}
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" {
		return errors.New("sota-sql: empty table name")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrSOTABridgeClosed
	}
	if _, exists := b.tables[key]; exists {
		return fmt.Errorf("sota-sql: table %q already exists", name)
	}
	b.tables[key] = newSOTAVPKTable(key, schema, hasSortedIntPK)
	return nil
}

func newSOTAVPKTable(key string, schema storeio.VPK1Schema, hasSortedIntPK bool) *sotaVPKTable {
	colsCopy := make([]storeio.VPK1ColSchema, len(schema.Cols))
	copy(colsCopy, schema.Cols)
	s := storeio.VPK1Schema{Cols: colsCopy}
	colIdx := make(map[string]int, len(colsCopy))
	sketches := make([]sotaColSketchCache, len(colsCopy))
	for i, c := range colsCopy {
		colIdx[strings.ToLower(c.Name)] = i
		sketches[i].dirty = true
	}
	return &sotaVPKTable{
		name:           key,
		schema:         s,
		schemaHash:     s.Hash(),
		hasSortedIntPK: hasSortedIntPK,
		colIndex:       colIdx,
		sketches:       sketches,
	}
}

// AppendVPKLeaf encodes cols into a CRC32C-authenticated VPK1 binary leaf,
// attaches an empty DML1PatchLog, builds HCS1 sketches for all int64 columns,
// and appends the leaf to tableName.
func (b *SOTASQLBridge) AppendVPKLeaf(tableName string, cols []storeio.VPK1ColumnInput) error {
	key := strings.ToLower(strings.TrimSpace(tableName))
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrSOTABridgeClosed
	}
	tbl := b.tables[key]
	if tbl == nil {
		return ErrSOTABridgeTableNotFound
	}
	leaf, err := buildSOTAVPKLeaf(tbl, cols)
	if err != nil {
		return err
	}
	tbl.leaves = append(tbl.leaves, leaf)
	tbl.baseRows += leaf.view.Rows()
	for i := range tbl.sketches {
		tbl.sketches[i].dirty = true
	}
	return nil
}

func buildSOTAVPKLeaf(tbl *sotaVPKTable, cols []storeio.VPK1ColumnInput) (*sotaVPKLeaf, error) {
	raw, err := storeio.EncodeVPK1Into(nil, tbl.schema, tbl.hasSortedIntPK, cols, &tbl.encScratch)
	if err != nil {
		return nil, err
	}
	rawCopy := make([]byte, len(raw))
	copy(rawCopy, raw)

	leaf := &sotaVPKLeaf{raw: rawCopy}
	if err := storeio.OpenVPK1Into(leaf.raw, tbl.schemaHash, &leaf.view); err != nil {
		return nil, err
	}
	patch, err := storeio.NewDML1PatchLog(uint32(leaf.view.Rows()), uint16(leaf.view.ColCount()), tbl.schemaHash)
	if err != nil {
		return nil, err
	}
	leaf.patch = patch
	if tbl.hasSortedIntPK && leaf.view.Rows() > 0 {
		if lo, ok := leaf.view.GetInt64(0, 0); ok {
			if hi, ok2 := leaf.view.GetInt64(0, leaf.view.Rows()-1); ok2 {
				leaf.minPK = lo
				leaf.maxPK = hi
				leaf.hasPK = true
			}
		}
	}
	leaf.hcsBytes = buildLeafHCSBundles(tbl.schema, &leaf.view)
	return leaf, nil
}

func buildLeafHCSBundles(schema storeio.VPK1Schema, view *storeio.VPK1View) [][]byte {
	nCols := len(schema.Cols)
	out := make([][]byte, nCols)
	nRows := view.Rows()
	var buf []byte
	for c := range nCols {
		if schema.Cols[c].Kind != storeio.VPK1Int64 {
			continue
		}
		var moments query.HCSMoments
		hll := query.NewHCSHLL(sotaHCSHLLPrecision)
		kll := query.NewHCSKLL(sotaHCSKLLK)
		topK := query.NewHCSSpaceSaving(sotaHCSTopKCap)
		for r := range nRows {
			v, valid := view.GetInt64(c, r)
			if !valid {
				moments.AddNull()
				continue
			}
			moments.AddInt64(v)
			hll.AddInt64(v)
			kll.Add(v)
			topK.Add(v, 1)
		}
		bundle := query.HCSBundle{
			Moments: moments,
			HLL:     hll,
			KLL:     kll,
			TopK:    topK,
		}
		buf = query.MarshalHCS1Append(buf[:0], &bundle)
		cp := make([]byte, len(buf))
		copy(cp, buf)
		out[c] = cp
	}
	return out
}

// ============================================================================
// Typed Zero-Alloc Warm Fast Paths
// ============================================================================

// FilterSumMVCC executes a snapshot-isolated, DML1-compensated range filter +
// COUNT/SUM across all VPK1 leaves of tableName. Allocates 0 B/op, 0 allocs/op warm.
func (b *SOTASQLBridge) FilterSumMVCC(
	tableName string,
	filterCol int,
	lo, hi int64,
	sumCol int,
	snapTxID uint64,
) (count int64, sum int64, ok bool) {
	key := strings.ToLower(tableName)
	b.mu.RLock()
	tbl := b.tables[key]
	if tbl == nil || filterCol < 0 || filterCol >= len(tbl.schema.Cols) || sumCol < 0 || sumCol >= len(tbl.schema.Cols) {
		b.mu.RUnlock()
		return 0, 0, false
	}
	for _, leaf := range tbl.leaves {
		c, s := leaf.patch.FilterSumInt64(&leaf.view, filterCol, lo, hi, sumCol, snapTxID)
		count += c
		sum += s
	}
	b.mu.RUnlock()
	return count, sum, true
}

// GetInt64MVCC performs a snapshot-isolated PK lookup returning column col at snapTxID.
// Allocates 0 B/op, 0 allocs/op warm.
func (b *SOTASQLBridge) GetInt64MVCC(
	tableName string,
	pk int64,
	col int,
	snapTxID uint64,
) (alive bool, val int64, valid bool, found bool) {
	key := strings.ToLower(tableName)
	b.mu.RLock()
	tbl := b.tables[key]
	if tbl == nil || col < 0 || col >= len(tbl.schema.Cols) {
		b.mu.RUnlock()
		return false, 0, false, false
	}
	leaf, row := findPKLeafLocked(tbl, pk)
	if leaf == nil {
		b.mu.RUnlock()
		return false, 0, false, false
	}
	alive, val, valid = leaf.patch.GetInt64(&leaf.view, col, row, snapTxID)
	b.mu.RUnlock()
	return alive, val, valid, true
}

// UpdateInt64MVCC appends an O(1) DML1 MVCC update for pk/col, returns the new txID,
// and forwards any change to subscribed DBSP IVM1 views.
func (b *SOTASQLBridge) UpdateInt64MVCC(tableName string, pk int64, col int, val int64) (uint64, error) {
	key := strings.ToLower(tableName)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, ErrSOTABridgeClosed
	}
	tbl := b.tables[key]
	if tbl == nil {
		return 0, ErrSOTABridgeTableNotFound
	}
	if col < 0 || col >= len(tbl.schema.Cols) {
		return 0, ErrSOTABridgeColNotFound
	}
	txID, err := b.updateInt64Locked(tbl, pk, col, val)
	return txID, err
}

func (b *SOTASQLBridge) updateInt64Locked(tbl *sotaVPKTable, pk int64, col int, val int64) (uint64, error) {
	leaf, row := findPKLeafLocked(tbl, pk)
	if leaf == nil {
		return 0, ErrSOTABridgeRowNotFound
	}
	prevSnap := b.txCounter
	// Snapshot per-view pre-images for subscribed IVM views before mutating.
	hasViews := len(tbl.viewsAsA) > 0 || len(tbl.viewsAsB) > 0
	var preA [][2]int64
	var preB [][2]int64
	if hasViews {
		if len(tbl.viewsAsA) > 0 {
			preA = make([][2]int64, len(tbl.viewsAsA))
			for i, v := range tbl.viewsAsA {
				_, oj, _ := leaf.patch.GetInt64(&leaf.view, v.joinColA, row, prevSnap)
				_, ov, _ := leaf.patch.GetInt64(&leaf.view, v.valColA, row, prevSnap)
				preA[i] = [2]int64{oj, ov}
			}
		}
		if len(tbl.viewsAsB) > 0 {
			preB = make([][2]int64, len(tbl.viewsAsB))
			for i, v := range tbl.viewsAsB {
				_, oj, _ := leaf.patch.GetInt64(&leaf.view, v.joinColB, row, prevSnap)
				_, og, _ := leaf.patch.GetInt64(&leaf.view, v.grpColB, row, prevSnap)
				preB[i] = [2]int64{oj, og}
			}
		}
	}
	nextTx := b.txCounter + 1
	if err := leaf.patch.UpdateInt64(uint32(row), uint16(col), nextTx, val); err != nil {
		return 0, err
	}
	b.txCounter = nextTx
	if hasViews {
		for i, v := range tbl.viewsAsA {
			oldJoin, oldVal := preA[i][0], preA[i][1]
			newJoin, newVal := oldJoin, oldVal
			if col == v.joinColA {
				newJoin = val
			}
			if col == v.valColA {
				newVal = val
			}
			if newJoin != oldJoin || newVal != oldVal {
				v.deltaA.Reset()
				v.deltaA.Update(oldJoin, 0, oldVal, newJoin, 0, newVal)
				v.pipeline.Step(&v.deltaA, nil)
			}
		}
		for i, v := range tbl.viewsAsB {
			oldJoin, oldGrp := preB[i][0], preB[i][1]
			newJoin, newGrp := oldJoin, oldGrp
			if col == v.joinColB {
				newJoin = val
			}
			if col == v.grpColB {
				newGrp = val
			}
			if newJoin != oldJoin || newGrp != oldGrp {
				v.deltaB.Reset()
				v.deltaB.Update(oldJoin, oldGrp, 0, newJoin, newGrp, 0)
				v.pipeline.Step(nil, &v.deltaB)
			}
		}
	}
	return nextTx, nil
}

// DeleteMVCC appends an O(1) DML1 MVCC tombstone for pk and returns the new txID.
func (b *SOTASQLBridge) DeleteMVCC(tableName string, pk int64) (uint64, error) {
	key := strings.ToLower(tableName)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, ErrSOTABridgeClosed
	}
	tbl := b.tables[key]
	if tbl == nil {
		return 0, ErrSOTABridgeTableNotFound
	}
	return b.deletePKLocked(tbl, pk)
}

func (b *SOTASQLBridge) deletePKLocked(tbl *sotaVPKTable, pk int64) (uint64, error) {
	leaf, row := findPKLeafLocked(tbl, pk)
	if leaf == nil {
		return 0, ErrSOTABridgeRowNotFound
	}
	prevSnap := b.txCounter
	alive, _, _ := leaf.patch.GetInt64(&leaf.view, 0, row, prevSnap)
	if !alive {
		return 0, ErrSOTABridgeRowNotFound
	}
	nextTx := b.txCounter + 1
	if err := leaf.patch.Delete(uint32(row), nextTx); err != nil {
		return 0, err
	}
	b.txCounter = nextTx
	for _, v := range tbl.viewsAsA {
		_, jv, _ := leaf.patch.GetInt64(&leaf.view, v.joinColA, row, prevSnap)
		_, vv, _ := leaf.patch.GetInt64(&leaf.view, v.valColA, row, prevSnap)
		v.deltaA.Reset()
		v.deltaA.Delete(jv, 0, vv)
		v.pipeline.Step(&v.deltaA, nil)
	}
	for _, v := range tbl.viewsAsB {
		_, jv, _ := leaf.patch.GetInt64(&leaf.view, v.joinColB, row, prevSnap)
		_, gv, _ := leaf.patch.GetInt64(&leaf.view, v.grpColB, row, prevSnap)
		v.deltaB.Reset()
		v.deltaB.Delete(jv, gv, 0)
		v.pipeline.Step(nil, &v.deltaB)
	}
	return nextTx, nil
}

// CompactTable materializes all dirty DML1 patch logs into clean tombstone-free
// VPK1 leaves and rebuilds each compacted leaf's HCS1 sketch bundle.
func (b *SOTASQLBridge) CompactTable(tableName string) (compactedLeaves int, liveRows int, err error) {
	key := strings.ToLower(tableName)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, 0, ErrSOTABridgeClosed
	}
	tbl := b.tables[key]
	if tbl == nil {
		return 0, 0, ErrSOTABridgeTableNotFound
	}
	return b.compactTableLocked(tbl)
}

func (b *SOTASQLBridge) compactTableLocked(tbl *sotaVPKTable) (compactedLeaves int, liveRows int, err error) {
	snap := b.txCounter
	totalLive := 0
	var outBuf []byte
	for i, leaf := range tbl.leaves {
		if leaf.patch.Clean() {
			totalLive += leaf.view.Rows()
			continue
		}
		outBuf, nLive, err := leaf.patch.CompactToVPK1Into(
			&leaf.view, tbl.schema, tbl.hasSortedIntPK, snap, outBuf[:0], &tbl.encScratch,
		)
		if err != nil {
			return compactedLeaves, totalLive, err
		}
		cp := make([]byte, len(outBuf))
		copy(cp, outBuf)
		newLeaf := &sotaVPKLeaf{raw: cp}
		if err := storeio.OpenVPK1Into(newLeaf.raw, tbl.schemaHash, &newLeaf.view); err != nil {
			return compactedLeaves, totalLive, err
		}
		np, err := storeio.NewDML1PatchLog(uint32(newLeaf.view.Rows()), uint16(newLeaf.view.ColCount()), tbl.schemaHash)
		if err != nil {
			return compactedLeaves, totalLive, err
		}
		newLeaf.patch = np
		if tbl.hasSortedIntPK && newLeaf.view.Rows() > 0 {
			if lo, ok := newLeaf.view.GetInt64(0, 0); ok {
				if hi, ok2 := newLeaf.view.GetInt64(0, newLeaf.view.Rows()-1); ok2 {
					newLeaf.minPK = lo
					newLeaf.maxPK = hi
					newLeaf.hasPK = true
				}
			}
		}
		newLeaf.hcsBytes = buildLeafHCSBundles(tbl.schema, &newLeaf.view)
		tbl.leaves[i] = newLeaf
		compactedLeaves++
		totalLive += nLive
	}
	tbl.baseRows = totalLive
	for i := range tbl.sketches {
		tbl.sketches[i].dirty = true
	}
	return compactedLeaves, totalLive, nil
}

func findPKLeafLocked(tbl *sotaVPKTable, pk int64) (*sotaVPKLeaf, int) {
	if tbl.hasSortedIntPK {
		for _, leaf := range tbl.leaves {
			if leaf.hasPK && (pk < leaf.minPK || pk > leaf.maxPK) {
				continue
			}
			if row, ok := leaf.view.LookupInt64PK(pk); ok {
				return leaf, row
			}
		}
		return nil, -1
	}
	for _, leaf := range tbl.leaves {
		n := leaf.view.Rows()
		for r := range n {
			v, valid := leaf.view.GetInt64(0, r)
			if valid && v == pk {
				return leaf, r
			}
		}
	}
	return nil, -1
}

// ScanParquetInto executes a zero-copy columnar Parquet scan with predicate
// pruning into caller-reused dst/sc buffers (0 B/op, 0 allocs/op warm).
func (b *SOTASQLBridge) ScanParquetInto(
	r *parquet.ParquetReader,
	projCols []string,
	preds []parquet.ParquetPredicate,
	dst *parquet.ParquetBatch,
	sc *parquet.ParquetScratch,
) (parquet.ParquetScanStats, error) {
	return r.ScanParquetColumnsInto(projCols, preds, dst, sc)
}

// ApplyIVMDelta propagates (deltaA, deltaB) directly through the DBSP IVM1
// pipeline backing viewName in O(|deltaA| + |deltaB|) with 0 B/op, 0 allocs/op warm.
func (b *SOTASQLBridge) ApplyIVMDelta(viewName string, deltaA, deltaB *query.ZSetBatch) error {
	key := strings.ToLower(strings.TrimSpace(viewName))
	b.mu.Lock()
	v := b.views[key]
	if v == nil {
		b.mu.Unlock()
		return ErrSOTABridgeTableNotFound
	}
	v.pipeline.Step(deltaA, deltaB)
	b.mu.Unlock()
	return nil
}

// ReadIVMTopK returns the live materialized Top-K slice of viewName (0 B/op, 0 allocs/op warm).
func (b *SOTASQLBridge) ReadIVMTopK(viewName string) ([]query.IVMGroupResult, bool) {
	key := strings.ToLower(strings.TrimSpace(viewName))
	b.mu.RLock()
	v := b.views[key]
	if v == nil {
		b.mu.RUnlock()
		return nil, false
	}
	out := v.pipeline.TopK()
	b.mu.RUnlock()
	return out, true
}

// LookupIVMGroup returns the exact materialized aggregate for groupKey in viewName.
func (b *SOTASQLBridge) LookupIVMGroup(viewName string, groupKey int64) (query.IVMGroupResult, bool) {
	key := strings.ToLower(strings.TrimSpace(viewName))
	b.mu.RLock()
	v := b.views[key]
	if v == nil {
		b.mu.RUnlock()
		return query.IVMGroupResult{}, false
	}
	res, ok := v.pipeline.LookupGroup(groupKey)
	b.mu.RUnlock()
	return res, ok
}

// ApproxDistinctAndQuantile returns HLL++ approximate distinct count and KLL
// approximate quantile q from merged leaf HCS1 sketches. Warm repeated calls
// for cached q allocate 0 B/op, 0 allocs/op.
// Note: HCS1 leaf sketches reflect immutable compacted VPK1 base leaves; call
// CompactTable after DML1 mutations to refresh leaf sketch summaries.
func (b *SOTASQLBridge) ApproxDistinctAndQuantile(
	tableName string,
	colName string,
	q float64,
) (distinct uint64, quantile int64, ok bool, fromCache bool, err error) {
	tKey := strings.ToLower(strings.TrimSpace(tableName))
	cKey := strings.ToLower(strings.TrimSpace(colName))

	// Zero-alloc warm read fast path under RLock.
	b.mu.RLock()
	tbl := b.tables[tKey]
	if tbl == nil {
		b.mu.RUnlock()
		return 0, 0, false, false, ErrSOTABridgeTableNotFound
	}
	colIdx, exists := tbl.colIndex[cKey]
	if !exists {
		b.mu.RUnlock()
		return 0, 0, false, false, ErrSOTABridgeColNotFound
	}
	cache := &tbl.sketches[colIdx]
	if !cache.dirty {
		for i := range sotaQuantileSlots {
			slot := &cache.quantiles[i]
			if slot.valid && slot.q == q {
				d, v, vok := cache.estDistinct, slot.val, slot.ok
				b.mu.RUnlock()
				return d, v, vok, true, nil
			}
		}
	}
	b.mu.RUnlock()

	// Cold / cache-miss path: decode & merge leaf HCS1 bundles under write lock.
	b.mu.Lock()
	defer b.mu.Unlock()
	tbl = b.tables[tKey]
	if tbl == nil {
		return 0, 0, false, false, ErrSOTABridgeTableNotFound
	}
	cache = &tbl.sketches[colIdx]
	if cache.dirty {
		if err := mergeLeafHCSLocked(tbl, colIdx, cache); err != nil {
			return 0, 0, false, false, err
		}
	}
	for i := range sotaQuantileSlots {
		slot := &cache.quantiles[i]
		if slot.valid && slot.q == q {
			return cache.estDistinct, slot.val, slot.ok, true, nil
		}
	}
	qv, qok := cache.kll.Quantile(q)
	cache.quantiles[cache.nextSlot] = sotaCachedQuantile{q: q, val: qv, ok: qok, valid: true}
	cache.nextSlot = (cache.nextSlot + 1) % sotaQuantileSlots
	return cache.estDistinct, qv, qok, false, nil
}

// MergeLeafSketches forces a fresh HCS1 decode + merge across all leaves for
// (tableName, colName) without hitting the warm quantile cache.
func (b *SOTASQLBridge) MergeLeafSketches(tableName, colName string, q float64) (distinct uint64, quantile int64, ok bool, err error) {
	tKey := strings.ToLower(strings.TrimSpace(tableName))
	cKey := strings.ToLower(strings.TrimSpace(colName))
	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tables[tKey]
	if tbl == nil {
		return 0, 0, false, ErrSOTABridgeTableNotFound
	}
	colIdx, exists := tbl.colIndex[cKey]
	if !exists {
		return 0, 0, false, ErrSOTABridgeColNotFound
	}
	cache := &tbl.sketches[colIdx]
	if err := mergeLeafHCSLocked(tbl, colIdx, cache); err != nil {
		return 0, 0, false, err
	}
	qv, qok := cache.kll.Quantile(q)
	cache.quantiles[0] = sotaCachedQuantile{q: q, val: qv, ok: qok, valid: true}
	cache.nextSlot = 1
	return cache.estDistinct, qv, qok, nil
}

func mergeLeafHCSLocked(tbl *sotaVPKTable, colIdx int, dst *sotaColSketchCache) error {
	if tbl.schema.Cols[colIdx].Kind != storeio.VPK1Int64 {
		return fmt.Errorf("sota-sql: HCS1 sketch requires int64 column %q", tbl.schema.Cols[colIdx].Name)
	}
	var mergedMoments query.HCSMoments
	mergedHLL := query.NewHCSHLL(sotaHCSHLLPrecision)
	mergedKLL := query.NewHCSKLL(sotaHCSKLLK)
	for _, leaf := range tbl.leaves {
		raw := leaf.hcsBytes[colIdx]
		if len(raw) == 0 {
			continue
		}
		bundle, err := query.OpenHCS1(raw)
		if err != nil {
			return err
		}
		mergedMoments.Merge(bundle.Moments)
		if bundle.HLL != nil {
			mergedHLL.Merge(bundle.HLL)
		}
		if bundle.KLL != nil {
			mergedKLL.Merge(bundle.KLL)
		}
	}
	dst.moments = mergedMoments
	dst.hll = mergedHLL
	dst.kll = mergedKLL
	dst.estDistinct = mergedHLL.Estimate()
	for i := range dst.quantiles {
		dst.quantiles[i] = sotaCachedQuantile{}
	}
	dst.nextSlot = 0
	dst.dirty = false
	return nil
}

// ============================================================================
// ExecSOTASQL Dispatcher
// ============================================================================

// ExecSOTASQL executes SQL statements routed directly to the Parquet, DBSP IVM1,
// DML1 MVCC, or HCS1 sketch engines. Supports 1-based $1, $2, ... parameters.
func (b *SOTASQLBridge) ExecSOTASQL(sqlText string, args ...any) (*SOTASQLResult, error) {
	stmt := strings.TrimSpace(sqlText)
	stmt = strings.TrimSuffix(stmt, ";")
	stmt = strings.TrimSpace(stmt)
	if stmt == "" {
		return nil, ErrSOTABridgeSyntax
	}
	stmt, err := substituteSOTAArgs(stmt, args)
	if err != nil {
		return nil, err
	}
	upper := strings.ToUpper(stmt)
	switch {
	case strings.HasPrefix(upper, "COPY "):
		return b.execCopy(stmt)
	case strings.HasPrefix(upper, "CREATE INCREMENTAL VIEW "):
		return b.execCreateIncrementalView(stmt)
	case strings.HasPrefix(upper, "COMPACT "):
		return b.execCompact(stmt)
	case strings.HasPrefix(upper, "UPDATE "):
		return b.execUpdate(stmt)
	case strings.HasPrefix(upper, "DELETE "):
		return b.execDelete(stmt)
	case strings.HasPrefix(upper, "INSERT "):
		return b.execInsert(stmt)
	case strings.HasPrefix(upper, "SELECT "):
		return b.execSelect(stmt)
	default:
		return nil, fmt.Errorf("%w: %s", ErrSOTABridgeSyntax, stmt)
	}
}

func substituteSOTAArgs(stmt string, args []any) (string, error) {
	if len(args) == 0 || !strings.ContainsRune(stmt, '$') {
		return stmt, nil
	}
	var out strings.Builder
	out.Grow(len(stmt) + len(args)*8)
	inQuote := false
	for i := 0; i < len(stmt); i++ {
		ch := stmt[i]
		if ch == '\'' {
			inQuote = !inQuote
			out.WriteByte(ch)
			continue
		}
		if !inQuote && ch == '$' && i+1 < len(stmt) && stmt[i+1] >= '0' && stmt[i+1] <= '9' {
			j := i + 1
			for j < len(stmt) && stmt[j] >= '0' && stmt[j] <= '9' {
				j++
			}
			ord, err := strconv.Atoi(stmt[i+1 : j])
			if err != nil || ord < 1 || ord > len(args) {
				return "", fmt.Errorf("%w: invalid parameter $%s", ErrSOTABridgeSyntax, stmt[i+1:j])
			}
			out.WriteString(formatSOTAArg(args[ord-1]))
			i = j - 1
			continue
		}
		out.WriteByte(ch)
	}
	return out.String(), nil
}

func formatSOTAArg(v any) string {
	switch x := v.(type) {
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		if x {
			return "true"
		}
		return "false"
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	default:
		return fmt.Sprintf("'%v'", x)
	}
}

func unquoteSOTA(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	return s
}

func (b *SOTASQLBridge) resolvePath(p string) string {
	if filepath.IsAbs(p) || b.dir == "" {
		return p
	}
	return filepath.Join(b.dir, p)
}

// --- Engine 1: COPY TO / COPY FROM / read_parquet ---

func (b *SOTASQLBridge) execCopy(stmt string) (*SOTASQLResult, error) {
	fields := strings.Fields(stmt)
	if len(fields) < 4 {
		return nil, ErrSOTABridgeSyntax
	}
	tableName := strings.ToLower(fields[1])
	dir := strings.ToUpper(fields[2])
	if dir != "TO" && dir != "FROM" {
		return nil, ErrSOTABridgeSyntax
	}
	rest := strings.TrimSpace(stmt[strings.Index(strings.ToUpper(stmt), " "+dir+" ")+len(dir)+2:])
	pathTok, optStr := splitPathAndOptions(rest)
	filePath := b.resolvePath(unquoteSOTA(pathTok))
	if dir == "TO" {
		return b.execCopyToParquet(tableName, filePath, optStr)
	}
	return b.execCopyFromParquet(tableName, filePath)
}

func splitPathAndOptions(rest string) (string, string) {
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(rest, "'") {
		end := -1
		for i := 1; i < len(rest); i++ {
			if rest[i] == '\'' {
				if i+1 < len(rest) && rest[i+1] == '\'' {
					i++
					continue
				}
				end = i
				break
			}
		}
		if end >= 0 {
			return rest[:end+1], strings.TrimSpace(rest[end+1:])
		}
	}
	parts := strings.SplitN(rest, " ", 2)
	if len(parts) == 2 {
		return parts[0], strings.TrimSpace(parts[1])
	}
	return rest, ""
}

func parseParquetCopyOptions(optStr string) (parquet.WriteOptions, int32, error) {
	opts := parquet.WriteOptions{
		RowGroupRows: 65536,
		WriteCRC:     true,
		CreatedBy:    "vibedb-sota-sql-bridge",
	}
	codec := parquet.CodecLZ4Raw
	s := strings.TrimSpace(optStr)
	if s == "" {
		return opts, codec, nil
	}
	if strings.HasPrefix(strings.ToUpper(s), "WITH") {
		s = strings.TrimSpace(s[4:])
	}
	s = strings.TrimPrefix(s, "(")
	s = strings.TrimSuffix(s, ")")
	for _, part := range strings.Split(s, ",") {
		kv := strings.Fields(strings.TrimSpace(part))
		if len(kv) != 2 {
			continue
		}
		switch strings.ToUpper(kv[0]) {
		case "ROW_GROUP_ROWS":
			n, err := strconv.Atoi(kv[1])
			if err != nil || n <= 0 {
				return opts, codec, fmt.Errorf("%w: invalid ROW_GROUP_ROWS %s", ErrSOTABridgeSyntax, kv[1])
			}
			opts.RowGroupRows = n
		case "CODEC":
			switch strings.ToUpper(unquoteSOTA(kv[1])) {
			case "UNCOMPRESSED":
				codec = parquet.CodecUncompressed
			case "SNAPPY":
				codec = parquet.CodecSnappy
			case "LZ4_RAW", "LZ4":
				codec = parquet.CodecLZ4Raw
			default:
				return opts, codec, fmt.Errorf("%w: unsupported CODEC %s", ErrSOTABridgeSyntax, kv[1])
			}
		}
	}
	return opts, codec, nil
}

func (b *SOTASQLBridge) execCopyToParquet(tableName, filePath, optStr string) (*SOTASQLResult, error) {
	opts, codec, err := parseParquetCopyOptions(optStr)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrSOTABridgeClosed
	}
	tbl := b.tables[tableName]
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	snap := b.txCounter
	nCols := len(tbl.schema.Cols)
	pqSchema := parquet.Schema{Columns: make([]parquet.ColumnSchema, nCols)}
	pqCols := make([]parquet.ColumnInput, nCols)
	for c, col := range tbl.schema.Cols {
		var pt int32
		switch col.Kind {
		case storeio.VPK1Int64:
			pt = parquet.TypeInt64
		case storeio.VPK1Float64:
			pt = parquet.TypeDouble
		case storeio.VPK1Bool:
			pt = parquet.TypeBoolean
		case storeio.VPK1String:
			pt = parquet.TypeByteArr
		}
		pqSchema.Columns[c] = parquet.ColumnSchema{
			Name:     col.Name,
			Type:     pt,
			Optional: true,
			Codec:    codec,
		}
	}
	var strArena []byte
	type strRange struct {
		start, end int
		valid      bool
	}
	strRanges := make([][]strRange, nCols)
	var rowsExported int64
	for _, leaf := range tbl.leaves {
		nRows := leaf.view.Rows()
		for r := range nRows {
			if leaf.patch.IsDeletedAt(uint32(r), snap) {
				continue
			}
			rowsExported++
			for c, col := range tbl.schema.Cols {
				switch col.Kind {
				case storeio.VPK1Int64:
					_, v, valid := leaf.patch.GetInt64(&leaf.view, c, r, snap)
					pqCols[c].Int64s = append(pqCols[c].Int64s, v)
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				case storeio.VPK1Float64:
					_, v, valid := leaf.patch.GetFloat64(&leaf.view, c, r, snap)
					pqCols[c].Doubles = append(pqCols[c].Doubles, v)
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				case storeio.VPK1Bool:
					_, v, valid := leaf.patch.GetBool(&leaf.view, c, r, snap)
					pqCols[c].Bools = append(pqCols[c].Bools, v)
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				case storeio.VPK1String:
					start := len(strArena)
					var valid bool
					_, strArena, valid = leaf.patch.GetStringInto(&leaf.view, c, r, snap, strArena)
					strRanges[c] = append(strRanges[c], strRange{start: start, end: len(strArena), valid: valid})
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				}
			}
		}
	}
	for c, col := range tbl.schema.Cols {
		if col.Kind == storeio.VPK1String {
			bs := make([][]byte, int(rowsExported))
			for i, rg := range strRanges[c] {
				if rg.valid {
					bs[i] = strArena[rg.start:rg.end]
				}
			}
			pqCols[c].Bytes = bs
		}
	}
	b.pqBuf, err = parquet.WriteParquet(b.pqBuf[:0], pqSchema, pqCols, opts)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(filePath), 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filePath, b.pqBuf, 0o644); err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: rowsExported,
		SnapshotTx:   snap,
		UsedEngine:   "parquet",
	}, nil
}

func (b *SOTASQLBridge) execCopyFromParquet(tableName, filePath string) (*SOTASQLResult, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pr, err := parquet.OpenParquetReader(f, fi.Size())
	if err != nil {
		return nil, err
	}
	meta := pr.Meta()
	proj := make([]string, len(meta.Schema.Columns))
	vpkCols := make([]storeio.VPK1ColSchema, len(meta.Schema.Columns))
	for i, c := range meta.Schema.Columns {
		proj[i] = c.Name
		var k storeio.VPK1ColKind
		switch c.Type {
		case parquet.TypeInt32, parquet.TypeInt64:
			k = storeio.VPK1Int64
		case parquet.TypeFloat, parquet.TypeDouble:
			k = storeio.VPK1Float64
		case parquet.TypeBoolean:
			k = storeio.VPK1Bool
		case parquet.TypeByteArr:
			k = storeio.VPK1String
		default:
			return nil, fmt.Errorf("sota-sql: unsupported parquet column type %d for %q", c.Type, c.Name)
		}
		vpkCols[i] = storeio.VPK1ColSchema{Name: c.Name, Kind: k}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrSOTABridgeClosed
	}
	stats, err := pr.ScanParquetColumnsInto(proj, nil, &b.pqBatch, &b.pqScratch)
	if err != nil {
		return nil, err
	}
	tbl := b.tables[tableName]
	if tbl == nil {
		sortedPK := len(vpkCols) > 0 && vpkCols[0].Kind == storeio.VPK1Int64 && isStrictlySortedInt64Batch(&b.pqBatch.Cols[0])
		tbl = newSOTAVPKTable(tableName, storeio.VPK1Schema{Cols: vpkCols}, sortedPK)
		b.tables[tableName] = tbl
	}
	inputs := make([]storeio.VPK1ColumnInput, len(tbl.schema.Cols))
	for i, col := range tbl.schema.Cols {
		cb := &b.pqBatch.Cols[i]
		switch col.Kind {
		case storeio.VPK1Int64:
			if cb.Type == parquet.TypeInt32 {
				ints := make([]int64, len(cb.Int32s))
				for j, v := range cb.Int32s {
					ints[j] = int64(v)
				}
				inputs[i].Ints = ints
			} else {
				inputs[i].Ints = cb.Int64s
			}
		case storeio.VPK1Float64:
			if cb.Type == parquet.TypeFloat {
				fs := make([]float64, len(cb.Floats))
				for j, v := range cb.Floats {
					fs[j] = float64(v)
				}
				inputs[i].Floats = fs
			} else {
				inputs[i].Floats = cb.Doubles
			}
		case storeio.VPK1Bool:
			inputs[i].Bools = cb.Bools
		case storeio.VPK1String:
			inputs[i].Strings = cb.Bytes
		}
		if cb.HasNull {
			inputs[i].Valid = cb.Valid
		}
	}
	leaf, err := buildSOTAVPKLeaf(tbl, inputs)
	if err != nil {
		return nil, err
	}
	tbl.leaves = append(tbl.leaves, leaf)
	tbl.baseRows += leaf.view.Rows()
	for i := range tbl.sketches {
		tbl.sketches[i].dirty = true
	}
	return &SOTASQLResult{
		RowsAffected: int64(b.pqBatch.NumRows),
		ScanStats:    stats,
		SnapshotTx:   b.txCounter,
		UsedEngine:   "parquet",
	}, nil
}

func isStrictlySortedInt64Batch(cb *parquet.ColumnBatch) bool {
	if cb.HasNull || cb.Len == 0 {
		return false
	}
	if cb.Type == parquet.TypeInt32 {
		for i := 1; i < len(cb.Int32s); i++ {
			if cb.Int32s[i] <= cb.Int32s[i-1] {
				return false
			}
		}
		return true
	}
	for i := 1; i < len(cb.Int64s); i++ {
		if cb.Int64s[i] <= cb.Int64s[i-1] {
			return false
		}
	}
	return true
}

func (b *SOTASQLBridge) execSelectParquet(selectPart, filePath, wherePart string) (*SOTASQLResult, error) {
	fullPath := b.resolvePath(unquoteSOTA(filePath))
	data, err := os.ReadFile(fullPath)
	if err != nil {
		return nil, err
	}
	pr, err := parquet.OpenParquetReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	meta := pr.Meta()
	var proj []string
	selTrim := strings.TrimSpace(selectPart)
	if selTrim == "*" {
		proj = make([]string, len(meta.Schema.Columns))
		for i, c := range meta.Schema.Columns {
			proj[i] = c.Name
		}
	} else {
		for _, p := range strings.Split(selTrim, ",") {
			proj = append(proj, strings.TrimSpace(p))
		}
	}
	preds, err := parseParquetPredicates(wherePart)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	stats, err := pr.ScanParquetColumnsInto(proj, preds, &b.pqBatch, &b.pqScratch)
	if err != nil {
		b.mu.Unlock()
		return nil, err
	}
	// Apply exact row-level filter matching pushed predicates (Parquet pruning is zone-map coarse).
	rows := make([][]any, 0, b.pqBatch.NumRows)
	colPos := make(map[string]int, len(proj))
	for i, name := range b.pqBatch.Names {
		colPos[strings.ToLower(name)] = i
	}
	for r := range b.pqBatch.NumRows {
		if !batchRowMatchesPreds(&b.pqBatch, colPos, r, preds) {
			continue
		}
		row := make([]any, len(proj))
		for c := range proj {
			row[c] = batchCellValue(&b.pqBatch.Cols[c], r)
		}
		rows = append(rows, row)
	}
	b.mu.Unlock()
	return &SOTASQLResult{
		Columns:    proj,
		Rows:       rows,
		ScanStats:  stats,
		UsedEngine: "parquet",
	}, nil
}

func parseParquetPredicates(wherePart string) ([]parquet.ParquetPredicate, error) {
	w := strings.TrimSpace(wherePart)
	if w == "" {
		return nil, nil
	}
	parts := splitByKeyword(w, "AND")
	preds := make([]parquet.ParquetPredicate, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		up := strings.ToUpper(p)
		if idx := strings.Index(up, " BETWEEN "); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			rng := strings.TrimSpace(p[idx+len(" BETWEEN "):])
			upRng := strings.ToUpper(rng)
			andIdx := strings.Index(upRng, " AND ")
			if andIdx <= 0 {
				return nil, fmt.Errorf("%w: malformed BETWEEN: %s", ErrSOTABridgeSyntax, p)
			}
			lo, err := strconv.ParseInt(strings.TrimSpace(rng[:andIdx]), 10, 64)
			if err != nil {
				return nil, err
			}
			hi, err := strconv.ParseInt(strings.TrimSpace(rng[andIdx+5:]), 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{
				ColName: col, HasMin: true, HasMax: true, MinInt: lo, MaxInt: hi,
			})
			continue
		}
		if idx := strings.Index(p, ">="); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			v, err := strconv.ParseInt(strings.TrimSpace(p[idx+2:]), 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{ColName: col, HasMin: true, MinInt: v})
			continue
		}
		if idx := strings.Index(p, "<="); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			v, err := strconv.ParseInt(strings.TrimSpace(p[idx+2:]), 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{ColName: col, HasMax: true, MaxInt: v})
			continue
		}
		if idx := strings.Index(p, "="); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			rhs := strings.TrimSpace(p[idx+1:])
			if strings.HasPrefix(rhs, "'") {
				s := []byte(unquoteSOTA(rhs))
				preds = append(preds, parquet.ParquetPredicate{
					ColName: col, HasMin: true, HasMax: true, MinStr: s, MaxStr: s,
				})
				continue
			}
			v, err := strconv.ParseInt(rhs, 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{
				ColName: col, HasMin: true, HasMax: true, MinInt: v, MaxInt: v,
			})
			continue
		}
		return nil, fmt.Errorf("%w: unsupported WHERE predicate: %s", ErrSOTABridgeSyntax, p)
	}
	return preds, nil
}

func splitByKeyword(s, kw string) []string {
	up := strings.ToUpper(s)
	tok := " " + kw + " "
	var out []string
	start := 0
	for i := 0; i+len(tok) <= len(s); i++ {
		if up[i:i+len(tok)] == tok {
			// Avoid splitting "BETWEEN x AND y" on its inner AND.
			prev := strings.ToUpper(s[start:i])
			if kw == "AND" && strings.Contains(prev, " BETWEEN ") && !strings.Contains(prev[strings.LastIndex(prev, " BETWEEN "):], " AND ") {
				// Look ahead for the next AND after this BETWEEN's AND.
				next := strings.Index(up[i+len(tok):], tok)
				if next < 0 {
					break
				}
				i = i + len(tok) + next
			}
			out = append(out, s[start:i])
			start = i + len(tok)
			i = start - 1
		}
	}
	out = append(out, s[start:])
	return out
}

func batchRowMatchesPreds(batch *parquet.ParquetBatch, colPos map[string]int, row int, preds []parquet.ParquetPredicate) bool {
	for _, pr := range preds {
		idx, ok := colPos[strings.ToLower(pr.ColName)]
		if !ok {
			continue
		}
		cb := &batch.Cols[idx]
		if cb.HasNull && !cb.Valid[row] {
			return false
		}
		switch cb.Type {
		case parquet.TypeInt64:
			v := cb.Int64s[row]
			if pr.HasMin && v < pr.MinInt {
				return false
			}
			if pr.HasMax && v > pr.MaxInt {
				return false
			}
		case parquet.TypeInt32:
			v := int64(cb.Int32s[row])
			if pr.HasMin && v < pr.MinInt {
				return false
			}
			if pr.HasMax && v > pr.MaxInt {
				return false
			}
		case parquet.TypeByteArr:
			v := cb.Bytes[row]
			if pr.HasMin && bytes.Compare(v, pr.MinStr) < 0 {
				return false
			}
			if pr.HasMax && bytes.Compare(v, pr.MaxStr) > 0 {
				return false
			}
		}
	}
	return true
}

func batchCellValue(cb *parquet.ColumnBatch, row int) any {
	if cb.HasNull && !cb.Valid[row] {
		return nil
	}
	switch cb.Type {
	case parquet.TypeInt64:
		return cb.Int64s[row]
	case parquet.TypeInt32:
		return int64(cb.Int32s[row])
	case parquet.TypeDouble:
		return cb.Doubles[row]
	case parquet.TypeFloat:
		return float64(cb.Floats[row])
	case parquet.TypeBoolean:
		return cb.Bools[row]
	case parquet.TypeByteArr:
		cp := make([]byte, len(cb.Bytes[row]))
		copy(cp, cb.Bytes[row])
		return string(cp)
	default:
		return nil
	}
}

// --- Engine 2: DBSP IVM1 Incremental Views ---

// Syntax:
// CREATE INCREMENTAL VIEW <view> FROM <a> JOIN <b> [ON a.<c1> = b.<c2>] [GROUP BY <g>] [SUM <v>] [TOP <k>]
func (b *SOTASQLBridge) execCreateIncrementalView(stmt string) (*SOTASQLResult, error) {
	fields := strings.Fields(stmt)
	// CREATE(0) INCREMENTAL(1) VIEW(2) <view>(3) FROM(4) <a>(5) JOIN(6) <b>(7) ...
	if len(fields) < 8 || strings.ToUpper(fields[4]) != "FROM" || strings.ToUpper(fields[6]) != "JOIN" {
		return nil, fmt.Errorf("%w: expected CREATE INCREMENTAL VIEW v FROM a JOIN b", ErrSOTABridgeSyntax)
	}
	viewName := strings.ToLower(fields[3])
	nameA := strings.ToLower(fields[5])
	nameB := strings.ToLower(fields[7])

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrSOTABridgeClosed
	}
	tblA := b.tables[nameA]
	tblB := b.tables[nameB]
	if tblA == nil || tblB == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	joinColA := 0
	joinColB := 0
	grpColB := 0
	if len(tblB.schema.Cols) > 1 && tblB.schema.Cols[1].Kind == storeio.VPK1Int64 {
		grpColB = 1
	}
	valColA := 0
	if len(tblA.schema.Cols) > 1 && tblA.schema.Cols[1].Kind == storeio.VPK1Int64 {
		valColA = 1
	}
	topK := 16

	for i := 8; i < len(fields); i++ {
		tok := strings.ToUpper(fields[i])
		switch tok {
		case "ON":
			if i+3 < len(fields) && fields[i+2] == "=" {
				if idx, ok := resolveQualifiedCol(tblA, fields[i+1]); ok {
					joinColA = idx
				} else if idx, ok := resolveQualifiedCol(tblB, fields[i+1]); ok {
					joinColB = idx
				}
				if idx, ok := resolveQualifiedCol(tblB, fields[i+3]); ok {
					joinColB = idx
				} else if idx, ok := resolveQualifiedCol(tblA, fields[i+3]); ok {
					joinColA = idx
				}
				i += 3
			}
		case "GROUP":
			if i+2 < len(fields) && strings.ToUpper(fields[i+1]) == "BY" {
				if idx, ok := resolveQualifiedCol(tblB, fields[i+2]); ok {
					grpColB = idx
				}
				i += 2
			}
		case "SUM":
			if i+1 < len(fields) {
				if idx, ok := resolveQualifiedCol(tblA, fields[i+1]); ok {
					valColA = idx
				}
				i++
			}
		case "TOP":
			if i+1 < len(fields) {
				k, err := strconv.Atoi(fields[i+1])
				if err != nil || k < 0 {
					return nil, fmt.Errorf("%w: invalid TOP %s", ErrSOTABridgeSyntax, fields[i+1])
				}
				topK = k
				i++
			}
		}
	}

	capRows := max(tblA.baseRows+tblB.baseRows, 64)
	pipe := query.NewDBSPViewPipeline(
		capRows,
		64,
		topK,
		nil,
		nil,
		nil,
		nil,
		func(a, b query.ZSetEntry) query.ZSetEntry {
			return query.ZSetEntry{JoinKey: a.JoinKey, GroupKey: b.GroupKey, Val: a.Val}
		},
	)
	v := &sotaIVMView{
		name:     viewName,
		tableA:   nameA,
		tableB:   nameB,
		joinColA: joinColA,
		joinColB: joinColB,
		grpColB:  grpColB,
		valColA:  valColA,
		topK:     topK,
		pipeline: pipe,
	}
	// Seed pipeline from existing MVCC-visible base rows.
	snap := b.txCounter
	for _, leaf := range tblA.leaves {
		n := leaf.view.Rows()
		for r := range n {
			alive, jv, okJ := leaf.patch.GetInt64(&leaf.view, joinColA, r, snap)
			if !alive || !okJ {
				continue
			}
			_, vv, _ := leaf.patch.GetInt64(&leaf.view, valColA, r, snap)
			v.deltaA.Insert(jv, 0, vv)
		}
	}
	for _, leaf := range tblB.leaves {
		n := leaf.view.Rows()
		for r := range n {
			alive, jv, okJ := leaf.patch.GetInt64(&leaf.view, joinColB, r, snap)
			if !alive || !okJ {
				continue
			}
			_, gv, _ := leaf.patch.GetInt64(&leaf.view, grpColB, r, snap)
			v.deltaB.Insert(jv, gv, 0)
		}
	}
	v.pipeline.Step(&v.deltaA, &v.deltaB)
	v.deltaA.Reset()
	v.deltaB.Reset()

	b.views[viewName] = v
	tblA.viewsAsA = append(tblA.viewsAsA, v)
	tblB.viewsAsB = append(tblB.viewsAsB, v)
	return &SOTASQLResult{
		SnapshotTx: snap,
		UsedEngine: "ivm1",
	}, nil
}

func resolveQualifiedCol(tbl *sotaVPKTable, raw string) (int, bool) {
	col := strings.TrimSpace(raw)
	if dot := strings.LastIndexByte(col, '.'); dot >= 0 {
		col = col[dot+1:]
	}
	idx, ok := tbl.colIndex[strings.ToLower(col)]
	return idx, ok
}

// INSERT INTO <table> [(cols...)] VALUES (v1, v2, ...)
func (b *SOTASQLBridge) execInsert(stmt string) (*SOTASQLResult, error) {
	up := strings.ToUpper(stmt)
	if !strings.HasPrefix(up, "INSERT INTO ") {
		return nil, ErrSOTABridgeSyntax
	}
	valIdx := strings.Index(up, " VALUES ")
	if valIdx < 0 {
		return nil, ErrSOTABridgeSyntax
	}
	head := strings.TrimSpace(stmt[len("INSERT INTO "):valIdx])
	valsStr := strings.TrimSpace(stmt[valIdx+len(" VALUES "):])
	tableName := head
	var colNames []string
	if lp := strings.IndexByte(head, '('); lp >= 0 {
		rp := strings.LastIndexByte(head, ')')
		if rp < lp {
			return nil, ErrSOTABridgeSyntax
		}
		tableName = strings.TrimSpace(head[:lp])
		for _, c := range strings.Split(head[lp+1:rp], ",") {
			colNames = append(colNames, strings.ToLower(strings.TrimSpace(c)))
		}
	}
	tableName = strings.ToLower(tableName)
	valsStr = strings.TrimPrefix(valsStr, "(")
	valsStr = strings.TrimSuffix(valsStr, ")")
	rawVals := strings.Split(valsStr, ",")
	if len(rawVals) == 0 {
		return nil, ErrSOTABridgeSyntax
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tables[tableName]
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	// Build a 1-row VPK1 leaf and push +1 Z-set delta into subscribed IVM views.
	cols := make([]storeio.VPK1ColumnInput, len(tbl.schema.Cols))
	for i, c := range tbl.schema.Cols {
		switch c.Kind {
		case storeio.VPK1Int64:
			cols[i].Ints = []int64{0}
		case storeio.VPK1Float64:
			cols[i].Floats = []float64{0}
		case storeio.VPK1Bool:
			cols[i].Bools = []bool{false}
		case storeio.VPK1String:
			cols[i].Strings = [][]byte{nil}
		}
	}
	for i, rv := range rawVals {
		cIdx := i
		if len(colNames) > 0 {
			if i >= len(colNames) {
				break
			}
			var ok bool
			cIdx, ok = tbl.colIndex[colNames[i]]
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrSOTABridgeColNotFound, colNames[i])
			}
		}
		if cIdx >= len(tbl.schema.Cols) {
			return nil, ErrSOTABridgeSyntax
		}
		tok := strings.TrimSpace(rv)
		switch tbl.schema.Cols[cIdx].Kind {
		case storeio.VPK1Int64:
			v, err := strconv.ParseInt(tok, 10, 64)
			if err != nil {
				return nil, err
			}
			cols[cIdx].Ints[0] = v
		case storeio.VPK1Float64:
			v, err := strconv.ParseFloat(tok, 64)
			if err != nil {
				return nil, err
			}
			cols[cIdx].Floats[0] = v
		case storeio.VPK1Bool:
			v, err := strconv.ParseBool(tok)
			if err != nil {
				return nil, err
			}
			cols[cIdx].Bools[0] = v
		case storeio.VPK1String:
			cols[cIdx].Strings[0] = []byte(unquoteSOTA(tok))
		}
	}
	leaf, err := buildSOTAVPKLeaf(tbl, cols)
	if err != nil {
		return nil, err
	}
	tbl.leaves = append(tbl.leaves, leaf)
	tbl.baseRows++
	for i := range tbl.sketches {
		tbl.sketches[i].dirty = true
	}
	engine := "dml1"
	if len(tbl.viewsAsA) > 0 || len(tbl.viewsAsB) > 0 {
		engine = "ivm1"
		for _, v := range tbl.viewsAsA {
			v.deltaA.Reset()
			v.deltaA.Insert(cols[v.joinColA].Ints[0], 0, cols[v.valColA].Ints[0])
			v.pipeline.Step(&v.deltaA, nil)
		}
		for _, v := range tbl.viewsAsB {
			v.deltaB.Reset()
			v.deltaB.Insert(cols[v.joinColB].Ints[0], cols[v.grpColB].Ints[0], 0)
			v.pipeline.Step(nil, &v.deltaB)
		}
	}
	return &SOTASQLResult{
		RowsAffected: 1,
		SnapshotTx:   b.txCounter,
		UsedEngine:   engine,
	}, nil
}

// --- Engine 3: DML1 MVCC UPDATE / DELETE / COMPACT ---

func (b *SOTASQLBridge) execCompact(stmt string) (*SOTASQLResult, error) {
	fields := strings.Fields(stmt)
	if len(fields) != 2 {
		return nil, ErrSOTABridgeSyntax
	}
	_, live, err := b.CompactTable(fields[1])
	if err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: int64(live),
		SnapshotTx:   b.CurrentTxID(),
		UsedEngine:   "dml1",
	}, nil
}

func (b *SOTASQLBridge) execUpdate(stmt string) (*SOTASQLResult, error) {
	up := strings.ToUpper(stmt)
	setIdx := strings.Index(up, " SET ")
	whereIdx := strings.Index(up, " WHERE ")
	if setIdx < 0 || whereIdx < setIdx {
		return nil, ErrSOTABridgeSyntax
	}
	tableName := strings.ToLower(strings.TrimSpace(stmt[len("UPDATE "):setIdx]))
	setPart := strings.TrimSpace(stmt[setIdx+len(" SET ") : whereIdx])
	wherePart := strings.TrimSpace(stmt[whereIdx+len(" WHERE "):])

	eqSet := strings.IndexByte(setPart, '=')
	eqWhere := strings.IndexByte(wherePart, '=')
	if eqSet <= 0 || eqWhere <= 0 {
		return nil, ErrSOTABridgeSyntax
	}
	colName := strings.ToLower(strings.TrimSpace(setPart[:eqSet]))
	newValStr := strings.TrimSpace(setPart[eqSet+1:])
	pkVal, err := strconv.ParseInt(strings.TrimSpace(wherePart[eqWhere+1:]), 10, 64)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tables[tableName]
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	colIdx, ok := tbl.colIndex[colName]
	if !ok {
		return nil, ErrSOTABridgeColNotFound
	}
	newVal, err := strconv.ParseInt(newValStr, 10, 64)
	if err != nil {
		return nil, err
	}
	txID, err := b.updateInt64Locked(tbl, pkVal, colIdx, newVal)
	if err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: 1,
		SnapshotTx:   txID,
		UsedEngine:   "dml1",
	}, nil
}

func (b *SOTASQLBridge) execDelete(stmt string) (*SOTASQLResult, error) {
	up := strings.ToUpper(stmt)
	if !strings.HasPrefix(up, "DELETE FROM ") {
		return nil, ErrSOTABridgeSyntax
	}
	whereIdx := strings.Index(up, " WHERE ")
	if whereIdx < 0 {
		return nil, ErrSOTABridgeSyntax
	}
	tableName := strings.ToLower(strings.TrimSpace(stmt[len("DELETE FROM "):whereIdx]))
	wherePart := strings.TrimSpace(stmt[whereIdx+len(" WHERE "):])
	eqWhere := strings.IndexByte(wherePart, '=')
	if eqWhere <= 0 {
		return nil, ErrSOTABridgeSyntax
	}
	pkVal, err := strconv.ParseInt(strings.TrimSpace(wherePart[eqWhere+1:]), 10, 64)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tables[tableName]
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	txID, err := b.deletePKLocked(tbl, pkVal)
	if err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: 1,
		SnapshotTx:   txID,
		UsedEngine:   "dml1",
	}, nil
}

// --- SELECT Dispatcher (Parquet / IVM1 / HCS1 / DML1) ---

func (b *SOTASQLBridge) execSelect(stmt string) (*SOTASQLResult, error) {
	up := strings.ToUpper(stmt)
	fromIdx := strings.Index(up, " FROM ")
	if fromIdx < 0 {
		return nil, ErrSOTABridgeSyntax
	}
	selPart := strings.TrimSpace(stmt[len("SELECT "):fromIdx])
	rest := strings.TrimSpace(stmt[fromIdx+len(" FROM "):])

	// Optional "AT SNAPSHOT <txID>" suffix.
	var snapSet bool
	var snapTx uint64
	if atIdx := strings.Index(strings.ToUpper(rest), " AT SNAPSHOT "); atIdx >= 0 {
		txStr := strings.TrimSpace(rest[atIdx+len(" AT SNAPSHOT "):])
		tx, err := strconv.ParseUint(txStr, 10, 64)
		if err != nil {
			return nil, err
		}
		snapTx = tx
		snapSet = true
		rest = strings.TrimSpace(rest[:atIdx])
	}

	wherePart := ""
	if wIdx := strings.Index(strings.ToUpper(rest), " WHERE "); wIdx >= 0 {
		wherePart = strings.TrimSpace(rest[wIdx+len(" WHERE "):])
		rest = strings.TrimSpace(rest[:wIdx])
	}

	// 1. read_parquet('path.parquet')
	if strings.HasPrefix(strings.ToLower(rest), "read_parquet(") && strings.HasSuffix(rest, ")") {
		inner := rest[len("read_parquet(") : len(rest)-1]
		return b.execSelectParquet(selPart, inner, wherePart)
	}

	target := strings.ToLower(strings.TrimSpace(rest))

	// 2. DBSP IVM1 view
	b.mu.RLock()
	_, isView := b.views[target]
	b.mu.RUnlock()
	if isView {
		res, ok := b.ReadIVMTopK(target)
		if !ok {
			return nil, ErrSOTABridgeTableNotFound
		}
		rows := make([][]any, len(res))
		for i, g := range res {
			rows[i] = []any{g.GroupKey, g.Count, g.Sum, g.Avg, g.Min, g.Max}
		}
		return &SOTASQLResult{
			Columns:    []string{"group_key", "count", "sum", "avg", "min", "max"},
			Rows:       rows,
			UsedEngine: "ivm1",
		}, nil
	}

	// 3. HCS1 sketches: APPROX_COUNT_DISTINCT / APPROX_QUANTILE
	selUpper := strings.ToUpper(selPart)
	if strings.Contains(selUpper, "APPROX_COUNT_DISTINCT(") || strings.Contains(selUpper, "APPROX_QUANTILE(") {
		return b.execSelectHCS(target, selPart)
	}

	// 4. DML1 MVCC table scan / point lookup
	b.mu.RLock()
	tbl := b.tables[target]
	if tbl == nil {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeTableNotFound
	}
	if !snapSet {
		snapTx = b.txCounter
	}
	b.mu.RUnlock()

	if strings.Contains(selUpper, "COUNT(") || strings.Contains(selUpper, "SUM(") {
		return b.execSelectFilterSum(target, selPart, wherePart, snapTx)
	}
	return b.execSelectPoint(target, selPart, wherePart, snapTx)
}

func (b *SOTASQLBridge) execSelectHCS(tableName, selPart string) (*SOTASQLResult, error) {
	exprs := splitTopLevelComma(selPart)
	cols := make([]string, len(exprs))
	row := make([]any, len(exprs))
	allCache := true
	for i, expr := range exprs {
		e := strings.TrimSpace(expr)
		ue := strings.ToUpper(e)
		switch {
		case strings.HasPrefix(ue, "APPROX_COUNT_DISTINCT(") && strings.HasSuffix(e, ")"):
			col := strings.TrimSpace(e[len("APPROX_COUNT_DISTINCT(") : len(e)-1])
			d, _, _, cached, err := b.ApproxDistinctAndQuantile(tableName, col, 0.5)
			if err != nil {
				return nil, err
			}
			cols[i] = "approx_count_distinct"
			row[i] = d
			allCache = allCache && cached
		case strings.HasPrefix(ue, "APPROX_QUANTILE(") && strings.HasSuffix(e, ")"):
			inner := e[len("APPROX_QUANTILE(") : len(e)-1]
			parts := strings.Split(inner, ",")
			if len(parts) != 2 {
				return nil, fmt.Errorf("%w: APPROX_QUANTILE requires (col, q)", ErrSOTABridgeSyntax)
			}
			col := strings.TrimSpace(parts[0])
			q, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
			if err != nil {
				return nil, err
			}
			_, qv, ok, cached, err := b.ApproxDistinctAndQuantile(tableName, col, q)
			if err != nil {
				return nil, err
			}
			cols[i] = "approx_quantile"
			if ok {
				row[i] = qv
			}
			allCache = allCache && cached
		default:
			return nil, fmt.Errorf("%w: unsupported sketch expression %s", ErrSOTABridgeSyntax, e)
		}
	}
	return &SOTASQLResult{
		Columns:    cols,
		Rows:       [][]any{row},
		UsedEngine: "hcs1",
		FromCache:  allCache,
	}, nil
}

func splitTopLevelComma(s string) []string {
	var out []string
	depth := 0
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	out = append(out, s[start:])
	return out
}

func (b *SOTASQLBridge) execSelectFilterSum(tableName, selPart, wherePart string, snapTx uint64) (*SOTASQLResult, error) {
	b.mu.RLock()
	tbl := b.tables[tableName]
	if tbl == nil {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeTableNotFound
	}
	sumColIdx := 0
	cols := splitTopLevelComma(selPart)
	outNames := make([]string, len(cols))
	for i, c := range cols {
		tc := strings.TrimSpace(c)
		uc := strings.ToUpper(tc)
		if strings.HasPrefix(uc, "SUM(") && strings.HasSuffix(uc, ")") {
			cn := strings.ToLower(strings.TrimSpace(tc[strings.IndexByte(tc, '(')+1 : len(tc)-1]))
			idx, ok := tbl.colIndex[cn]
			if !ok {
				b.mu.RUnlock()
				return nil, ErrSOTABridgeColNotFound
			}
			sumColIdx = idx
			outNames[i] = "sum"
		} else {
			outNames[i] = "count"
		}
	}
	filterColIdx := 0
	lo := int64(-1 << 62)
	hi := int64(1<<62 - 1)
	if wherePart != "" {
		upW := strings.ToUpper(wherePart)
		idx := strings.Index(upW, " BETWEEN ")
		if idx <= 0 {
			b.mu.RUnlock()
			return nil, ErrSOTABridgeSyntax
		}
		fn := strings.ToLower(strings.TrimSpace(wherePart[:idx]))
		var ok bool
		filterColIdx, ok = tbl.colIndex[fn]
		if !ok {
			b.mu.RUnlock()
			return nil, ErrSOTABridgeColNotFound
		}
		rng := strings.TrimSpace(wherePart[idx+len(" BETWEEN "):])
		andIdx := strings.Index(strings.ToUpper(rng), " AND ")
		if andIdx <= 0 {
			b.mu.RUnlock()
			return nil, ErrSOTABridgeSyntax
		}
		var err error
		lo, err = strconv.ParseInt(strings.TrimSpace(rng[:andIdx]), 10, 64)
		if err != nil {
			b.mu.RUnlock()
			return nil, err
		}
		hi, err = strconv.ParseInt(strings.TrimSpace(rng[andIdx+5:]), 10, 64)
		if err != nil {
			b.mu.RUnlock()
			return nil, err
		}
	}
	b.mu.RUnlock()

	cnt, sum, ok := b.FilterSumMVCC(tableName, filterColIdx, lo, hi, sumColIdx, snapTx)
	if !ok {
		return nil, ErrSOTABridgeTableNotFound
	}
	row := make([]any, len(outNames))
	for i, n := range outNames {
		if n == "sum" {
			row[i] = sum
		} else {
			row[i] = cnt
		}
	}
	return &SOTASQLResult{
		Columns:    outNames,
		Rows:       [][]any{row},
		SnapshotTx: snapTx,
		UsedEngine: "dml1",
	}, nil
}

func (b *SOTASQLBridge) execSelectPoint(tableName, selPart, wherePart string, snapTx uint64) (*SOTASQLResult, error) {
	eqIdx := strings.IndexByte(wherePart, '=')
	if eqIdx <= 0 {
		return nil, ErrSOTABridgeSyntax
	}
	pk, err := strconv.ParseInt(strings.TrimSpace(wherePart[eqIdx+1:]), 10, 64)
	if err != nil {
		return nil, err
	}
	colName := strings.ToLower(strings.TrimSpace(selPart))
	b.mu.RLock()
	tbl := b.tables[tableName]
	if tbl == nil {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeTableNotFound
	}
	colIdx, ok := tbl.colIndex[colName]
	if !ok {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeColNotFound
	}
	b.mu.RUnlock()

	alive, val, valid, found := b.GetInt64MVCC(tableName, pk, colIdx, snapTx)
	if !found || !alive {
		return &SOTASQLResult{
			Columns:    []string{colName},
			SnapshotTx: snapTx,
			UsedEngine: "dml1",
		}, nil
	}
	var cell any
	if valid {
		cell = val
	}
	return &SOTASQLResult{
		Columns:    []string{colName},
		Rows:       [][]any{{cell}},
		SnapshotTx: snapTx,
		UsedEngine: "dml1",
	}, nil
}
