//go:build !noext

package driver

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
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
	colIndex       bytemap.Table[uint32]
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
	tableIdx  bytemap.Table[uint32]
	tables    []*sotaVPKTable
	viewIdx   bytemap.Table[uint32]
	views     []*sotaIVMView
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
		dir: dir,
	}, nil
}

func (b *SOTASQLBridge) tableLocked(name string) *sotaVPKTable {
	idx, ok := b.tableIdx.GetString(name)
	if !ok {
		return nil
	}
	return b.tables[idx]
}

func (b *SOTASQLBridge) setTableLocked(name string, tbl *sotaVPKTable) {
	if idx, ok := b.tableIdx.GetString(name); ok {
		b.tables[idx] = tbl
		return
	}
	b.tableIdx.PutString(name, uint32(len(b.tables)))
	b.tables = append(b.tables, tbl)
}

func (b *SOTASQLBridge) viewLocked(name string) *sotaIVMView {
	idx, ok := b.viewIdx.GetString(name)
	if !ok {
		return nil
	}
	return b.views[idx]
}

func (b *SOTASQLBridge) setViewLocked(name string, v *sotaIVMView) {
	if idx, ok := b.viewIdx.GetString(name); ok {
		b.views[idx] = v
		return
	}
	b.viewIdx.PutString(name, uint32(len(b.views)))
	b.views = append(b.views, v)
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

func (t *sotaVPKTable) colIdx(name string) (int, bool) {
	idx, ok := t.colIndex.GetString(name)
	return int(idx), ok
}

// TableLeafCount returns the number of VPK1 leaves backing table name.
func (b *SOTASQLBridge) TableLeafCount(name string) int {
	b.mu.RLock()
	tbl := b.tableLocked(sota5ToLowerASCIIFast(name))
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
	tbl := b.tableLocked(sota5ToLowerASCIIFast(name))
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
	key := sota5ToLowerASCIIFast(strings.TrimSpace(name))
	if key == "" {
		return errors.New("sota-sql: empty table name")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrSOTABridgeClosed
	}
	if b.tableIdx.HasString(key) {
		return fmt.Errorf("sota-sql: table %q already exists", name)
	}
	b.setTableLocked(key, newSOTAVPKTable(key, schema, hasSortedIntPK))
	return nil
}

func newSOTAVPKTable(key string, schema storeio.VPK1Schema, hasSortedIntPK bool) *sotaVPKTable {
	colsCopy := make([]storeio.VPK1ColSchema, len(schema.Cols))
	copy(colsCopy, schema.Cols)
	s := storeio.VPK1Schema{Cols: colsCopy}
	var colIdx bytemap.Table[uint32]
	colIdx.Reserve(len(colsCopy))
	sketches := make([]sotaColSketchCache, len(colsCopy))
	for i, c := range colsCopy {
		colIdx.PutString(sota5ToLowerASCIIFast(c.Name), uint32(i))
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
	key := sota5ToLowerASCIIFast(strings.TrimSpace(tableName))
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrSOTABridgeClosed
	}
	tbl := b.tableLocked(key)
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
	rows, colCount := leaf.view.Rows(), leaf.view.ColCount()
	if rows < 0 || uint64(rows) > math.MaxUint32 || colCount < 0 || uint64(colCount) > math.MaxUint16 {
		return nil, errors.New("sota-sql: VPK1 leaf dimensions out of range")
	}
	patch, err := storeio.NewDML1PatchLog(uint32(rows), uint16(colCount), tbl.schemaHash)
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

// DML1 MVCC, or HCS1 sketch engines. Supports 1-based $1, $2, ... parameters.
func (b *SOTASQLBridge) ExecSOTASQL(sqlText string, args ...any) (*SOTASQLResult, error) {
	b.mu.RLock()
	closed := b.closed
	b.mu.RUnlock()
	if closed {
		return nil, ErrSOTABridgeClosed
	}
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

	target := sota5ToLowerASCIIFast(strings.TrimSpace(rest))

	// 2. DBSP IVM1 view
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeClosed
	}
	isView := b.viewIdx.HasString(target)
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
	tbl := b.tableLocked(target)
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

func resolveQualifiedCol(tbl *sotaVPKTable, raw string) (int, bool) {
	col := strings.TrimSpace(raw)
	if dot := strings.LastIndexByte(col, '.'); dot >= 0 {
		col = col[dot+1:]
	}
	return tbl.colIdx(sota5ToLowerASCIIFast(col))
}

// INSERT INTO <table> [(cols...)] VALUES (v1, v2, ...)
