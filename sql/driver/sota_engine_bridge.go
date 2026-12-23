package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// SOTAEngineSQLOptions configures OpenSOTAEngineSQL.
type SOTAEngineSQLOptions struct {
	Dir          string
	TableName    string // defaults to "rows"
	Schema       storeio.VPK1Schema
	SyncMode     durable.SOTASyncMode
	MaxLeafRows  int
	WALBufBytes  int
	WALRingBytes int
	WALMaxSlots  int
}

// SOTATableBridge exposes zero-JSON typed operations directly over a live
// durable.SOTAEngine (VJW2 binary WAL + InMemColumnarTable hot tier + VPK1
// immutable binary leaves) alongside the database/sql connector.
type SOTATableBridge struct {
	dir       string
	tableName string
	tableLC   string
	schema    storeio.VPK1Schema
	colByLC   map[string]int
	pkName    string
	engine    *durable.SOTAEngine

	mu        sync.RWMutex
	closed    bool
	minPK     int64
	maxPK     int64
	hasBounds bool
	// Lazy PK list used only for sparse/non-PK range scans (never slows writes).
	rangePKs   []int64
	rangeValid bool
}

// OpenSOTAEngineSQL opens or crash-recovers a durable.SOTAEngine and returns a
// database/sql handle wired directly to it (zero JSON on all paths).
func OpenSOTAEngineSQL(opts SOTAEngineSQLOptions) (*stdsql.DB, *SOTATableBridge, error) {
	eng, err := durable.OpenSOTAEngine(durable.SOTAEngineOptions{
		Dir:          opts.Dir,
		Schema:       opts.Schema,
		SyncMode:     opts.SyncMode,
		MaxLeafRows:  opts.MaxLeafRows,
		WALBufBytes:  opts.WALBufBytes,
		WALRingBytes: opts.WALRingBytes,
		WALMaxSlots:  opts.WALMaxSlots,
	})
	if err != nil {
		return nil, nil, err
	}
	name := strings.TrimSpace(opts.TableName)
	if name == "" {
		name = "rows"
	}
	cols := make([]storeio.VPK1ColSchema, len(opts.Schema.Cols))
	copy(cols, opts.Schema.Cols)
	schema := storeio.VPK1Schema{Cols: cols}
	colByLC := make(map[string]int, len(cols))
	for i, c := range cols {
		colByLC[strings.ToLower(c.Name)] = i
	}
	br := &SOTATableBridge{
		dir:       opts.Dir,
		tableName: name,
		tableLC:   strings.ToLower(name),
		schema:    schema,
		colByLC:   colByLC,
		pkName:    cols[0].Name,
		engine:    eng,
	}
	return stdsql.OpenDB(&sotaBridgeConnector{bridge: br}), br, nil
}

// Engine returns the underlying durable.SOTAEngine.
func (b *SOTATableBridge) Engine() *durable.SOTAEngine { return b.engine }

// TableName returns the registered fixed-schema table name.
func (b *SOTATableBridge) TableName() string { return b.tableName }

// Schema returns a copy of the fixed VPK1 schema.
func (b *SOTATableBridge) Schema() storeio.VPK1Schema { return b.schema }

// Insert writes a typed row through VJW2 WAL into the hot columnar tier.
func (b *SOTATableBridge) Insert(row *durable.SOTARow) (uint64, error) {
	if row == nil || !row.Valid[0] {
		return 0, errors.New("driver: sota bridge requires non-null int64 PK in col 0")
	}
	lsn, err := b.engine.Put(row)
	if err != nil {
		return 0, err
	}
	b.notePK(row.Ints[0])
	return lsn, nil
}

// Update replaces an existing row by PK (returns found=false if absent).
func (b *SOTATableBridge) Update(row *durable.SOTARow) (uint64, bool, error) {
	if row == nil || !row.Valid[0] {
		return 0, false, errors.New("driver: sota bridge requires non-null int64 PK in col 0")
	}
	if _, ok := b.engine.GetInt64(row.Ints[0], 0); !ok {
		return 0, false, nil
	}
	lsn, err := b.engine.Put(row)
	if err != nil {
		return 0, false, err
	}
	b.notePK(row.Ints[0])
	return lsn, true, nil
}

// Delete removes pk via a binary VJW2OpDelete record.
func (b *SOTATableBridge) Delete(pk int64) (uint64, error) {
	lsn, err := b.engine.Delete(pk)
	if err != nil {
		return 0, err
	}
	b.invalidateRange()
	return lsn, nil
}

// GetInt64 returns the int64 value of col for pk with 0 B/op, 0 allocs/op warm.
func (b *SOTATableBridge) GetInt64(pk int64, col int) (int64, bool) {
	return b.engine.GetInt64(pk, col)
}

// GetRowInto populates dst with all typed columns for pk with 0 B/op, 0 allocs/op warm.
func (b *SOTATableBridge) GetRowInto(pk int64, dst *durable.SOTARow) bool {
	return b.engine.GetRowInto(pk, dst)
}

// FilterSumInt64 executes COUNT and SUM(sumCol) where filterCol is in [lo, hi]
// directly over columnar stripes with 0 B/op, 0 allocs/op warm.
func (b *SOTATableBridge) FilterSumInt64(filterCol int, lo, hi int64, sumCol int) (count, sum int64) {
	return b.engine.FilterSumInt64(filterCol, lo, hi, sumCol)
}

// RangeScanInt64 appends matching live primary keys whose filterCol lies in
// [lo, hi] into dst (0 B/op, 0 allocs/op warm when dst has capacity and the
// range index is warm).
func (b *SOTATableBridge) RangeScanInt64(filterCol int, lo, hi int64, dst []int64) []int64 {
	if lo > hi || filterCol < 0 || filterCol >= len(b.schema.Cols) || b.schema.Cols[filterCol].Kind != storeio.VPK1Int64 {
		return dst
	}
	// Fast direct PK range probe when range is bounded and compact.
	if filterCol == 0 && hi-lo >= 0 && hi-lo <= 65536 {
		for pk := lo; pk <= hi; pk++ {
			if _, ok := b.engine.GetInt64(pk, 0); ok {
				dst = append(dst, pk)
			}
		}
		return dst
	}
	pks := b.ensureRangePKs()
	if filterCol == 0 {
		start := sortSearchI64(pks, lo)
		for i := start; i < len(pks) && pks[i] <= hi; i++ {
			if _, ok := b.engine.GetInt64(pks[i], 0); ok {
				dst = append(dst, pks[i])
			}
		}
		return dst
	}
	for _, pk := range pks {
		if v, ok := b.engine.GetInt64(pk, filterCol); ok && v >= lo && v <= hi {
			dst = append(dst, pk)
		}
	}
	return dst
}

// RangeScanRowsInto visits every live row where filterCol lies in [lo, hi]
// using caller-owned scratch (0 B/op, 0 allocs/op warm). Stops when fn returns
// false or limit (>0) rows have been visited.
func (b *SOTATableBridge) RangeScanRowsInto(
	filterCol int,
	lo, hi int64,
	limit int,
	fn func(row *durable.SOTARow) bool,
	scratch *durable.SOTARow,
) int {
	if lo > hi || fn == nil || filterCol < 0 || filterCol >= len(b.schema.Cols) || b.schema.Cols[filterCol].Kind != storeio.VPK1Int64 {
		return 0
	}
	if scratch == nil {
		scratch = &durable.SOTARow{}
	}
	visited := 0
	if filterCol == 0 && hi-lo >= 0 && hi-lo <= 65536 {
		for pk := lo; pk <= hi; pk++ {
			if !b.engine.GetRowInto(pk, scratch) {
				continue
			}
			visited++
			if !fn(scratch) || (limit > 0 && visited >= limit) {
				break
			}
		}
		return visited
	}
	pks := b.ensureRangePKs()
	start := 0
	if filterCol == 0 {
		start = sortSearchI64(pks, lo)
	}
	for i := start; i < len(pks); i++ {
		pk := pks[i]
		if filterCol == 0 && pk > hi {
			break
		}
		if filterCol != 0 {
			v, ok := b.engine.GetInt64(pk, filterCol)
			if !ok || v < lo || v > hi {
				continue
			}
		}
		if !b.engine.GetRowInto(pk, scratch) {
			continue
		}
		visited++
		if !fn(scratch) || (limit > 0 && visited >= limit) {
			break
		}
	}
	return visited
}

func sortSearchI64(a []int64, target int64) int {
	lo, hi := 0, len(a)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if a[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// Checkpoint flushes live rows to immutable CRC32C-checked VPK1 leaves, updates
// MANIFEST.sota atomically, and truncates wal.vjw2.
func (b *SOTATableBridge) Checkpoint() error {
	if err := b.engine.Checkpoint(); err != nil {
		return err
	}
	b.invalidateRange()
	return nil
}

// Flush drains buffered WAL frames to disk and fsyncs.
func (b *SOTATableBridge) Flush() error { return b.engine.Flush() }

// PublishHot rebuilds the wait-free InMemColumnarTable hot snapshot.
func (b *SOTATableBridge) PublishHot() error { return b.engine.PublishHot() }

// Stats returns live engine row/disk/WAL metrics.
func (b *SOTATableBridge) Stats() durable.SOTAEngineStats { return b.engine.Stats() }

// Close closes the underlying SOTAEngine. Idempotent.
func (b *SOTATableBridge) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.mu.Unlock()
	return b.engine.Close()
}

func (b *SOTATableBridge) notePK(pk int64) {
	b.mu.Lock()
	if !b.hasBounds {
		b.minPK, b.maxPK = pk, pk
		b.hasBounds = true
	} else {
		if pk < b.minPK {
			b.minPK = pk
		}
		if pk > b.maxPK {
			b.maxPK = pk
		}
	}
	b.rangeValid = false
	b.mu.Unlock()
}

func (b *SOTATableBridge) invalidateRange() {
	b.mu.Lock()
	b.rangeValid = false
	b.mu.Unlock()
}

// ensureRangePKs lazily collects all live PKs sorted ascending from on-disk
// VPK1 leaves + post-checkpoint VJW2 WAL frames. Zero overhead on write/point paths.
func (b *SOTATableBridge) ensureRangePKs() []int64 {
	b.mu.RLock()
	if b.rangeValid {
		pks := b.rangePKs
		b.mu.RUnlock()
		return pks
	}
	b.mu.RUnlock()

	// Ensure any buffered WAL bytes are flushed before scanning disk files.
	_ = b.engine.Flush()

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rangeValid {
		return b.rangePKs
	}

	seen := make(map[int64]bool)
	schemaHash := b.schema.Hash()
	var view storeio.VPK1View

	entries, err := os.ReadDir(b.dir)
	if err == nil {
		for _, ent := range entries {
			name := ent.Name()
			if !strings.HasPrefix(name, "leaf-") || !strings.HasSuffix(name, ".vpk1") {
				continue
			}
			raw, rerr := os.ReadFile(filepath.Join(b.dir, name))
			if rerr != nil {
				continue
			}
			if verr := storeio.OpenVPK1Into(raw, schemaHash, &view); verr != nil {
				continue
			}
			for r := range view.Rows() {
				if pk, ok := view.GetInt64(0, r); ok {
					seen[pk] = true
				}
			}
		}
	}

	walPath := filepath.Join(b.dir, "wal.vjw2")
	if rawWAL, rerr := os.ReadFile(walPath); rerr == nil {
		ckptLSN := b.engine.Stats().CheckpointLSN
		_, _, _ = storeio.ScanVJW2Stream(rawWAL, func(rec storeio.VJW2Record) error {
			if rec.LSN <= ckptLSN {
				return nil
			}
			if len(rec.Key) != 8 {
				return nil
			}
			pk := int64(binary.LittleEndian.Uint64(rec.Key))
			switch rec.Op {
			case storeio.VJW2OpPut:
				seen[pk] = true
			case storeio.VJW2OpDelete:
				delete(seen, pk)
			}
			return nil
		})
	}

	out := b.rangePKs[:0]
	for pk := range seen {
		if _, ok := b.engine.GetInt64(pk, 0); ok {
			out = append(out, pk)
		}
	}
	slices.Sort(out)
	b.rangePKs = out
	b.rangeValid = true
	return out
}

// --- database/sql/driver adapter ---------------------------------------------

type sotaBridgeConnector struct {
	bridge *SOTATableBridge
}

func (c *sotaBridgeConnector) Connect(context.Context) (sqldriver.Conn, error) {
	return &sotaBridgeConn{bridge: c.bridge}, nil
}

func (c *sotaBridgeConnector) Driver() sqldriver.Driver { return sotaBridgeDriver{} }

func (c *sotaBridgeConnector) Close() error { return c.bridge.Close() }

type sotaBridgeDriver struct{}

func (sotaBridgeDriver) Open(string) (sqldriver.Conn, error) {
	return nil, errors.New("driver: use OpenSOTAEngineSQL")
}

type sotaBridgeConn struct {
	bridge *SOTATableBridge
}

var (
	_ sqldriver.Conn               = (*sotaBridgeConn)(nil)
	_ sqldriver.ConnPrepareContext = (*sotaBridgeConn)(nil)
	_ sqldriver.ExecerContext      = (*sotaBridgeConn)(nil)
	_ sqldriver.QueryerContext     = (*sotaBridgeConn)(nil)
)

func (c *sotaBridgeConn) Prepare(query string) (sqldriver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *sotaBridgeConn) PrepareContext(_ context.Context, query string) (sqldriver.Stmt, error) {
	plan, err := c.bridge.compileSQL(query)
	if err != nil {
		return nil, err
	}
	return &sotaBridgeStmt{
		bridge: c.bridge,
		plan:   plan,
		valBuf: make([]sqldriver.Value, max(2, len(c.bridge.schema.Cols))),
	}, nil
}

func (c *sotaBridgeConn) Close() error { return nil }
func (c *sotaBridgeConn) Begin() (sqldriver.Tx, error) {
	return nil, errors.New("driver: transactions are not supported by SOTATableBridge")
}

func (c *sotaBridgeConn) ExecContext(_ context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	plan, err := c.bridge.compileSQL(query)
	if err != nil {
		return nil, err
	}
	return c.bridge.execPlan(&plan, args, nil)
}

func (c *sotaBridgeConn) QueryContext(_ context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	plan, err := c.bridge.compileSQL(query)
	if err != nil {
		return nil, err
	}
	return c.bridge.queryPlan(&plan, args, nil, nil)
}

type sotaSQLOp uint8

const (
	sotaSQLCheckpoint sotaSQLOp = iota + 1
	sotaSQLFlush
	sotaSQLPublishHot
	sotaSQLInsert
	sotaSQLUpdate
	sotaSQLDelete
	sotaSQLSelectPK
	sotaSQLSelectRange
	sotaSQLSelectAgg
)

type sotaSQLPlan struct {
	op         sotaSQLOp
	rawStmt    *sqlast.Statement
	paramOrder []int
	colNames   []string
	projCols   []int
	pkLit      int64
	pkParam    int
	filterCol  int
	sumCol     int
	wantCount  bool
	wantSum    bool
	hasWhere   bool
	loLit      int64
	hiLit      int64
	loParam    int
	hiParam    int
	limitLit   int
	limitParam int
}

type sotaBridgeStmt struct {
	bridge *SOTATableBridge
	plan   sotaSQLPlan
	rowBuf durable.SOTARow
	valBuf []sqldriver.Value
	single sotaSingleRows
}

func (s *sotaBridgeStmt) Close() error  { return nil }
func (s *sotaBridgeStmt) NumInput() int { return -1 }

func (s *sotaBridgeStmt) Exec(args []sqldriver.Value) (sqldriver.Result, error) {
	nvs := make([]sqldriver.NamedValue, len(args))
	for i, v := range args {
		nvs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.bridge.execPlan(&s.plan, nvs, &s.rowBuf)
}

func (s *sotaBridgeStmt) ExecContext(_ context.Context, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	return s.bridge.execPlan(&s.plan, args, &s.rowBuf)
}

func (s *sotaBridgeStmt) Query(args []sqldriver.Value) (sqldriver.Rows, error) {
	nvs := make([]sqldriver.NamedValue, len(args))
	for i, v := range args {
		nvs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.bridge.queryPlan(&s.plan, nvs, &s.rowBuf, s)
}

func (s *sotaBridgeStmt) QueryContext(_ context.Context, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	return s.bridge.queryPlan(&s.plan, args, &s.rowBuf, s)
}

func (b *SOTATableBridge) compileSQL(rawQuery string) (sotaSQLPlan, error) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rawQuery), ";"))
	upper := strings.ToUpper(trimmed)
	switch upper {
	case "CHECKPOINT":
		return sotaSQLPlan{op: sotaSQLCheckpoint}, nil
	case "FLUSH":
		return sotaSQLPlan{op: sotaSQLFlush}, nil
	case "PUBLISH HOT":
		return sotaSQLPlan{op: sotaSQLPublishHot}, nil
	}

	norm := trimmed
	var paramOrder []int
	if rw, order, _, err := rewriteDriverNumberedParameters(trimmed); err == nil && len(order) > 0 {
		norm = rw
		paramOrder = order
	}
	stmt, err := sqlast.ParseStatement(norm)
	if err != nil {
		return sotaSQLPlan{}, fmt.Errorf("driver: sota sql parse error: %w", err)
	}

	switch stmt.Kind {
	case sqlast.KindInsert:
		if stmt.Insert == nil || strings.ToLower(stmt.Insert.Table) != b.tableLC {
			return sotaSQLPlan{}, fmt.Errorf("driver: unknown sota table in INSERT")
		}
		return sotaSQLPlan{op: sotaSQLInsert, rawStmt: stmt, paramOrder: paramOrder}, nil

	case sqlast.KindUpdate:
		if stmt.Update == nil || strings.ToLower(stmt.Update.Table) != b.tableLC {
			return sotaSQLPlan{}, fmt.Errorf("driver: unknown sota table in UPDATE")
		}
		return sotaSQLPlan{op: sotaSQLUpdate, rawStmt: stmt, paramOrder: paramOrder}, nil

	case sqlast.KindDelete:
		if stmt.Delete == nil || strings.ToLower(stmt.Delete.Table) != b.tableLC {
			return sotaSQLPlan{}, fmt.Errorf("driver: unknown sota table in DELETE")
		}
		return sotaSQLPlan{op: sotaSQLDelete, rawStmt: stmt, paramOrder: paramOrder}, nil

	case sqlast.KindSelect:
		return b.compileSelect(stmt, paramOrder)

	default:
		return sotaSQLPlan{}, fmt.Errorf("driver: unsupported sota SQL statement kind")
	}
}

func (b *SOTATableBridge) compileSelect(stmt *sqlast.Statement, paramOrder []int) (sotaSQLPlan, error) {
	sel := stmt.Select
	if sel == nil || len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || strings.ToLower(sel.From[0].Name) != b.tableLC {
		return sotaSQLPlan{}, errors.New("driver: unsupported sota SELECT target")
	}
	if len(sel.GroupBy) != 0 || sel.Having != nil || sel.Distinct || sel.Set != nil {
		return sotaSQLPlan{}, errors.New("driver: unsupported sota SELECT clause")
	}

	// Aggregate query: SELECT [COUNT(*),] [SUM(col)] FROM tbl [WHERE col BETWEEN lo AND hi]
	if selHasAggregate(sel) {
		p := sotaSQLPlan{
			op:         sotaSQLSelectAgg,
			paramOrder: paramOrder,
			filterCol:  0,
			sumCol:     0,
			loParam:    -1,
			hiParam:    -1,
			limitParam: -1,
		}
		names := make([]string, len(sel.Columns))
		for i, c := range sel.Columns {
			switch c.Agg {
			case sqlast.AggCount:
				if c.Path != nil || c.AggDistinct || c.AggFilter != nil {
					return sotaSQLPlan{}, errors.New("driver: sota bridge supports COUNT(*)")
				}
				p.wantCount = true
				names[i] = aggName(c, "count")
			case sqlast.AggSum:
				cn, ok := pathSingleName(c.Path)
				if !ok {
					return sotaSQLPlan{}, errors.New("driver: invalid SUM column")
				}
				ci, ok := b.colByLC[strings.ToLower(cn)]
				if !ok || b.schema.Cols[ci].Kind != storeio.VPK1Int64 {
					return sotaSQLPlan{}, errors.New("driver: SUM requires int64 column")
				}
				p.wantSum = true
				p.sumCol = ci
				names[i] = aggName(c, "sum")
			default:
				return sotaSQLPlan{}, errors.New("driver: sota bridge supports COUNT(*) and SUM(col)")
			}
		}
		p.colNames = names
		if sel.Where != nil {
			col, loLit, loP, hiLit, hiP, ok := parseRangeInt64Template(sel.Where)
			if !ok {
				return sotaSQLPlan{}, errors.New("driver: sota aggregate WHERE requires int64 range")
			}
			fci, ok := b.colByLC[strings.ToLower(col)]
			if !ok || b.schema.Cols[fci].Kind != storeio.VPK1Int64 {
				return sotaSQLPlan{}, errors.New("driver: sota aggregate WHERE column must be int64")
			}
			p.hasWhere = true
			p.filterCol = fci
			p.loLit, p.loParam = loLit, loP
			p.hiLit, p.hiParam = hiLit, hiP
		} else {
			p.hasWhere = false
			p.loLit = math.MinInt64
			p.hiLit = math.MaxInt64
		}
		return p, nil
	}

	projCols, colNames, ok := b.resolveProjection(sel.Columns)
	if !ok {
		return sotaSQLPlan{}, errors.New("driver: invalid sota SELECT projection")
	}

	// Point PK SELECT: WHERE pk = <lit|$1>
	if sel.Where != nil {
		if col, pkLit, pkP, ok := parseEqInt64Template(sel.Where); ok {
			if ci, exists := b.colByLC[strings.ToLower(col)]; exists && ci == 0 {
				return sotaSQLPlan{
					op:         sotaSQLSelectPK,
					paramOrder: paramOrder,
					projCols:   projCols,
					colNames:   colNames,
					pkLit:      pkLit,
					pkParam:    pkP,
					loParam:    -1,
					hiParam:    -1,
					limitParam: -1,
				}, nil
			}
		}
	}

	// Range SELECT: WHERE col BETWEEN lo AND hi (or >= AND <=) [LIMIT N]
	if sel.Where != nil {
		col, loLit, loP, hiLit, hiP, ok := parseRangeInt64Template(sel.Where)
		if !ok {
			return sotaSQLPlan{}, errors.New("driver: sota SELECT WHERE requires PK equality or int64 range")
		}
		fci, exists := b.colByLC[strings.ToLower(col)]
		if !exists || b.schema.Cols[fci].Kind != storeio.VPK1Int64 {
			return sotaSQLPlan{}, errors.New("driver: sota range column must be int64")
		}
		limLit, limP := 0, -1
		if sel.Limit != nil {
			switch sel.Limit.Kind {
			case sqlast.OperandNumber:
				v, err := strconv.Atoi(sel.Limit.Text)
				if err != nil || v < 0 {
					return sotaSQLPlan{}, errors.New("driver: invalid LIMIT")
				}
				limLit = v
			case sqlast.OperandParam:
				limP = sel.Limit.Ordinal
			default:
				return sotaSQLPlan{}, errors.New("driver: unsupported LIMIT operand")
			}
		}
		return sotaSQLPlan{
			op:         sotaSQLSelectRange,
			paramOrder: paramOrder,
			projCols:   projCols,
			colNames:   colNames,
			filterCol:  fci,
			hasWhere:   true,
			loLit:      loLit,
			hiLit:      hiLit,
			loParam:    loP,
			hiParam:    hiP,
			limitLit:   limLit,
			limitParam: limP,
		}, nil
	}

	return sotaSQLPlan{}, errors.New("driver: sota SELECT requires WHERE clause or aggregate")
}

func aggName(c sqlast.ResultColumn, def string) string {
	if c.Alias != "" {
		return c.Alias
	}
	return def
}

func (b *SOTATableBridge) resolveProjection(cols []sqlast.ResultColumn) ([]int, []string, bool) {
	if len(cols) == 1 && cols[0].Path != nil && len(cols[0].Path.Segments) == 0 {
		idxs := make([]int, len(b.schema.Cols))
		names := make([]string, len(b.schema.Cols))
		for i, c := range b.schema.Cols {
			idxs[i] = i
			names[i] = c.Name
		}
		return idxs, names, true
	}
	idxs := make([]int, len(cols))
	names := make([]string, len(cols))
	for i, c := range cols {
		name, ok := pathSingleName(c.Path)
		if !ok {
			return nil, nil, false
		}
		ci, exists := b.colByLC[strings.ToLower(name)]
		if !exists {
			return nil, nil, false
		}
		idxs[i] = ci
		if c.Alias != "" {
			names[i] = c.Alias
		} else {
			names[i] = b.schema.Cols[ci].Name
		}
	}
	return idxs, names, true
}

func mapBridgeArgs(args []sqldriver.NamedValue, order []int) []sqldriver.NamedValue {
	if len(order) == 0 {
		return args
	}
	out := make([]sqldriver.NamedValue, len(order))
	for i, pNum := range order {
		src := pNum - 1
		if src >= 0 && src < len(args) {
			out[i] = args[src]
		}
	}
	return out
}

func (b *SOTATableBridge) execPlan(plan *sotaSQLPlan, rawArgs []sqldriver.NamedValue, rowBuf *durable.SOTARow) (sqldriver.Result, error) {
	switch plan.op {
	case sotaSQLCheckpoint:
		return sqldriver.RowsAffected(0), b.Checkpoint()
	case sotaSQLFlush:
		return sqldriver.RowsAffected(0), b.Flush()
	case sotaSQLPublishHot:
		return sqldriver.RowsAffected(0), b.PublishHot()
	}

	args := mapBridgeArgs(rawArgs, plan.paramOrder)
	if rowBuf == nil {
		rowBuf = &durable.SOTARow{}
	}

	switch plan.op {
	case sotaSQLInsert:
		ins := plan.rawStmt.Insert
		colIdx := make([]int, len(ins.Columns))
		for i, p := range ins.Columns {
			cn, ok := pathSingleName(p)
			if !ok {
				return nil, errors.New("driver: invalid INSERT column")
			}
			ci, exists := b.colByLC[strings.ToLower(cn)]
			if !exists {
				return nil, fmt.Errorf("driver: unknown column %q", cn)
			}
			colIdx[i] = ci
		}
		var affected int64
		for _, ir := range ins.Rows {
			if len(ir.Values) != len(colIdx) {
				return nil, errors.New("driver: INSERT value count mismatch")
			}
			rowBuf.Reset()
			for vi, op := range ir.Values {
				ci := colIdx[vi]
				if err := setSOTARowFromOperand(rowBuf, ci, b.schema.Cols[ci].Kind, op, args); err != nil {
					return nil, err
				}
			}
			if _, err := b.Insert(rowBuf); err != nil {
				return nil, err
			}
			affected++
		}
		return sqldriver.RowsAffected(affected), nil

	case sotaSQLUpdate:
		upd := plan.rawStmt.Update
		if upd.Filter == nil || upd.Filter.Where == nil {
			return nil, errors.New("driver: sota UPDATE requires WHERE pk = val")
		}
		col, lo, hi, ok := parseSimpleRangePredicate(upd.Filter.Where, args)
		if !ok || lo != hi || strings.ToLower(col) != strings.ToLower(b.pkName) {
			return nil, errors.New("driver: sota UPDATE requires WHERE pk = val")
		}
		if !b.engine.GetRowInto(lo, rowBuf) {
			return sqldriver.RowsAffected(0), nil
		}
		for _, a := range upd.Assignments {
			ci, exists := b.colByLC[strings.ToLower(a.Column)]
			if !exists {
				return nil, fmt.Errorf("driver: unknown column %q", a.Column)
			}
			if ci == 0 {
				return nil, errors.New("driver: cannot update primary key column")
			}
			if err := setSOTARowFromOperand(rowBuf, ci, b.schema.Cols[ci].Kind, a.Value, args); err != nil {
				return nil, err
			}
		}
		if _, err := b.engine.Put(rowBuf); err != nil {
			return nil, err
		}
		return sqldriver.RowsAffected(1), nil

	case sotaSQLDelete:
		del := plan.rawStmt.Delete
		if del.All || del.Filter == nil || del.Filter.Where == nil {
			return nil, errors.New("driver: sota DELETE requires WHERE pk = val")
		}
		col, lo, hi, ok := parseSimpleRangePredicate(del.Filter.Where, args)
		if !ok || lo != hi || strings.ToLower(col) != strings.ToLower(b.pkName) {
			return nil, errors.New("driver: sota DELETE requires WHERE pk = val")
		}
		if _, exists := b.engine.GetInt64(lo, 0); !exists {
			return sqldriver.RowsAffected(0), nil
		}
		if _, err := b.Delete(lo); err != nil {
			return nil, err
		}
		return sqldriver.RowsAffected(1), nil
	}
	return nil, errors.New("driver: statement cannot be executed with Exec")
}

func setSOTARowFromOperand(row *durable.SOTARow, col int, kind storeio.VPK1ColKind, op sqlast.Operand, args []sqldriver.NamedValue) error {
	if op.Kind == sqlast.OperandNull {
		row.Valid[col] = false
		return nil
	}
	switch kind {
	case storeio.VPK1Int64:
		v, isNull, ok := evalInt64Operand(op, args)
		if !ok {
			return fmt.Errorf("driver: expected int64 for column %d", col)
		}
		if isNull {
			row.Valid[col] = false
			return nil
		}
		row.SetInt64(col, v)
		return nil
	case storeio.VPK1Float64:
		switch op.Kind {
		case sqlast.OperandNumber:
			v, err := strconv.ParseFloat(op.Text, 64)
			if err != nil {
				return err
			}
			row.SetFloat64(col, v)
			return nil
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return errors.New("driver: missing float64 parameter")
			}
			if args[op.Ordinal].Value == nil {
				row.Valid[col] = false
				return nil
			}
			switch v := args[op.Ordinal].Value.(type) {
			case float64:
				row.SetFloat64(col, v)
				return nil
			case float32:
				row.SetFloat64(col, float64(v))
				return nil
			case int64:
				row.SetFloat64(col, float64(v))
				return nil
			case int:
				row.SetFloat64(col, float64(v))
				return nil
			}
		}
		return fmt.Errorf("driver: expected float64 for column %d", col)
	case storeio.VPK1Bool:
		switch op.Kind {
		case sqlast.OperandBool:
			row.SetBool(col, op.Bool)
			return nil
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return errors.New("driver: missing bool parameter")
			}
			if args[op.Ordinal].Value == nil {
				row.Valid[col] = false
				return nil
			}
			if bv, ok := args[op.Ordinal].Value.(bool); ok {
				row.SetBool(col, bv)
				return nil
			}
		}
		return fmt.Errorf("driver: expected bool for column %d", col)
	case storeio.VPK1String:
		s, isNull, ok := evalStringOperand(op, args)
		if !ok {
			return fmt.Errorf("driver: expected string for column %d", col)
		}
		if isNull {
			row.Valid[col] = false
			return nil
		}
		row.SetString(col, []byte(s))
		return nil
	default:
		return fmt.Errorf("driver: unsupported column kind %d", kind)
	}
}

func resolveArgOrLit(args []sqldriver.NamedValue, lit int64, param int) (int64, error) {
	if param < 0 {
		return lit, nil
	}
	v, ok := argAsInt64(args, param)
	if !ok {
		return 0, errors.New("driver: invalid int64 query parameter")
	}
	return v, nil
}

func (b *SOTATableBridge) queryPlan(plan *sotaSQLPlan, rawArgs []sqldriver.NamedValue, rowBuf *durable.SOTARow, stmt *sotaBridgeStmt) (sqldriver.Rows, error) {
	args := mapBridgeArgs(rawArgs, plan.paramOrder)
	if rowBuf == nil {
		rowBuf = &durable.SOTARow{}
	}

	switch plan.op {
	case sotaSQLSelectPK:
		pk, err := resolveArgOrLit(args, plan.pkLit, plan.pkParam)
		if err != nil {
			return nil, err
		}
		if !b.engine.GetRowInto(pk, rowBuf) {
			return &sotaEmptyRows{cols: plan.colNames}, nil
		}
		var vals []sqldriver.Value
		if stmt != nil {
			vals = stmt.valBuf[:len(plan.projCols)]
		} else {
			vals = make([]sqldriver.Value, len(plan.projCols))
		}
		b.fillDriverValues(rowBuf, plan.projCols, vals)
		if stmt != nil {
			stmt.single = sotaSingleRows{cols: plan.colNames, vals: vals, done: false}
			return &stmt.single, nil
		}
		return &sotaSingleRows{cols: plan.colNames, vals: vals}, nil

	case sotaSQLSelectAgg:
		lo, err := resolveArgOrLit(args, plan.loLit, plan.loParam)
		if err != nil {
			return nil, err
		}
		hi, err := resolveArgOrLit(args, plan.hiLit, plan.hiParam)
		if err != nil {
			return nil, err
		}
		cnt, sum := b.engine.FilterSumInt64(plan.filterCol, lo, hi, plan.sumCol)
		var vals []sqldriver.Value
		if stmt != nil {
			vals = stmt.valBuf[:len(plan.colNames)]
		} else {
			vals = make([]sqldriver.Value, len(plan.colNames))
		}
		pos := 0
		if plan.wantCount {
			vals[pos] = cnt
			pos++
		}
		if plan.wantSum {
			if cnt == 0 {
				vals[pos] = nil
			} else {
				vals[pos] = sum
			}
		}
		if stmt != nil {
			stmt.single = sotaSingleRows{cols: plan.colNames, vals: vals, done: false}
			return &stmt.single, nil
		}
		return &sotaSingleRows{cols: plan.colNames, vals: vals}, nil

	case sotaSQLSelectRange:
		lo, err := resolveArgOrLit(args, plan.loLit, plan.loParam)
		if err != nil {
			return nil, err
		}
		hi, err := resolveArgOrLit(args, plan.hiLit, plan.hiParam)
		if err != nil {
			return nil, err
		}
		lim := plan.limitLit
		if plan.limitParam >= 0 {
			lv, err := resolveArgOrLit(args, 0, plan.limitParam)
			if err != nil || lv < 0 {
				return nil, errors.New("driver: invalid LIMIT parameter")
			}
			lim = int(lv)
		}
		var out [][]sqldriver.Value
		b.RangeScanRowsInto(plan.filterCol, lo, hi, lim, func(row *durable.SOTARow) bool {
			vals := make([]sqldriver.Value, len(plan.projCols))
			b.fillDriverValues(row, plan.projCols, vals)
			out = append(out, vals)
			return true
		}, rowBuf)
		return &sotaMultiRows{cols: plan.colNames, rows: out}, nil
	}
	return nil, errors.New("driver: statement cannot be executed with Query")
}

func (b *SOTATableBridge) fillDriverValues(row *durable.SOTARow, proj []int, dst []sqldriver.Value) {
	for i, c := range proj {
		if !row.Valid[c] {
			dst[i] = nil
			continue
		}
		switch b.schema.Cols[c].Kind {
		case storeio.VPK1Int64:
			dst[i] = row.Ints[c]
		case storeio.VPK1Float64:
			dst[i] = row.Floats[c]
		case storeio.VPK1Bool:
			dst[i] = row.Bools[c]
		case storeio.VPK1String:
			dst[i] = string(row.StringBytes(c))
		}
	}
}

type sotaEmptyRows struct {
	cols []string
}

func (r *sotaEmptyRows) Columns() []string            { return r.cols }
func (r *sotaEmptyRows) Close() error                 { return nil }
func (r *sotaEmptyRows) Next([]sqldriver.Value) error { return io.EOF }

type sotaSingleRows struct {
	cols []string
	vals []sqldriver.Value
	done bool
}

func (r *sotaSingleRows) Columns() []string { return r.cols }
func (r *sotaSingleRows) Close() error      { return nil }
func (r *sotaSingleRows) Next(dest []sqldriver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.vals)
	return nil
}

type sotaMultiRows struct {
	cols []string
	rows [][]sqldriver.Value
	pos  int
}

func (r *sotaMultiRows) Columns() []string { return r.cols }
func (r *sotaMultiRows) Close() error      { return nil }
func (r *sotaMultiRows) Next(dest []sqldriver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}
