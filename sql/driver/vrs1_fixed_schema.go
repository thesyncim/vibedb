package driver

import (
	"bytes"
	"cmp"
	"context"
	sqldriver "database/sql/driver"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// vrs1AutoBuildMinRows gates automatic VRS1 sidecar builds during live reads
// so tiny tables pay zero build overhead while real tables automatically get
// zero-JSON columnar point reads, range scans, predicates, aggregates, and
// top-K ordering.
const vrs1AutoBuildMinRows uint64 = 128

// copiesColumns reports whether queries may copy a table into memory. The
// column executor reads a table of documents without one.
func (c *conn) copiesColumns(meta *tableMeta) bool {
	return meta.Columnar || c.exec.Options.RowExecutor
}

const (
	vrs1MaxInList         = 64
	vrs1MaxInlinePreds    = 8
	vrs1LateMatLimitCap   = 128
	vrs1MaxExactFloatInt  = 1 << 53
	vrs1MaxGroupInitSlots = 16
	vrs1CellCacheMaxRows  = 16384
)

// compileTableVRS1Schema derives a TypedTupleSchema for an eligible fixed-schema
// SQL table. Tables with JSON/JSONB, OBJECT/ARRAY, NUMERIC/DECIMAL/MONEY,
// nested paths, or mixed union types cleanly return ok=false and continue on
// the standard JSON path.
func compileTableVRS1Schema(meta *tableMeta) (schema *durable.TypedTupleSchema, pkCol int, names []string, ok bool) {
	if meta == nil || !meta.tableCaps().Has(TableCapVRS1Eligible) {
		return nil, -1, nil, false
	}
	specs := make([]durable.TypedColumnSpec, 0, len(meta.Schema.Fields))
	names = make([]string, 0, len(meta.Schema.Fields))
	pkCol = -1
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if name == "" || strings.Contains(name, "/") || strings.Contains(name, "~") {
			return nil, -1, nil, false
		}
		if f.ExactNumeric {
			return nil, -1, nil, false
		}
		sqlTypeUpper := strings.ToUpper(strings.TrimSpace(f.SQLType))
		if sqlTypeUpper == "JSON" || sqlTypeUpper == "JSONB" {
			return nil, -1, nil, false
		}
		mask := store.SchemaType(f.Types) &^ store.SchemaNull
		var kind durable.TypedColumnKind
		switch mask {
		case store.SchemaInteger:
			kind = durable.TypedColInt64
		case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
			kind = durable.TypedColFloat64
		case store.SchemaBool:
			kind = durable.TypedColBool
		case store.SchemaString:
			// Stored as exact text so RFC3339 timestamps, UUIDs, and IPs preserve
			// byte-for-byte SQL formatting while VRS1 structural codecs compress them.
			kind = durable.TypedColText
		default:
			if sqlTypeUpper == "TSVECTOR" {
				// Generated/stored tsvector values are exact UTF-8 strings.
				kind = durable.TypedColText
			} else {
				return nil, -1, nil, false
			}
		}
		if meta.PrimaryKey != "" && f.Path == meta.PrimaryKey && kind == durable.TypedColInt64 {
			pkCol = i
		}
		specs = append(specs, durable.TypedColumnSpec{Name: name, Kind: kind, NotNull: f.Required})
		names = append(names, name)
	}
	compiled, err := durable.CompileTypedTupleSchema(specs)
	if err != nil {
		return nil, -1, nil, false
	}
	return compiled, pkCol, names, true
}

func vrs1ColumnIsTemporal(meta *tableMeta, col int) bool {
	if meta == nil || meta.Schema == nil || col < 0 || col >= len(meta.Schema.Fields) {
		return false
	}
	t := strings.ToUpper(strings.TrimSpace(meta.Schema.Fields[col].SQLType))
	return strings.HasPrefix(t, "TIMESTAMP") || t == "DATE" || strings.HasPrefix(t, "TIME")
}

// RefreshTableVRS1 builds and atomically attaches a snapshot-pinned, CRC32C-
// verified TableVRS1Index for tableName. On USING columnar tables the build
// transposes directly from VCSB column batches with zero JSON parsing or
// formatting. Returns (nil, nil) if the table is ineligible for VRS1.
func (d *Database) RefreshTableVRS1(tableName string) (*durable.TableVRS1Index, error) {
	if d == nil || d.connector == nil || d.connector.db == nil {
		return nil, ErrDatabaseClosed
	}
	db := d.connector.db
	db.mu.RLock()
	t := db.tables[tableName]
	if t == nil {
		db.mu.RUnlock()
		return nil, ErrTableNotFound
	}
	if t.collection == nil {
		db.mu.RUnlock()
		return nil, nil
	}
	meta := t.meta
	col := t.collection
	db.mu.RUnlock()

	schema, pkCol, _, ok := compileTableVRS1Schema(meta)
	if !ok {
		return nil, nil
	}
	for {
		idx, delta, err := col.BuildVRS1(schema, pkCol)
		if err != nil || delta == nil {
			return idx, err
		}
		// Refresh asks for the rows in columns, without changes beside them.
		col.AttachVRS1(nil)
	}
}

// TableVRS1Index returns the live snapshot-matching TableVRS1Index attached
// to tableName, or nil if none is attached or a write superseded it.
func (d *Database) TableVRS1Index(tableName string) *durable.TableVRS1Index {
	if d == nil || d.connector == nil || d.connector.db == nil {
		return nil
	}
	db := d.connector.db
	db.mu.RLock()
	t := db.tables[tableName]
	if t == nil || t.collection == nil {
		db.mu.RUnlock()
		return nil
	}
	col := t.collection
	db.mu.RUnlock()
	return col.AttachedVRS1Live()
}

type vrs1QueryShape uint8

const (
	vrs1ShapeNone vrs1QueryShape = iota
	vrs1ShapeCountAll
	vrs1ShapeScan
	vrs1ShapePointPK
	vrs1ShapeRangePK
	vrs1ShapeFilterScan
	vrs1ShapeOrderLimit
	vrs1ShapeAgg
)

type stmtVRS1Cache struct {
	meta              *tableMeta
	cachedLayoutEpoch *catalogLayoutEpoch
	cachedCol         *durable.Table
	schema            *durable.TypedTupleSchema
	pkCol             int
	colNames          []string
	plan              vrs1QueryPlan
	eligible          bool

	// Single-goroutine stmt-local cache of immutable projected columns and
	// optional pre-formatted query.Cell slices (for fast point & range reads).
	// Keyed strictly on pointer equality with immutable *durable.TableVRS1Index.
	factCacheOwner *durable.TableVRS1Index
	factCache      *vrs1FactColCache
	projCols       []vrs1ColBuf
	densePKChecked bool
	densePK        bool
	densePKMin     int64
	densePKCount   int
	cellOwner      *durable.TableVRS1Index
	cellCols       [][]query.Cell
	cellRawArena   []byte
	cellTextArena  []byte

	// Reusable stmt-local scratch for direct PointPK reads on mutated tables.

	// Stmt-local pointers to shared immutable wire-frame arena and live patch.
	wfOwner *durable.TableVRS1Index
	wfEntry *vrs1WireFrameEntry

	// Cached immutable work columns (for agg / filter / order-limit) and
	// compiled exprjit programs keyed on immutable *durable.TableVRS1Index.
	jitColsOwner  *durable.TableVRS1Index
	jitFactCache  *vrs1FactColCache
	jitWorkCols   []vrs1ColBuf
	jitWorkMap    []int
	jitNullWords  [][]uint64
	jitSafeSum    []bool
	jitAggProg    *exprjit.CompiledProgram
	jitAggFP      uint64
	jitFilterProg *exprjit.CompiledProgram
	jitFilterFP   uint64

	// Cached immutable colview + ZoneMapIndex + DynamicTopKScanner for
	// delta-free, predicate-free ORDER BY col LIMIT K queries.
	topKCache vrs1TopKCache
}

func (vc *stmtVRS1Cache) ensureFactCache(idx *durable.TableVRS1Index) error {
	if vc.factCacheOwner == idx && vc.factCache != nil {
		return nil
	}
	fc := getOrBuildVRS1FactCache(idx)
	n := len(vc.plan.projCols)
	if cap(vc.projCols) < n {
		vc.projCols = make([]vrs1ColBuf, n)
	} else {
		vc.projCols = vc.projCols[:n]
	}
	for i, col := range vc.plan.projCols {
		cb, err := fc.getCol(col, vc.plan.colKinds[i])
		if err != nil {
			vc.factCacheOwner = nil
			vc.factCache = nil
			clear(vc.projCols)
			return err
		}
		vc.projCols[i] = *cb
	}
	vc.factCache = fc
	vc.factCacheOwner = idx
	vc.densePKChecked = false
	vc.densePK = false
	vc.densePKMin = 0
	vc.densePKCount = 0
	vc.cellOwner = nil
	vc.cellCols = vc.cellCols[:0]
	vc.cellRawArena = vc.cellRawArena[:0]
	vc.cellTextArena = vc.cellTextArena[:0]
	return nil
}

// ensureDensePK verifies once per immutable TableVRS1Index whether its int64
// primary key column is strictly contiguous (pk[i] == minPK + i with no NULLs).
func (vc *stmtVRS1Cache) ensureDensePK(idx *durable.TableVRS1Index) bool {
	if vc.densePKChecked && vc.factCacheOwner == idx {
		return vc.densePK
	}
	vc.densePKChecked = true
	vc.densePK = false
	vc.densePKMin = 0
	vc.densePKCount = 0
	if idx == nil || idx.PKCol < 0 || idx.RowCount <= 0 || vc.factCache == nil {
		return false
	}
	pkBuf, err := vc.factCache.getCol(idx.PKCol, durable.TypedColInt64)
	if err != nil || len(pkBuf.nulls) != 0 || len(pkBuf.ints) != idx.RowCount {
		return false
	}
	vals := pkBuf.ints
	minPK := vals[0]
	maxPK := vals[idx.RowCount-1]
	if uint64(maxPK)-uint64(minPK)+1 != uint64(idx.RowCount) {
		return false
	}
	for i := 1; i < len(vals); i++ {
		if vals[i] != minPK+int64(i) {
			return false
		}
	}
	vc.densePK = true
	vc.densePKMin = minPK
	vc.densePKCount = idx.RowCount
	return true
}

func (vc *stmtVRS1Cache) lookupDensePK(target int64) (int, bool) {
	off := uint64(target) - uint64(vc.densePKMin)
	if off < uint64(vc.densePKCount) {
		return int(off), true
	}
	return -1, false
}

func (vc *stmtVRS1Cache) lookupDensePKRange(loPK, hiPK int64) (int, int) {
	if hiPK < loPK || vc.densePKCount <= 0 {
		return 0, 0
	}
	minPK := vc.densePKMin
	cnt := vc.densePKCount
	maxPK := minPK + int64(cnt-1)
	if hiPK < minPK || loPK > maxPK {
		return 0, 0
	}
	lo := 0
	if loPK > minPK {
		lo = int(uint64(loPK) - uint64(minPK))
	}
	hi := cnt
	if hiPK < maxPK {
		hi = int(uint64(hiPK)-uint64(minPK)) + 1
	}
	return lo, hi
}

func (vc *stmtVRS1Cache) ensureProjCells(idx *durable.TableVRS1Index) ([][]query.Cell, error) {
	if idx.RowCount > vrs1CellCacheMaxRows || len(vc.projCols) == 0 {
		return nil, nil
	}
	if vc.cellOwner == idx && len(vc.cellCols) == len(vc.projCols) {
		return vc.cellCols, nil
	}
	nCols := len(vc.projCols)
	nRows := idx.RowCount
	// Pre-size raw & text arenas so appends never reallocate and invalidate earlier slices.
	rawNeed := 0
	textNeed := 0
	for i, cb := range vc.projCols {
		switch vc.plan.colKinds[i] {
		case durable.TypedColFloat64:
			rawNeed += nRows * 24
		case durable.TypedColText:
			for r := 0; r < nRows; r++ {
				s := cb.tSpans[r]
				simple := true
				for _, b := range s {
					if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
						simple = false
						break
					}
				}
				if simple {
					rawNeed += len(s) + 2
				} else {
					rawNeed += len(s)*6 + 2
					textNeed += len(s)
				}
			}
		}
	}
	if cap(vc.cellRawArena) < rawNeed {
		vc.cellRawArena = make([]byte, 0, rawNeed)
	} else {
		vc.cellRawArena = vc.cellRawArena[:0]
	}
	if cap(vc.cellTextArena) < textNeed {
		vc.cellTextArena = make([]byte, 0, textNeed)
	} else {
		vc.cellTextArena = vc.cellTextArena[:0]
	}
	rawCap := cap(vc.cellRawArena)
	textCap := cap(vc.cellTextArena)

	if cap(vc.cellCols) < nCols {
		vc.cellCols = make([][]query.Cell, nCols)
	} else {
		vc.cellCols = vc.cellCols[:nCols]
	}
	for i := range vc.projCols {
		cb := &vc.projCols[i]
		var dst []query.Cell
		if cap(vc.cellCols[i]) < nRows {
			dst = make([]query.Cell, nRows)
		} else {
			dst = vc.cellCols[i][:nRows]
		}
		nulls := cb.nulls
		hasNulls := len(nulls) != 0
		switch vc.plan.colKinds[i] {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			ints := cb.ints
			for r := 0; r < nRows; r++ {
				if hasNulls && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
					dst[r] = query.NullCell()
				} else {
					dst[r] = query.Int64Cell(ints[r])
				}
			}
		case durable.TypedColFloat64:
			floats := cb.floats
			for r := 0; r < nRows; r++ {
				if hasNulls && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
					dst[r] = query.NullCell()
				} else {
					start := len(vc.cellRawArena)
					vc.cellRawArena = pginput.AppendFloat8(vc.cellRawArena, floats[r])
					dst[r] = query.FloatSpellingCell(floats[r], vc.cellRawArena[start:len(vc.cellRawArena):len(vc.cellRawArena)])
				}
			}
		case durable.TypedColBool:
			bools := cb.bools
			for r := 0; r < nRows; r++ {
				if hasNulls && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
					dst[r] = query.NullCell()
				} else {
					dst[r] = query.BoolCell(bools[r])
				}
			}
		case durable.TypedColText:
			spans := cb.tSpans
			for r := 0; r < nRows; r++ {
				if hasNulls && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
					dst[r] = query.NullCell()
					continue
				}
				raw := spans[r]
				simple := true
				for _, b := range raw {
					if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
						simple = false
						break
					}
				}
				if simple {
					start := len(vc.cellRawArena)
					vc.cellRawArena = append(vc.cellRawArena, '"')
					vc.cellRawArena = append(vc.cellRawArena, raw...)
					vc.cellRawArena = append(vc.cellRawArena, '"')
					dst[r] = query.QuotedStringCell(vc.cellRawArena[start:len(vc.cellRawArena):len(vc.cellRawArena)])
				} else {
					tStart := len(vc.cellTextArena)
					vc.cellTextArena = append(vc.cellTextArena, raw...)
					text := byteview.String(vc.cellTextArena[tStart:len(vc.cellTextArena):len(vc.cellTextArena)])
					var cell query.Cell
					var err error
					vc.cellRawArena, cell, err = query.AppendTextCell(vc.cellRawArena, text)
					if err != nil {
						return nil, err
					}
					dst[r] = cell
				}
			}
		default:
			for r := 0; r < nRows; r++ {
				dst[r] = query.NullCell()
			}
		}
		vc.cellCols[i] = dst
	}
	if cap(vc.cellRawArena) != rawCap || cap(vc.cellTextArena) != textCap {
		// Defensive guard against unexpected reallocation: never publish dangling pointers.
		vc.cellOwner = nil
		vc.cellCols = vc.cellCols[:0]
		return nil, nil
	}
	vc.cellOwner = idx
	return vc.cellCols, nil
}

type vrs1Pred struct {
	col        int
	kind       durable.TypedColumnKind
	exprKind   sqlast.ExprKind
	op         sqlast.CmpOp
	negated    bool
	isTemporal bool
	val1       sqlast.Operand
	val2       sqlast.Operand
	list       []sqlast.Operand
}

type vrs1AggOutput struct {
	agg     sqlast.AggKind // AggNone means this output is the GROUP BY key
	col     int            // -1 for COUNT(*)
	colKind durable.TypedColumnKind
	isTime  bool
}

type vrs1QueryPlan struct {
	shape      vrs1QueryShape
	tableName  string
	projCols   []int // VRS1 schema column ordinals in SELECT output order
	colKinds   []durable.TypedColumnKind
	outHeaders []string
	pkOp1      sqlast.Operand
	pkOp2      sqlast.Operand
	isStar     bool

	preds []vrs1Pred

	hasOrder        bool
	orderCol        int // VRS1 col ordinal (row queries) or output ordinal (grouped queries)
	orderKind       durable.TypedColumnKind
	orderDesc       bool
	orderNullsFirst bool
	orderOutputOrd  int // 0-based output ordinal for GROUP BY ORDER BY, else -1
	hasLimit        bool
	limitOp         sqlast.Operand

	hasGroupBy   bool
	groupCol     int
	groupKind    durable.TypedColumnKind
	groupIsTime  bool
	aggOutputs   []vrs1AggOutput
	aggNeedCols  []int // deduplicated VRS1 column ordinals needed by agg/group
	aggNeedKinds []durable.TypedColumnKind
}

func vrs1FindColumn(colNames []string, path *sqlast.PathExpr) (int, bool) {
	if path == nil || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return -1, false
	}
	name := path.Segments[0].Key
	for i, n := range colNames {
		if n == name {
			return i, true
		}
	}
	return -1, false
}

func vrs1CompileOnePred(e *sqlast.Expr, meta *tableMeta, schema *durable.TypedTupleSchema, colNames []string) (vrs1Pred, bool) {
	if e == nil || e.RightPath != nil || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Agg != sqlast.AggNone {
		return vrs1Pred{}, false
	}
	col, ok := vrs1FindColumn(colNames, e.Path)
	if !ok {
		return vrs1Pred{}, false
	}
	kind, err := schema.ColumnKind(col)
	if err != nil {
		return vrs1Pred{}, false
	}
	isTemp := vrs1ColumnIsTemporal(meta, col)
	switch e.Kind {
	case sqlast.ExprIsNull:
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprIsNull, negated: e.Negated, isTemporal: isTemp,
		}, true
	case sqlast.ExprCompare:
		if e.Negated {
			return vrs1Pred{}, false
		}
		if isTemp && e.Op != sqlast.OpEq && e.Op != sqlast.OpNe {
			return vrs1Pred{}, false
		}
		if kind == durable.TypedColBool && e.Op != sqlast.OpEq && e.Op != sqlast.OpNe {
			return vrs1Pred{}, false
		}
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprCompare, op: e.Op, val1: e.Value, isTemporal: isTemp,
		}, true
	case sqlast.ExprBetween:
		if len(e.List) != 2 || isTemp || kind == durable.TypedColBool {
			return vrs1Pred{}, false
		}
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprBetween, negated: e.Negated,
			val1: e.List[0], val2: e.List[1], isTemporal: isTemp,
		}, true
	case sqlast.ExprIn:
		if len(e.List) == 0 || len(e.List) > vrs1MaxInList {
			return vrs1Pred{}, false
		}
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprIn, negated: e.Negated,
			list: e.List, isTemporal: isTemp,
		}, true
	default:
		return vrs1Pred{}, false
	}
}

func vrs1CompilePredicates(where *sqlast.Expr, meta *tableMeta, schema *durable.TypedTupleSchema, colNames []string) ([]vrs1Pred, bool) {
	if where == nil {
		return nil, true
	}
	if where.Kind == sqlast.ExprAnd {
		if len(where.Kids) == 0 || len(where.Kids) > 32 {
			return nil, false
		}
		preds := make([]vrs1Pred, 0, len(where.Kids))
		for _, e := range where.Kids {
			p, ok := vrs1CompileOnePred(e, meta, schema, colNames)
			if !ok {
				return nil, false
			}
			preds = append(preds, p)
		}
		return preds, true
	}
	p, ok := vrs1CompileOnePred(where, meta, schema, colNames)
	if !ok {
		return nil, false
	}
	return []vrs1Pred{p}, true
}

func vrs1AddUniqueCol(cols *[]int, kinds *[]durable.TypedColumnKind, col int, kind durable.TypedColumnKind) int {
	for i, c := range *cols {
		if c == col {
			return i
		}
	}
	idx := len(*cols)
	*cols = append(*cols, col)
	*kinds = append(*kinds, kind)
	return idx
}

func (s *stmt) matchVRS1Query(t *table, schema *durable.TypedTupleSchema, pkCol int, colNames []string) (vrs1QueryPlan, bool) {
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return vrs1QueryPlan{}, false
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Distinct || sel.DistinctGrouped ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Query != nil ||
		sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.OrderBy) > 1 || sel.Offset != nil ||
		sel.Set != nil || sel.LockMode != 0 || sel.Correlation != nil {
		return vrs1QueryPlan{}, false
	}
	if len(sel.Columns) == 0 || len(sel.GroupBy) > 1 {
		return vrs1QueryPlan{}, false
	}

	plan := vrs1QueryPlan{
		tableName:      sel.From[0].Name,
		orderCol:       -1,
		orderOutputOrd: -1,
		groupCol:       -1,
	}

	// Fast COUNT(*) shape (no WHERE, no GROUP BY, no ORDER BY, no LIMIT).
	if len(sel.Columns) == 1 && sel.Where == nil && len(sel.GroupBy) == 0 && len(sel.OrderBy) == 0 && sel.Limit == nil &&
		sel.Columns[0].Agg == sqlast.AggCount && !sel.Columns[0].AggDistinct &&
		sel.Columns[0].AggFilter == nil && sel.Columns[0].Path == nil &&
		sel.Columns[0].Window == nil && sel.Columns[0].Scalar == nil {
		plan.shape = vrs1ShapeCountAll
		plan.outHeaders = s.query.Columns()
		if len(plan.outHeaders) != 1 {
			plan.outHeaders = []string{"count"}
		}
		return plan, true
	}

	preds, ok := vrs1CompilePredicates(sel.Where, t.meta, schema, colNames)
	if !ok {
		return vrs1QueryPlan{}, false
	}
	plan.preds = preds

	if sel.Limit != nil {
		plan.hasLimit = true
		plan.limitOp = *sel.Limit
	}

	hasAgg := len(sel.GroupBy) > 0
	for _, rc := range sel.Columns {
		if rc.Window != nil || rc.Scalar != nil {
			return vrs1QueryPlan{}, false
		}
		if rc.Agg != sqlast.AggNone {
			hasAgg = true
		}
	}

	if hasAgg {
		return s.matchVRS1AggPlan(t, schema, colNames, sel, plan)
	}

	// Row projection columns.
	if len(sel.Columns) == 1 && sel.Columns[0].Path != nil && len(sel.Columns[0].Path.Segments) == 0 &&
		sel.Columns[0].Agg == sqlast.AggNone {
		plan.isStar = true
		plan.projCols = make([]int, len(colNames))
		plan.colKinds = make([]durable.TypedColumnKind, len(colNames))
		for i := range colNames {
			plan.projCols[i] = i
			kind, err := schema.ColumnKind(i)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			plan.colKinds[i] = kind
		}
		plan.outHeaders = s.query.Columns()
	} else {
		plan.projCols = make([]int, len(sel.Columns))
		plan.colKinds = make([]durable.TypedColumnKind, len(sel.Columns))
		for i, rc := range sel.Columns {
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			plan.projCols[i] = col
			plan.colKinds[i] = kind
		}
		plan.outHeaders = s.query.Columns()
	}
	if len(plan.outHeaders) != len(plan.projCols) {
		return vrs1QueryPlan{}, false
	}

	if len(sel.OrderBy) == 1 {
		term := sel.OrderBy[0]
		if term.Scalar != nil || term.Output != 0 {
			return vrs1QueryPlan{}, false
		}
		orderCol, found := vrs1FindColumn(colNames, term.Path)
		if !found || vrs1ColumnIsTemporal(t.meta, orderCol) {
			return vrs1QueryPlan{}, false
		}
		orderKind, err := schema.ColumnKind(orderCol)
		if err != nil {
			return vrs1QueryPlan{}, false
		}
		plan.hasOrder = true
		plan.orderCol = orderCol
		plan.orderKind = orderKind
		plan.orderDesc = term.Desc
		plan.orderNullsFirst = (term.Desc && term.Nulls != sqlast.WindowNullsLast) || (!term.Desc && term.Nulls == sqlast.WindowNullsFirst)
		if len(preds) == 1 && !plan.hasLimit && pkCol >= 0 && orderCol == pkCol &&
			preds[0].col == pkCol && !preds[0].negated && preds[0].exprKind == sqlast.ExprBetween {
			plan.shape = vrs1ShapeRangePK
			plan.pkOp1 = preds[0].val1
			plan.pkOp2 = preds[0].val2
			return plan, true
		}
		plan.shape = vrs1ShapeOrderLimit
		return plan, true
	}

	if len(preds) == 0 {
		plan.shape = vrs1ShapeScan
		return plan, true
	}

	// Fast single PK point / range shapes matching existing zero-overhead path.
	if len(preds) == 1 && !plan.hasLimit && pkCol >= 0 && preds[0].col == pkCol && !preds[0].negated {
		p0 := preds[0]
		if p0.exprKind == sqlast.ExprCompare && p0.op == sqlast.OpEq {
			plan.shape = vrs1ShapePointPK
			plan.pkOp1 = p0.val1
			return plan, true
		}
		if p0.exprKind == sqlast.ExprBetween {
			plan.shape = vrs1ShapeRangePK
			plan.pkOp1 = p0.val1
			plan.pkOp2 = p0.val2
			return plan, true
		}
	}

	plan.shape = vrs1ShapeFilterScan
	return plan, true
}

func (s *stmt) matchVRS1AggPlan(
	t *table,
	schema *durable.TypedTupleSchema,
	colNames []string,
	sel *sqlast.SelectStmt,
	plan vrs1QueryPlan,
) (vrs1QueryPlan, bool) {
	if len(sel.GroupBy) == 1 {
		gc, found := vrs1FindColumn(colNames, sel.GroupBy[0])
		if !found {
			return vrs1QueryPlan{}, false
		}
		gk, err := schema.ColumnKind(gc)
		if err != nil {
			return vrs1QueryPlan{}, false
		}
		plan.hasGroupBy = true
		plan.groupCol = gc
		plan.groupKind = gk
		plan.groupIsTime = vrs1ColumnIsTemporal(t.meta, gc)
		vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, gc, gk)
	}

	plan.aggOutputs = make([]vrs1AggOutput, len(sel.Columns))
	for i, rc := range sel.Columns {
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
			return vrs1QueryPlan{}, false
		}
		if rc.Agg == sqlast.AggNone {
			if !plan.hasGroupBy {
				return vrs1QueryPlan{}, false
			}
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found || col != plan.groupCol {
				return vrs1QueryPlan{}, false
			}
			plan.aggOutputs[i] = vrs1AggOutput{
				agg: sqlast.AggNone, col: col, colKind: plan.groupKind, isTime: plan.groupIsTime,
			}
			continue
		}
		switch rc.Agg {
		case sqlast.AggCount:
			if rc.Path == nil {
				plan.aggOutputs[i] = vrs1AggOutput{agg: sqlast.AggCount, col: -1}
				continue
			}
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, col, kind)
			plan.aggOutputs[i] = vrs1AggOutput{agg: sqlast.AggCount, col: col, colKind: kind}
		case sqlast.AggSum, sqlast.AggAvg:
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil || (kind != durable.TypedColInt64 && kind != durable.TypedColFloat64) {
				return vrs1QueryPlan{}, false
			}
			vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, col, kind)
			plan.aggOutputs[i] = vrs1AggOutput{agg: rc.Agg, col: col, colKind: kind}
		case sqlast.AggMin, sqlast.AggMax:
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found || vrs1ColumnIsTemporal(t.meta, col) {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, col, kind)
			plan.aggOutputs[i] = vrs1AggOutput{agg: rc.Agg, col: col, colKind: kind}
		default:
			return vrs1QueryPlan{}, false
		}
	}

	plan.outHeaders = s.query.Columns()
	if len(plan.outHeaders) != len(plan.aggOutputs) {
		return vrs1QueryPlan{}, false
	}

	if len(sel.OrderBy) == 1 {
		if !plan.hasGroupBy {
			return vrs1QueryPlan{}, false
		}
		term := sel.OrderBy[0]
		if term.Scalar != nil {
			return vrs1QueryPlan{}, false
		}
		ord := -1
		if term.Output > 0 {
			if term.Output > len(plan.aggOutputs) {
				return vrs1QueryPlan{}, false
			}
			ord = term.Output - 1
		} else {
			col, found := vrs1FindColumn(colNames, term.Path)
			if !found || col != plan.groupCol {
				return vrs1QueryPlan{}, false
			}
			for i, out := range plan.aggOutputs {
				if out.agg == sqlast.AggNone {
					ord = i
					break
				}
			}
			if ord < 0 {
				return vrs1QueryPlan{}, false
			}
		}
		if plan.aggOutputs[ord].isTime {
			return vrs1QueryPlan{}, false
		}
		plan.hasOrder = true
		plan.orderOutputOrd = ord
		plan.orderDesc = term.Desc
		plan.orderNullsFirst = (term.Desc && term.Nulls != sqlast.WindowNullsLast) || (!term.Desc && term.Nulls == sqlast.WindowNullsFirst)
	}

	plan.shape = vrs1ShapeAgg
	return plan, true
}

func extractVRS1Int64Operand(op sqlast.Operand, args []any) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case int64:
			return v, true
		case int32:
			return int64(v), true
		case int:
			return int64(v), true
		case uint32:
			return int64(v), true
		default:
			return 0, false
		}
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		return v, err == nil
	default:
		return 0, false
	}
}

func extractVRS1Float64Operand(op sqlast.Operand, args []any) (float64, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case float64:
			return v, !math.IsNaN(v)
		case float32:
			f := float64(v)
			return f, !math.IsNaN(f)
		case int64:
			if v > vrs1MaxExactFloatInt || v < -vrs1MaxExactFloatInt {
				return 0, false
			}
			return float64(v), true
		case int32:
			return float64(v), true
		case int:
			iv := int64(v)
			if iv > vrs1MaxExactFloatInt || iv < -vrs1MaxExactFloatInt {
				return 0, false
			}
			return float64(iv), true
		default:
			return 0, false
		}
	case sqlast.OperandNumber:
		f, err := strconv.ParseFloat(op.Text, 64)
		if err != nil || math.IsNaN(f) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func extractVRS1BoolOperand(op sqlast.Operand, args []any) (bool, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return false, false
		}
		b, ok := args[op.Ordinal].(bool)
		return b, ok
	case sqlast.OperandBool:
		return op.Bool, true
	default:
		return false, false
	}
}

func extractVRS1TextOperand(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return v, true
		case []byte:
			return string(v), true
		default:
			return "", false
		}
	case sqlast.OperandString:
		return op.Text, true
	default:
		return "", false
	}
}

func vrs1OperandIsNull(op sqlast.Operand, args []any) bool {
	if op.Kind == sqlast.OperandNull {
		return true
	}
	if op.Kind == sqlast.OperandParam && op.Ordinal >= 0 && op.Ordinal < len(args) && args[op.Ordinal] == nil {
		return true
	}
	return false
}

type vrs1BoundPred struct {
	col        int
	bufIdx     int // index into r.predCols
	kind       durable.TypedColumnKind
	exprKind   sqlast.ExprKind
	op         sqlast.CmpOp
	negated    bool
	alwaysNone bool // e.g. = NULL or NOT IN (..., NULL)
	skip       bool // consumed by O(log N) PK range narrowing

	i1, i2 int64
	f1, f2 float64
	b1     bool
	s1, s2 string

	iList []int64
	fList []float64
	bList []bool
	sList []string
}

func vrs1BindPredicates(preds []vrs1Pred, args []any, dst []vrs1BoundPred, scratch *vrs1Rows) ([]vrs1BoundPred, bool, bool) {
	dst = dst[:0]
	alwaysNone := false
	for _, p := range preds {
		bp := vrs1BoundPred{
			col: p.col, kind: p.kind, exprKind: p.exprKind, op: p.op, negated: p.negated,
		}
		switch p.exprKind {
		case sqlast.ExprIsNull:
			// no value operands
		case sqlast.ExprCompare:
			if vrs1OperandIsNull(p.val1, args) {
				bp.alwaysNone = true
				alwaysNone = true
				dst = append(dst, bp)
				continue
			}
			var ok bool
			switch p.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				bp.i1, ok = extractVRS1Int64Operand(p.val1, args)
			case durable.TypedColFloat64:
				bp.f1, ok = extractVRS1Float64Operand(p.val1, args)
			case durable.TypedColBool:
				bp.b1, ok = extractVRS1BoolOperand(p.val1, args)
			case durable.TypedColText:
				bp.s1, ok = extractVRS1TextOperand(p.val1, args)
			}
			if !ok {
				return nil, false, false
			}
		case sqlast.ExprBetween:
			if vrs1OperandIsNull(p.val1, args) || vrs1OperandIsNull(p.val2, args) {
				bp.alwaysNone = true
				alwaysNone = true
				dst = append(dst, bp)
				continue
			}
			var ok1, ok2 bool
			switch p.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				bp.i1, ok1 = extractVRS1Int64Operand(p.val1, args)
				bp.i2, ok2 = extractVRS1Int64Operand(p.val2, args)
			case durable.TypedColFloat64:
				bp.f1, ok1 = extractVRS1Float64Operand(p.val1, args)
				bp.f2, ok2 = extractVRS1Float64Operand(p.val2, args)
			case durable.TypedColText:
				bp.s1, ok1 = extractVRS1TextOperand(p.val1, args)
				bp.s2, ok2 = extractVRS1TextOperand(p.val2, args)
			}
			if !ok1 || !ok2 {
				return nil, false, false
			}
		case sqlast.ExprIn:
			hasNull := false
			switch p.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				list := scratch.inI64[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1Int64Operand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inI64 = list
				bp.iList = list
			case durable.TypedColFloat64:
				list := scratch.inF64[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1Float64Operand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inF64 = list
				bp.fList = list
			case durable.TypedColBool:
				list := scratch.inBol[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1BoolOperand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inBol = list
				bp.bList = list
			case durable.TypedColText:
				list := scratch.inStr[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1TextOperand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inStr = list
				bp.sList = list
			}
			if p.negated && hasNull {
				bp.alwaysNone = true
				alwaysNone = true
			}
		default:
			return nil, false, false
		}
		dst = append(dst, bp)
	}
	return dst, alwaysNone, true
}

func (r *vrs1Rows) evalPredAt(bp *vrs1BoundPred, row int) bool {
	cb := &r.workCols[bp.bufIdx]
	isNull := len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0
	if bp.exprKind == sqlast.ExprIsNull {
		if bp.negated {
			return !isNull
		}
		return isNull
	}
	if isNull {
		return false
	}
	switch bp.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v := cb.ints[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.i1
			case sqlast.OpNe:
				return v != bp.i1
			case sqlast.OpLt:
				return v < bp.i1
			case sqlast.OpLe:
				return v <= bp.i1
			case sqlast.OpGt:
				return v > bp.i1
			case sqlast.OpGe:
				return v >= bp.i1
			}
		case sqlast.ExprBetween:
			in := v >= bp.i1 && v <= bp.i2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.iList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColFloat64:
		v := cb.floats[row]
		if math.IsNaN(v) {
			return false
		}
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.f1
			case sqlast.OpNe:
				return v != bp.f1
			case sqlast.OpLt:
				return v < bp.f1
			case sqlast.OpLe:
				return v <= bp.f1
			case sqlast.OpGt:
				return v > bp.f1
			case sqlast.OpGe:
				return v >= bp.f1
			}
		case sqlast.ExprBetween:
			in := v >= bp.f1 && v <= bp.f2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.fList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColBool:
		v := cb.bools[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			if bp.op == sqlast.OpEq {
				return v == bp.b1
			}
			return v != bp.b1
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.bList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColText:
		raw := byteview.String(cb.tSpans[row])
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return raw == bp.s1
			case sqlast.OpNe:
				return raw != bp.s1
			case sqlast.OpLt:
				return raw < bp.s1
			case sqlast.OpLe:
				return raw <= bp.s1
			case sqlast.OpGt:
				return raw > bp.s1
			case sqlast.OpGe:
				return raw >= bp.s1
			}
		case sqlast.ExprBetween:
			in := raw >= bp.s1 && raw <= bp.s2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.sList {
				if raw == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	}
	return false
}

func (r *vrs1Rows) rowMatches(preds []vrs1BoundPred, row int) bool {
	for i := range preds {
		bp := &preds[i]
		if bp.skip {
			continue
		}
		if !r.evalPredAt(bp, row) {
			return false
		}
	}
	return true
}

func narrowPKRange(idx *durable.TableVRS1Index, preds []vrs1BoundPred) (lo, hi int, err error) {
	lo, hi = 0, idx.RowCount
	if idx.PKCol < 0 || lo >= hi {
		return lo, hi, nil
	}
	for i := range preds {
		bp := &preds[i]
		if bp.col != idx.PKCol || bp.negated {
			continue
		}
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				row, found, lerr := idx.LookupInt64Key(bp.i1)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if !found {
					return 0, 0, nil
				}
				if row > lo {
					lo = row
				}
				if row+1 < hi {
					hi = row + 1
				}
			case sqlast.OpGe:
				rlo, _, lerr := idx.LookupInt64Range(bp.i1, math.MaxInt64)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rlo > lo {
					lo = rlo
				}
			case sqlast.OpGt:
				if bp.i1 == math.MaxInt64 {
					bp.skip = true
					return 0, 0, nil
				}
				rlo, _, lerr := idx.LookupInt64Range(bp.i1+1, math.MaxInt64)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rlo > lo {
					lo = rlo
				}
			case sqlast.OpLe:
				_, rhi, lerr := idx.LookupInt64Range(math.MinInt64, bp.i1)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rhi < hi {
					hi = rhi
				}
			case sqlast.OpLt:
				if bp.i1 == math.MinInt64 {
					bp.skip = true
					return 0, 0, nil
				}
				_, rhi, lerr := idx.LookupInt64Range(math.MinInt64, bp.i1-1)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rhi < hi {
					hi = rhi
				}
			}
		case sqlast.ExprBetween:
			rlo, rhi, lerr := idx.LookupInt64Range(bp.i1, bp.i2)
			if lerr != nil {
				return 0, 0, lerr
			}
			bp.skip = true
			if rlo > lo {
				lo = rlo
			}
			if rhi < hi {
				hi = rhi
			}
		}
		if lo >= hi {
			return 0, 0, nil
		}
	}
	return lo, hi, nil
}

func (s *stmt) tryExecVRS1Query(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.query == nil || s.conn == nil || s.conn.db == nil || s.conn.pointRead != nil ||
		s.conn.tx != nil || s.conn.inExplicitTransaction() || s.conn.clock.depth != 0 ||
		s.mutationCTE || s.mutation != nil || s.explain || s.referencesGraph ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.views != nil || s.conn.exec.Options.Graph != nil ||
		(s.conn.db.wasmFuncs != nil && s.conn.db.wasmFuncs.Count() != 0) {
		return nil, false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil ||
		len(s.tree.Select.From) != 1 || s.tree.Select.From[0].Kind != sqlast.RelationTable {
		return nil, false, nil
	}
	tableName := s.tree.Select.From[0].Name
	c := s.conn
	vc := s.vrs1Cache
	var (
		t             *table
		col           *durable.Table
		meta          *tableMeta
		idx           *durable.TableVRS1Index
		delta         *durable.VRS1DeltaOverlay
		hasLive       bool
		needAutoBuild bool
		fastHit       bool
	)
	// Wait-free fast path: skip c.db.mu.RLock() and map lookup when the
	// published catalogLayoutEpoch pointer matches the cached table cut.
	if vc != nil && !c.db.closedAtomic.Load() {
		if curEpoch := c.db.layoutEpoch.Load(); curEpoch != nil && curEpoch == vc.cachedLayoutEpoch && vc.cachedCol != nil {
			if !vc.eligible {
				return nil, false, nil
			}
			col = vc.cachedCol
			meta = vc.meta
			idx, delta, hasLive = col.AttachedVRS1LiveWithDelta()
			if !hasLive && c.copiesColumns(meta) && col.Len() >= vrs1AutoBuildMinRows {
				needAutoBuild = true
			}
			fastHit = true
		}
	}
	if !fastHit {
		c.db.mu.RLock()
		curEpoch := c.db.layoutEpoch.Load()
		t = c.db.tables[tableName]
		if t == nil || t.collection == nil || t.meta == nil || !t.meta.tableCaps().Has(TableCapNotMatView|TableCapPopulated) {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		col = t.collection
		meta = t.meta
		idx, delta, hasLive = col.AttachedVRS1LiveWithDelta()
		if !hasLive && c.copiesColumns(meta) && col.Len() >= vrs1AutoBuildMinRows {
			needAutoBuild = true
		}
		c.db.mu.RUnlock()
		if vc != nil && vc.meta == meta && curEpoch != nil {
			vc.cachedLayoutEpoch = curEpoch
			vc.cachedCol = col
		}
	}

	if !hasLive && !needAutoBuild {
		return nil, false, nil
	}
	var schema *durable.TypedTupleSchema
	var pkCol int
	var plan vrs1QueryPlan
	if vc != nil && vc.meta == meta {
		if !vc.eligible {
			return nil, false, nil
		}
		schema, pkCol, plan = vc.schema, vc.pkCol, vc.plan
	} else {
		if t == nil {
			c.db.mu.RLock()
			curEpoch := c.db.layoutEpoch.Load()
			t = c.db.tables[tableName]
			if t == nil || t.collection == nil || t.meta != meta {
				c.db.mu.RUnlock()
				return nil, false, nil
			}
			c.db.mu.RUnlock()
			_ = curEpoch
		}
		compiledSchema, compiledPK, colNames, ok := compileTableVRS1Schema(meta)
		if !ok {
			s.vrs1Cache = &stmtVRS1Cache{meta: meta, cachedLayoutEpoch: c.db.layoutEpoch.Load(), cachedCol: col, eligible: false}
			return nil, false, nil
		}
		matchedPlan, matched := s.matchVRS1Query(t, compiledSchema, compiledPK, colNames)
		if !matched {
			s.vrs1Cache = &stmtVRS1Cache{meta: meta, cachedLayoutEpoch: c.db.layoutEpoch.Load(), cachedCol: col, eligible: false}
			return nil, false, nil
		}
		vc = &stmtVRS1Cache{
			meta:     meta,
			schema:   compiledSchema,
			pkCol:    compiledPK,
			colNames: colNames,
			plan:     matchedPlan,
			eligible: true,
		}
		s.vrs1Cache = vc
		schema, pkCol, plan = compiledSchema, compiledPK, matchedPlan
	}

	// Enforce identical validation & RBAC contract as queryRowsCandidates.
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		clear(args)
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		clear(args)
		return nil, true, err
	}
	if err := c.usable(ctx); err != nil {
		clear(args)
		return nil, true, err
	}
	if c.open {
		clear(args)
		return nil, true, errCursorOpen()
	}
	if err := s.checkRBAC(); err != nil {
		clear(args)
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		clear(args)
		return nil, true, err
	}

	if plan.shape == vrs1ShapeCountAll {
		if n := col.Len(); n <= uint64(math.MaxInt64) {
			clear(args)
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 1)
			r.countVal = int64(n)
			c.open = true
			return r, true, nil
		}
		return nil, false, nil
	}

	if idx == nil {
		var err error
		if idx, delta, err = col.BuildVRS1(schema, pkCol); err != nil {
			return nil, false, nil
		}
	}

	// Defer single non-PK equality COUNT(*) to an attached fresh AutoSidecar
	// BSI/dict index, which avoids a full VRS1 column scan.
	if delta == nil && vrs1ShouldDeferToAutoSidecar(col, meta, idx, plan) {
		return nil, false, nil
	}

	switch plan.shape {
	case vrs1ShapeCountAll:
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, 1)
		if delta != nil {
			r.countVal = int64(delta.EffectiveRowCount)
		} else {
			r.countVal = int64(idx.RowCount)
		}
		c.open = true
		return r, true, nil

	case vrs1ShapePointPK:
		pkVal, ok := extractVRS1Int64Operand(plan.pkOp1, args)
		if vrs1OperandIsNull(plan.pkOp1, args) {
			clear(args)
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 0)
			c.open = true
			return r, true, nil
		}
		if !ok || idx.PKCol < 0 {
			return nil, false, nil
		}
		if delta != nil {
			// The table itself finds one row by key in less time than it takes
			// to look through the changes.
			return nil, false, nil
		}
		var row int
		var found bool
		if vc.ensureFactCache(idx) == nil && vc.ensureDensePK(idx) {
			row, found = vc.lookupDensePK(pkVal)
		} else {
			var err error
			row, found, err = idx.LookupInt64Key(pkVal)
			if err != nil {
				return nil, false, nil
			}
		}
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		if !found {
			r.reset(c, s, idx, plan, 0, 0)
			c.open = true
			return r, true, nil
		}
		r.reset(c, s, idx, plan, row, row+1)
		if vc.ensureFactCache(idx) == nil {
			r.cachedCols = vc.projCols
			if cc, err := vc.ensureProjCells(idx); err == nil && len(cc) == len(vc.projCols) {
				r.cachedCells = cc
			}
		}
		if err := r.preparePoint(idx); err != nil {
			r.releaseToPool()
			return nil, false, nil
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeRangePK:
		if vrs1OperandIsNull(plan.pkOp1, args) || vrs1OperandIsNull(plan.pkOp2, args) {
			clear(args)
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 0)
			c.open = true
			return r, true, nil
		}
		loVal, ok1 := extractVRS1Int64Operand(plan.pkOp1, args)
		hiVal, ok2 := extractVRS1Int64Operand(plan.pkOp2, args)
		if !ok1 || !ok2 || idx.PKCol < 0 {
			return nil, false, nil
		}
		var lo, hi int
		if delta == nil && vc.ensureFactCache(idx) == nil && vc.ensureDensePK(idx) {
			lo, hi = vc.lookupDensePKRange(loVal, hiVal)
		} else {
			var err error
			lo, hi, err = idx.LookupInt64Range(loVal, hiVal)
			if err != nil {
				return nil, false, nil
			}
		}
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		if delta != nil {
			r.reset(c, s, idx, plan, 0, 0)
			if err := r.prepareRangeDelta(idx, delta, lo, hi, loVal, hiVal, plan.hasOrder && plan.orderDesc); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
			c.open = true
			return r, true, nil
		}
		r.reset(c, s, idx, plan, lo, hi)
		r.reverseSeq = plan.hasOrder && plan.orderDesc
		if lo < hi {
			if vc.ensureFactCache(idx) == nil {
				r.cachedCols = vc.projCols
				if cc, err := vc.ensureProjCells(idx); err == nil && len(cc) == len(vc.projCols) {
					r.cachedCells = cc
				}
			}
			if err := r.prepareColumns(idx); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeScan:
		var limit int64
		if plan.hasLimit {
			if vrs1OperandIsNull(plan.limitOp, args) {
				clear(args)
				r := vrs1RowsPool.Get().(*vrs1Rows)
				r.reset(c, s, idx, plan, 0, 0)
				c.open = true
				return r, true, nil
			}
			var ok bool
			limit, ok = extractVRS1Int64Operand(plan.limitOp, args)
			if !ok || limit < 0 {
				return nil, false, nil
			}
		}
		clear(args)
		if delta != nil {
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 0)
			if err := r.prepareScanDelta(idx, delta, plan.hasLimit, limit); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
			c.open = true
			return r, true, nil
		}
		end := idx.RowCount
		if plan.hasLimit && limit < int64(end) {
			end = int(limit)
		}
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, end)
		if end > 0 {
			if vc.ensureFactCache(idx) == nil {
				r.cachedCols = vc.projCols
				if cc, err := vc.ensureProjCells(idx); err == nil && len(cc) == len(vc.projCols) {
					r.cachedCells = cc
				}
			}
			if err := r.prepareColumns(idx); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeFilterScan, vrs1ShapeOrderLimit, vrs1ShapeAgg:
		var limit int64 = -1
		if plan.hasLimit {
			if vrs1OperandIsNull(plan.limitOp, args) {
				clear(args)
				r := vrs1RowsPool.Get().(*vrs1Rows)
				r.reset(c, s, idx, plan, 0, 0)
				c.open = true
				return r, true, nil
			}
			var ok bool
			limit, ok = extractVRS1Int64Operand(plan.limitOp, args)
			if !ok || limit < 0 {
				return nil, false, nil
			}
		}
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, 0)
		var stackPreds [vrs1MaxInlinePreds]vrs1BoundPred
		var predsBuf []vrs1BoundPred
		if len(plan.preds) <= len(stackPreds) {
			predsBuf = stackPreds[:0]
		} else {
			predsBuf = make([]vrs1BoundPred, 0, len(plan.preds))
		}
		preds, alwaysNone, ok := vrs1BindPredicates(plan.preds, args, predsBuf, r)
		if !ok {
			r.releaseToPool()
			return nil, false, nil
		}
		if err := r.execExtended(vc, idx, delta, plan, preds, alwaysNone, limit); err != nil {
			r.releaseToPool()
			return nil, false, nil
		}
		clear(args)
		c.open = true
		return r, true, nil

	default:
		return nil, false, nil
	}
}

func errCursorOpen() error {
	return ErrCursorOpen
}

var vrs1RowsPool = sync.Pool{New: func() any { return new(vrs1Rows) }}

type vrs1ColBuf struct {
	kind   durable.TypedColumnKind
	nulls  []byte
	ints   []int64
	floats []float64
	bools  []bool
	tBytes []byte
	tSpans [][]byte
}

type vrs1TopKI64 struct {
	val int64
	row int
}

type vrs1TopKF64 struct {
	val float64
	row int
}

type vrs1OrderEntry struct {
	row    int
	isNull bool
}

type vrs1AggAcc struct {
	count  int64
	sumI64 int64
	sumF64 float64
	minI64 int64
	maxI64 int64
	minF64 float64
	maxF64 float64
	minBol bool
	maxBol bool
	minOff uint32
	minLen uint32
	maxOff uint32
	maxLen uint32
	hasVal bool
}

type vrs1GroupKey struct {
	i64    int64
	f64    float64
	bol    bool
	tOff   uint32
	tLen   uint32
	isNull bool
}

type vrs1GroupSlot struct {
	hash     uint64
	groupIdx int32 // -1 empty
}

// vrs1Rows serves SELECT results straight out of a validated CompactVRT1Stripe
// with zero JSON decoding/encoding and pooled column projection buffers.
type vrs1Rows struct {
	conn     *conn
	stmt     *stmt
	idx      *durable.TableVRS1Index
	plan     vrs1QueryPlan
	cur      int
	end      int
	closed   bool
	isPoint  bool
	isAgg    bool
	countVal int64
	scratch  storeio.VRT1StripeScratch
	cols     []vrs1ColBuf
	workCols []vrs1ColBuf
	workMap  []int // VRS1 schema col ordinal -> index in workCols

	// Row selection / order state.
	useRowList bool
	rowList    []int
	reverseSeq bool // sequential [end-1 .. cur] when PK DESC shortcut fires

	// Late-materialized columns for small LIMIT K (indexed by result ordinal r.cur).
	lateMat  bool
	lateMask []bool // len == len(projCols)
	lateInts [][]int64
	lateTxts [][][]byte
	lateBufs [][]byte // flat arena per late-mat text col
	lateNuls [][]bool

	// Top-K reusable heaps.
	heapI64   []vrs1TopKI64
	heapF64   []vrs1TopKF64
	orderHeap []vrs1OrderEntry

	// IN-list reusable slices.
	inI64 []int64
	inF64 []float64
	inBol []bool
	inStr []string

	// Aggregate / GROUP BY flat pointer-free buffers.
	numAggOutputs  int
	numGroups      int
	groupKeys      []vrs1GroupKey
	groupTextArena []byte
	groupSlots     []vrs1GroupSlot
	groupMask      uint64
	hasNullGroup   bool
	nullGroupIdx   int
	groupAggs      []vrs1AggAcc // flat [g*numAggOutputs + a]
	groupOrder     []int
	groupTextCol   int // index in workCols holding text bytes for text GROUP BY/MIN/MAX
	aggWorkIdx     []int
	aggGroupCol    int // index in workCols holding GROUP BY key column
	aggErr         error
	boolGroupIdx   [2]int // direct slots for bool GROUP BY
	// Generation-stamped direct lookup table for int64 GROUP BY keys in [0, vrs1DirectGroupCap).
	// Resets in O(1) by incrementing groupDirectGen.
	groupDirectIdx []int32
	groupDirectGen []uint32
	groupDirectSum []int64
	groupDirectCnt []int64
	groupDirectCur uint32

	pointTxt            [][]byte
	pointInt            []int64
	pointNul            []bool
	pointFlt            []float64
	pointBol            []bool
	pointFromCache      bool
	workFromCache       bool
	workBorrowedMask    uint64
	colBorrowedMask     uint64
	colOverflowBorrowed bool
	cachedCols          []vrs1ColBuf
	cachedCells         [][]query.Cell

	// Reusable flat scratch for exprjit execution.
	jitHashKeys   []int64
	jitHashSums   []int64
	jitHashCounts []uint64
	jitOutIdx     []uint32
	jitNodes      [exprjit.MaxOps]exprjit.Node
}

func (r *vrs1Rows) reset(c *conn, s *stmt, idx *durable.TableVRS1Index, plan vrs1QueryPlan, start, end int) {
	r.conn = c
	r.stmt = s
	r.idx = idx
	r.plan = plan
	r.cur = start
	r.end = end
	r.closed = false
	r.isPoint = false
	r.isAgg = false
	r.countVal = 0
	r.useRowList = false
	r.reverseSeq = false
	r.lateMat = false
	r.aggErr = nil
	r.rowList = r.rowList[:0]
	r.groupOrder = r.groupOrder[:0]
	r.cachedCols = nil
	r.cachedCells = nil
	if r.workFromCache {
		if len(r.workCols) > 64 {
			clear(r.workCols)
		} else {
			m := r.workBorrowedMask
			for wi := range r.workCols {
				if (m & (1 << uint(wi))) != 0 {
					r.workCols[wi] = vrs1ColBuf{}
				}
			}
		}
		r.workBorrowedMask = 0
		r.workFromCache = false
	}
	if r.colOverflowBorrowed {
		clear(r.cols)
		r.colOverflowBorrowed = false
		r.colBorrowedMask = 0
	} else if r.colBorrowedMask != 0 {
		m := r.colBorrowedMask
		for i := range r.cols {
			if (m & (1 << uint(i))) != 0 {
				r.cols[i] = vrs1ColBuf{}
			}
		}
		r.colBorrowedMask = 0
	}
	if r.pointFromCache {
		clear(r.pointTxt)
		r.pointFromCache = false
	}
}

func (r *vrs1Rows) releaseToPool() {
	r.closed = true
	if r.conn != nil {
		r.conn.open = false
	}
	r.conn = nil
	r.stmt = nil
	r.idx = nil
	r.cachedCols = nil
	r.cachedCells = nil
	if r.workFromCache {
		if len(r.workCols) > 64 {
			clear(r.workCols)
		} else {
			m := r.workBorrowedMask
			for wi := range r.workCols {
				if (m & (1 << uint(wi))) != 0 {
					r.workCols[wi] = vrs1ColBuf{}
				}
			}
		}
		r.workBorrowedMask = 0
		r.workFromCache = false
	}
	if r.colOverflowBorrowed {
		clear(r.cols)
		r.colOverflowBorrowed = false
		r.colBorrowedMask = 0
	} else if r.colBorrowedMask != 0 {
		m := r.colBorrowedMask
		for i := range r.cols {
			if (m & (1 << uint(i))) != 0 {
				r.cols[i] = vrs1ColBuf{}
			}
		}
		r.colBorrowedMask = 0
	}
	if r.pointFromCache {
		clear(r.pointTxt)
		r.pointFromCache = false
	}
	vrs1RowsPool.Put(r)
}

func (r *vrs1Rows) loadWorkCol(idx *durable.TableVRS1Index, col int, kind durable.TypedColumnKind) (int, error) {
	for i, existing := range r.workMap {
		if existing == col {
			return i, nil
		}
	}
	slot := len(r.workMap)
	r.workMap = append(r.workMap, col)
	if cap(r.workCols) <= slot {
		r.workCols = append(r.workCols, vrs1ColBuf{})
	} else {
		r.workCols = r.workCols[:slot+1]
	}
	cb := &r.workCols[slot]
	cb.kind = kind
	var err error
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(cb.ints[:0], cb.nulls[:0], col)
	case durable.TypedColFloat64:
		cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
	case durable.TypedColBool:
		cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
	case durable.TypedColText:
		cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0], col, &r.scratch)
	default:
		return -1, durable.ErrTableVRS1Schema
	}
	if err != nil {
		return -1, err
	}
	return slot, nil
}

func (r *vrs1Rows) execExtended(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan, preds []vrs1BoundPred, alwaysNone bool, limit int64) error {
	r.workMap = r.workMap[:0]
	r.workCols = r.workCols[:0]

	if plan.shape == vrs1ShapeAgg {
		return r.execAgg(vc, idx, delta, plan, preds, alwaysNone, limit)
	}

	if alwaysNone || (plan.hasLimit && limit == 0) {
		r.cur, r.end = 0, 0
		return nil
	}

	lo, hi, err := narrowPKRange(idx, preds)
	if err != nil {
		return err
	}
	if lo >= hi && delta == nil {
		r.cur, r.end = 0, 0
		return nil
	}

	// Count remaining active (non-PK-consumed) predicates and load only their columns.
	activePreds := 0
	for i := range preds {
		if preds[i].skip {
			continue
		}
		activePreds++
		slot, err := r.loadCachedOrWorkCol(vc, idx, preds[i].col, preds[i].kind)
		if err != nil {
			return err
		}
		preds[i].bufIdx = slot
	}

	// Fast PK-ordered shortcut: rows inside VRS1 are already sorted ascending by pkCol.
	if delta == nil && plan.hasOrder && idx.PKCol >= 0 && plan.orderCol == idx.PKCol && activePreds == 0 {
		if plan.hasLimit && limit > 0 && limit <= vrs1LateMatLimitCap && int(limit)*4 < hi-lo {
			k := int(limit)
			rows := r.rowList[:0]
			if cap(rows) < k {
				rows = make([]int, k)
			} else {
				rows = rows[:k]
			}
			if plan.orderDesc {
				for i := range k {
					rows[i] = hi - 1 - i
				}
			} else {
				for i := range k {
					rows[i] = lo + i
				}
			}
			r.rowList = rows
			r.useRowList = true
			r.cur, r.end = 0, k
			return r.prepareSelectedOutput(idx, plan, rows)
		}
		if plan.orderDesc {
			start := lo
			if plan.hasLimit && limit < int64(hi-lo) {
				start = hi - int(limit)
			}
			r.cur, r.end = start, hi
			r.reverseSeq = true
		} else {
			end := hi
			if plan.hasLimit && limit < int64(hi-lo) {
				end = lo + int(limit)
			}
			r.cur, r.end = lo, end
			r.reverseSeq = false
		}
		return r.prepareColumns(idx)
	}

	// FilterScan without ORDER BY.
	if !plan.hasOrder {
		if delta == nil && activePreds == 0 {
			end := hi
			if plan.hasLimit && limit < int64(hi-lo) {
				end = lo + int(limit)
			}
			r.cur, r.end = lo, end
			return r.prepareColumns(idx)
		}
		if delta == nil && !plan.hasLimit && activePreds > 0 {
			if jRows, handled, jErr := r.tryExecVRS1FilterJIT(vc, idx, delta, preds, lo, hi); jErr == nil && handled {
				r.rowList = jRows
				r.useRowList = true
				r.cur, r.end = 0, len(jRows)
				if len(jRows) == 0 {
					return nil
				}
				return r.prepareSelectedOutput(idx, plan, jRows)
			}
		}
		rows := r.rowList[:0]
		for row := lo; row < hi; row++ {
			if delta.BaseDead(row) {
				continue
			}
			if activePreds == 0 || r.rowMatches(preds, row) {
				rows = append(rows, row)
				if plan.hasLimit && int64(len(rows)) >= limit {
					break
				}
			}
		}
		if delta != nil && (!plan.hasLimit || int64(len(rows)) < limit) {
			for dr := range delta.RowCount {
				if delta.RowDead(dr) {
					continue
				}
				if (lo != 0 || hi != idx.RowCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
					continue
				}
				if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
					continue
				}
				rows = append(rows, idx.RowCount+dr)
				if plan.hasLimit && int64(len(rows)) >= limit {
					break
				}
			}
		}
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		if delta != nil {
			return r.prepareTaggedRowOutput(idx, delta, plan, rows)
		}
		return r.prepareSelectedOutput(idx, plan, rows)
	}

	// ORDER BY <col> [ASC|DESC] [NULLS FIRST|LAST] [LIMIT K].
	orderSlot, err := r.loadCachedOrWorkCol(vc, idx, plan.orderCol, plan.orderKind)
	if err != nil {
		return err
	}
	orderCB := &r.workCols[orderSlot]
	hasNulls := len(orderCB.nulls) != 0

	// Live DynamicTopKScanner over cached block zone maps (int64, timestamp,
	// float64 with PG NaN ordering, and dict-encoded text; nullable or not),
	// late-materializing payload columns strictly for the K winners.
	if delta == nil && activePreds == 0 && lo == 0 && hi == idx.RowCount && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		if handled, tkErr := r.tryExecVRS1DynamicTopK(vc, idx, plan, lo, hi, int(limit)); tkErr != nil {
			return tkErr
		} else if handled {
			return nil
		}
	}

	// Ultra-fast non-null, no-filter Top-K path for int64 / float64.
	if delta == nil && activePreds == 0 && !hasNulls && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		k := int(limit)
		if plan.orderKind == durable.TypedColInt64 || plan.orderKind == durable.TypedColTimestamp {
			rows := r.topKInt64NoNull(orderCB.ints, lo, hi, k, plan.orderDesc)
			r.rowList = rows
			r.useRowList = true
			r.cur, r.end = 0, len(rows)
			return r.prepareSelectedOutput(idx, plan, rows)
		}
		if plan.orderKind == durable.TypedColFloat64 {
			rows := r.topKFloat64NoNull(orderCB.floats, lo, hi, k, plan.orderDesc)
			r.rowList = rows
			r.useRowList = true
			r.cur, r.end = 0, len(rows)
			return r.prepareSelectedOutput(idx, plan, rows)
		}
	}

	if delta != nil && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		rows := r.topKWithDelta(idx, delta, plan, preds, activePreds, orderCB, lo, hi, int(limit))
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		return r.prepareTaggedRowOutput(idx, delta, plan, rows)
	}

	// Delta-aware ORDER BY path: collect live tagged rows, sort, limit, materialize.
	if delta != nil {
		rows := r.rowList[:0]
		for row := lo; row < hi; row++ {
			if delta.BaseDead(row) {
				continue
			}
			if activePreds == 0 || r.rowMatches(preds, row) {
				rows = append(rows, row)
			}
		}
		for dr := range delta.RowCount {
			if delta.RowDead(dr) {
				continue
			}
			if (lo != 0 || hi != idx.RowCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
				continue
			}
			if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
				continue
			}
			rows = append(rows, idx.RowCount+dr)
		}
		baseCount := idx.RowCount
		orderColIdx := plan.orderCol
		slices.SortFunc(rows, func(a, b int) int {
			return vrs1CompareTaggedOrder(a, b, baseCount, orderCB, delta, orderColIdx, plan.orderDesc, plan.orderNullsFirst)
		})
		if plan.hasLimit && limit >= 0 && int64(len(rows)) > limit {
			rows = rows[:int(limit)]
		}
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		return r.prepareTaggedRowOutput(idx, delta, plan, rows)
	}

	// General Top-K heap when LIMIT K is smaller than range, else full sort.
	if plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		k := int(limit)
		h := r.orderHeap[:0]
		if cap(h) < k {
			h = make([]vrs1OrderEntry, 0, k)
		}
		for row := lo; row < hi; row++ {
			if activePreds > 0 && !r.rowMatches(preds, row) {
				continue
			}
			isNull := hasNulls && (orderCB.nulls[row>>3]&(1<<(uint(row)&7))) != 0
			cand := vrs1OrderEntry{row: row, isNull: isNull}
			if len(h) < k {
				h = append(h, cand)
				if len(h) == k {
					for i := k/2 - 1; i >= 0; i-- {
						vrs1OrderHeapSiftDown(h, i, orderCB, plan.orderDesc, plan.orderNullsFirst)
					}
				}
				continue
			}
			// h[0] is the worst element among the current top-K.
			if vrs1CompareOrderEntry(cand, h[0], orderCB, plan.orderDesc, plan.orderNullsFirst) < 0 {
				h[0] = cand
				vrs1OrderHeapSiftDown(h, 0, orderCB, plan.orderDesc, plan.orderNullsFirst)
			}
		}
		r.orderHeap = h
		slices.SortFunc(h, func(a, b vrs1OrderEntry) int {
			return vrs1CompareOrderEntry(a, b, orderCB, plan.orderDesc, plan.orderNullsFirst)
		})
		rows := r.rowList[:0]
		if cap(rows) < len(h) {
			rows = make([]int, len(h))
		} else {
			rows = rows[:len(h)]
		}
		for i := range h {
			rows[i] = h[i].row
		}
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		return r.prepareSelectedOutput(idx, plan, rows)
	}

	// Full sort (no LIMIT or LIMIT >= range).
	rows := r.rowList[:0]
	for row := lo; row < hi; row++ {
		if activePreds == 0 || r.rowMatches(preds, row) {
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, func(a, b int) int {
		aNull := hasNulls && (orderCB.nulls[a>>3]&(1<<(uint(a)&7))) != 0
		bNull := hasNulls && (orderCB.nulls[b>>3]&(1<<(uint(b)&7))) != 0
		return vrs1CompareOrderEntry(vrs1OrderEntry{row: a, isNull: aNull}, vrs1OrderEntry{row: b, isNull: bNull}, orderCB, plan.orderDesc, plan.orderNullsFirst)
	})
	if plan.hasLimit && int64(len(rows)) > limit {
		rows = rows[:int(limit)]
	}
	r.rowList = rows
	r.useRowList = true
	r.cur, r.end = 0, len(rows)
	if len(rows) == 0 {
		return nil
	}
	return r.prepareSelectedOutput(idx, plan, rows)
}

// topKWithDelta returns the first k rows in order from the base rows that
// still count and the overlay's rows, which are numbered from idx.RowCount.
func (r *vrs1Rows) topKWithDelta(
	idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan,
	preds []vrs1BoundPred, activePreds int, orderCB *vrs1ColBuf, lo, hi, k int,
) []int {
	baseCount := idx.RowCount
	compare := func(a, b int) int {
		return vrs1CompareTaggedOrder(a, b, baseCount, orderCB, delta, plan.orderCol, plan.orderDesc, plan.orderNullsFirst)
	}
	// h is a heap with the last of the k best rows on top.
	h := r.rowList[:0]
	if cap(h) < k {
		h = make([]int, 0, k)
	}
	siftDown := func(i int) {
		for {
			m := 2*i + 1
			if m >= len(h) {
				return
			}
			if m+1 < len(h) && compare(h[m+1], h[m]) > 0 {
				m++
			}
			if compare(h[i], h[m]) >= 0 {
				return
			}
			h[i], h[m] = h[m], h[i]
			i = m
		}
	}
	offer := func(row int) {
		if len(h) < k {
			h = append(h, row)
			if len(h) == k {
				for i := k/2 - 1; i >= 0; i-- {
					siftDown(i)
				}
			}
			return
		}
		if compare(row, h[0]) < 0 {
			h[0] = row
			siftDown(0)
		}
	}
	// The overlay first: it is small, and it may already hold a good bound.
	for dr := range delta.RowCount {
		if delta.RowDead(dr) ||
			(lo != 0 || hi != baseCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) ||
			activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
			continue
		}
		offer(baseCount + dr)
	}
	ints := orderCB.ints
	isInt := !vrs1HasAnyNullByte(orderCB.nulls, baseCount) &&
		(plan.orderKind == durable.TypedColInt64 || plan.orderKind == durable.TypedColTimestamp)
	for row := lo; row < hi; row++ {
		if isInt && len(h) == k {
			// One comparison rules out nearly every row. The bound is the
			// worst row kept, wherever that row is.
			var worst int64
			if top := h[0]; top < baseCount {
				worst = ints[top]
			} else if delta.IsNull(plan.orderCol, top-baseCount) {
				if plan.orderNullsFirst {
					break // only NULLs can come first, and the base has none
				}
				isInt = false
				row--
				continue
			} else {
				worst = delta.Ints[plan.orderCol][top-baseCount]
			}
			if plan.orderDesc {
				for row < hi && ints[row] <= worst {
					row++
				}
			} else {
				for row < hi && ints[row] >= worst {
					row++
				}
			}
			if row == hi {
				break
			}
		}
		if delta.BaseDead(row) || activePreds > 0 && !r.rowMatches(preds, row) {
			continue
		}
		offer(row)
	}
	slices.SortFunc(h, compare)
	return h
}

func (r *vrs1Rows) topKInt64NoNull(vals []int64, lo, hi, k int, desc bool) []int {
	h := r.heapI64[:0]
	if cap(h) < k {
		h = make([]vrs1TopKI64, 0, k)
	}
	if desc {
		// Min-heap of largest K values; h[0] is smallest accepted threshold.
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKI64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownI64Min(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v <= thresh {
				continue
			}
			h[0] = vrs1TopKI64{val: v, row: row}
			vrs1SiftDownI64Min(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKI64) int {
			if a.val != b.val {
				return cmp.Compare(b.val, a.val)
			}
			return cmp.Compare(a.row, b.row)
		})
	} else {
		// Max-heap of smallest K values; h[0] is largest accepted threshold.
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKI64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownI64Max(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v >= thresh {
				continue
			}
			h[0] = vrs1TopKI64{val: v, row: row}
			vrs1SiftDownI64Max(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKI64) int {
			if a.val != b.val {
				return cmp.Compare(a.val, b.val)
			}
			return cmp.Compare(a.row, b.row)
		})
	}
	r.heapI64 = h
	rows := r.rowList[:0]
	if cap(rows) < k {
		rows = make([]int, k)
	} else {
		rows = rows[:k]
	}
	for i := range k {
		rows[i] = h[i].row
	}
	return rows
}

func vrs1SiftDownI64Min(h []vrs1TopKI64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val < h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val < h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func vrs1SiftDownI64Max(h []vrs1TopKI64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val > h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val > h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func (r *vrs1Rows) topKFloat64NoNull(vals []float64, lo, hi, k int, desc bool) []int {
	h := r.heapF64[:0]
	if cap(h) < k {
		h = make([]vrs1TopKF64, 0, k)
	}
	if desc {
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKF64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownF64Min(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v <= thresh {
				continue
			}
			h[0] = vrs1TopKF64{val: v, row: row}
			vrs1SiftDownF64Min(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKF64) int {
			if c := cmp.Compare(b.val, a.val); c != 0 {
				return c
			}
			return cmp.Compare(a.row, b.row)
		})
	} else {
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKF64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownF64Max(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v >= thresh {
				continue
			}
			h[0] = vrs1TopKF64{val: v, row: row}
			vrs1SiftDownF64Max(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKF64) int {
			if c := cmp.Compare(a.val, b.val); c != 0 {
				return c
			}
			return cmp.Compare(a.row, b.row)
		})
	}
	r.heapF64 = h
	rows := r.rowList[:0]
	if cap(rows) < k {
		rows = make([]int, k)
	} else {
		rows = rows[:k]
	}
	for i := range k {
		rows[i] = h[i].row
	}
	return rows
}

func vrs1SiftDownF64Min(h []vrs1TopKF64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val < h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val < h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func vrs1SiftDownF64Max(h []vrs1TopKF64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val > h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val > h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func vrs1CompareOrderEntry(a, b vrs1OrderEntry, cb *vrs1ColBuf, desc, nullsFirst bool) int {
	if a.isNull || b.isNull {
		if a.isNull == b.isNull {
			return cmp.Compare(a.row, b.row)
		}
		if a.isNull == nullsFirst {
			return -1
		}
		return 1
	}
	var c int
	switch cb.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		c = cmp.Compare(cb.ints[a.row], cb.ints[b.row])
	case durable.TypedColFloat64:
		c = cmp.Compare(cb.floats[a.row], cb.floats[b.row])
	case durable.TypedColBool:
		if cb.bools[a.row] != cb.bools[b.row] {
			if !cb.bools[a.row] {
				c = -1
			} else {
				c = 1
			}
		}
	case durable.TypedColText:
		c = bytes.Compare(cb.tSpans[a.row], cb.tSpans[b.row])
	}
	if c != 0 {
		if desc {
			return -c
		}
		return c
	}
	return cmp.Compare(a.row, b.row)
}

func vrs1OrderHeapSiftDown(h []vrs1OrderEntry, i int, cb *vrs1ColBuf, desc, nullsFirst bool) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		worst := l
		if r := l + 1; r < n && vrs1CompareOrderEntry(h[r], h[l], cb, desc, nullsFirst) > 0 {
			worst = r
		}
		if vrs1CompareOrderEntry(h[i], h[worst], cb, desc, nullsFirst) >= 0 {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func (r *vrs1Rows) prepareSelectedOutput(idx *durable.TableVRS1Index, plan vrs1QueryPlan, rows []int) error {
	n := len(plan.projCols)
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	useLate := len(rows) > 0 && len(rows) <= vrs1LateMatLimitCap && len(rows)*4 < idx.RowCount
	if useLate {
		r.lateMat = true
		if cap(r.lateMask) < n {
			r.lateMask = make([]bool, n)
			r.lateInts = make([][]int64, n)
			r.lateTxts = make([][][]byte, n)
			r.lateBufs = make([][]byte, n)
			r.lateNuls = make([][]bool, n)
		} else {
			r.lateMask = r.lateMask[:n]
			r.lateInts = r.lateInts[:n]
			r.lateTxts = r.lateTxts[:n]
			r.lateBufs = r.lateBufs[:n]
			r.lateNuls = r.lateNuls[:n]
		}
		clear(r.lateMask)
	}
	for i, col := range plan.projCols {
		kind := plan.colKinds[i]
		// Reuse already-decoded column from filter/order stage when available.
		reused := -1
		for wi, wc := range r.workMap {
			if wc == col {
				reused = wi
				break
			}
		}
		if reused >= 0 {
			r.cols[i] = r.workCols[reused]
			if i < 64 {
				r.colBorrowedMask |= 1 << uint(i)
			} else {
				r.colOverflowBorrowed = true
			}
			continue
		}
		if i < 64 {
			r.colBorrowedMask &^= 1 << uint(i)
		}
		// Late-materialize untouched int64 / text columns for small LIMIT K.
		if useLate && (kind == durable.TypedColInt64 || kind == durable.TypedColTimestamp) {
			r.lateMask[i] = true
			vals := r.lateInts[i][:0]
			nuls := r.lateNuls[i][:0]
			for _, row := range rows {
				v, isNull, err := idx.ReadRowInt64(col, row)
				if err != nil {
					return err
				}
				vals = append(vals, v)
				nuls = append(nuls, isNull)
			}
			r.lateInts[i], r.lateNuls[i] = vals, nuls
			continue
		}
		if useLate && kind == durable.TypedColText {
			r.lateMask[i] = true
			buf := r.lateBufs[i][:0]
			offs := r.lateInts[i][:0]
			nuls := r.lateNuls[i][:0]
			for _, row := range rows {
				start := len(buf)
				next, isNull, err := idx.ReadRowText(buf, col, row, &r.scratch)
				if err != nil {
					return err
				}
				buf = next
				offs = append(offs, int64(start), int64(len(buf)))
				nuls = append(nuls, isNull)
			}
			spans := r.lateTxts[i][:0]
			for j := range rows {
				spans = append(spans, buf[offs[j*2]:offs[j*2+1]])
			}
			r.lateBufs[i], r.lateInts[i], r.lateTxts[i], r.lateNuls[i] = buf, offs, spans, nuls
			continue
		}
		cb := &r.cols[i]
		cb.kind = kind
		var err error
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(cb.ints[:0], cb.nulls[:0], col)
		case durable.TypedColFloat64:
			cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
		case durable.TypedColBool:
			cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
		case durable.TypedColText:
			cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0], col, &r.scratch)
		default:
			return durable.ErrTableVRS1Schema
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func vrs1HashInt64(v int64) uint64 {
	h := uint64(v) ^ 0x9e3779b97f4a7c15
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 30
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	if h == 0 {
		return 1
	}
	return h
}

func vrs1HashBytes(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	if h == 0 {
		return 1
	}
	return h
}

const vrs1DirectGroupCap = 1024

func (r *vrs1Rows) resetGroupTable(needHash bool) {
	r.numGroups = 0
	r.hasNullGroup = false
	r.nullGroupIdx = -1
	r.boolGroupIdx = [2]int{-1, -1}
	r.groupKeys = r.groupKeys[:0]
	r.groupTextArena = r.groupTextArena[:0]
	r.groupAggs = r.groupAggs[:0]
	r.groupOrder = r.groupOrder[:0]
	if !needHash {
		return
	}
	if len(r.groupSlots) == 0 {
		r.groupSlots = make([]vrs1GroupSlot, vrs1MaxGroupInitSlots)
	}
	for i := range r.groupSlots {
		r.groupSlots[i].hash = 0
		r.groupSlots[i].groupIdx = -1
	}
	r.groupMask = uint64(len(r.groupSlots) - 1)
}

func (r *vrs1Rows) prepareDirectGroupTable() ([]int32, []uint32, []int64, []int64, uint32) {
	if len(r.groupDirectIdx) < vrs1DirectGroupCap {
		r.groupDirectIdx = make([]int32, vrs1DirectGroupCap)
		r.groupDirectGen = make([]uint32, vrs1DirectGroupCap)
		r.groupDirectSum = make([]int64, vrs1DirectGroupCap)
		r.groupDirectCnt = make([]int64, vrs1DirectGroupCap)
		r.groupDirectCur = 0
	}
	r.groupDirectCur++
	if r.groupDirectCur == 0 {
		clear(r.groupDirectGen)
		r.groupDirectCur = 1
	}
	return r.groupDirectIdx, r.groupDirectGen, r.groupDirectSum, r.groupDirectCnt, r.groupDirectCur
}

// backfillGroupSlots populates r.groupSlots from r.groupKeys so the generic
// hash-table loop can seamlessly continue after a direct-array key misses
// [0, vrs1DirectGroupCap).
func (r *vrs1Rows) backfillGroupSlots(keyKind durable.TypedColumnKind) {
	need := max(vrs1MaxGroupInitSlots, 1)
	for need < (r.numGroups+1)*2 {
		need *= 2
	}
	if len(r.groupSlots) < need {
		r.groupSlots = make([]vrs1GroupSlot, need)
	}
	for i := range r.groupSlots {
		r.groupSlots[i].hash = 0
		r.groupSlots[i].groupIdx = -1
	}
	mask := uint64(len(r.groupSlots) - 1)
	r.groupMask = mask
	for gi := range r.groupKeys {
		k := &r.groupKeys[gi]
		if k.isNull {
			continue
		}
		var h uint64
		switch keyKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			h = vrs1HashInt64(k.i64)
		}
		pos := h & mask
		for r.groupSlots[pos].hash != 0 {
			pos = (pos + 1) & mask
		}
		r.groupSlots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
	}
}

// execAggInt64GroupFast evaluates unfiltered non-null int64/timestamp GROUP BY
// with non-null int64 COUNT/SUM/AVG aggregates using a generation-stamped
// direct-index table for keys in [0, vrs1DirectGroupCap).
// Returns (resumeRow, handled, err). If handled is false, the caller resumes
// the generic loop starting at resumeRow with r.groupSlots already backfilled.
func (r *vrs1Rows) execAggInt64GroupFast(plan vrs1QueryPlan, lo, hi int) (int, bool, error) {
	gCol := &r.workCols[r.aggGroupCol]
	if len(gCol.nulls) != 0 {
		return lo, false, nil
	}
	nAgg := len(plan.aggOutputs)
	singleValSlot := -1
	sameValCol := true
	for i, ao := range plan.aggOutputs {
		if ao.agg == sqlast.AggNone {
			continue
		}
		if ao.agg == sqlast.AggCount && ao.col < 0 {
			continue
		}
		if ao.agg != sqlast.AggCount && ao.agg != sqlast.AggSum && ao.agg != sqlast.AggAvg {
			return lo, false, nil
		}
		if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
			return lo, false, nil
		}
		slot := r.aggWorkIdx[i]
		if len(r.workCols[slot].nulls) != 0 {
			return lo, false, nil
		}
		if ao.agg == sqlast.AggSum || ao.agg == sqlast.AggAvg {
			if singleValSlot < 0 {
				singleValSlot = slot
			} else if singleValSlot != slot {
				sameValCol = false
			}
		}
	}

	gInts := gCol.ints
	directIdx, directGen, directSum, directCnt, gen := r.prepareDirectGroupTable()

	// Ultra-fast single-value-column path: 1 direct sum + 1 direct count per row,
	// flushing into r.groupAggs once per distinct group at loop exit (or backfill).
	if sameValCol && singleValSlot >= 0 {
		vInts := r.workCols[singleValSlot].ints
		flushDirect := func() {
			for gi := range r.numGroups {
				k := r.groupKeys[gi].i64
				s := directSum[k]
				c := directCnt[k]
				base := gi * nAgg
				for ai := range nAgg {
					agg := plan.aggOutputs[ai].agg
					if agg == sqlast.AggNone {
						continue
					}
					acc := &r.groupAggs[base+ai]
					acc.count = c
					if agg == sqlast.AggSum || agg == sqlast.AggAvg {
						acc.sumI64 = s
						acc.hasVal = true
					}
				}
			}
		}
		if len(gInts) < hi || len(vInts) < hi {
			return lo, false, nil
		}
		for row := lo; row < hi; row++ {
			k := gInts[row]
			if uint64(k) >= vrs1DirectGroupCap {
				flushDirect()
				r.backfillGroupSlots(plan.groupKind)
				return row, false, nil
			}
			if directGen[k] != gen {
				gi := r.allocGroup(vrs1GroupKey{i64: k})
				directIdx[k] = int32(gi)
				directGen[k] = gen
				directSum[k] = 0
				directCnt[k] = 0
			}
			v := vInts[row]
			s := directSum[k]
			if (s > 0 && v > math.MaxInt64-s) || (s < 0 && v < math.MinInt64-s) {
				return row, true, durable.ErrTableVRS1Schema
			}
			directSum[k] = s + v
			directCnt[k]++
		}
		flushDirect()
		return hi, true, nil
	}

	for row := lo; row < hi; row++ {
		k := gInts[row]
		if uint64(k) >= vrs1DirectGroupCap {
			r.backfillGroupSlots(plan.groupKind)
			return row, false, nil
		}
		var gi int
		if directGen[k] == gen {
			gi = int(directIdx[k])
		} else {
			gi = r.allocGroup(vrs1GroupKey{i64: k})
			directIdx[k] = int32(gi)
			directGen[k] = gen
		}
		base := gi * nAgg
		aggs := r.groupAggs[base : base+nAgg]
		for ai := range nAgg {
			ao := plan.aggOutputs[ai]
			if ao.agg == sqlast.AggNone {
				continue
			}
			acc := &aggs[ai]
			acc.count++
			if ao.agg == sqlast.AggCount {
				continue
			}
			v := r.workCols[r.aggWorkIdx[ai]].ints[row]
			if (acc.sumI64 > 0 && v > math.MaxInt64-acc.sumI64) || (acc.sumI64 < 0 && v < math.MinInt64-acc.sumI64) {
				return row, true, durable.ErrTableVRS1Schema
			}
			acc.sumI64 += v
			acc.hasVal = true
		}
	}
	return hi, true, nil
}

func (r *vrs1Rows) growGroupTable(keyKind durable.TypedColumnKind) {
	newCap := len(r.groupSlots) * 2
	if newCap < vrs1MaxGroupInitSlots {
		newCap = vrs1MaxGroupInitSlots
	}
	slots := make([]vrs1GroupSlot, newCap)
	for i := range slots {
		slots[i].groupIdx = -1
	}
	mask := uint64(newCap - 1)
	textBytes := r.groupTextArena
	for gi := range r.groupKeys {
		k := &r.groupKeys[gi]
		if k.isNull {
			continue
		}
		var h uint64
		switch keyKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			h = vrs1HashInt64(k.i64)
		case durable.TypedColFloat64:
			h = vrs1HashInt64(int64(math.Float64bits(k.f64)))
		case durable.TypedColText:
			h = vrs1HashBytes(textBytes[k.tOff : k.tOff+k.tLen])
		}
		pos := h & mask
		for slots[pos].hash != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
	}
	r.groupSlots = slots
	r.groupMask = mask
}

func (r *vrs1Rows) ensureGroup(key vrs1GroupKey, keyKind durable.TypedColumnKind, rawText []byte) int {
	if key.isNull {
		if r.hasNullGroup {
			return r.nullGroupIdx
		}
		gi := r.allocGroup(key)
		r.hasNullGroup = true
		r.nullGroupIdx = gi
		return gi
	}
	if keyKind == durable.TypedColBool {
		idx := 0
		if key.bol {
			idx = 1
		}
		if r.boolGroupIdx[idx] >= 0 {
			return r.boolGroupIdx[idx]
		}
		gi := r.allocGroup(key)
		r.boolGroupIdx[idx] = gi
		return gi
	}
	if (r.numGroups+1)*2 > len(r.groupSlots) {
		r.growGroupTable(keyKind)
	}
	var h uint64
	switch keyKind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		h = vrs1HashInt64(key.i64)
	case durable.TypedColFloat64:
		h = vrs1HashInt64(int64(math.Float64bits(key.f64)))
	case durable.TypedColText:
		h = vrs1HashBytes(rawText)
	}
	pos := h & r.groupMask
	for {
		slot := r.groupSlots[pos]
		if slot.hash == 0 {
			if keyKind == durable.TypedColText {
				key.tOff = uint32(len(r.groupTextArena))
				key.tLen = uint32(len(rawText))
				r.groupTextArena = append(r.groupTextArena, rawText...)
			}
			gi := r.allocGroup(key)
			r.groupSlots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
			return gi
		}
		if slot.hash == h {
			k := &r.groupKeys[slot.groupIdx]
			match := false
			switch keyKind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				match = k.i64 == key.i64
			case durable.TypedColFloat64:
				match = k.f64 == key.f64
			case durable.TypedColText:
				match = int(k.tLen) == len(rawText) && bytes.Equal(r.groupTextArena[k.tOff:k.tOff+k.tLen], rawText)
			}
			if match {
				return int(slot.groupIdx)
			}
		}
		pos = (pos + 1) & r.groupMask
	}
}

func (r *vrs1Rows) allocGroup(key vrs1GroupKey) int {
	gi := r.numGroups
	r.numGroups++
	r.groupKeys = append(r.groupKeys, key)
	start := len(r.groupAggs)
	need := start + r.numAggOutputs
	if cap(r.groupAggs) < need {
		next := make([]vrs1AggAcc, need, max(need*2, 64))
		copy(next, r.groupAggs)
		r.groupAggs = next
	} else {
		r.groupAggs = r.groupAggs[:need]
		clear(r.groupAggs[start:need])
	}
	return gi
}

func (r *vrs1Rows) execAgg(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan, preds []vrs1BoundPred, alwaysNone bool, limit int64) error {
	r.isAgg = true
	r.numAggOutputs = len(plan.aggOutputs)
	r.resetGroupTable(plan.hasGroupBy && plan.groupKind != durable.TypedColBool)

	if alwaysNone || (plan.hasLimit && limit == 0) {
		if !plan.hasGroupBy && !(plan.hasLimit && limit == 0) {
			r.allocGroup(vrs1GroupKey{})
			r.groupOrder = append(r.groupOrder, 0)
			r.cur, r.end = 0, 1
			return nil
		}
		r.cur, r.end = 0, 0
		return nil
	}

	lo, hi, err := narrowPKRange(idx, preds)
	if err != nil {
		return err
	}
	activePreds := 0
	for i := range preds {
		if preds[i].skip {
			continue
		}
		activePreds++
	}

	// Fast native exprjit path for ungrouped aggregates and single-column int64
	// GROUP BY SUM/COUNT/AVG (handles bounded delta overlays in O(D)).
	if handled, jErr := r.tryExecVRS1AggJIT(vc, idx, delta, plan, preds, activePreds, lo, hi, limit); jErr != nil {
		return jErr
	} else if handled {
		return nil
	}

	for i := range preds {
		if preds[i].skip {
			continue
		}
		slot, err := r.loadCachedOrWorkCol(vc, idx, preds[i].col, preds[i].kind)
		if err != nil {
			return err
		}
		preds[i].bufIdx = slot
	}

	// Load needed aggregate / group columns from immutable fact cache.
	if cap(r.aggWorkIdx) < len(plan.aggOutputs) {
		r.aggWorkIdx = make([]int, len(plan.aggOutputs))
	} else {
		r.aggWorkIdx = r.aggWorkIdx[:len(plan.aggOutputs)]
	}
	r.aggGroupCol = -1
	if plan.hasGroupBy {
		slot, err := r.loadCachedOrWorkCol(vc, idx, plan.groupCol, plan.groupKind)
		if err != nil {
			return err
		}
		r.aggGroupCol = slot
	}
	for i, ao := range plan.aggOutputs {
		if ao.agg == sqlast.AggNone || ao.col < 0 {
			r.aggWorkIdx[i] = -1
			continue
		}
		slot, err := r.loadCachedOrWorkCol(vc, idx, ao.col, ao.colKind)
		if err != nil {
			return err
		}
		r.aggWorkIdx[i] = slot
	}

	// Ungrouped aggregate initializes exactly 1 group even if 0 rows match.
	if !plan.hasGroupBy {
		r.allocGroup(vrs1GroupKey{})
	}

	startRow := lo
	if delta == nil && activePreds == 0 && plan.hasGroupBy && (plan.groupKind == durable.TypedColInt64 || plan.groupKind == durable.TypedColTimestamp) {
		nextRow, handled, ferr := r.execAggInt64GroupFast(plan, lo, hi)
		if ferr != nil {
			return ferr
		}
		if handled {
			startRow = hi
		} else {
			startRow = nextRow
		}
	}

	for row := startRow; row < hi; row++ {
		if delta.BaseDead(row) {
			continue
		}
		if activePreds > 0 && !r.rowMatches(preds, row) {
			continue
		}
		gi := 0
		if plan.hasGroupBy {
			cb := &r.workCols[r.aggGroupCol]
			isNull := len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0
			var key vrs1GroupKey
			var rawGroupText []byte
			if isNull {
				key.isNull = true
			} else {
				switch plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					key.i64 = cb.ints[row]
				case durable.TypedColFloat64:
					v := cb.floats[row]
					if math.IsNaN(v) {
						return durable.ErrTableVRS1Schema
					}
					if v == 0 {
						v = 0 // canonicalize -0.0 -> +0.0
					}
					key.f64 = v
				case durable.TypedColBool:
					key.bol = cb.bools[row]
				case durable.TypedColText:
					rawGroupText = cb.tSpans[row]
				}
			}
			gi = r.ensureGroup(key, plan.groupKind, rawGroupText)
		}

		base := gi * r.numAggOutputs
		for ai, ao := range plan.aggOutputs {
			if ao.agg == sqlast.AggNone {
				continue
			}
			acc := &r.groupAggs[base+ai]
			if ao.agg == sqlast.AggCount && ao.col < 0 {
				acc.count++
				continue
			}
			cb := &r.workCols[r.aggWorkIdx[ai]]
			if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				continue
			}
			acc.count++
			switch ao.agg {
			case sqlast.AggCount:
				// already incremented
			case sqlast.AggSum, sqlast.AggAvg:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					v := cb.ints[row]
					if (acc.sumI64 > 0 && v > math.MaxInt64-acc.sumI64) || (acc.sumI64 < 0 && v < math.MinInt64-acc.sumI64) {
						return durable.ErrTableVRS1Schema // overflow -> exact JSON fallback
					}
					acc.sumI64 += v
					acc.hasVal = true
				} else {
					acc.sumF64 += cb.floats[row]
					acc.hasVal = true
				}
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v := cb.ints[row]
					if !acc.hasVal || v < acc.minI64 {
						acc.minI64 = v
						acc.hasVal = true
					}
				case durable.TypedColFloat64:
					v := cb.floats[row]
					if !acc.hasVal || v < acc.minF64 {
						acc.minF64 = v
						acc.hasVal = true
					}
				case durable.TypedColBool:
					v := cb.bools[row]
					if !acc.hasVal || (!v && acc.minBol) {
						acc.minBol = v
						acc.hasVal = true
					}
				case durable.TypedColText:
					raw := cb.tSpans[row]
					if !acc.hasVal || bytes.Compare(raw, r.groupTextArena[acc.minOff:acc.minOff+acc.minLen]) < 0 {
						acc.minOff = uint32(len(r.groupTextArena))
						acc.minLen = uint32(len(raw))
						r.groupTextArena = append(r.groupTextArena, raw...)
						acc.hasVal = true
					}
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v := cb.ints[row]
					if !acc.hasVal || v > acc.maxI64 {
						acc.maxI64 = v
						acc.hasVal = true
					}
				case durable.TypedColFloat64:
					v := cb.floats[row]
					if !acc.hasVal || v > acc.maxF64 {
						acc.maxF64 = v
						acc.hasVal = true
					}
				case durable.TypedColBool:
					v := cb.bools[row]
					if !acc.hasVal || (v && !acc.maxBol) {
						acc.maxBol = v
						acc.hasVal = true
					}
				case durable.TypedColText:
					raw := cb.tSpans[row]
					if !acc.hasVal || bytes.Compare(raw, r.groupTextArena[acc.maxOff:acc.maxOff+acc.maxLen]) > 0 {
						acc.maxOff = uint32(len(r.groupTextArena))
						acc.maxLen = uint32(len(raw))
						r.groupTextArena = append(r.groupTextArena, raw...)
						acc.hasVal = true
					}
				}
			}
		}
	}

	// Fold any live delta-overlay rows (updates + inserts).
	if delta != nil {
		if err := r.foldDeltaAggRows(idx, delta, plan, preds, activePreds, lo, hi); err != nil {
			return err
		}
	}

	r.finishAggOrder(plan, limit)
	return nil
}

func (r *vrs1Rows) finishAggOrder(plan vrs1QueryPlan, limit int64) {
	// Build output group order.
	ord := r.groupOrder[:0]
	for g := range r.numGroups {
		ord = append(ord, g)
	}
	if plan.hasOrder && len(ord) > 1 {
		outOrd := plan.orderOutputOrd
		ao := plan.aggOutputs[outOrd]
		slices.SortFunc(ord, func(ga, gb int) int {
			c := r.compareGroupOutput(ga, gb, outOrd, ao, plan.groupKind)
			if c == 0 {
				return cmp.Compare(ga, gb)
			}
			return c
		})
	}
	if plan.hasLimit && limit >= 0 && int64(len(ord)) > limit {
		ord = ord[:int(limit)]
	}
	r.groupOrder = ord
	r.cur, r.end = 0, len(ord)
}

func (r *vrs1Rows) compareGroupOutput(ga, gb, outOrd int, ao vrs1AggOutput, groupKind durable.TypedColumnKind) int {
	desc := r.plan.orderDesc
	nullsFirst := r.plan.orderNullsFirst
	if ao.agg == sqlast.AggNone {
		ka, kb := &r.groupKeys[ga], &r.groupKeys[gb]
		if ka.isNull || kb.isNull {
			if ka.isNull == kb.isNull {
				return 0
			}
			if ka.isNull == nullsFirst {
				return -1
			}
			return 1
		}
		var c int
		switch groupKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			c = cmp.Compare(ka.i64, kb.i64)
		case durable.TypedColFloat64:
			c = cmp.Compare(ka.f64, kb.f64)
		case durable.TypedColBool:
			if ka.bol != kb.bol {
				if !ka.bol {
					c = -1
				} else {
					c = 1
				}
			}
		case durable.TypedColText:
			tb := r.groupTextArena
			c = bytes.Compare(tb[ka.tOff:ka.tOff+ka.tLen], tb[kb.tOff:kb.tOff+kb.tLen])
		}
		if desc {
			return -c
		}
		return c
	}

	aa := &r.groupAggs[ga*r.numAggOutputs+outOrd]
	ab := &r.groupAggs[gb*r.numAggOutputs+outOrd]
	aNull := ao.agg != sqlast.AggCount && !aa.hasVal
	bNull := ao.agg != sqlast.AggCount && !ab.hasVal
	if aNull || bNull {
		if aNull == bNull {
			return 0
		}
		if aNull == nullsFirst {
			return -1
		}
		return 1
	}
	var c int
	switch ao.agg {
	case sqlast.AggCount:
		c = cmp.Compare(aa.count, ab.count)
	case sqlast.AggSum:
		if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
			c = cmp.Compare(aa.sumI64, ab.sumI64)
		} else {
			c = cmp.Compare(aa.sumF64, ab.sumF64)
		}
	case sqlast.AggAvg:
		var va, vb float64
		if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
			va = float64(aa.sumI64) / float64(aa.count)
			vb = float64(ab.sumI64) / float64(ab.count)
		} else {
			va = aa.sumF64 / float64(aa.count)
			vb = ab.sumF64 / float64(ab.count)
		}
		c = cmp.Compare(va, vb)
	case sqlast.AggMin:
		switch ao.colKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			c = cmp.Compare(aa.minI64, ab.minI64)
		case durable.TypedColFloat64:
			c = cmp.Compare(aa.minF64, ab.minF64)
		case durable.TypedColBool:
			if aa.minBol != ab.minBol {
				if !aa.minBol {
					c = -1
				} else {
					c = 1
				}
			}
		case durable.TypedColText:
			tb := r.groupTextArena
			c = bytes.Compare(tb[aa.minOff:aa.minOff+aa.minLen], tb[ab.minOff:ab.minOff+ab.minLen])
		}
	case sqlast.AggMax:
		switch ao.colKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			c = cmp.Compare(aa.maxI64, ab.maxI64)
		case durable.TypedColFloat64:
			c = cmp.Compare(aa.maxF64, ab.maxF64)
		case durable.TypedColBool:
			if aa.maxBol != ab.maxBol {
				if !aa.maxBol {
					c = -1
				} else {
					c = 1
				}
			}
		case durable.TypedColText:
			tb := r.groupTextArena
			c = bytes.Compare(tb[aa.maxOff:aa.maxOff+aa.maxLen], tb[ab.maxOff:ab.maxOff+ab.maxLen])
		}
	}
	if desc {
		return -c
	}
	return c
}

func (r *vrs1Rows) preparePoint(idx *durable.TableVRS1Index) error {
	r.isPoint = true
	n := len(r.plan.projCols)
	if cap(r.pointTxt) < n {
		r.pointTxt = make([][]byte, n)
		r.pointInt = make([]int64, n)
		r.pointNul = make([]bool, n)
		r.pointFlt = make([]float64, n)
		r.pointBol = make([]bool, n)
	} else {
		r.pointTxt = r.pointTxt[:n]
		r.pointInt = r.pointInt[:n]
		r.pointNul = r.pointNul[:n]
		r.pointFlt = r.pointFlt[:n]
		r.pointBol = r.pointBol[:n]
	}
	row := r.cur
	if len(r.cachedCols) == n {
		r.pointFromCache = true
		for i := range r.cachedCols {
			cb := &r.cachedCols[i]
			if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				r.pointNul[i] = true
				continue
			}
			r.pointNul[i] = false
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				r.pointInt[i] = cb.ints[row]
			case durable.TypedColFloat64:
				r.pointFlt[i] = cb.floats[row]
			case durable.TypedColBool:
				r.pointBol[i] = cb.bools[row]
			case durable.TypedColText:
				r.pointTxt[i] = cb.tSpans[row]
			default:
				return durable.ErrTableVRS1Schema
			}
		}
		return nil
	}
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	for i, col := range r.plan.projCols {
		kind := r.plan.colKinds[i]
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			v, isNull, err := idx.ReadRowInt64(col, row)
			if err != nil {
				return err
			}
			r.pointInt[i] = v
			r.pointNul[i] = isNull
		case durable.TypedColText:
			raw, isNull, err := idx.ReadRowText(r.pointTxt[i][:0], col, row, &r.scratch)
			if err != nil {
				return err
			}
			r.pointTxt[i] = raw
			r.pointNul[i] = isNull
		case durable.TypedColFloat64:
			cb := &r.cols[i]
			vals, nulls, err := idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
			if err != nil {
				return err
			}
			cb.floats, cb.nulls = vals, nulls
			r.pointNul[i] = len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
			r.pointFlt[i] = vals[row]
		case durable.TypedColBool:
			cb := &r.cols[i]
			vals, nulls, err := idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
			if err != nil {
				return err
			}
			cb.bools, cb.nulls = vals, nulls
			r.pointNul[i] = len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
			r.pointBol[i] = vals[row]
		default:
			return durable.ErrTableVRS1Schema
		}
	}
	return nil
}

func (r *vrs1Rows) prepareColumns(idx *durable.TableVRS1Index) error {
	if len(r.cachedCols) == len(r.plan.projCols) {
		return nil
	}
	n := len(r.plan.projCols)
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	for i, col := range r.plan.projCols {
		kind := r.plan.colKinds[i]
		cb := &r.cols[i]
		cb.kind = kind
		var err error
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(cb.ints[:0], cb.nulls[:0], col)
		case durable.TypedColFloat64:
			cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
		case durable.TypedColBool:
			cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
		case durable.TypedColText:
			cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0], col, &r.scratch)
		default:
			return durable.ErrTableVRS1Schema
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *vrs1Rows) materializeIntoResult(fr *fastQueryResult) (query.Cursor, error) {
	headers := r.plan.outHeaders
	if r.closed || r.cur >= r.end {
		fr.reset(headers, 0)
		return query.NewResultCursor(&fr.res)
	}
	if r.plan.shape == vrs1ShapeCountAll {
		return fr.setSingleInt64(headers, r.countVal)
	}
	numRows := r.end - r.cur
	numCols := len(headers)
	fr.reset(headers, numRows)
	cols := fr.res.Columns

	if r.isAgg {
		for outRow := range numRows {
			pos := r.cur + outRow
			gi := r.groupOrder[pos]
			base := gi * r.numAggOutputs
			for i := range numCols {
				if i >= r.numAggOutputs {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				ao := r.plan.aggOutputs[i]
				if ao.agg == sqlast.AggNone {
					k := &r.groupKeys[gi]
					if k.isNull {
						cols[i].Cells[outRow] = query.NullCell()
						continue
					}
					switch r.plan.groupKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(k.i64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(k.f64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(k.bol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[k.tOff : k.tOff+k.tLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
					continue
				}
				acc := &r.groupAggs[base+i]
				if ao.agg == sqlast.AggCount {
					cols[i].Cells[outRow] = query.Int64Cell(acc.count)
					continue
				}
				if !acc.hasVal {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				switch ao.agg {
				case sqlast.AggSum:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						cols[i].Cells[outRow] = query.Int64Cell(acc.sumI64)
					} else {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64)
					}
				case sqlast.AggAvg:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(float64(acc.sumI64) / float64(acc.count))
					} else {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64 / float64(acc.count))
					}
				case sqlast.AggMin:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(acc.minI64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.minF64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(acc.minBol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[acc.minOff : acc.minOff+acc.minLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
				case sqlast.AggMax:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(acc.maxI64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.maxF64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(acc.maxBol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[acc.maxOff : acc.maxOff+acc.maxLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
				}
			}
		}
		return query.NewResultCursor(&fr.res)
	}

	if r.isPoint {
		if len(r.cachedCells) == numCols {
			row := r.cur
			for i := range numCols {
				cols[i].Cells[0] = r.cachedCells[i][row]
			}
			return query.NewResultCursor(&fr.res)
		}
		for i := range numCols {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				cols[i].Cells[0] = query.NullCell()
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				cols[i].Cells[0] = query.Int64Cell(r.pointInt[i])
			case durable.TypedColFloat64:
				cols[i].Cells[0] = fr.appendFloat64Cell(r.pointFlt[i])
			case durable.TypedColBool:
				cols[i].Cells[0] = query.BoolCell(r.pointBol[i])
			case durable.TypedColText:
				cell, err := fr.appendTextCell(r.pointTxt[i])
				if err != nil {
					return query.Cursor{}, err
				}
				cols[i].Cells[0] = cell
			default:
				cols[i].Cells[0] = query.NullCell()
			}
		}
		return query.NewResultCursor(&fr.res)
	}

	if len(r.cachedCells) == numCols && !r.reverseSeq && !r.useRowList && !r.lateMat {
		lo, hi := r.cur, r.end
		for i := range numCols {
			copy(cols[i].Cells, r.cachedCells[i][lo:hi])
		}
		return query.NewResultCursor(&fr.res)
	}

	for i := range numCols {
		dst := cols[i].Cells
		var cb *vrs1ColBuf
		if i < len(r.cachedCols) {
			cb = &r.cachedCols[i]
		} else if i < len(r.cols) {
			cb = &r.cols[i]
		} else {
			for outRow := range numRows {
				dst[outRow] = query.NullCell()
			}
			continue
		}
		if r.lateMat && r.lateMask[i] {
			nuls := r.lateNuls[i]
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				ints := r.lateInts[i]
				for outRow := range numRows {
					pos := r.cur + outRow
					if r.reverseSeq {
						pos = r.end - 1 - outRow
					}
					if nuls[pos] {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[pos])
					}
				}
			case durable.TypedColText:
				txts := r.lateTxts[i]
				for outRow := range numRows {
					pos := r.cur + outRow
					if r.reverseSeq {
						pos = r.end - 1 - outRow
					}
					if nuls[pos] {
						dst[outRow] = query.NullCell()
						continue
					}
					cell, err := fr.appendTextCell(txts[pos])
					if err != nil {
						return query.Cursor{}, err
					}
					dst[outRow] = cell
				}
			default:
				for outRow := range numRows {
					dst[outRow] = query.NullCell()
				}
			}
			continue
		}
		nulls := cb.nulls
		hasNulls := len(nulls) != 0
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			ints := cb.ints
			if !r.reverseSeq && !r.useRowList && !hasNulls {
				base := r.cur
				for outRow := range numRows {
					dst[outRow] = query.Int64Cell(ints[base+outRow])
				}
			} else if !r.reverseSeq && !r.useRowList {
				base := r.cur
				for outRow := range numRows {
					row := base + outRow
					if (nulls[row>>3] & (1 << (uint(row) & 7))) != 0 {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[row])
					}
				}
			} else {
				for outRow := range numRows {
					var row int
					if r.reverseSeq {
						row = r.end - 1 - outRow
					} else {
						pos := r.cur + outRow
						row = pos
						if r.useRowList {
							row = r.rowList[pos]
						}
					}
					if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[row])
					}
				}
			}
		case durable.TypedColFloat64:
			floats := cb.floats
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = fr.appendFloat64Cell(floats[row])
				}
			}
		case durable.TypedColBool:
			bools := cb.bools
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = query.BoolCell(bools[row])
				}
			}
		case durable.TypedColText:
			spans := cb.tSpans
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
					continue
				}
				cell, err := fr.appendTextCell(spans[row])
				if err != nil {
					return query.Cursor{}, err
				}
				dst[outRow] = cell
			}
		default:
			for outRow := range numRows {
				dst[outRow] = query.NullCell()
			}
		}
	}
	return query.NewResultCursor(&fr.res)
}

func vrs1ShouldDeferToAutoSidecar(col *durable.Table, meta *tableMeta, idx *durable.TableVRS1Index, plan vrs1QueryPlan) bool {
	if plan.shape != vrs1ShapeAgg || plan.hasGroupBy || plan.hasLimit {
		return false
	}
	if len(plan.aggOutputs) != 1 || plan.aggOutputs[0].agg != sqlast.AggCount || plan.aggOutputs[0].col != -1 {
		return false
	}
	if len(plan.preds) != 1 || plan.preds[0].negated || plan.preds[0].exprKind != sqlast.ExprCompare || plan.preds[0].op != sqlast.OpEq {
		return false
	}
	p0 := plan.preds[0]
	if idx != nil && p0.col == idx.PKCol {
		return false
	}
	if meta == nil || meta.Schema == nil || p0.col < 0 || p0.col >= len(meta.Schema.Fields) {
		return false
	}
	sb := col.AutoSidecarBundle()
	if sb == nil || sb.Identity.Generation != col.Generation() {
		return false
	}
	colPath := meta.Schema.Fields[p0.col].Path
	switch p0.kind {
	case durable.TypedColText:
		if sb.Dict != nil {
			if _, ok := sb.Dict.Column(colPath); ok {
				return true
			}
		}
	case durable.TypedColInt64:
		if sb.Int != nil {
			if _, ok := sb.Int.Column(colPath); ok {
				return true
			}
		}
	}
	return false
}

func (r *vrs1Rows) Columns() []string { return r.plan.outHeaders }

func (r *vrs1Rows) Close() error {
	if r.closed {
		return nil
	}
	r.releaseToPool()
	return nil
}

func (r *vrs1Rows) Next(dest []sqldriver.Value) error {
	if r.closed || r.cur >= r.end {
		return io.EOF
	}
	var pos, row int
	if r.reverseSeq {
		r.end--
		pos = r.end
		row = r.end
	} else {
		pos = r.cur
		r.cur++
		row = pos
		if r.useRowList {
			row = r.rowList[pos]
		}
	}
	if r.plan.shape == vrs1ShapeCountAll {
		if len(dest) > 0 {
			dest[0] = r.countVal
		}
		return nil
	}
	if r.isAgg {
		gi := r.groupOrder[pos]
		base := gi * r.numAggOutputs
		var tsCols []sqlast.TimestampTypeKind
		if r.stmt != nil {
			tsCols = r.stmt.timestampCols
		}
		for i := range dest {
			if i >= r.numAggOutputs {
				dest[i] = nil
				continue
			}
			ao := r.plan.aggOutputs[i]
			if ao.agg == sqlast.AggNone {
				k := &r.groupKeys[gi]
				if k.isNull {
					dest[i] = nil
					continue
				}
				switch r.plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = k.i64
				case durable.TypedColFloat64:
					dest[i] = k.f64
				case durable.TypedColBool:
					dest[i] = k.bol
				case durable.TypedColText:
					raw := r.groupTextArena[k.tOff : k.tOff+k.tLen]
					if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
						if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
							dest[i] = parsed
							continue
						}
					}
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
				continue
			}
			acc := &r.groupAggs[base+i]
			if ao.agg == sqlast.AggCount {
				dest[i] = acc.count
				continue
			}
			if !acc.hasVal {
				dest[i] = nil
				continue
			}
			switch ao.agg {
			case sqlast.AggSum:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					dest[i] = acc.sumI64
				} else {
					dest[i] = acc.sumF64
				}
			case sqlast.AggAvg:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					dest[i] = float64(acc.sumI64) / float64(acc.count)
				} else {
					dest[i] = acc.sumF64 / float64(acc.count)
				}
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = acc.minI64
				case durable.TypedColFloat64:
					dest[i] = acc.minF64
				case durable.TypedColBool:
					dest[i] = acc.minBol
				case durable.TypedColText:
					raw := r.groupTextArena[acc.minOff : acc.minOff+acc.minLen]
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = acc.maxI64
				case durable.TypedColFloat64:
					dest[i] = acc.maxF64
				case durable.TypedColBool:
					dest[i] = acc.maxBol
				case durable.TypedColText:
					raw := r.groupTextArena[acc.maxOff : acc.maxOff+acc.maxLen]
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
			}
		}
		return nil
	}

	var tsCols []sqlast.TimestampTypeKind
	if r.stmt != nil {
		tsCols = r.stmt.timestampCols
	}
	if r.isPoint {
		for i := range dest {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				dest[i] = nil
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = r.pointInt[i]
			case durable.TypedColFloat64:
				dest[i] = r.pointFlt[i]
			case durable.TypedColBool:
				dest[i] = r.pointBol[i]
			case durable.TypedColText:
				raw := r.pointTxt[i]
				if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
					if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
						dest[i] = parsed
						continue
					}
				}
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			default:
				dest[i] = nil
			}
		}
		return nil
	}

	for i := range dest {
		var cb *vrs1ColBuf
		if i < len(r.cachedCols) {
			cb = &r.cachedCols[i]
		} else if i < len(r.cols) {
			cb = &r.cols[i]
		} else {
			dest[i] = nil
			continue
		}
		if r.lateMat && r.lateMask[i] {
			if r.lateNuls[i][pos] {
				dest[i] = nil
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = r.lateInts[i][pos]
			case durable.TypedColText:
				raw := r.lateTxts[i][pos]
				if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
					if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
						dest[i] = parsed
						continue
					}
				}
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			}
			continue
		}
		if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			dest[i] = nil
			continue
		}
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			dest[i] = cb.ints[row]
		case durable.TypedColFloat64:
			dest[i] = cb.floats[row]
		case durable.TypedColBool:
			dest[i] = cb.bools[row]
		case durable.TypedColText:
			raw := cb.tSpans[row]
			if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
				if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
					dest[i] = parsed
					continue
				}
			}
			if len(raw) == 0 {
				dest[i] = []byte{}
			} else {
				dest[i] = raw
			}
		default:
			dest[i] = nil
		}
	}
	return nil
}
