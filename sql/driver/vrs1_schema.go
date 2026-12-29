package driver

import (
	"strings"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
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

// compileVRS1Schema derives a TypedTupleSchema for an eligible fixed-schema
// SQL table. Tables with JSON/JSONB, OBJECT/ARRAY, NUMERIC/DECIMAL/MONEY,
// nested paths, or mixed union types cleanly return ok=false and continue on
// the standard JSON path.
func (meta *tableMeta) compileTypedColumnSchema(strictFloat bool) (schema *durable.TypedTupleSchema, pkCol int, names []string, ok bool) {
	if meta == nil || !meta.tableCaps().Has(TableCapVRS1Eligible) {
		return nil, -1, nil, false
	}
	specs := make([]durable.TypedColumnSpec, 0, len(meta.Schema.Fields))
	names = make([]string, 0, len(meta.Schema.Fields))
	pkCol = -1
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if name == "" || strings.Contains(name, "/") || strings.Contains(name, "~") || f.ExactNumeric {
			return nil, -1, nil, false
		}
		var fold foldBuffer
		sqlTypeUpper := fold.upper(strings.TrimSpace(f.SQLType))
		if sqlTypeUpper == "JSON" || sqlTypeUpper == "JSONB" {
			return nil, -1, nil, false
		}
		mask := store.SchemaType(f.Types) &^ store.SchemaNull
		var kind durable.TypedColumnKind
		switch mask {
		case store.SchemaInteger:
			kind = durable.TypedColInt64
		case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
			if strictFloat {
				switch sqlTypeUpper {
				case "FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DOUBLE PRECISION":
				default:
					// Bare SQL NUMBER holds arbitrary/exact >2^53 integers; stay on JSON.
					return nil, -1, nil, false
				}
			}
			kind = durable.TypedColFloat64
		case store.SchemaBool:
			kind = durable.TypedColBool
		case store.SchemaString:
			kind = durable.TypedColText
		default:
			if sqlTypeUpper == "TSVECTOR" {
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

func (meta *tableMeta) compileVRS1Schema() (schema *durable.TypedTupleSchema, pkCol int, names []string, ok bool) {
	return meta.compileTypedColumnSchema(false)
}

func (meta *tableMeta) vrs1ColumnIsTemporal(col int) bool {
	if meta == nil || meta.Schema == nil || col < 0 || col >= len(meta.Schema.Fields) {
		return false
	}
	var fold foldBuffer
	t := fold.upper(strings.TrimSpace(meta.Schema.Fields[col].SQLType))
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
	t := db.tables.get(tableName)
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

	schema, pkCol, _, ok := meta.compileVRS1Schema()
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
	t := db.tables.get(tableName)
	if t == nil || t.collection == nil {
		db.mu.RUnlock()
		return nil
	}
	col := t.collection
	db.mu.RUnlock()
	return col.AttachedVRS1Live()
}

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

func (vc *stmtVRS1Cache) ensureFactCacheMode(idx *durable.TableVRS1Index, nonBlocking bool) (bool, error) {
	if vc.factCacheOwner == idx && vc.factCache != nil && (!nonBlocking || len(vc.projCols) == len(vc.plan.projCols)) {
		return true, nil
	}
	fc := getOrBuildVRS1FactCache(idx)
	n := len(vc.plan.projCols)
	if cap(vc.projCols) < n {
		vc.projCols = make([]vrs1ColBuf, n)
	} else {
		vc.projCols = vc.projCols[:n]
	}
	for i, col := range vc.plan.projCols {
		var cb *vrs1ColBuf
		var ok bool
		var err error
		if nonBlocking {
			cb, ok, err = fc.getColTry(col, vc.plan.colKinds[i])
		} else {
			cb, err = fc.getCol(col, vc.plan.colKinds[i])
			ok = true
		}
		if err != nil || !ok {
			vc.factCacheOwner = nil
			vc.factCache = nil
			clear(vc.projCols)
			return false, err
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
	return true, nil
}

func (vc *stmtVRS1Cache) ensureFactCache(idx *durable.TableVRS1Index) error {
	_, err := vc.ensureFactCacheMode(idx, false)
	return err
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

func (vc *stmtVRS1Cache) lookupPK(idx *durable.TableVRS1Index, pkVal int64, allowDense bool) (int, bool, error) {
	if allowDense && vc.ensureDensePK(idx) {
		row, found := vc.lookupDensePK(pkVal)
		return row, found, nil
	}
	return idx.LookupInt64Key(pkVal)
}

func (vc *stmtVRS1Cache) lookupPKRange(idx *durable.TableVRS1Index, loVal, hiVal int64, allowDense bool) (int, int, error) {
	if allowDense && vc.ensureDensePK(idx) {
		lo, hi := vc.lookupDensePKRange(loVal, hiVal)
		return lo, hi, nil
	}
	return idx.LookupInt64Range(loVal, hiVal)
}

func projectVRS1ColInto(cb *vrs1ColBuf, idx *durable.TableVRS1Index, col int, kind durable.TypedColumnKind, scratch *storeio.VRT1StripeScratch, reset bool) error {
	cb.kind = kind
	var (
		ints   []int64
		floats []float64
		bools  []bool
		tBytes []byte
		tSpans [][]byte
		nulls  []byte
		err    error
	)
	if reset {
		ints, floats, bools, tBytes, tSpans, nulls = cb.ints[:0], cb.floats[:0], cb.bools[:0], cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0]
	}
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(ints, nulls, col)
	case durable.TypedColFloat64:
		cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(floats, nulls, col, scratch)
	case durable.TypedColBool:
		cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(bools, nulls, col)
	case durable.TypedColText:
		cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(tBytes, tSpans, nulls, col, scratch)
	default:
		return durable.ErrTableVRS1Schema
	}
	return err
}

func vrs1IsSimpleASCIIJSON(s []byte) bool {
	for _, b := range s {
		if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
			return false
		}
	}
	return true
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
				if vrs1IsSimpleASCIIJSON(s) {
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
				if vrs1IsSimpleASCIIJSON(raw) {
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
