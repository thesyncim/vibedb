package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// vrs1AutoBuildMinRows gates automatic VRS1 sidecar builds during live reads
// so tiny tables pay zero build overhead while real tables automatically get
// zero-JSON columnar point reads, range scans, and projected scans.
const vrs1AutoBuildMinRows uint64 = 128

// compileTableVRS1Schema derives a TypedTupleSchema for an eligible fixed-schema
// SQL table. Tables with JSON/JSONB, OBJECT/ARRAY, NUMERIC/DECIMAL/MONEY,
// nested paths, or mixed union types cleanly return ok=false and continue on
// the standard JSON path.
func compileTableVRS1Schema(meta *tableMeta) (schema *durable.TypedTupleSchema, pkCol int, names []string, ok bool) {
	if meta == nil || meta.Schema == nil || len(meta.Schema.Fields) == 0 || len(meta.Schema.Fields) > durable.MaxTypedTupleColumns {
		return nil, -1, nil, false
	}
	if meta.isMaterializedView() || meta.isUnpopulatedMatView() {
		return nil, -1, nil, false
	}
	if len(meta.PrimaryKeys) > 1 {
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
			return nil, -1, nil, false
		}
		if meta.PrimaryKey != "" && f.Path == meta.PrimaryKey && kind == durable.TypedColInt64 {
			pkCol = i
		}
		specs = append(specs, durable.TypedColumnSpec{Name: name, Kind: kind})
		names = append(names, name)
	}
	compiled, err := durable.CompileTypedTupleSchema(specs)
	if err != nil {
		return nil, -1, nil, false
	}
	return compiled, pkCol, names, true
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
	snap, err := col.Snapshot()
	db.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	defer snap.Close()

	schema, pkCol, _, ok := compileTableVRS1Schema(meta)
	if !ok {
		return nil, nil
	}
	idx, err := durable.BuildTableVRS1FromSnapshot(snap, schema, pkCol)
	if err != nil {
		return nil, err
	}
	col.AttachVRS1(idx)
	return idx, nil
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
)

type stmtVRS1Cache struct {
	meta     *tableMeta
	schema   *durable.TypedTupleSchema
	pkCol    int
	colNames []string
	plan     vrs1QueryPlan
	eligible bool
}

type vrs1QueryPlan struct {
	shape      vrs1QueryShape
	tableName  string
	projCols   []int // VRS1 schema column ordinals in SELECT output order
	outHeaders []string
	pkOp1      sqlast.Operand
	pkOp2      sqlast.Operand
	isStar     bool
	colKinds   []durable.TypedColumnKind
}

func (s *stmt) matchVRS1Query(t *table, schema *durable.TypedTupleSchema, pkCol int, colNames []string) (vrs1QueryPlan, bool) {
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return vrs1QueryPlan{}, false
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Distinct || sel.DistinctGrouped ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Query != nil ||
		len(sel.GroupBy) != 0 || sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.Set != nil || sel.LockMode != 0 || sel.Correlation != nil {
		return vrs1QueryPlan{}, false
	}
	if len(sel.Columns) == 0 {
		return vrs1QueryPlan{}, false
	}

	plan := vrs1QueryPlan{tableName: sel.From[0].Name}

	// Fast COUNT(*) shape.
	if len(sel.Columns) == 1 && sel.Where == nil &&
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

	// Reject any aggregate/window/scalar projection for row shapes.
	if len(sel.Columns) == 1 && sel.Columns[0].Path != nil && len(sel.Columns[0].Path.Segments) == 0 &&
		sel.Columns[0].Agg == sqlast.AggNone && sel.Columns[0].Window == nil && sel.Columns[0].Scalar == nil {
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
			if rc.Agg != sqlast.AggNone || rc.Window != nil || rc.Scalar != nil || rc.Path == nil || len(rc.Path.Segments) != 1 || rc.Path.Segments[0].IsIndex {
				return vrs1QueryPlan{}, false
			}
			colName := rc.Path.Segments[0].Key
			found := -1
			for ci, n := range colNames {
				if n == colName {
					found = ci
					break
				}
			}
			if found < 0 {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(found)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			plan.projCols[i] = found
			plan.colKinds[i] = kind
		}
		plan.outHeaders = s.query.Columns()
	}
	if len(plan.outHeaders) != len(plan.projCols) {
		return vrs1QueryPlan{}, false
	}

	if sel.Where == nil {
		plan.shape = vrs1ShapeScan
		return plan, true
	}
	if pkCol < 0 || sel.Where.Path == nil || len(sel.Where.Path.Segments) != 1 || sel.Where.Path.Segments[0].IsIndex {
		return vrs1QueryPlan{}, false
	}
	if sel.Where.Path.Segments[0].Key != colNames[pkCol] || sel.Where.RightPath != nil || sel.Where.Negated {
		return vrs1QueryPlan{}, false
	}
	switch sel.Where.Kind {
	case sqlast.ExprCompare:
		if sel.Where.Op != sqlast.OpEq {
			return vrs1QueryPlan{}, false
		}
		plan.shape = vrs1ShapePointPK
		plan.pkOp1 = sel.Where.Value
		return plan, true
	case sqlast.ExprBetween:
		if len(sel.Where.List) != 2 {
			return vrs1QueryPlan{}, false
		}
		plan.shape = vrs1ShapeRangePK
		plan.pkOp1 = sel.Where.List[0]
		plan.pkOp2 = sel.Where.List[1]
		return plan, true
	default:
		return vrs1QueryPlan{}, false
	}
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
	c.db.mu.RLock()
	t := c.db.tables[tableName]
	if t == nil || t.collection == nil || t.meta == nil || t.meta.isUnpopulatedMatView() || t.meta.isMaterializedView() {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	col := t.collection
	meta := t.meta
	idx := col.AttachedVRS1Live()
	var needAutoBuild bool
	if idx == nil && col.Len() >= vrs1AutoBuildMinRows {
		needAutoBuild = true
	}
	c.db.mu.RUnlock()

	if idx == nil && !needAutoBuild {
		return nil, false, nil
	}
	var schema *durable.TypedTupleSchema
	var pkCol int
	var plan vrs1QueryPlan
	if vc := s.vrs1Cache; vc != nil && vc.meta == meta {
		if !vc.eligible {
			return nil, false, nil
		}
		schema, pkCol, plan = vc.schema, vc.pkCol, vc.plan
	} else {
		compiledSchema, compiledPK, colNames, ok := compileTableVRS1Schema(meta)
		if !ok {
			s.vrs1Cache = &stmtVRS1Cache{meta: meta, eligible: false}
			return nil, false, nil
		}
		matchedPlan, matched := s.matchVRS1Query(t, compiledSchema, compiledPK, colNames)
		if !matched {
			s.vrs1Cache = &stmtVRS1Cache{meta: meta, eligible: false}
			return nil, false, nil
		}
		s.vrs1Cache = &stmtVRS1Cache{
			meta:     meta,
			schema:   compiledSchema,
			pkCol:    compiledPK,
			colNames: colNames,
			plan:     matchedPlan,
			eligible: true,
		}
		schema, pkCol, plan = compiledSchema, compiledPK, matchedPlan
	}

	// Enforce identical validation & RBAC contract as queryRowsCandidates.
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		clear(args)
		return nil, true, err
	}
	if err := s.coerceArgs(args); err != nil {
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

	if idx == nil {
		snap, err := col.Snapshot()
		if err != nil {
			return nil, false, nil
		}
		built, bErr := durable.BuildTableVRS1FromSnapshot(snap, schema, pkCol)
		_ = snap.Close()
		if bErr != nil {
			return nil, false, nil
		}
		col.AttachVRS1(built)
		idx = built
	}

	// Re-check snapshot identity after any auto-build (concurrent write fallback).
	if !idx.MatchesTableState(col) {
		return nil, false, nil
	}

	switch plan.shape {
	case vrs1ShapeCountAll:
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, 1)
		r.countVal = int64(idx.RowCount)
		c.open = true
		return r, true, nil

	case vrs1ShapePointPK:
		pkVal, ok := extractVRS1Int64Operand(plan.pkOp1, args)
		clear(args)
		if !ok || idx.PKCol < 0 {
			return nil, false, nil
		}
		row, found, err := idx.LookupInt64Key(pkVal)
		if err != nil {
			return nil, false, nil
		}
		r := vrs1RowsPool.Get().(*vrs1Rows)
		if !found {
			r.reset(c, s, idx, plan, 0, 0)
			c.open = true
			return r, true, nil
		}
		r.reset(c, s, idx, plan, row, row+1)
		if err := r.preparePoint(idx); err != nil {
			vrs1RowsPool.Put(r)
			return nil, false, nil
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeRangePK:
		loVal, ok1 := extractVRS1Int64Operand(plan.pkOp1, args)
		hiVal, ok2 := extractVRS1Int64Operand(plan.pkOp2, args)
		clear(args)
		if !ok1 || !ok2 || idx.PKCol < 0 {
			return nil, false, nil
		}
		lo, hi, err := idx.LookupInt64Range(loVal, hiVal)
		if err != nil {
			return nil, false, nil
		}
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, lo, hi)
		if lo < hi {
			if err := r.prepareColumns(idx); err != nil {
				vrs1RowsPool.Put(r)
				return nil, false, nil
			}
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeScan:
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, idx.RowCount)
		if idx.RowCount > 0 {
			if err := r.prepareColumns(idx); err != nil {
				vrs1RowsPool.Put(r)
				return nil, false, nil
			}
		}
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
	countVal int64
	scratch  storeio.VRT1StripeScratch
	cols     []vrs1ColBuf
	pointTxt [][]byte
	pointInt []int64
	pointNul []bool
	pointFlt []float64
	pointBol []bool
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
	r.countVal = 0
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
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	row := r.cur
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

func (r *vrs1Rows) Columns() []string { return r.plan.outHeaders }

func (r *vrs1Rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if r.conn != nil {
		r.conn.open = false
	}
	r.conn = nil
	r.stmt = nil
	r.idx = nil
	vrs1RowsPool.Put(r)
	return nil
}

func (r *vrs1Rows) Next(dest []sqldriver.Value) error {
	if r.closed || r.cur >= r.end {
		return io.EOF
	}
	row := r.cur
	r.cur++
	if r.plan.shape == vrs1ShapeCountAll {
		if len(dest) > 0 {
			dest[0] = r.countVal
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
		if i >= len(r.cols) {
			dest[i] = nil
			continue
		}
		cb := &r.cols[i]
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
