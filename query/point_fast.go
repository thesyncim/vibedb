package query

import (
	"bytes"
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	maxDirectPointColumns = 32
	maxDirectPointWhere   = 8
	directPointHashSlots  = 64
)

// directPointProgram is an immutable prepare-time plan for a single-table
// primary-key equality point SELECT (single or composite PK up to 8 columns)
// projecting up to 8 top-level fields:
//
//	SELECT col1[, col2...] FROM tbl WHERE keyCol1 = ? [AND keyCol2 = ? ...]
//
// When executed against a storage-validated raw document (sourceValidatedRaw),
// it scans the flat JSON object once with zero allocations, verifies exact
// equality on keyCol against the bound argument, and writes the projected
// cells directly into Exec.Result — bypassing per-call AST lowering, plan
// compilation, VibeJSON tape building, and chunkArena allocation. Any escape,
// nested value on a referenced key, duplicate referenced key, type mismatch,
// missing key, or non-equality falls back to the full Statement engine.
type directPointProgram struct {
	whereKey     string
	whereParam   int
	paramType    ParameterType
	whereCount   int
	whereKeys    [maxDirectPointWhere]string
	whereParams  [maxDirectPointWhere]int
	whereTypes   [maxDirectPointWhere]ParameterType
	colCount     int
	projKeys     [maxDirectPointColumns]string
	projHeaders  [maxDirectPointColumns]string
	hasProjIndex bool
	projIndex    [directPointHashSlots]int8
}

func directPointKeyHash(s string) uint32 {
	h := uint32(2166136261)
	for i := range len(s) {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return (h ^ (h >> 16)) & (directPointHashSlots - 1)
}

func (prog *directPointProgram) buildProjIndex() {
	n := prog.colCount
	if n <= 4 || n > maxDirectPointColumns {
		prog.hasProjIndex = false
		return
	}
	for i := range prog.projIndex {
		prog.projIndex[i] = -1
	}
	for i := range n {
		k := prog.projKeys[i]
		slot := directPointKeyHash(k)
		for prog.projIndex[slot] >= 0 {
			if prog.projKeys[prog.projIndex[slot]] == k {
				// Duplicate projected column: fall back to bitmask scan.
				prog.hasProjIndex = false
				return
			}
			slot = (slot + 1) & (directPointHashSlots - 1)
		}
		prog.projIndex[slot] = int8(i)
	}
	prog.hasProjIndex = true
}

func (prog *directPointProgram) lookupProjIndex(key string) int {
	slot := directPointKeyHash(key)
	for {
		idx := prog.projIndex[slot]
		if idx < 0 {
			return -1
		}
		if prog.projKeys[idx] == key {
			return int(idx)
		}
		slot = (slot + 1) & (directPointHashSlots - 1)
	}
}

func collectDirectPointWhere(s *Statement, expr *sqlast.Expr, dst *directPointProgram) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprAnd {
		if expr.Negated || len(expr.Kids) == 0 {
			return false
		}
		for _, kid := range expr.Kids {
			if !collectDirectPointWhere(s, kid, dst) {
				return false
			}
		}
		return true
	}
	if expr.Kind != sqlast.ExprCompare || expr.Op != sqlast.OpEq || expr.Negated ||
		expr.RightPath != nil || expr.Subquery != nil || expr.Path == nil ||
		len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex || expr.Path.JSONStep ||
		expr.Agg != sqlast.AggNone {
		return false
	}
	if dst.whereCount >= maxDirectPointWhere {
		return false
	}
	key := expr.Path.Segments[0].Key
	for i := range dst.whereCount {
		if dst.whereKeys[i] == key {
			return false
		}
	}
	var pIdx = -1
	var pt ParameterType
	switch expr.Value.Kind {
	case sqlast.OperandParam:
		if expr.Value.Ordinal < 0 || expr.Value.Ordinal >= s.params {
			return false
		}
		pIdx = expr.Value.Ordinal
		if pIdx < len(s.paramTypes) && s.paramTypes[pIdx] != ParameterTypeUnspecified {
			pt = s.paramTypes[pIdx]
		}
	case sqlast.OperandNumber, sqlast.OperandString, sqlast.OperandBool:
	default:
		return false
	}
	idx := dst.whereCount
	dst.whereKeys[idx] = key
	dst.whereParams[idx] = pIdx
	dst.whereTypes[idx] = pt
	dst.whereCount++
	return true
}

func (s *Statement) canCompileDirectPointBase() bool {
	if s == nil || s.tree == nil || s.nested != nil || s.distinctOn != nil || s.extAgg != nil || s.tablePlan != nil {
		return false
	}
	if s.hasLimit || s.driverLimit || s.offset != 0 || s.subqueryLimit != 0 || s.requiresCatalog || s.correlation != nil {
		return false
	}
	if len(s.having.nodes) != 0 || s.UsesFullText() {
		return false
	}
	t := s.tree
	if t.With != nil || t.Set != nil || t.Distinct || t.LockMode != sqlast.RowLockNone || t.GroupBy != nil || t.Having != nil ||
		len(t.Windows) != 0 || len(t.OrderBy) != 0 || t.Limit != nil || t.Offset != nil {
		return false
	}
	if len(t.From) != 1 || t.From[0].Kind != sqlast.RelationTable || t.From[0].Name == "" || t.Where == nil {
		return false
	}
	n := len(t.Columns)
	return n > 0 && n <= maxDirectPointColumns && s.outputs == n && len(s.names) == n
}

func collectDirectPointProjKeys(t *sqlast.SelectStmt, n int, dst *[maxDirectPointColumns]string) bool {
	for i := range n {
		c := &t.Columns[i]
		if c.Agg != sqlast.AggNone || c.AggDistinct || c.AggFilter != nil || len(c.AggOrder) != 0 ||
			c.Window != nil || c.Scalar != nil || c.Path == nil ||
			len(c.Path.Segments) != 1 || c.Path.Segments[0].IsIndex || c.Path.JSONStep {
			return false
		}
		dst[i] = c.Path.Segments[0].Key
	}
	return true
}

func (s *Statement) compileDirectPointProgram(dst *directPointProgram) bool {
	if !s.canCompileDirectPointBase() {
		return false
	}
	t := s.tree
	n := len(t.Columns)
	var prog directPointProgram
	prog.colCount = n
	if !collectDirectPointProjKeys(t, n, &prog.projKeys) {
		return false
	}
	if !collectDirectPointWhere(s, t.Where, &prog) || prog.whereCount == 0 {
		return false
	}
	// Preserve single-PK param requirement for existing single-PK callers.
	if prog.whereCount == 1 && prog.whereParams[0] < 0 {
		return false
	}
	prog.whereKey = prog.whereKeys[0]
	prog.whereParam = prog.whereParams[0]
	prog.paramType = prog.whereTypes[0]
	for i := range n {
		prog.projHeaders[i] = s.names[i]
	}
	prog.buildProjIndex()
	*dst = prog
	return true
}

func (s *Statement) compileDirectInPointProgram(dst *directPointProgram) bool {
	if !s.canCompileDirectPointBase() {
		return false
	}
	t := s.tree
	w := t.Where
	if w.Kind != sqlast.ExprIn || w.Negated || w.RightPath != nil || w.Subquery != nil ||
		w.Path == nil || len(w.Path.Segments) != 1 || w.Path.Segments[0].IsIndex || w.Path.JSONStep || w.Agg != sqlast.AggNone {
		return false
	}
	n := len(t.Columns)
	if !collectDirectPointProjKeys(t, n, &dst.projKeys) {
		return false
	}
	dst.whereKey = w.Path.Segments[0].Key
	dst.colCount = n
	return true
}

// IsDirectPoint reports whether s has a compiled zero-alloc direct point
// projection program (SELECT col1[, col2...] FROM tbl WHERE keyCol1 = ? [AND ...]).
func (s *Statement) IsDirectPoint() bool {
	return s != nil && s.hasDirectPoint
}

// DirectPointSpec returns the equality key, placeholder ordinal, and projected
// column names of a compiled single-column direct point SELECT.
func (s *Statement) DirectPointSpec() (whereKey string, whereParam int, projKeys []string, ok bool) {
	if s == nil || !s.hasDirectPoint || s.directPoint.whereCount != 1 {
		return "", 0, nil, false
	}
	p := &s.directPoint
	return p.whereKey, p.whereParam, p.projKeys[:p.colCount], true
}

// DirectPointWhereCount returns the number of equality predicates in the
// compiled direct point SELECT (1 for single PK, 2..8 for composite PK).
func (s *Statement) DirectPointWhereCount() int {
	if s == nil || !s.hasDirectPoint {
		return 0
	}
	return s.directPoint.whereCount
}

// DirectPointProjKeys returns the projected top-level column names of the
// compiled direct point SELECT.
func (s *Statement) DirectPointProjKeys() []string {
	if s == nil || !s.hasDirectPoint {
		return nil
	}
	p := &s.directPoint
	return p.projKeys[:p.colCount]
}

func (prog *directPointProgram) validateAllParams(args []any) bool {
	for i := range prog.whereCount {
		pIdx := prog.whereParams[i]
		if pIdx < 0 {
			continue
		}
		if pIdx >= len(args) || !directPointEmptyArgValid(prog.whereTypes[i], args[pIdx]) {
			return false
		}
	}
	return true
}

// FillDirectPointEmpty populates an empty 0-row Exec.Result for an authoritative
// primary-key miss without invoking the full statement executor. Returns
// (Cursor{}, false, nil) if any bound parameter requires fallback error/coercion
// handling by the general executor.
func (s *Statement) FillDirectPointEmpty(e *Exec, args []any) (Cursor, bool, error) {
	if s == nil || !s.hasDirectPoint || e == nil || e.Result.rootIntermediateActive {
		return Cursor{}, false, nil
	}
	if e.Options.Cancel != nil && e.Options.Cancel.Canceled() {
		return Cursor{}, false, nil
	}
	prog := &s.directPoint
	if len(args) != s.params || !prog.validateAllParams(args) {
		return Cursor{}, false, nil
	}
	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return Cursor{}, true, limitErr
	}
	e.clearBorrowedViews()
	res := &e.Result
	res.borrowed = resultBorrow{}
	res.beginResultBudget(resultRows, resultBytes)
	prepareEmptyColumns(res, prog.projHeaders[:prog.colCount])
	res.RowCount = 0
	e.Stats = ExecStats{Workers: 1}
	e.Options.EngineStats.SetEngine(ExplainEngineDirectPoint)
	return s.cursor(res), true, nil
}

func directPointIntArgOK(pt ParameterType, v int64) bool {
	switch pt {
	case ParameterTypeUnspecified, ParameterTypeInt8:
		return true
	case ParameterTypeInt4:
		return v == int64(int32(v))
	case ParameterTypeInt2:
		return v == int64(int16(v))
	default:
		return false
	}
}

func directPointEmptyArgValid(pt ParameterType, arg any) bool {
	if arg == nil {
		return true
	}
	switch v := arg.(type) {
	case int64:
		return directPointIntArgOK(pt, v)
	case *int64:
		return v == nil || directPointIntArgOK(pt, *v)
	case float64:
		return pt == ParameterTypeUnspecified
	case *float64:
		return v == nil || pt == ParameterTypeUnspecified
	case string:
		return pt == ParameterTypeUnspecified || parameterTypeIsString(pt)
	case *string:
		return v == nil || pt == ParameterTypeUnspecified || parameterTypeIsString(pt)
	case bool:
		return pt == ParameterTypeUnspecified || pt == ParameterTypeBool
	case *bool:
		return v == nil || pt == ParameterTypeUnspecified || pt == ParameterTypeBool
	default:
		return false
	}
}

func directPointColumnarWhereMatch(pt ParameterType, whereCol *columnbatch.Column, arg any) bool {
	if whereCol.IsNull(0) || arg == nil {
		return false
	}
	switch v := arg.(type) {
	case int64:
		if !directPointIntArgOK(pt, v) {
			return false
		}
		return whereCol.Type == columnbatch.TypeInt64 && whereCol.I64[0] == v
	case *int64:
		if v == nil || !directPointIntArgOK(pt, *v) {
			return false
		}
		return whereCol.Type == columnbatch.TypeInt64 && whereCol.I64[0] == *v
	case float64:
		if pt != ParameterTypeUnspecified || math.IsNaN(v) {
			return false
		}
		if whereCol.Type == columnbatch.TypeFloat64 {
			return whereCol.F64[0] == v
		}
		return false
	case *float64:
		if v == nil || pt != ParameterTypeUnspecified || math.IsNaN(*v) {
			return false
		}
		if whereCol.Type == columnbatch.TypeFloat64 {
			return whereCol.F64[0] == *v
		}
		return false
	case string:
		if pt != ParameterTypeUnspecified && !parameterTypeIsString(pt) {
			return false
		}
		return whereCol.Type == columnbatch.TypeBytes && bytes.Equal(whereCol.Bytes(0), byteview.Bytes(v))
	case *string:
		if v == nil || (pt != ParameterTypeUnspecified && !parameterTypeIsString(pt)) {
			return false
		}
		return whereCol.Type == columnbatch.TypeBytes && bytes.Equal(whereCol.Bytes(0), byteview.Bytes(*v))
	case bool:
		if pt != ParameterTypeUnspecified && pt != ParameterTypeBool {
			return false
		}
		return whereCol.Type == columnbatch.TypeBool && whereCol.Bool(0) == v
	case *bool:
		if v == nil || (pt != ParameterTypeUnspecified && pt != ParameterTypeBool) {
			return false
		}
		return whereCol.Type == columnbatch.TypeBool && whereCol.Bool(0) == *v
	default:
		return false
	}
}

// DirectInPointSpec reports whether s is a single-table primary-key IN query
// with no GROUP BY/ORDER BY/LIMIT/DISTINCT/aggregates projecting 1..32 simple
// top-level columns. The returned slice is backed by immutable prepare-time
// metadata on s and must not be mutated.
func (s *Statement) DirectInPointSpec() (whereKey string, projKeys []string, ok bool) {
	if s == nil || !s.hasDirectInPoint {
		return "", nil, false
	}
	p := &s.directPoint
	return p.whereKey, p.projKeys[:p.colCount], true
}

// FillDirectMultiPointColumnar populates Exec.Result directly from a multi-row
// projected columnbatch.Batch produced by leaf-sorted columnar IN probes, with
// zero JSON encoding or vibejson re-parsing.
func (s *Statement) FillDirectMultiPointColumnar(
	e *Exec,
	batch *columnbatch.Batch,
	projPos []int,
	args []any,
) (Cursor, bool, error) {
	if s == nil || s.tree == nil || e == nil || e.Result.rootIntermediateActive {
		return Cursor{}, false, nil
	}
	if e.Options.Cancel != nil && e.Options.Cancel.Canceled() {
		return Cursor{}, false, nil
	}
	nCols := s.outputs
	if len(args) != s.params || batch == nil || nCols <= 0 || nCols > maxDirectPointColumns ||
		len(s.names) != nCols || len(projPos) < nCols {
		return Cursor{}, false, nil
	}
	rows := batch.Rows
	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return Cursor{}, true, limitErr
	}
	if resultRows >= 0 && rows > resultRows {
		return Cursor{}, false, nil
	}
	var used int64
	for i := range nCols {
		pIdx := projPos[i]
		if pIdx < 0 || pIdx >= len(batch.Cols) {
			return Cursor{}, false, nil
		}
		col := &batch.Cols[pIdx]
		switch col.Type {
		case columnbatch.TypeInt64:
			used += int64(rows) * 20
		case columnbatch.TypeFloat64:
			for r := range rows {
				if !col.IsNull(r) {
					f := col.F64[r]
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return Cursor{}, false, nil
					}
				}
			}
			used += int64(rows) * 24
		case columnbatch.TypeDecimal:
			used += int64(rows) * 24
		case columnbatch.TypeBool:
			used += int64(rows) * int64(len(nullBytes))
		case columnbatch.TypeBytes:
			for r := range rows {
				if col.IsNull(r) {
					used += int64(len(nullBytes))
				} else {
					used += int64(len(col.Bytes(r)))
				}
			}
		default:
			return Cursor{}, false, nil
		}
	}
	if resultBytes >= 0 && used > resultBytes {
		return Cursor{}, false, nil
	}
	e.clearBorrowedViews()
	res := &e.Result
	res.borrowed = resultBorrow{}
	res.fileData.reset()
	res.beginResultBudget(resultRows, resultBytes)
	prepareMultiRowColumns(res, s.names, rows)
	for i := range nCols {
		srcCol := &batch.Cols[projPos[i]]
		dstCells := res.Columns[i].Cells
		hasNulls := srcCol.HasNulls()
		switch srcCol.Type {
		case columnbatch.TypeInt64:
			vals := srcCol.I64
			if !hasNulls {
				for r := range rows {
					dstCells[r] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[r])}
				}
			} else {
				for r := range rows {
					if srcCol.IsNull(r) {
						dstCells[r] = nullCell()
					} else {
						dstCells[r] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[r])}
					}
				}
			}
		case columnbatch.TypeFloat64:
			vals := srcCol.F64
			if !hasNulls {
				for r := range rows {
					dstCells[r] = Cell{kind: TypeNumber, word: math.Float64bits(vals[r])}
				}
			} else {
				for r := range rows {
					if srcCol.IsNull(r) {
						dstCells[r] = nullCell()
					} else {
						dstCells[r] = Cell{kind: TypeNumber, word: math.Float64bits(vals[r])}
					}
				}
			}
		case columnbatch.TypeBool:
			if !hasNulls {
				for r := range rows {
					dstCells[r] = columnarBoolCell(srcCol.Bool(r))
				}
			} else {
				for r := range rows {
					if srcCol.IsNull(r) {
						dstCells[r] = nullCell()
					} else {
						dstCells[r] = columnarBoolCell(srcCol.Bool(r))
					}
				}
			}
		case columnbatch.TypeDecimal:
			vals := srcCol.I64
			scale := srcCol.Scale
			for r := range rows {
				if hasNulls && srcCol.IsNull(r) {
					dstCells[r] = nullCell()
				} else {
					dstCells[r] = columnarDecimalCell(vals[r], scale, res)
				}
			}
		case columnbatch.TypeBytes:
			if !hasNulls {
				for r := range rows {
					copied := res.fileData.appendBytes(srcCol.Bytes(r))
					dstCells[r] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			} else {
				for r := range rows {
					if srcCol.IsNull(r) {
						dstCells[r] = nullCell()
					} else {
						copied := res.fileData.appendBytes(srcCol.Bytes(r))
						dstCells[r] = Cell{kind: TypeString, text: byteview.String(copied)}
					}
				}
			}
		default:
			for r := range rows {
				dstCells[r] = nullCell()
			}
		}
	}
	res.RowCount = rows
	e.Stats = ExecStats{
		Workers:       1,
		RowsTotal:     uint64(rows),
		RowsScanned:   uint64(rows),
		CandidateRows: uint64(rows),
		PeakBatchRows: rows,
	}
	e.Options.EngineStats.SetEngine(ExplainEngineDirectPoint)
	return s.cursor(res), true, nil
}

func validateDirectPointColumnarBudget(batch *columnbatch.Batch, projPos []int, nCols int, resultBytes int64) bool {
	var used int64
	for i := range nCols {
		pIdx := projPos[i]
		if pIdx < 0 || pIdx >= len(batch.Cols) {
			return false
		}
		col := &batch.Cols[pIdx]
		switch col.Type {
		case columnbatch.TypeInt64:
			used += 20
		case columnbatch.TypeFloat64:
			if !col.IsNull(0) {
				f := col.F64[0]
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return false
				}
			}
			used += 24
		case columnbatch.TypeDecimal:
			used += 24
		case columnbatch.TypeBool:
			used += int64(len(nullBytes))
		case columnbatch.TypeBytes:
			if col.IsNull(0) {
				used += int64(len(nullBytes))
			} else {
				used += int64(len(col.Bytes(0)))
			}
		default:
			return false
		}
	}
	return resultBytes < 0 || used <= resultBytes
}

func fillDirectPointColumnarResult(
	s *Statement,
	e *Exec,
	batch *columnbatch.Batch,
	projPos []int,
	headers []string,
	resultRows int,
	resultBytes int64,
) Cursor {
	e.clearBorrowedViews()
	res := &e.Result
	res.borrowed = resultBorrow{}
	res.fileData.reset()
	res.beginResultBudget(resultRows, resultBytes)
	prepareSingleRowColumns(res, headers)
	for i := range len(headers) {
		res.Columns[i].Cells[0] = columnarCellAt(&batch.Cols[projPos[i]], 0, res)
	}
	res.RowCount = 1
	e.Stats = ExecStats{
		Workers:       1,
		RowsTotal:     1,
		RowsScanned:   1,
		CandidateRows: 1,
		PeakBatchRows: 1,
	}
	e.Options.EngineStats.SetEngine(ExplainEngineDirectPoint)
	return s.cursor(res)
}

// FillDirectPointColumnar populates Exec.Result directly from a 1-row projected
// columnbatch.Batch without JSON encoding or vibejson re-parsing.
func (s *Statement) FillDirectPointColumnar(
	e *Exec,
	batch *columnbatch.Batch,
	wherePos int,
	projPos []int,
	args []any,
) (Cursor, bool, error) {
	if s == nil || !s.hasDirectPoint || e == nil || e.Result.rootIntermediateActive {
		return Cursor{}, false, nil
	}
	if e.Options.Cancel != nil && e.Options.Cancel.Canceled() {
		return Cursor{}, false, nil
	}
	prog := &s.directPoint
	nCols := prog.colCount
	if prog.whereCount != 1 || len(args) != s.params || batch == nil || batch.Rows != 1 ||
		wherePos < 0 || wherePos >= len(batch.Cols) || len(projPos) < nCols {
		return Cursor{}, false, nil
	}
	if !directPointColumnarWhereMatch(prog.paramType, &batch.Cols[wherePos], args[prog.whereParam]) {
		return Cursor{}, false, nil
	}
	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return Cursor{}, true, limitErr
	}
	if resultRows >= 0 && resultRows < 1 {
		return Cursor{}, false, nil
	}
	if !validateDirectPointColumnarBudget(batch, projPos, nCols, resultBytes) {
		return Cursor{}, false, nil
	}
	return fillDirectPointColumnarResult(s, e, batch, projPos, prog.projHeaders[:nCols], resultRows, resultBytes), true, nil
}

func validateDirectPointValuesBudget(vals []durable.PointFieldValue, nCols int, resultBytes int64) bool {
	if resultBytes >= 0 {
		var used int64
		for i := range nCols {
			switch vals[i].Kind {
			case durable.PointFieldString:
				used += int64(len(vals[i].Raw)) + int64(len(vals[i].Text))
			case durable.PointFieldInt64:
				if len(vals[i].Raw) != 0 {
					used += int64(len(vals[i].Raw))
				} else {
					used += 20
				}
			case durable.PointFieldBool, durable.PointFieldNull, durable.PointFieldMissing:
				used += int64(len(nullBytes))
			default:
				return false
			}
		}
		return used <= resultBytes
	}
	for i := range nCols {
		switch vals[i].Kind {
		case durable.PointFieldInt64, durable.PointFieldString, durable.PointFieldBool,
			durable.PointFieldNull, durable.PointFieldMissing:
		default:
			return false
		}
	}
	return true
}

func fillDirectPointValuesResult(
	s *Statement,
	e *Exec,
	vals []durable.PointFieldValue,
	headers []string,
	resultRows int,
	resultBytes int64,
) Cursor {
	e.clearBorrowedViews()
	res := &e.Result
	res.borrowed = resultBorrow{}
	res.beginResultBudget(resultRows, resultBytes)
	prepareSingleRowColumns(res, headers)
	for i := range len(headers) {
		col := &res.Columns[i]
		val := vals[i]
		switch val.Kind {
		case durable.PointFieldInt64:
			col.Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(val.IntVal), raw: val.Raw}
		case durable.PointFieldString:
			col.Cells[0] = Cell{kind: TypeString, text: byteview.String(val.Text), raw: val.Raw}
		case durable.PointFieldBool:
			if val.BoolVal {
				col.Cells[0] = Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
			} else {
				col.Cells[0] = Cell{kind: TypeBool, raw: falseBytes}
			}
		case durable.PointFieldNull:
			col.Cells[0] = Cell{kind: TypeNull, raw: nullBytes}
		case durable.PointFieldMissing:
			col.Cells[0] = Cell{kind: TypeNull, flag: cellMissing, raw: nullBytes}
		}
	}
	res.RowCount = 1
	e.Stats = ExecStats{
		Workers:       1,
		RowsTotal:     1,
		RowsScanned:   1,
		CandidateRows: 1,
		PeakBatchRows: 1,
	}
	e.Options.EngineStats.SetEngine(ExplainEngineDirectPoint)
	return s.cursor(res)
}

// FillDirectPointValues populates Exec.Result directly from typed scalar values
// decoded from a compact primary leaf without rendering or re-parsing JSON.
func (s *Statement) FillDirectPointValues(
	e *Exec,
	whereVal durable.PointFieldValue,
	vals []durable.PointFieldValue,
	args []any,
) (Cursor, bool, error) {
	if s == nil || !s.hasDirectPoint || e == nil || e.Result.rootIntermediateActive {
		return Cursor{}, false, nil
	}
	if e.Options.Cancel != nil && e.Options.Cancel.Canceled() {
		return Cursor{}, false, nil
	}
	prog := &s.directPoint
	if prog.whereCount != 1 || len(args) != s.params || len(vals) < prog.colCount {
		return Cursor{}, false, nil
	}
	// Verify exact typed equality on whereVal against args[whereParam].
	var argOK bool
	switch v := args[prog.whereParam].(type) {
	case int64:
		argOK = prog.paramType == ParameterTypeUnspecified &&
			whereVal.Kind == durable.PointFieldInt64 && whereVal.IntVal == v
	case *int64:
		argOK = v != nil && prog.paramType == ParameterTypeUnspecified &&
			whereVal.Kind == durable.PointFieldInt64 && whereVal.IntVal == *v
	case string:
		argOK = (prog.paramType == ParameterTypeUnspecified || parameterTypeIsString(prog.paramType)) &&
			whereVal.Kind == durable.PointFieldString && byteview.String(whereVal.Text) == v
	case *string:
		argOK = v != nil && (prog.paramType == ParameterTypeUnspecified || parameterTypeIsString(prog.paramType)) &&
			whereVal.Kind == durable.PointFieldString && byteview.String(whereVal.Text) == *v
	case bool:
		argOK = (prog.paramType == ParameterTypeUnspecified || prog.paramType == ParameterTypeBool) &&
			whereVal.Kind == durable.PointFieldBool && whereVal.BoolVal == v
	case *bool:
		argOK = v != nil && (prog.paramType == ParameterTypeUnspecified || prog.paramType == ParameterTypeBool) &&
			whereVal.Kind == durable.PointFieldBool && whereVal.BoolVal == *v
	default:
		return Cursor{}, false, nil
	}
	if !argOK {
		return Cursor{}, false, nil
	}

	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return Cursor{}, true, limitErr
	}
	if resultRows >= 0 && resultRows < 1 {
		return Cursor{}, false, nil
	}
	nCols := prog.colCount
	if !validateDirectPointValuesBudget(vals, nCols, resultBytes) {
		return Cursor{}, false, nil
	}
	return fillDirectPointValuesResult(s, e, vals, prog.projHeaders[:nCols], resultRows, resultBytes), true, nil
}

// FillDirectPointColumnarDirect populates Exec.Result directly from a 1-row
// projected columnbatch.Batch when the caller has already proven exact
// canonical equality on every PK component (e.g. composite PK lookup).
func (s *Statement) FillDirectPointColumnarDirect(
	e *Exec,
	batch *columnbatch.Batch,
	projPos []int,
	args []any,
) (Cursor, bool, error) {
	if s == nil || !s.hasDirectPoint || e == nil || e.Result.rootIntermediateActive {
		return Cursor{}, false, nil
	}
	if e.Options.Cancel != nil && e.Options.Cancel.Canceled() {
		return Cursor{}, false, nil
	}
	prog := &s.directPoint
	nCols := prog.colCount
	if len(args) != s.params || batch == nil || batch.Rows != 1 || len(projPos) < nCols {
		return Cursor{}, false, nil
	}
	if !prog.validateAllParams(args) {
		return Cursor{}, false, nil
	}
	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return Cursor{}, true, limitErr
	}
	if resultRows >= 0 && resultRows < 1 {
		return Cursor{}, false, nil
	}
	if !validateDirectPointColumnarBudget(batch, projPos, nCols, resultBytes) {
		return Cursor{}, false, nil
	}
	return fillDirectPointColumnarResult(s, e, batch, projPos, prog.projHeaders[:nCols], resultRows, resultBytes), true, nil
}

// FillDirectPointValuesDirect populates Exec.Result directly from typed scalar
// values decoded from a compact primary leaf when the caller has already proven
// exact canonical equality on every PK component (e.g. composite PK lookup).
func (s *Statement) FillDirectPointValuesDirect(
	e *Exec,
	vals []durable.PointFieldValue,
	args []any,
) (Cursor, bool, error) {
	if s == nil || !s.hasDirectPoint || e == nil || e.Result.rootIntermediateActive {
		return Cursor{}, false, nil
	}
	if e.Options.Cancel != nil && e.Options.Cancel.Canceled() {
		return Cursor{}, false, nil
	}
	prog := &s.directPoint
	nCols := prog.colCount
	if len(args) != s.params || len(vals) < nCols || !prog.validateAllParams(args) {
		return Cursor{}, false, nil
	}
	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return Cursor{}, true, limitErr
	}
	if resultRows >= 0 && resultRows < 1 {
		return Cursor{}, false, nil
	}
	if !validateDirectPointValuesBudget(vals, nCols, resultBytes) {
		return Cursor{}, false, nil
	}
	return fillDirectPointValuesResult(s, e, vals, prog.projHeaders[:nCols], resultRows, resultBytes), true, nil
}

// RunDirectPointRaw executes a compiled direct point SELECT directly against
// raw without entering RunInto's clock-pinning, intermediate-budget, or
// lowering layers. Returns (Cursor{}, false, nil) on any fallback condition.
func (s *Statement) RunDirectPointRaw(e *Exec, raw []byte, args []any, src Source) (Cursor, bool, error) {
	if s == nil || !s.hasDirectPoint || e == nil || len(raw) == 0 {
		return Cursor{}, false, nil
	}
	e.clearBorrowedViews()
	e.Result.borrow(src)
	e.Stats = ExecStats{}
	return s.tryRunDirectPointRaw(e, raw, args)
}

func (s *Statement) tryRunDirectPointRaw(e *Exec, raw []byte, args []any) (Cursor, bool, error) {
	if !s.hasDirectPoint || e.pointMatchesBound || e.Options.Cancel != nil && e.Options.Cancel.Canceled() {
		return Cursor{}, false, nil
	}
	prog := &s.directPoint
	if prog.whereCount != 1 || len(args) != s.params || e.Result.rootIntermediateActive {
		return Cursor{}, false, nil
	}

	// Extract bound comparison value; fall back on any exotic/boxed type.
	const (
		argInt uint8 = iota + 1
		argStr
		argBool
	)
	var (
		argKind uint8
		argI    int64
		argS    string
		argB    bool
	)
	switch v := args[prog.whereParam].(type) {
	case int64:
		argKind, argI = argInt, v
	case *int64:
		if v == nil {
			return Cursor{}, false, nil
		}
		argKind, argI = argInt, *v
	case string:
		argKind, argS = argStr, v
	case *string:
		if v == nil {
			return Cursor{}, false, nil
		}
		argKind, argS = argStr, *v
	case bool:
		argKind, argB = argBool, v
	case *bool:
		if v == nil {
			return Cursor{}, false, nil
		}
		argKind, argB = argBool, *v
	default:
		return Cursor{}, false, nil
	}
	if prog.paramType != ParameterTypeUnspecified {
		switch prog.paramType {
		case ParameterTypeBool:
			if argKind != argBool {
				return Cursor{}, false, nil
			}
		case ParameterTypeText, ParameterTypeVarchar, ParameterTypeName, ParameterTypeBPChar:
			if argKind != argStr {
				return Cursor{}, false, nil
			}
		default:
			return Cursor{}, false, nil
		}
	}

	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return Cursor{}, true, limitErr
	}

	// Single-pass zero-alloc flat RFC 8259 object scan.
	pos := skipJSONWS(raw, 0)
	if pos >= len(raw) || raw[pos] != '{' {
		return Cursor{}, false, nil
	}
	pos = skipJSONWS(raw, pos+1)

	var (
		whereSeen    bool
		whereOK      bool
		projSeenMask uint32
		projCells    [maxDirectPointColumns]Cell
		nCols        = prog.colCount
		matched      int
	)
	whereKey := prog.whereKey
	useIndex := prog.hasProjIndex
	for pos < len(raw) {
		if raw[pos] == '}' {
			pos = skipJSONWS(raw, pos+1)
			if pos != len(raw) {
				return Cursor{}, false, nil
			}
			break
		}
		if matched > 0 {
			if raw[pos] != ',' {
				return Cursor{}, false, nil
			}
			pos = skipJSONWS(raw, pos+1)
		}
		matched++
		key, next, ok := scanCleanJSONString(raw, pos)
		if !ok {
			return Cursor{}, false, nil
		}
		pos = skipJSONWS(raw, next)
		if pos >= len(raw) || raw[pos] != ':' {
			return Cursor{}, false, nil
		}
		pos = skipJSONWS(raw, pos+1)
		if pos >= len(raw) {
			return Cursor{}, false, nil
		}

		keyStr := byteview.String(key)
		isWhere := keyStr == whereKey
		var projMask uint32
		projIdx := -1
		switch {
		case nCols == 1:
			if keyStr == prog.projKeys[0] {
				if projSeenMask&1 != 0 {
					return Cursor{}, false, nil
				}
				projIdx = 0
			}
		case useIndex:
			if idx := prog.lookupProjIndex(keyStr); idx >= 0 {
				if projSeenMask&(uint32(1)<<uint(idx)) != 0 {
					return Cursor{}, false, nil
				}
				projIdx = idx
			}
		default:
			for i := 0; i < nCols; i++ {
				if keyStr == prog.projKeys[i] {
					bit := uint32(1) << uint(i)
					if projSeenMask&bit != 0 {
						return Cursor{}, false, nil
					}
					projMask |= bit
				}
			}
		}
		if isWhere && whereSeen {
			return Cursor{}, false, nil
		}

		if !isWhere && projIdx < 0 && projMask == 0 {
			end, ok := skipJSONValue(raw, pos)
			if !ok {
				return Cursor{}, false, nil
			}
			pos = skipJSONWS(raw, end)
			continue
		}

		// Parse referenced primitive value.
		cell, end, valKind, iVal, sVal, bVal, ok := scanDirectPointValue(raw, pos)
		if !ok {
			return Cursor{}, false, nil
		}
		pos = skipJSONWS(raw, end)

		if isWhere {
			whereSeen = true
			switch argKind {
			case argInt:
				whereOK = valKind == argInt && iVal == argI
			case argStr:
				whereOK = valKind == argStr && sVal == argS
			case argBool:
				whereOK = valKind == argBool && bVal == argB
			}
		}
		if projIdx >= 0 {
			projSeenMask |= uint32(1) << uint(projIdx)
			projCells[projIdx] = cell
		} else if projMask != 0 {
			projSeenMask |= projMask
			for m := projMask; m != 0; m &= m - 1 {
				projCells[bits.TrailingZeros32(m)] = cell
			}
		}
	}
	if !whereSeen || !whereOK {
		// Delegate misses and non-matching types to the full engine for exact
		// SQL empty-result and comparison semantics.
		return Cursor{}, false, nil
	}

	// Enforce result budgets before populating Exec.Result.
	if resultRows >= 0 && resultRows < 1 {
		return Cursor{}, false, nil
	}
	if resultBytes >= 0 {
		var used int64
		for i := 0; i < nCols; i++ {
			if projSeenMask&(uint32(1)<<uint(i)) != 0 {
				used += int64(len(projCells[i].raw)) + int64(len(projCells[i].text))
			} else {
				used += int64(len(nullBytes))
			}
		}
		if used > resultBytes {
			return Cursor{}, false, nil
		}
	}

	res := &e.Result
	res.beginResultBudget(resultRows, resultBytes)
	prepareSingleRowColumns(res, prog.projHeaders[:nCols])
	for i := 0; i < nCols; i++ {
		col := &res.Columns[i]
		if projSeenMask&(uint32(1)<<uint(i)) != 0 {
			col.Cells[0] = projCells[i]
		} else {
			col.Cells[0] = Cell{kind: TypeNull, flag: cellMissing, raw: nullBytes}
		}
	}
	res.RowCount = 1
	e.Stats = ExecStats{
		Workers:        1,
		RowsTotal:      1,
		RowsScanned:    1,
		CandidateRows:  1,
		PeakBatchRows:  1,
		PeakBatchBytes: int64(len(raw)),
	}
	e.Options.EngineStats.SetEngine(ExplainEngineDirectPoint)
	return s.cursor(res), true, nil
}

func prepareEmptyColumns(res *Result, headers []string) {
	nCols := len(headers)
	if cap(res.Columns) < nCols {
		res.Columns = make([]ResultColumn, nCols)
	} else {
		res.Columns = res.Columns[:nCols]
	}
	for i := range nCols {
		col := &res.Columns[i]
		col.Header = headers[i]
		col.Cells = col.Cells[:0]
	}
}

func prepareSingleRowColumns(res *Result, headers []string) {
	prepareMultiRowColumns(res, headers, 1)
}

func prepareMultiRowColumns(res *Result, headers []string, rows int) {
	nCols := len(headers)
	if cap(res.Columns) < nCols {
		res.Columns = make([]ResultColumn, nCols)
	} else {
		res.Columns = res.Columns[:nCols]
	}
	for i := range nCols {
		col := &res.Columns[i]
		col.Header = headers[i]
		if cap(col.Cells) < rows {
			col.Cells = make([]Cell, rows)
		} else {
			col.Cells = col.Cells[:rows]
		}
	}
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func scanCleanJSONString(b []byte, i int) ([]byte, int, bool) {
	if i >= len(b) || b[i] != '"' {
		return nil, 0, false
	}
	start := i + 1
	for j := start; j < len(b); j++ {
		c := b[j]
		if c == '"' {
			return b[start:j], j + 1, true
		}
		if c == '\\' || c < 0x20 {
			return nil, 0, false
		}
	}
	return nil, 0, false
}

func scanDirectPointValue(b []byte, i int) (cell Cell, end int, kind uint8, iv int64, sv string, bv bool, ok bool) {
	const (
		argInt  uint8 = 1
		argStr  uint8 = 2
		argBool uint8 = 3
	)
	switch b[i] {
	case '"':
		unq, next, valid := scanCleanJSONString(b, i)
		if !valid {
			return Cell{}, 0, 0, 0, "", false, false
		}
		s := byteview.String(unq)
		return Cell{kind: TypeString, text: s, raw: b[i:next]}, next, argStr, 0, s, false, true
	case 't':
		if i+4 <= len(b) && b[i+1] == 'r' && b[i+2] == 'u' && b[i+3] == 'e' {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, i + 4, argBool, 0, "", true, true
		}
		return Cell{}, 0, 0, 0, "", false, false
	case 'f':
		if i+5 <= len(b) && b[i+1] == 'a' && b[i+2] == 'l' && b[i+3] == 's' && b[i+4] == 'e' {
			return Cell{kind: TypeBool, raw: falseBytes}, i + 5, argBool, 0, "", false, true
		}
		return Cell{}, 0, 0, 0, "", false, false
	case 'n':
		if i+4 <= len(b) && b[i+1] == 'u' && b[i+2] == 'l' && b[i+3] == 'l' {
			return Cell{kind: TypeNull, raw: nullBytes}, i + 4, 0, 0, "", false, true
		}
		return Cell{}, 0, 0, 0, "", false, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		neg := false
		j := i
		if b[j] == '-' {
			neg = true
			j++
			if j >= len(b) || b[j] < '0' || b[j] > '9' {
				return Cell{}, 0, 0, 0, "", false, false
			}
		}
		var mag uint64
		const (
			maxNeg      = uint64(1) << 63
			maxNegDiv10 = maxNeg / 10
			maxNegMod10 = maxNeg % 10
		)
		digitsStart := j
		for j < len(b) {
			c := b[j]
			if c >= '0' && c <= '9' {
				d := uint64(c - '0')
				if mag > maxNegDiv10 || (mag == maxNegDiv10 && d > maxNegMod10) {
					return Cell{}, 0, 0, 0, "", false, false
				}
				mag = mag*10 + d
				j++
				continue
			}
			if c == '.' || c == 'e' || c == 'E' {
				// Delegate fractional/exponent numbers to full engine.
				return Cell{}, 0, 0, 0, "", false, false
			}
			break
		}
		if j == digitsStart || (j-digitsStart > 1 && b[digitsStart] == '0') {
			return Cell{}, 0, 0, 0, "", false, false
		}
		var v int64
		if neg {
			if mag == maxNeg {
				v = math.MinInt64
			} else if mag == 0 {
				// -0 falls back so canonical formatting matches full engine.
				return Cell{}, 0, 0, 0, "", false, false
			} else {
				v = -int64(mag)
			}
		} else {
			if mag > math.MaxInt64 {
				return Cell{}, 0, 0, 0, "", false, false
			}
			v = int64(mag)
		}
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(v), raw: b[i:j]}, j, argInt, v, "", false, true
	default:
		return Cell{}, 0, 0, 0, "", false, false
	}
}

func skipJSONValue(b []byte, i int) (int, bool) {
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '"':
		for j := i + 1; j < len(b); j++ {
			c := b[j]
			if c == '"' {
				return j + 1, true
			}
			if c == '\\' {
				j++
				if j >= len(b) {
					return 0, false
				}
				continue
			}
			if c < 0x20 {
				return 0, false
			}
		}
		return 0, false
	case '{', '[':
		depth := 1
		for j := i + 1; j < len(b); j++ {
			switch b[j] {
			case '"':
				j++
				for j < len(b) {
					c := b[j]
					if c == '"' {
						break
					}
					if c == '\\' {
						j++
						if j >= len(b) {
							return 0, false
						}
					} else if c < 0x20 {
						return 0, false
					}
					j++
				}
				if j >= len(b) {
					return 0, false
				}
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return j + 1, true
				}
			}
		}
		return 0, false
	case 't':
		if i+4 <= len(b) && b[i+1] == 'r' && b[i+2] == 'u' && b[i+3] == 'e' {
			return i + 4, true
		}
		return 0, false
	case 'f':
		if i+5 <= len(b) && b[i+1] == 'a' && b[i+2] == 'l' && b[i+3] == 's' && b[i+4] == 'e' {
			return i + 5, true
		}
		return 0, false
	case 'n':
		if i+4 <= len(b) && b[i+1] == 'u' && b[i+2] == 'l' && b[i+3] == 'l' {
			return i + 4, true
		}
		return 0, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return scanJSONNumberEnd(b, i)
	default:
		return 0, false
	}
}

// scanJSONNumberEnd validates an RFC 8259 JSON number starting at b[i] without
// float64 range limits or strconv overhead.
func scanJSONNumberEnd(b []byte, i int) (int, bool) {
	j := i
	if b[j] == '-' {
		j++
		if j >= len(b) {
			return 0, false
		}
	}
	if b[j] == '0' {
		j++
	} else if b[j] >= '1' && b[j] <= '9' {
		j++
		for j < len(b) && b[j] >= '0' && b[j] <= '9' {
			j++
		}
	} else {
		return 0, false
	}
	if j < len(b) && b[j] == '.' {
		j++
		if j >= len(b) || b[j] < '0' || b[j] > '9' {
			return 0, false
		}
		j++
		for j < len(b) && b[j] >= '0' && b[j] <= '9' {
			j++
		}
	}
	if j < len(b) && (b[j] == 'e' || b[j] == 'E') {
		j++
		if j < len(b) && (b[j] == '+' || b[j] == '-') {
			j++
		}
		if j >= len(b) || b[j] < '0' || b[j] > '9' {
			return 0, false
		}
		j++
		for j < len(b) && b[j] >= '0' && b[j] <= '9' {
			j++
		}
	}
	return j, true
}
