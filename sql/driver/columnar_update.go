package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const columnarUpdateMaxAssignments = 16

var errColumnarUpdateFallback = errors.New("vibedb: columnar update fallback")

type columnarUpdateValue struct {
	colIdx  int
	colType columnbatch.ColType
	isNull  bool
	i64     int64
	f64     float64
	b       bool
	str     string
}

type columnarPredTerm struct {
	colIdx      int
	pos         int
	colType     columnbatch.ColType
	op          sqlast.CmpOp
	isNullOp    bool
	wantNotNull bool
	i64         int64
	f64         float64
	b           bool
	str         []byte
}

type columnarKeyRef struct {
	off int
	len int
}

// tryExecColumnarUpdateLocked executes an autocommit single-table UPDATE on a
// USING columnar table directly against VCLF column batches with zero JSON
// round-trips. Returns handled=false when the statement or table requires the
// general mutation path. Caller holds the exclusive database lock.
func (c *conn) tryExecColumnarUpdateLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
) (sqldriver.Result, bool, error) {
	if !c.canUseColumnarUpdateLocked(statement, t) {
		return nil, false, nil
	}
	update := statement.Tree().Update
	patches, patchByCol, ok := parseColumnarUpdateAssignments(update.Assignments, args, t, limits)
	if !ok {
		return nil, false, nil
	}
	bounds, predTerms, fetchCols, alwaysEmpty, ok, err := c.compileColumnarUpdateWhere(update.Filter.Where, args, t, limits)
	if err != nil {
		return nil, true, err
	}
	if !ok {
		return nil, false, nil
	}
	if alwaysEmpty {
		return affectedResult(0), true, nil
	}

	keyArena, matchRefs, matched, fallback, err := scanColumnarUpdateKeys(ctx, t, bounds, predTerms, fetchCols, limits.MaxBatchDocuments)
	if err != nil {
		return nil, true, err
	}
	if fallback {
		return nil, false, nil
	}
	if matched == 0 {
		return affectedResult(0), true, nil
	}

	outKeys, outBatches, fallback, err := buildColumnarUpdateBatches(ctx, t, keyArena, matchRefs, patchByCol, patches)
	defer releaseColumnarBatches(outBatches)
	if err != nil {
		return nil, true, err
	}
	if fallback {
		return nil, false, nil
	}

	before := t.collection.LatestGeneration()
	err = t.collection.PutColumnarBatches(outKeys, outBatches)
	if errors.Is(err, durable.ErrColumnarLeafMismatch) {
		return nil, false, nil
	}
	if collectionMutationPublished(t.collection, before, err) {
		if !t.conflicts.recordWriteIfNoActive() {
			t.conflicts.recordBinary(rawBinaryKeys(outKeys))
		}
	}
	if err != nil {
		return nil, true, err
	}
	return affectedResult(int64(len(outKeys))), true, nil
}

func (c *conn) canUseColumnarUpdateLocked(statement *query.DMLStatement, t *table) bool {
	if t == nil || !t.isColumnar() || t.collection == nil ||
		len(t.columnarCols) == 0 || t.columnarSchema == nil ||
		t.meta == nil || t.meta.Schema == nil ||
		len(t.meta.Schema.Fields) != len(t.columnarCols) {
		return false
	}
	update := statement.Tree().Update
	if update == nil || statement.JoinFilter() != nil ||
		len(update.Assignments) == 0 || len(update.Assignments) > columnarUpdateMaxAssignments ||
		update.Limit != nil || len(update.OrderBy) != 0 ||
		update.Filter == nil || update.Filter.Where == nil {
		return false
	}
	if t.meta.Partitioning != nil || t.columnarCursors.Load() != 0 ||
		isSyntheticRowID(t.meta.PrimaryKey) || assignsKey(update, t.meta) {
		return false
	}
	caps := t.meta.tableCaps()
	if !caps.Has(wideColumnarCopyRequiredCaps | TableCapSinglePK | TableCapNotMatView) {
		return false
	}
	name := statement.Table()
	if c.clusterBinding(name) != nil ||
		c.db.hasReferencingForeignKeysLocked(name) ||
		c.db.stageHasNonPGFTSDerivedIndexesLocked(name) ||
		(c.db.pgftsIdx != nil && c.db.pgftsIdx.hasTableIndexes(name)) {
		return false
	}
	pkName, ok := columnarFieldName(t.rowKeyPath())
	if !ok {
		return false
	}
	pkIdx := t.columnarSchema.IndexOf(pkName)
	if pkIdx < 0 || pkIdx >= len(t.columnarSchema.Types) {
		return false
	}
	switch t.columnarSchema.Types[pkIdx] {
	case columnbatch.TypeInt64, columnbatch.TypeBytes, columnbatch.TypeBool:
	default:
		return false
	}
	if len(t.columnarSchema.Sidecars) > pkIdx && t.columnarSchema.Sidecars[pkIdx] != query.ColumnarSidecarNone {
		return false
	}
	return true
}

func isPlainColumnarField(field *schemaFieldMeta, colType columnbatch.ColType, schema *query.ColumnarSchema, colIdx int) (sqlKind string, allowsNull bool, ok bool) {
	if field.ExactNumeric || field.GeneratedExpr != "" {
		return "", false, false
	}
	if len(schema.Sidecars) > colIdx && schema.Sidecars[colIdx] != query.ColumnarSidecarNone {
		return "", false, false
	}
	mask := store.SchemaType(field.Types)
	allowsNull = !field.Required && (mask&store.SchemaNull) != 0
	nonNull := mask &^ store.SchemaNull
	upper := strings.ToUpper(strings.TrimSpace(field.SQLType))
	switch colType {
	case columnbatch.TypeInt64:
		if nonNull != store.SchemaInteger {
			return "", false, false
		}
		switch upper {
		case "", "BIGINT", "INT8":
			return "int8", allowsNull, true
		case "INTEGER", "INT", "INT4":
			return "int4", allowsNull, true
		case "SMALLINT", "INT2":
			return "int2", allowsNull, true
		}
	case columnbatch.TypeFloat64:
		if nonNull != store.SchemaNumber && nonNull != (store.SchemaNumber|store.SchemaInteger) {
			return "", false, false
		}
		switch upper {
		case "", "DOUBLE PRECISION", "FLOAT8", "FLOAT":
			return "float8", allowsNull, true
		}
	case columnbatch.TypeBool:
		if nonNull != store.SchemaBool {
			return "", false, false
		}
		switch upper {
		case "", "BOOLEAN", "BOOL":
			return "bool", allowsNull, true
		}
	case columnbatch.TypeBytes:
		if nonNull != store.SchemaString {
			return "", false, false
		}
		switch upper {
		case "", "TEXT":
			return "text", allowsNull, true
		}
	}
	return "", false, false
}

func parseColumnarUpdateAssignments(
	assignments []sqlast.UpdateAssignment,
	args []any,
	t *table,
	limits durable.Options,
) ([]columnarUpdateValue, []int, bool) {
	patchByCol := make([]int, len(t.columnarCols))
	for i := range patchByCol {
		patchByCol[i] = -1
	}
	patches := make([]columnarUpdateValue, 0, len(assignments))
	for i := range assignments {
		a := &assignments[i]
		if a.Expr != nil {
			return nil, nil, false
		}
		colIdx := t.columnarSchema.IndexOf(a.Column)
		if colIdx < 0 || colIdx >= len(t.columnarSchema.Types) || patchByCol[colIdx] >= 0 {
			return nil, nil, false
		}
		colType := t.columnarSchema.Types[colIdx]
		sqlKind, allowsNull, ok := isPlainColumnarField(&t.meta.Schema.Fields[colIdx], colType, t.columnarSchema, colIdx)
		if !ok {
			return nil, nil, false
		}
		val, isNull, ok := bindColumnarScalarOperand(a.Value, args, colType, sqlKind)
		if !ok {
			return nil, nil, false
		}
		if isNull && !allowsNull {
			return nil, nil, false
		}
		if !isNull && colType == columnbatch.TypeBytes {
			if len(val.str) > columnbatch.MaxCellLen || len(val.str) > limits.MaxDocumentBytes {
				return nil, nil, false
			}
		}
		val.colIdx = colIdx
		val.colType = colType
		val.isNull = isNull
		patchByCol[colIdx] = len(patches)
		patches = append(patches, val)
	}
	return patches, patchByCol, true
}

func bindColumnarScalarOperand(
	op sqlast.Operand,
	args []any,
	colType columnbatch.ColType,
	sqlKind string,
) (columnarUpdateValue, bool, bool) {
	if op.Kind == sqlast.OperandNull {
		return columnarUpdateValue{}, true, true
	}
	switch colType {
	case columnbatch.TypeInt64:
		var v int64
		switch op.Kind {
		case sqlast.OperandNumber:
			parsed, err := strconv.ParseInt(op.Text, 10, 64)
			if err != nil {
				return columnarUpdateValue{}, false, false
			}
			v = parsed
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return columnarUpdateValue{}, false, false
			}
			val, isNull, ok := int64FromParam(args[op.Ordinal])
			if !ok || isNull {
				return columnarUpdateValue{}, isNull, ok
			}
			v = val
		default:
			return columnarUpdateValue{}, false, false
		}
		if !int64FitsSQLKind(v, sqlKind) {
			return columnarUpdateValue{}, false, false
		}
		return columnarUpdateValue{i64: v}, false, true
	case columnbatch.TypeFloat64:
		var f float64
		switch op.Kind {
		case sqlast.OperandNumber:
			parsed, err := strconv.ParseFloat(op.Text, 64)
			if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
				return columnarUpdateValue{}, false, false
			}
			f = parsed
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return columnarUpdateValue{}, false, false
			}
			val, isNull, ok := float64FromParam(args[op.Ordinal])
			if !ok || isNull {
				return columnarUpdateValue{}, isNull, ok
			}
			f = val
		default:
			return columnarUpdateValue{}, false, false
		}
		return columnarUpdateValue{f64: f}, false, true
	case columnbatch.TypeBool:
		var b bool
		switch op.Kind {
		case sqlast.OperandBool:
			b = op.Bool
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return columnarUpdateValue{}, false, false
			}
			val, isNull, ok := boolFromParam(args[op.Ordinal])
			if !ok || isNull {
				return columnarUpdateValue{}, isNull, ok
			}
			b = val
		default:
			return columnarUpdateValue{}, false, false
		}
		return columnarUpdateValue{b: b}, false, true
	case columnbatch.TypeBytes:
		var s string
		switch op.Kind {
		case sqlast.OperandString:
			s = op.Text
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return columnarUpdateValue{}, false, false
			}
			val, isNull, ok := stringFromParam(args[op.Ordinal])
			if !ok || isNull {
				return columnarUpdateValue{}, isNull, ok
			}
			s = val
		default:
			return columnarUpdateValue{}, false, false
		}
		if !utf8.ValidString(s) {
			return columnarUpdateValue{}, false, false
		}
		return columnarUpdateValue{str: s}, false, true
	default:
		return columnarUpdateValue{}, false, false
	}
}

func int64FromParam(arg any) (int64, bool, bool) {
	switch x := arg.(type) {
	case nil:
		return 0, true, true
	case int64:
		return x, false, true
	case *int64:
		if x == nil {
			return 0, true, true
		}
		return *x, false, true
	case int:
		return int64(x), false, true
	case *int:
		if x == nil {
			return 0, true, true
		}
		return int64(*x), false, true
	case int32:
		return int64(x), false, true
	case *int32:
		if x == nil {
			return 0, true, true
		}
		return int64(*x), false, true
	case int16:
		return int64(x), false, true
	case int8:
		return int64(x), false, true
	default:
		return 0, false, false
	}
}

func float64FromParam(arg any) (float64, bool, bool) {
	var f float64
	switch x := arg.(type) {
	case nil:
		return 0, true, true
	case float64:
		f = x
	case *float64:
		if x == nil {
			return 0, true, true
		}
		f = *x
	case float32:
		f = float64(x)
	case int64:
		f = float64(x)
	case int:
		f = float64(x)
	case int32:
		f = float64(x)
	default:
		return 0, false, false
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false, false
	}
	return f, false, true
}

func boolFromParam(arg any) (bool, bool, bool) {
	switch x := arg.(type) {
	case nil:
		return false, true, true
	case bool:
		return x, false, true
	case *bool:
		if x == nil {
			return false, true, true
		}
		return *x, false, true
	default:
		return false, false, false
	}
}

func stringFromParam(arg any) (string, bool, bool) {
	switch x := arg.(type) {
	case nil:
		return "", true, true
	case string:
		return x, false, true
	case *string:
		if x == nil {
			return "", true, true
		}
		return *x, false, true
	case []byte:
		if x == nil {
			return "", true, true
		}
		return string(x), false, true
	default:
		return "", false, false
	}
}

func int64FitsSQLKind(v int64, sqlKind string) bool {
	switch sqlKind {
	case "int2":
		return v >= math.MinInt16 && v <= math.MaxInt16
	case "int4":
		return v >= math.MinInt32 && v <= math.MaxInt32
	default:
		return true
	}
}

func (c *conn) compileColumnarUpdateWhere(
	where *sqlast.Expr,
	args []any,
	t *table,
	limits durable.Options,
) (bounds primaryRangeBinding, predTerms []columnarPredTerm, fetchCols []int, alwaysEmpty, ok bool, err error) {
	pkPath := t.rowKeyPath()
	pkName, _ := columnarFieldName(pkPath)
	pkIdx := t.columnarSchema.IndexOf(pkName)
	pkType := t.columnarSchema.Types[pkIdx]
	pkSQLKind, _, pkPlain := isPlainColumnarField(&t.meta.Schema.Fields[pkIdx], pkType, t.columnarSchema, pkIdx)
	if !pkPlain {
		return bounds, nil, nil, false, false, nil
	}

	var pkTerms []primaryRangeTerm
	var collect func(*sqlast.Expr) bool
	collect = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		if e.Kind == sqlast.ExprAnd {
			if e.Negated || len(e.Kids) == 0 {
				return false
			}
			for _, kid := range e.Kids {
				if !collect(kid) {
					return false
				}
			}
			return true
		}
		if e.Path == nil || e.Agg != sqlast.AggNone || e.Subquery != nil || e.RightPath != nil {
			return false
		}
		var pbuf [128]byte
		ptr := byteview.String(e.Path.AppendPointer(pbuf[:0]))
		colName, nameOK := columnarFieldName(ptr)
		if !nameOK {
			return false
		}
		colIdx := t.columnarSchema.IndexOf(colName)
		if colIdx < 0 || colIdx >= len(t.columnarSchema.Types) {
			return false
		}
		colType := t.columnarSchema.Types[colIdx]
		sqlKind, _, plain := isPlainColumnarField(&t.meta.Schema.Fields[colIdx], colType, t.columnarSchema, colIdx)
		if !plain {
			return false
		}
		if e.Kind == sqlast.ExprIsNull {
			predTerms = append(predTerms, columnarPredTerm{
				colIdx:      colIdx,
				colType:     colType,
				isNullOp:    true,
				wantNotNull: e.Negated,
			})
			return true
		}
		if e.Negated {
			return false
		}
		if colIdx == pkIdx && e.Kind == sqlast.ExprBetween && len(e.List) == 2 {
			_, loNull, loOK := bindColumnarScalarOperand(e.List[0], args, pkType, pkSQLKind)
			_, hiNull, hiOK := bindColumnarScalarOperand(e.List[1], args, pkType, pkSQLKind)
			if !loOK || !hiOK {
				return false
			}
			if loNull || hiNull {
				alwaysEmpty = true
				return true
			}
			pkTerms = append(pkTerms,
				primaryRangeTerm{operand: e.List[0], lower: true, inclusive: true},
				primaryRangeTerm{operand: e.List[1], inclusive: true},
			)
			return true
		}
		if e.Kind != sqlast.ExprCompare {
			return false
		}
		val, isNull, valOK := bindColumnarScalarOperand(e.Value, args, colType, sqlKind)
		if !valOK {
			return false
		}
		if isNull {
			alwaysEmpty = true
			return true
		}
		if colIdx == pkIdx && e.Op != sqlast.OpNe {
			switch e.Op {
			case sqlast.OpEq:
				pkTerms = append(pkTerms,
					primaryRangeTerm{operand: e.Value, lower: true, inclusive: true},
					primaryRangeTerm{operand: e.Value, inclusive: true},
				)
			case sqlast.OpGt:
				pkTerms = append(pkTerms, primaryRangeTerm{operand: e.Value, lower: true})
			case sqlast.OpGe:
				pkTerms = append(pkTerms, primaryRangeTerm{operand: e.Value, lower: true, inclusive: true})
			case sqlast.OpLt:
				pkTerms = append(pkTerms, primaryRangeTerm{operand: e.Value})
			case sqlast.OpLe:
				pkTerms = append(pkTerms, primaryRangeTerm{operand: e.Value, inclusive: true})
			default:
				return false
			}
			return true
		}
		predTerms = append(predTerms, columnarPredTerm{
			colIdx:  colIdx,
			colType: colType,
			op:      e.Op,
			i64:     val.i64,
			f64:     val.f64,
			b:       val.b,
			str:     byteview.Bytes(val.str),
		})
		return true
	}

	if !collect(where) {
		return bounds, nil, nil, false, false, nil
	}
	if alwaysEmpty {
		return bounds, nil, nil, true, true, nil
	}
	if len(pkTerms) > 0 {
		prog := &primaryRangeProgram{path: pkPath, terms: pkTerms}
		var eligible, empty bool
		bounds, eligible, empty, err = c.bindPrimaryRangeProgram(prog, args, limits.MaxKeyBytes)
		if err != nil {
			return bounds, nil, nil, false, false, err
		}
		if !eligible {
			return bounds, nil, nil, false, false, nil
		}
		if empty {
			return bounds, nil, nil, true, true, nil
		}
	}
	for i := range predTerms {
		idx := predTerms[i].colIdx
		pos := slices.Index(fetchCols, idx)
		if pos < 0 {
			pos = len(fetchCols)
			fetchCols = append(fetchCols, idx)
		}
		predTerms[i].pos = pos
	}
	slices.Sort(fetchCols)
	for i := range predTerms {
		predTerms[i].pos = slices.Index(fetchCols, predTerms[i].colIdx)
	}
	return bounds, predTerms, fetchCols, false, true, nil
}

func scanColumnarUpdateKeys(
	ctx context.Context,
	t *table,
	bounds primaryRangeBinding,
	predTerms []columnarPredTerm,
	fetchCols []int,
	maxDocs int,
) (keyArena []byte, refs []columnarKeyRef, matched int, fallback bool, err error) {
	scanBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanBatch)
	var scanKeys durable.ColumnarKeys
	defer scanKeys.Reset()

	proj := fetchCols
	if proj == nil {
		proj = []int{}
	}
	batchIdx := 0
	singleBytesEq := len(predTerms) == 1 && !predTerms[0].isNullOp &&
		predTerms[0].colType == columnbatch.TypeBytes && predTerms[0].op == sqlast.OpEq
	var singleWant []byte
	if singleBytesEq {
		singleWant = predTerms[0].str
	}

	err = t.collection.ScanColumnarRangeInto(
		bounds.lower, bounds.upper, bounds.lowerExclusive,
		proj, scanBatch, &scanKeys,
		func(b *columnbatch.Batch, startRow, endRow int) error {
			batchIdx++
			if batchIdx&7 == 0 {
				if cerr := contextCheckpoint(ctx); cerr != nil {
					return cerr
				}
			}
			if singleBytesEq {
				col := &b.Cols[predTerms[0].pos]
				hasNulls := col.HasNulls()
				for row := startRow; row < endRow; row++ {
					if hasNulls && col.IsNull(row) {
						continue
					}
					if !bytes.Equal(col.Bytes(row), singleWant) {
						continue
					}
					if len(refs) >= maxDocs {
						return errColumnarUpdateFallback
					}
					k := scanKeys.Keys[row]
					refs = append(refs, columnarKeyRef{off: len(keyArena), len: len(k)})
					keyArena = append(keyArena, k...)
				}
				return nil
			}
			for row := startRow; row < endRow; row++ {
				if len(predTerms) > 0 && !matchColumnarPredTerms(b, row, predTerms) {
					continue
				}
				if len(refs) >= maxDocs {
					return errColumnarUpdateFallback
				}
				k := scanKeys.Keys[row]
				refs = append(refs, columnarKeyRef{off: len(keyArena), len: len(k)})
				keyArena = append(keyArena, k...)
			}
			return nil
		},
	)
	if errors.Is(err, errColumnarUpdateFallback) || errors.Is(err, durable.ErrColumnarLeafMismatch) {
		return nil, nil, 0, true, nil
	}
	if err != nil {
		return nil, nil, 0, false, err
	}
	return keyArena, refs, len(refs), false, nil
}

func matchColumnarPredTerms(b *columnbatch.Batch, row int, terms []columnarPredTerm) bool {
	for i := range terms {
		tm := &terms[i]
		col := &b.Cols[tm.pos]
		isNull := col.HasNulls() && col.IsNull(row)
		if tm.isNullOp {
			if isNull == tm.wantNotNull {
				return false
			}
			continue
		}
		if isNull {
			return false
		}
		switch tm.colType {
		case columnbatch.TypeInt64:
			if !compareOrdered(col.I64[row], tm.i64, tm.op) {
				return false
			}
		case columnbatch.TypeFloat64:
			v := col.F64[row]
			if math.IsNaN(v) || !compareOrdered(v, tm.f64, tm.op) {
				return false
			}
		case columnbatch.TypeBool:
			if !compareBool(col.Bool(row), tm.b, tm.op) {
				return false
			}
		case columnbatch.TypeBytes:
			if !compareBytes(col.Bytes(row), tm.str, tm.op) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func compareOrdered[T int64 | float64](a, b T, op sqlast.CmpOp) bool {
	switch op {
	case sqlast.OpEq:
		return a == b
	case sqlast.OpNe:
		return a != b
	case sqlast.OpLt:
		return a < b
	case sqlast.OpLe:
		return a <= b
	case sqlast.OpGt:
		return a > b
	case sqlast.OpGe:
		return a >= b
	default:
		return false
	}
}

func compareBool(a, b bool, op sqlast.CmpOp) bool {
	switch op {
	case sqlast.OpEq:
		return a == b
	case sqlast.OpNe:
		return a != b
	case sqlast.OpLt:
		return !a && b
	case sqlast.OpLe:
		return !a || b
	case sqlast.OpGt:
		return a && !b
	case sqlast.OpGe:
		return a || !b
	default:
		return false
	}
}

func compareBytes(a, b []byte, op sqlast.CmpOp) bool {
	switch op {
	case sqlast.OpEq:
		return bytes.Equal(a, b)
	case sqlast.OpNe:
		return !bytes.Equal(a, b)
	case sqlast.OpLt:
		return bytes.Compare(a, b) < 0
	case sqlast.OpLe:
		return bytes.Compare(a, b) <= 0
	case sqlast.OpGt:
		return bytes.Compare(a, b) > 0
	case sqlast.OpGe:
		return bytes.Compare(a, b) >= 0
	default:
		return false
	}
}

func buildColumnarUpdateBatches(
	ctx context.Context,
	t *table,
	keyArena []byte,
	matchRefs []columnarKeyRef,
	patchByCol []int,
	patches []columnarUpdateValue,
) (outKeys [][]byte, outBatches []*columnbatch.Batch, fallback bool, err error) {
	outKeys = make([][]byte, 0, len(matchRefs))
	var curBatch *columnbatch.Batch
	appendRow := func(key []byte, src *columnbatch.Batch, srcRow int) error {
		if curBatch == nil || curBatch.Rows >= columnbatch.MaxBatchRows {
			curBatch = columnbatch.GetBatch()
			curBatch.ResetSchema(t.columnarCols...)
			outBatches = append(outBatches, curBatch)
		}
		if err := appendPatchedColumnarRow(curBatch, src, srcRow, patchByCol, patches); err != nil {
			return err
		}
		outKeys = append(outKeys, key)
		return nil
	}

	rowBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(rowBatch)

	for i, ref := range matchRefs {
		if i&63 == 0 {
			if cerr := contextCheckpoint(ctx); cerr != nil {
				return nil, outBatches, false, cerr
			}
		}
		key := keyArena[ref.off : ref.off+ref.len]
		found, gerr := t.collection.GetColumnarInto(key, nil, rowBatch)
		if errors.Is(gerr, durable.ErrColumnarLeafMismatch) {
			return nil, outBatches, true, nil
		}
		if gerr != nil {
			return nil, outBatches, false, gerr
		}
		if !found || rowBatch.Rows == 0 {
			continue
		}
		if err := appendRow(key, rowBatch, 0); err != nil {
			return nil, outBatches, false, err
		}
	}
	return outKeys, outBatches, false, nil
}

func appendPatchedColumnarRow(
	dst, src *columnbatch.Batch,
	srcRow int,
	patchByCol []int,
	patches []columnarUpdateValue,
) error {
	for ci := range dst.Cols {
		if pi := patchByCol[ci]; pi >= 0 {
			appendColumnarUpdateValue(&dst.Cols[ci], &patches[pi])
			continue
		}
		if dst.Cols[ci].Type == columnbatch.TypeDecimal {
			dst.Cols[ci].Scale = src.Cols[ci].Scale
		}
		if err := dst.Cols[ci].AppendFrom(&src.Cols[ci], srcRow); err != nil {
			return err
		}
	}
	dst.Rows++
	return nil
}

func appendColumnarUpdateValue(col *columnbatch.Column, val *columnarUpdateValue) {
	if val.isNull {
		appendNullToColumn(col)
		return
	}
	switch val.colType {
	case columnbatch.TypeInt64:
		col.AppendInt64(val.i64)
	case columnbatch.TypeFloat64:
		col.AppendFloat64(val.f64)
	case columnbatch.TypeBool:
		col.AppendBool(val.b)
	case columnbatch.TypeBytes:
		col.AppendString(val.str)
	}
}

func releaseColumnarBatches(batches []*columnbatch.Batch) {
	for _, b := range batches {
		columnbatch.PutBatch(b)
	}
}
