package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/scanner"
)

func (c *conn) insertLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	tree := statement.Tree().Insert
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	maxInsertRows := limits.MaxBatchDocuments
	maxInsertBytes := limits.MaxBatchBytes
	if t.isColumnar() && source == nil &&
		c.db.replicatedApplyTable == nil && c.db.replicatedChildStageClaim == nil {
		if columnarMaxInsertRows > maxInsertRows {
			maxInsertRows = columnarMaxInsertRows
		}
		if columnarMaxInsertBytes > maxInsertBytes {
			maxInsertBytes = columnarMaxInsertBytes
		}
	}
	if source == nil && len(tree.Rows) > maxInsertRows {
		return nil, fmt.Errorf(
			"vibedb: INSERT has %d rows, durable batch limit is %d: %w",
			len(tree.Rows), maxInsertRows, durable.ErrBatchTooLarge,
		)
	}
	if source != nil && !tree.HasConflictAction() {
		return c.insertSelectLocked(
			ctx, statement, args, t, limits, source, returning, returned,
		)
	}
	if t.isColumnar() && returning == nil && source == nil {
		if res, handled, directErr := c.tryInsertColumnarValuesDirect(ctx, tree, args, t, limits); handled {
			return res, directErr
		}
	}
	limits.MaxBatchDocuments, limits.MaxBatchBytes = maxInsertRows, maxInsertBytes
	if !tree.HasConflictAction() {
		return c.insertValuesLocked(ctx, statement, args, t, limits, returning, returned)
	}
	var selected [][]byte
	if source != nil {
		cursor, retained, err := c.runInsertSourceLocked(ctx, source, args)
		if err != nil {
			return nil, err
		}
		if selected, err = c.collectInsertRows(ctx, source, tree, &cursor, retained, limits); err != nil {
			return nil, err
		}
	}
	return c.upsertLocked(ctx, statement, args, t, limits, selected, returning, returned)
}

func (c *conn) rejectExistingSeedsForTable(
	ctx context.Context,
	t *table,
	seeds []seedDocument,
) error {
	if !t.isColumnar() {
		return c.rejectExistingSeeds(ctx, t.collection, seeds)
	}
	cancellable := ctx.Done() != nil
	for _, seed := range seeds {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		found, err := hasColumnarKeyInTable(t.collection, byteview.Bytes(seed.key))
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, seed.key)
		}
	}
	return nil
}

func (c *conn) rejectExistingSeeds(
	ctx context.Context,
	collection *durable.Table,
	seeds []seedDocument,
) error {
	cancellable := ctx.Done() != nil
	for _, seed := range seeds {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		found, err := collection.LatestContainsKey(byteview.Bytes(seed.key))
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, seed.key)
		}
	}
	return nil
}

func putSeedsAtomic(collection *durable.Table, seeds []seedDocument) error {
	if len(seeds) == 0 {
		return nil
	}
	if typed := collection.TypedTupleSchema(); typed != nil {
		e := typedRowEncoders.Get().(*typedRowEncoder)
		defer e.release()
		if e.encodeSeeds(typed, seeds) {
			if len(e.seeds) == 1 {
				_, err := collection.Put(e.seeds[0].key, e.rows)
				return mapDurableUniqueConstraintError(err)
			}
			return mapDurableUniqueConstraintError(durable.PutBatch(collection, e.seeds, func(row typedSeed) ([]byte, []byte) {
				return row.key, e.rows[row.start:row.end]
			}))
		}
	}
	if len(seeds) == 1 {
		_, err := collection.Put(byteview.Bytes(seeds[0].key), seeds[0].document)
		return mapDurableUniqueConstraintError(err)
	}
	return mapDurableUniqueConstraintError(durable.PutBatch(collection, seeds, func(seed seedDocument) ([]byte, []byte) {
		return byteview.Bytes(seed.key), seed.document
	}))
}

const (
	maxRetainedFlatInsertBuf = 256 << 10
	maxRetainedInsertSeeds   = 256
	maxRetainedInsertSeen    = 256
	maxRetainedColScratch    = 256
)

func (c *conn) resetInsertSeeds() {
	if cap(c.insertSeeds) > maxRetainedInsertSeeds {
		c.insertSeeds = nil
		return
	}
	clear(c.insertSeeds)
	c.insertSeeds = c.insertSeeds[:0]
}

func (c *conn) resetInsertKeyRaw() {
	if cap(c.insertKeyRaw) > maxRetainedFlatInsertBuf {
		c.insertKeyRaw = nil
	} else {
		c.insertKeyRaw = c.insertKeyRaw[:0]
	}
}

func (c *conn) resetInsertScratch() {
	c.resetInsertSeeds()
	c.resetInsertKeyRaw()
	if cap(c.flatInsertBuf) > maxRetainedFlatInsertBuf {
		c.flatInsertBuf = nil
	} else {
		c.flatInsertBuf = c.flatInsertBuf[:0]
	}
}

type flatInsertDocument struct {
	meta     *tableMeta
	insert   *sqlast.InsertStmt
	row      *sqlast.InsertRow
	args     []any
	ordinals []uint32
	err      error
}

var flatInsertEncoder = sync.OnceValue(compileFlatInsertEncoder)

var flatInsertDocumentPool = sync.Pool{
	New: func() any { return new(flatInsertDocument) },
}

func compileFlatInsertEncoder() vibejson.Encoder[flatInsertDocument] {
	encoder, err := vibejson.CompileEncoder[flatInsertDocument](vibejson.EncoderOptions{})
	if err != nil {
		panic(fmt.Sprintf("vibedb: compile flat INSERT encoder: %v", err))
	}
	return encoder
}

// MarshalVibeJSON writes the already-compiled key order directly through
// vibejson. It deliberately emits one syntactically valid null after a scalar
// error so hook-validation builds still see a valid object; the caller rejects
// the output through d.err and never publishes it.
func (d *flatInsertDocument) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	wrote := 0
	for _, ordinal := range d.ordinals {
		if d.row.Values[ordinal].Kind == sqlast.OperandDefault {
			continue
		}
		if wrote != 0 {
			w = w.RawByteUnchecked(',')
		}
		wrote++
		column := d.insert.Columns[ordinal]
		w = w.String(column.Segments[0].Key).RawByteUnchecked(':')
		if d.err != nil {
			w = w.Null()
			continue
		}
		value, err := flatInsertOperand(&d.row.Values[ordinal], d.args, d.meta, column.Segments[0].Key)
		if err == nil {
			w, err = appendFlatInsertScalar(w, value)
		}
		if err != nil {
			d.err = err
			w = w.Null()
		}
	}
	return w.RawByteUnchecked('}')
}

func directScalarStringArg(expr *sqlast.ScalarExpr, args []any) (string, bool) {
	if expr == nil || expr.Kind != sqlast.ScalarLiteral {
		return "", false
	}
	switch expr.Value.Kind {
	case sqlast.OperandString:
		return expr.Value.Text, true
	case sqlast.OperandParam:
		if expr.Value.Ordinal >= len(args) {
			return "", false
		}
		switch v := args[expr.Value.Ordinal].(type) {
		case string:
			return v, true
		case []byte:
			return byteview.String(v), true
		}
	}
	return "", false
}

// tryEvalDirectToTSVector evaluates literal/param to_tsvector(...) calls
// directly in-process without SQL statement preparation or query execution.
// Returns ok=false for NULL, invalid configs, or any more complex expression.
func tryEvalDirectToTSVector(expr *sqlast.ScalarExpr, args []any, tsv *pgfts.TSVector, dst []byte) ([]byte, bool) {
	if expr == nil || expr.Kind != sqlast.ScalarFunc || !strings.EqualFold(expr.Value.Text, "to_tsvector") {
		return dst, false
	}
	cfg := pgfts.ConfigEnglish
	var text string
	var ok bool
	switch len(expr.Whens) {
	case 1:
		text, ok = directScalarStringArg(expr.Whens[0].Result, args)
		if !ok {
			return dst, false
		}
	case 2:
		cfgStr, cfgOK := directScalarStringArg(expr.Whens[0].Result, args)
		if !cfgOK {
			return dst, false
		}
		var err error
		cfg, err = pgfts.ParseConfig(cfgStr)
		if err != nil {
			return dst, false
		}
		text, ok = directScalarStringArg(expr.Whens[1].Result, args)
		if !ok {
			return dst, false
		}
	default:
		return dst, false
	}
	pgfts.ToTSVectorBytesInto(tsv, cfg, byteview.Bytes(text))
	return pgfts.FormatTSVectorAppend(dst, tsv), true
}

// insertExprCol caches per-column metadata for flat INSERT VALUES statements
// that include scalar expressions (to_tsvector, json/jsonb literal casts).
type insertExprCol struct {
	idx         int
	quotedStart uint32
	quotedEnd   uint32
	isJSON      bool
}

// insertExprPlan caches column key JSON prefixes, output order, and JSON
// column flags across all rows of one INSERT statement without per-row
// PathExpr.Spec() or appendJSONString allocations.
type insertExprPlan struct {
	insert      *sqlast.InsertStmt
	meta        *tableMeta
	ordinalsLen int
	cols        []insertExprCol
	quotedBuf   []byte
	// statement keeps the compiled expressions between executions.
	statement *query.DMLStatement
	computed  []sqlast.ResultColumn
}

func (p *insertExprPlan) reset() {
	p.statement = nil
	clear(p.computed)
	p.computed = p.computed[:0]
	p.insert = nil
	p.meta = nil
	p.ordinalsLen = 0
	p.cols = p.cols[:0]
	p.quotedBuf = p.quotedBuf[:0]
}

func (p *insertExprPlan) prepare(insert *sqlast.InsertStmt, ordinals []uint32, meta *tableMeta) []insertExprCol {
	nCols := len(insert.Columns)
	useOrdinals := len(ordinals) == nCols
	if p.insert == insert && p.meta == meta && p.ordinalsLen == len(ordinals) && len(p.cols) == nCols {
		return p.cols
	}
	p.insert = insert
	p.meta = meta
	p.ordinalsLen = len(ordinals)
	if cap(p.cols) < nCols {
		p.cols = make([]insertExprCol, nCols)
	} else {
		p.cols = p.cols[:nCols]
	}
	p.quotedBuf = p.quotedBuf[:0]
	for step := range nCols {
		idx := step
		if useOrdinals {
			idx = int(ordinals[step])
		}
		col := insert.Columns[idx]
		var key string
		if len(col.Segments) == 1 && !col.Segments[0].IsIndex {
			key = col.Segments[0].Key
		} else {
			key = col.Spec()
		}
		st := uint32(len(p.quotedBuf))
		p.quotedBuf = appendJSONString(p.quotedBuf, key)
		p.quotedBuf = append(p.quotedBuf, ':')
		p.cols[step] = insertExprCol{
			idx:         idx,
			quotedStart: st,
			quotedEnd:   uint32(len(p.quotedBuf)),
			isJSON:      len(col.Segments) == 1 && !col.Segments[0].IsIndex && isJSONColumn(meta, col.Segments[0].Key),
		}
	}
	return p.cols
}

// appendFlatInsertOperandDirect appends common literal and parameter operands
// directly into dst without boxing into any. Returns ok=false for unusual,
// pointer, raw, or invalid inputs so the caller falls back to
// operandValueWithValidation + appendScalarJSON with identical error priority.
func appendFlatInsertOperandDirect(dst []byte, op *sqlast.Operand, args []any, isJSON bool) ([]byte, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		if !validJSONNumber(op.Text) {
			return dst, false
		}
		return append(dst, op.Text...), true
	case sqlast.OperandString:
		if op.Text == "null" && isJSON {
			return append(dst, "null"...), true
		}
		return appendJSONString(dst, op.Text), true
	case sqlast.OperandBool:
		if op.Bool {
			return append(dst, "true"...), true
		}
		return append(dst, "false"...), true
	case sqlast.OperandNull:
		return append(dst, "null"...), true
	case sqlast.OperandParam:
		if op.Ordinal >= len(args) {
			return dst, false
		}
		switch v := args[op.Ordinal].(type) {
		case nil:
			return append(dst, "null"...), true
		case bool:
			if v {
				return append(dst, "true"...), true
			}
			return append(dst, "false"...), true
		case int:
			return strconv.AppendInt(dst, int64(v), 10), true
		case int8:
			return strconv.AppendInt(dst, int64(v), 10), true
		case int16:
			return strconv.AppendInt(dst, int64(v), 10), true
		case int32:
			return strconv.AppendInt(dst, int64(v), 10), true
		case int64:
			return strconv.AppendInt(dst, v, 10), true
		case uint:
			return strconv.AppendUint(dst, uint64(v), 10), true
		case uint8:
			return strconv.AppendUint(dst, uint64(v), 10), true
		case uint16:
			return strconv.AppendUint(dst, uint64(v), 10), true
		case uint32:
			return strconv.AppendUint(dst, uint64(v), 10), true
		case uint64:
			return strconv.AppendUint(dst, v, 10), true
		case float32:
			out, ok := vibejsonsimd.AppendFloat32(dst, v)
			if !ok {
				return dst, false
			}
			return out, true
		case float64:
			out, ok := vibejsonsimd.AppendFloat64(dst, v)
			if !ok {
				return dst, false
			}
			return out, true
		case string:
			return appendJSONString(dst, v), true
		case []byte:
			return appendJSONString(dst, byteview.String(v)), true
		default:
			return dst, false
		}
	default:
		return dst, false
	}
}

func encodeFlatInsertDocumentWithExprs(
	src string,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	env ExprEnv,
	meta *tableMeta,
) ([]byte, error) {
	return encodeFlatInsertDocumentWithExprsPlanInto(nil, nil, src, insert, row, args, maxDocumentBytes, env, meta, nil, nil, nil)
}

func encodeFlatInsertDocumentWithExprsInto(
	dst []byte,
	ordinals []uint32,
	src string,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	env ExprEnv,
	meta *tableMeta,
	tsvScratch *pgfts.TSVector,
	tsvBufPtr *[]byte,
) ([]byte, error) {
	return encodeFlatInsertDocumentWithExprsPlanInto(dst, ordinals, src, insert, row, args, maxDocumentBytes, env, meta, tsvScratch, tsvBufPtr, nil)
}

func matchDirectJSONLiteralCast(expr *sqlast.ScalarExpr, args []any) (string, bool) {
	if expr == nil || expr.Kind != sqlast.ScalarCast || expr.Cast != sqlast.ScalarCastJSON {
		return "", false
	}
	raw, ok := directScalarStringArg(expr.Left, args)
	if !ok {
		return "", false
	}
	return strings.TrimSpace(raw), true
}

func encodeFlatInsertDocumentWithExprsPlanInto(
	dst []byte,
	ordinals []uint32,
	src string,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	env ExprEnv,
	meta *tableMeta,
	tsvScratch *pgfts.TSVector,
	tsvBufPtr *[]byte,
	plan *insertExprPlan,
) ([]byte, error) {
	if len(insert.Columns) != len(row.Values) {
		return dst, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	nCols := len(insert.Columns)
	var exprMapBuf [32]int
	var exprMap []int
	var tsvCfgBuf [32]pgfts.Config
	var tsvCfgs []pgfts.Config
	var tsvTextBuf [32]string
	var tsvTexts []string
	var jsonTrimBuf [32]string
	var jsonTrims []string
	if nCols <= len(exprMapBuf) {
		exprMap = exprMapBuf[:nCols]
		tsvCfgs = tsvCfgBuf[:nCols]
		tsvTexts = tsvTextBuf[:nCols]
		jsonTrims = jsonTrimBuf[:nCols]
	} else {
		exprMap = make([]int, nCols)
		tsvCfgs = make([]pgfts.Config, nCols)
		tsvTexts = make([]string, nCols)
		jsonTrims = make([]string, nCols)
	}
	var localPlan insertExprPlan
	if plan == nil {
		plan = &localPlan
	}
	cols := plan.computed[:0]
	for i := range nCols {
		exprMap[i] = -1
		if i < len(row.Exprs) && row.Exprs[i] != nil {
			if cfg, text, direct := matchDirectToTSVectorWithText(row.Exprs[i], args); direct {
				exprMap[i] = -2 // sentinel: direct in-process to_tsvector
				tsvCfgs[i] = cfg
				tsvTexts[i] = text
				continue
			}
			if trimmed, direct := matchDirectJSONLiteralCast(row.Exprs[i], args); direct && vibejson.Valid(byteview.Bytes(trimmed)) {
				exprMap[i] = -3 // sentinel: direct in-process json/jsonb literal cast
				jsonTrims[i] = trimmed
				continue
			}
			exprMap[i] = len(cols)
			cols = append(cols, sqlast.ResultColumn{Scalar: row.Exprs[i], Pos: row.Exprs[i].Pos})
		}
	}
	var evalCursor query.Cursor
	if len(cols) > 0 {
		plan.computed = cols
		var expressions *query.InsertRowExpressions
		var err error
		owned := true
		if plan.statement != nil {
			expressions, owned, err = plan.statement.InsertRowExpressions(row, cols)
		} else {
			expressions, err = query.PrepareInsertRowExpressions(src, cols, len(args))
		}
		if err != nil {
			return dst, err
		}
		if owned {
			defer expressions.Release()
		}
		env.bind(&expressions.Exec.Options)
		cur, err := expressions.Run(args)
		if err != nil {
			return dst, err
		}
		if !cur.Next() {
			return dst, errors.New("vibedb: INSERT VALUES expression evaluation returned no row")
		}
		evalCursor = cur
	}
	start := len(dst)
	if dst == nil {
		dst = make([]byte, 0, nCols*24+2)
	}
	var tsvBuf []byte
	if tsvBufPtr != nil {
		tsvBuf = (*tsvBufPtr)[:0]
	}
	planCols := plan.prepare(insert, ordinals, meta)
	quotedBuf := plan.quotedBuf

	dst = append(dst, '{')
	wrote := 0
	for step := range nCols {
		pc := planCols[step]
		i := pc.idx
		if row.Values[i].Kind == sqlast.OperandDefault {
			continue
		}
		if wrote > 0 {
			dst = append(dst, ',')
		}
		wrote++
		dst = append(dst, quotedBuf[pc.quotedStart:pc.quotedEnd]...)
		if exprMap[i] == -2 {
			if tsvScratch == nil {
				tsvScratch = new(pgfts.TSVector)
			}
			pgfts.ToTSVectorBytesInto(tsvScratch, tsvCfgs[i], byteview.Bytes(tsvTexts[i]))
			tsvBuf = pgfts.FormatTSVectorAppend(tsvBuf[:0], tsvScratch)
			if tsvBufPtr != nil {
				*tsvBufPtr = tsvBuf
			}
			if plainInsertText(tsvBuf) {
				dst = append(dst, '"')
				dst = append(dst, tsvBuf...)
				dst = append(dst, '"')
			} else {
				dst = appendJSONString(dst, byteview.String(tsvBuf))
			}
			continue
		}
		if exprMap[i] == -3 {
			dst = append(dst, jsonTrims[i]...)
			continue
		}
		if exprMap[i] >= 0 {
			cell := evalCursor.Cell(exprMap[i])
			if cell.IsNull() {
				dst = append(dst, "null"...)
			} else {
				val := cell.JSON()
				if cell.Kind() == query.TypeNumber {
					if integer, ok := canonicalComputedInteger(val, maxDocumentBytes); ok {
						val = integer
					}
				}
				dst = append(dst, val...)
			}
			continue
		}
		var ok bool
		if dst, ok = appendFlatInsertOperandDirect(dst, &row.Values[i], args, pc.isJSON); ok {
			continue
		}
		val, err := operandValueWithValidation(row.Values[i], args, false, true, meta, insert.Columns[i].Segments[0].Key)
		if err != nil {
			return dst[:start], err
		}
		dst, err = appendScalarJSON(dst, val)
		if err != nil {
			return dst[:start], err
		}
	}
	dst = append(dst, '}')
	if len(dst)-start > maxDocumentBytes {
		return dst[:start], durable.ErrDocumentTooLarge
	}
	return dst, nil
}

func matchDirectToTSVectorWithText(expr *sqlast.ScalarExpr, args []any) (pgfts.Config, string, bool) {
	if expr == nil || expr.Kind != sqlast.ScalarFunc || !strings.EqualFold(expr.Value.Text, "to_tsvector") {
		return 0, "", false
	}
	switch len(expr.Whens) {
	case 1:
		text, ok := directScalarStringArg(expr.Whens[0].Result, args)
		return pgfts.ConfigEnglish, text, ok
	case 2:
		cfgStr, ok := directScalarStringArg(expr.Whens[0].Result, args)
		if !ok {
			return 0, "", false
		}
		cfg, err := pgfts.ParseConfig(cfgStr)
		if err != nil {
			return 0, "", false
		}
		text, ok := directScalarStringArg(expr.Whens[1].Result, args)
		return cfg, text, ok
	default:
		return 0, "", false
	}
}

func encodeFlatInsertDocument(
	ordinals []uint32,
	keyJSONBytes uint64,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
) ([]byte, error) {
	return encodeFlatInsertDocumentInto(nil, ordinals, keyJSONBytes, insert, row, args, maxDocumentBytes, false, nil)
}

// Prepared numeric and string literals have stable string headers in the AST.
// Borrow it during both the capacity pass and encoding instead of boxing it.
func flatInsertOperand(op *sqlast.Operand, args []any, meta *tableMeta, column string) (any, error) {
	switch op.Kind {
	case sqlast.OperandNumber:
		return (*query.Number)(&op.Text), nil
	case sqlast.OperandString:
		// Keep JSON null coercion in operandValueWithValidation.
		if op.Text != "null" {
			return &op.Text, nil
		}
	}
	return operandValueWithValidation(*op, args, false, false, meta, column)
}

func encodeFlatInsertDocumentInto(
	dst []byte,
	ordinals []uint32,
	keyJSONBytes uint64,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	rawValidated bool,
	meta *tableMeta,
) ([]byte, error) {
	if len(ordinals) == 0 || len(insert.Columns) != len(row.Values) {
		return dst, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	if maxDocumentBytes < 0 {
		return dst, durable.ErrDocumentTooLarge
	}
	maxBytes := uint64(maxDocumentBytes)
	encodedBytes := uint64(2)                      // opening and closing object braces
	structuralBytes := uint64(len(insert.Columns)) // one colon per field
	if len(insert.Columns) > 1 {
		structuralBytes += uint64(len(insert.Columns) - 1) // commas
	}
	for index := range insert.Columns {
		if row.Values[index].Kind == sqlast.OperandDefault {
			continue
		}
		value, err := flatInsertOperand(&row.Values[index], args, meta, insert.Columns[index].Segments[0].Key)
		if err != nil {
			return dst, err
		}
		scalarBytes, err := flatScalarEncodedCapacityWithRaw(value, maxBytes, rawValidated)
		if err != nil {
			return dst, err
		}
		if !addFlatEncodedBytes(&encodedBytes, scalarBytes, maxBytes) {
			return dst, durable.ErrDocumentTooLarge
		}
	}
	// Inspect operands before rejecting immutable key/structure overhead so an
	// unbound or malformed scalar retains binding-error priority.
	if !addFlatEncodedBytes(&encodedBytes, keyJSONBytes, maxBytes) ||
		!addFlatEncodedBytes(&encodedBytes, structuralBytes, maxBytes) {
		return dst, durable.ErrDocumentTooLarge
	}
	document := flatInsertDocumentPool.Get().(*flatInsertDocument)
	*document = flatInsertDocument{
		insert: insert, row: row, args: args, ordinals: ordinals, meta: meta,
	}
	need := int(encodedBytes)
	if dst == nil {
		dst = make([]byte, 0, need)
	} else if cap(dst)-len(dst) < need {
		grown := make([]byte, len(dst), len(dst)+max(need, cap(dst)))
		copy(grown, dst)
		dst = grown
	}
	encoded, err := flatInsertEncoder().AppendJSON(dst, document)
	documentErr := document.err
	releaseFlatInsertDocument(document)
	if documentErr != nil {
		return dst, documentErr
	}
	return encoded, err
}

func releaseFlatInsertDocument(document *flatInsertDocument) {
	*document = flatInsertDocument{}
	flatInsertDocumentPool.Put(document)
}

func flatScalarEncodedCapacity(value any, limit uint64) (uint64, error) {
	return flatScalarEncodedCapacityWithRaw(value, limit, false)
}

func flatScalarEncodedCapacityWithRaw(value any, limit uint64, rawValidated bool) (uint64, error) {
	var encoded uint64
	switch value := value.(type) {
	case nil:
		encoded = 4
	case bool:
		if value {
			encoded = 4
		} else {
			encoded = 5
		}
	case int:
		encoded = flatIntBytes(int64(value))
	case int8:
		encoded = flatIntBytes(int64(value))
	case int16:
		encoded = flatIntBytes(int64(value))
	case int32:
		encoded = flatIntBytes(int64(value))
	case int64:
		encoded = flatIntBytes(value)
	case uint:
		encoded = flatUintBytes(uint64(value))
	case uint8:
		encoded = flatUintBytes(uint64(value))
	case uint16:
		encoded = flatUintBytes(uint64(value))
	case uint32:
		encoded = flatUintBytes(uint64(value))
	case uint64:
		encoded = flatUintBytes(value)
	case float32:
		return flatFloat64EncodedBytes(float64(value), limit)
	case float64:
		return flatFloat64EncodedBytes(value, limit)
	case string:
		return flatJSONStringEncodedBytes(value, limit)
	case []byte:
		return flatJSONStringEncodedBytes(byteview.String(value), limit)
	case query.Number:
		encoded = uint64(len(value))
	case vibejson.RawValue:
		if rawValidated {
			encoded = uint64(len(value.TrimSpace().Src))
		} else {
			raw, ok := flatInsertRawValueBytes(value)
			if !ok {
				return 0, errors.New("vibedb: raw scalar parameter must be a JSON number, object, or array")
			}
			encoded = uint64(len(raw))
		}
	case *bool:
		if *value {
			encoded = 4
		} else {
			encoded = 5
		}
	case *int64:
		encoded = flatIntBytes(*value)
	case *float64:
		return flatFloat64EncodedBytes(*value, limit)
	case *string:
		return flatJSONStringEncodedBytes(*value, limit)
	case *query.Number:
		encoded = uint64(len(*value))
	default:
		return 0, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
	if encoded > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatFloat64EncodedBytes(value float64, limit uint64) (uint64, error) {
	var scratch [32]byte
	encoded, ok := vibejsonsimd.AppendFloat64(scratch[:0], value)
	if !ok {
		return 0, errors.New("vibedb: numeric parameters must be finite JSON numbers")
	}
	if uint64(len(encoded)) > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return uint64(len(encoded)), nil
}

func addFlatEncodedBytes(total *uint64, additional, limit uint64) bool {
	if *total > limit || additional > limit-*total {
		return false
	}
	*total += additional
	return true
}

// flatJSONStringEncodedBytes validates UTF-8 and returns the exact byte count
// emitted by TrustedAppender.String under HTML-safe JSON escaping. One scanner
// pass therefore replaces a separate validation pass and
// a conservative capacity guess.
func flatJSONStringEncodedBytes(value string, limit uint64) (uint64, error) {
	encoded := uint64(2)
	tooLarge := false
	if !addFlatEncodedBytes(&encoded, uint64(len(value)), limit) {
		tooLarge = true
	}
	raw := byteview.Bytes(value)
	for cursor := 0; cursor < len(raw); {
		special := scanner.IndexHTMLStringSpecial(raw, cursor)
		if special == len(raw) {
			break
		}
		if raw[special] < utf8.RuneSelf {
			extra := uint64(1)
			switch raw[special] {
			case '\b', '\f', '\n', '\r', '\t', '"', '\\':
			default:
				extra = 5
			}
			if !tooLarge && !addFlatEncodedBytes(&encoded, extra, limit) {
				tooLarge = true
			}
			cursor = special + 1
			continue
		}
		r, width := utf8.DecodeRune(raw[special:])
		if r == utf8.RuneError && width == 1 {
			return 0, errors.New("vibedb: a flat INSERT string must be valid UTF-8")
		}
		if (r == '\u2028' || r == '\u2029') && !tooLarge &&
			!addFlatEncodedBytes(&encoded, 3, limit) {
			tooLarge = true
		}
		cursor = special + width
	}
	if tooLarge {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatIntBytes(value int64) uint64 {
	if value >= 0 {
		return flatUintBytes(uint64(value))
	}
	return 1 + flatUintBytes(uint64(-(value+1))+1)
}

func flatUintBytes(value uint64) uint64 {
	encoded := uint64(1)
	for value >= 10 {
		value /= 10
		encoded++
	}
	return encoded
}

func appendFlatInsertScalar(
	w vibejson.TrustedAppender,
	value any,
) (vibejson.TrustedAppender, error) {
	switch value := value.(type) {
	case nil:
		return w.Null(), nil
	case bool:
		return w.Bool(value), nil
	case int:
		return w.Int(int64(value)), nil
	case int8:
		return w.Int(int64(value)), nil
	case int16:
		return w.Int(int64(value)), nil
	case int32:
		return w.Int(int64(value)), nil
	case int64:
		return w.Int(value), nil
	case uint:
		return w.Uint(uint64(value)), nil
	case uint8:
		return w.Uint(uint64(value)), nil
	case uint16:
		return w.Uint(uint64(value)), nil
	case uint32:
		return w.Uint(uint64(value)), nil
	case uint64:
		return w.Uint(value), nil
	case float32:
		// Preserve the old flat-INSERT rule: widen first, then choose the
		// shortest exact float64 spelling.
		return w.Float64(float64(value)), nil
	case float64:
		return w.Float64(value), nil
	case string:
		return w.String(value), nil
	case []byte:
		return w.String(byteview.String(value)), nil
	case query.Number:
		return appendFlatInsertNumber(w, byteview.Bytes(string(value)))
	case vibejson.RawValue:
		// RawValue was already validated during the capacity pass
		// (flatScalarEncodedCapacityWithRaw / runtimeValues); avoid re-parsing.
		return w.RawBytesUnchecked(value.TrimSpace().Src), nil
	case *bool:
		return w.Bool(*value), nil
	case *int64:
		return w.Int(*value), nil
	case *float64:
		return w.Float64(*value), nil
	case *string:
		return w.String(*value), nil
	case *query.Number:
		return appendFlatInsertNumber(w, byteview.Bytes(string(*value)))
	default:
		return w, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
}

func appendFlatInsertNumber(
	w vibejson.TrustedAppender,
	raw []byte,
) (vibejson.TrustedAppender, error) {
	if !vibejson.ValidNumber(raw) {
		return w, fmt.Errorf("vibedb: invalid JSON number %q", raw)
	}
	return w.RawBytesUnchecked(raw), nil
}

// flatInsertRawValueBytes validates a vibejson.RawValue parameter for flat
// INSERT encoding: exact JSON numbers (zero-copy) or validated JSON objects
// and arrays (for typed OBJECT/ARRAY/ANY/JSON columns).
func flatInsertRawValueBytes(value vibejson.RawValue) ([]byte, bool) {
	raw := value.TrimSpace().Src
	if len(raw) == 0 {
		return nil, false
	}
	if raw[0] == '{' || raw[0] == '[' {
		if vibejson.Valid(raw) {
			return raw, true
		}
		return nil, false
	}
	return value.NumberBytes()
}
