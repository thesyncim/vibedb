package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"strings"
	"sync"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibetin/pgfts"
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
	limits, err := t.mutationLimits()
	if err != nil {
		return nil, err
	}
	maxInsertRows := limits.MaxBatchDocuments
	maxInsertBytes := limits.MaxBatchBytes
	if t.isColumnar() && source == nil &&
		c.db.getReplicatedApplyTable() == nil && c.db.getReplicatedChildStageClaim() == nil {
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
	return c.rejectExistingSeedsMode(ctx, t.collection, seeds, t.isColumnar())
}

func (c *conn) rejectExistingSeedsMode(
	ctx context.Context,
	collection *durable.Table,
	seeds []seedDocument,
	columnar bool,
) error {
	cancellable := ctx.Done() != nil
	for _, seed := range seeds {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		var found bool
		var err error
		if columnar {
			found, err = hasColumnarKeyInTable(collection, byteview.Bytes(seed.key))
		} else {
			found, err = collection.LatestContainsKey(byteview.Bytes(seed.key))
		}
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
		e := acquireTypedRowEncoder()
		defer e.release()
		if e.encodeSeeds(typed, seeds) {
			if len(seeds) == 1 {
				_, err := collection.Put(byteview.Bytes(seeds[0].key), e.rows)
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
	c.insertKeyRaw = memlife.ReuseBytes(c.insertKeyRaw, maxRetainedFlatInsertBuf)
}

func (c *conn) resetInsertScratch() {
	c.resetInsertSeeds()
	c.resetInsertKeyRaw()
	c.flatInsertBuf = memlife.ReuseBytes(c.flatInsertBuf, maxRetainedFlatInsertBuf)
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

var flatInsertDocumentPool = memlife.NewPool[flatInsertDocument](nil, func(d *flatInsertDocument) bool {
	*d = flatInsertDocument{}
	return true
})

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
			isJSON:      len(col.Segments) == 1 && !col.Segments[0].IsIndex && meta.isJSONColumn(col.Segments[0].Key),
		}
	}
	return p.cols
}

func (p *insertExprPlan) evalRow(
	src string, row *sqlast.InsertRow, cols []sqlast.ResultColumn, args []any, env ExprEnv,
) (*query.InsertRowExpressions, bool, query.Cursor, error) {
	p.computed = cols
	var expressions *query.InsertRowExpressions
	var zeroCur query.Cursor
	var err error
	owned := true
	if p.statement != nil {
		expressions, owned, err = p.statement.InsertRowExpressions(row, cols)
	} else {
		expressions, err = query.PrepareInsertRowExpressions(src, cols, len(args))
	}
	if err != nil {
		return nil, false, zeroCur, err
	}
	env.bind(&expressions.Exec.Options)
	cur, err := expressions.Run(args)
	if err != nil {
		if owned {
			expressions.Release()
		}
		return nil, false, zeroCur, err
	}
	if !cur.Next() {
		if owned {
			expressions.Release()
		}
		return nil, false, zeroCur, fmt.Errorf("vibedb: INSERT VALUES expression evaluation returned no row")
	}
	return expressions, owned, cur, nil
}

type flatExprCol struct {
	text   string
	idx    int
	tsvCfg pgfts.Config
}

func (p *insertExprPlan) matchRowExprs(row *sqlast.InsertRow, args []any, exprs []flatExprCol) []sqlast.ResultColumn {
	cols := p.computed[:0]
	for i := range exprs {
		exprs[i].idx = -1
		if i < len(row.Exprs) && row.Exprs[i] != nil {
			if cfg, text, direct := matchDirectToTSVectorWithText(row.Exprs[i], args); direct {
				exprs[i] = flatExprCol{idx: -2, tsvCfg: cfg, text: text}
				continue
			}
			if trimmed, direct := matchDirectJSONLiteralCast(row.Exprs[i], args); direct && vibejson.Valid(byteview.Bytes(trimmed)) {
				exprs[i] = flatExprCol{idx: -3, text: trimmed}
				continue
			}
			exprs[i].idx = len(cols)
			cols = append(cols, sqlast.ResultColumn{Scalar: row.Exprs[i], Pos: row.Exprs[i].Pos})
		}
	}
	return cols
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

func appendJSONBool(dst []byte, v bool) []byte {
	if v {
		return append(dst, "true"...)
	}
	return append(dst, "false"...)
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
