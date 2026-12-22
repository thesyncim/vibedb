package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// ErrMergeCardinality reports that a single MERGE command attempted to update
// or delete the same target row more than once (PostgreSQL SQLSTATE 21000).
var ErrMergeCardinality = errors.New("vibedb: MERGE command cannot affect row a second time")

func (c *conn) execMergeContext(
	ctx context.Context,
	m *sqlast.MergeStmt,
	args []any,
) (sqldriver.Result, error) {
	affected, _, _, err := c.runMergeInternal(ctx, m, args, false)
	if err != nil {
		return nil, err
	}
	return result{affected: affected}, nil
}

func prepareMergeReturningQuery(m *sqlast.MergeStmt) (*query.Statement, error) {
	if m == nil || m.Returning == nil {
		return nil, errors.New("vibedb: MERGE statement has no RETURNING clause")
	}
	fromClause := quoteSQLIdent(m.TargetTable)
	if m.TargetAlias != "" {
		fromClause += " AS " + quoteSQLIdent(m.TargetAlias)
	}
	return query.PrepareStatement(fmt.Sprintf("SELECT %s FROM %s", m.ReturningSQL, fromClause))
}

func (c *conn) queryMergeReturningCursor(
	ctx context.Context,
	m *sqlast.MergeStmt,
	args []any,
	fallbackCols []string,
) (query.Cursor, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return query.Cursor{}, err
	}
	_, cols, cellRows, err := c.runMergeInternal(ctx, m, args, true)
	if err != nil {
		return query.Cursor{}, err
	}
	if len(cols) == 0 {
		cols = fallbackCols
	}
	res := &query.Result{
		Columns:  make([]query.ResultColumn, len(cols)),
		RowCount: len(cellRows),
	}
	for ci, name := range cols {
		cells := make([]query.Cell, len(cellRows))
		for ri, row := range cellRows {
			if ci < len(row) {
				cells[ri] = row[ci]
			} else {
				cells[ri] = query.NullCell()
			}
		}
		res.Columns[ci] = query.ResultColumn{
			Header: name,
			Cells:  cells,
		}
	}
	return query.NewResultCursor(res)
}

func cloneMergeCell(cell query.Cell) (query.Cell, error) {
	if cell.IsNull() {
		return query.NullCell(), nil
	}
	raw := cell.AppendJSON(nil)
	return query.ParseJSONCell(raw)
}

func (c *conn) runMergeInternal(
	ctx context.Context,
	m *sqlast.MergeStmt,
	args []any,
	wantReturning bool,
) (int64, []string, [][]query.Cell, error) {
	if m == nil {
		return 0, nil, nil, errors.New("vibedb: MERGE statement is nil")
	}
	// Outer MERGE execution has already enforced RBAC (target INSERT/UPDATE/DELETE
	// per WHEN clause + SELECT on source). Suspend activeRole for the internal
	// source scan.
	savedRole := c.activeRole
	c.activeRole = ""
	defer func() { c.activeRole = savedRole }()
	// Copy args because nested QueryContext calls on c reuse and clear c.args.
	if len(args) > 0 {
		args = append([]any(nil), args...)
	}
	targetAlias := m.TargetAlias
	if targetAlias == "" {
		targetAlias = m.TargetTable
	}
	sourceAlias := m.SourceAlias
	if sourceAlias == "" {
		sourceAlias = m.SourceTable
	}
	if targetAlias == sourceAlias {
		return 0, nil, nil, fmt.Errorf("vibedb: MERGE target and source cannot share the same name or alias %q", targetAlias)
	}

	targetTbl, limits, srcIsTable, err := c.resolveMergeRelations(m)
	if err != nil {
		return 0, nil, nil, err
	}
	targetMeta := targetTbl.meta
	var srcResolver sqlast.ColumnTypeResolver = c
	if srcIsTable && len(m.SourceColumns) != 0 {
		declared := c.mergeSourceTableColumns(m.SourceTable)
		if _, err := mergeSourceNames(declared, m.SourceColumns); err != nil {
			return 0, nil, nil, err
		}
		srcResolver = AliasedTableColumns(c, declared, m.SourceColumns)
	}
	source := RelationType{Name: sourceAlias, Table: m.SourceTable, Columns: srcResolver}
	if !srcIsTable {
		text := m.SourceSQL
		if m.SourceQuery == nil {
			text = "SELECT * FROM " + quoteSQLIdent(m.SourceTable)
		}
		prepared, prepErr := c.prepareContext(ctx, text)
		if prepErr != nil {
			return 0, nil, nil, prepErr
		}
		defer prepared.Close()
		if prepared.tree != nil {
			source = RelationType{Name: sourceAlias, Query: prepared.tree.Select, QueryColumns: m.SourceColumns}
		}
	}
	types := RelationTypes{{Name: targetAlias, Table: m.TargetTable, Columns: targetMeta}, source}
	params := make([]sqlast.SQLType, max(m.Params, len(args)))
	if c.db != nil {
		c.db.mu.RLock()
	}
	plan, err := CompileMerge(m, mergeTableOf(targetMeta), types, params, nil, c.transactionNow())
	if c.db != nil {
		c.db.mu.RUnlock()
	}
	if err != nil {
		return 0, nil, nil, err
	}
	defer plan.Release()
	if err := CoerceParameters(args, params, c.transactionNow()); err != nil {
		return 0, nil, nil, err
	}

	// MERGE runs atomically in an internal transaction (autocommit) or an
	// internal savepoint (inside a user transaction).
	startedTx := false
	var internalTx sqldriver.Tx
	const internalSP = "__vibedb_merge_internal_sp"
	if !c.inActiveTx() {
		if internalTx, err = c.BeginTx(ctx, sqldriver.TxOptions{}); err != nil {
			return 0, nil, nil, err
		}
		startedTx = true
	} else if err := c.execSavepointTree(&sqlast.Statement{
		Kind:      sqlast.KindSavepoint,
		Savepoint: &sqlast.SavepointStmt{Name: internalSP},
	}); err != nil {
		return 0, nil, nil, err
	}
	fail := func(err error) (int64, []string, [][]query.Cell, error) {
		if startedTx {
			return 0, nil, nil, errors.Join(err, internalTx.Rollback())
		}
		return 0, nil, nil, errors.Join(err,
			c.execSavepointTree(&sqlast.Statement{
				Kind:                sqlast.KindRollbackToSavepoint,
				RollbackToSavepoint: &sqlast.SavepointStmt{Name: internalSP},
			}),
			c.execSavepointTree(&sqlast.Statement{
				Kind:             sqlast.KindReleaseSavepoint,
				ReleaseSavepoint: &sqlast.SavepointStmt{Name: internalSP},
			}))
	}

	// MERGE is one statement. As in PostgreSQL its BEFORE statement triggers
	// fire before the source is read, once for each action type a WHEN
	// clause names, in INSERT, UPDATE, DELETE order, and each action type
	// collects its own transition rows.
	owner := &stmt{conn: c}
	defer owner.Close()
	triggers := mergeTriggers(owner, targetMeta, m)
	if err := triggers.fireBefore(ctx); err != nil {
		return fail(err)
	}
	sourceDocs, err := c.materializeMergeSource(ctx, m, srcIsTable, sliceMergeArgs(args, m.SourceParamBase, m.SourceParamCount))
	if err != nil {
		return fail(err)
	}
	affected, images, err := c.runMergeWithSource(ctx, owner, m, plan, targetMeta, limits, sourceDocs, args, &triggers, wantReturning)
	if err != nil {
		return fail(err)
	}
	var retCols []string
	var retRows [][]query.Cell
	if wantReturning {
		if retCols, retRows, err = c.mergeReturning(plan, images, sliceMergeArgs(args, m.ReturningParamBase, m.ReturningParamCount)); err != nil {
			return fail(err)
		}
	}
	if startedTx {
		if err := internalTx.Commit(); err != nil {
			return 0, nil, nil, err
		}
	} else if err := c.execSavepointTree(&sqlast.Statement{
		Kind:             sqlast.KindReleaseSavepoint,
		ReleaseSavepoint: &sqlast.SavepointStmt{Name: internalSP},
	}); err != nil {
		return 0, nil, nil, err
	}
	return affected, retCols, retRows, nil
}

// resolveMergeRelations finds MERGE's target in the session's temporary or
// memory tables first, as name resolution does, then in the file catalog.
// It reports the target, its write limits and whether the source names a
// table.
func (c *conn) resolveMergeRelations(m *sqlast.MergeStmt) (*table, durable.Options, bool, error) {
	if temp := c.lookupTempTable(m.TargetTable); temp != nil {
		if temp.materialization != nil {
			return nil, durable.Options{}, false, mergeIntoMaterializedView(m)
		}
		return temp.asTableWrapper(), tempMutationLimits(), c.mergeSourceIsTable(m), nil
	}
	if c.memory != nil {
		if c.temps.views[m.TargetTable] != nil {
			return nil, durable.Options{}, false, mergeIntoView(m)
		}
		return nil, durable.Options{}, false, fmt.Errorf("%w: %q", ErrTableNotFound, m.TargetTable)
	}
	c.db.mu.RLock()
	targetTbl := c.db.tables[m.TargetTable]
	isView := c.db.catalog.Views[m.TargetTable] != nil
	c.db.mu.RUnlock()
	if isView {
		return nil, durable.Options{}, false, mergeIntoView(m)
	}
	if targetTbl == nil {
		return nil, durable.Options{}, false, fmt.Errorf("%w: %q", ErrTableNotFound, m.TargetTable)
	}
	if targetTbl.meta.isMaterializedView() {
		return nil, durable.Options{}, false, mergeIntoMaterializedView(m)
	}
	limits, err := durable.NormalizeOptions(durableOptions(targetTbl))
	if err != nil {
		return nil, durable.Options{}, false, err
	}
	return targetTbl, limits, c.mergeSourceIsTable(m), nil
}

func (c *conn) mergeSourceIsTable(m *sqlast.MergeStmt) bool {
	if m.SourceTable == "" {
		return false
	}
	if c.lookupTempTable(m.SourceTable) != nil {
		return true
	}
	if c.db == nil {
		return false
	}
	c.db.mu.RLock()
	defer c.db.mu.RUnlock()
	return c.db.tables[m.SourceTable] != nil
}

func mergeIntoView(m *sqlast.MergeStmt) error {
	return &wrongObjectTypeError{
		operation: "MERGE",
		name:      m.TargetTable,
		hint:      "merge into a base table instead; views are read-only",
		pos:       m.Pos,
	}
}

func mergeIntoMaterializedView(m *sqlast.MergeStmt) error {
	return &wrongObjectTypeError{
		operation: "MERGE",
		name:      m.TargetTable,
		actual:    "materialized view",
		expected:  "table",
		hint:      "materialized views are read-only; use REFRESH MATERIALIZED VIEW to update their contents",
		pos:       m.Pos,
	}
}

func (c *conn) materializeMergeSource(
	ctx context.Context,
	m *sqlast.MergeStmt,
	srcIsTable bool,
	args []any,
) ([][]byte, error) {
	if m.SourceTable != "" && srcIsTable {
		return c.materializeTableDocs(ctx, m.SourceTable, m.SourceColumns)
	}
	var srcSQL string
	var namedArgs []sqldriver.NamedValue
	if m.SourceQuery != nil {
		srcSQL = m.SourceSQL
		if m.SourceQuery.Params > 0 && len(args) > 0 {
			n := m.SourceQuery.Params
			if n > len(args) {
				n = len(args)
			}
			namedArgs = make([]sqldriver.NamedValue, n)
			for i := 0; i < n; i++ {
				namedArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: args[i]}
			}
		}
	} else {
		srcSQL = "SELECT * FROM " + quoteSQLIdent(m.SourceTable)
	}
	subStmt, err := c.prepareContext(ctx, srcSQL)
	if err != nil {
		return nil, fmt.Errorf("vibedb: prepare MERGE USING source: %w", err)
	}
	defer subStmt.Close()
	r, err := subStmt.QueryContext(ctx, namedArgs)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if vr, ok := r.(*rows); ok {
		if vr.closed {
			return nil, nil
		}
		return MergeSourceRows(&vr.cursor, r.Columns(), m.SourceColumns)
	}
	cols, err := mergeSourceNames(r.Columns(), m.SourceColumns)
	if err != nil {
		return nil, err
	}
	var docs [][]byte
	for {
		row := make([]sqldriver.Value, len(cols))
		nErr := r.Next(row)
		if nErr == io.EOF {
			break
		}
		if nErr != nil {
			return nil, nErr
		}
		doc, encErr := encodeMergeSourceRowJSON(cols, row)
		if encErr != nil {
			return nil, encErr
		}
		docs = append(docs, doc)
	}
	return docs, nil
}

func mergeSourceNames(columns, alias []string) ([]string, error) {
	if len(alias) == 0 {
		return columns, nil
	}
	if len(columns) != len(alias) {
		return nil, fmt.Errorf("vibedb: MERGE USING source has %d columns but alias lists %d columns", len(columns), len(alias))
	}
	return alias, nil
}

// MergeSourceRows reads the rows of MERGE's source query as documents. alias
// renames the columns when it is not empty.
func MergeSourceRows(cursor *query.Cursor, columns, alias []string) ([][]byte, error) {
	columns, err := mergeSourceNames(columns, alias)
	if err != nil {
		return nil, err
	}
	whole := len(alias) == 0 && len(columns) == 1 && (columns[0] == "*" || columns[0] == sqlast.DocumentColumn)
	var docs [][]byte
	for cursor.Next() {
		if whole {
			if cell := cursor.Cell(0); !cell.IsNull() {
				if raw := cell.JSON(); len(raw) > 0 && raw[0] == '{' {
					docs = append(docs, append([]byte(nil), raw...))
					continue
				}
			}
		}
		doc := make([]byte, 0, 128)
		for i, column := range columns {
			value := jsonNullBytes
			if cell := cursor.Cell(i); !cell.IsNull() {
				value = cell.JSON()
			}
			doc = appendMergeSourceField(doc, column, value)
		}
		docs = append(docs, append(doc, '}'))
	}
	return docs, nil
}

// RenameMergeSource returns a source table's row with its declared columns
// under the names of the alias list.
func RenameMergeSource(document []byte, columns, alias []string) ([]byte, error) {
	return RenameMergeSourceInto(nil, document, columns, alias)
}

// RenameMergeSourceInto writes a source table's row with its declared columns
// renamed to alias into dst[:0], avoiding allocations when dst is reused.
func RenameMergeSourceInto(dst, document []byte, columns, alias []string) ([]byte, error) {
	if len(columns) != len(alias) {
		return nil, fmt.Errorf("vibedb: MERGE USING source has %d columns but alias lists %d columns", len(columns), len(alias))
	}
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return nil, err
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	doc := dst[:0]
	for i, column := range columns {
		value := jsonNullBytes
		if node, ok := root.Get(column); ok {
			value = node.Raw().Src
		}
		doc = appendMergeSourceField(doc, alias[i], value)
	}
	return append(doc, '}'), nil
}

func appendMergeSourceField(doc []byte, name string, value []byte) []byte {
	if len(doc) == 0 {
		doc = append(doc, '{')
	} else {
		doc = append(doc, ',')
	}
	return append(append(appendJSONString(doc, name), ':'), value...)
}

// AliasedTableColumns resolves aliased source column names back to a table's
// declared column names for static type binding. The returned resolver reuses
// an internal scratch buffer and must not be called concurrently.
func AliasedTableColumns(base sqlast.ColumnTypeResolver, cols, alias []string) sqlast.ColumnTypeResolver {
	return &aliasedTableColumns{base: base, cols: cols, alias: alias}
}

type aliasedTableColumns struct {
	base    sqlast.ColumnTypeResolver
	cols    []string
	alias   []string
	scratch [8]sqlast.Segment
}

func (a *aliasedTableColumns) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	if len(segments) == 0 || segments[0].IsIndex {
		return sqlast.SQLTypeUnknown
	}
	for i, name := range a.alias {
		if name != segments[0].Key {
			continue
		}
		var mapped []sqlast.Segment
		if len(segments) <= len(a.scratch) {
			mapped = a.scratch[:len(segments)]
		} else {
			mapped = make([]sqlast.Segment, len(segments))
		}
		copy(mapped, segments)
		mapped[0] = sqlast.Segment{Key: a.cols[i]}
		return a.base.ResolveColumnType(table, mapped)
	}
	return sqlast.SQLTypeUnknown
}

func (c *conn) mergeSourceTableColumns(tableName string) []string {
	var meta *tableMeta
	if temp := c.lookupTempTable(tableName); temp != nil {
		meta = temp.meta
	} else if c.db != nil {
		c.db.mu.RLock()
		if t := c.db.tables[tableName]; t != nil {
			meta = t.meta
		}
		c.db.mu.RUnlock()
	}
	if meta == nil || meta.Schema == nil {
		return nil
	}
	cols := make([]string, 0, len(meta.Schema.Fields))
	for i := range meta.Schema.Fields {
		if name := strings.TrimPrefix(meta.Schema.Fields[i].Path, "/"); name != "" && !strings.Contains(name, "/") {
			cols = append(cols, name)
		}
	}
	return cols
}

func (c *conn) materializeTableDocs(ctx context.Context, tableName string, alias []string) ([][]byte, error) {
	var srcCols []string
	if len(alias) != 0 {
		srcCols = c.mergeSourceTableColumns(tableName)
		if _, err := mergeSourceNames(srcCols, alias); err != nil {
			return nil, err
		}
	}
	subStmt, err := c.prepareContext(ctx, fmt.Sprintf(`SELECT "$doc" FROM %s`, quoteSQLIdent(tableName)))
	if err != nil {
		return nil, err
	}
	defer subStmt.Close()
	r, err := subStmt.QueryContext(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var docs [][]byte
	var renameBuf []byte
	row := make([]sqldriver.Value, 1)
	for {
		nErr := r.Next(row)
		if nErr == io.EOF {
			break
		}
		if nErr != nil {
			return nil, nErr
		}
		var doc []byte
		switch v := row[0].(type) {
		case []byte:
			doc = v
		case string:
			doc = byteview.Bytes(v)
		default:
			return nil, fmt.Errorf("vibedb: unexpected document cell type %T in %q", v, tableName)
		}
		if len(alias) != 0 {
			renameBuf, err = RenameMergeSourceInto(renameBuf, doc, srcCols, alias)
			if err != nil {
				return nil, err
			}
			doc = renameBuf
		}
		cp := make([]byte, len(doc))
		copy(cp, doc)
		docs = append(docs, cp)
	}
	return docs, nil
}

func encodeMergeSourceRowJSON(cols []string, row []sqldriver.Value) ([]byte, error) {
	out := make([]byte, 0, 128)
	out = append(out, '{')
	for i, col := range cols {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, col)
		out = append(out, ':')
		switch v := row[i].(type) {
		case nil:
			out = append(out, "null"...)
		case bool:
			if v {
				out = append(out, "true"...)
			} else {
				out = append(out, "false"...)
			}
		case int64:
			out = strconv.AppendInt(out, v, 10)
		case float64:
			out = strconv.AppendFloat(out, v, 'g', -1, 64)
		case query.Number:
			out = append(out, v...)
		case string:
			out = appendJSONString(out, v)
		case []byte:
			// If it is valid JSON object/array/scalar, embed raw; otherwise quote as string.
			if len(v) > 0 && (v[0] == '{' || v[0] == '[') {
				out = append(out, v...)
			} else {
				out = appendJSONString(out, string(v))
			}
		case time.Time:
			out = appendJSONString(out, v.UTC().Format(time.RFC3339Nano))
		default:
			out = appendJSONString(out, fmt.Sprint(v))
		}
	}
	out = append(out, '}')
	return out, nil
}

func sliceMergeArgs(args []any, base, count int) []any {
	if count <= 0 || base < 0 || base >= len(args) {
		return nil
	}
	end := base + count
	if end > len(args) {
		end = len(args)
	}
	return args[base:end]
}
