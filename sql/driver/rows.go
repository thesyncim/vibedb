package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"io"
	"reflect"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

type rows struct {
	pendingPortals []exportedPortal
	resultColumns  []string
	conn           *conn
	stmt           *stmt
	ownedStmt      *stmt
	cursor         query.Cursor
	snapshot       *durable.Snapshot
	scratch        []byte
	schema         []query.OutputColumn
	schemaOK       bool
	closed         bool
	// more yields the cursors after cursor, for a streamed RETURNING.
	more       *insertReturning
	mutCTEGate *mutationCTEGate
}

var (
	_ sqldriver.Rows                           = (*rows)(nil)
	_ sqldriver.RowsColumnTypeScanType         = (*rows)(nil)
	_ sqldriver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)
	_ sqldriver.RowsColumnTypeNullable         = (*rows)(nil)
)

func (r *rows) Columns() []string {
	if r.resultColumns != nil {
		return r.resultColumns
	}
	if r.stmt != nil && r.stmt.explain {
		return []string{"QUERY PLAN"}
	}
	if proc := r.stmt.outputProcedure(); proc != nil {
		return proc.OutputColumns()
	}
	if r.stmt != nil && r.stmt.portal != nil {
		cols, _ := r.stmt.portal.Columns(&r.conn.portals)
		return cols
	}
	if r.stmt == nil || r.stmt.query == nil {
		return nil
	}
	return r.stmt.query.Columns()
}

func (r *rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if r.more != nil {
		r.more.close()
		r.more = nil
	}
	r.pendingPortals, r.resultColumns = nil, nil
	var err error
	if r.snapshot != nil {
		err = r.snapshot.Close()
		r.snapshot = nil
	}
	if r.conn != nil {
		r.conn.open = false
	}
	// The connection owns and reuses this rows value. A temporary database/sql
	// statement is otherwise reachable from the idle connection forever,
	// including its parsed SQL arena and compiler high-water storage. The
	// cursor also points at that statement's result. Break both ownership
	// edges at the lifecycle boundary; resetRows installs fresh ones.
	r.cursor = query.Cursor{}
	r.conn = nil
	r.stmt = nil
	if owned := r.ownedStmt; owned != nil {
		r.ownedStmt = nil
		_ = owned.Close()
	}
	if gate := r.mutCTEGate; gate != nil {
		r.mutCTEGate = nil
		err = errors.Join(err, gate.commitOrRelease())
	}
	// Output headers borrow the compiled statement's immutable plan storage.
	// ColumnTypes may have populated this connection-owned cache, so merely
	// dropping stmt would still retain the plan through these strings. Clear
	// the elements before keeping the capacity for the next query.
	r.schema = memlife.ResetSlice(r.schema, maxCatalogViewColumns)
	r.scratch = memlife.ReuseBytes(r.scratch, maxSQLParameterBytes)
	r.schemaOK = false
	return err
}

// Next lends read-only byte values until the following Next or Close.
// Clip each view so append cannot overwrite adjacent cells or row scratch.
func (r *rows) Next(dest []sqldriver.Value) error {
	if r.closed {
		return io.EOF
	}
	for !r.cursor.Next() {
		if r.more == nil {
			if gate := r.mutCTEGate; gate != nil {
				r.mutCTEGate = nil
				if err := gate.commitOrRelease(); err != nil {
					return err
				}
			}
			return io.EOF
		}
		ok, err := r.more.next(&r.cursor)
		if err != nil {
			r.more.close()
			r.more = nil
			if gate := r.mutCTEGate; gate != nil {
				r.mutCTEGate = nil
				err = errors.Join(err, gate.rollback())
			}
			return err
		}
		if !ok {
			r.more.close()
			r.more = nil
			if gate := r.mutCTEGate; gate != nil {
				r.mutCTEGate = nil
				if err := gate.commitOrRelease(); err != nil {
					return err
				}
			}
			return io.EOF
		}
	}
	r.scratch = r.scratch[:0]
	var tsCols []sqlast.TimestampTypeKind
	if r.stmt != nil {
		tsCols = r.stmt.timestampCols
	}
	// Hoist per-statement checks outside the cell loop.
	var proc *Procedure
	var schema []query.OutputColumn
	if r.stmt != nil {
		proc = r.stmt.outputProcedure()
		if proc != nil {
			schema = r.columnSchema()
		}
	}
	hasTS := len(tsCols) > 0
	for i := range dest {
		cell := r.cursor.Cell(i)
		if hasTS && i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone && cell.Kind() == query.TypeString {
			if raw, ok := cell.TextBytes(); ok {
				if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
					dest[i] = parsed
					continue
				}
			}
		}
		if proc != nil && cell.Kind() == query.TypeNumber && i < len(schema) && schema[i].Representation == query.OutputSQLFloat8 {
			if n, ok := cell.Float64(); ok {
				dest[i] = n
				continue
			}
		}
		dest[i] = r.value(cell)
	}
	return nil
}

var emptyDriverBytes = []byte{}

func (r *rows) value(cell query.Cell) sqldriver.Value {
	switch cell.Kind() {
	case query.TypeNull:
		return nil
	case query.TypeBool:
		value, _ := cell.Bool()
		return value
	case query.TypeNumber:
		if value, ok := cell.Int64(); ok {
			return value
		}
		// Computed numbers keep a canonical exponent encoding internally
		// (1.25e1); clients receive PostgreSQL's positional spelling.
		raw := cell.Payload()
		if len(raw) == 0 {
			start := len(r.scratch)
			r.scratch = cell.AppendJSON(r.scratch)
			raw = r.scratch[start:]
		}
		if !hasASCIIExponent(raw) {
			return raw[:len(raw):len(raw)]
		}
		start := len(r.scratch)
		r.scratch = query.AppendPositionalNumber(r.scratch, raw)
		return r.scratch[start:len(r.scratch):len(r.scratch)]
	case query.TypeString:
		value, _ := cell.TextBytes()
		if len(value) == 0 {
			return emptyDriverBytes
		}
		return value
	default:
		if raw := cell.Payload(); len(raw) != 0 {
			return raw[:len(raw):len(raw)]
		}
		return emptyDriverBytes
	}
}

func hasASCIIExponent(raw []byte) bool {
	if len(raw) <= 32 {
		for _, c := range raw {
			if c == 'e' || c == 'E' {
				return true
			}
		}
		return false
	}
	return bytes.IndexByte(raw, 'e') >= 0 || bytes.IndexByte(raw, 'E') >= 0
}

func (r *rows) columnSchema() []query.OutputColumn {
	if r.resultColumns != nil {
		return r.schema
	}
	if r.stmt != nil && r.stmt.explain {
		if !r.schemaOK {
			r.schema = append(r.schema[:0], query.OutputColumn{
				Header: "QUERY PLAN", Type: query.TypeString, Representation: query.OutputSQLText,
			})
			r.schemaOK = true
		}
		return r.schema
	}
	if proc := r.stmt.outputProcedure(); proc != nil {
		if !r.schemaOK {
			r.schema = proc.AppendOutputSchema(r.schema[:0])
			r.schemaOK = true
		}
		return r.schema
	}
	if r.stmt != nil && r.stmt.portal != nil {
		return r.stmt.portal.Schema(&r.conn.portals)
	}
	if r.stmt == nil || r.stmt.query == nil {
		return nil
	}
	if !r.schemaOK {
		r.schema = r.stmt.query.AppendSchema(r.schema[:0])
		r.schemaOK = true
	}
	return r.schema
}

func (c *conn) resetRows(
	statement *stmt,
	cursor query.Cursor,
	snapshot *durable.Snapshot,
) *rows {
	r := &c.rowset
	r.conn = c
	r.stmt = statement
	r.ownedStmt = nil
	r.cursor = cursor
	r.snapshot = snapshot
	r.scratch = r.scratch[:0]
	r.schema = r.schema[:0]
	r.schemaOK = false
	r.closed = false
	if r.more != nil {
		r.more.close()
	}
	r.more, c.returningStream = c.returningStream, nil
	r.mutCTEGate = nil
	return r
}

func (r *rows) ColumnTypeScanType(index int) reflect.Type {
	if r.stmt != nil && r.stmt.explain {
		return reflect.TypeFor[string]()
	}
	if r.stmt != nil && index >= 0 && index < len(r.stmt.timestampCols) && r.stmt.timestampCols[index] != sqlast.TimestampTypeNone {
		return reflect.TypeFor[time.Time]()
	}
	schema := r.columnSchema()
	if index >= 0 && index < len(schema) {
		switch {
		case schema[index].Representation == query.OutputSQLFloat8:
			return reflect.TypeFor[float64]()
		case schema[index].Representation == query.OutputSQLInt8 ||
			schema[index].Representation == query.OutputSQLInt4 ||
			schema[index].Representation == query.OutputSQLInt2 ||
			schema[index].Reduction == query.ReductionCount ||
			schema[index].Reduction == query.ReductionWindowInteger:
			return reflect.TypeFor[int64]()
		case schema[index].Representation == query.OutputSQLText ||
			schema[index].Representation == query.OutputSQLVarchar ||
			schema[index].Representation == query.OutputSQLName ||
			schema[index].Representation == query.OutputSQLBPChar:
			return reflect.TypeFor[[]byte]()
		case schema[index].Representation == query.OutputSQLBool:
			return reflect.TypeFor[bool]()
		}
	}
	return reflect.TypeFor[any]()
}

func (r *rows) ColumnTypeDatabaseTypeName(index int) string {
	if r.stmt != nil && r.stmt.explain {
		return "TEXT"
	}
	if r.stmt != nil && index >= 0 && index < len(r.stmt.timestampCols) && r.stmt.timestampCols[index] != sqlast.TimestampTypeNone {
		if r.stmt.timestampCols[index] == sqlast.TimestampTypeNoTZ {
			return "TIMESTAMP"
		}
		return "TIMESTAMPTZ"
	}
	schema := r.columnSchema()
	if index < 0 || index >= len(schema) {
		return "JSON"
	}
	if schema[index].Reduction == query.ReductionCount ||
		schema[index].Reduction == query.ReductionWindowInteger {
		return "BIGINT"
	}
	if schema[index].Reduction != query.ReductionNone &&
		(schema[index].Representation == query.OutputJSON ||
			schema[index].Reduction != query.ReductionMin && schema[index].Reduction != query.ReductionMax) {
		return "NUMERIC"
	}
	switch schema[index].Representation {
	case query.OutputSQLTimestamp:
		return "TIMESTAMP"
	case query.OutputSQLTimestampTZ:
		return "TIMESTAMPTZ"
	case query.OutputSQLDate:
		return "DATE"
	case query.OutputSQLTime:
		return "TIME"
	case query.OutputSQLTimeTZ:
		return "TIMETZ"
	case query.OutputSQLInterval:
		return "INTERVAL"
	case query.OutputSQLInt8:
		return "BIGINT"
	case query.OutputSQLInt4:
		return "INTEGER"
	case query.OutputSQLInt2:
		return "SMALLINT"
	case query.OutputSQLNumeric:
		return "NUMERIC"
	case query.OutputSQLFloat8:
		return "DOUBLE PRECISION"
	case query.OutputSQLText:
		return "TEXT"
	case query.OutputSQLVarchar:
		return "VARCHAR"
	case query.OutputSQLName:
		return "NAME"
	case query.OutputSQLBPChar:
		return "BPCHAR"
	case query.OutputSQLNumber:
		return "NUMERIC"
	case query.OutputSQLBool:
		return "BOOLEAN"
	default:
		return "JSON"
	}
}

func (r *rows) ColumnTypeNullable(index int) (bool, bool) {
	if r.stmt != nil && r.stmt.explain {
		return false, true
	}
	schema := r.columnSchema()
	if index < 0 || index >= len(schema) {
		return true, true
	}
	reduction := schema[index].Reduction
	return reduction != query.ReductionCount &&
		reduction != query.ReductionWindowInteger, true
}

func parseDriverTimestampBytes(raw []byte) (time.Time, bool) {
	parsed, ok := sqlast.ParseTimestamp(byteview.String(raw))
	if !ok {
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

func parseDriverTimestampBytesForKind(raw []byte, kind sqlast.TimestampTypeKind) (time.Time, bool) {
	if kind == sqlast.TimestampTypeNoTZ {
		return sqlast.ParseTimestampNoTZ(byteview.String(raw))
	}
	return parseDriverTimestampBytes(raw)
}

// columnTableMetaLocked gives temporary tables and transaction-local DDL
// the same precedence when binding a path and determining its type.
func (c *conn) columnTableMetaLocked(name string) *tableMeta {
	if name == "" {
		return nil
	}
	// Temp tables shadow catalog tables of the same name.
	if tempTbl := c.lookupTempTable(name); tempTbl != nil {
		return tempTbl.meta
	}
	if _, explicit := stripPGTempPrefix(name); explicit || c.db == nil {
		return nil
	}
	if c.tx != nil {
		if c.tx.ddl != nil {
			if t, ok := c.tx.shadowTableLocked(name); ok && t != nil {
				return t.meta
			}
		}
		if layout, exists := c.tx.tableLayoutAtBegin(name); exists && layout.incarnation != nil {
			return layout.incarnation.meta
		}
	}
	if t := c.db.tables.get(name); t != nil {
		return t.meta
	}
	return nil
}

func (c *conn) resolveStatementTimestampCols(ctx context.Context, preparedQuery *query.Statement, sel *sqlast.SelectStmt) ([]sqlast.TimestampTypeKind, error) {
	if c == nil || preparedQuery == nil {
		return nil, nil
	}

	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		defer c.db.mu.RUnlock()
	}

	// A plain projection can only inherit a timestamp from a source field.
	if plainTableRead(sel) {
		meta := c.columnTableMetaLocked(sel.From[0].Name)
		if meta != nil && meta.Schema != nil {
			hasTimestamp := false
			for i := range meta.Schema.Fields {
				if sqlast.ClassifyTimestampSQLType(meta.Schema.Fields[i].SQLType) != sqlast.TimestampTypeNone {
					hasTimestamp = true
					break
				}
			}
			if !hasTimestamp {
				return nil, nil
			}
		}
	}
	return preparedQuery.ResolveTimestampKinds(func(tableName, jsonPtr string) sqlast.TimestampTypeKind {
		meta := c.columnTableMetaLocked(tableName)
		if meta == nil || meta.Schema == nil {
			return sqlast.TimestampTypeNone
		}
		for i := range meta.Schema.Fields {
			f := &meta.Schema.Fields[i]
			if f.Path == jsonPtr {
				return sqlast.ClassifyTimestampSQLType(f.SQLType)
			}
		}
		return sqlast.TimestampTypeNone
	}), nil
}

// Runs returns the cursor's result for a caller that reads whole columns with
// [query.Cursor.NextRun] instead of rows with Next. Advancing it advances c.
// It is valid until c closes.
func (c *Cursor) Runs() *query.Cursor {
	if c == nil || c.closed || c.rows == nil {
		return new(query.Cursor)
	}
	return &c.rows.cursor
}

// BorrowResultSet exposes the remaining row-major cells of an in-memory
// exported cursor without moving it. The view expires on advance or close.
// Spilled or backend-managed portals require a regular FETCH.
func (c *Cursor) BorrowResultSet(index int) ([]string, []query.OutputColumn, []query.Cell, bool) {
	if c == nil || c.closed || c.rows == nil || index < 0 || index >= len(c.rows.pendingPortals) {
		return nil, nil, nil, false
	}
	// The small in-memory prefix is below the default result budgets.
	// Explicit quotas must go through Exec.PortalRows for exact accounting.
	opts := &c.rows.conn.exec.Options
	if opts.ResultRows > 0 || opts.ResultBytes > 0 || opts.Cancel != nil && opts.Cancel.Canceled() {
		return nil, nil, nil, false
	}
	p := &c.rows.pendingPortals[index]
	if p.spill != nil || p.position < 0 || len(p.columns) == 0 || len(p.cells) != p.rowCount*len(p.columns) {
		return nil, nil, nil, false
	}
	return p.columns, p.schema, p.cells[min(p.position, p.rowCount)*len(p.columns):], true
}

// ConsumeResultSets applies FETCH ALL positions for a prefix already delivered
// by the native transport. The registry stays pinned by the CALL lease.
func (c *Cursor) ConsumeResultSets(count int) bool {
	if count <= 0 || c == nil || c.closed || c.rows == nil || count > len(c.rows.pendingPortals) {
		return false
	}
	for i := range count {
		if _, _, _, ok := c.BorrowResultSet(i); !ok {
			return false
		}
	}
	for i := range count {
		p := &c.rows.pendingPortals[i]
		p.position = p.rowCount + 1
	}
	c.rows.pendingPortals = c.rows.pendingPortals[count:]
	return true
}
