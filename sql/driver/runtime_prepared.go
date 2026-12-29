package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Prepared owns one parsed AST and its reusable lowered statement.
type Prepared struct {
	backend   *backendPlan
	session   *Session
	statement *stmt
	// layout is the catalog/layout generation the statement was lowered
	// against, or nil when the preparation is not provably reusable (made
	// after its transaction changed the schema, or straddling a DDL publish).
	layout      *catalogLayoutIdentity
	tempEpoch   uint64
	sessionSlot uint32
	closed      bool
}

func (s *Session) addPrepared(p *Prepared) {
	if s == nil || p == nil || s.hasPrepared(p) {
		return
	}
	s.prepared = append(s.prepared, p)
	p.sessionSlot = uint32(len(s.prepared))
}

func (s *Session) removePrepared(p *Prepared) {
	if s == nil || p == nil || p.sessionSlot == 0 {
		return
	}
	idx := int(p.sessionSlot - 1)
	if idx < len(s.prepared) && s.prepared[idx] == p {
		last := len(s.prepared) - 1
		moved := s.prepared[last]
		s.prepared[idx] = moved
		s.prepared[last] = nil
		s.prepared = s.prepared[:last]
		if idx < len(s.prepared) {
			moved.sessionSlot = uint32(idx + 1)
		}
	}
	p.sessionSlot = 0
}

func (s *Session) hasPrepared(p *Prepared) bool {
	if s == nil || p == nil || p.sessionSlot == 0 {
		return false
	}
	idx := int(p.sessionSlot - 1)
	return idx < len(s.prepared) && s.prepared[idx] == p
}

// pinLayout stamps the preparation reusable only when the published layout
// generation is unchanged since the capture taken before parsing. A DDL
// publish anywhere inside the preparation leaves the stamp empty, so the
// statement is never reused across a generation boundary.
func (p *Prepared) pinLayout(before *catalogLayoutIdentity) {
	if p == nil || before == nil || p.session == nil || p.session.conn == nil {
		return
	}
	if p.statement != nil && (p.statement.tempOp || p.statement.hasTempDep) {
		return
	}
	if p.session.conn.pinnedLayoutToken() == before {
		p.layout = before
		p.tempEpoch = p.session.conn.tempEpoch()
	}
}

// Tree is the parsed statement, which the caller must not change.
func (p *Prepared) Tree() *sqlast.Statement {
	if p == nil || p.statement == nil {
		return nil
	}
	return p.statement.tree
}

// ReusableForParse reports whether the preparation may serve a repeated
// parse of the same statement text: the session is usable and the
// catalog/layout generation the plan was lowered against still governs.
// It structurally satisfies the unnamed-parse reuse contract without
// importing the protocol package: backends query it through an optional
// interface, so preparations from backends without generation tracking keep
// the ordinary close-and-prepare behavior.
func (p *Prepared) ReusableForParse() bool {
	if p == nil || p.session == nil || p.session.live() != nil ||
		p.session.state == SessionFailedTransaction {
		return false
	}
	return p.LayoutCurrent() && !(p.statement.tree != nil && p.statement.tree.ClockBound)
}

// LayoutCurrent reports whether the catalog/layout generation the statement
// was lowered against still governs execution: the published generation when
// autocommitting, or the transaction's begin generation inside a transaction
// that has not changed the schema.
// A reused statement must pass this check on every use; DDL anywhere in
// between fails it and forces a fresh preparation.
func (p *Prepared) LayoutCurrent() bool {
	if p == nil || p.closed || p.statement == nil || p.layout == nil ||
		p.session == nil || p.session.conn == nil || p.session.conn.db == nil {
		return false
	}
	conn := p.session.conn
	if conn.tempEpoch() != p.tempEpoch {
		return false
	}
	return conn.pinnedLayoutToken() == p.layout
}

// Kind reports the parsed statement kind. Call it before Close; sql.Kind has no
// invalid value, so a closed Prepared cannot represent meaningful metadata.
func (p *Prepared) Kind() sqlast.Kind {
	if p != nil && p.backend != nil {
		return p.backend.Kind()
	}
	if p == nil || p.statement == nil || p.statement.tree == nil {
		return sqlast.KindSelect
	}
	if p.statement.explain {
		return sqlast.KindSelect
	}
	if p.statement.sqlPrepare != nil {
		return p.statement.sqlPrepare.targetKind()
	}
	return p.statement.tree.Kind
}

// ReturnsRows reports whether this statement must be executed through Query.
// It is true for SELECT, EXPLAIN, data-modifying CTE queries, and for a
// mutation with a RETURNING projection.
func (p *Prepared) ReturnsRows() bool {
	if p != nil && p.backend != nil {
		return p.backend.ReturnsRows()
	}
	return p != nil && p.statement != nil && (p.statement.query != nil || p.statement.explain || p.statement.mutationCTE || p.statement.outputProcedure() != nil || p.statement.portal != nil && !p.statement.portal.IsClose && !p.statement.portal.IsMove || p.statement.sqlPrepare != nil && p.statement.sqlPrepare.returnsRows())
}

// NumParams reports the statement's placeholder count.
func (p *Prepared) NumParams() int {
	if p != nil && p.backend != nil {
		return p.backend.NumParams()
	}
	if p == nil || p.statement == nil {
		return 0
	}
	return p.statement.NumInput()
}

// ParamKind reports the role of zero-based placeholder index.
//
// It performs one bounded slice lookup and allocates nothing.
func (p *Prepared) ParamKind(index int) ParamKind {
	if p != nil && p.backend != nil {
		return p.backend.ParamKind(index)
	}
	if p == nil || p.statement == nil {
		return ParamInvalid
	}
	kinds := p.statement.paramKinds
	if len(p.statement.paramOrder) > 0 {
		kinds = p.statement.inputParamKinds
	}
	if index < 0 || index >= len(kinds) {
		return ParamInvalid
	}
	return kinds[index]
}

// ParamType reports the SQL input type inferred for a zero-based placeholder.
// Unrelated scalar parameters remain unspecified. The lookup is bounded and
// allocation-free.
func (p *Prepared) ParamType(index int) ParamType {
	if p != nil && p.backend != nil {
		return p.backend.ParamType(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return ParamTypeInvalid
	}
	types := p.statement.paramTypes
	if len(p.statement.paramOrder) > 0 {
		types = p.statement.inputParamTypes
	}
	if index >= len(types) {
		return ParamTypeUnspecified
	}
	return types[index]
}

// ParamTypePosition reports the zero-based authored byte offset at which a
// placeholder acquired its analyzed SQL type. It returns -1 when the type was
// not inferred from a positioned SQL context or the index is out of range.
func (p *Prepared) ParamTypePosition(index int) int {
	if p != nil && p.backend != nil {
		return p.backend.ParamTypePosition(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return -1
	}
	positions := p.statement.paramTypePositions
	if len(p.statement.paramOrder) > 0 {
		positions = p.statement.inputParamTypePositions
	}
	if index >= len(positions) || positions[index] == 0 {
		return -1
	}
	return positions[index] - 1
}

// ParamTypeTargetDefault reports whether ParamType was chosen only by
// PostgreSQL's final unresolved target-list coercion. Protocol adapters use the
// provenance when repeated numbered parameters map to several runtime
// occurrences; execution does not consult it.
func (p *Prepared) ParamTypeTargetDefault(index int) bool {
	if p != nil && p.backend != nil {
		return p.backend.ParamTypeTargetDefault(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return false
	}
	defaults := p.statement.paramTypeTargetDefaults
	if len(p.statement.paramOrder) > 0 {
		defaults = p.statement.inputParamTypeTargetDefaults
	}
	return index < len(defaults) && defaults[index]
}

// ParamPosition reports the zero-based authored byte offset of a document
// placeholder. Scalar and out-of-range parameters return -1. The SQL text may
// contain multi-byte UTF-8; protocol adapters convert this byte offset to their
// own character-position convention.
func (p *Prepared) ParamPosition(index int) int {
	if p != nil && p.backend != nil {
		return p.backend.ParamPosition(index)
	}
	if p == nil || p.statement == nil || index < 0 || index >= p.statement.NumInput() {
		return -1
	}
	positions := p.statement.paramPositions
	if len(p.statement.paramOrder) > 0 {
		positions = p.statement.inputParamPositions
	}
	if index >= len(positions) || positions[index] == 0 {
		return -1
	}
	return positions[index] - 1
}

// Columns returns immutable borrowed output names for a SELECT. It returns nil
// for statements that do not return rows and after Close.
func (p *Prepared) Columns() []string {
	if p != nil && p.backend != nil {
		return p.backend.Columns()
	}
	if p == nil || p.statement == nil {
		return nil
	}
	if p.statement.explain {
		return []string{"QUERY PLAN"}
	}
	if p.statement.mutationCTE {
		return p.statement.mutCTECols
	}
	if cmd := p.statement.portal; cmd != nil && !cmd.IsClose && !cmd.IsMove {
		cols, _ := cmd.Columns(&p.statement.conn.portals)
		return cols
	}
	if sp := p.statement.sqlPrepare; sp != nil && sp.returnsRows() {
		t := sp.target
		if t.explain {
			return []string{"QUERY PLAN"}
		}
		if t.mutationCTE {
			return t.mutCTECols
		}
		if proc := t.outputProcedure(); proc != nil {
			return proc.OutputColumns()
		}
		if t.query != nil {
			return t.query.Columns()
		}
	}
	if proc := p.statement.outputProcedure(); proc != nil {
		return proc.OutputColumns()
	}
	if p.statement.query == nil {
		return nil
	}
	return p.statement.query.Columns()
}

// AppendSchema appends the typed SELECT output schema to dst.
func (p *Prepared) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p != nil && p.backend != nil {
		return p.backend.AppendSchema(dst)
	}
	if p == nil || p.statement == nil {
		return dst
	}
	if p.statement.explain {
		return append(dst, query.OutputColumn{
			Header: "QUERY PLAN", Ordinal: 0, Type: query.TypeString, Representation: query.OutputSQLText,
		})
	}
	if p.statement.mutationCTE {
		return append(dst, p.statement.mutCTESchema...)
	}
	if proc := p.statement.outputProcedure(); proc != nil {
		return proc.AppendOutputSchema(dst)
	}
	if cmd := p.statement.portal; cmd != nil && !cmd.IsClose && !cmd.IsMove {
		return append(dst, cmd.Schema(&p.statement.conn.portals)...)
	}
	if sp := p.statement.sqlPrepare; sp != nil && sp.returnsRows() {
		t := sp.target
		if t.explain {
			return append(dst, query.OutputColumn{
				Header: "QUERY PLAN", Ordinal: 0, Type: query.TypeString, Representation: query.OutputSQLText,
			})
		}
		if t.mutationCTE {
			return append(dst, t.mutCTESchema...)
		}
		if proc := t.outputProcedure(); proc != nil {
			return proc.AppendOutputSchema(dst)
		}
		if t.query != nil {
			start := len(dst)
			dst = t.query.AppendSchema(dst)
			if t.virtualCatalog {
				t.applyVirtualCatalogOutputSchema(dst[start:])
			}
			return dst
		}
	}
	if p.statement.query == nil {
		return dst
	}
	start := len(dst)
	dst = p.statement.query.AppendSchema(dst)
	if p.statement.virtualCatalog {
		p.statement.applyVirtualCatalogOutputSchema(dst[start:])
	}
	return dst
}

// Query executes a SELECT and returns a typed cursor over query.Cell values.
//
// Values and variable-width payloads borrow the session executor and current
// snapshot. Their lifetime ends at Cursor.Close, even if an implementation's
// retained high-water storage has not yet been overwritten.
func (p *Prepared) Query(ctx context.Context, values []any) (*Cursor, error) {
	cursor := new(Cursor)
	if err := p.QueryInto(ctx, values, cursor); err != nil {
		return nil, err
	}
	return cursor, nil
}

// QueryInto executes a SELECT into caller-owned cursor storage.
//
// The destination must be non-nil and either its zero value or a cursor whose
// Close method has completed. After statement and executor warmup this avoids
// the one handle allocation made by Query, which is the intended entry point
// for a protocol portal that embeds its cursor. QueryInto never changes dst on
// failure.
func (p *Prepared) QueryInto(
	ctx context.Context,
	values []any,
	dst *Cursor,
) error {
	if p != nil && p.backend != nil {
		return p.queryBackend(ctx, values, dst)
	}
	return p.queryInto(ctx, values, nil, nil, dst)
}

// QueryColumnsInto is QueryInto for a caller that takes stored columns: rows
// of a plain projection inside a transaction go to sink, and it reports true
// with dst unchanged. Any other SELECT opens dst. After an error the sink may
// hold some of the rows.
func (p *Prepared) QueryColumnsInto(
	ctx context.Context,
	values []any,
	sink query.ColumnSink,
	dst *Cursor,
) (streamed bool, err error) {
	if sink == nil || p == nil || p.backend != nil || p.session == nil || p.session.conn == nil {
		return false, p.QueryInto(ctx, values, dst)
	}
	c := p.session.conn
	c.columns, c.streamed = sink, false
	defer func() { c.columns, c.streamed = nil, false }()
	err = p.queryInto(ctx, values, nil, nil, dst)
	return err == nil && c.streamed, err
}

// QueryCandidateKeysInto executes the original SELECT over an exact set of
// native primary storage keys. It is the distributed-index handoff: candidate
// keys replace only the physical table scan, while the prepared predicate,
// projection, aggregation, order, and limit remain authoritative. Keys borrow
// caller storage until this method returns; an empty set is rejected so nil
// retains one unambiguous meaning at the internal execution boundary.
func (p *Prepared) QueryCandidateKeysInto(
	ctx context.Context,
	values []any,
	primaryPaths [][]byte,
	keys [][]byte,
	dst *Cursor,
) error {
	if len(primaryPaths) == 0 || len(keys) == 0 {
		return p.fail(errors.New("vibedb: candidate-key query requires at least one key"))
	}
	return p.queryInto(ctx, values, primaryPaths, keys, dst)
}

// bindValues expands positional references once for every native producer.
// A paged producer borrows the bindings until Close.
func (p *Prepared) bindValues(values []any) ([]any, error) {
	s := p.statement
	if err := s.checkArgumentCount(len(values)); err != nil {
		return nil, err
	}
	return p.session.conn.runtimeValuesOrdered(s.paramKinds, s.paramOrder, s.NumInput(), values)
}

// preparedCall owns the cancellation scope of one synchronous execution.
// A deferred finish restores the connection even if a visitor panics.
type preparedCall struct {
	args  []any
	scope *contextCancelScope
	conn  *conn
}

func (p *Prepared) beginCall(ctx context.Context, values []any, capture bool) (preparedCall, error) {
	if err := p.session.ready(ctx); err != nil {
		return preparedCall{}, err
	}
	c := p.session.conn
	if capture && (p.session.state != SessionIdle || c.tx != nil) {
		return preparedCall{}, ErrTransactionActive
	}
	args, err := p.bindValues(values)
	if err != nil {
		return preparedCall{}, err
	}
	scope, err := c.beginContextCancellation(ctx)
	if err != nil {
		clear(args)
		return preparedCall{}, err
	}
	if !capture {
		c.argsRawValidated = true
	}
	return preparedCall{args: args, scope: scope, conn: c}, nil
}

func (op *preparedCall) finish(err error) error {
	if op.conn == nil {
		return err
	}
	op.conn.argsRawValidated = false
	op.conn = nil
	return op.scope.finish(err)
}

func (p *Prepared) queryInto(
	ctx context.Context,
	values []any,
	primaryPaths [][]byte,
	keys [][]byte,
	dst *Cursor,
) error {
	if err := p.usable(); err != nil {
		return p.fail(err)
	}
	if !p.ReturnsRows() {
		return p.fail(fmt.Errorf(
			"vibedb: %s returns no rows; use Exec", p.Kind()))
	}
	if dst == nil {
		return p.fail(errors.New(
			"vibedb: QueryInto requires a non-nil cursor destination"))
	}
	if !dst.closed && dst.rows != nil {
		return p.fail(ErrCursorOpen)
	}
	op, err := p.beginCall(ctx, values, false)
	if err != nil {
		return p.fail(err)
	}
	defer op.finish(nil)
	args := op.args
	// Large literals can grow the compiler arena well beyond the SQL
	// text. Charge expanded parameters (including repeated $n references)
	// before queryRows clears them. The cursor will close an evicted plan.
	if p.session.lastRead == p {
		budget := 16 << 10
		for _, arg := range args {
			budget -= runtimeArgumentBytes(arg)
			if budget < 0 {
				p.session.lastRead, p.session.lastSQL = nil, nil
				break
			}
		}
	}
	if len(primaryPaths) == 0 && len(keys) == 0 && p.session.conn.columns == nil {
		if r, ok, qErr := p.statement.tryExecVRS1Query(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishFastRows(&op, dst, r, true)
		}
		if r, ok, qErr := p.statement.tryExecVRS1JoinQuery(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishFastJoinRows(&op, dst, r)
		}
		if r, ok, qErr := p.statement.tryExecPGFTSCount(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishFastRows(&op, dst, r, false)
		}
		if r, ok, qErr := p.statement.tryExecComplexRouterQuery(ctx, args); ok {
			if qErr != nil {
				return p.fail(op.finish(qErr))
			}
			return p.finishComplexRouterRows(&op, dst, r)
		}
	}
	rowset, err := p.statement.queryRowsCandidates(ctx, args, primaryPaths, keys, nil)
	err = op.finish(err)
	if err != nil {
		return p.fail(err)
	}
	if p.session.conn.streamed {
		return nil
	}
	*dst = Cursor{session: p.session, prepared: p, rows: rowset}
	p.session.current = dst
	return nil
}

// Exec executes DDL or DML and reports its affected-row count.
func (p *Prepared) Exec(ctx context.Context, values []any) (Result, error) {
	if p != nil && p.backend != nil {
		return p.backend.Exec(ctx, values)
	}
	return p.execLocal(ctx, values)
}

// Session-owned statements never dispatch to a backend. Keep the interface
// call out of Session.Exec so its variadic argument slice can stay on stack.
func (p *Prepared) execLocal(ctx context.Context, values []any) (Result, error) {
	if err := p.usable(); err != nil {
		return Result{}, p.fail(err)
	}
	if p.ReturnsRows() {
		return Result{}, p.fail(fmt.Errorf(
			"vibedb: %s returns rows; use Query", p.Kind()))
	}
	op, err := p.beginCall(ctx, values, false)
	if err != nil {
		return Result{}, p.fail(err)
	}
	defer op.finish(nil)
	args := op.args
	driverResult, err := p.statement.exec(ctx, args)
	err = op.finish(err)
	if err != nil {
		return Result{}, p.fail(err)
	}
	affected, err := driverResult.RowsAffected()
	if err != nil {
		return Result{}, p.fail(err)
	}
	return Result{RowsAffected: affected}, nil
}

// CloseCursor releases this statement's current result, if any. Rollback
// uses it to invalidate borrowed rows without retiring a reusable plan.
func (p *Prepared) CloseCursor() error {
	if p == nil {
		return nil
	}
	if b := p.backend; b != nil {
		if b.active != nil {
			return b.active.Close()
		}
	} else if p.session != nil && p.session.current != nil && p.session.current.prepared == p {
		return p.session.current.Close()
	}
	return nil
}

// Close releases the parsed AST and compiler arenas. If this statement owns the
// session's live Cursor, that cursor is closed first. Close is idempotent.
func (p *Prepared) Close() error {
	if p == nil || p.closed {
		return nil
	}
	if b := p.backend; b != nil {
		p.closed = true
		err := p.CloseCursor()
		p.backend = nil
		closeErr := b.Close()
		b.StatementBackend = nil
		b.sets = nil
		return errors.Join(err, closeErr)
	}
	err := p.CloseCursor()
	if p.statement != nil {
		if closeErr := p.statement.Close(); err == nil {
			err = closeErr
		}
	}
	if p.session != nil {
		p.session.removePrepared(p)
	}
	p.closed = true
	p.statement = nil
	p.session = nil
	return err
}

func (p *Prepared) usable() error {
	if p == nil || p.closed || p.statement == nil {
		return ErrPreparedClosed
	}
	return p.session.live()
}

func (p *Prepared) fail(err error) error {
	if p != nil && p.session != nil {
		return p.session.fail(err)
	}
	return err
}

// Result is the outcome of one DDL or DML execution.
type Result struct {
	RowsAffected int64
}

// Cursor is a typed iterator over one materialized SELECT result.
//
// Cell values borrow runtime-owned storage. Close is their documented lifetime
// boundary: callers must copy payloads that need to survive it.
type Cursor struct {
	ownsPrepared bool
	session      *Session
	prepared     *Prepared
	rows         *rows
	fastResult   *fastQueryResult
	closed       bool
}

// Next advances directly through the underlying query.Cursor.
func (c *Cursor) Next() bool {
	if c == nil || c.closed || c.rows == nil {
		return false
	}
	return c.rows.cursor.Next()
}

// Cell returns the typed value at column in the current row.
func (c *Cursor) Cell(column int) query.Cell {
	if c == nil || c.closed || c.rows == nil {
		return query.Cell{}
	}
	return c.rows.cursor.Cell(column)
}

// Row reports the underlying materialized result row, or -1.
func (c *Cursor) Row() int {
	if c == nil || c.closed || c.rows == nil {
		return -1
	}
	return c.rows.cursor.Row()
}

// Snapshot returns an allocation-free value copy of the underlying materialized
// query cursor. Advancing the copy neither advances nor closes c, which lets a
// protocol adapter preflight every encoded row before it sends the first one.
//
// The copy borrows the same result and prepared statement as c and is valid only
// until c is closed or advances to a different result set.
func (c *Cursor) Snapshot() query.Cursor {
	if c == nil || c.closed || c.rows == nil {
		return query.Cursor{}
	}
	return c.rows.cursor
}

// Columns returns immutable borrowed output names.
func (c *Cursor) Columns() []string {
	if c == nil || c.closed || c.prepared == nil {
		return nil
	}
	if c.rows != nil && c.rows.resultColumns != nil {
		return c.rows.resultColumns
	}
	return c.prepared.Columns()
}

// AppendBorrowedSchema lends the output schema to protocol encoders.
// Copy header strings before Close if they must outlive the current cursor.
func (c *Cursor) AppendBorrowedSchema(dst []query.OutputColumn) []query.OutputColumn {
	if c == nil || c.closed || c.prepared == nil {
		return dst
	}
	if c.rows != nil && c.rows.resultColumns != nil {
		return append(dst, c.rows.schema...)
	}
	return c.prepared.AppendSchema(dst)
}

// AppendSchema appends the typed output schema to dst.
func (c *Cursor) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if c == nil || c.closed || c.prepared == nil {
		return dst
	}
	// Unlike Columns, the appended schema belongs to the caller. Retire
	// the implicit preparation with this cursor so header strings cannot
	// alias a source or compiler buffer used by a later call.
	if c.session != nil && c.session.lastRead == c.prepared {
		c.session.lastRead, c.session.lastSQL = nil, nil
		c.ownsPrepared = true
	}
	if c.rows != nil && c.rows.resultColumns != nil {
		start := len(dst)
		dst = append(dst, c.rows.schema...)
		// A remote result set may borrow its headers from the current
		// network frame. Owned schemas outlive both NextResultSet and Close.
		if c.prepared.backend != nil {
			for i := start; i < len(dst); i++ {
				dst[i].Header = strings.Clone(dst[i].Header)
			}
		}
		return dst
	}
	return c.prepared.AppendSchema(dst)
}

// Close releases the snapshot lease and invalidates this cursor and all cells
// borrowed through it. It is idempotent.
func (c *Cursor) Close() error {
	if c == nil || c.closed {
		return nil
	}
	c.closed = true
	var err error
	if c.prepared != nil && c.prepared.backend != nil {
		b := c.prepared.backend
		b.active = nil
		b.pending, b.resultCtx = nil, nil
		b.result.resultColumns, b.result.schema = nil, nil
		b.result.cursor = query.Cursor{}
		err = b.ReleaseRows()
	} else if c.rows != nil {
		err = c.rows.Close()
	}
	if fr := c.fastResult; fr != nil {
		c.fastResult = nil
		fr.release()
	}
	if c.session != nil && c.session.current == c {
		c.session.current = nil
		if err != nil {
			c.session.fail(err)
		}
	}
	if c.ownsPrepared {
		c.ownsPrepared = false
		if closeErr := c.prepared.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}
	c.rows = nil
	c.prepared = nil
	c.session = nil
	return err
}
