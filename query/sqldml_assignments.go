package query

import (
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

func countComputedAssignments(clause string, assignments []sqlast.UpdateAssignment) (int, error) {
	count := 0
	for i := range assignments {
		switch {
		case assignments[i].Expr != nil &&
			assignments[i].Value.Kind != sqlast.OperandExpression:
			return 0, fmt.Errorf(
				"query: %s assignment %q carries an expression without the expression operand marker",
				clause, assignments[i].Column,
			)
		case assignments[i].Expr == nil &&
			assignments[i].Value.Kind == sqlast.OperandExpression:
			return 0, fmt.Errorf(
				"query: %s assignment %q has an expression operand marker without an expression",
				clause, assignments[i].Column,
			)
		case assignments[i].Expr != nil:
			count++
		}
	}
	return count, nil
}

// prepareUpdateExpressions compiles every computed SET right-hand side as one
// projection over the UPDATE target relation. The mutation filter is omitted:
// writers have already selected and locked the exact old document supplied to
// EvaluateUpdateExpressions. Keeping all expression columns in one Statement
// is the structural guarantee that no assignment can observe an earlier one.
func (d *DMLStatement) prepareUpdateExpressions(
	src string,
	parameterTypes []ParameterType,
) error {
	if d == nil || d.tree == nil || d.tree.Kind != sqlast.KindUpdate ||
		d.tree.Update == nil {
		return nil
	}
	assignments := d.tree.Update.Assignments
	count, err := countComputedAssignments("UPDATE", assignments)
	if err != nil {
		return err
	}
	if count == 0 {
		return nil
	}
	if d.tree.Update.Filter == nil || len(d.tree.Update.Filter.From) != 1 {
		return fmt.Errorf(
			"query: computed UPDATE assignments require one target relation",
		)
	}
	projection := &assignmentProjection{
		columns:  make([]sqlast.ResultColumn, 0, count),
		firstPos: -1,
	}
	for i := range assignments {
		if assignments[i].Expr == nil {
			continue
		}
		if projection.firstPos < 0 {
			projection.firstPos = assignments[i].Expr.Pos
		}
		projection.columns = append(
			projection.columns,
			sqlast.ResultColumn{
				Scalar: assignments[i].Expr,
				Alias:  assignments[i].Column,
				Pos:    assignments[i].Expr.Pos,
			},
		)
	}
	projection.tree = sqlast.SelectStmt{
		Columns: projection.columns,
		From:    d.tree.Update.Filter.From,
		Params:  d.params,
	}
	prepared, err := prepareTreeWithParameterTypes(
		src, &projection.tree, parameterTypes,
	)
	if err != nil {
		return err
	}
	projection.statement = prepared
	d.assignmentExpressions = projection
	return nil
}

// prepareConflictUpdateExpressions compiles every computed ON CONFLICT SET
// right-hand side as one projection over a virtual pair of rows. Parser-owned
// paths use Source 0 for the current row and Source 1 for EXCLUDED. The query
// executor consumes one physical source, so the cloned projection rebases
// those paths beneath elements zero and one of an internal JSON array.
func (d *DMLStatement) prepareConflictUpdateExpressions(
	src string,
	parameterTypes []ParameterType,
) error {
	if d == nil || d.tree == nil || d.tree.Kind != sqlast.KindInsert ||
		d.tree.Insert == nil || d.tree.Insert.OnConflictUpdate == nil {
		return nil
	}
	action := d.tree.Insert.OnConflictUpdate
	assignments := action.Assignments
	count, err := countComputedAssignments("ON CONFLICT", assignments)
	if err != nil {
		return err
	}
	if count == 0 && action.Where == nil {
		return nil
	}

	projection := &assignmentProjection{
		columns:     make([]sqlast.ResultColumn, 0, count),
		firstPos:    -1,
		expressions: count,
	}
	// The private array envelope adds exactly one container above each input.
	// Preserve the public per-document depth boundary instead of rejecting a
	// row at vibejson's default limit solely because of that implementation
	// detail.
	projection.source.Options.MaxDepth = vibejson.DefaultMaxDepth + 1
	for i := range assignments {
		if assignments[i].Expr == nil {
			continue
		}
		if projection.firstPos < 0 {
			projection.firstPos = assignments[i].Expr.Pos
		}
		expression, err := cloneConflictScalarExpression(assignments[i].Expr)
		if err != nil {
			return err
		}
		projection.columns = append(
			projection.columns,
			sqlast.ResultColumn{
				Scalar: expression,
				Alias:  assignments[i].Column,
				Pos:    assignments[i].Expr.Pos,
			},
		)
	}
	if count == 0 {
		// A guard-only action still needs a one-row selector. This private unit
		// output is never an assignment or a public RETURNING column.
		projection.columns = append(projection.columns, sqlast.ResultColumn{Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}}})
	}
	if projection.firstPos < 0 && action.Where != nil {
		projection.firstPos = action.Where.Pos
	}
	guard, err := cloneConflictPredicate(action.Where)
	if err != nil {
		return err
	}
	projection.tree = sqlast.SelectStmt{
		Where:   guard,
		Columns: projection.columns,
		From: []sqlast.TableRef{{
			Name:     d.tree.Insert.Table,
			Alias:    "__vibedb_conflict_input",
			HasAlias: true,
			Pos:      d.tree.Insert.Pos,
		}},
		Params: d.params,
	}
	prepared, err := prepareTreeWithParameterTypes(
		src, &projection.tree, parameterTypes,
	)
	if err != nil {
		return err
	}
	projection.statement = prepared
	d.assignmentExpressions = projection
	return nil
}

// cloneConflictScalarExpression owns the complete executable tree because the
// prepared projection must retain rebased paths for every later bind. Mutating
// the parser tree temporarily is not sound: Statement keeps the AST and may
// lower it again when placeholders are rebound.
func cloneConflictScalarExpression(
	expression *sqlast.ScalarExpr,
) (*sqlast.ScalarExpr, error) {
	if expression == nil {
		return nil, nil
	}
	clone := *expression
	var err error
	clone.Path, err = cloneConflictPath(expression.Path)
	if err != nil {
		return nil, err
	}
	clone.Left, err = cloneConflictScalarExpression(expression.Left)
	if err != nil {
		return nil, err
	}
	clone.Right, err = cloneConflictScalarExpression(expression.Right)
	if err != nil {
		return nil, err
	}
	clone.Else, err = cloneConflictScalarExpression(expression.Else)
	if err != nil {
		return nil, err
	}
	if len(expression.Whens) != 0 {
		clone.Whens = make([]sqlast.ScalarWhen, len(expression.Whens))
		for i := range expression.Whens {
			clone.Whens[i] = expression.Whens[i]
			clone.Whens[i].Predicate, err = cloneConflictPredicate(
				expression.Whens[i].Predicate,
			)
			if err != nil {
				return nil, err
			}
			clone.Whens[i].Match, err = cloneConflictScalarExpression(
				expression.Whens[i].Match,
			)
			if err != nil {
				return nil, err
			}
			clone.Whens[i].Result, err = cloneConflictScalarExpression(
				expression.Whens[i].Result,
			)
			if err != nil {
				return nil, err
			}
		}
	}
	return &clone, nil
}

func cloneConflictPredicate(expression *sqlast.Expr) (*sqlast.Expr, error) {
	if expression == nil {
		return nil, nil
	}
	if expression.Subquery != nil {
		return nil, fmt.Errorf(
			"query: ON CONFLICT assignment expressions cannot contain a subquery",
		)
	}
	clone := *expression
	if len(expression.List) != 0 {
		clone.List = slices.Clone(expression.List)
	}
	var err error
	clone.Path, err = cloneConflictPath(expression.Path)
	if err != nil {
		return nil, err
	}
	clone.RightPath, err = cloneConflictPath(expression.RightPath)
	if err != nil {
		return nil, err
	}
	clone.ScalarLeft, err = cloneConflictScalarExpression(expression.ScalarLeft)
	if err != nil {
		return nil, err
	}
	clone.ScalarRight, err = cloneConflictScalarExpression(expression.ScalarRight)
	if err != nil {
		return nil, err
	}
	if len(expression.Kids) != 0 {
		clone.Kids = make([]*sqlast.Expr, len(expression.Kids))
		for i := range expression.Kids {
			clone.Kids[i], err = cloneConflictPredicate(expression.Kids[i])
			if err != nil {
				return nil, err
			}
		}
	}
	return &clone, nil
}

func cloneConflictPath(path *sqlast.PathExpr) (*sqlast.PathExpr, error) {
	if path == nil {
		return nil, nil
	}
	if path.Source == sqlast.ConflictUnresolvedSource {
		return nil, fmt.Errorf(
			"query: ON CONFLICT assignment path %q at byte %d requires catalog binding before query preparation",
			path.Spec(), path.Pos,
		)
	}
	if path.Source < 0 || path.Source > 1 {
		return nil, fmt.Errorf(
			"query: ON CONFLICT assignment path at byte %d names virtual source %d, want current row (0) or EXCLUDED (1)",
			path.Pos, path.Source,
		)
	}
	clone := *path
	clone.Source = 0
	clone.MergedUsing = 0
	clone.Segments = make([]sqlast.Segment, len(path.Segments)+1)
	clone.Segments[0] = sqlast.Segment{Index: path.Source, IsIndex: true}
	copy(clone.Segments[1:], path.Segments)
	return &clone, nil
}

// HasUpdateExpressions reports whether UPDATE carries at least one computed
// SET right-hand side. Direct literal, placeholder, and NULL assignments do
// not require this evaluator.
func (d *DMLStatement) HasUpdateExpressions() bool {
	return d != nil && d.kind == DMLUpdate && d.assignmentExpressions != nil
}

// ValidateUpdateExpressionBindings binds the computed assignment projection
// without reading a row. Writers call it before row selection so parameter
// count, type, cast, and lowering failures do not depend on whether WHERE
// happens to match a document.
func (d *DMLStatement) ValidateUpdateExpressionBindings(args []any) error {
	if d == nil || d.kind != DMLUpdate {
		return fmt.Errorf("query: computed UPDATE assignments require an UPDATE statement")
	}
	if d.assignmentExpressions == nil {
		return nil
	}
	return d.assignmentExpressions.statement.bind(args)
}

// HasConflictUpdateExpressions reports whether INSERT ... ON CONFLICT DO
// UPDATE carries a WHERE condition or a computed SET right-hand side.
// Unguarded direct assignments retain the direct materialization path.
func (d *DMLStatement) HasConflictUpdateExpressions() bool {
	return d != nil && d.kind == DMLInsert &&
		d.assignmentExpressions != nil
}

// ConflictUpdateExpressionCount reports how many computed conflict
// assignments are emitted by EvaluateConflictUpdateExpressions. Direct
// assignments are not included.
func (d *DMLStatement) ConflictUpdateExpressionCount() int {
	if d == nil || d.kind != DMLInsert || d.assignmentExpressions == nil {
		return 0
	}
	return d.assignmentExpressions.expressions
}

// FirstConflictUpdateExpressionPosition returns the authored byte position of
// the first computed conflict SET right-hand side, otherwise its WHERE
// condition, or -1 when neither exists.
// Distributed lanes use it for positioned fail-closed diagnostics.
func (d *DMLStatement) FirstConflictUpdateExpressionPosition() int {
	if d == nil || d.kind != DMLInsert || d.assignmentExpressions == nil {
		return -1
	}
	return d.assignmentExpressions.firstPos
}

// ValidateConflictUpdateExpressionBindings binds the conflict-assignment
// projection without reading either row. Writers call it before probing for a
// collision so parameter failures do not depend on whether a candidate
// happens to take the conflict branch.
func (d *DMLStatement) ValidateConflictUpdateExpressionBindings(
	args []any,
) error {
	if d == nil || d.kind != DMLInsert {
		return fmt.Errorf(
			"query: computed ON CONFLICT assignments require an INSERT statement",
		)
	}
	if d.assignmentExpressions == nil {
		return nil
	}
	return d.assignmentExpressions.statement.bind(args)
}

// EvaluateUpdateExpressions runs every computed SET right-hand side over one
// pre-update document and returns their values in computed-assignment order.
// The returned cursor and its cells borrow e and remain valid only until e is
// used again. Callers must consume exactly one row before the next evaluation.
// maxDocumentBytes bounds the retained source row before it is copied.
func (d *DMLStatement) EvaluateUpdateExpressions(
	e *Exec,
	document []byte,
	args []any,
	maxDocumentBytes int,
) (Cursor, error) {
	if d == nil || d.kind != DMLUpdate || d.assignmentExpressions == nil {
		return Cursor{}, fmt.Errorf("query: UPDATE has no computed assignments")
	}
	if e == nil {
		return Cursor{}, fmt.Errorf("query: computed UPDATE assignments require a non-nil Exec")
	}
	// The preceding filter or assignment result may still borrow the retained
	// source. End that lifetime before Reset reuses its backing storage.
	clearExecBorrowedViews(e)
	e.Stats = ExecStats{}
	if maxDocumentBytes <= 0 || len(document) > maxDocumentBytes {
		return Cursor{}, fmt.Errorf(
			"query: UPDATE expression source document has %d bytes, limit %d",
			len(document), maxDocumentBytes,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	projection := d.assignmentExpressions
	projection.source.Reset()
	if _, err := projection.source.Append(document); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: append UPDATE expression source document: %w", err,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	return evaluateAssignmentProjection(e, projection, args, "UPDATE", false)
}

// EvaluateConflictUpdateExpressions filters the row through the conflict WHERE
// condition, then runs every computed conflict SET right-hand side over
// one current document and its effective EXCLUDED
// candidate. Both namespaces are projected together, so every assignment sees
// the same two pre-update rows and cannot observe an earlier assignment.
//
// The returned cursor and its cells borrow e and remain valid only until e is
// used again. A false or unknown condition returns zero rows. A true condition
// returns the computed assignments, or one private unit column when every SET
// value uses direct materialization. ConflictUpdateExpressionCount excludes that
// unit column. maxDocumentBytes bounds each input before envelope growth.
func (d *DMLStatement) EvaluateConflictUpdateExpressions(
	e *Exec,
	current []byte,
	excluded []byte,
	args []any,
	maxDocumentBytes int,
) (Cursor, error) {
	if d == nil || d.kind != DMLInsert ||
		d.assignmentExpressions == nil {
		return Cursor{}, fmt.Errorf(
			"query: INSERT has no computed ON CONFLICT assignments",
		)
	}
	if e == nil {
		return Cursor{}, fmt.Errorf(
			"query: computed ON CONFLICT assignments require a non-nil Exec",
		)
	}
	// A prior conflict projection may still lend cells backed by source. End
	// that lifetime before either Reset or envelope reuse can invalidate it.
	clearExecBorrowedViews(e)
	e.Stats = ExecStats{}
	if maxDocumentBytes <= 0 || len(current) > maxDocumentBytes {
		return Cursor{}, fmt.Errorf(
			"query: ON CONFLICT expression current document has %d bytes, limit %d",
			len(current), maxDocumentBytes,
		)
	}
	if len(excluded) > maxDocumentBytes {
		return Cursor{}, fmt.Errorf(
			"query: ON CONFLICT expression EXCLUDED document has %d bytes, limit %d",
			len(excluded), maxDocumentBytes,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	// Validate the two namespaces independently before concatenation. Validating
	// only the envelope is insufficient: current="1,2" and excluded="3" form
	// the valid array [1,2,3] but would silently bind EXCLUDED to the injected
	// second current value.
	if err := vibejson.Validate(current); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: invalid ON CONFLICT current document: %w", err,
		)
	}
	if err := vibejson.Validate(excluded); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: invalid ON CONFLICT EXCLUDED document: %w", err,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	const envelopeSyntaxBytes = 3 // '[', ',', ']'
	maxInt := int(^uint(0) >> 1)
	if len(current) > maxInt-envelopeSyntaxBytes ||
		len(excluded) > maxInt-envelopeSyntaxBytes-len(current) {
		return Cursor{}, fmt.Errorf(
			"query: ON CONFLICT expression source envelope exceeds the address space",
		)
	}
	needed := len(current) + len(excluded) + envelopeSyntaxBytes
	projection := d.assignmentExpressions
	if cap(projection.envelope) < needed {
		projection.envelope = make([]byte, 0, needed)
	} else {
		projection.envelope = projection.envelope[:0]
	}
	projection.envelope = append(projection.envelope, '[')
	projection.envelope = append(projection.envelope, current...)
	projection.envelope = append(projection.envelope, ',')
	projection.envelope = append(projection.envelope, excluded...)
	projection.envelope = append(projection.envelope, ']')
	if err := cancellationError(e.Options.Cancel); err != nil {
		projection.envelope = projection.envelope[:0]
		return Cursor{}, err
	}
	projection.source.Reset()
	if _, err := projection.source.Append(projection.envelope); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: append ON CONFLICT expression source envelope: %w", err,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	return evaluateAssignmentProjection(e, projection, args, "ON CONFLICT", d.tree.Insert.OnConflictUpdate.Where != nil)
}

func evaluateAssignmentProjection(
	e *Exec,
	projection *assignmentProjection,
	args []any,
	clause string,
	allowEmpty bool,
) (Cursor, error) {
	cursor, _, err := projection.statement.RunIntermediateInto(
		e, FromSegment(&projection.source), args,
	)
	if err != nil {
		return Cursor{}, err
	}
	if (e.Result.RowCount != 1 && !(allowEmpty && e.Result.RowCount == 0)) || len(e.Result.Columns) != len(projection.columns) {
		clearExecBorrowedViews(e)
		return Cursor{}, fmt.Errorf(
			"query: %s assignment projection produced %d row(s) and %d column(s), want 1 row and %d columns: %w",
			clause, e.Result.RowCount, len(e.Result.Columns),
			len(projection.columns), ErrScalarResultShape,
		)
	}
	for i := range e.Result.Columns {
		if len(e.Result.Columns[i].Cells) != e.Result.RowCount {
			rows, cells := e.Result.RowCount, len(e.Result.Columns[i].Cells)
			clearExecBorrowedViews(e)
			return Cursor{}, &ScalarResultShapeError{
				Dependency: i, Rows: rows, Cells: cells,
			}
		}
	}
	return cursor, nil
}
