package driver

import (
	"fmt"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// mutationTargetRelation returns the range name visible to conflict RHS paths
// while leaving the caller's physical table name untouched.
func mutationTargetRelation(table, alias string) string {
	if alias != "" {
		return alias
	}
	return table
}

func validateUpsertConflictAction(table, targetRelation string, meta *tableMeta, action *sqlast.InsertConflictUpdate) error {
	if err := validateUpsertColumnAssignments(table, targetRelation, meta, action.Assignments); err != nil {
		return err
	}
	return validateUpsertPredicateColumns(targetRelation, meta, action.Where, true)
}

// validateUpsertColumnAssignments resolves the deliberately flat conflict SET
// list against the current table incarnation in authored order: each target is
// bound before that assignment's direct EXCLUDED value or scalar expression,
// then binding advances to the next assignment. EXCLUDED is a row namespace,
// not a way to reach arbitrary undeclared JSON members through SQL.
func validateUpsertColumnAssignments(
	table string,
	targetRelation string,
	meta *tableMeta,
	assignments []sqlast.UpdateAssignment,
) error {
	for i := range assignments {
		assignment := &assignments[i]
		if err := validateDeclaredColumnAssignment(
			table, meta, *assignment,
		); err != nil {
			return err
		}
		value := assignment.Value
		if value.Kind == sqlast.OperandExcluded &&
			!meta.declaredTopLevelColumn(value.Text) {
			return &query.RelationColumnError{
				Relation: "EXCLUDED",
				Column:   value.Text,
				Pos:      value.Pos,
			}
		}
		if err := validateUpsertScalarColumns(
			targetRelation, meta, assignment.Expr, false,
		); err != nil {
			return err
		}
	}
	return nil
}

// validateUpsertScalarColumns rechecks both row namespaces against the live
// table incarnation. Query preparation deliberately has no SQL catalog, so the
// driver must repeat this at execution as well as prepare time to keep a stale
// prepared statement from reading a column that disappeared with a recreated
// table. Conflict expressions are intentionally flat SQL-column expressions:
// source zero is the current row and source one is EXCLUDED.
func validateUpsertScalarColumns(
	targetRelation string,
	meta *tableMeta,
	expression *sqlast.ScalarExpr,
	allowNested bool,
) error {
	if expression == nil {
		return nil
	}
	if err := validateUpsertScalarPath(targetRelation, meta, expression.Path, allowNested); err != nil {
		return err
	}
	if err := validateUpsertScalarColumns(targetRelation, meta, expression.Left, allowNested); err != nil {
		return err
	}
	if err := validateUpsertScalarColumns(targetRelation, meta, expression.Right, allowNested); err != nil {
		return err
	}
	for i := range expression.Whens {
		when := &expression.Whens[i]
		if err := validateUpsertPredicateColumns(targetRelation, meta, when.Predicate, allowNested); err != nil {
			return err
		}
		if err := validateUpsertScalarColumns(targetRelation, meta, when.Match, allowNested); err != nil {
			return err
		}
		if err := validateUpsertScalarColumns(targetRelation, meta, when.Result, allowNested); err != nil {
			return err
		}
	}
	return validateUpsertScalarColumns(targetRelation, meta, expression.Else, allowNested)
}

func validateUpsertPredicateColumns(
	targetRelation string,
	meta *tableMeta,
	expression *sqlast.Expr,
	allowNested bool,
) error {
	if expression == nil {
		return nil
	}
	if err := validateUpsertScalarPath(targetRelation, meta, expression.Path, allowNested); err != nil {
		return err
	}
	if err := validateUpsertScalarPath(targetRelation, meta, expression.RightPath, allowNested); err != nil {
		return err
	}
	if err := validateUpsertScalarColumns(targetRelation, meta, expression.ScalarLeft, allowNested); err != nil {
		return err
	}
	if err := validateUpsertScalarColumns(targetRelation, meta, expression.ScalarRight, allowNested); err != nil {
		return err
	}
	for i := range expression.Kids {
		if err := validateUpsertPredicateColumns(targetRelation, meta, expression.Kids[i], allowNested); err != nil {
			return err
		}
	}
	return nil
}

func validateUpsertScalarPath(
	targetRelation string,
	meta *tableMeta,
	path *sqlast.PathExpr,
	allowNested bool,
) error {
	if path == nil {
		return nil
	}
	relation := targetRelation
	unresolved := false
	switch path.Source {
	case 0:
	case 1:
		relation = "EXCLUDED"
	case sqlast.ConflictUnresolvedSource:
		unresolved = true
	default:
		return fmt.Errorf(
			"vibedb: ON CONFLICT expression path at byte %d has invalid source %d",
			path.Pos, path.Source,
		)
	}
	if len(path.Segments) == 0 || path.Segments[0].IsIndex || (!allowNested && len(path.Segments) != 1) {
		return &query.RelationColumnError{
			Relation: relation,
			Column:   path.Spec(),
			Pos:      path.Pos,
		}
	}
	column := path.Segments[0].Key
	if unresolved {
		if len(path.Segments) != 1 {
			return &query.RelationColumnError{
				Relation: relation,
				Column:   path.Spec(),
				Pos:      path.Pos,
			}
		}
		matches := 0
		if meta.declaredTopLevelColumn(column) {
			// The target row and EXCLUDED expose the same declared columns.
			// A bare declared name therefore matches both namespaces.
			matches = 2
		}
		return &query.RelationColumnError{
			Relation: relation,
			Column:   column,
			Matches:  matches,
			Pos:      path.Pos,
		}
	}
	if meta.declaredTopLevelColumn(column) {
		return nil
	}
	return &query.RelationColumnError{
		Relation: relation,
		Column:   column,
		Pos:      path.Pos,
	}
}

// validateDeclaredColumnAssignments resolves UPDATE's deliberately flat SET
// targets against the current catalog incarnation. Keeping this check beside
// materialization gives prepare, autocommit, transaction, and capture paths
// one definition of a declared column. In particular, a stale prepared plan
// cannot start writing a newly recreated table with a different schema.
func validateDeclaredColumnAssignments(
	table string,
	meta *tableMeta,
	assignments []sqlast.UpdateAssignment,
) error {
	if len(assignments) == 0 {
		return nil
	}
	for i := range assignments {
		if err := validateDeclaredColumnAssignment(
			table, meta, assignments[i],
		); err != nil {
			return err
		}
	}
	return nil
}

func validateDeclaredColumnAssignment(
	table string,
	meta *tableMeta,
	assignment sqlast.UpdateAssignment,
) error {
	if !meta.declaredTopLevelColumn(assignment.Column) {
		return &query.RelationColumnError{
			Relation: table,
			Column:   assignment.Column,
			Pos:      assignment.Pos,
		}
	}
	if meta.isGeneratedColumn(assignment.Column) && assignment.Value.Kind != sqlast.OperandDefault {
		return fmt.Errorf(
			"%w: column %q can only be updated to DEFAULT",
			ErrGeneratedColumnWrite, assignment.Column,
		)
	}
	return nil
}

func (meta *tableMeta) declaredTopLevelColumn(column string) bool {
	var scratch [128]byte
	pointer := appendUpdateColumnPointer(scratch[:0], column)
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].Path == string(pointer) {
			return true
		}
	}
	return false
}

// validateColumnAssignmentBindings makes parameter failures independent of
// row cardinality. UPDATE must reject an unsupported or malformed SET value
// even when its predicate selects no rows, just as whole-document UPDATE does.
func validateColumnAssignmentBindings(
	assignments []sqlast.UpdateAssignment,
	args []any,
) error {
	var buf [256]byte
	for i := range assignments {
		if assignments[i].Expr != nil {
			if assignments[i].Value.Kind != sqlast.OperandExpression {
				return fmt.Errorf(
					"vibedb: UPDATE assignment %q carries an expression without its expression marker",
					assignments[i].Column,
				)
			}
			continue
		}
		if assignments[i].Value.Kind == sqlast.OperandExpression {
			return fmt.Errorf(
				"vibedb: UPDATE assignment %q has an expression marker without an expression",
				assignments[i].Column,
			)
		}
		if assignments[i].Value.Kind == sqlast.OperandExcluded || assignments[i].Value.Kind == sqlast.OperandDefault {
			continue
		}
		if _, err := encodeAssignmentScalarInto(buf[:0], assignments[i].Value, args, nil, ""); err != nil {
			return err
		}
	}
	return nil
}

func (meta *tableMeta) resolveUpdateAssignmentDefault(
	column string,
	maxBytes int,
	env ExprEnv,
) ([]byte, error) {
	if meta == nil || meta.Schema == nil {
		return jsonNullBytes, nil
	}
	ptr := string(appendUpdateColumnPointer(nil, column))
	for i := range meta.Schema.Fields {
		f := meta.Schema.Fields[i]
		if f.Path != ptr {
			continue
		}
		if f.GeneratedExpr != "" {
			return jsonNullBytes, nil
		}
		if f.Identity != "" && f.IdentitySequence != "" {
			if env.Sequences == nil {
				return nil, fmt.Errorf("vibedb: evaluate IDENTITY for %q: sequence provider unavailable", column)
			}
			v, err := env.Sequences.NextVal(f.IdentitySequence)
			if err != nil {
				return nil, fmt.Errorf("vibedb: evaluate IDENTITY for %q: %w", column, err)
			}
			return strconv.AppendInt(nil, v, 10), nil
		}
		if f.DefaultSQL != "" {
			val, err := meta.evalDefaultExpressionJSON(column, f.DefaultSQL, maxBytes, env)
			if err != nil {
				return nil, fmt.Errorf("vibedb: evaluate DEFAULT for %q: %w", column, err)
			}
			return val, nil
		}
		return jsonNullBytes, nil
	}
	return jsonNullBytes, nil
}
