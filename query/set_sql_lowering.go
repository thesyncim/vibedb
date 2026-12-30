package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
)

// SetSQLArityError is the positioned runtime-schema counterpart of the
// parser's known-width set check. It is reached only when wildcard expansion
// deferred one side's width until its prepared relation schema was available.
type SetSQLArityError struct {
	Left, Right int
	Pos         int
}

// setSQLUnpositionedTypeError models PostgreSQL set-node errors for which the
// parser does not publish an error cursor (notably a VALUES operand). It keeps
// the 42804 classification through ErrScalarType without exposing Position.
type setSQLUnpositionedTypeError struct {
	operation   string
	left, right ValueType
}

func (e *setSQLUnpositionedTypeError) Error() string {
	return fmt.Sprintf("query: scalar %s does not accept %s and %s: %v", e.operation, sqlscalar.ScalarValueTypeName(e.left), sqlscalar.ScalarValueTypeName(e.right), ErrScalarType)
}

func (*setSQLUnpositionedTypeError) Unwrap() error { return ErrScalarType }

func (e *SetSQLArityError) Error() string {
	return fmt.Sprintf("query: set-operation operands have %d and %d output columns; set compatibility is ordinal: %v", e.Left, e.Right, ErrSetTreeArity)
}

func (e *SetSQLArityError) Unwrap() error { return ErrSetTreeArity }

func (e *SetSQLArityError) Position() int {
	if e == nil {
		return 0
	}
	return e.Pos
}

// statementSetSQL is allocated only for SelectStmt.Set. It is both the owner
// of the prepared physical tree and a lowering-neutral leaf runner, allowing a
// parenthesized expression with a local tail to become one parent leaf without
// flattening its scope or evaluating its child twice.
type statementSetSQL struct {
	expression *sqlast.SetExpr
	tail       *sqlast.SetTail
	rangeBase  int
	params     int

	descriptor  *setStatementDescriptor
	runtime     setStatementRuntime
	leaves      []setSQLLeaf
	values      []setSQLValues
	groups      []setSQLGroup
	sourceOrder []setSQLSource

	tailCompiler compiler
	tailQuery    Query
	ordinalSpec  []string
	specData     []byte
	tailBound    bool
	tailCached   bool
	offset       int
	limit        int
	hasLimit     bool

	ctes                    *statementCTEs
	rootArgBase             int
	subqueryCap             uint8
	preserveUnknown         bool
	preserveDocumentUnknown bool
	tableColumns            *tableBatchColumnIndex

	requiresCatalog bool
	directCatalog   bool
	directBlocked   bool
	generalizedJoin bool
	joins           int
	driving         string

	resolved           []setSQLResolvedColumn
	paramTypes         []OutputRepresentation
	paramTypePositions []int
	parameterTypeHints []ParameterType
}

type setSQLLeaf struct {
	tree *sqlast.SelectStmt
	stmt *Statement
}

type setSQLGroup struct {
	expr   *sqlast.SetExpr
	runner *statementSetSQL
}

type setSQLValues struct {
	expr   *sqlast.SetExpr
	runner setSQLValuesRunner
}

type setSQLSourceKind uint8

const (
	setSQLSelectSource setSQLSourceKind = iota
	setSQLValuesSource
	setSQLGroupSource
)

type setSQLSource struct {
	kind      setSQLSourceKind
	index     int
	resolved  []setSQLResolvedColumn
	coercions []setStatementColumnCoercion
}

type setSQLLowered struct {
	node        int
	columns     int
	firstSource int
	schema      []OutputColumn
	resolved    []setSQLResolvedColumn
	sourceStart int
	sourceEnd   int
}

func (r *statementSetSQL) markInsertDocumentOutput(output int, positions []int, depth int) {
	if r == nil || output < 0 || output >= len(r.Columns()) || depth > maxInsertDocumentLineageDepth {
		return
	}
	for i := range r.leaves {
		if leaf := &r.leaves[i]; leaf.stmt != nil && leaf.tree != nil {
			leaf.stmt.markInsertDocumentOutput(output, r.rootArgBase+leaf.tree.ParamBase, positions, depth+1)
		}
	}
	for i := range r.values {
		r.values[i].runner.markDocumentOutput(r.values[i].expr, output, r.rootArgBase, positions)
	}
	for i := range r.groups {
		if group := r.groups[i].runner; group != nil {
			group.markInsertDocumentOutput(output, positions, depth+1)
		}
	}
}

func (s *Statement) resolvesOwnSetSources() bool {
	return s != nil && s.setSQL() != nil
}

func prepareSetSQLStatement(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	ctes *statementCTEs,
	argBase int,
	parameterTypes []ParameterType,
	preserveDocumentUnknown bool,
	tableColumns *tableBatchColumnIndex,
) (*Statement, error) {
	if tree == nil || tree.Set == nil || tree.Set.Root == nil {
		return nil, fmt.Errorf("query: invalid empty SQL set expression: %w", ErrSetTreePlan)
	}
	s := &Statement{
		text: src, tree: tree, params: tree.Params, paramBase: argBase,
		subqueryLimit: subqueryLimit, parameterTypeHints: parameterTypes,
	}
	if err := s.seedParameterTypes(parameterTypes); err != nil {
		return nil, err
	}
	defer func() { s.parameterTypeHints = nil }()
	nested := s.ensureNested()
	if ctes == nil && setSQLHasLexicalCTE(tree.Set.Root) {
		ctes = new(statementCTEs)
		nested.ownsCTEs = true
	}
	nested.ctes = ctes
	runner := &statementSetSQL{
		expression:              tree.Set.Root,
		tail:                    tree.Set.Tail,
		rangeBase:               0,
		params:                  tree.Set.Params,
		ctes:                    ctes,
		rootArgBase:             argBase,
		subqueryCap:             subqueryLimit,
		parameterTypeHints:      parameterTypes,
		preserveDocumentUnknown: preserveDocumentUnknown,
		tableColumns:            tableColumns,
	}
	nested.set = runner
	if err := runner.prepare(src); err != nil {
		s.Release()
		return nil, err
	}
	s.names = append(s.names, runner.Columns()...)
	s.outputs = len(s.names)
	s.requiresCatalog = runner.requiresCatalog
	s.drivingPredicate = nil
	nested.driving = runner.Table()
	if err := s.prepareParameterTypes(); err != nil {
		s.Release()
		return nil, err
	}
	return s, nil
}

func setSQLHasLexicalCTE(expr *sqlast.SetExpr) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr:
		return expr.Select != nil && expr.Select.With != nil
	case sqlast.SetValuesExpr, sqlast.SetTableExpr:
		return false
	case sqlast.SetBinaryExpr:
		return setSQLHasLexicalCTE(expr.Left) || setSQLHasLexicalCTE(expr.Right)
	case sqlast.SetGroupExpr:
		return setSQLHasLexicalCTE(expr.Child)
	default:
		return false
	}
}

func (r *statementSetSQL) prepare(src string) error {
	if r == nil || r.expression == nil || r.params < 0 || r.rangeBase < 0 {
		return fmt.Errorf("query: invalid SQL set-expression descriptor: %w", ErrSetTreePlan)
	}
	defer func() {
		r.parameterTypeHints = nil
		r.tableColumns = nil
	}()
	r.paramTypes = nil
	r.paramTypePositions = r.paramTypePositions[:0]
	for local := range r.params {
		absolute := r.rootArgBase + r.rangeBase + local
		if absolute < 0 || absolute >= len(r.parameterTypeHints) {
			continue
		}
		if hint := r.parameterTypeHints[absolute]; hint == ParameterTypeBool || parameterTypeIsString(hint) {
			if r.paramTypes == nil {
				r.paramTypes = make([]OutputRepresentation, r.params)
			}
			r.paramTypes[local] = parameterTypeOutputRepresentation(hint)
		}
	}
	plan := SetTreePlan{}
	prepared, err := r.lowerExpr(src, r.expression, &plan)
	if err != nil {
		return err
	}
	r.resolved = append(r.resolved[:0], prepared.resolved...)
	if !r.preserveUnknown && !r.preserveDocumentUnknown {
		for column := range r.resolved {
			if r.resolved[column].kind == setSQLUnknownType {
				if err := r.applySetSQLTarget(
					prepared.sourceStart, prepared.sourceEnd, column,
					OutputSQLText, r.expression.Pos,
				); err != nil {
					return err
				}
				r.resolved[column].kind = setSQLTextType
				r.resolved[column].representation = OutputSQLText
				r.resolved[column].active = true
				prepared.schema[column].Type = TypeString
				prepared.schema[column].Representation = OutputSQLText
			}
		}
	}
	plan.Root = prepared.node
	leaves := make([]setStatementLeaf, len(r.sourceOrder))
	for source := range leaves {
		runner, base := r.sourceRunner(source)
		leaves[source] = setStatementLeaf{
			runner: runner, paramBase: base - r.rangeBase,
			coercions: r.sourceOrder[source].coercions,
		}
	}
	descriptor, err := prepareSetStatementDescriptor(
		plan, leaves, prepared.firstSource, r.params,
	)
	if err != nil {
		return err
	}
	if len(prepared.schema) != len(descriptor.schema) {
		return fmt.Errorf(
			"query: resolved set schema has %d columns, want %d: %w",
			len(prepared.schema), len(descriptor.schema), ErrSetTreePlan,
		)
	}
	for column := range descriptor.schema {
		if prepared.schema[column].Representation == OutputJSON {
			continue
		}
		descriptor.schema[column].Type = prepared.schema[column].Type
		descriptor.schema[column].Representation = prepared.schema[column].Representation
	}
	descriptor.driving = r.driving
	r.descriptor = descriptor
	if err := r.runtime.prepare(descriptor); err != nil {
		return err
	}
	if len(r.paramTypes) != 0 {
		r.runtime.sqlOwner = r
	}
	if r.tail != nil {
		r.runtime.consumer = r
		if err := r.prepareTail(); err != nil {
			return err
		}
	} else if r.subqueryCap != 0 {
		r.runtime.cursor.limit = int(r.subqueryCap)
		r.runtime.cursor.hasLimit = true
		r.runtime.cursor.driverLimit = true
	}
	return nil
}

func (r *statementSetSQL) sourceRunner(source int) (setStatementRunner, int) {
	entry := r.sourceOrder[source]
	switch entry.kind {
	case setSQLSelectSource:
		leaf := &r.leaves[entry.index]
		return leaf.stmt, leaf.tree.ParamBase
	case setSQLValuesSource:
		value := &r.values[entry.index]
		return &value.runner, value.expr.ParamBase
	case setSQLGroupSource:
		group := &r.groups[entry.index]
		return group.runner, group.expr.ParamBase
	default:
		return nil, 0
	}
}

func (r *statementSetSQL) addLoweredSource(
	plan *SetTreePlan, kind setSQLSourceKind, index int,
	runner setStatementRunner, schema []OutputColumn, resolved []setSQLResolvedColumn,
) setSQLLowered {
	source := len(r.sourceOrder)
	r.sourceOrder = append(r.sourceOrder, setSQLSource{kind: kind, index: index, resolved: resolved})
	columns := len(runner.Columns())
	node := len(plan.Nodes)
	plan.Nodes = append(plan.Nodes, NewSetTreeLeaf(source, columns))
	r.observeRunner(runner)
	return setSQLLowered{node: node, columns: columns, firstSource: source, schema: schema, resolved: resolved, sourceStart: source, sourceEnd: source + 1}
}

func (r *statementSetSQL) lowerExpr(src string, expr *sqlast.SetExpr, plan *SetTreePlan) (setSQLLowered, error) {
	if expr == nil {
		return setSQLLowered{}, fmt.Errorf("query: nil SQL set-expression node: %w", ErrSetTreePlan)
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		mode := unknownOutputPrepareMode{tableColumns: r.tableColumns}
		paramBase := expr.ParamBase
		if expr.Kind == sqlast.SetTableExpr {
			if expr.Select == nil || expr.Table == nil || expr.Select.Set != nil {
				return setSQLLowered{}, fmt.Errorf("query: invalid TABLE set leaf at byte %d: %w", expr.Pos, ErrSetTreePlan)
			}
		} else {
			if expr.Select == nil || expr.Select.Set != nil {
				return setSQLLowered{}, fmt.Errorf("query: invalid SQL set leaf at byte %d: %w", expr.Pos, ErrSetTreePlan)
			}
			paramBase = expr.Select.ParamBase
			mode.deferScalar = !r.preserveDocumentUnknown
			mode.preserveDocument = r.preserveDocumentUnknown
		}
		stmt, err := prepareTreeInContext(src, expr.Select, 0, r.ctes, r.rootArgBase+paramBase, r.parameterTypeHints, mode)
		if err != nil {
			return setSQLLowered{}, err
		}
		leafIndex := len(r.leaves)
		r.leaves = append(r.leaves, setSQLLeaf{tree: expr.Select, stmt: stmt})
		schema := stmt.AppendSchema(nil)
		var resolved []setSQLResolvedColumn
		if expr.Kind == sqlast.SetTableExpr {
			resolved = resolveSetSQLConcreteSchema(schema)
		} else {
			resolved = resolveSetSQLSelect(expr.Select, schema, r.parameterTypeHints, r.rootArgBase)
		}
		return r.addLoweredSource(plan, setSQLSelectSource, leafIndex, stmt, schema, resolved), nil

	case sqlast.SetValuesExpr:
		if expr.Values == nil || expr.First == nil {
			return setSQLLowered{}, fmt.Errorf("query: invalid VALUES set leaf at byte %d: %w", expr.Pos, ErrSetTreePlan)
		}
		valueIndex := len(r.values)
		r.values = append(r.values, setSQLValues{expr: expr})
		value := &r.values[valueIndex]
		if err := value.runner.prepare(expr); err != nil {
			return setSQLLowered{}, err
		}
		schema := value.runner.AppendSchema(nil)
		resolved := resolveSetSQLValues(expr, r.parameterTypeHints, r.rootArgBase, r.preserveDocumentUnknown)
		lowered := r.addLoweredSource(plan, setSQLValuesSource, valueIndex, &value.runner, schema, resolved)
		for column := range resolved {
			if !resolved[column].active {
				continue
			}
			target, ok := setSQLRepresentationForColumn(resolved[column])
			if !ok {
				position := setSQLValuesConflictPosition(expr, column, r.parameterTypeHints, r.rootArgBase)
				return setSQLLowered{}, setSQLCommonTypeError(sqlast.SetUnionDistinct, position, value.runner.schema[column].Type, setSQLValueTypeForKind(resolved[column].kind))
			}
			if err := r.applySetSQLTarget(lowered.sourceStart, lowered.sourceEnd, column, target, expr.Pos); err != nil {
				return setSQLLowered{}, err
			}
			schema[column].Type = setSQLValueTypeForRepresentation(target)
			schema[column].Representation = target
		}
		return lowered, nil

	case sqlast.SetBinaryExpr:
		left, err := r.lowerExpr(src, expr.Left, plan)
		if err != nil {
			return setSQLLowered{}, err
		}
		right, err := r.lowerExpr(src, expr.Right, plan)
		if err != nil {
			return setSQLLowered{}, err
		}
		if left.columns != right.columns {
			return setSQLLowered{}, &SetSQLArityError{Left: left.columns, Right: right.columns, Pos: expr.Pos}
		}
		resolved, err := r.resolveSetSQLBinary(left, right, expr.Operation, expr.Pos)
		if err != nil {
			return setSQLLowered{}, err
		}
		operation, err := setSQLOperation(expr.Operation)
		if err != nil {
			return setSQLLowered{}, err
		}
		node := len(plan.Nodes)
		plan.Nodes = append(plan.Nodes, NewSetTreeBinary(operation, left.node, right.node))
		return setSQLLowered{
			node: node, columns: left.columns, firstSource: left.firstSource,
			schema: left.schema, resolved: resolved, sourceStart: left.sourceStart, sourceEnd: right.sourceEnd,
		}, nil

	case sqlast.SetGroupExpr:
		if expr.Child == nil {
			return setSQLLowered{}, fmt.Errorf("query: empty SQL set group at byte %d: %w", expr.Pos, ErrSetTreePlan)
		}
		if expr.Tail == nil {
			return r.lowerExpr(src, expr.Child, plan)
		}
		if merged, ok := tryFoldSetGroupSelect(expr); ok {
			mode := unknownOutputPrepareMode{
				tableColumns:     r.tableColumns,
				deferScalar:      !r.preserveDocumentUnknown,
				preserveDocument: r.preserveDocumentUnknown,
			}
			stmt, err := prepareTreeInContext(src, merged, 0, r.ctes, r.rootArgBase+expr.ParamBase, r.parameterTypeHints, mode)
			if err != nil {
				return setSQLLowered{}, err
			}
			leafIndex := len(r.leaves)
			r.leaves = append(r.leaves, setSQLLeaf{tree: expr.Child.Select, stmt: stmt})
			schema := stmt.AppendSchema(nil)
			resolved := resolveSetSQLSelect(expr.Child.Select, schema, r.parameterTypeHints, r.rootArgBase)
			return r.addLoweredSource(plan, setSQLSelectSource, leafIndex, stmt, schema, resolved), nil
		}
		group := &statementSetSQL{
			expression: expr.Child, tail: expr.Tail, rangeBase: expr.ParamBase, params: expr.Params,
			ctes: r.ctes, rootArgBase: r.rootArgBase, parameterTypeHints: r.parameterTypeHints,
			preserveUnknown: len(expr.Tail.OrderBy) == 0, preserveDocumentUnknown: r.preserveDocumentUnknown,
		}
		if err := group.prepare(src); err != nil {
			group.Release()
			return setSQLLowered{}, err
		}
		groupIndex := len(r.groups)
		r.groups = append(r.groups, setSQLGroup{expr: expr, runner: group})
		if err := r.copySetSQLGroupParams(groupIndex, expr.Pos); err != nil {
			return setSQLLowered{}, err
		}
		return r.addLoweredSource(plan, setSQLGroupSource, groupIndex, group, group.AppendSchema(nil), append([]setSQLResolvedColumn(nil), group.resolved...)), nil

	default:
		return setSQLLowered{}, fmt.Errorf("query: SQL set node at byte %d has kind %d: %w", expr.Pos, expr.Kind, ErrSetTreePlan)
	}
}

type setSQLOpMeta struct {
	tree       SetTreeOperation
	explain    string
	commonType string
	valid      bool
}

var setSQLOpTable = [...]setSQLOpMeta{
	sqlast.SetUnionAll:          {SetTreeUnionAll, "union all", "UNION common type", true},
	sqlast.SetUnionDistinct:     {SetTreeUnionDistinct, "union distinct", "UNION common type", true},
	sqlast.SetIntersectAll:      {SetTreeIntersectAll, "intersect all", "INTERSECT common type", true},
	sqlast.SetIntersectDistinct: {SetTreeIntersectDistinct, "intersect distinct", "INTERSECT common type", true},
	sqlast.SetExceptAll:         {SetTreeExceptAll, "except all", "EXCEPT common type", true},
	sqlast.SetExceptDistinct:    {SetTreeExceptDistinct, "except distinct", "EXCEPT common type", true},
}

func lookupSetSQLOp(op sqlast.SetOperation) (setSQLOpMeta, bool) {
	if int(op) < 0 || int(op) >= len(setSQLOpTable) {
		return setSQLOpMeta{}, false
	}
	meta := setSQLOpTable[op]
	return meta, meta.valid
}

func setSQLOperation(operation sqlast.SetOperation) (SetTreeOperation, error) {
	if meta, ok := lookupSetSQLOp(operation); ok {
		return meta.tree, nil
	}
	return 0, fmt.Errorf("query: SQL set operation %d cannot be lowered: %w", operation, ErrSetTreePlan)
}
