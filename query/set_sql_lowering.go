package query

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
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

	// tailCompiler/tailQuery are absent unless this expression has a scoped
	// ORDER BY/LIMIT/OFFSET. ordinalSpec is immutable backing for both columns
	// and order keys across warmed recompiles.
	tailCompiler compiler
	tailQuery    Query
	ordinalSpec  []string
	specData     []byte
	tailBound    bool
	tailCached   bool
	offset       int
	limit        int
	hasLimit     bool

	ctes        *statementCTEs
	rootArgBase int
	subqueryCap uint8
	// preserveUnknown is set only for a parenthesized set operand whose local
	// tail has LIMIT/OFFSET but no ORDER BY. PostgreSQL leaves a simple unknown
	// output available to the enclosing set operation in that shape.
	preserveUnknown bool
	// preserveDocumentUnknown is the INSERT-source exception: whole-document
	// lineage is discovered only after the prepared relation graph exists, so an
	// unknown placeholder must remain JSON-capable until that post-prepare mark.
	preserveDocumentUnknown bool
	tableColumns            *tableBatchColumnIndex

	requiresCatalog bool
	directCatalog   bool
	directBlocked   bool
	generalizedJoin bool
	joins           int
	driving         string

	// resolved is PostgreSQL's pairwise common-type result for this query
	// boundary. It is deliberately separate from descriptor.schema: a wholly
	// JSON-represented set keeps VibeDB's established heterogeneous public
	// contract, while a parent set still has to remember that an all-unknown
	// child was finalized to text at this boundary.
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

// markInsertDocumentOutput propagates one selected output ordinal through the
// complete prepared set tree. Every leaf contributes that ordinal, including
// SELECT leaves and grouped runners; VALUES leaves alone own the final binding
// mode. rootArgBase is already the absolute owning-statement base captured at
// preparation, so nested set and CTE boundaries cannot renumber a placeholder.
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

// resolvesOwnSetSources reports that the prepared set runner routes each leaf
// itself. In particular, a VALUES-only set needs no physical Source at all;
// forcing it through Source.subquerySource would reject a valid CTE/derived
// relation merely because both table names are empty.
func (s *Statement) resolvesOwnSetSources() bool {
	return s != nil && s.setSQL() != nil
}

// prepareSetSQLStatement replaces the old refusal at the only safe dispatch
// point: before any mirrored first-operand field can enter ordinary lowering.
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
		// The client sends every other type as its values are.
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
	// A complete query boundary resolves a still-unknown output to text. The
	// upstream exception is an internal set operand with only LIMIT/OFFSET:
	// unlike ORDER BY, neither clause needs to resolve a sortable target type.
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
	// Sources are assigned in encounter order across both slices below. The
	// descriptor receives the exact runner order recorded by sourceRunner.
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
	// Output metadata comes from the syntactic first operand, but source
	// acquisition must use the first physical dependency. VALUES has none.
	// SQL type metadata is instead the pairwise common type resolved while the
	// set tree is lowered; column names and ordinals still belong to the first
	// operand.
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

// sourceOrder retains heterogeneous runner order without an interface value in
// prepared storage. The concrete ownership slices make release and truthful
// explain traversal explicit while this compact tag keeps lookup exhaustive.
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
			// Parentheses already determined this child's binary shape in the AST.
			// With no local consumer they need no physical unary node or copy.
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

func tryFoldSetGroupSelect(expr *sqlast.SetExpr) (*sqlast.SelectStmt, bool) {
	t := expr.Tail
	if t == nil || t.FetchWithTies || t.Limit == nil || expr.Child == nil ||
		expr.Child.Kind != sqlast.SetSelectExpr || expr.Child.Select == nil || expr.Child.Select.Set != nil {
		return nil, false
	}
	sel := expr.Child.Select
	if sel.ParamBase != expr.ParamBase || len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.FetchWithTies() || sel.LockMode != sqlast.RowLockNone ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable ||
		len(sel.GroupBy) != 0 || sel.Distinct || len(sel.Windows) != 0 || sel.Having != nil || sel.Where == nil {
		return nil, false
	}
	orderBy := make([]sqlast.OrderTerm, 0, len(t.OrderBy))
	for i := range t.OrderBy {
		term, colIdx := &t.OrderBy[i], -1
		if term.Output > 0 && term.Output <= len(sel.Columns) {
			colIdx = term.Output - 1
		} else if term.Output == 0 {
			for j := range sel.Columns {
				c := &sel.Columns[j]
				name := c.Alias
				if name == "" && c.Path != nil && len(c.Path.Segments) > 0 {
					name = c.Path.Segments[len(c.Path.Segments)-1].Key
				}
				if name == term.Name {
					if colIdx >= 0 {
						return nil, false
					}
					colIdx = j
				}
			}
		}
		if colIdx < 0 {
			return nil, false
		}
		col := &sel.Columns[colIdx]
		if col.Path == nil || col.Scalar != nil || col.Agg != sqlast.AggNone || col.Window != nil || col.Path.MergedUsing != 0 {
			return nil, false
		}
		orderBy = append(orderBy, sqlast.OrderTerm{Path: col.Path, Desc: term.Desc, Nulls: term.Nulls, Pos: term.Pos})
	}
	rebase := func(o *sqlast.Operand) *sqlast.Operand {
		if o == nil {
			return nil
		}
		cp := *o
		if cp.Kind == sqlast.OperandParam {
			if cp.Ordinal < expr.ParamBase {
				return nil
			}
			cp.Ordinal -= expr.ParamBase
		}
		return &cp
	}
	merged := *sel
	merged.OrderBy, merged.Params, merged.ParamBase = orderBy, expr.Params, expr.ParamBase
	if merged.Limit = rebase(t.Limit); merged.Limit == nil {
		return nil, false
	}
	if t.Offset != nil {
		if merged.Offset = rebase(t.Offset); merged.Offset == nil {
			return nil, false
		}
	}
	return &merged, true
}

func (r *statementSetSQL) observeRunner(runner setStatementRunner) {
	collection := runner.Table()
	if collection != "" && r.driving == "" {
		r.driving = collection
	} else if collection != "" && collection != r.driving {
		r.requiresCatalog = true
	}
	var runnerCatalog, runnerDirect, runnerGenJoin bool
	var runnerJoins int
	switch v := runner.(type) {
	case *Statement:
		runnerCatalog = v.RequiresCatalog()
		runnerJoins = v.NumJoins()
		runnerDirect = v.UsesDirectCatalogExecution()
		runnerGenJoin = v.UsesGeneralizedRelationJoin()
	case *statementSetSQL:
		runnerCatalog = v.requiresCatalog
		runnerJoins = v.joins
		runnerDirect = v.directCatalog
		runnerGenJoin = v.generalizedJoin
	}
	r.requiresCatalog = r.requiresCatalog || runnerCatalog
	r.joins += runnerJoins
	r.generalizedJoin = r.generalizedJoin || runnerGenJoin
	// A set can route multiple ordinary single-table leaves from one
	// durable catalog even though none of those leaves requires a catalog by
	// itself. A leaf that does require one is different: it must itself be a
	// direct durable consumer. In particular, a legacy projected join requires
	// coherence but still needs the driver's heap adapter; allowing a surrounding
	// set to erase that fact routes fan-out into the semi-join-only file backend.
	r.directBlocked = r.directBlocked || runnerCatalog && !runnerDirect
	r.directCatalog = (r.requiresCatalog || r.generalizedJoin) && !r.directBlocked
}

func (r *statementSetSQL) prepareTail() error {
	columns := len(r.descriptor.names)
	r.ordinalSpec = make([]string, columns)
	for column := 0; column < columns; column++ {
		start := len(r.specData)
		r.specData = strconv.AppendInt(r.specData, int64(column), 10)
		r.ordinalSpec[column] = byteview.String(
			r.specData[start:len(r.specData):len(r.specData)],
		)
	}
	standins := make([]any, r.params)
	for i := range standins {
		standins[i] = int64(0)
	}
	if err := r.bindTail(standins); err != nil {
		return err
	}
	r.tailCached = r.tail.Params == 0
	return nil
}

func (r *statementSetSQL) bindTail(args []any) error {
	if r.tail == nil {
		return nil
	}
	if len(args) != r.params {
		return fmt.Errorf(
			"query: set tail has %d placeholder(s) and %d argument(s) were bound",
			r.params, len(args),
		)
	}
	if r.tailCached && r.tailBound {
		return nil
	}
	offset, limit, hasLimit := 0, 0, false
	if r.tail.Offset != nil {
		value, err := r.tailCount(*r.tail.Offset, args, "OFFSET")
		if err != nil {
			return err
		}
		offset = value
	}
	if r.tail.Limit != nil {
		value, err := r.tailCount(*r.tail.Limit, args, "LIMIT")
		if err != nil {
			return err
		}
		limit, hasLimit = value, true
	}
	if r.subqueryCap != 0 && (!hasLimit || limit > int(r.subqueryCap)) {
		limit, hasLimit = int(r.subqueryCap), true
	}

	c := &r.tailCompiler
	c.rewind()
	c.prepare(&r.tailQuery)
	for column, spec := range r.ordinalSpec {
		r.tailQuery.columns = append(r.tailQuery.columns, Column{
			spec: spec, header: r.descriptor.names[column],
		})
	}
	for i := range r.tail.OrderBy {
		term := &r.tail.OrderBy[i]
		ordinal := term.Output - 1
		if term.Output == 0 {
			ordinal = -1
			matches := 0
			for candidate := range r.descriptor.names {
				if r.descriptor.names[candidate] == term.Name {
					ordinal = candidate
					matches++
				}
			}
			if matches != 1 {
				return &RelationColumnError{
					Relation: "set expression", Column: term.Name,
					Matches: matches, Pos: term.Pos,
				}
			}
		}
		if ordinal < 0 || ordinal >= len(r.ordinalSpec) {
			return &RelationColumnError{
				Relation: "set expression", Column: term.Name,
				Matches: 0, Pos: term.Pos,
			}
		}
		direction := sqlOrderDirection(term.Desc, term.Nulls)
		r.tailQuery.orderBy = append(r.tailQuery.orderBy, orderSpec{
			path: r.ordinalSpec[ordinal], dir: direction,
		})
	}
	if hasLimit && !r.tail.FetchWithTies {
		bound := offset + limit
		if bound < offset {
			bound = math.MaxInt
		}
		r.tailQuery.limit, r.tailQuery.hasLimit = bound, true
	}
	p, err := c.compilePlan(&r.tailQuery)
	if err != nil {
		_ = c.fail(&r.tailQuery, err)
		return err
	}
	r.tailQuery.built = c.outcome(p, nil)
	r.offset, r.limit, r.hasLimit = offset, limit, hasLimit
	if r.tail.FetchWithTies {
		r.runtime.cursor.offset = 0
		r.runtime.cursor.limit = 0
		r.runtime.cursor.hasLimit = false
	} else {
		r.runtime.cursor.offset = offset
		r.runtime.cursor.limit = limit
		r.runtime.cursor.hasLimit = hasLimit
	}
	r.runtime.cursor.driverLimit = false
	r.tailBound = true
	return nil
}

func (r *statementSetSQL) tailCount(
	operand sqlast.Operand,
	args []any,
	clause string,
) (int, error) {
	if operand.Kind == sqlast.OperandParam {
		ordinal := operand.Ordinal - r.rangeBase
		if ordinal < 0 || ordinal >= len(args) {
			return 0, fmt.Errorf("query: invalid %s placeholder range", clause)
		}
		operand.Ordinal = ordinal
	}
	return rowCount(&operand, args, clause)
}

func (r *statementSetSQL) consumePreparedSetResult(
	runtime *setStatementRuntime,
	result SetTreeResult,
	cancel *CancelFlag,
) error {
	if err := r.bindTail(runtime.args); err != nil {
		return err
	}
	if err := cancel.err(); err != nil {
		return err
	}
	stats := runtime.parent.Stats
	if err := r.tailQuery.runInto(
		runtime.parent, result.relation.source(), nil, nil,
	); err != nil {
		return err
	}
	if r.tail.FetchWithTies && r.hasLimit {
		r.trimResultWithTies(&runtime.parent.Result)
	}
	runtime.parent.Stats.mergeSetStatement(stats)
	return cancel.err()
}

func (r *statementSetSQL) trimResultWithTies(res *Result) {
	first := min(r.offset, res.RowCount)
	last := first + min(r.limit, res.RowCount-first)
	if last > first && last < res.RowCount {
		for last < res.RowCount && r.compareSetTailOrderRows(res, last-1, last) == 0 {
			last++
		}
	}
	rows := last - first
	for col := range res.Columns {
		if first == 0 {
			res.Columns[col].Cells = res.Columns[col].Cells[:rows]
		} else {
			copy(res.Columns[col].Cells, res.Columns[col].Cells[first:last])
			res.Columns[col].Cells = res.Columns[col].Cells[:rows]
		}
	}
	res.RowCount = rows
}

func (r *statementSetSQL) compareSetTailOrderRows(res *Result, a, b int) int {
	var scratchA, scratchB [64]byte
	bufA, bufB := scratchA[:0], scratchB[:0]
	for i := range r.tailQuery.orderBy {
		spec := &r.tailQuery.orderBy[i]
		col, err := strconv.Atoi(spec.path)
		if err != nil || col < 0 || col >= len(res.Columns) {
			continue
		}
		sa := scalarFromResultCell(res.Columns[col].Cells[a], &bufA)
		sb := scalarFromResultCell(res.Columns[col].Cells[b], &bufB)
		if cmp := compareOrderedScalar(sa, sb, spec.dir); cmp != 0 {
			return cmp
		}
	}
	return 0
}

func (r *statementSetSQL) Columns() []string {
	if r == nil || r.descriptor == nil {
		return nil
	}
	return r.descriptor.Columns()
}

func (r *statementSetSQL) NumParams() int {
	if r == nil {
		return 0
	}
	return r.params
}

func (r *statementSetSQL) Table() string {
	if r == nil || r.descriptor == nil {
		return ""
	}
	return r.descriptor.driving
}

func (r *statementSetSQL) AppendSchema(dst []OutputColumn) []OutputColumn {
	if r == nil || r.descriptor == nil {
		return dst
	}
	return r.descriptor.AppendSchema(dst)
}

// A grouped SQL set runner resolves its own heterogeneous leaves from the
// caller's statement-wide source. Treating it as one physical leaf would bind
// the group's empty/independent or distinct driving name twice.
func (*statementSetSQL) setStatementSourceIndependent() {}

func (r *statementSetSQL) runIntoFrame(
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
) (Cursor, error) {
	if intermediateResource == "" {
		return r.runtime.runIntoFrame(parent, src, args, frame)
	}
	// A grouped set runner is an internal relation-valued child. Public result
	// limits apply only after the outer expression publishes its final root;
	// this child is instead bounded by the exact remainder of the one shared
	// statement frame, matching Statement.runIntoFrame's nested contract.
	parent.Options.ResultRows = -1
	remaining := frame.intermediate.remaining()
	if remaining == 0 {
		return Cursor{}, &IntermediateBudgetError{
			Resource: intermediateResource,
			Bytes:    saturatedBytes(frame.intermediate.used, 1),
			Limit:    frame.intermediate.limit,
		}
	}
	parent.Options.ResultBytes = remaining
	cursor, err := r.runtime.runIntoFrame(parent, src, args, frame)
	if err != nil {
		err = translateSetIntermediateError(
			err, frame, remaining, intermediateResource,
		)
	}
	return cursor, err
}

func (r *statementSetSQL) releaseRelations(*statementFrame) {}

func (r *statementSetSQL) Release() {
	if r == nil {
		return
	}
	r.runtime.Release()
	for i := range r.leaves {
		r.leaves[i].stmt.Release()
	}
	for i := range r.values {
		r.values[i].runner.Release()
	}
	for i := range r.groups {
		r.groups[i].runner.Release()
	}
	r.tailCompiler.release()
	*r = statementSetSQL{}
}

func (r *statementSetSQL) bindForExplain(args []any) error {
	if r == nil || len(args) != r.params {
		return queryExplainError("query: explain argument count does not match set expression")
	}
	for source := range r.sourceOrder {
		runner, base := r.sourceRunner(source)
		local := base - r.rangeBase
		count := runner.NumParams()
		if local < 0 || count < 0 || local > len(args) || count > len(args)-local {
			return fmt.Errorf("query: invalid set leaf explain placeholder range")
		}
		switch leaf := runner.(type) {
		case *Statement:
			if err := leaf.bind(args[local : local+count]); err != nil {
				return err
			}
			if err := leaf.bindFusedExplain(args[local : local+count]); err != nil {
				return err
			}
		case *statementSetSQL:
			if err := leaf.bindForExplain(args[local : local+count]); err != nil {
				return err
			}
		case *setSQLValuesRunner:
			if err := leaf.bindForExplain(args[local : local+count]); err != nil {
				return err
			}
		}
	}
	return r.bindTail(args)
}

func (s *Statement) setSQL() *statementSetSQL {
	if s == nil || s.nested == nil {
		return nil
	}
	return s.nested.set
}

// UsesDirectCatalogExecution reports that the prepared relation pipeline can
// consume a coherent durable catalog without the driver's heap fallback. The
// ordinary point and legacy projected-join paths remain unchanged.
func (s *Statement) UsesDirectCatalogExecution() bool {
	return s.catalogCapabilities(0).direct
}

func translateSetIntermediateError(
	err error,
	frame *statementFrame,
	limit int64,
	resource string,
) error {
	var resultErr *ResultBudgetError
	if errors.As(err, &resultErr) && resultErr.ByteLimit == limit {
		return &IntermediateBudgetError{
			Resource: resource,
			Bytes:    saturatedBytes(frame.intermediate.used, resultErr.Bytes),
			Limit:    frame.intermediate.limit,
		}
	}
	return err
}
