package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

type lateralClone struct {
	text        string
	spec        *sqlast.LateralSpec
	seen        []bool
	bindingUse  []bool
	argUse      []bool
	argParamIdx []int
	nextParam   int
	projection  []lateralProjection
	gates       []lateralGateExpr
	hidden      int
	group       lateralGroupPlan
	correlation []statementCorrelationReference
}

// lateralProjection is one authored SELECT item before relation-wildcard
// expansion. Local items name a column in the reduced child SELECT list;
// correlated items name a stable outer binding synthesized by APPLY.
type lateralProjection struct {
	local   int
	binding int
	name    string
	agg     sqlast.AggKind
	order   ExtremeOrder // MIN/MAX ordering of the argument type
}

func prepareStatementLateral(
	owner *Statement,
	join *statementRelationJoin,
	ref *sqlast.TableRef,
	index int,
	argBase int,
	correlation *lateralPrepareFrame,
) (*statementLateral, *Statement, error) {
	if ref == nil || ref.Query == nil || ref.Lateral == nil {
		return nil, nil, fmt.Errorf("query: invalid correlated LATERAL relation")
	}
	spec := ref.Lateral
	if spec.Decorrelated || len(spec.Bindings) == 0 {
		return nil, nil, sqlast.NewFeatureNotSupportedError(
			owner.text, spec.Pos,
			"correlated LATERAL metadata has no direct parameter references",
		)
	}
	if ref.Join != sqlast.JoinCross && ref.Join != sqlast.JoinInner &&
		ref.Join != sqlast.JoinLeft {
		return nil, nil, sqlast.NewFeatureNotSupportedError(
			owner.text, spec.Pos,
			"correlated LATERAL execution supports CROSS, INNER, and LEFT joins",
		)
	}
	if ref.Query.Set != nil {
		return nil, nil, sqlast.NewFeatureNotSupportedError(
			owner.text, spec.Pos,
			"correlated LATERAL set expressions need one inherited APPLY frame per branch",
		)
	}

	cloner := lateralClone{
		text: owner.text, spec: spec,
		seen:        make([]bool, len(spec.References)),
		bindingUse:  make([]bool, len(spec.Bindings)),
		argUse:      make([]bool, len(spec.Bindings)),
		argParamIdx: make([]int, len(spec.Bindings)),
		nextParam:   ref.Query.Params,
	}
	for i := range cloner.argParamIdx {
		cloner.argParamIdx[i] = -1
	}
	cloner.group.program.countColumn = -1
	if err := cloner.validateReferences(); err != nil {
		return nil, nil, err
	}
	clone := *ref.Query
	var err error
	clone.Columns, err = cloner.cloneColumns(ref.Query)
	if err != nil {
		return nil, nil, err
	}
	clone.GroupBy, err = cloner.cloneGroupBy(ref.Query.GroupBy)
	if err != nil {
		return nil, nil, err
	}
	clone.Where, err = cloner.cloneWhere(ref.Query.Where)
	if err != nil {
		return nil, nil, err
	}
	clone.Having, err = cloner.cloneHaving(ref.Query.Having, &clone.Columns)
	if err != nil {
		return nil, nil, err
	}
	clone.OrderBy, err = cloner.cloneOrderBy(ref.Query.OrderBy)
	if err != nil {
		return nil, nil, err
	}
	if err := cloner.validateGroupTail(ref.Query); err != nil {
		return nil, nil, err
	}
	if err := cloner.finishColumns(ref.Query, &clone.Columns); err != nil {
		return nil, nil, err
	}
	if err := cloner.rejectResidualLocations(ref.Query); err != nil {
		return nil, nil, err
	}
	if err := cloner.finish(); err != nil {
		return nil, nil, err
	}
	clone.Params = cloner.nextParam
	hasSynthArgs := cloner.nextParam > ref.Query.Params
	lateral := &statementLateral{
		spec: spec, params: ref.Query.Params,
		bindings:     make([]relationJoinPath, len(spec.Bindings)),
		bindingAST:   make([]sqlast.PathExpr, len(spec.Bindings)),
		args:         make([]any, clone.Params),
		slots:        make([]lateralBindingSlot, len(spec.Bindings)),
		values:       make([]scalar, len(spec.Bindings)),
		argUse:       cloner.argUse,
		argParamIdx:  cloner.argParamIdx,
		hasSynthArgs: hasSynthArgs,
		bindingUse:   cloner.bindingUse,
		inherited:    make([]lateralInheritedBinding, len(spec.Bindings)),
		gates:        cloner.gates,
		group:        cloner.group.program,
		correlation: statementCorrelationPlan{
			references: cloner.correlation,
			slots:      len(spec.Bindings),
		},
	}
	for i := range spec.Bindings {
		binding := &spec.Bindings[i]
		if binding.Depth > 1 {
			inherited, err := correlation.resolve(owner.text, binding)
			if err != nil {
				return nil, nil, err
			}
			lateral.inherited[i] = inherited
			continue
		}
		if binding.Depth != 1 || binding.Source < 0 || binding.Source >= index {
			return nil, nil, sqlast.NewFeatureNotSupportedError(
				owner.text, binding.Pos,
				"forward LATERAL correlation has no preceding APPLY input",
			)
		}
		if len(binding.Segments) == 0 && !join.sources[binding.Source].physical {
			return nil, nil, sqlast.NewFeatureNotSupportedError(
				owner.text, binding.Pos,
				"correlated LATERAL wildcard over a derived relation needs schema-aware outer-column expansion",
			)
		}
		lateral.bindingAST[i] = sqlast.PathExpr{
			Source: binding.Source, Segments: binding.Segments, Pos: binding.Pos,
		}
		prepared, err := join.preparePath(&lateral.bindingAST[i])
		if err != nil {
			return nil, nil, owner.positionRelationJoinError(err, &lateral.bindingAST[i])
		}
		lateral.bindings[i] = prepared
	}

	child, err := prepareTreeInCorrelationContext(
		owner.text, &clone, 0, owner.cteCatalog(), argBase+ref.Query.ParamBase,
		&lateralPrepareFrame{apply: lateral}, owner.parameterTypeHints,
		unknownOutputPrepareMode{preserveDocument: owner.preserveDocumentUnknown},
	)
	if err != nil {
		return nil, nil, err
	}
	if err := lateral.finishProjection(
		child, join, cloner.projection, clone.Columns, cloner.hidden,
	); err != nil {
		child.Release()
		return nil, nil, err
	}
	for i := range lateral.bindingUse {
		if !lateral.bindingUse[i] {
			child.Release()
			return nil, nil, sqlast.NewFeatureNotSupportedError(
				owner.text, spec.Bindings[i].Pos,
				"transitive nested LATERAL binding has no executable descendant reference",
			)
		}
	}
	return lateral, child, nil
}

// cloneOrderBy removes plain correlated sort keys. A captured grouping key is
// constant during one child invocation, but a reduction over that value varies
// with group cardinality and therefore needs a post-reduction sorter.
func (c *lateralClone) cloneOrderBy(
	terms []sqlast.OrderTerm,
) ([]sqlast.OrderTerm, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	clone := make([]sqlast.OrderTerm, 0, len(terms))
	for i := range terms {
		reference, binding, outer := c.reference(terms[i].Path)
		if outer {
			if c.group.synthetic {
				return nil, sqlast.NewFeatureNotSupportedError(
					c.text, terms[i].Path.Pos,
					"ORDER BY on a correlated LATERAL aggregate needs post-reduction sorting",
				)
			}
			c.mark(reference, binding, false)
			continue
		}
		clone = append(clone, terms[i])
	}
	return clone, nil
}

func (c *lateralClone) rejectResidualLocations(query *sqlast.SelectStmt) error {
	if err := c.rejectPredicateSubqueries(query.Where, "WHERE"); err != nil {
		return err
	}
	if err := c.rejectPredicateSubqueries(query.Having, "HAVING"); err != nil {
		return err
	}
	for i := range query.Windows {
		if err := c.rejectWindowSpec(&query.Windows[i].Spec); err != nil {
			return err
		}
	}
	for i := range query.Columns {
		window := query.Columns[i].Window
		if window == nil {
			continue
		}
		if err := c.rejectPath(window.Argument, "window argument"); err != nil {
			return err
		}
		if err := c.rejectScalar(window.ArgumentScalar, "window argument"); err != nil {
			return err
		}
		if err := c.rejectWindowSpec(&window.Spec); err != nil {
			return err
		}
	}
	for i := 1; i < len(query.From); i++ {
		if query.From[i].On != nil {
			if err := c.rejectExpr(query.From[i].On.Expr, "nested JOIN ON"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *lateralClone) rejectPredicateSubqueries(
	expr *sqlast.Expr,
	clause string,
) error {
	if expr == nil {
		return nil
	}
	if expr.Subquery != nil || expr.Kind == sqlast.ExprExists {
		// Predicate subqueries currently own an independent parser range scope.
		// A spelling such as ancestor.id inside that child is consequently
		// indistinguishable in the AST from a local JSON path named ancestor.id.
		// Refuse the boundary instead of silently executing the latter meaning.
		return sqlast.NewFeatureNotSupportedError(
			c.text, expr.Pos,
			"predicate subqueries in correlated LATERAL "+clause+
				" need inherited outer-reference metadata",
		)
	}
	for _, kid := range expr.Kids {
		if err := c.rejectPredicateSubqueries(kid, clause); err != nil {
			return err
		}
	}
	return nil
}

func (c *lateralClone) rejectWindowSpec(spec *sqlast.WindowSpec) error {
	if spec == nil {
		return nil
	}
	for i, path := range spec.PartitionBy {
		if i < len(spec.PartitionScalars) && spec.PartitionScalars[i] != nil {
			if err := c.rejectScalar(spec.PartitionScalars[i], "window PARTITION BY"); err != nil {
				return err
			}
			continue
		}
		if err := c.rejectPath(path, "window PARTITION BY"); err != nil {
			return err
		}
	}
	for i := range spec.OrderBy {
		if spec.OrderBy[i].Scalar != nil {
			if err := c.rejectScalar(spec.OrderBy[i].Scalar, "window ORDER BY"); err != nil {
				return err
			}
			continue
		}
		if err := c.rejectPath(spec.OrderBy[i].Path, "window ORDER BY"); err != nil {
			return err
		}
	}
	return nil
}

func (c *lateralClone) rejectScalar(sc *sqlast.ScalarExpr, clause string) error {
	if sc == nil {
		return nil
	}
	if err := c.rejectPath(sc.Path, clause); err != nil {
		return err
	}
	if err := c.rejectScalar(sc.Left, clause); err != nil {
		return err
	}
	if err := c.rejectScalar(sc.Right, clause); err != nil {
		return err
	}
	if err := c.rejectScalar(sc.Else, clause); err != nil {
		return err
	}
	for i := range sc.Whens {
		arm := &sc.Whens[i]
		if err := c.rejectExpr(arm.Predicate, clause); err != nil {
			return err
		}
		if err := c.rejectScalar(arm.Match, clause); err != nil {
			return err
		}
		if err := c.rejectScalar(arm.Result, clause); err != nil {
			return err
		}
	}
	return nil
}

func (c *lateralClone) rejectExpr(expr *sqlast.Expr, clause string) error {
	if expr == nil {
		return nil
	}
	if err := c.rejectPath(expr.Path, clause); err != nil {
		return err
	}
	if err := c.rejectPath(expr.RightPath, clause); err != nil {
		return err
	}
	for _, kid := range expr.Kids {
		if err := c.rejectExpr(kid, clause); err != nil {
			return err
		}
	}
	return nil
}

func (c *lateralClone) rejectPath(path *sqlast.PathExpr, clause string) error {
	if path == nil {
		return nil
	}
	if _, _, outer := c.reference(path); !outer {
		return nil
	}
	return sqlast.NewFeatureNotSupportedError(
		c.text, path.Pos,
		"correlated LATERAL paths in "+clause+" need an expression-valued child plan",
	)
}

func (c *lateralClone) cloneColumns(
	query *sqlast.SelectStmt,
) ([]sqlast.ResultColumn, error) {
	columns := make([]sqlast.ResultColumn, 0, len(query.Columns))
	c.projection = make([]lateralProjection, 0, len(query.Columns))
	for i := range query.Columns {
		column := &query.Columns[i]
		reference, binding, outer := c.reference(column.Path)
		if !outer {
			clonedCol := *column
			if clonedCol.Scalar != nil {
				sc, err := c.cloneScalar(clonedCol.Scalar)
				if err != nil {
					return nil, err
				}
				clonedCol.Scalar = sc
			}
			if clonedCol.AggFilter != nil {
				af, err := c.cloneExpr(clonedCol.AggFilter)
				if err != nil {
					return nil, err
				}
				clonedCol.AggFilter = af
			}
			c.projection = append(c.projection, lateralProjection{
				local: len(columns), binding: -1,
			})
			columns = append(columns, clonedCol)
			continue
		}
		if query.Distinct {
			return nil, sqlast.NewFeatureNotSupportedError(
				c.text, column.Pos,
				"DISTINCT over correlated LATERAL projections needs a cardinality-only distinct operator",
			)
		}
		if column.Agg != sqlast.AggNone || column.Window != nil {
			if column.Window != nil {
				return nil, sqlast.NewFeatureNotSupportedError(
					c.text, column.Path.Pos,
					"correlated LATERAL window projections need an expression-valued projection plan",
				)
			}
			c.group.synthetic = true
		}
		c.mark(reference, binding, false)
		name := lateralProjectionName(column)
		c.projection = append(c.projection, lateralProjection{
			local: -1, binding: binding, name: name, agg: column.Agg,
			order: ExtremeOrderOf(column.Path.Type),
		})
	}
	return columns, nil
}

// cardinalityPath chooses an already-authored local scalar when possible, so
// an all-correlated projection need not copy a whole child document merely to
// preserve one output row per qualifying child row. The hidden column is never
// exposed through the LATERAL relation schema.
func (c *lateralClone) cardinalityPath(expr *sqlast.Expr) *sqlast.PathExpr {
	if expr == nil {
		return nil
	}
	for _, path := range []*sqlast.PathExpr{expr.Path, expr.RightPath} {
		if path == nil {
			continue
		}
		if _, _, outer := c.reference(path); !outer {
			return path
		}
	}
	for _, kid := range expr.Kids {
		if path := c.cardinalityPath(kid); path != nil {
			return path
		}
	}
	return nil
}

func (l *statementLateral) finishProjection(
	child *Statement,
	join *statementRelationJoin,
	projection []lateralProjection,
	columns []sqlast.ResultColumn,
	hidden int,
) error {
	if child == nil {
		return fmt.Errorf("query: correlated LATERAL has no prepared child")
	}
	localNames := child.Columns()
	localSchema := child.AppendSchema(nil)
	if len(localSchema) != len(localNames) {
		return fmt.Errorf(
			"query: correlated LATERAL child schema has %d columns, want %d",
			len(localSchema), len(localNames),
		)
	}
	l.localOutputs = len(localNames)
	l.outputs = make([]lateralOutput, 0, len(localNames)+len(projection))
	l.names = make([]string, 0, len(localNames)+len(projection))
	l.schema = make([]OutputColumn, 0, len(localNames)+len(projection))
	starts := make([]int, len(columns))
	widths := make([]int, len(columns))
	local := 0
	for i := range columns {
		width := 1
		column := &columns[i]
		if child.hasRelationBinding() && column.Agg == sqlast.AggNone &&
			column.Path != nil && len(column.Path.Segments) == 0 {
			width = len(child.relationBindingForSource(column.Path.Source).names)
		}
		if width < 0 || local > len(localNames)-width {
			return fmt.Errorf("query: LATERAL local wildcard arity is unstable")
		}
		starts[i], widths[i] = local, width
		local += width
	}
	if local != len(localNames) {
		return fmt.Errorf("query: LATERAL local projection arity is unstable")
	}
	localMapped := 0
	for i := range projection {
		item := &projection[i]
		l.group.columnOutput = append(l.group.columnOutput, len(l.outputs))
		l.group.columnWidth = append(l.group.columnWidth, 1)
		if item.binding >= 0 {
			l.outputs = append(l.outputs, lateralOutput{
				local: -1, binding: item.binding, agg: item.agg, order: item.order,
			})
			l.names = append(l.names, item.name)
			outputSchema := OutputColumn{
				Header: item.name, Ordinal: uint32(len(l.schema)), Type: TypeAny,
			}
			if item.agg == sqlast.AggNone && item.binding < len(l.bindings) {
				binding := &l.bindings[item.binding]
				if binding.root && join != nil && binding.source >= 0 &&
					binding.source < len(join.sources) {
					source := &join.sources[binding.source]
					ordinal := binding.column - source.offset
					if ordinal >= 0 && ordinal < len(source.schema) {
						outputSchema.Type = source.schema[ordinal].Type
						outputSchema.Representation =
							source.schema[ordinal].Representation
					}
				}
			}
			l.schema = append(l.schema, outputSchema)
			continue
		}
		if item.local < 0 || item.local >= len(columns) {
			return fmt.Errorf("query: invalid prepared LATERAL projection map")
		}
		width := widths[item.local]
		l.group.columnWidth[len(l.group.columnWidth)-1] = width
		for ordinal := 0; ordinal < width; ordinal++ {
			column := starts[item.local] + ordinal
			l.outputs = append(l.outputs, lateralOutput{local: column, binding: -1})
			l.names = append(l.names, localNames[column])
			l.schema = append(l.schema, localSchema[column])
			localMapped++
		}
	}
	if hidden < 0 || localMapped+hidden != len(localNames) {
		return fmt.Errorf(
			"query: LATERAL local projection produced %d columns, mapped %d",
			len(localNames), localMapped,
		)
	}
	if err := l.group.resolve(starts, widths); err != nil {
		return err
	}
	return nil
}

func (c *lateralClone) validateReferences() error {
	for i := range c.spec.References {
		reference := &c.spec.References[i]
		if reference.Path == nil || reference.Binding < 0 ||
			reference.Binding >= len(c.spec.Bindings) {
			return sqlast.NewFeatureNotSupportedError(
				c.text, c.spec.Pos, "invalid correlated LATERAL reference metadata",
			)
		}
		for prior := 0; prior < i; prior++ {
			if c.spec.References[prior].Path == reference.Path {
				return sqlast.NewFeatureNotSupportedError(
					c.text, reference.Path.Pos,
					"one correlated LATERAL path occurrence maps to multiple references",
				)
			}
		}
		binding := &c.spec.Bindings[reference.Binding]
		if binding.Depth < 1 || binding.Source != reference.Path.Source ||
			!lateralSegmentsEqual(binding.Segments, reference.Path.Segments) {
			return sqlast.NewFeatureNotSupportedError(
				c.text, reference.Path.Pos,
				"correlated LATERAL reference does not match its stable binding",
			)
		}
	}
	return nil
}

func lateralSegmentsEqual(a, b []sqlast.Segment) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *lateralClone) reference(path *sqlast.PathExpr) (int, int, bool) {
	if path == nil {
		return 0, 0, false
	}
	for i := range c.spec.References {
		if c.spec.References[i].Path == path {
			return i, c.spec.References[i].Binding, true
		}
	}
	return 0, 0, false
}

func (c *lateralClone) mark(reference, binding int, argument bool) {
	c.seen[reference] = true
	c.bindingUse[binding] = true
	if argument {
		c.argUse[binding] = true
	}
}

// cloneWhere extracts only outer-only top-level conjuncts. For one APPLY left
// row they are constants, so SQL's WHERE rule is exactly "open the child iff
// every gate is TRUE"; FALSE and UNKNOWN both produce no right rows. An
// outer-only expression below OR with a local expression is deliberately not
// extracted because doing so would change three-valued boolean semantics.
func (c *lateralClone) cloneWhere(expr *sqlast.Expr) (*sqlast.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	if expr.Kind != sqlast.ExprAnd {
		if c.outerOnly(expr) {
			gate, err := c.compileGate(expr)
			if err != nil {
				return nil, err
			}
			c.gates = append(c.gates, gate)
			return nil, nil
		}
		return c.cloneExpr(expr)
	}
	clone := *expr
	clone.Kids = make([]*sqlast.Expr, 0, len(expr.Kids))
	for _, kid := range expr.Kids {
		if c.outerOnly(kid) {
			gate, err := c.compileGate(kid)
			if err != nil {
				return nil, err
			}
			c.gates = append(c.gates, gate)
			continue
		}
		local, err := c.cloneExpr(kid)
		if err != nil {
			return nil, err
		}
		clone.Kids = append(clone.Kids, local)
	}
	switch len(clone.Kids) {
	case 0:
		return nil, nil
	case 1:
		return clone.Kids[0], nil
	default:
		return &clone, nil
	}
}

func (c *lateralClone) outerOnly(expr *sqlast.Expr) bool {
	if expr == nil || expr.Subquery != nil || expr.Kind == sqlast.ExprExists {
		return false
	}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		if len(expr.Kids) == 0 {
			return false
		}
		for _, kid := range expr.Kids {
			if !c.outerOnly(kid) {
				return false
			}
		}
		return true
	}
	paths := 0
	for _, path := range []*sqlast.PathExpr{expr.Path, expr.RightPath} {
		if path == nil {
			continue
		}
		paths++
		if _, _, outer := c.reference(path); !outer {
			return false
		}
	}
	return paths != 0
}

func (c *lateralClone) compileGate(expr *sqlast.Expr) (lateralGateExpr, error) {
	gate := lateralGateExpr{
		kind: expr.Kind, op: expr.Op, negated: expr.Negated,
		insensitive: expr.Insensitive, left: -1, right: -1,
		value: expr.Value, list: expr.List,
	}
	if expr.RightPath != nil && gate.value.Pos == 0 {
		// Parser-produced path comparisons carry the operator offset in Value.
		// Keep the fallback for owned AST callers, but never replace the negative
		// sentinel used by stored-view definitions.
		gate.value.Pos = expr.Pos
	}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		gate.kids = make([]lateralGateExpr, len(expr.Kids))
		for i := range expr.Kids {
			kid, err := c.compileGate(expr.Kids[i])
			if err != nil {
				return lateralGateExpr{}, err
			}
			gate.kids[i] = kid
		}
		return gate, nil
	case sqlast.ExprCompare, sqlast.ExprIn, sqlast.ExprBetween,
		sqlast.ExprIsNull, sqlast.ExprIsMissing, sqlast.ExprLike:
	case sqlast.ExprRegex:
		if expr.Value.Kind == sqlast.OperandString {
			flags := ""
			if expr.Insensitive {
				flags = "i"
			}
			if re, err := cachedPGRegexp(expr.Value.Text, flags); err == nil {
				gate.re = re
			}
		}
	case sqlast.ExprContains:
		return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(
			c.text, expr.Path.Pos,
			"outer-only LATERAL containment needs a prepared captured-value containment program",
		)
	default:
		return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(
			c.text, expr.Pos, "correlated LATERAL predicate kind is not executable as an outer gate",
		)
	}
	if expr.Subquery != nil {
		return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(
			c.text, expr.Pos,
			"correlated LATERAL predicate subqueries need an inherited correlation frame",
		)
	}
	if expr.Path != nil {
		reference, binding, outer := c.reference(expr.Path)
		if !outer {
			return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(
				c.text, expr.Path.Pos, "LATERAL outer gate contains a local path",
			)
		}
		gate.left = binding
		c.mark(reference, binding, false)
	}
	if expr.RightPath != nil {
		reference, binding, outer := c.reference(expr.RightPath)
		if !outer {
			return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(
				c.text, expr.RightPath.Pos, "LATERAL outer gate contains a local path",
			)
		}
		gate.right = binding
		c.mark(reference, binding, false)
	}
	return gate, nil
}

func (c *lateralClone) synthParamFor(reference, binding, pos int) sqlast.Operand {
	if c.argParamIdx[binding] < 0 {
		c.argParamIdx[binding] = c.nextParam
		c.nextParam++
	}
	c.mark(reference, binding, true)
	return sqlast.Operand{
		Kind:    sqlast.OperandParam,
		Ordinal: c.argParamIdx[binding],
		Pos:     pos,
	}
}

func (c *lateralClone) cloneScalar(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, error) {
	if sc == nil {
		return nil, nil
	}
	if sc.Kind == sqlast.ScalarPath && sc.Path != nil {
		if ref, binding, outer := c.reference(sc.Path); outer {
			return &sqlast.ScalarExpr{
				Kind:  sqlast.ScalarLiteral,
				Value: c.synthParamFor(ref, binding, sc.Pos),
				Pos:   sc.Pos,
			}, nil
		}
	}
	clone := *sc
	var err error
	if clone.Left != nil {
		clone.Left, err = c.cloneScalar(sc.Left)
		if err != nil {
			return nil, err
		}
	}
	if clone.Right != nil {
		clone.Right, err = c.cloneScalar(sc.Right)
		if err != nil {
			return nil, err
		}
	}
	if clone.Else != nil {
		clone.Else, err = c.cloneScalar(sc.Else)
		if err != nil {
			return nil, err
		}
	}
	if len(sc.Whens) > 0 {
		clone.Whens = make([]sqlast.ScalarWhen, len(sc.Whens))
		for i := range sc.Whens {
			arm := sc.Whens[i]
			if arm.Predicate != nil {
				arm.Predicate, err = c.cloneExpr(arm.Predicate)
				if err != nil {
					return nil, err
				}
			}
			if arm.Match != nil {
				arm.Match, err = c.cloneScalar(arm.Match)
				if err != nil {
					return nil, err
				}
			}
			if arm.Result != nil {
				arm.Result, err = c.cloneScalar(arm.Result)
				if err != nil {
					return nil, err
				}
			}
			clone.Whens[i] = arm
		}
	}
	return &clone, nil
}

func (c *lateralClone) cloneExpr(expr *sqlast.Expr) (*sqlast.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	clone := *expr
	var err error
	if expr.ScalarLeft != nil {
		clone.ScalarLeft, err = c.cloneScalar(expr.ScalarLeft)
		if err != nil {
			return nil, err
		}
	}
	if expr.ScalarRight != nil {
		clone.ScalarRight, err = c.cloneScalar(expr.ScalarRight)
		if err != nil {
			return nil, err
		}
	}
	if len(expr.Kids) != 0 {
		clone.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i := range expr.Kids {
			kid, err := c.cloneExpr(expr.Kids[i])
			if err != nil {
				return nil, err
			}
			clone.Kids[i] = kid
		}
	}
	leftRef, leftBinding, leftOuter := c.reference(expr.Path)
	rightRef, rightBinding, rightOuter := c.reference(expr.RightPath)
	if !leftOuter && !rightOuter {
		return &clone, nil
	}
	if expr.Kind == sqlast.ExprCompare && expr.ScalarLeft != nil && rightOuter && !leftOuter {
		clone.RightPath = nil
		clone.Value = c.synthParamFor(rightRef, rightBinding, expr.RightPath.Pos)
		return &clone, nil
	}
	if expr.Kind == sqlast.ExprCompare && expr.ScalarRight != nil && leftOuter && !rightOuter {
		clone.Path = nil
		clone.ScalarLeft = &sqlast.ScalarExpr{
			Kind:  sqlast.ScalarLiteral,
			Value: c.synthParamFor(leftRef, leftBinding, expr.Path.Pos),
			Pos:   expr.Path.Pos,
		}
		return &clone, nil
	}
	if expr.Kind != sqlast.ExprCompare || leftOuter == rightOuter {
		path := expr.Path
		if rightOuter {
			path = expr.RightPath
		}
		return nil, sqlast.NewFeatureNotSupportedError(
			c.text, path.Pos,
			"correlated LATERAL paths currently require one local-to-outer comparison in WHERE",
		)
	}
	if rightOuter {
		if expr.Path == nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				c.text, expr.RightPath.Pos, "correlated LATERAL comparison has no local operand",
			)
		}
		clone.RightPath = nil
		// RightPath is replaced by an execution slot, but Value.Pos still owns
		// the authored operator offset (or the stored-view -1 sentinel).
		clone.Value = sqlast.Operand{Pos: expr.Value.Pos}
		c.mark(rightRef, rightBinding, false)
		node := &clone
		operatorPos := expr.Value.Pos
		if operatorPos == 0 {
			operatorPos = expr.Pos
		}
		c.correlation = append(c.correlation, statementCorrelationReference{
			expr: node, slot: rightBinding,
			comparison: boundPathComparison{
				operatorPos: operatorPos, authoredOp: Op(expr.Op),
			},
		})
		return node, nil
	}
	if expr.RightPath == nil {
		return nil, sqlast.NewFeatureNotSupportedError(
			c.text, expr.Path.Pos, "correlated LATERAL comparison has no local operand",
		)
	}
	clone.Path = expr.RightPath
	clone.RightPath = nil
	clone.Op = lateralReverseComparison(expr.Op)
	clone.Value = sqlast.Operand{Pos: expr.Value.Pos}
	c.mark(leftRef, leftBinding, false)
	node := &clone
	operatorPos := expr.Value.Pos
	if operatorPos == 0 {
		operatorPos = expr.Pos
	}
	c.correlation = append(c.correlation, statementCorrelationReference{
		expr: node, slot: leftBinding,
		comparison: boundPathComparison{
			operatorPos: operatorPos, authoredOp: Op(expr.Op), reversed: true,
		},
	})
	return node, nil
}

func lateralReverseComparison(op sqlast.CmpOp) sqlast.CmpOp {
	switch op {
	case sqlast.OpLt:
		return sqlast.OpGt
	case sqlast.OpLe:
		return sqlast.OpGe
	case sqlast.OpGt:
		return sqlast.OpLt
	case sqlast.OpGe:
		return sqlast.OpLe
	default:
		return op
	}
}

func (c *lateralClone) finish() error {
	for i := range c.seen {
		if !c.seen[i] {
			return sqlast.NewFeatureNotSupportedError(
				c.text, c.spec.References[i].Path.Pos,
				"correlated LATERAL paths outside a local-to-outer WHERE comparison are not executable yet",
			)
		}
	}
	return nil
}
