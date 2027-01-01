package query

import (
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

type lateralClone struct {
	text         string
	spec         *sqlast.LateralSpec
	seen         []bool
	bindingUse   []bool
	argUse       []bool
	argParamIdx  []int
	nextParam    int
	projection   []lateralProjection
	gates        []lateralGateExpr
	ungroupedAgg bool
	gateParam    int
	hidden       int
	group        lateralGroupPlan
	correlation  []statementCorrelationReference
}

type lateralProjection struct {
	local   int
	binding int
	name    string
	agg     sqlast.AggKind
	order   ExtremeOrder
}

func (owner *Statement) prepareLateral(
	join *statementRelationJoin, ref *sqlast.TableRef, index int,
	argBase int, correlation *lateralPrepareFrame,
) (*statementLateral, *Statement, error) {
	if ref == nil || ref.Query == nil || ref.Lateral == nil {
		return nil, nil, fmt.Errorf("query: invalid correlated LATERAL relation")
	}
	spec := ref.Lateral
	if spec.Decorrelated || len(spec.Bindings) == 0 {
		return nil, nil, sqlast.NewFeatureNotSupportedError(owner.text, spec.Pos,
			"correlated LATERAL metadata has no direct parameter references")
	}
	if ref.Join != sqlast.JoinCross && ref.Join != sqlast.JoinInner && ref.Join != sqlast.JoinLeft {
		return nil, nil, sqlast.NewFeatureNotSupportedError(owner.text, spec.Pos,
			"correlated LATERAL execution supports CROSS, INNER, and LEFT joins")
	}
	if ref.Query.Set != nil {
		return nil, nil, sqlast.NewFeatureNotSupportedError(owner.text, spec.Pos,
			"correlated LATERAL set expressions need one inherited APPLY frame per branch")
	}

	cloner := lateralClone{
		text: owner.text, spec: spec,
		seen:        make([]bool, len(spec.References)),
		bindingUse:  make([]bool, len(spec.Bindings)),
		argUse:      make([]bool, len(spec.Bindings)),
		argParamIdx: make([]int, len(spec.Bindings)),
		nextParam:   ref.Query.Params,
		gateParam:   -1,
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
	if clone.Columns, err = cloner.cloneColumns(ref.Query); err != nil {
		return nil, nil, err
	}
	if clone.GroupBy, err = cloner.cloneGroupBy(ref.Query.GroupBy); err != nil {
		return nil, nil, err
	}
	cloner.ungroupedAgg = cloner.hasUngroupedAggregate(ref.Query)
	if clone.Where, err = cloner.cloneWhere(ref.Query.Where); err != nil {
		return nil, nil, err
	}
	clone.Where = cloner.applyUngroupedGatePredicate(clone.Where)
	if clone.Having, err = cloner.cloneHaving(ref.Query.Having, &clone.Columns); err != nil {
		return nil, nil, err
	}
	if clone.OrderBy, err = cloner.cloneOrderBy(ref.Query.OrderBy); err != nil {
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
	lateral := &statementLateral{
		spec: spec, params: ref.Query.Params,
		bindings:     make([]relationJoinPath, len(spec.Bindings)),
		bindingAST:   make([]sqlast.PathExpr, len(spec.Bindings)),
		args:         make([]any, clone.Params),
		slots:        make([]lateralBindingSlot, len(spec.Bindings)),
		values:       make([]scalar, len(spec.Bindings)),
		argUse:       cloner.argUse,
		argParamIdx:  cloner.argParamIdx,
		hasSynthArgs: cloner.nextParam > ref.Query.Params,
		bindingUse:   cloner.bindingUse,
		inherited:    make([]lateralInheritedBinding, len(spec.Bindings)),
		gates:        cloner.gates,
		gateParam:    cloner.gateParam,
		group:        cloner.group.program,
		correlation:  statementCorrelationPlan{references: cloner.correlation, slots: len(spec.Bindings)},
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
			return nil, nil, sqlast.NewFeatureNotSupportedError(owner.text, binding.Pos,
				"forward LATERAL correlation has no preceding APPLY input")
		}
		if len(binding.Segments) == 0 && !join.sources[binding.Source].physical {
			return nil, nil, sqlast.NewFeatureNotSupportedError(owner.text, binding.Pos,
				"correlated LATERAL wildcard over a derived relation needs schema-aware outer-column expansion")
		}
		lateral.bindingAST[i] = sqlast.PathExpr{Source: binding.Source, Segments: binding.Segments, Pos: binding.Pos}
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
	if err := lateral.finishProjection(child, join, cloner.projection, clone.Columns, cloner.hidden); err != nil {
		child.Release()
		return nil, nil, err
	}
	for i := range lateral.bindingUse {
		if !lateral.bindingUse[i] {
			child.Release()
			return nil, nil, sqlast.NewFeatureNotSupportedError(owner.text, spec.Bindings[i].Pos,
				"transitive nested LATERAL binding has no executable descendant reference")
		}
	}
	return lateral, child, nil
}

func (c *lateralClone) cloneOrderBy(terms []sqlast.OrderTerm) ([]sqlast.OrderTerm, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	clone := make([]sqlast.OrderTerm, 0, len(terms))
	for i := range terms {
		if ref, binding, outer := c.reference(terms[i].Path); outer {
			if c.group.synthetic {
				return nil, sqlast.NewFeatureNotSupportedError(c.text, terms[i].Path.Pos,
					"ORDER BY on a correlated LATERAL aggregate needs post-reduction sorting")
			}
			c.mark(ref, binding, false)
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
		w := query.Columns[i].Window
		if w == nil {
			continue
		}
		if err := c.rejectPath(w.Argument, "window argument"); err != nil {
			return err
		}
		if err := c.rejectScalar(w.ArgumentScalar, "window argument"); err != nil {
			return err
		}
		if err := c.rejectWindowSpec(&w.Spec); err != nil {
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

func (c *lateralClone) rejectPredicateSubqueries(expr *sqlast.Expr, clause string) error {
	var firstErr error
	walkExprTree(expr, nil, func(e *sqlast.Expr) bool {
		if e.Subquery != nil || e.Kind == sqlast.ExprExists {
			firstErr = sqlast.NewFeatureNotSupportedError(c.text, e.Pos,
				"predicate subqueries in correlated LATERAL "+clause+" need inherited outer-reference metadata")
			return true
		}
		return false
	})
	return firstErr
}

func (c *lateralClone) rejectWindowSpec(spec *sqlast.WindowSpec) error {
	if spec == nil {
		return nil
	}
	check := func(sc *sqlast.ScalarExpr, path *sqlast.PathExpr, clause string) error {
		if sc != nil {
			return c.rejectScalar(sc, clause)
		}
		return c.rejectPath(path, clause)
	}
	for i, path := range spec.PartitionBy {
		var sc *sqlast.ScalarExpr
		if i < len(spec.PartitionScalars) {
			sc = spec.PartitionScalars[i]
		}
		if err := check(sc, path, "window PARTITION BY"); err != nil {
			return err
		}
	}
	for i := range spec.OrderBy {
		if err := check(spec.OrderBy[i].Scalar, spec.OrderBy[i].Path, "window ORDER BY"); err != nil {
			return err
		}
	}
	return nil
}

func (c *lateralClone) rejectScalar(sc *sqlast.ScalarExpr, clause string) error {
	var firstErr error
	walkScalarExpr(sc,
		func(n *sqlast.ScalarExpr) bool {
			if err := c.rejectPath(n.Path, clause); err != nil {
				firstErr = err
				return true
			}
			return false
		},
		func(e *sqlast.Expr) bool {
			if err := c.rejectExpr(e, clause); err != nil {
				firstErr = err
				return true
			}
			return false
		},
	)
	return firstErr
}

func (c *lateralClone) rejectExpr(expr *sqlast.Expr, clause string) error {
	var firstErr error
	walkExprTree(expr, nil, func(e *sqlast.Expr) bool {
		if err := c.rejectPath(e.Path, clause); err != nil {
			firstErr = err
			return true
		}
		if err := c.rejectPath(e.RightPath, clause); err != nil {
			firstErr = err
			return true
		}
		return false
	})
	return firstErr
}

func (c *lateralClone) rejectPath(path *sqlast.PathExpr, clause string) error {
	if _, _, outer := c.reference(path); !outer {
		return nil
	}
	return sqlast.NewFeatureNotSupportedError(c.text, path.Pos,
		"correlated LATERAL paths in "+clause+" need an expression-valued child plan")
}

func (c *lateralClone) cloneColumns(query *sqlast.SelectStmt) ([]sqlast.ResultColumn, error) {
	columns := make([]sqlast.ResultColumn, 0, len(query.Columns))
	c.projection = make([]lateralProjection, 0, len(query.Columns))
	for i := range query.Columns {
		column := &query.Columns[i]
		reference, binding, outer := c.reference(column.Path)
		if !outer {
			clonedCol := *column
			var err error
			if clonedCol.Scalar != nil {
				if clonedCol.Scalar, err = c.cloneScalar(clonedCol.Scalar); err != nil {
					return nil, err
				}
			}
			if clonedCol.AggFilter != nil {
				if clonedCol.AggFilter, err = c.cloneExpr(clonedCol.AggFilter); err != nil {
					return nil, err
				}
			}
			c.projection = append(c.projection, lateralProjection{local: len(columns), binding: -1})
			columns = append(columns, clonedCol)
			continue
		}
		if query.Distinct {
			return nil, sqlast.NewFeatureNotSupportedError(c.text, column.Pos,
				"DISTINCT over correlated LATERAL projections needs a cardinality-only distinct operator")
		}
		if column.Window != nil {
			return nil, sqlast.NewFeatureNotSupportedError(c.text, column.Path.Pos,
				"correlated LATERAL window projections need an expression-valued projection plan")
		}
		if column.Agg != sqlast.AggNone {
			c.group.synthetic = true
		}
		c.mark(reference, binding, false)
		c.projection = append(c.projection, lateralProjection{
			local: -1, binding: binding, name: lateralProjectionName(column),
			agg: column.Agg, order: ExtremeOrderOf(column.Path.Type),
		})
	}
	return columns, nil
}

func (c *lateralClone) cardinalityPath(expr *sqlast.Expr) *sqlast.PathExpr {
	var found *sqlast.PathExpr
	walkExprTree(expr, nil, func(e *sqlast.Expr) bool {
		for _, path := range []*sqlast.PathExpr{e.Path, e.RightPath} {
			if path == nil {
				continue
			}
			if _, _, outer := c.reference(path); !outer {
				found = path
				return true
			}
		}
		return false
	})
	return found
}

func (l *statementLateral) finishProjection(
	child *Statement, join *statementRelationJoin,
	projection []lateralProjection, columns []sqlast.ResultColumn, hidden int,
) error {
	if child == nil {
		return fmt.Errorf("query: correlated LATERAL has no prepared child")
	}
	localNames := child.Columns()
	localSchema := child.AppendSchema(nil)
	if len(localSchema) != len(localNames) {
		return fmt.Errorf("query: correlated LATERAL child schema has %d columns, want %d", len(localSchema), len(localNames))
	}
	l.localOutputs = len(localNames)
	l.outputs = make([]lateralOutput, 0, len(localNames)+len(projection))
	l.names = make([]string, 0, len(localNames)+len(projection))
	l.schema = make([]OutputColumn, 0, len(localNames)+len(projection))
	starts, widths := make([]int, len(columns)), make([]int, len(columns))
	local := 0
	for i := range columns {
		width, col := 1, &columns[i]
		if child.hasRelationBinding() && col.Agg == sqlast.AggNone && col.Path != nil && len(col.Path.Segments) == 0 {
			width = len(child.relationBindingForSource(col.Path.Source).names)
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
			l.outputs = append(l.outputs, lateralOutput{local: -1, binding: item.binding, agg: item.agg, order: item.order})
			l.names = append(l.names, item.name)
			out := OutputColumn{Header: item.name, Ordinal: uint32(len(l.schema)), Type: TypeAny}
			if item.agg == sqlast.AggNone && item.binding < len(l.bindings) {
				b := &l.bindings[item.binding]
				if b.root && join != nil && b.source >= 0 && b.source < len(join.sources) {
					src := &join.sources[b.source]
					if ord := b.column - src.offset; ord >= 0 && ord < len(src.schema) {
						out.Type, out.Representation = src.schema[ord].Type, src.schema[ord].Representation
					}
				}
			}
			l.schema = append(l.schema, out)
			continue
		}
		if item.local < 0 || item.local >= len(columns) {
			return fmt.Errorf("query: invalid prepared LATERAL projection map")
		}
		width := widths[item.local]
		l.group.columnWidth[len(l.group.columnWidth)-1] = width
		for ordinal := 0; ordinal < width; ordinal++ {
			col := starts[item.local] + ordinal
			l.outputs = append(l.outputs, lateralOutput{local: col, binding: -1})
			l.names = append(l.names, localNames[col])
			l.schema = append(l.schema, localSchema[col])
			localMapped++
		}
	}
	if hidden < 0 || localMapped+hidden != len(localNames) {
		return fmt.Errorf("query: LATERAL local projection produced %d columns, mapped %d", len(localNames), localMapped)
	}
	return l.group.resolve(starts, widths)
}

func (c *lateralClone) validateReferences() error {
	pos, msg := validateCorrelationSpecWith(c.spec, nil,
		func(b *sqlast.CorrelationBinding, ref *sqlast.CorrelationReference) (int, string) {
			if b.Depth < 1 || b.Source != ref.Path.Source || !slices.Equal(b.Segments, ref.Path.Segments) {
				return ref.Path.Pos, "correlated LATERAL reference does not match its stable binding"
			}
			return 0, ""
		},
	)
	if msg != "" {
		return sqlast.NewFeatureNotSupportedError(c.text, pos, msg)
	}
	return nil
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

func (c *lateralClone) hasUngroupedAggregate(q *sqlast.SelectStmt) bool {
	if q == nil || len(q.GroupBy) != 0 || c.group.grouped {
		return false
	}
	if c.group.synthetic {
		return true
	}
	for i := range q.Columns {
		col := &q.Columns[i]
		if col.Agg != sqlast.AggNone {
			return true
		}
		if col.Scalar != nil && scalarHasAggregate(col.Scalar) {
			return true
		}
	}
	return q.Having != nil
}

func (c *lateralClone) applyUngroupedGatePredicate(where *sqlast.Expr) *sqlast.Expr {
	if !c.ungroupedAgg || len(c.gates) == 0 {
		return where
	}
	if c.gateParam < 0 {
		c.gateParam = c.nextParam
		c.nextParam++
	}
	gateExpr := &sqlast.Expr{
		Kind:  sqlast.ExprConstant,
		Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: c.gateParam},
	}
	if where == nil {
		return gateExpr
	}
	if where.Kind == sqlast.ExprAnd {
		kids := make([]*sqlast.Expr, len(where.Kids)+1)
		copy(kids, where.Kids)
		kids[len(where.Kids)] = gateExpr
		return &sqlast.Expr{Kind: sqlast.ExprAnd, Kids: kids, Pos: where.Pos}
	}
	return &sqlast.Expr{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{where, gateExpr}, Pos: where.Pos}
}

func (c *lateralClone) cloneWhere(expr *sqlast.Expr) (*sqlast.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	terms := []*sqlast.Expr{expr}
	isAnd := expr.Kind == sqlast.ExprAnd
	if isAnd {
		terms = expr.Kids
	}
	var kept []*sqlast.Expr
	for _, kid := range terms {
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
		kept = append(kept, local)
	}
	if !isAnd {
		if len(kept) == 0 {
			return nil, nil
		}
		return kept[0], nil
	}
	switch len(kept) {
	case 0:
		return nil, nil
	case 1:
		return kept[0], nil
	default:
		clone := *expr
		clone.Kids = kept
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
		kind: expr.Kind, op: expr.Op, negated: expr.Negated, insensitive: expr.Insensitive,
		left: -1, right: -1, value: expr.Value, list: expr.List,
	}
	if expr.RightPath != nil && gate.value.Pos == 0 {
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
		return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(c.text, expr.Path.Pos,
			"outer-only LATERAL containment needs a prepared captured-value containment program")
	default:
		return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(c.text, expr.Pos,
			"correlated LATERAL predicate kind is not executable as an outer gate")
	}
	if expr.Subquery != nil {
		return lateralGateExpr{}, sqlast.NewFeatureNotSupportedError(c.text, expr.Pos,
			"correlated LATERAL predicate subqueries need an inherited correlation frame")
	}
	var err error
	if expr.Path != nil {
		if gate.left, err = c.bindGatePath(expr.Path); err != nil {
			return lateralGateExpr{}, err
		}
	}
	if expr.RightPath != nil {
		if gate.right, err = c.bindGatePath(expr.RightPath); err != nil {
			return lateralGateExpr{}, err
		}
	}
	return gate, nil
}

func (c *lateralClone) bindGatePath(path *sqlast.PathExpr) (int, error) {
	ref, binding, outer := c.reference(path)
	if !outer {
		return -1, sqlast.NewFeatureNotSupportedError(c.text, path.Pos, "LATERAL outer gate contains a local path")
	}
	c.mark(ref, binding, false)
	return binding, nil
}

func (c *lateralClone) synthParamFor(reference, binding, pos int) sqlast.Operand {
	if c.argParamIdx[binding] < 0 {
		c.argParamIdx[binding] = c.nextParam
		c.nextParam++
	}
	c.mark(reference, binding, true)
	return sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: c.argParamIdx[binding], Pos: pos}
}

func (c *lateralClone) cloneScalar(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, error) {
	out, _, err := c.mapScalar(sc)
	return out, err
}

func (c *lateralClone) mapScalar(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool, error) {
	if sc == nil {
		return nil, false, nil
	}
	if sc.Kind == sqlast.ScalarPath && sc.Path != nil {
		if ref, binding, outer := c.reference(sc.Path); outer {
			return &sqlast.ScalarExpr{
				Kind: sqlast.ScalarLiteral, Value: c.synthParamFor(ref, binding, sc.Pos), Pos: sc.Pos,
			}, true, nil
		}
	}
	return mapScalarChildren(sc, c.mapScalar, func(e *sqlast.Expr) (*sqlast.Expr, bool, error) {
		cloned, err := c.cloneExpr(e)
		return cloned, cloned != e, err
	})
}

func (c *lateralClone) cloneExpr(expr *sqlast.Expr) (*sqlast.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	clone := *expr
	var err error
	if expr.ScalarLeft != nil {
		if clone.ScalarLeft, err = c.cloneScalar(expr.ScalarLeft); err != nil {
			return nil, err
		}
	}
	if expr.ScalarRight != nil {
		if clone.ScalarRight, err = c.cloneScalar(expr.ScalarRight); err != nil {
			return nil, err
		}
	}
	if len(expr.Kids) != 0 {
		clone.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i := range expr.Kids {
			if clone.Kids[i], err = c.cloneExpr(expr.Kids[i]); err != nil {
				return nil, err
			}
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
			Kind: sqlast.ScalarLiteral, Value: c.synthParamFor(leftRef, leftBinding, expr.Path.Pos), Pos: expr.Path.Pos,
		}
		return &clone, nil
	}
	if expr.Kind != sqlast.ExprCompare || leftOuter == rightOuter {
		path := expr.Path
		if rightOuter {
			path = expr.RightPath
		}
		return nil, sqlast.NewFeatureNotSupportedError(c.text, path.Pos,
			"correlated LATERAL paths currently require one local-to-outer comparison in WHERE")
	}
	localPath, outerPath, outerRef, outerBinding, reversed := expr.Path, expr.RightPath, rightRef, rightBinding, false
	if leftOuter {
		localPath, outerPath, outerRef, outerBinding, reversed = expr.RightPath, expr.Path, leftRef, leftBinding, true
	}
	if localPath == nil {
		return nil, sqlast.NewFeatureNotSupportedError(c.text, outerPath.Pos,
			"correlated LATERAL comparison has no local operand")
	}
	if reversed {
		clone.Path = localPath
		clone.Op = reverseSQLCmpOp(expr.Op)
	}
	clone.RightPath = nil
	clone.Value = sqlast.Operand{Pos: expr.Value.Pos}
	c.mark(outerRef, outerBinding, false)
	operatorPos := expr.Value.Pos
	if operatorPos == 0 {
		operatorPos = expr.Pos
	}
	c.correlation = append(c.correlation, statementCorrelationReference{
		expr: &clone, slot: outerBinding,
		comparison: boundPathComparison{operatorPos: operatorPos, authoredOp: Op(expr.Op), reversed: reversed},
	})
	return &clone, nil
}

func (c *lateralClone) finish() error {
	for i := range c.seen {
		if !c.seen[i] {
			return sqlast.NewFeatureNotSupportedError(c.text, c.spec.References[i].Path.Pos,
				"correlated LATERAL paths outside a local-to-outer WHERE comparison are not executable yet")
		}
	}
	return nil
}
