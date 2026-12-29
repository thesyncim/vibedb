package query

import (
	"fmt"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// RecursiveSQLStatementOptions supplies physical limits for every recursive
// definition in one SQL statement. Zero values select RecursiveFixpoint's
// finite defaults; -1 disables the corresponding limit.
type RecursiveSQLStatementOptions struct {
	Limits RecursiveCTELimits
	// preserveDocumentUnknown is set only by INSERT ... SELECT preparation. The
	// recursive bridge prepares detached anchor/term statements before document
	// lineage can be marked, so they must inherit that cold analysis context.
	preserveDocumentUnknown bool
	parameterTypes          []ParameterType
}

// RecursiveSQLStatementRequired is the zero-allocation detector shared prepare
// dispatchers call before ordinary CTE/set lowering. pos is the first recursive
// definition's byte offset when required is true. Keeping detection here lets
// the set lowerer connect this bridge without duplicating recursive AST rules
// or importing publication internals.
func RecursiveSQLStatementRequired(
	tree *sqlast.SelectStmt,
) (required bool, pos int) {
	definition := findNestedRecursiveSQLDefinition(tree, nil)
	if definition == nil {
		return false, 0
	}
	return true, definition.Pos
}

// PrepareRecursiveSQLStatement is the isolated WITH RECURSIVE prepare bridge.
// The ordinary prepare dispatcher calls RecursiveSQLStatementRequired before
// set lowering and enters this hook for a supported top-level recursive SELECT.
// Keeping construction here leaves set and recursive ownership independently
// testable and gives nested/compound positions one typed refusal boundary.
func PrepareRecursiveSQLStatement(
	src string,
	options RecursiveSQLStatementOptions,
) (*Statement, error) {
	tree, err := sqlast.Parse(src)
	if err != nil {
		return nil, err
	}
	return PrepareParsedRecursiveSQLStatement(src, tree, options)
}

// PrepareParsedRecursiveSQLStatement prepares a validated parser tree through
// the owning recursive-definition publication bridge. It mutates no caller AST
// state after return, including on failure. The tree and its Parser storage must
// obey the same lifetime contract as PrepareParsedStatement.
func PrepareParsedRecursiveSQLStatement(
	src string,
	tree *sqlast.SelectStmt,
	options RecursiveSQLStatementOptions,
) (_ *Statement, err error) {
	if tree == nil {
		return nil, fmt.Errorf("query: recursive SQL prepare received a nil SELECT")
	}
	if tree.Set != nil {
		return nil, sqlast.NewFeatureNotSupportedError(
			src, tree.Set.Pos,
			"a top-level compound query containing WITH RECURSIVE awaits the general set-statement lowerer",
		)
	}
	plans, err := planRecursiveSQLDefinitions(src, tree)
	if err != nil {
		return nil, err
	}
	if len(plans) == 0 {
		return prepareTreeInContext(
			src, tree, 0, nil, 0, options.parameterTypes,
			unknownOutputPrepareMode{preserveDocument: options.preserveDocumentUnknown},
		)
	}
	// The ordinary owner prepare below temporarily substitutes recursive bodies
	// with their anchors. Capture the complete authored reachability first so a
	// physical relation used only by a recursive term is not lost from the
	// source contract.
	requiresCatalog := selectRequiresCatalog(tree)

	var references []recursiveSQLReferenceRewrite
	for i := range plans {
		plan := &plans[i]
		rewriteRecursiveSQLReferences(
			tree, plan.authored, plan.anchor, &references,
		)
		plan.definition.Query = plan.anchor
		plan.anchor.ParamBase = plan.absoluteAnchorBase
	}
	defer func() {
		for i := len(references) - 1; i >= 0; i-- {
			references[i].ref.Query = references[i].query
		}
		for i := range plans {
			plans[i].definition.Query = plans[i].authored
			plans[i].anchor.ParamBase = plans[i].relativeAnchorBase
		}
	}()

	owner, err := prepareTreeInContext(
		src, tree, 0, nil, 0, options.parameterTypes,
		unknownOutputPrepareMode{preserveDocument: options.preserveDocumentUnknown},
	)
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			owner.Release()
		}
	}()

	catalog := owner.cteCatalog()
	prepared := make([]recursiveSQLPreparedDefinition, 0, len(plans))
	defer func() {
		for i := range prepared {
			if !prepared[i].transferred {
				prepared[i].release()
			}
		}
	}()
	for i := range plans {
		definition, prepareErr := prepareRecursiveSQLDefinition(
			src, owner, catalog, &plans[i], options,
		)
		if prepareErr != nil {
			return nil, prepareErr
		}
		prepared = append(prepared, definition)
		// Detached recursive terms use the owner's complete parameter frame.
		// Merge their analyzed domains back before publication so protocol
		// metadata sees parameters used only by the recursive arm and the usual
		// Statement conflict path retains the later authored position. Both
		// child vectors stay nil for an untyped recursive query, so this adds no
		// sidecar allocation to that path.
		current := &prepared[len(prepared)-1]
		if err := owner.mergeChildParameterTypes(current.anchorStmt); err != nil {
			return nil, err
		}
		if err := owner.mergeChildParameterTypes(current.recursiveStmt); err != nil {
			return nil, err
		}
	}
	// Preparing every term first makes reference counts final before any
	// recursive publication snapshots them. This is essential when a later
	// legal definition reads an earlier recursive definition.
	for i := range prepared {
		if err := prepared[i].install(owner, catalog); err != nil {
			return nil, err
		}
	}
	owner.requiresCatalog = owner.requiresCatalog || requiresCatalog
	committed = true
	return owner, nil
}

type recursiveSQLDefinitionPlan struct {
	definition *sqlast.CommonTableExpr
	index      int
	authored   *sqlast.SelectStmt
	anchor     *sqlast.SelectStmt
	term       *sqlast.SelectStmt
	operation  sqlast.SetOperation

	relativeAnchorBase int
	absoluteAnchorBase int
	absoluteTermBase   int
	stopAfterRows      int
}

func planRecursiveSQLDefinitions(
	src string,
	tree *sqlast.SelectStmt,
) ([]recursiveSQLDefinitionPlan, error) {
	if nested := findNestedRecursiveSQLDefinition(tree, tree.With); nested != nil {
		return nil, sqlast.NewFeatureNotSupportedError(
			src, nested.Pos,
			"nested WITH RECURSIVE preparation is not connected to the isolated owning-Statement hook yet",
		)
	}
	if tree.With == nil {
		return nil, nil
	}
	plans := make([]recursiveSQLDefinitionPlan, 0, len(tree.With.CTEs))
	for i := range tree.With.CTEs {
		definition := &tree.With.CTEs[i]
		recursive := definition.Recursive
		if recursive.Anchor == nil {
			continue
		}
		if recursive.Term == nil || definition.Query == nil ||
			(recursive.Operation != sqlast.SetUnionAll &&
				recursive.Operation != sqlast.SetUnionDistinct) {
			return nil, sqlast.NewFeatureNotSupportedError(
				src, definition.Pos,
				"recursive CTE metadata is incomplete or was not produced by the SQL parser",
			)
		}
		if ref := unsupportedRecursiveSQLTermReference(
			recursive.Anchor, definition.Name, recursive.Anchor,
			tree.With.CTEs, i,
		); ref != nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				src, ref.Pos,
				"a recursive anchor may read only preceding definitions from its lexical WITH scope",
			)
		}
		if ref := unsupportedRecursiveSQLTermReference(
			recursive.Term, definition.Name, recursive.Anchor,
			tree.With.CTEs, i,
		); ref != nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				src, ref.Pos,
				"a recursive term may read only its direct delta and preceding definitions from its lexical WITH scope",
			)
		}
		anchorBase, err := recursiveSQLParamBase(
			definition.Query.ParamBase, recursive.Anchor.ParamBase,
			recursive.Anchor.Params, tree.Params,
		)
		if err != nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				src, recursiveSQLSelectPos(recursive.Anchor),
				"recursive anchor placeholder range overflows its owning statement",
			)
		}
		termBase, err := recursiveSQLParamBase(
			definition.Query.ParamBase, recursive.Term.ParamBase,
			recursive.Term.Params, tree.Params,
		)
		if err != nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				src, recursiveSQLSelectPos(recursive.Term),
				"recursive term placeholder range overflows its owning statement",
			)
		}
		plans = append(plans, recursiveSQLDefinitionPlan{
			definition: definition, index: i, authored: definition.Query,
			anchor: recursive.Anchor, term: recursive.Term,
			operation:          recursive.Operation,
			relativeAnchorBase: recursive.Anchor.ParamBase,
			absoluteAnchorBase: anchorBase,
			absoluteTermBase:   termBase,
			stopAfterRows:      -1,
		})
	}
	if stopAfter := recursiveSQLOuterStopAfterRows(tree, plans); stopAfter >= 0 {
		plans[0].stopAfterRows = stopAfter
	}
	return plans, nil
}

// recursiveSQLOuterStopAfterRows returns the exact number of rows needed from a
// sole top-level recursive CTE when an outer LIMIT (plus optional OFFSET) can
// stop the breadth-first fixpoint without changing output rows or order.
func recursiveSQLOuterStopAfterRows(
	tree *sqlast.SelectStmt,
	plans []recursiveSQLDefinitionPlan,
) int {
	if tree == nil || tree.Set != nil || tree.With == nil ||
		len(tree.With.CTEs) != 1 || len(plans) != 1 {
		return -1
	}
	if len(tree.From) != 1 ||
		tree.From[0].Kind != sqlast.RelationCTE ||
		tree.From[0].Query != plans[0].authored {
		return -1
	}
	if tree.Where != nil || len(tree.GroupBy) != 0 || tree.Having != nil ||
		tree.Distinct || len(tree.Windows) != 0 || len(tree.OrderBy) != 0 ||
		len(tree.DistinctOnExprs()) != 0 {
		return -1
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil || col.Scalar != nil {
			return -1
		}
	}
	limit, ok := parseNonNegativeLiteralInt(tree.Limit)
	if !ok {
		return -1
	}
	if tree.Offset == nil {
		return limit
	}
	offset, ok := parseNonNegativeLiteralInt(tree.Offset)
	if !ok || offset > math.MaxInt-limit {
		return -1
	}
	return offset + limit
}

func parseNonNegativeLiteralInt(op *sqlast.Operand) (int, bool) {
	if op == nil || op.Kind != sqlast.OperandNumber {
		return 0, false
	}
	n, err := strconv.Atoi(op.Text)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// Pos returns the first stable source position available for a SELECT. Keeping
// this helper local avoids adding behavior to the plain SQL AST structs.
func recursiveSQLSelectPos(tree *sqlast.SelectStmt) int {
	if tree == nil {
		return 0
	}
	if tree.Set != nil {
		return tree.Set.Pos
	}
	if tree.With != nil {
		return tree.With.Pos
	}
	if len(tree.Columns) != 0 {
		return tree.Columns[0].Pos
	}
	if len(tree.From) != 0 {
		return tree.From[0].Pos
	}
	return 0
}

func recursiveSQLParamBase(
	bodyBase int,
	leafBase int,
	leafParams int,
	ownerParams int,
) (int, error) {
	if bodyBase < 0 || leafBase < 0 || leafParams < 0 || ownerParams < 0 ||
		bodyBase > math.MaxInt-leafBase {
		return 0, errStatementRecursiveDefinition
	}
	base := bodyBase + leafBase
	if base > ownerParams || leafParams > ownerParams-base {
		return 0, errStatementRecursiveDefinition
	}
	return base, nil
}

func unsupportedRecursiveSQLTermReference(
	tree *sqlast.SelectStmt,
	selfName string,
	selfQuery *sqlast.SelectStmt,
	definitions []sqlast.CommonTableExpr,
	definitionIndex int,
) *sqlast.TableRef {
	if tree == nil {
		return nil
	}
	if tree.With != nil {
		return &sqlast.TableRef{Pos: tree.With.Pos}
	}
	var bad *sqlast.TableRef
	for i := range tree.From {
		ref := &tree.From[i]
		if ref.Kind == sqlast.RelationCTE {
			if ref.Name == selfName && ref.Query == selfQuery {
				continue
			}
			dependency := recursiveSQLDefinitionIndex(definitions, ref.Query)
			if dependency < 0 || dependency >= definitionIndex {
				return ref
			}
		}
		if ref.Kind == sqlast.RelationDerived {
			if nested := unsupportedRecursiveSQLTermReference(
				ref.Query, selfName, selfQuery, definitions, definitionIndex,
			); nested != nil {
				return nested
			}
		}
	}
	walkSelectPredicateSubqueries(tree, 0, func(sub *sqlast.SelectStmt, _ int) bool {
		bad = unsupportedRecursiveSQLTermReference(sub, selfName, selfQuery, definitions, definitionIndex)
		return bad == nil
	})
	return bad
}

func recursiveSQLDefinitionIndex(
	definitions []sqlast.CommonTableExpr,
	query *sqlast.SelectStmt,
) int {
	for i := range definitions {
		definition := &definitions[i]
		if definition.Query == query || definition.Recursive.Anchor == query {
			return i
		}
	}
	return -1
}

type recursiveSQLReferenceRewrite struct {
	ref   *sqlast.TableRef
	query *sqlast.SelectStmt
}

func rewriteRecursiveSQLReferences(
	tree *sqlast.SelectStmt,
	from *sqlast.SelectStmt,
	to *sqlast.SelectStmt,
	journal *[]recursiveSQLReferenceRewrite,
) {
	if tree == nil {
		return
	}
	if tree.Set != nil {
		walkSetSelects(tree.Set.Root, 0, func(sub *sqlast.SelectStmt, _ int) bool {
			rewriteRecursiveSQLReferences(sub, from, to, journal)
			return true
		})
		return
	}
	if tree.With != nil {
		for i := range tree.With.CTEs {
			rewriteRecursiveSQLReferences(
				tree.With.CTEs[i].Query, from, to, journal,
			)
		}
	}
	for i := range tree.From {
		ref := &tree.From[i]
		if ref.Kind == sqlast.RelationCTE && ref.Query == from {
			*journal = append(*journal, recursiveSQLReferenceRewrite{
				ref: ref, query: from,
			})
			ref.Query = to
		}
		if ref.Kind == sqlast.RelationDerived {
			rewriteRecursiveSQLReferences(ref.Query, from, to, journal)
		}
	}
	walkSelectPredicateSubqueries(tree, 0, func(sub *sqlast.SelectStmt, _ int) bool {
		rewriteRecursiveSQLReferences(sub, from, to, journal)
		return true
	})
}

func findNestedRecursiveSQLDefinition(
	tree *sqlast.SelectStmt,
	top *sqlast.WithClause,
) *sqlast.CommonTableExpr {
	if tree == nil {
		return nil
	}
	var found *sqlast.CommonTableExpr
	if tree.Set != nil {
		walkSetSelects(tree.Set.Root, 0, func(sub *sqlast.SelectStmt, _ int) bool {
			found = findNestedRecursiveSQLDefinition(sub, top)
			return found == nil
		})
		return found
	}
	if tree.With != nil {
		for i := range tree.With.CTEs {
			definition := &tree.With.CTEs[i]
			if definition.Recursive.Anchor != nil && tree.With != top {
				return definition
			}
			if nested := findNestedRecursiveSQLDefinition(
				definition.Query, top,
			); nested != nil {
				return nested
			}
		}
	}
	for i := range tree.From {
		if tree.From[i].Kind == sqlast.RelationDerived {
			if nested := findNestedRecursiveSQLDefinition(
				tree.From[i].Query, top,
			); nested != nil {
				return nested
			}
		}
	}
	walkSelectPredicateSubqueries(tree, 0, func(sub *sqlast.SelectStmt, _ int) bool {
		found = findNestedRecursiveSQLDefinition(sub, top)
		return found == nil
	})
	return found
}

// walkSetSelects visits every SelectStmt in expr until fn returns false.
func walkSetSelects(expr *sqlast.SetExpr, depth int, fn func(*sqlast.SelectStmt, int) bool) bool {
	return walkSetSelectsWithTable(expr, false, depth, fn)
}

// walkSetSelectsWithTable visits every SelectStmt in expr, optionally including
// SetTableExpr leaves, until fn returns false.
func walkSetSelectsWithTable(expr *sqlast.SetExpr, includeTable bool, depth int, fn func(*sqlast.SelectStmt, int) bool) bool {
	if expr == nil {
		return true
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr:
		return fn(expr.Select, depth+1)
	case sqlast.SetTableExpr:
		if !includeTable {
			return true
		}
		return fn(expr.Select, depth+1)
	case sqlast.SetBinaryExpr:
		return walkSetSelectsWithTable(expr.Left, includeTable, depth+1, fn) &&
			walkSetSelectsWithTable(expr.Right, includeTable, depth+1, fn)
	case sqlast.SetGroupExpr:
		return walkSetSelectsWithTable(expr.Child, includeTable, depth+1, fn)
	default:
		return true
	}
}

func walkSelectPredicateSubqueries(tree *sqlast.SelectStmt, depth int, fn func(*sqlast.SelectStmt, int) bool) bool {
	if tree == nil {
		return true
	}
	return walkExprSubqueries(tree.Where, depth, fn) &&
		walkExprSubqueries(tree.Having, depth, fn)
}

// walkExprSubqueries visits every Subquery in expr until fn returns false.
func walkExprSubqueries(expr *sqlast.Expr, depth int, fn func(*sqlast.SelectStmt, int) bool) bool {
	if expr == nil {
		return true
	}
	if expr.Subquery != nil && !fn(expr.Subquery, depth+1) {
		return false
	}
	for _, child := range expr.Kids {
		if !walkExprSubqueries(child, depth+1, fn) {
			return false
		}
	}
	return true
}
