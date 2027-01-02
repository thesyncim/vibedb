package query

import (
	"fmt"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

type extAggColumnSpec struct {
	header        string
	agg           sqlast.AggKind
	distinct      bool
	separator     string
	inputCol      int  // >= 0 for group key or aggregate argument path
	filterCol     int  // >= 0 if FILTER (WHERE ...) is attached
	filterValue   bool // expected boolean for FILTER, including a lowered CASE
	isGroupKey    bool
	groupKeyIdx   int
	slot          int // SUM/AVG accumulator offset, or first output for a repeated key
	orderCols     []extAggOrderSpec
	subscript     int // 1-based PostgreSQL array subscript (0 = none)
	wholeRowCols  []int
	wholeRowNames bytemap.OrderedSlab
	argType       sqlast.SQLType // the argument path's static type
	sem           semanticOrder
}

type extAggOrderSpec struct {
	colIdx     int
	desc       bool
	nullsFirst bool
	sem        semanticOrder
}

type extAggStrNode struct {
	off    uint32
	length uint32
	next   uint32 // 1-based index into strNodes; 0 = end
	order  uint32 // the row's first key in orderKeys
}

type extAggElemNode struct {
	cell  Cell
	next  uint32 // 1-based index into elemNodes; 0 = end
	order uint32 // the row's first key in orderKeys
}

type havingColEntry struct {
	expr *sqlast.Expr
	col  int
	sem  semanticOrder
}

type statementExtAgg struct {
	input        *Statement
	grouped      bool
	groupCols    []int
	groupSem     []semanticOrder
	specs        []extAggColumnSpec
	visibleCount int
	numStride    int
	filters      []extAggBoolFilter
	extrema      []int // output columns whose winners borrow the input until detachment
	groupBytes   int64
	names        []string
	having       *sqlast.Expr
	havingCols   []havingColEntry
	orderBy      []extAggOrderSpec
	limit        *sqlast.Operand
	offset       *sqlast.Operand

	// Reusable per-statement execution workspaces, cleared between runs and
	// released by Statement.Release.
	frame         statementFrame
	inExec        Exec
	groupTable    extKeyTable
	distinctTable extKeyTable
	keyScratch    []byte
	valArena      []byte          // leased from the destination Workspace only during execution
	numbers       []noscanAggSlot // SUM/AVG only; all other state lives in finalCells
	overflow      []*numberAcc
	strArena      []byte
	strNodes      []extAggStrNode
	elemNodes     []extAggElemNode
	orderKeys     []Cell // the ORDER BY keys of every collected value
	sortScratch   []uint32
	finalCells    []Cell
	surviving     []int32
	// numeric, numBudget and numLease print SUM and AVG with PostgreSQL's
	// numeric scale under the execution's AggregateBytes.
	numeric   sqlScalarDecimal
	numBudget aggregateBudget
	numLease  aggregateLease
}

func (ext *statementExtAgg) release() {
	if ext == nil {
		return
	}
	if ext.input != nil {
		ext.input.Release()
		ext.input = nil
	}
	ext.inExec.Release()
	ext.groupTable.release()
	ext.distinctTable.release()
	ext.keyScratch = nil
	ext.valArena = nil
	ext.numbers = nil
	clear(ext.overflow)
	ext.overflow = nil
	ext.strArena = nil
	ext.strNodes = nil
	clear(ext.elemNodes)
	ext.elemNodes = nil
	clear(ext.orderKeys)
	ext.orderKeys = nil
	ext.sortScratch = nil
	clear(ext.finalCells)
	ext.finalCells = nil
	ext.surviving = nil
}

func exprHasExtendedAgg(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.AggDistinct || e.Agg > sqlast.AggMax {
		return true
	}
	for _, kid := range e.Kids {
		if exprHasExtendedAgg(kid) {
			return true
		}
	}
	return false
}

func hasExtendedAggregate(tree *sqlast.SelectStmt) bool {
	if tree == nil || tree.Set != nil {
		return false
	}
	if len(tree.GroupByScalarExprs()) > 0 {
		return true
	}
	if exprHasExtendedAgg(tree.Having) {
		return true
	}
	for i := range tree.Columns {
		c := &tree.Columns[i]
		if c.AggDistinct || c.AggFilter != nil || c.Agg > sqlast.AggMax || len(c.AggOrder) > 0 {
			return true
		}
		if _, _, ok := unwrapScalarExtendedAgg(c.Scalar); ok {
			return true
		}
	}
	return false
}

// unwrapScalarExtendedAgg recognizes a ScalarExpr wrapping an extended or
// ordered aggregate — specifically `agg(...)` or `(agg(... ORDER BY ...))[k]`
// with a constant positive integer subscript k.
func unwrapScalarExtendedAgg(expr *sqlast.ScalarExpr) (aggNode *sqlast.ScalarExpr, subscript int, ok bool) {
	if expr == nil {
		return nil, 0, false
	}
	if expr.Kind == sqlast.ScalarBinary && expr.Op == sqlast.ScalarSubscript &&
		expr.Left != nil && expr.Left.Kind == sqlast.ScalarAggregate &&
		expr.Right != nil && expr.Right.Kind == sqlast.ScalarLiteral &&
		expr.Right.Value.Kind == sqlast.OperandNumber {
		idx, err := strconv.Atoi(expr.Right.Value.Text)
		if err == nil && idx >= 1 {
			return expr.Left, idx, true
		}
	}
	if expr.Kind == sqlast.ScalarAggregate &&
		(expr.Agg > sqlast.AggMax || expr.TypedConstant || len(expr.Whens) > 0) {
		return expr, 0, true
	}
	return nil, 0, false
}

func decodeScalarAggOrderWhens(whens []sqlast.ScalarWhen) []sqlast.WindowOrderTerm {
	if len(whens) == 0 {
		return nil
	}
	out := make([]sqlast.WindowOrderTerm, 0, len(whens))
	for _, w := range whens {
		term := sqlast.WindowOrderTerm{Pos: w.Pos}
		if w.Match != nil {
			if w.Match.Kind == sqlast.ScalarPath && w.Match.Path != nil {
				term.Path = w.Match.Path
			} else {
				term.Scalar = w.Match
			}
		}
		if w.Result != nil && w.Result.Kind == sqlast.ScalarLiteral {
			switch w.Result.Value.Text {
			case "D":
				term.Desc = true
			case "DF":
				term.Desc = true
				term.Nulls = sqlast.WindowNullsFirst
			case "DL":
				term.Desc = true
				term.Nulls = sqlast.WindowNullsLast
			case "AF":
				term.Nulls = sqlast.WindowNullsFirst
			case "AL":
				term.Nulls = sqlast.WindowNullsLast
			}
		}
		out = append(out, term)
	}
	return out
}

func relationOutputNames(ref *sqlast.TableRef) []string {
	if ref == nil || ref.Query == nil {
		return nil
	}
	q := ref.Query
	if q.Set != nil && len(q.Set.Outputs) > 0 {
		names := make([]string, len(q.Set.Outputs))
		for i, o := range q.Set.Outputs {
			names[i] = o.Name
		}
		return names
	}
	if len(q.Columns) == 0 {
		return nil
	}
	names := make([]string, 0, len(q.Columns))
	for i := range q.Columns {
		c := &q.Columns[i]
		if c.Alias != "" {
			names = append(names, c.Alias)
		} else if c.Path != nil && len(c.Path.Segments) > 0 {
			names = append(names, c.Path.Segments[len(c.Path.Segments)-1].Key)
		} else {
			return nil
		}
	}
	return names
}

func extAggNullsFirst(desc bool, nulls sqlast.WindowNullOrder) bool {
	if nulls == sqlast.WindowNullsFirst || nulls == sqlast.WindowNullsLast {
		return nulls == sqlast.WindowNullsFirst
	}
	return desc
}

// extAggInputs builds the single projection consumed by all group keys,
// aggregate arguments, ordering terms and HAVING dependencies.
type extAggInputs struct {
	sqlast.SelectStmt
	sharePaths    bool
	directFilters bool
}

func sameBoundPath(p, q *sqlast.PathExpr) bool {
	return p != nil && q != nil && p.Type == q.Type && p.JSONStep == q.JSONStep && sameWindowPath(p, q)
}

func (in *extAggInputs) add(col sqlast.ResultColumn) int {
	// Only plain bound paths are interchangeable. Correlation sidecars
	// identify particular AST occurrences, and scalar calls can be volatile.
	if p := col.Path; in.sharePaths && p != nil && col.Scalar == nil && len(p.Segments) > 0 {
		for i := range in.Columns {
			prev := &in.Columns[i]
			q := prev.Path
			if prev.Scalar == nil && sameBoundPath(p, q) {
				return i
			}
		}
	}
	idx := len(in.Columns)
	in.Columns = append(in.Columns, col)
	return idx
}

func extAggColumnHeader(col *sqlast.ResultColumn, idx int) string {
	if col.Alias != "" {
		return col.Alias
	}
	if col.Agg == sqlast.AggNone && col.Path != nil {
		return string(col.Path.AppendSpec(nil))
	}
	if col.Agg == sqlast.AggNone && col.Scalar != nil {
		return fmt.Sprintf("col_%d", idx+1)
	}
	if col.Agg == sqlast.AggCount && col.Path == nil {
		return "count(*)"
	}
	if col.Path != nil {
		return aggName(col.Agg) + "(" + string(col.Path.AppendSpec(nil)) + ")"
	}
	return aggName(col.Agg)
}

func tryBuildExtAggWholeRowJSON(
	tree *sqlast.SelectStmt,
	inputTree *extAggInputs,
	aggPath *sqlast.PathExpr,
	spec *extAggColumnSpec,
) bool {
	if spec.agg != sqlast.AggJsonAgg || aggPath == nil || len(aggPath.Segments) != 1 ||
		aggPath.Source < 0 || aggPath.Source >= len(tree.From) {
		return false
	}
	ref := &tree.From[aggPath.Source]
	if ref.Kind == sqlast.RelationTable || !strings.EqualFold(aggPath.Segments[0].Key, ref.Alias) {
		return false
	}
	outNames := relationOutputNames(ref)
	if len(outNames) == 0 {
		return false
	}
	for _, nm := range outNames {
		if strings.EqualFold(nm, ref.Alias) {
			return false
		}
	}
	spec.wholeRowCols = make([]int, len(outNames))
	spec.wholeRowNames.Reset()
	for k, nm := range outNames {
		spec.wholeRowNames.Append(byteview.Bytes(nm))
		spec.wholeRowCols[k] = inputTree.add(sqlast.ResultColumn{
			Path: &sqlast.PathExpr{Source: aggPath.Source, Segments: []sqlast.Segment{{Key: nm}}, Pos: aggPath.Pos},
			Pos:  aggPath.Pos,
		})
	}
	return true
}

func appendExtAggOrderCols(
	inputTree *extAggInputs,
	aggOrder []sqlast.WindowOrderTerm,
	spec *extAggColumnSpec,
) {
	for _, oterm := range aggOrder {
		if oterm.Scalar == nil && oterm.Path == nil {
			continue
		}
		oColIdx := inputTree.add(sqlast.ResultColumn{Scalar: oterm.Scalar, Path: oterm.Path, Pos: oterm.Pos})
		var sem semanticOrder
		if oterm.Scalar != nil {
			sem = semanticOrderOf(sqlast.ScalarType(oterm.Scalar))
		} else if oterm.Path != nil {
			sem = semanticOrderOf(oterm.Path.Type)
		}
		spec.orderCols = append(spec.orderCols, extAggOrderSpec{
			colIdx: oColIdx, desc: oterm.Desc, nullsFirst: extAggNullsFirst(oterm.Desc, oterm.Nulls), sem: sem,
		})
	}
}

type extAggBoolFilter struct {
	col int
	pos int
}

// A projection of plain paths with simple boolean FILTERs needs no CASE
// result columns. Keep complex expressions together on the scalar evaluator
// so validation, volatility and error order stay intact.
func directAggFilters(tree *sqlast.SelectStmt) bool {
	if len(tree.GroupByScalarExprs()) != 0 {
		return false
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Scalar != nil || len(col.AggOrder) != 0 {
			return false
		}
		f := col.AggFilter
		if f == nil {
			continue
		}
		if f.Kind != sqlast.ExprCompare || f.Op != sqlast.OpEq && f.Op != sqlast.OpNe ||
			f.Negated || f.RightPath != nil || f.Subquery != nil || f.Value.Kind != sqlast.OperandBool ||
			f.Path == nil || len(f.Path.Segments) != 1 || f.Path.JSONStep ||
			f.Path.Type != sqlast.SQLTypeUnknown && f.Path.Type != sqlast.SQLTypeBool {
			return false
		}
	}
	return true
}

func appendExtAggFilterCol(inputTree *extAggInputs, col *sqlast.ResultColumn) int {
	caseExpr := &sqlast.ScalarExpr{
		Kind: sqlast.ScalarCase,
		Whens: []sqlast.ScalarWhen{{
			Predicate: col.AggFilter,
			Result:    &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}, Pos: col.Pos},
			Pos:       col.Pos,
		}},
		Else: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool}, Pos: col.Pos},
		Pos:  col.Pos,
	}
	return inputTree.add(sqlast.ResultColumn{Scalar: caseExpr, Pos: col.Pos})
}

func (ext *statementExtAgg) buildOutputSpec(
	tree *sqlast.SelectStmt,
	inputTree *extAggInputs,
	col *sqlast.ResultColumn,
	idx int,
	groupByScalars []*sqlast.ScalarExpr,
	scalarGroupBase int,
) extAggColumnSpec {
	header := extAggColumnHeader(col, idx)
	ext.names = append(ext.names, header)
	spec := extAggColumnSpec{
		header: header, agg: col.Agg, distinct: col.AggDistinct,
		separator: col.AggSeparator, inputCol: -1, filterCol: -1,
	}
	aggOrder, aggPath := col.AggOrder, col.Path
	if col.Agg == sqlast.AggNone {
		if aggNode, subIdx, isScalarAgg := unwrapScalarExtendedAgg(col.Scalar); isScalarAgg {
			spec.agg, spec.distinct, spec.subscript = aggNode.Agg, aggNode.TypedConstant, subIdx
			if aggNode.Value.Kind == sqlast.OperandString {
				spec.separator = aggNode.Value.Text
			}
			aggPath, aggOrder = aggNode.Path, decodeScalarAggOrderWhens(aggNode.Whens)
		}
	}
	if spec.agg != sqlast.AggNone {
		if !tryBuildExtAggWholeRowJSON(tree, inputTree, aggPath, &spec) && aggPath != nil {
			spec.argType = aggPath.Type
			if spec.agg == sqlast.AggMin || spec.agg == sqlast.AggMax {
				spec.sem = semanticOrderOf(aggPath.Type)
			}
			spec.inputCol = inputTree.add(sqlast.ResultColumn{Path: aggPath, Pos: col.Pos})
		}
		appendExtAggOrderCols(inputTree, aggOrder, &spec)
		if f := col.AggFilter; f != nil {
			if inputTree.directFilters {
				spec.filterCol = inputTree.add(sqlast.ResultColumn{Path: f.Path, Pos: f.Pos})
				spec.filterValue = f.Value.Bool != (f.Op == sqlast.OpNe)
				ext.filters = append(ext.filters, extAggBoolFilter{spec.filterCol, f.Pos})
			} else {
				spec.filterCol = appendExtAggFilterCol(inputTree, col)
				spec.filterValue = true
			}
		}
		return spec
	}
	spec.isGroupKey, spec.groupKeyIdx = true, -1
	if col.Scalar != nil {
		spec.sem = semanticOrderOf(sqlast.ScalarType(col.Scalar))
	} else if col.Path != nil {
		spec.sem = semanticOrderOf(col.Path.Type)
	}
	switch {
	case col.Scalar != nil:
		for gi, gscalar := range groupByScalars {
			if sqlast.SameScalarExpr(col.Scalar, gscalar) {
				spec.groupKeyIdx, spec.inputCol = scalarGroupBase+gi, ext.groupCols[scalarGroupBase+gi]
				break
			}
		}
	case col.Path != nil:
		for gi, gpath := range tree.GroupBy {
			if sameBoundPath(col.Path, gpath) {
				spec.groupKeyIdx, spec.inputCol = gi, ext.groupCols[gi]
				break
			}
		}
	}
	if spec.inputCol < 0 && (col.Scalar != nil || col.Path != nil) {
		spec.inputCol = inputTree.add(sqlast.ResultColumn{Scalar: col.Scalar, Path: col.Path, Pos: col.Pos})
	}
	return spec
}

func (ext *statementExtAgg) collectHavingCols(
	tree *sqlast.SelectStmt,
	inputTree *extAggInputs,
	e *sqlast.Expr,
) {
	if e == nil {
		return
	}
	switch e.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range e.Kids {
			ext.collectHavingCols(tree, inputTree, kid)
		}
		return
	}
	if e.Column >= 0 && e.Column < len(ext.specs) &&
		(!e.AggDistinct || ext.specs[e.Column].distinct) {
		ext.havingCols = append(ext.havingCols, havingColEntry{expr: e, col: e.Column, sem: ext.specs[e.Column].sem})
		return
	}
	if e.Agg != sqlast.AggNone {
		inputCol := -1
		var sem semanticOrder
		var argType sqlast.SQLType
		if e.Path != nil {
			argType = e.Path.Type
			inputCol = inputTree.add(sqlast.ResultColumn{Path: e.Path, Pos: e.Pos})
			if e.Agg == sqlast.AggMin || e.Agg == sqlast.AggMax {
				sem = semanticOrderOf(e.Path.Type)
			}
		}
		idx := len(ext.specs)
		ext.specs = append(ext.specs, extAggColumnSpec{
			agg: e.Agg, distinct: e.AggDistinct, inputCol: inputCol, filterCol: -1, sem: sem, argType: argType,
		})
		ext.havingCols = append(ext.havingCols, havingColEntry{expr: e, col: idx, sem: sem})
		return
	}
	if e.Path != nil {
		for gIdx, gpath := range tree.GroupBy {
			if sameBoundPath(e.Path, gpath) {
				sem := semanticOrderOf(e.Path.Type)
				idx := len(ext.specs)
				ext.specs = append(ext.specs, extAggColumnSpec{
					isGroupKey: true, groupKeyIdx: gIdx, inputCol: -1, filterCol: -1, sem: sem,
				})
				ext.havingCols = append(ext.havingCols, havingColEntry{expr: e, col: idx, sem: sem})
				return
			}
		}
	}
}

func resolveExtAggOrderBy(src string, tree *sqlast.SelectStmt) ([]extAggOrderSpec, error) {
	out := make([]extAggOrderSpec, 0, len(tree.OrderBy))
	for i := range tree.OrderBy {
		term := &tree.OrderBy[i]
		colIdx := extAggOrderColumn(tree.Columns, term)
		if colIdx < 0 {
			pos := term.Pos
			if term.Scalar != nil {
				pos = term.Scalar.Pos
			} else if term.Path != nil {
				pos = term.Path.Pos
			}
			return nil, sqlast.NewFeatureNotSupportedError(src, pos,
				"ORDER BY in a query grouped by computed expressions must name a SELECT-list output")
		}
		var sem semanticOrder
		col := &tree.Columns[colIdx]
		if col.Agg == sqlast.AggNone {
			if col.Scalar != nil {
				sem = semanticOrderOf(sqlast.ScalarType(col.Scalar))
			} else if col.Path != nil {
				sem = semanticOrderOf(col.Path.Type)
			}
		} else if (col.Agg == sqlast.AggMin || col.Agg == sqlast.AggMax) && col.Path != nil {
			sem = semanticOrderOf(col.Path.Type)
		}
		out = append(out, extAggOrderSpec{
			colIdx:     colIdx,
			desc:       term.Desc,
			nullsFirst: extAggNullsFirst(term.Desc, term.Nulls),
			sem:        sem,
		})
	}
	return out, nil
}

func prepareExtendedAggregateStatement(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	ctes *statementCTEs,
	argBase int,
	correlation *lateralPrepareFrame,
	parameterTypes []ParameterType,
	tableColumns *tableBatchColumnIndex,
) (*Statement, error) {
	groupByScalars := tree.GroupByScalarExprs()
	authored, visible := tree, len(tree.Columns)
	tree = withHiddenExtAggOrderColumns(tree)
	inputTree := extAggInputs{SelectStmt: *tree, sharePaths: tree.Correlation == nil && correlation == nil}
	inputTree.directFilters = inputTree.sharePaths && directAggFilters(tree)
	inputTree.GroupBy = nil
	inputTree.Extensions = nil
	inputTree.Having = nil
	inputTree.OrderBy = nil
	inputTree.Limit = nil
	inputTree.Offset = nil
	inputTree.Distinct = false
	inputTree.Columns = nil

	ext := &statementExtAgg{
		grouped: len(tree.GroupBy) > 0 || len(groupByScalars) > 0,
		having:  tree.Having,
		limit:   tree.Limit,
		offset:  tree.Offset,
	}

	for _, gpath := range tree.GroupBy {
		ext.groupCols = append(ext.groupCols, inputTree.add(sqlast.ResultColumn{Path: gpath, Pos: gpath.Pos}))
		ext.groupSem = append(ext.groupSem, semanticOrderOf(gpath.Type))
	}
	scalarGroupBase := len(tree.GroupBy)
	for _, gscalar := range groupByScalars {
		ext.groupCols = append(ext.groupCols, inputTree.add(sqlast.ResultColumn{Scalar: gscalar, Pos: gscalar.Pos}))
		ext.groupSem = append(ext.groupSem, semanticOrderOf(sqlast.ScalarType(gscalar)))
	}

	for i := range tree.Columns {
		spec := ext.buildOutputSpec(tree, &inputTree, &tree.Columns[i], i, groupByScalars, scalarGroupBase)
		ext.specs = append(ext.specs, spec)
	}
	ext.visibleCount = visible

	if ext.having != nil {
		ext.havingCols = ext.havingCols[:0]
		ext.collectHavingCols(tree, &inputTree, ext.having)
	}

	ext.planGroupState()
	orderBy, err := resolveExtAggOrderBy(src, tree)
	if err != nil {
		return nil, err
	}
	ext.orderBy = orderBy

	inputStmt, err := prepareTreeInCorrelationContext(
		src, &inputTree.SelectStmt, subqueryLimit, ctes, argBase, correlation, parameterTypes,
		unknownOutputPrepareMode{tableColumns: tableColumns},
	)
	if err != nil {
		return nil, err
	}
	ext.input = inputStmt

	return &Statement{
		text:            src,
		tree:            authored,
		params:          tree.Params,
		paramBase:       argBase,
		names:           ext.names,
		outputs:         visible,
		requiresCatalog: inputStmt.RequiresCatalog(),
		correlation:     inputStmt.correlation,
		extAgg:          ext,
	}, nil
}

// sameAggregateOutput reports whether a plain aggregate sort key (no FILTER,
// separator, or inner ORDER BY) computes the same value as an aggregate
// output column.
func sameAggregateOutput(col *sqlast.ResultColumn, key *sqlast.ScalarExpr) bool {
	if key.Kind != sqlast.ScalarAggregate || len(key.Whens) != 0 || key.Value.Text != "" ||
		col.Agg != key.Agg || col.Scalar != nil || col.Window != nil ||
		col.AggDistinct != key.TypedConstant || col.AggFilter != nil ||
		col.AggSeparator != "" || len(col.AggOrder) != 0 {
		return false
	}
	if col.Path == nil || key.Path == nil {
		return col.Path == nil && key.Path == nil
	}
	return sameBoundPath(col.Path, key.Path)
}

// withHiddenExtAggOrderColumns appends a hidden output column for each ORDER
// BY term that names no SELECT-list output (a GROUP BY key or an aggregate),
// so the grouped rows sort by it; the statement exposes only the authored
// outputs. The authored tree is not modified.
func withHiddenExtAggOrderColumns(tree *sqlast.SelectStmt) *sqlast.SelectStmt {
	var out *sqlast.SelectStmt
	for i := range tree.OrderBy {
		term := &tree.OrderBy[i]
		if term.Output > 0 {
			continue
		}
		columns := tree.Columns
		if out != nil {
			columns = out.Columns
		}
		if extAggOrderColumn(columns, term) >= 0 {
			continue
		}
		var hidden sqlast.ResultColumn
		switch {
		case term.Path != nil:
			hidden = sqlast.ResultColumn{Path: term.Path, Pos: term.Path.Pos}
		case term.Scalar != nil && term.Scalar.Kind == sqlast.ScalarAggregate &&
			len(term.Scalar.Whens) == 0 && term.Scalar.Value.Text == "":
			hidden = sqlast.ResultColumn{
				Agg: term.Scalar.Agg, Path: term.Scalar.Path,
				AggDistinct: term.Scalar.TypedConstant, Pos: term.Scalar.Pos,
			}
		case term.Scalar != nil && term.Scalar.Kind == sqlast.ScalarPath && term.Scalar.Path != nil:
			hidden = sqlast.ResultColumn{Path: term.Scalar.Path, Pos: term.Scalar.Pos}
		case term.Scalar != nil:
			hidden = sqlast.ResultColumn{Scalar: term.Scalar, Pos: term.Scalar.Pos}
		default:
			continue
		}
		if out == nil {
			copied := *tree
			copied.Columns = append([]sqlast.ResultColumn(nil), tree.Columns...)
			out = &copied
		}
		out.Columns = append(out.Columns, hidden)
	}
	if out == nil {
		return tree
	}
	return out
}

// extAggOrderColumn answers the output column an ORDER BY term sorts by, or -1.
func extAggOrderColumn(columns []sqlast.ResultColumn, term *sqlast.OrderTerm) int {
	if term.Output > 0 && term.Output <= len(columns) {
		return term.Output - 1
	}
	if term.Path != nil {
		spec := term.Path.Spec()
		for i, col := range columns {
			if (col.Alias != "" && col.Alias == spec) ||
				(col.Agg == sqlast.AggNone && sameBoundPath(col.Path, term.Path)) {
				return i
			}
		}
		return -1
	}
	if term.Scalar != nil {
		for i := range columns {
			col := &columns[i]
			if col.Scalar != nil && sqlast.SameScalarExpr(col.Scalar, term.Scalar) ||
				sameAggregateOutput(col, term.Scalar) ||
				term.Scalar.Kind == sqlast.ScalarPath && term.Scalar.Path != nil &&
					col.Agg == sqlast.AggNone && col.Scalar == nil && sameBoundPath(col.Path, term.Scalar.Path) {
				return i
			}
		}
	}
	return -1
}
