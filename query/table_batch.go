package query

import (
	"bytes"
	"errors"
	"slices"
	"strconv"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// TableBatch is some rows of one table by column. Every column holds one cell
// per row, in the order in which the statement was prepared to read them.
//
// Table is the name of a FROM item as the prepared tree spells it, which need
// not be a stored table. A table's rows are read across its batches in slice
// order, so runs of [Statement.RunMultiOuterInto] that share match bits must be
// given the same batches of the tables that the bits number.
type TableBatch struct {
	Table   string
	Rows    int
	Columns [][]Cell
}

var errTableBatch = errors.New("query: a table batch does not match the prepared columns")

// A tableBatchColumnIndex is shared by every query in a single preparation.
// Small joins can borrow the names and column lists in one short slice. Use a
// hash table for larger catalogs to bound the cost of each reference.
type tableBatchColumnIndex struct {
	small  []tableBatchFields
	byName bytemap.Table[[]string]
}

type tableBatchFields struct {
	table string
	names []string
}

func (tc *tableBatchColumnIndex) lookup(name string) ([]string, bool) {
	if tc == nil {
		return nil, false
	}
	if tc.small == nil {
		return tc.byName.GetString(name)
	}
	for i := range tc.small {
		if tc.small[i].table == name {
			return tc.small[i].names, true
		}
	}
	return nil, false
}

func (tc *tableBatchColumnIndex) has(name string) bool {
	_, ok := tc.lookup(name)
	return ok
}

// PrepareTableBatchJoin is [PrepareParsedStatementWithParameterTypes] for a
// caller that holds the tables as columns. Each table name maps to the ordered
// list of top-level fields the statement reads. If all physical tables are
// present and the plan supports batches, [Statement.ReadsTableBatches] reports
// that the statement accepts [FromTableBatches]. Otherwise preparation follows
// the ordinary document path.
func PrepareTableBatchJoin(
	src string,
	tree *sqlast.SelectStmt,
	parameterTypes []ParameterType,
	columns map[string][]string,
) (*Statement, error) {
	if tree == nil || len(columns) == 0 {
		return PrepareParsedStatementWithParameterTypes(src, tree, parameterTypes)
	}
	tableCols := new(tableBatchColumnIndex)
	const linearLimit = 8
	if len(columns) <= linearLimit {
		tableCols.small = make([]tableBatchFields, 0, len(columns))
		for table, names := range columns {
			tableCols.small = append(tableCols.small, tableBatchFields{table, names})
		}
	} else {
		tableCols.byName.Reserve(len(columns))
		for table, names := range columns {
			tableCols.byName.PutString(table, names)
		}
	}
	if !canUseTableBatches(tree, tableCols) {
		return PrepareParsedStatementWithParameterTypes(src, tree, parameterTypes)
	}
	if err := checkParameterTypes(tree, parameterTypes); err != nil {
		return nil, err
	}
	s, err := prepareTreeInCorrelationContext(
		src, tree, 0, nil, 0, nil, parameterTypes,
		unknownOutputPrepareMode{tableColumns: tableCols},
	)
	if err != nil {
		return nil, err
	}
	if !s.tryBindTableBatches(tableCols, nil) {
		s.Release()
		return PrepareParsedStatementWithParameterTypes(src, tree, parameterTypes)
	}
	s.usesTableBatches = true
	return s, nil
}

// canUseTableBatches reports whether every physical table read anywhere in tree
// is present in columns and no unsupported feature requires document snapshots.
func canUseTableBatches(tree *sqlast.SelectStmt, columns *tableBatchColumnIndex) bool {
	if recursive, _ := RecursiveSQLStatementRequired(tree); recursive {
		return false
	}
	ok := true
	_ = sqlast.WalkSelectStatements(tree, func(sub *sqlast.SelectStmt) error {
		if !ok || sub == nil {
			return nil
		}
		if sub.Correlation != nil {
			ok = false
			return nil
		}
		for i := range sub.From {
			ref := &sub.From[i]
			if ref.Kind == sqlast.RelationTable && (ref.Lateral != nil || !columns.has(ref.Name)) {
				ok = false
				return nil
			}
		}
		if sub.Set != nil && !setExprTableBatchesOK(sub.Set.Root, columns) {
			ok = false
			return nil
		}
		_ = sqlast.EachExpr(sub, func(*sqlast.ScalarExpr) error { return nil }, func(e *sqlast.Expr) error {
			if e != nil && e.Kind == sqlast.ExprMatch {
				ok = false
			}
			return nil
		})
		return nil
	})
	return ok
}

func setExprTableBatchesOK(expr *sqlast.SetExpr, columns *tableBatchColumnIndex) bool {
	if expr == nil {
		return true
	}
	switch expr.Kind {
	case sqlast.SetTableExpr:
		if expr.Table != nil && expr.Table.Ref.Kind == sqlast.RelationTable {
			return columns.has(expr.Table.Ref.Name)
		}
		return true
	case sqlast.SetBinaryExpr:
		return setExprTableBatchesOK(expr.Left, columns) && setExprTableBatchesOK(expr.Right, columns)
	case sqlast.SetGroupExpr:
		return setExprTableBatchesOK(expr.Child, columns)
	default:
		return true
	}
}

// singleTableBatch lets a single-table scalar statement read its dependency
// columns directly from [FromTableBatches] without building a store.Segment.
type singleTableBatch struct {
	table   string
	columns []int // s.q output column c -> batch column index (-1 for cardinality/semantic-only)
	headers []string
	limit   int // -1 for no limit
}

// tableBatchPath maps one plan path to a received batch column and optional
// nested JSON pointer suffix.
type tableBatchPath struct {
	col    int
	suffix vibejson.CompiledPointer // empty for top-level fields
	raw    bool                     // true when predicate reads cell.raw
}

// tableBatchPlan lets a single-table query plan run directly over
// [FromTableBatches] without rebuilding JSON documents or a store.Segment.
type tableBatchPlan struct {
	table      string
	names      []string
	valuePaths []tableBatchPath // precomputed when params == 0
	numPaths   []tableBatchPath
}

// tryBindTableBatches binds each physical read and rejects the whole plan if
// any read still needs documents. A CTE can be reached through multiple paths.
func (s *Statement) tryBindTableBatches(columns *tableBatchColumnIndex, seen *[]*Statement) bool {
	if s == nil {
		return true
	}
	if seen != nil {
		if slices.Contains(*seen, s) {
			return true
		}
		*seen = append(*seen, s)
	}
	if s.distinctOn != nil {
		return s.distinctOn.input.tryBindTableBatches(columns, seen)
	}
	if s.extAgg != nil {
		return s.extAgg.input.tryBindTableBatches(columns, seen)
	}
	if s.nested != nil {
		if len(s.nested.decorrelated) != 0 {
			return false
		}
		if s.nested.window != nil {
			return s.nested.window.input.tryBindTableBatches(columns, seen)
		}
		if s.nested.ctes != nil && s.nested.ownsCTEs {
			if seen == nil {
				var seenStack [8]*Statement
				buf := append(seenStack[:0], s)
				seen = &buf
			}
			for _, def := range s.nested.ctes.defs {
				if def != nil && !def.stmt.tryBindTableBatches(columns, seen) {
					return false
				}
			}
		}
		for i := range s.nested.subqueries {
			if !s.nested.subqueries[i].stmt.tryBindTableBatches(columns, seen) {
				return false
			}
		}
		if s.nested.scalar != nil && s.nested.scalar.subqueries != nil {
			for i := range s.nested.scalar.subqueries.entries {
				if !s.nested.scalar.subqueries.entries[i].stmt.tryBindTableBatches(columns, seen) {
					return false
				}
			}
		}
		if s.nested.set != nil {
			for i := range s.nested.set.leaves {
				if !s.nested.set.leaves[i].stmt.tryBindTableBatches(columns, seen) {
					return false
				}
			}
			return true
		}
		if s.nested.relationJoin != nil {
			for i := range s.nested.relationJoin.operands {
				op := &s.nested.relationJoin.operands[i]
				if op.physical && !op.batched {
					return false
				}
				if !op.stmt.tryBindTableBatches(columns, seen) {
					return false
				}
			}
			return true
		}
		if s.nested.derived != nil {
			return s.nested.derived.stmt.tryBindTableBatches(columns, seen)
		}
		if s.nested.cte != nil {
			return s.nested.cte.def.stmt.tryBindTableBatches(columns, seen)
		}
	}
	if s.tree == nil || len(s.tree.From) == 0 {
		return true
	}
	tree := s.tree
	if tree.Set != nil || tree.Correlation != nil || len(tree.From) != 1 {
		return false
	}
	ref := &tree.From[0]
	if ref.Kind != sqlast.RelationTable || ref.Lateral != nil {
		return false
	}
	names, ok := columns.lookup(ref.Name)
	if !ok {
		return false
	}
	if batch := s.compileScalarTableBatch(ref.Name, names); batch != nil {
		s.nested.tableBatch = batch
		return true
	}
	s.tablePlan = compileSingleTableBatchPlan(s, tree, ref.Name, names)
	return s.tablePlan != nil
}

// A scalar projection over top-level fields only needs a column permutation.
func (s *Statement) compileScalarTableBatch(table string, names []string) *singleTableBatch {
	if s.nested == nil || len(s.nested.subqueries) != 0 {
		return nil
	}
	scalar := s.nested.scalar
	if scalar == nil || scalar.hasAggregate || scalar.tinTopKPlan != nil ||
		(scalar.subqueries != nil && len(scalar.subqueries.entries) != 0) {
		return nil
	}
	q := &s.q
	if q.hasWhere || len(q.joins) != 0 || len(q.marks) != 0 || q.correlationSlots != 0 ||
		len(q.groupBy) != 0 || len(q.orderBy) != 0 {
		return nil
	}
	columns := make([]int, len(q.columns))
	headers := make([]string, len(q.columns))
	for i := range q.columns {
		col := &q.columns[i]
		if col.agg != aggNone {
			return nil
		}
		headers[i] = col.header
		if col.cardinalityOnly || col.semanticOnly {
			columns[i] = -1
			continue
		}
		path, err := compilePath(col.spec)
		if err != nil || !path.topLevel {
			return nil
		}
		columns[i] = slices.Index(names, path.name)
		if columns[i] < 0 {
			return nil
		}
	}
	limit := -1
	if q.hasLimit {
		limit = q.limit
	}
	return &singleTableBatch{table: table, columns: columns, headers: headers, limit: limit}
}

func compileSingleTableBatchPlan(s *Statement, tree *sqlast.SelectStmt, table string, names []string) *tableBatchPlan {
	if s.params == 0 {
		p, err := s.q.compiled()
		if err != nil {
			return nil
		}
		valuePaths, numPaths, ok := resolveTableBatchPaths(p, names, nil, nil, s.subqueryLimit == 1)
		if !ok {
			return nil
		}
		return &tableBatchPlan{
			table:      table,
			names:      names,
			valuePaths: valuePaths,
			numPaths:   numPaths,
		}
	}
	if !allSingleTableBatchPaths(tree, names) {
		return nil
	}
	return &tableBatchPlan{
		table: table,
		names: names,
	}
}

func allSingleTableBatchPaths(tree *sqlast.SelectStmt, names []string) bool {
	ok := true
	check := func(p *sqlast.PathExpr) {
		if !ok || p == nil {
			return
		}
		if p.Source != 0 || p.MergedUsing != 0 || len(p.Segments) < 1 || p.Segments[0].IsIndex {
			ok = false
			return
		}
		if !slices.Contains(names, p.Segments[0].Key) {
			ok = false
		}
	}
	checkScalar := func(e *sqlast.ScalarExpr) error {
		if e != nil && e.Path != nil {
			check(e.Path)
		}
		return nil
	}
	checkPred := func(e *sqlast.Expr) error {
		if e != nil {
			if e.Kind == sqlast.ExprMatch {
				ok = false
				return nil
			}
			if e.Path != nil {
				check(e.Path)
			}
			if e.RightPath != nil {
				check(e.RightPath)
			}
		}
		return nil
	}
	_ = sqlast.EachExpr(tree, checkScalar, checkPred)
	for i := range tree.Columns {
		check(tree.Columns[i].Path)
	}
	for i := range tree.GroupBy {
		check(tree.GroupBy[i])
	}
	for i := range tree.OrderBy {
		check(tree.OrderBy[i].Path)
	}
	for _, expr := range tree.DistinctOnExprs() {
		if expr != nil && expr.Path != nil {
			check(expr.Path)
		}
	}
	return ok
}

func resolveTableBatchPath(cp *compiledPath, names []string, needRaw, allowEmptyRoot bool) (tableBatchPath, bool) {
	if cp.join != joinPathOuter {
		return tableBatchPath{}, false
	}
	if cp.topLevel {
		idx := slices.Index(names, cp.name)
		if idx < 0 {
			return tableBatchPath{}, false
		}
		return tableBatchPath{col: idx, raw: needRaw}, true
	}
	tokens := cp.pointer.Tokens
	if len(tokens) == 0 {
		if allowEmptyRoot && cp.spec == "" {
			return tableBatchPath{col: -1}, true
		}
		return tableBatchPath{}, false
	}
	idx := slices.Index(names, tokens[0].Text)
	if idx < 0 {
		return tableBatchPath{}, false
	}
	var suffix vibejson.CompiledPointer
	if len(tokens) > 1 {
		suffix = vibejson.CompiledPointer{Tokens: tokens[1:]}
	}
	return tableBatchPath{col: idx, suffix: suffix, raw: needRaw}, true
}

func resolveTableBatchPaths(
	p *plan,
	names []string,
	valBuf, numBuf []tableBatchPath,
	allowEmptyRoot bool,
) (valuePaths, numPaths []tableBatchPath, ok bool) {
	if len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.requiresSQLDomainScan() {
		return nil, nil, false
	}
	if len(p.valuePaths) <= cap(valBuf) {
		valuePaths = valBuf[:len(p.valuePaths)]
	} else {
		valuePaths = make([]tableBatchPath, len(p.valuePaths))
	}
	for i := range p.valuePaths {
		bp, valid := resolveTableBatchPath(&p.valuePaths[i], names, predicateNeedsRaw(p.where, i), allowEmptyRoot)
		if !valid {
			return nil, nil, false
		}
		valuePaths[i] = bp
	}
	if len(p.numPaths) <= cap(numBuf) {
		numPaths = numBuf[:len(p.numPaths)]
	} else {
		numPaths = make([]tableBatchPath, len(p.numPaths))
	}
	for i := range p.numPaths {
		bp, valid := resolveTableBatchPath(&p.numPaths[i], names, false, false)
		if !valid {
			return nil, nil, false
		}
		numPaths[i] = bp
	}
	return valuePaths, numPaths, true
}

func (p *plan) runTableBatchesInto(dst *Result, batches []TableBatch, tb *tableBatchPlan, w *Workspace) error {
	if err := w.checkCanceled(); err != nil {
		return err
	}
	valuePaths, numPaths := tb.valuePaths, tb.numPaths
	if len(valuePaths) != len(p.valuePaths) || len(numPaths) != len(p.numPaths) {
		var valStack, numStack [16]tableBatchPath
		var ok bool
		valuePaths, numPaths, ok = resolveTableBatchPaths(p, tb.names, valStack[:0], numStack[:0], false)
		if !ok {
			return errTableBatch
		}
	}
	need := 0
	for i := range valuePaths {
		if valuePaths[i].col >= need {
			need = valuePaths[i].col + 1
		}
	}
	for i := range numPaths {
		if numPaths[i].col >= need {
			need = numPaths[i].col + 1
		}
	}
	rows := 0
	for i := range batches {
		b := &batches[i]
		if b.Table != tb.table {
			continue
		}
		if b.Rows < 0 || len(b.Columns) < need {
			return errTableBatch
		}
		for j := range valuePaths {
			if valuePaths[j].col >= 0 && len(b.Columns[valuePaths[j].col]) != b.Rows {
				return errTableBatch
			}
		}
		for j := range numPaths {
			if numPaths[j].col >= 0 && len(b.Columns[numPaths[j].col]) != b.Rows {
				return errTableBatch
			}
		}
		rows += b.Rows
	}
	if p.hasLimit && p.limit == 0 && !p.requiresSQLDomainScan() {
		return prepareResult(dst, p, 0)
	}
	if err := w.activeHeapWorkBudget().admitPlanner(p, rows, heapWorkSegment, false, 0); err != nil {
		return err
	}
	if err := w.activeHeapWorkBudget().admitRows(p, rows, heapWorkSegment, 1); err != nil {
		return err
	}
	w.candidateUsed = 0
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.groupKey = w.groupKey[:0]
	w.groupOrder = w.groupOrder[:0]
	w.interner.Reset()

	ctx := &w.ctx
	ctx.s = nil
	ctx.rows = rows
	ctx.values = resize(ctx.values, len(p.valuePaths))
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	w.raws = resize(w.raws, len(p.valuePaths))

	// Fill filter columns first so WHERE can run before late columns are converted.
	if err := fillTableBatchValueCols(ctx, w, batches, tb.table, p.filterCols, valuePaths, rows, &w.text, nil); err != nil {
		return err
	}
	var selected []int
	var err error
	if p.where != nil {
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return err
		}
		if len(selected) == 0 {
			return p.emit(dst, ctx, selected, w)
		}
	}
	if err := fillTableBatchValueCols(ctx, w, batches, tb.table, p.lateCols, valuePaths, rows, &w.lateText, selected); err != nil {
		return err
	}
	if err := fillTableBatchNumCols(ctx, w, batches, tb.table, valuePaths, numPaths, rows, &w.lateText, selected); err != nil {
		return err
	}
	if p.where == nil {
		if (p.singleRow || p.grouped) && !p.requiresSQLDomainScan() && len(p.joins) == 0 {
			if p.grouped {
				return p.runGroupedMode(dst, ctx, nil, true, w)
			}
			return p.runAggregateDenseInto(dst, ctx, w)
		}
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return err
		}
	}
	return p.emit(dst, ctx, selected, w)
}

func fillTableBatchValueCols(
	ctx *execCtx, w *Workspace, batches []TableBatch, table string,
	cols []int, valuePaths []tableBatchPath, rows int,
	text *[]byte,
	sel []int,
) error {
	if len(cols) == 0 {
		return nil
	}
	textNeed := 0
	for _, c := range cols {
		ctx.invalidateDenseCol(c)
		bp := &valuePaths[c]
		if bp.col < 0 {
			continue
		}
		if len(bp.suffix.Tokens) != 0 {
			raws := resize(w.raws[c], rows)
			if err := fillTableBatchNestedRaws(raws, batches, table, bp.col, bp.suffix, sel, w.cancel); err != nil {
				return err
			}
			w.raws[c] = raws
			escaped, err := tableBatchEscapedBytes(raws, sel, w.cancel)
			if err != nil {
				return err
			}
			textNeed += escaped
			continue
		}
		need, err := tableBatchTextNeed(batches, table, bp.col, bp.raw, w.cancel)
		if err != nil {
			return err
		}
		textNeed += need
	}
	if textNeed > 0 && cap(*text)-len(*text) < textNeed {
		*text = make([]byte, len(*text), growCap(cap(*text), len(*text)+textNeed))
	}
	for _, c := range cols {
		dst := resize(ctx.values[c], rows)
		bp := &valuePaths[c]
		if bp.col < 0 {
			clear(dst)
		} else if len(bp.suffix.Tokens) != 0 {
			raws := w.raws[c]
			if err := classifyTableBatchRaws(dst, raws, sel, text, w.cancel); err != nil {
				return err
			}
		} else {
			if err := fillTableBatchScalars(dst, batches, table, bp.col, bp.raw, text, w.cancel); err != nil {
				return err
			}
		}
		ctx.values[c] = dst
	}
	return nil
}

func fillTableBatchNumCols(
	ctx *execCtx, w *Workspace, batches []TableBatch, table string,
	valuePaths, numPaths []tableBatchPath, rows int,
	text *[]byte,
	sel []int,
) error {
	if len(numPaths) == 0 {
		return nil
	}
	var reuseStack [16]int
	var reuse []int
	if len(numPaths) <= len(reuseStack) {
		reuse = reuseStack[:len(numPaths)]
	} else {
		reuse = make([]int, len(numPaths))
	}
	textNeed := 0
	for i := range numPaths {
		bp := &numPaths[i]
		reuse[i] = -1
		if len(bp.suffix.Tokens) == 0 {
			for vc := range valuePaths {
				if len(valuePaths[vc].suffix.Tokens) == 0 && valuePaths[vc].col == bp.col && len(ctx.values[vc]) == rows {
					reuse[i] = vc
					break
				}
			}
		}
		if reuse[i] >= 0 {
			continue
		}
		if len(bp.suffix.Tokens) != 0 {
			raws := resize(w.numRaws, rows)
			if err := fillTableBatchNestedRaws(raws, batches, table, bp.col, bp.suffix, sel, w.cancel); err != nil {
				return err
			}
			w.numRaws = raws
			escaped, err := tableBatchEscapedBytes(raws, sel, w.cancel)
			if err != nil {
				return err
			}
			textNeed += escaped
			continue
		}
		need, err := tableBatchTextNeed(batches, table, bp.col, false, w.cancel)
		if err != nil {
			return err
		}
		textNeed += need
	}
	if textNeed > 0 && cap(*text)-len(*text) < textNeed {
		*text = make([]byte, len(*text), growCap(cap(*text), len(*text)+textNeed))
	}
	for i := range numPaths {
		ctx.nums[i].denseInt = false
		if vc := reuse[i]; vc >= 0 {
			ctx.nums[i].vals = ctx.values[vc]
			continue
		}
		bp := &numPaths[i]
		dst := resize(ctx.nums[i].vals, rows)
		if len(bp.suffix.Tokens) != 0 {
			raws := resize(w.numRaws, rows)
			if err := fillTableBatchNestedRaws(raws, batches, table, bp.col, bp.suffix, sel, w.cancel); err != nil {
				return err
			}
			w.numRaws = raws
			if err := classifyTableBatchRaws(dst, raws, sel, text, w.cancel); err != nil {
				return err
			}
		} else {
			if err := fillTableBatchScalars(dst, batches, table, bp.col, false, text, w.cancel); err != nil {
				return err
			}
		}
		ctx.nums[i].vals = dst
	}
	return nil
}

// A sparse gather leaves old values in unselected slots. Both the text
// budget and classification must visit only the rows filled for this run.
func tableBatchEscapedBytes(raws []vibejson.RawValue, selected []int, cancel *CancelFlag) (int, error) {
	if selected == nil {
		return escapedTextBytesCancelable(raws, cancel)
	}
	need := 0
	for _, row := range selected {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return 0, err
		}
		n, err := escapedTextBytesCancelable(raws[row:row+1], cancel)
		if err != nil {
			return 0, err
		}
		need += n
	}
	return need, nil
}

func classifyTableBatchRaws(dst []scalar, raws []vibejson.RawValue, selected []int, text *[]byte, cancel *CancelFlag) error {
	if selected != nil {
		for _, row := range selected {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return err
			}
			dst[row] = classifyRawInto(raws[row], text)
		}
		return nil
	}
	for row, raw := range raws {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return err
		}
		dst[row] = classifyRawInto(raw, text)
	}
	return nil
}

func fillTableBatchNestedRaws(
	dst []vibejson.RawValue,
	batches []TableBatch,
	table string,
	colIdx int,
	suffix vibejson.CompiledPointer,
	selected []int,
	cancel *CancelFlag,
) error {
	if selected != nil {
		off, si := 0, 0
		for i := range batches {
			b := &batches[i]
			if b.Table != table || b.Rows == 0 {
				continue
			}
			cells := b.Columns[colIdx]
			end := off + b.Rows
			for si < len(selected) && selected[si] < end {
				row := selected[si]
				si++
				if err := cancellationCheckpoint(cancel, row); err != nil {
					return err
				}
				raw, err := resolveNestedCellRaw(&cells[row-off], suffix)
				if err != nil {
					return err
				}
				dst[row] = raw
			}
			off = end
			if si >= len(selected) {
				break
			}
		}
		return nil
	}
	off := 0
	for i := range batches {
		b := &batches[i]
		if b.Table != table || b.Rows == 0 {
			continue
		}
		cells := b.Columns[colIdx]
		for r := range cells {
			if err := cancellationCheckpoint(cancel, off+r); err != nil {
				return err
			}
			raw, err := resolveNestedCellRaw(&cells[r], suffix)
			if err != nil {
				return err
			}
			dst[off+r] = raw
		}
		off += b.Rows
	}
	return nil
}

func resolveNestedCellRaw(c *Cell, suffix vibejson.CompiledPointer) (vibejson.RawValue, error) {
	switch {
	case c.kind == TypeNull && c.flag&cellMissing != 0:
		return vibejson.RawValue{}, nil
	case c.kind == TypeNull:
		return vibejson.RawValue{Src: nullBytes}, nil
	case c.raw == nil:
		return vibejson.RawValue{}, nil
	default:
		resolved, ok, err := suffix.GetRawTrusted(c.raw)
		if err != nil {
			return vibejson.RawValue{}, err
		}
		if !ok {
			return vibejson.RawValue{}, nil
		}
		return resolved, nil
	}
}

func tableBatchTextNeed(batches []TableBatch, table string, colIdx int, needRaw bool, cancel *CancelFlag) (int, error) {
	need := 0
	var scratch [32]byte
	for i := range batches {
		b := &batches[i]
		if b.Table != table || b.Rows == 0 {
			continue
		}
		cells := b.Columns[colIdx]
		for r := range cells {
			if err := cancellationCheckpoint(cancel, r); err != nil {
				return 0, err
			}
			c := &cells[r]
			if c.raw != nil {
				continue
			}
			switch c.kind {
			case TypeNumber:
				if c.flag&cellInteger != 0 {
					if needRaw {
						need += len(strconv.AppendInt(scratch[:0], int64(c.word), 10))
					}
					continue
				}
				need += encodedCellJSONBytes(*c)
			case TypeString:
				if needRaw {
					n, _, err := relationEncodedStringBytesCancelable(c.text, cancel)
					if err != nil {
						return 0, err
					}
					need += n
				}
			case TypeJSON:
				need += encodedCellJSONBytes(*c)
			}
		}
	}
	return need, nil
}

func fillTableBatchScalars(dst []scalar, batches []TableBatch, table string, colIdx int, needRaw bool, text *[]byte, cancel *CancelFlag) error {
	off := 0
	for i := range batches {
		b := &batches[i]
		if b.Table != table || b.Rows == 0 {
			continue
		}
		cells := b.Columns[colIdx]
		for r := range cells {
			if err := cancellationCheckpoint(cancel, off+r); err != nil {
				return err
			}
			dst[off+r] = cellToScalar(&cells[r], needRaw, text)
		}
		off += b.Rows
	}
	return nil
}

func cellToScalar(cell *Cell, needRaw bool, text *[]byte) scalar {
	switch cell.kind {
	case TypeNull:
		if cell.flag&cellMissing != 0 {
			return scalar{kind: kindNull}
		}
		if needRaw && cell.raw == nil {
			return scalar{kind: kindNull, raw: nullBytes}
		}
		return scalar{kind: kindNull, raw: cell.raw}
	case TypeBool:
		v := cell.flag&cellTrue != 0
		raw := cell.raw
		if needRaw && raw == nil {
			if v {
				raw = trueBytes
			} else {
				raw = falseBytes
			}
		}
		return scalar{kind: kindBool, bval: v, raw: raw}
	case TypeNumber:
		if cell.flag&cellInteger != 0 {
			iv := int64(cell.word)
			raw := cell.raw
			if needRaw && raw == nil {
				mark := len(*text)
				*text = strconv.AppendInt(*text, iv, 10)
				raw = (*text)[mark:len(*text):len(*text)]
			}
			return scalar{kind: kindNumber, isInt: true, ival: iv, num: raw, raw: raw}
		}
		raw := cell.raw
		if raw == nil {
			mark := len(*text)
			*text = cell.AppendJSON(*text)
			raw = (*text)[mark:len(*text):len(*text)]
		}
		s := scalar{kind: kindNumber, num: raw, raw: raw}
		if i, ok := parseExactInt64JSON(raw); ok {
			s.isInt, s.ival = true, i
		}
		return s
	case TypeString:
		raw := cell.raw
		if needRaw && raw == nil {
			mark := len(*text)
			*text = cell.AppendJSON(*text)
			raw = (*text)[mark:len(*text):len(*text)]
		}
		return scalar{kind: kindString, sval: cell.text, raw: raw}
	default:
		raw := cell.raw
		if raw == nil {
			mark := len(*text)
			*text = cell.AppendJSON(*text)
			raw = (*text)[mark:len(*text):len(*text)]
		}
		return scalar{kind: kindContainer, raw: raw}
	}
}

func (tb *singleTableBatch) fill(e *Exec, src Source, cancel *CancelFlag) error {
	if src.kind != sourceTableBatches {
		return errTableBatch
	}
	batches := *(*[]TableBatch)(src.payload)
	rows := 0
	need := 0
	for _, idx := range tb.columns {
		if idx >= need {
			need = idx + 1
		}
	}
	for i := range batches {
		b := &batches[i]
		if b.Table != tb.table {
			continue
		}
		if b.Rows < 0 || len(b.Columns) < need {
			return errTableBatch
		}
		for _, idx := range tb.columns {
			if idx >= 0 && len(b.Columns[idx]) != b.Rows {
				return errTableBatch
			}
		}
		rows += b.Rows
	}
	if tb.limit >= 0 && rows > tb.limit {
		rows = tb.limit
	}
	dst := &e.Result
	dst.beginResultBudget(e.Options.ResultRows, e.Options.ResultBytes)
	if err := dst.admitResultShape(len(tb.columns), rows); err != nil {
		return err
	}
	if cap(dst.Columns) < len(tb.columns) {
		dst.Columns = make([]ResultColumn, len(tb.columns))
	} else {
		for i := len(tb.columns); i < len(dst.Columns); i++ {
			cells := dst.Columns[i].Cells
			clear(cells)
			dst.Columns[i] = ResultColumn{Cells: cells[:0]}
		}
		dst.Columns = dst.Columns[:len(tb.columns)]
	}
	for c, idx := range tb.columns {
		dst.Columns[c].Header = tb.headers[c]
		cells := resize(dst.Columns[c].Cells, rows)
		if idx < 0 {
			clear(cells)
			dst.Columns[c].Cells = cells
			continue
		}
		off := 0
		for i := range batches {
			if off >= rows {
				break
			}
			b := &batches[i]
			if b.Table != tb.table || b.Rows == 0 {
				continue
			}
			if err := cancellationCheckpoint(cancel, off); err != nil {
				dst.abortResult()
				return err
			}
			take := min(b.Rows, rows-off)
			copy(cells[off:], b.Columns[idx][:take])
			off += take
		}
		dst.Columns[c].Cells = cells
	}
	dst.RowCount = rows
	return nil
}

// ReadsTableBatches reports whether s runs over [FromTableBatches].
func (s *Statement) ReadsTableBatches() bool {
	return s != nil && s.usesTableBatches
}

// FromTableBatches names tables held as columns. A table may have any number of
// batches, and one without a batch is empty. Execution borrows the cells: they
// must stay unchanged while the result is in use.
func FromTableBatches(batches []TableBatch) Source {
	return Source{kind: sourceTableBatches, payload: unsafe.Pointer(&batches)}
}

// loadBatches fills the operand's relation with its table's rows. Only a value
// without a spelling, such as an integer, is written to the relation's memory.
func (op *relationJoinOperand) loadBatches(src Source, frame *statementFrame, cancel *CancelFlag) error {
	const resource = "joined table"
	if src.kind != sourceTableBatches {
		return errTableBatch
	}
	batches := *(*[]TableBatch)(src.payload)
	rows := 0
	for i := range batches {
		b := &batches[i]
		if b.Table != op.ref.Name {
			continue
		}
		if b.Rows < 0 || len(b.Columns) < op.columns {
			return errTableBatch
		}
		for c := range op.columns {
			if len(b.Columns[c]) != b.Rows {
				return errTableBatch
			}
		}
		rows += b.Rows
	}
	spool, charge := &op.spool, int64(0)
	err := reserveSpoolBytes(frame, resource, &charge, relationSpoolRetainedBytes(rows, op.columns, 0))
	if err == nil {
		err = spool.beginGrow(rows, op.columns)
	}
	for c := 0; c < op.columns && err == nil; c++ {
		out := spool.columns[c].cells
		for i := range batches {
			if batches[i].Table != op.ref.Name {
				continue
			}
			cells := batches[i].Columns[c]
			if err = spool.borrowCells(out[:len(cells)], cells, frame, cancel, resource, &charge); err != nil {
				break
			}
			out = out[len(cells):]
		}
	}
	if err != nil {
		spool.reset()
		frame.intermediate.release(charge)
		return err
	}
	spool.rows, spool.plannedData = rows, spool.dataLen
	op.active, op.bound = charge, spool
	return nil
}

// borrowCells is ownCellGrow for a column whose spellings outlive the spool.
func (s *relationSpool) borrowCells(
	dst []spoolCell, cells []Cell, frame *statementFrame, cancel *CancelFlag, resource string, charge *int64,
) error {
	for i := range cells {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return err
		}
		cell := &cells[i]
		switch {
		case cell.raw == nil, cell.kind == TypeString && !cellTextAliasesRaw(*cell):
			value, err := s.ownCellGrow(*cell, cancel, frame, resource, charge)
			if err != nil {
				return err
			}
			dst[i] = value
		case cell.kind == TypeNull:
			// Pack NULL/missing inline into the pointer-free spoolCell with
			// zero slab bytes and zero extScalars GC pointers.
			if cell.flag&cellMissing != 0 {
				dst[i] = spoolMissingCell()
			} else if bytes.Equal(cell.raw, nullBytes) {
				dst[i] = spoolNullBytesCell()
			} else {
				value, err := s.ownCellGrow(*cell, cancel, frame, resource, charge)
				if err != nil {
					return err
				}
				dst[i] = value
			}
		case cell.kind == TypeBool, cell.kind == TypeNumber:
			// Pack primitive bools and numbers (int64 / compact decimal) into
			// pointer-free spoolCell + byte slab instead of extScalars []scalar
			// (avoids 3 GC pointers / 88 B per cell).
			value, err := s.ownCellGrow(*cell, cancel, frame, resource, charge)
			if err != nil {
				return err
			}
			dst[i] = value
		case cell.kind == TypeString:
			dst[i] = s.setExternal(scalar{kind: kindString, sval: cell.text, raw: cell.raw})
		default:
			dst[i] = s.setExternal(scalar{kind: kindContainer, raw: cell.raw})
		}
	}
	return nil
}
