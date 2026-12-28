package query

import (
	"bytes"
	"errors"
	"slices"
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
	s.tablePlan = s.compileSingleTableBatchPlan(tree, ref.Name, names)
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

func (s *Statement) compileSingleTableBatchPlan(tree *sqlast.SelectStmt, table string, names []string) *tableBatchPlan {
	if s.params == 0 {
		p, err := s.q.compiled()
		if err != nil {
			return nil
		}
		valuePaths, numPaths, ok := p.resolveTableBatchPaths(names, nil, nil, s.subqueryLimit == 1)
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

func (cp *compiledPath) resolveTableBatchPath(names []string, needRaw, allowEmptyRoot bool) (tableBatchPath, bool) {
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

func (p *plan) resolveTableBatchPaths(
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
		bp, valid := p.valuePaths[i].resolveTableBatchPath(names, p.where.needsRaw(i), allowEmptyRoot)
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
		bp, valid := p.numPaths[i].resolveTableBatchPath(names, false, false)
		if !valid {
			return nil, nil, false
		}
		numPaths[i] = bp
	}
	return valuePaths, numPaths, true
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
			if err := cancel.checkpoint(off); err != nil {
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
	err := frame.reserveSpoolBytes(resource, &charge, relationSpoolRetainedBytes(rows, op.columns, 0))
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
		if err := cancel.checkpoint(i); err != nil {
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
