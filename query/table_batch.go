package query

import (
	"errors"
	"slices"
	"strconv"
	"unsafe"

	sqlast "github.com/thesyncim/vibedb/sql"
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

// PrepareTableBatchJoin is [PrepareParsedStatementWithParameterTypes] for a
// caller that holds the tables as columns. columns names the top-level fields
// the statement reads of each table. A plain join of such tables then runs over
// [FromTableBatches], as [Statement.ReadsTableBatches] reports; any other
// statement is prepared as usual.
func PrepareTableBatchJoin(
	src string,
	tree *sqlast.SelectStmt,
	parameterTypes []ParameterType,
	columns map[string][]string,
) (*Statement, error) {
	if !joinsOnlyTables(tree, columns) {
		s, err := PrepareParsedStatementWithParameterTypes(src, tree, parameterTypes)
		if err != nil {
			return nil, err
		}
		s.tryBindSingleTableBatch(tree, columns)
		return s, nil
	}
	if err := checkParameterTypes(tree, parameterTypes); err != nil {
		return nil, err
	}
	return prepareTreeInCorrelationContext(
		src, tree, 0, nil, 0, nil, parameterTypes,
		unknownOutputPrepareMode{relationJoin: true, tableColumns: columns},
	)
}

// singleTableBatch lets a single-table scalar statement read its dependency
// columns directly from [FromTableBatches] without building a store.Segment.
type singleTableBatch struct {
	table   string
	columns []int // s.q output column c -> batch column index (-1 for cardinality/semantic-only)
	headers []string
}

// tableBatchPlan lets a single-table query plan run directly over
// [FromTableBatches] without rebuilding JSON documents or a store.Segment.
type tableBatchPlan struct {
	table     string
	names     []string
	valueCols []int  // valuePaths[c] -> batch column index (precomputed when params == 0)
	numCols   []int  // numPaths[c] -> batch column index
	rawCols   []bool // valuePaths[c] needs raw JSON spelling for predicate
}

func (s *Statement) tryBindSingleTableBatch(tree *sqlast.SelectStmt, columns map[string][]string) {
	if s == nil || tree == nil {
		return
	}
	if s.distinctOn != nil {
		s.distinctOn.input.tryBindSingleTableBatch(s.distinctOn.input.tree, columns)
		return
	}
	if s.extAgg != nil {
		s.extAgg.input.tryBindSingleTableBatch(s.extAgg.input.tree, columns)
		return
	}
	if s.nested != nil && s.nested.window != nil {
		s.nested.window.input.tryBindSingleTableBatch(s.nested.window.input.tree, columns)
		return
	}
	if tree.With != nil || tree.Set != nil || tree.Correlation != nil || len(tree.From) != 1 {
		return
	}
	ref := &tree.From[0]
	if ref.Kind != sqlast.RelationTable || ref.Lateral != nil {
		return
	}
	names, ok := columns[ref.Name]
	if !ok {
		return
	}
	nested := false
	_ = sqlast.WalkSelectStatements(tree, func(sub *sqlast.SelectStmt) error {
		nested = nested || sub != tree
		return nil
	})
	if nested {
		return
	}
	if s.nested != nil && (s.nested.relationJoin != nil || s.nested.derived != nil || s.nested.window != nil ||
		s.nested.set != nil || len(s.nested.subqueries) != 0 || len(s.nested.decorrelated) != 0 ||
		s.nested.ctes != nil || s.nested.cte != nil) {
		return
	}
	if s.nested != nil {
		if scalar := s.nested.scalar; scalar != nil && !scalar.hasAggregate && scalar.tinTopKPlan == nil {
			q := &s.q
			if !q.hasWhere && len(q.joins) == 0 && len(q.marks) == 0 && q.correlationSlots == 0 &&
				len(q.groupBy) == 0 && len(q.orderBy) == 0 && !q.hasLimit {
				colMap := make([]int, len(q.columns))
				headers := make([]string, len(q.columns))
				allOK := true
				for i := range q.columns {
					col := &q.columns[i]
					if col.agg != aggNone {
						allOK = false
						break
					}
					headers[i] = col.header
					if col.cardinalityOnly || col.semanticOnly {
						colMap[i] = -1
						continue
					}
					path, err := compilePath(col.spec)
					if err != nil || !path.topLevel {
						allOK = false
						break
					}
					idx := slices.Index(names, path.name)
					if idx < 0 {
						allOK = false
						break
					}
					colMap[i] = idx
				}
				if allOK {
					s.nested.tableBatch = &singleTableBatch{
						table:   ref.Name,
						columns: colMap,
						headers: headers,
					}
					return
				}
			}
		}
	}
	s.tablePlan = compileSingleTableBatchPlan(s, tree, ref.Name, names)
}

func compileSingleTableBatchPlan(s *Statement, tree *sqlast.SelectStmt, table string, names []string) *tableBatchPlan {
	if s.params == 0 {
		p, err := s.q.compiled()
		if err != nil {
			return nil
		}
		valueCols, numCols, rawCols, ok := resolveTableBatchCols(p, names, nil, nil, nil)
		if !ok {
			return nil
		}
		return &tableBatchPlan{
			table:     table,
			names:     names,
			valueCols: valueCols,
			numCols:   numCols,
			rawCols:   rawCols,
		}
	}
	if !allSingleTableTopLevelPaths(tree, names) {
		return nil
	}
	return &tableBatchPlan{
		table: table,
		names: names,
	}
}

func allSingleTableTopLevelPaths(tree *sqlast.SelectStmt, names []string) bool {
	ok := true
	check := func(p *sqlast.PathExpr) {
		if !ok || p == nil {
			return
		}
		if p.Source != 0 || p.MergedUsing != 0 || len(p.Segments) != 1 || p.Segments[0].IsIndex {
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

func resolveTableBatchCols(p *plan, names []string, valBuf, numBuf []int, rawBuf []bool) (valueCols, numCols []int, rawCols []bool, ok bool) {
	if len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.requiresSQLDomainScan() {
		return nil, nil, nil, false
	}
	if len(p.valuePaths) <= cap(valBuf) {
		valueCols = valBuf[:len(p.valuePaths)]
	} else {
		valueCols = make([]int, len(p.valuePaths))
	}
	if len(p.valuePaths) <= cap(rawBuf) {
		rawCols = rawBuf[:len(p.valuePaths)]
	} else {
		rawCols = make([]bool, len(p.valuePaths))
	}
	for i := range p.valuePaths {
		cp := &p.valuePaths[i]
		if cp.join != joinPathOuter || !cp.topLevel {
			return nil, nil, nil, false
		}
		idx := slices.Index(names, cp.name)
		if idx < 0 {
			return nil, nil, nil, false
		}
		valueCols[i] = idx
		rawCols[i] = predicateNeedsRaw(p.where, i)
	}
	if len(p.numPaths) <= cap(numBuf) {
		numCols = numBuf[:len(p.numPaths)]
	} else {
		numCols = make([]int, len(p.numPaths))
	}
	for i := range p.numPaths {
		cp := &p.numPaths[i]
		if cp.join != joinPathOuter || !cp.topLevel {
			return nil, nil, nil, false
		}
		idx := slices.Index(names, cp.name)
		if idx < 0 {
			return nil, nil, nil, false
		}
		numCols[i] = idx
	}
	return valueCols, numCols, rawCols, true
}

func (p *plan) runTableBatchesInto(dst *Result, batches []TableBatch, tb *tableBatchPlan, w *Workspace) error {
	if err := w.checkCanceled(); err != nil {
		return err
	}
	valueCols, numCols, rawCols := tb.valueCols, tb.numCols, tb.rawCols
	if len(valueCols) != len(p.valuePaths) || len(numCols) != len(p.numPaths) {
		var valStack, numStack [16]int
		var rawStack [16]bool
		var ok bool
		valueCols, numCols, rawCols, ok = resolveTableBatchCols(p, tb.names, valStack[:0], numStack[:0], rawStack[:0])
		if !ok {
			return errTableBatch
		}
	}
	need := 0
	for _, idx := range valueCols {
		if idx >= need {
			need = idx + 1
		}
	}
	for _, idx := range numCols {
		if idx >= need {
			need = idx + 1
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
		for _, idx := range valueCols {
			if len(b.Columns[idx]) != b.Rows {
				return errTableBatch
			}
		}
		for _, idx := range numCols {
			if len(b.Columns[idx]) != b.Rows {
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

	// Fill filter columns first so WHERE can run before late columns are converted.
	if err := fillTableBatchValueCols(ctx, batches, tb.table, p.filterCols, valueCols, rawCols, rows, &w.text, w.cancel); err != nil {
		return err
	}
	if p.where == nil {
		if err := fillTableBatchValueCols(ctx, batches, tb.table, p.lateCols, valueCols, rawCols, rows, &w.lateText, w.cancel); err != nil {
			return err
		}
		if err := fillTableBatchNumCols(ctx, batches, tb.table, valueCols, numCols, rawCols, rows, &w.lateText, w.cancel); err != nil {
			return err
		}
		if p.singleRow && !p.grouped && !p.requiresSQLDomainScan() && len(p.joins) == 0 {
			return p.runAggregateDenseInto(dst, ctx, w)
		}
		if p.grouped && !p.requiresSQLDomainScan() && len(p.joins) == 0 {
			return p.runGroupedMode(dst, ctx, nil, true, w)
		}
		selected, err := p.selectRows(ctx, nil, false, w)
		if err != nil {
			return err
		}
		return p.emit(dst, ctx, selected, w)
	}
	selected, err := p.selectRows(ctx, nil, false, w)
	if err != nil {
		return err
	}
	if len(selected) > 0 {
		if err := fillTableBatchValueCols(ctx, batches, tb.table, p.lateCols, valueCols, rawCols, rows, &w.lateText, w.cancel); err != nil {
			return err
		}
		if err := fillTableBatchNumCols(ctx, batches, tb.table, valueCols, numCols, rawCols, rows, &w.lateText, w.cancel); err != nil {
			return err
		}
	}
	return p.emit(dst, ctx, selected, w)
}

func fillTableBatchValueCols(
	ctx *execCtx, batches []TableBatch, table string,
	cols []int, valueCols []int, rawCols []bool, rows int,
	text *[]byte, cancel *CancelFlag,
) error {
	if len(cols) == 0 {
		return nil
	}
	textNeed := 0
	for _, c := range cols {
		ctx.invalidateDenseCol(c)
		need, err := tableBatchTextNeed(batches, table, valueCols[c], rawCols[c], cancel)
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
		if err := fillTableBatchScalars(dst, batches, table, valueCols[c], rawCols[c], text, cancel); err != nil {
			return err
		}
		ctx.values[c] = dst
	}
	return nil
}

func fillTableBatchNumCols(
	ctx *execCtx, batches []TableBatch, table string,
	valueCols, numCols []int, rawCols []bool, rows int,
	text *[]byte, cancel *CancelFlag,
) error {
	if len(numCols) == 0 {
		return nil
	}
	textNeed := 0
	var reuseStack [16]int
	var reuse []int
	if len(numCols) <= len(reuseStack) {
		reuse = reuseStack[:len(numCols)]
	} else {
		reuse = make([]int, len(numCols))
	}
	for i, colIdx := range numCols {
		reuse[i] = -1
		for vc, vIdx := range valueCols {
			if vIdx == colIdx && len(ctx.values[vc]) == rows {
				reuse[i] = vc
				break
			}
		}
		if reuse[i] >= 0 {
			continue
		}
		need, err := tableBatchTextNeed(batches, table, colIdx, false, cancel)
		if err != nil {
			return err
		}
		textNeed += need
	}
	if textNeed > 0 && cap(*text)-len(*text) < textNeed {
		*text = make([]byte, len(*text), growCap(cap(*text), len(*text)+textNeed))
	}
	for i, colIdx := range numCols {
		ctx.nums[i].denseInt = false
		if vc := reuse[i]; vc >= 0 {
			ctx.nums[i].vals = ctx.values[vc]
			continue
		}
		dst := resize(ctx.nums[i].vals, rows)
		if err := fillTableBatchScalars(dst, batches, table, colIdx, false, text, cancel); err != nil {
			return err
		}
		ctx.nums[i].vals = dst
	}
	return nil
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
			b := &batches[i]
			if b.Table != tb.table || b.Rows == 0 {
				continue
			}
			if err := cancellationCheckpoint(cancel, off); err != nil {
				dst.abortResult()
				return err
			}
			copy(cells[off:], b.Columns[idx])
			off += b.Rows
		}
		dst.Columns[c].Cells = cells
	}
	dst.RowCount = rows
	return nil
}

// joinsOnlyTables reports whether tree is one join of tables in columns, with
// no other SELECT inside.
func joinsOnlyTables(tree *sqlast.SelectStmt, columns map[string][]string) bool {
	if tree == nil || tree.With != nil || tree.Set != nil || tree.Correlation != nil || len(tree.From) < 2 {
		return false
	}
	for i := range tree.From {
		ref := &tree.From[i]
		if ref.Kind != sqlast.RelationTable || ref.Lateral != nil {
			return false
		}
		if _, ok := columns[ref.Name]; !ok {
			return false
		}
	}
	nested := false
	_ = sqlast.WalkSelectStatements(tree, func(s *sqlast.SelectStmt) error {
		nested = nested || s != tree
		return nil
	})
	return !nested
}

// ReadsTableBatches reports whether s runs over [FromTableBatches].
func (s *Statement) ReadsTableBatches() bool {
	if s == nil {
		return false
	}
	if s.tablePlan != nil || (s.nested != nil && s.nested.tableBatch != nil) {
		return true
	}
	if s.distinctOn != nil && s.distinctOn.input.ReadsTableBatches() {
		return true
	}
	if s.extAgg != nil && s.extAgg.input.ReadsTableBatches() {
		return true
	}
	if s.nested != nil && s.nested.window != nil && s.nested.window.input.ReadsTableBatches() {
		return true
	}
	j := s.relationJoin()
	return j != nil && len(j.operands) != 0 && j.operands[0].batched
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
		out := spool.columns[c]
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
	dst []scalar, cells []Cell, frame *statementFrame, cancel *CancelFlag, resource string, charge *int64,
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
		case cell.kind == TypeString:
			dst[i] = scalar{kind: kindString, sval: cell.text, raw: cell.raw}
		case cell.kind == TypeNumber:
			value := scalar{kind: kindNumber, num: cell.raw, raw: cell.raw}
			value.ival, value.isInt = cell.Int64()
			dst[i] = value
		case cell.kind == TypeBool:
			value, _ := cell.Bool()
			dst[i] = scalar{kind: kindBool, bval: value, raw: cell.raw}
		case cell.kind == TypeNull:
			dst[i] = scalar{kind: kindNull, raw: cell.raw}
		default:
			dst[i] = scalar{kind: kindContainer, raw: cell.raw}
		}
	}
	return nil
}
