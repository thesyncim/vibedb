package query

import (
	"errors"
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

func (s *Statement) tryBindSingleTableBatch(tree *sqlast.SelectStmt, columns map[string][]string) {
	if tree == nil || tree.With != nil || tree.Set != nil || tree.Correlation != nil || len(tree.From) != 1 {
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
	if s.nested == nil || s.nested.relationJoin != nil || s.nested.derived != nil || s.nested.window != nil ||
		s.nested.set != nil || len(s.nested.subqueries) != 0 || len(s.nested.decorrelated) != 0 ||
		s.nested.ctes != nil || s.nested.cte != nil || s.distinctOn != nil || s.extAgg != nil {
		return
	}
	scalar := s.nested.scalar
	if scalar == nil || scalar.hasAggregate || scalar.tinTopKPlan != nil {
		return
	}
	q := &s.q
	if q.hasWhere || len(q.joins) != 0 || len(q.marks) != 0 || q.correlationSlots != 0 ||
		len(q.groupBy) != 0 || len(q.orderBy) != 0 || q.hasLimit {
		return
	}
	colMap := make([]int, len(q.columns))
	headers := make([]string, len(q.columns))
	for i := range q.columns {
		col := &q.columns[i]
		if col.agg != aggNone {
			return
		}
		headers[i] = col.header
		if col.cardinalityOnly || col.semanticOnly {
			colMap[i] = -1
			continue
		}
		path, err := compilePath(col.spec)
		if err != nil || !path.topLevel {
			return
		}
		idx := -1
		for j, name := range names {
			if name == path.name {
				idx = j
				break
			}
		}
		if idx < 0 {
			return
		}
		colMap[i] = idx
	}
	s.nested.tableBatch = &singleTableBatch{
		table:   ref.Name,
		columns: colMap,
		headers: headers,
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
	if s.nested != nil && s.nested.tableBatch != nil {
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
