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
		return PrepareParsedStatementWithParameterTypes(src, tree, parameterTypes)
	}
	if err := checkParameterTypes(tree, parameterTypes); err != nil {
		return nil, err
	}
	return prepareTreeInCorrelationContext(
		src, tree, 0, nil, 0, nil, parameterTypes,
		unknownOutputPrepareMode{relationJoin: true, tableColumns: columns},
	)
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
