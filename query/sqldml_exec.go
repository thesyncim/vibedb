package query

import (
	"cmp"
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
)

// RowSelection says how a mutation chooses the rows it changes. "No WHERE"
// and "a WHERE the row filter cannot evaluate" are separate values, so a
// writer cannot take the second for the first and change every row.
type RowSelection uint8

const (
	// SelectsNoRows is the zero value: INSERT, MERGE and DDL choose no rows
	// of a table through a WHERE. A writer holding one has nothing to scan.
	SelectsNoRows RowSelection = iota
	// SelectsEveryRow is an UPDATE or DELETE with no WHERE.
	SelectsEveryRow
	// SelectsByRowFilter is a WHERE of path predicates over one table, which
	// [DMLStatement.Filter] evaluates exactly.
	SelectsByRowFilter
	// SelectsByStatement is a WHERE only the full engine can evaluate: it
	// computes over a column, reads another relation, or joins one. The rows
	// come from [DMLStatement.JoinFilter]; the row filter refuses it.
	SelectsByStatement
)

var rowSelectionNames = [...]string{
	SelectsNoRows:      "no rows",
	SelectsEveryRow:    "every row",
	SelectsByRowFilter: "row filter",
	SelectsByStatement: "statement",
}

func (s RowSelection) String() string {
	if int(s) < len(rowSelectionNames) {
		return rowSelectionNames[s]
	}
	return "no rows"
}

// RowSelection reports how the statement chooses its rows. A writer switches
// on it and refuses the values it does not handle.
//
// A storage adapter can answer equality or membership on the declared primary
// key with point reads before opening a scan. That is an execution
// optimization over the ordinary Filter tree, not a second AST lane.
func (d *DMLStatement) RowSelection() RowSelection {
	switch {
	case d.joinFilter != nil:
		return SelectsByStatement
	case d.filter != nil:
		if d.filter.tree != nil && d.filter.tree.Where == nil {
			return SelectsEveryRow
		}
		return SelectsByRowFilter
	case d.all:
		return SelectsEveryRow
	}
	return SelectsNoRows
}

func (source *Statement) validateInsertSelectShape(insert *sqlast.InsertStmt) error {
	columns := source.Columns()
	pos := insert.SourcePos
	if len(insert.Columns) > 0 {
		if len(columns) != len(insert.Columns) {
			return &InsertSelectShapeError{Pos: pos, Columns: len(columns), Row: -1}
		}
		return nil
	}
	if len(columns) != 1 {
		if len(insert.Source.Columns) > 1 {
			pos = insert.Source.Columns[1].Pos
		}
		return &InsertSelectShapeError{Pos: pos, Columns: len(columns), Row: -1}
	}
	schema := source.AppendSchema(nil)
	if len(schema) == 1 && schema[0].Type != TypeAny && schema[0].Type != TypeJSON {
		if len(insert.Source.Columns) != 0 {
			pos = insert.Source.Columns[0].Pos
		}
		return &InsertSelectShapeError{Pos: pos, Columns: 1, Type: schema[0].Type, Row: -1}
	}
	return nil
}

// predicateNeedsStatement reports whether a single-table mutation's WHERE
// must be selected by the full SELECT engine rather than the document filter.
// The document filter evaluates path predicates only: a subquery, or a scalar
// expression over the row (id % 7 = 1, length(v) > 2), is compiled into the
// statement's scalar runtime, which the filter does not run. Routing those
// through the statement keeps the selected rows exactly the rows a SELECT with
// the same WHERE returns.
func predicateNeedsStatement(e *sqlast.Expr) bool {
	return predicateHasSubquery(e) || exprHasScalar(e)
}

// computesManyRows reports whether an UPDATE computes values for rows that its
// WHERE doesn't name by primary key. One query then finds the rows and
// computes all of their values.
func computesManyRows(u *sqlast.UpdateStmt) bool {
	if len(u.Key) == 0 || u.Limit != nil || len(u.OrderBy) != 0 || namesKey(u.Filter.Where, &u.Key[0]) {
		return false
	}
	for i := range u.Assignments {
		if u.Assignments[i].Expr != nil {
			return true
		}
	}
	return false
}

// namesKey reports whether every row e accepts has one of the key values e
// lists.
func namesKey(e *sqlast.Expr, key *sqlast.PathExpr) bool {
	if e == nil || e.Negated {
		return false
	}
	switch e.Kind {
	case sqlast.ExprAnd:
		for _, kid := range e.Kids {
			if namesKey(kid, key) {
				return true
			}
		}
		return false
	case sqlast.ExprCompare:
		if e.Op != sqlast.OpEq {
			return false
		}
	case sqlast.ExprIn:
	default:
		return false
	}
	return e.Path != nil && len(e.Path.Segments) == 1 && !e.Path.Segments[0].IsIndex &&
		e.Path.Segments[0].Key == key.Segments[0].Key
}

// predicateHasSubquery reports whether a mutation's WHERE reads another
// relation through IN, EXISTS or a scalar comparison subquery. Such a
// mutation selects its rows through the relational join filter, which runs
// the subqueries against one coherent catalog snapshot; the single-table
// document filter has no catalog to run them against.
func predicateHasSubquery(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Subquery != nil {
		return true
	}
	for _, kid := range e.Kids {
		if predicateHasSubquery(kid) {
			return true
		}
	}
	return false
}

// prepareFilter compiles the statement's row selection unless the statement
// acts on every document.
func (d *DMLStatement) prepareFilter(
	src string,
	tree *sqlast.SelectStmt,
	all bool,
	parameterTypes []ParameterType,
) error {
	d.all = all
	if tree == nil || all {
		return nil
	}
	filter, err := d.filterStorage.prepare(src, tree, parameterTypes)
	if err != nil {
		return err
	}
	d.filter = filter
	return nil
}

// JoinFilter returns the compiled multi-table SELECT statement for UPDATE ... FROM
// or DELETE ... USING, or nil for single-table mutations.
func (d *DMLStatement) JoinFilter() *Statement {
	if d == nil {
		return nil
	}
	return d.joinFilter
}

// JoinKey is the number of primary key columns JoinFilter selects in place of
// the target row, or 0 when it selects the row. The first is in cell 0 and the
// others are the last cells.
func (d *DMLStatement) JoinKey() int {
	if d == nil {
		return 0
	}
	return d.joinKey
}

// joinTarget surrounds cols with what names the target row of a match.
func (d *DMLStatement) joinTarget(key []sqlast.PathExpr, pos int, cols []sqlast.ResultColumn) []sqlast.ResultColumn {
	d.joinKey = len(key)
	out := make([]sqlast.ResultColumn, 0, max(1, len(key))+len(cols))
	if len(key) == 0 {
		out = append(out, sqlast.ResultColumn{Path: &sqlast.PathExpr{Source: 0, Pos: pos}, Pos: pos})
		return append(out, cols...)
	}
	out = append(out, sqlast.ResultColumn{Path: &key[0], Pos: pos})
	out = append(out, cols...)
	for i := range key[1:] {
		out = append(out, sqlast.ResultColumn{Path: &key[1+i], Pos: pos})
	}
	return out
}

func appendReturningColumns(dst []sqlast.ResultColumn, sources []sqlast.PathExpr) []sqlast.ResultColumn {
	for i := range sources {
		path := &sources[i]
		dst = append(dst, sqlast.ResultColumn{Path: path, Pos: path.Pos})
	}
	return dst
}

func (d *DMLStatement) finishJoinFilter(
	src string,
	proj *sqlast.SelectStmt,
	key []sqlast.PathExpr,
	pos int,
	cols []sqlast.ResultColumn,
	parameterTypes []ParameterType,
) error {
	proj.Columns = d.joinTarget(key, pos, cols)
	stmt, err := prepareTreeWithParameterTypes(src, proj, parameterTypes)
	if err != nil {
		return err
	}
	stmt.planColumns(proj)
	d.joinFilter = stmt
	return nil
}

func (d *DMLStatement) prepareDeleteUsingJoin(
	src string,
	del *sqlast.DeleteStmt,
	parameterTypes []ParameterType,
) error {
	proj := *del.Filter
	var cols []sqlast.ResultColumn
	if len(del.ReturningSources) != 0 {
		cols = appendReturningColumns(make([]sqlast.ResultColumn, 0, len(del.ReturningSources)), del.ReturningSources)
	}
	return d.finishJoinFilter(src, &proj, del.Key, del.Pos, cols, parameterTypes)
}

func (d *DMLStatement) prepareUpdateFromJoin(
	src string,
	upd *sqlast.UpdateStmt,
	parameterTypes []ParameterType,
) error {
	proj := *upd.Filter
	cols := make([]sqlast.ResultColumn, 0, len(upd.Assignments)+len(upd.ReturningSources))
	for i := range upd.Assignments {
		a := &upd.Assignments[i]
		switch {
		case a.Expr != nil:
			cols = append(cols, sqlast.ResultColumn{Scalar: a.Expr, Pos: a.Pos})
		case a.Value.Kind == sqlast.OperandNull || a.Value.Kind == sqlast.OperandDefault:
			cols = append(cols, sqlast.ResultColumn{
				Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarNull, Pos: a.Pos},
				Pos:    a.Pos,
			})
		default:
			cols = append(cols, sqlast.ResultColumn{
				Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: a.Value, Pos: a.Pos},
				Pos:    a.Pos,
			})
		}
	}
	cols = appendReturningColumns(cols, upd.ReturningSources)
	return d.finishJoinFilter(src, &proj, upd.Key, upd.Pos, cols, parameterTypes)
}

func (d *DMLStatement) prepareParameterTypes() error {
	if d == nil || d.params == 0 {
		return nil
	}
	var assignmentExpressions *Statement
	if d.assignmentExpressions != nil {
		assignmentExpressions = d.assignmentExpressions.statement
	}
	children := [4]*Statement{d.source, d.filter, d.joinFilter, assignmentExpressions}
	for _, child := range children {
		if child == nil || len(child.paramTypes) == 0 {
			continue
		}
		for local, paramType := range child.paramTypes {
			if paramType == ParameterTypeUnspecified {
				continue
			}
			absolute := child.paramBase + local
			if absolute < 0 || absolute >= d.params {
				return fmt.Errorf(
					"query: mutation parameter ordinal %d is outside %d parameters: %w",
					absolute, d.params, ErrParameterType,
				)
			}
			if d.paramTypes == nil {
				d.paramTypes = make([]ParameterType, d.params)
			}
			existing := d.paramTypes[absolute]
			if existing != ParameterTypeUnspecified && existing != paramType {
				return fmt.Errorf(
					"query: mutation parameter %d is inferred as both %s and %s: %w",
					absolute+1, existing, paramType, ErrParameterType,
				)
			}
			d.paramTypes[absolute] = paramType
			if child.ParameterTypeTargetDefault(local) {
				if d.paramTypeTargetDefaults == nil {
					d.paramTypeTargetDefaults = make([]bool, d.params)
				}
				d.paramTypeTargetDefaults[absolute] = true
			} else if absolute < len(d.paramTypeTargetDefaults) {
				d.paramTypeTargetDefaults[absolute] = false
			}
			if position := child.ParameterTypePosition(local); position >= 0 {
				if d.paramTypePositions == nil {
					d.paramTypePositions = make([]int, d.params)
				}
				encoded := position + 1
				if d.paramTypePositions[absolute] == 0 || encoded < d.paramTypePositions[absolute] {
					d.paramTypePositions[absolute] = encoded
				}
			}
		}
	}
	return nil
}

var insertFlatKeyEncoder = func() vibejson.Encoder[string] {
	encoder, err := vibejson.CompileEncoder[string](vibejson.EncoderOptions{})
	if err != nil {
		panic(fmt.Sprintf("query: compile flat INSERT key encoder: %v", err))
	}
	return encoder
}()

// InsertFlatLayout holds reusable sort and escaping scratch for flat row
// encoders. It never keeps a pointer to the source statement.
type InsertFlatLayout struct {
	ordinals  []uint32
	workspace []byte
}

// Compile returns the field order (borrowed until the next call) and the
// encoded byte count for all keys of an already validated flat INSERT.
func (l *InsertFlatLayout) Compile(insert *sqlast.InsertStmt) ([]uint32, uint64) {
	n := len(insert.Columns)
	if cap(l.ordinals) < n {
		l.ordinals = make([]uint32, n)
	}
	ordinals := l.ordinals[:n]
	var keyJSONBytes uint64
	workspace := l.workspace
	for index := range ordinals {
		ordinals[index] = uint32(index)
		key := &insert.Columns[index].Segments[0].Key
		var err error
		workspace, err = insertFlatKeyEncoder.AppendJSON(workspace[:0], key)
		if err != nil {
			panic(fmt.Sprintf("query: encode validated flat INSERT key: %v", err))
		}
		keyJSONBytes += uint64(len(workspace))
	}
	slices.SortFunc(ordinals, func(left, right uint32) int {
		leftKey := insert.Columns[left].Segments[0].Key
		rightKey := insert.Columns[right].Segments[0].Key
		if order := cmp.Compare(leftKey, rightKey); order != 0 {
			return order
		}
		return cmp.Compare(left, right)
	})
	if cap(workspace) <= 4096 {
		l.workspace = workspace[:0]
	}
	return ordinals, keyJSONBytes
}

// Document resolves a document operand to the JSON bytes to store.
//
// Bound byte slices pass through by reference because storage copies them
// when recording the write. String parameters, reusable text slots and SQL
// literals require a copy to produce owned bytes.
//
// The copy is deliberate, and the alternative was available: this package
// already holds an unsafe read-only view helper, and the parsed statement owns
// its text for as long as any execution of it. What that argument does not
// cover is what happens after Release — an unsafe view retained by a store that
// did not copy would outlive the arena it points into, and "every write
// primitive copies" is a property of four call sites in two packages rather
// than something the type system holds. One allocation on a shape that is not
// the hot one, in exchange for not depending on that, is the right trade.
func (d *DMLStatement) Document(o sqlast.Operand, args []any) ([]byte, error) {
	switch o.Kind {
	case sqlast.OperandJSON, sqlast.OperandString:
		return []byte(o.Text), nil
	case sqlast.OperandParam:
		if o.Ordinal >= len(args) {
			return nil, fmt.Errorf("query: placeholder %d was not bound", o.Ordinal+1)
		}
		arg := args[o.Ordinal]
		// The gateway borrows its bind slots through this execution.
		switch slot := arg.(type) {
		case *[]byte:
			if slot != nil {
				return (*slot)[:len(*slot):len(*slot)], nil
			}
			arg = nil
		case *string:
			if slot != nil {
				return []byte(*slot), nil
			}
			arg = nil
		}
		switch v := arg.(type) {
		case []byte:
			return v, nil
		case string:
			return []byte(v), nil
		case nil:
			return nil, fmt.Errorf(
				"query: a document was bound to NULL; to store the JSON value null, bind the two bytes \"null\"")
		default:
			return nil, fmt.Errorf(
				"query: a document was bound to %T; bind a []byte or a string holding JSON text", v)
		}
	}
	return nil, fmt.Errorf("query: a document must be JSON text, a quoted string, or a placeholder")
}
