package query

import sqlast "github.com/thesyncim/vibedb-ext/sql"

// InsertRowExpressions evaluates the computed values of one VALUES row.
type InsertRowExpressions struct {
	Exec      Exec
	statement *Statement
	columns   []sqlast.ResultColumn
}

// PrepareInsertRowExpressions compiles the computed values of a VALUES row of
// an INSERT with the given text and number of parameters.
func PrepareInsertRowExpressions(src string, columns []sqlast.ResultColumn, params int) (*InsertRowExpressions, error) {
	own := append([]sqlast.ResultColumn(nil), columns...)
	statement, err := PrepareParsedStatement(src, &sqlast.SelectStmt{Columns: own, Params: params})
	if err != nil {
		return nil, err
	}
	return &InsertRowExpressions{statement: statement, columns: own}, nil
}

// Run evaluates the values and returns a cursor before its only row. It stays
// valid until the next Run or Release.
func (r *InsertRowExpressions) Run(args []any) (Cursor, error) {
	return r.statement.RunInto(&r.Exec, Source{}, args)
}

// Release drops the plan and the values it last returned.
func (r *InsertRowExpressions) Release() {
	r.statement.Release()
	r.Exec.Release()
	*r = InsertRowExpressions{}
}

// InsertRowExpressions returns the compiled form of the columns of row that
// need evaluation. The caller calls Release on it if owned is true.
//
// A prepared INSERT keeps the plans of its rows, so running it again only
// evaluates them. One that runs once with many rows never needs a plan twice,
// so a row's plan is kept from its second use on, and at once if it is the only
// row.
func (d *DMLStatement) InsertRowExpressions(
	row *sqlast.InsertRow, columns []sqlast.ResultColumn,
) (expressions *InsertRowExpressions, owned bool, err error) {
	kept, seen := d.insertExpressions[row]
	if kept != nil && sameInsertExpressions(kept.columns, columns) {
		return kept, false, nil
	}
	expressions, err = PrepareInsertRowExpressions(d.text, columns, d.params)
	if err != nil {
		return nil, false, err
	}
	if d.insertExpressions == nil {
		d.insertExpressions = make(map[*sqlast.InsertRow]*InsertRowExpressions)
	}
	if !seen && len(d.tree.Insert.Rows) != 1 {
		d.insertExpressions[row] = nil
		return expressions, true, nil
	}
	if kept != nil {
		kept.Release()
	}
	d.insertExpressions[row] = expressions
	return expressions, false, nil
}

func sameInsertExpressions(a, b []sqlast.ResultColumn) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Scalar != b[i].Scalar {
			return false
		}
	}
	return true
}
