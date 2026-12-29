package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func (c *conn) execCreateTableAsSelect(
	ctx context.Context,
	ct *sqlast.CreateTableStmt,
	args []any,
) (sqldriver.Result, error) {
	if ct == nil || ct.AsQuerySQL == "" {
		return nil, fmt.Errorf("vibedb: CREATE TABLE AS requires a SELECT query")
	}
	if c.tx != nil && c.tx.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	// Check IF NOT EXISTS before executing the source query.
	if ct.IfNotExists {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		var exists bool
		if c.tx != nil && c.tx.ddl != nil {
			_, exists = c.tx.shadowTableLocked(ct.Table)
		} else {
			_, exists = c.db.tables.find(ct.Table)
		}
		c.db.mu.RUnlock()
		if exists {
			return result{}, nil
		}
	}

	// Execute the source query and collect columns and rows.
	rawStmt, err := c.PrepareContext(ctx, ct.AsQuerySQL)
	if err != nil {
		return nil, err
	}
	qStmt, ok := rawStmt.(*stmt)
	if !ok {
		_ = rawStmt.Close()
		return nil, fmt.Errorf("vibedb: unexpected statement type in CREATE TABLE AS")
	}
	namedArgs := make([]sqldriver.NamedValue, len(args))
	for i, a := range args {
		namedArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: a}
	}
	rows, err := qStmt.QueryContext(ctx, namedArgs)
	if err != nil {
		_ = qStmt.Close()
		return nil, err
	}
	cols := rows.Columns()
	if len(cols) == 0 {
		_ = rows.Close()
		_ = qStmt.Close()
		return nil, fmt.Errorf("vibedb: CREATE TABLE AS SELECT produced no columns")
	}
	if qStmt.tree != nil && qStmt.tree.Select != nil && qStmt.tree.Select.Set == nil &&
		len(qStmt.tree.Select.Columns) == len(cols) {
		cols = append([]string(nil), cols...)
		for i := range qStmt.tree.Select.Columns {
			sc := &qStmt.tree.Select.Columns[i]
			if sc.Alias == "" && sc.Agg != sqlast.AggNone {
				cols[i] = sc.Agg.OutputName()
			}
		}
	}
	var collected [][]sqldriver.Value
	for {
		vals := make([]sqldriver.Value, len(cols))
		nextErr := rows.Next(vals)
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			_ = rows.Close()
			_ = qStmt.Close()
			return nil, nextErr
		}
		collected = append(collected, vals)
	}
	_ = rows.Close()
	_ = qStmt.Close()

	// Pick PRIMARY KEY column only when an explicit "id" column exists;
	// otherwise create a keyless table so duplicate values and source ORDER BY
	// order are preserved, matching PostgreSQL CREATE TABLE AS SELECT.
	pkIdx := -1
	for i, col := range cols {
		if eqFoldASCII(col, "id") {
			pkIdx = i
			break
		}
	}

	// Infer scalar SQL types for each column from collected rows so CTAS
	// preserves native PostgreSQL types (e.g. BIGINT for count(*)) instead of
	// falling back to untyped ANY.
	colTypes := make([]string, len(cols))
	for i := range cols {
		inferred := ""
		mixed := false
		for _, r := range collected {
			if i >= len(r) || r[i] == nil {
				continue
			}
			var t string
			switch r[i].(type) {
			case int64:
				t = "BIGINT"
			case float64:
				t = "DOUBLE PRECISION"
			case bool:
				t = "BOOLEAN"
			case string:
				t = "TEXT"
			default:
				mixed = true
			}
			if mixed {
				break
			}
			if inferred == "" {
				inferred = t
			} else if inferred != t {
				mixed = true
				break
			}
		}
		if mixed || inferred == "" {
			if i == pkIdx {
				colTypes[i] = "TEXT"
			} else {
				colTypes[i] = "ANY"
			}
		} else {
			colTypes[i] = inferred
		}
	}

	// Build CREATE TABLE statement.
	var createSQL strings.Builder
	createSQL.WriteString("CREATE TABLE ")
	if ct.IfNotExists {
		createSQL.WriteString("IF NOT EXISTS ")
	}
	createSQL.WriteString(quoteSQLIdent(ct.Table))
	createSQL.WriteString(" (")
	for i, col := range cols {
		if i > 0 {
			createSQL.WriteString(", ")
		}
		createSQL.WriteString(quoteSQLIdent(col))
		createSQL.WriteString(" ")
		createSQL.WriteString(colTypes[i])
		if i == pkIdx {
			createSQL.WriteString(" PRIMARY KEY")
		}
	}
	createSQL.WriteByte(')')

	createStmt, err := c.PrepareContext(ctx, createSQL.String())
	if err != nil {
		return nil, err
	}
	if cs, ok := createStmt.(*stmt); ok {
		_, err = cs.ExecContext(ctx, nil)
	} else {
		_, err = createStmt.Exec(nil)
	}
	_ = createStmt.Close()
	if err != nil {
		return nil, err
	}

	if len(collected) == 0 {
		return result{}, nil
	}

	// Build INSERT INTO <table> (cols...) VALUES (?, ?, ...)
	var insSQL strings.Builder
	insSQL.WriteString("INSERT INTO ")
	insSQL.WriteString(quoteSQLIdent(ct.Table))
	insSQL.WriteString(" (")
	for i, col := range cols {
		if i > 0 {
			insSQL.WriteString(", ")
		}
		insSQL.WriteString(quoteSQLIdent(col))
	}
	insSQL.WriteString(") VALUES (")
	for i := range cols {
		if i > 0 {
			insSQL.WriteString(", ")
		}
		insSQL.WriteByte('?')
	}
	insSQL.WriteByte(')')

	insRaw, err := c.PrepareContext(ctx, insSQL.String())
	if err != nil {
		return nil, err
	}
	insStmt := insRaw.(*stmt)
	defer insStmt.Close()

	rowArgs := make([]sqldriver.NamedValue, len(cols))
	for _, r := range collected {
		for i, v := range r {
			rowArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: v}
		}
		if _, err := insStmt.ExecContext(ctx, rowArgs); err != nil {
			return nil, err
		}
	}
	return result{affected: int64(len(collected))}, nil
}

func quoteSQLIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
