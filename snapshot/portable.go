package snapshot

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

// Use one read-only transaction for the entire logical export. A backend
// unable to retain that cut must reject BEGIN. Never retry individual pages
// against a new transaction or fall back to READ COMMITTED.
func stagePortable(ctx context.Context, db vibedb.DB, path string) (err error) {
	if err = db.Begin(ctx, vibedb.TxOptions{ReadOnly: true, Isolation: vibedb.IsolationRepeatableRead}); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Rollback(context.WithoutCancel(ctx))) }()
	tables, err := db.Tables(ctx)
	if err != nil {
		return err
	}
	if len(tables) == 0 {
		return errors.New("no visible tables to export")
	}
	out, err := vibedb.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	for _, t := range tables {
		if err = copyPortableTable(ctx, db, out, t); err != nil {
			return fmt.Errorf("snapshot table %q: %w", t.Name, err)
		}
	}
	// Some gateways expose the current catalog separately from the
	// transaction snapshot. Reject a concurrent declaration change.
	after, err := db.Tables(ctx)
	if err != nil {
		return err
	}
	if !equalPortableTables(tables, after) {
		return errors.New("schema changed during snapshot")
	}
	// All parents must be populated before the first FK is validated,
	// including for cycles and self-references.
	for _, t := range tables {
		for _, fk := range t.ForeignKeys {
			cols, e := keyNames(fk.Columns)
			if e != nil {
				return e
			}
			ref, e := keyNames(fk.RefColumns)
			if e != nil {
				return e
			}
			ddl := "ALTER TABLE " + ident(t.Name) + " ADD CONSTRAINT " + ident(fk.Name) + " FOREIGN KEY (" + cols + ") REFERENCES " + ident(fk.RefTable) + " (" + ref + ")"
			actions := [2]string{fk.OnDelete, fk.OnUpdate}
			clauses := [2]string{" ON DELETE ", " ON UPDATE "}
			for i, action := range actions {
				a := strings.ToUpper(strings.ReplaceAll(action, "_", " "))
				switch a {
				case "", "NO ACTION":
					continue
				case "CASCADE", "RESTRICT", "SET NULL", "SET DEFAULT":
					ddl += clauses[i] + a
				default:
					return fmt.Errorf("invalid referential action %q", action)
				}
			}
			if _, e = out.Exec(ctx, ddl); e != nil {
				return e
			}
		}
	}
	return nil
}

func simplePointerName(path string) (string, bool) {
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path[1:], "/~") {
		return "", false
	}
	return path[1:], true
}

func keyNames(paths []string) (string, error) {
	var names []string
	for _, path := range paths {
		name, ok := simplePointerName(path)
		if !ok {
			return "", fmt.Errorf("invalid key path %q", path)
		}
		names = append(names, ident(name))
	}
	return strings.Join(names, ","), nil
}

func ident(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func copyPortableTable(ctx context.Context, db vibedb.DB, out *vibedb.Session, t vibedb.TableInfo) (err error) {
	if t.PrimaryKey == "" || len(t.PrimaryKeys) > 1 || len(t.Columns) == 0 || t.MaterializedView != nil || len(t.Checks)+len(t.Triggers) > 0 || t.Columnar {
		return errors.New("unsupported portable schema")
	}
	var columns, names, defs []string
	var pk string
	var lookup bytemap.Table[int]
	if len(t.Indexes) > 0 {
		lookup.Reserve(len(t.Columns))
		defer lookup.Close()
	}
	for _, c := range t.Columns {
		name, ok := simplePointerName(c.Path)
		if !ok || c.GeneratedExpr != "" || c.Identity != "" || c.DefaultSQL != "" || c.IdentitySequence != "" || c.Serial || !portableSQLType(c) {
			return fmt.Errorf("unsupported portable column %q", c.Path)
		}
		quoted := ident(name)
		if len(t.Indexes) > 0 {
			lookup.PutString(c.Path, len(names))
		}
		columns = append(columns, name)
		names = append(names, quoted)
		def := quoted + " "
		switch c.Types &^ sql.TypeNull {
		case sql.TypeString:
			def += "TEXT"
		case sql.TypeInteger:
			// The declared width (SMALLINT, INTEGER, BIGINT); an integer
			// column with no SQL width is bigint.
			def += "BIGINT"
			if c.SQLType != "" {
				def = quoted + " " + c.SQLType
			}
		case sql.TypeBool:
			def += "BOOLEAN"
		case sql.TypeNumber:
			def += "DOUBLE PRECISION"
		default:
			return fmt.Errorf("unsupported portable type for %q", name)
		}
		if c.Path == t.PrimaryKey {
			pk = quoted
			def += " PRIMARY KEY"
		} else if c.Required && c.Types&sql.TypeNull == 0 {
			def += " NOT NULL"
		}
		defs = append(defs, def)
	}
	if pk == "" {
		return errors.New("missing declared primary key")
	}
	table := ident(t.Name)
	if _, err = out.Exec(ctx, "CREATE TABLE "+table+" ("+strings.Join(defs, ",")+")"); err != nil {
		return err
	}
	for _, idx := range t.Indexes {
		if idx.Method != "" {
			return fmt.Errorf("unsupported snapshot index %q", idx.Name)
		}
		var keys []string
		for _, path := range idx.Paths {
			colIdx, ok := lookup.GetString(path)
			if !ok {
				return errors.New("undeclared index column")
			}
			keys = append(keys, names[colIdx])
		}
		prefix := "CREATE "
		if idx.Unique {
			prefix += "UNIQUE "
		}
		if _, err = out.Exec(ctx, prefix+"INDEX "+ident(idx.Name)+" ON "+table+" ("+strings.Join(keys, ",")+")"); err != nil {
			return err
		}
	}
	insert, err := out.PrepareInsert(ctx, t.Name, columns...)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, insert.Close()) }()
	selectSQL := "SELECT " + strings.Join(names, ",") + " FROM " + table
	order := " ORDER BY " + pk + " LIMIT " + strconv.Itoa(store.MaxChunkDocuments)
	values := make([]any, len(columns))
	var last any
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		var cur *vibedb.Cursor
		if last == nil {
			cur, err = db.Query(ctx, selectSQL+order)
		} else {
			cur, err = db.Query(ctx, selectSQL+" WHERE "+pk+" > ?"+order, last)
		}
		if err != nil {
			return err
		}
		count := 0
		if err = out.Begin(ctx, vibedb.TxOptions{}); err != nil {
			return errors.Join(err, cur.Close())
		}
		for cur.Next() {
			for i, col := range names {
				cell := cur.Cell(i)
				switch cell.Kind() {
				case query.TypeNull:
					values[i] = nil
				case query.TypeString:
					values[i], _ = cell.Text()
				case query.TypeBool:
					values[i], _ = cell.Bool()
				case query.TypeNumber:
					if n, ok := cell.Int64(); ok {
						values[i] = n
					} else if t.Columns[i].Types&^sql.TypeNull == sql.TypeInteger {
						n, parseErr := strconv.ParseInt(string(cell.JSON()), 10, 64)
						if parseErr != nil {
							err = parseErr
						}
						values[i] = n
					} else if f, ok := cell.Float64(); ok {
						values[i] = f
					} else {
						err = errors.New("invalid number")
					}
				default:
					err = errors.New("unsupported portable value")
				}
				if col == pk {
					last = values[i]
					if text, ok := last.(string); ok {
						last = strings.Clone(text)
					}
				}
			}
			if err != nil {
				break
			}
			if _, err = insert.Exec(ctx, values); err != nil {
				break
			}
			count++
		}
		if err = errors.Join(err, cur.Close()); err != nil {
			return err
		}
		if err = out.Commit(ctx); err != nil {
			return err
		}
		if count < store.MaxChunkDocuments {
			return nil
		}
	}
}

// portableSQLType reports whether a column's SQL type survives the portable
// copy: none, an integer width over an integer column, or a double.
func portableSQLType(c driver.ColumnInfo) bool {
	switch c.SQLType {
	case "":
		return true
	case "SMALLINT", "INTEGER", "BIGINT":
		return c.Types&^sql.TypeNull == sql.TypeInteger
	case "DOUBLE PRECISION":
		return c.Types&^sql.TypeNull == sql.TypeNumber
	}
	return false
}

func equalSliceFunc[T any](a, b []T, eq func(T, T) bool) bool {
	if (a == nil) != (b == nil) || len(a) != len(b) {
		return false
	}
	for i := range a {
		if !eq(a[i], b[i]) {
			return false
		}
	}
	return true
}

func equalPortableTables(a, b []vibedb.TableInfo) bool {
	return equalSliceFunc(a, b, equalPortableTable)
}

func equalPortableTable(a, b vibedb.TableInfo) bool {
	return a.Name == b.Name &&
		a.PrimaryKey == b.PrimaryKey &&
		a.Columnar == b.Columnar &&
		equalSlice(a.PrimaryKeys, b.PrimaryKeys) &&
		equalSlice(a.Columns, b.Columns) &&
		equalIndexes(a.Indexes, b.Indexes) &&
		equalSlice(a.Checks, b.Checks) &&
		equalSlice(a.Triggers, b.Triggers) &&
		equalSlice(a.CheckNames, b.CheckNames) &&
		equalForeignKeys(a.ForeignKeys, b.ForeignKeys) &&
		equalMaterializedView(a.MaterializedView, b.MaterializedView)
}

func equalSlice[T comparable](a, b []T) bool {
	return (a == nil) == (b == nil) && slices.Equal(a, b)
}

func equalIndexes(a, b []driver.IndexInfo) bool {
	return equalSliceFunc(a, b, func(x, y driver.IndexInfo) bool {
		return x.Name == y.Name && x.Unique == y.Unique && x.Method == y.Method && equalSlice(x.Paths, y.Paths)
	})
}

func equalForeignKeys(a, b []driver.ForeignKeyInfo) bool {
	return equalSliceFunc(a, b, func(x, y driver.ForeignKeyInfo) bool {
		return x.Name == y.Name && x.RefTable == y.RefTable && x.OnDelete == y.OnDelete && x.OnUpdate == y.OnUpdate &&
			equalSlice(x.Columns, y.Columns) && equalSlice(x.RefColumns, y.RefColumns)
	})
}

func equalMaterializedView(a, b *driver.MaterializedViewInfo) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Query == b.Query &&
		a.Populated == b.Populated &&
		equalSlice(a.Columns, b.Columns) &&
		equalSlice(a.Outputs, b.Outputs)
}
