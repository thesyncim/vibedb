package sql

import (
	"context"
	"errors"
	"testing"
)

// fakeDeclarations is a ColumnResolver over fixed top-level declarations.
// A table absent from the map is unknown (schemaless); a nil column list is
// a nested (document) declaration.
type fakeDeclarations map[string][]string

func (f fakeDeclarations) AppendTableColumns(_ context.Context, dst []string, table string) ([]string, error) {
	return append(dst, f[table]...), nil
}

func (f fakeDeclarations) LookupColumn(_ context.Context, table, column string) (ColumnDeclaration, error) {
	columns, ok := f[table]
	if !ok || columns == nil {
		return ColumnUnchecked, nil
	}
	for _, c := range columns {
		if c == column {
			return ColumnDeclared, nil
		}
	}
	return ColumnUndeclared, nil
}

// Every reference to a column that a flat declared table lacks is a
// PostgreSQL undefined column, whatever clause it appears in; document
// tables keep binding any field.
func TestPostgreSQLDeclaredColumnBinding(t *testing.T) {
	catalog := fakeDeclarations{
		"t":   {"id", "a", "profile"},
		"s":   {"id", "b"},
		"doc": nil,
	}
	undefined := []struct {
		sql, msg string
	}{
		{`INSERT INTO t (id, nope) VALUES (1, 2)`, `column "nope" of relation "t" does not exist`},
		{`INSERT INTO t (id, nope) SELECT id, b FROM s`, `column "nope" of relation "t" does not exist`},
		{`UPDATE t SET nope = 1`, `column "nope" of relation "t" does not exist`},
		{`UPDATE t SET a = 1 WHERE nope = 1`, `column "nope" does not exist`},
		{`UPDATE t SET a = nope`, `column "nope" does not exist`},
		{`DELETE FROM t WHERE nope = 1`, `column "nope" does not exist`},
		{`DELETE FROM t WHERE id = 1 RETURNING nope`, `column "nope" does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 2) RETURNING nope`, `column "nope" does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (nope) DO NOTHING`, `column "nope" does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET nope = 1`, `column "nope" of relation "t" does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = excluded.nope`, `column excluded.nope does not exist`},
		{`INSERT INTO t AS x (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = x.nope`, `column x.nope does not exist`},
		{`INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = 1 WHERE t.nope = 1`, `column t.nope does not exist`},
		{`SELECT nope FROM t`, `column "nope" does not exist`},
		{`SELECT t.nope FROM t`, `column t.nope does not exist`},
		{`SELECT "Nope" FROM t`, `column "Nope" does not exist`},
		{`SELECT id FROM t WHERE nope.x = 1 OR id = 2`, `missing FROM-clause entry for table "nope"`},
		{`SELECT id FROM t ORDER BY nope`, `column "nope" does not exist`},
		{`SELECT id FROM t GROUP BY nope`, `column "nope" does not exist`},
		{`SELECT nope FROM t JOIN s ON t.id = s.id`, `column "nope" does not exist`},
		{`SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = nope)`, `column "nope" does not exist`},
		{`SELECT id FROM t WHERE id IN (SELECT nope FROM s)`, `column "nope" does not exist`},
		{`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET nope = s.b`, `column "nope" of relation "t" does not exist`},
		{`MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, nope) VALUES (s.id, s.b)`, `column "nope" of relation "t" does not exist`},
		{`INSERT INTO t SELECT nope FROM s ORDER BY id RETURNING id`, `column "nope" does not exist`},
		{`SELECT EXISTS (SELECT 1 FROM s WHERE s.id = t.nope UNION ALL SELECT 1 FROM s) FROM t`, `column t.nope does not exist`},
	}
	for _, tc := range undefined {
		var p Parser
		var st Statement
		err := p.ParseStatementWithCatalog(context.Background(), &st, tc.sql, catalog)
		var target *UndefinedColumnError
		var missing *MissingFromEntryError
		switch {
		case errors.As(err, &target):
			if target.Msg != tc.msg || !errors.Is(err, ErrUndefinedColumn) {
				t.Errorf("%s: %q, want %q", tc.sql, target.Msg, tc.msg)
			}
		case errors.As(err, &missing):
			if missing.Msg != tc.msg {
				t.Errorf("%s: %q, want %q", tc.sql, missing.Msg, tc.msg)
			}
		default:
			t.Errorf("%s: %v, want %s", tc.sql, err, tc.msg)
		}
	}

	var ambiguous *AmbiguousColumnError
	var p Parser
	var st Statement
	if err := p.ParseStatementWithCatalog(context.Background(), &st, `SELECT id FROM t JOIN s ON t.id = s.id`, catalog); !errors.As(err, &ambiguous) ||
		ambiguous.Msg != `column reference "id" is ambiguous` {
		t.Errorf("ambiguous join column: %v", err)
	}

	for _, sql := range []string{
		`INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = excluded.a + t.a`,
		`SELECT a AS z FROM t ORDER BY z`,
		`SELECT a AS z, COUNT(*) FROM t GROUP BY z`,
		`SELECT profile.team, t.profile.team FROM t`,
		`SELECT "$doc" FROM t`,
		`SELECT b, a FROM t JOIN s ON t.id = s.id`,
		`SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id AND b = a)`,
		`SELECT (SELECT b FROM s WHERE s.id = t.id) FROM t`,
		`SELECT EXISTS (SELECT 1 FROM s WHERE s.id = t.id UNION ALL SELECT 1 FROM s) FROM t`,
		`INSERT INTO t SELECT id, b FROM s ORDER BY id RETURNING id`,
		`WITH c AS (SELECT a AS q FROM t) SELECT q FROM c`,
		`SELECT q FROM (SELECT a AS q FROM t) AS c`,
		`INSERT INTO doc (id, anything) VALUES (1, 2)`,
		`SELECT anything FROM doc`,
		`INSERT INTO unknown (id, anything) VALUES (1, 2)`,
		`UPDATE t SET "$doc" = '{"id":1}' WHERE id = 1`,
		`ALTER TABLE t ADD COLUMN fresh INTEGER`,
		`CREATE INDEX t_fresh ON t (fresh)`,
	} {
		var p Parser
		var st Statement
		if err := p.ParseStatementWithCatalog(context.Background(), &st, sql, catalog); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestPostgreSQLMergeExpressionBinding(t *testing.T) {
	catalog := fakeDeclarations{"t": {"id", "a"}, "s": {"id", "b"}}
	for _, tc := range []struct{ sql, msg string }{
		{`MERGE INTO t USING s ON t.nope = s.id WHEN MATCHED THEN DELETE`, `column t.nope does not exist`},
		{`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND s.nope > 0 THEN DELETE`, `column s.nope does not exist`},
		{`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.nope`, `column s.nope does not exist`},
		{`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = nope`, `column "nope" does not exist`},
		{`MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, s.nope)`, `column s.nope does not exist`},
		{`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = id`, `column reference "id" is ambiguous`},
	} {
		var p Parser
		var st Statement
		err := p.ParseStatementWithCatalog(context.Background(), &st, tc.sql, catalog)
		var undefined *UndefinedColumnError
		var ambiguous *AmbiguousColumnError
		switch {
		case errors.As(err, &undefined) && undefined.Msg == tc.msg:
		case errors.As(err, &ambiguous) && ambiguous.Msg == tc.msg:
		default:
			t.Errorf("%s: %v, want %s", tc.sql, err, tc.msg)
		}
	}
	for _, sql := range []string{
		`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND b > 0 THEN UPDATE SET a = b WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, b)`,
		`MERGE INTO t AS x USING (SELECT 1 AS id) AS q ON x.id = q.id WHEN MATCHED THEN UPDATE SET a = q.anything`,
	} {
		var p Parser
		var st Statement
		if err := p.ParseStatementWithCatalog(context.Background(), &st, sql, catalog); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

// Checked against PostgreSQL 16: a row without a column list may stop early,
// and every row must then have the length of the first.
func TestInsertWithoutColumnList(t *testing.T) {
	catalog := fakeDeclarations{"t": {"id", "a", "b"}}
	for _, tc := range []struct {
		sql     string
		columns int // 0 means refused
	}{
		{`INSERT INTO t VALUES (1, 2, 3)`, 3},
		{`INSERT INTO t VALUES (1, 2), (3, 4)`, 2},
		{`INSERT INTO t VALUES (1)`, 1},
		{`INSERT INTO t VALUES (1 + 1, ?), (3, 4 * 2)`, 2},
		{`INSERT INTO t VALUES (1, 2), (3)`, 0},
		{`INSERT INTO t VALUES (1, 2), (3, 4, 5)`, 0},
		{`INSERT INTO t VALUES (1, 2, 3, 4)`, 0},
		{`INSERT INTO t (id, a, b) VALUES (1, 2)`, 0},
	} {
		var p Parser
		var st Statement
		err := p.ParseStatementWithCatalog(context.Background(), &st, tc.sql, catalog)
		if tc.columns == 0 {
			if err == nil {
				t.Errorf("%s: accepted", tc.sql)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		for _, row := range st.Insert.Rows {
			if len(st.Insert.Columns) != tc.columns || len(row.Values) != tc.columns ||
				row.Exprs != nil && len(row.Exprs) != tc.columns {
				t.Errorf("%s: %d columns, %d values, %d expressions, want %d",
					tc.sql, len(st.Insert.Columns), len(row.Values), len(row.Exprs), tc.columns)
			}
		}
	}
}

func TestWriteTarget(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{`INSERT INTO t VALUES (1, 2)`, "t"},
		{`insert into "T x" (a) values (1)`, "T x"},
		{`UPDATE public.t AS u SET a = 1`, "t"},
		{`/* c */ DELETE FROM t -- x`, "t"},
		{`WITH d AS (DELETE FROM s RETURNING id) INSERT INTO t SELECT id FROM d`, "t"},
		{`WITH d AS (SELECT ')' AS "insert") UPDATE t SET a = 1`, "t"},
		{`SELECT 1`, ""},
		{`WITH d AS (SELECT 1) SELECT * FROM d`, ""},
		{`INSERT t VALUES (1)`, ""},
		{``, ""},
	} {
		got, err := WriteTarget(tc.sql)
		if got != tc.want || (err == nil) != (tc.want != "") {
			t.Errorf("%s: %q, %v, want %q", tc.sql, got, err, tc.want)
		}
	}
}
