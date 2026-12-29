package driver

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestPG18Wave2ValuesRounding(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	scanInts := func(q string) []int64 {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer rows.Close()
		var out []int64
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("scan %q: %v", q, err)
			}
			out = append(out, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}

	gotFloat := scanInts(`SELECT x::int2 FROM (VALUES (-2.5::float8), (-1.5::float8), (-0.5::float8), (0.0::float8), (0.5::float8), (1.5::float8), (2.5::float8)) t(x)`)
	wantFloat := []int64{-2, -2, 0, 0, 0, 2, 2}
	if !reflect.DeepEqual(gotFloat, wantFloat) {
		t.Fatalf("float8->int2 = %v, want %v", gotFloat, wantFloat)
	}

	gotNum := scanInts(`SELECT x::int2 FROM (VALUES (-2.5::numeric), (-1.5::numeric), (-0.5::numeric), (0.0::numeric), (0.5::numeric), (1.5::numeric), (2.5::numeric)) t(x)`)
	wantNum := []int64{-3, -2, -1, 0, 1, 2, 3}
	if !reflect.DeepEqual(gotNum, wantNum) {
		t.Fatalf("numeric->int2 = %v, want %v", gotNum, wantNum)
	}
}

func TestPG18Wave2ColumnAliasArityError(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_alias (f1 int2)`); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		query string
		want  string
	}{
		{`SELECT * FROM t_alias AS f(a, b)`, `table "f" has 1 columns available but 2 columns specified`},
		{`SELECT * FROM (TABLE t_alias) AS s (a, b)`, `table "s" has 1 columns available but 2 columns specified`},
	} {
		rows, err := db.QueryContext(ctx, tc.query)
		if rows != nil {
			rows.Close()
		}
		var stateErr interface{ SQLState() string }
		if !errors.As(err, &stateErr) || stateErr.SQLState() != "42P10" {
			t.Fatalf("%q error = %T %v, want SQLSTATE 42P10", tc.query, err, err)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%q error = %q, want %q", tc.query, err.Error(), tc.want)
		}
	}
}
