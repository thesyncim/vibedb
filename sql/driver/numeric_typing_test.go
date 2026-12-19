package driver_test

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// numericTypingDB is the fixture every numeric typing test shares. The
// engine stores every integer family as int8, so the PostgreSQL reference
// table declares a and b BIGINT:
//
//	CREATE TABLE t (id int PRIMARY KEY, a bigint, b bigint, d numeric, g text, f float8);
//	INSERT INTO t VALUES (1,1,4,1.50,'b',0.5), (2,2,6,20,'a',1.5),
//	                     (3,3,2,3,'c',2), (4,-7,2,NULL,NULL,NULL);
func numericTypingDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	mustExec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, d NUMERIC, g TEXT, f DOUBLE PRECISION)`)
	mustExec(t, db, `INSERT INTO t (id, a, b, d, g, f) VALUES
		(1, 1, 4, 1.50, 'b', 0.5), (2, 2, 6, 20, 'a', 1.5),
		(3, 3, 2, 3, 'c', 2), (4, -7, 2, NULL, NULL, NULL)`)
	return db
}

// queryRowsText renders every row as "c1|c2|..." and joins rows with " ; ".
func queryRowsText(t *testing.T, db *sql.DB, q string) (string, error) {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return "", err
	}
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return "", err
		}
		parts := make([]string, len(cols))
		for i, v := range vals {
			if v.Valid {
				parts[i] = v.String
			} else {
				parts[i] = "NULL"
			}
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return strings.Join(out, " ; "), rows.Err()
}

// TestIntegerDivisionMatchesPostgreSQL pins PostgreSQL 16's output for
// integer-typed / and %, which truncate toward zero because both operand
// types are integers, whatever the values.
func TestIntegerDivisionMatchesPostgreSQL(t *testing.T) {
	db := numericTypingDB(t)
	for _, tc := range []struct{ q, want string }{
		{`SELECT 10/4, 7/2, -7/2, 7%3, -7%3`, "2|3|-3|1|-1"},
		{`SELECT a/b, a%b FROM t ORDER BY id`, "0|1 ; 0|2 ; 1|1 ; -3|-1"},
		{`SELECT COALESCE(a, 0)/2 FROM t ORDER BY id`, "0 ; 1 ; 1 ; -3"},
		{`SELECT CASE WHEN a > 0 THEN a ELSE 0 END / 2 FROM t ORDER BY id`, "0 ; 1 ; 1 ; 0"},
		{`SELECT x/2 FROM (SELECT a AS x FROM t) s ORDER BY x`, "-3 ; 0 ; 1 ; 1"},
		{`WITH c AS (SELECT a*3 AS y FROM t) SELECT y/4 FROM c ORDER BY y`, "-5 ; 0 ; 1 ; 2"},
		{`SELECT a/b FROM t WHERE a/b > 0 ORDER BY id`, "1"},
		{`SELECT 2.7::int, (-2.5)::int, 2.5::int, CAST(2.7 AS integer), '12'::int`, "3|-3|3|3|12"},
		{`SELECT 2147483647::bigint + 1`, "2147483648"},
	} {
		got, err := queryRowsText(t, db, tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		if got != tc.want {
			t.Errorf("%s = %s, want %s", tc.q, got, tc.want)
		}
	}
}

// TestIntegerOverflowAndZeroDivisorMatchPostgreSQL pins the SQLSTATE class of
// PostgreSQL's integer operator errors.
func TestIntegerOverflowAndZeroDivisorMatchPostgreSQL(t *testing.T) {
	db := numericTypingDB(t)
	for _, tc := range []struct {
		q    string
		want error
		text string
	}{
		{`SELECT 2147483647 + 1`, query.ErrScalarNumericRange, "integer out of range"},
		{`SELECT 9223372036854775807 + 1`, query.ErrScalarNumericRange, "bigint out of range"},
		{`SELECT -2147483648 / -1`, query.ErrScalarNumericRange, "integer out of range"},
		{`SELECT (-32768)::int2 / (-1)::int2`, query.ErrScalarNumericRange, "smallint out of range"},
		{`SELECT 1/0`, query.ErrScalarDivisionByZero, "division"},
		{`SELECT 5 % 0`, query.ErrScalarDivisionByZero, "division"},
		{`SELECT a/0 FROM t`, query.ErrScalarDivisionByZero, "division"},
	} {
		_, err := queryRowsText(t, db, tc.q)
		if !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.text) {
			t.Errorf("%s: error %v, want %v containing %q", tc.q, err, tc.want, tc.text)
		}
	}
}

// TestNumericOperandsDivideAsNumeric keeps int/numeric, numeric/int, and a
// NUMERIC column holding a whole number on numeric division.
func TestNumericOperandsDivideAsNumeric(t *testing.T) {
	db := numericTypingDB(t)
	for _, q := range []string{
		`SELECT 10/4.0`,
		`SELECT 10.0/4`,
		`SELECT 10::numeric/4`,
		`SELECT d/8 FROM t WHERE id = 2`,
	} {
		got, err := queryRowsText(t, db, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if !strings.HasPrefix(got, "2.5") {
			t.Errorf("%s = %s, want numeric 2.5…", q, got)
		}
	}
}

// TestIntegerExpressionColumnTypes reports PostgreSQL's result types through
// database/sql: integer arithmetic keeps its width, numeric stays numeric.
func TestIntegerExpressionColumnTypes(t *testing.T) {
	db := numericTypingDB(t)
	rows, err := db.Query(`SELECT 10/4, a/b, a/2.0, 1::int2 + 1::int2 FROM t WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ct := range types {
		got = append(got, ct.DatabaseTypeName())
	}
	if want := "INTEGER BIGINT NUMERIC SMALLINT"; strings.Join(got, " ") != want {
		t.Fatalf("column types = %v, want %s", got, want)
	}
	if !rows.Next() {
		t.Fatal("no row")
	}
	var a, b int64
	var c string
	var d int64
	if err := rows.Scan(&a, &b, &c, &d); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(a, b, d) != "2 0 2" {
		t.Fatalf("values = %d %d %d", a, b, d)
	}
}
