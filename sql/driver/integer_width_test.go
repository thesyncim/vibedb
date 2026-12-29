package driver_test

import (
	"database/sql"
	"errors"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// integerWidthDB declares the three PostgreSQL integer widths. Every
// expectation below is PostgreSQL 16's answer for the same statements.
func integerWidthDB(t *testing.T, using string) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	mustExec(t, db, `CREATE TABLE w (id INTEGER PRIMARY KEY, a SMALLINT, b INT, c BIGINT, s SERIAL)`+using)
	mustExec(t, db, `INSERT INTO w (id, a, b, c) VALUES (1, 32767, 2147483647, 9223372036854775807)`)
	return db
}

func isNumericRange(err error) bool {
	var coded interface{ SQLState() string }
	if errors.As(err, &coded) && coded.SQLState() == "22003" {
		return true
	}
	return errors.Is(err, query.ErrScalarNumericRange)
}

func TestIntegerWidthsMatchPostgreSQL(t *testing.T) {
	for _, using := range []string{"", " USING columnar"} {
		t.Run("engine"+using, func(t *testing.T) { testIntegerWidths(t, integerWidthDB(t, using)) })
	}
}

func testIntegerWidths(t *testing.T, db *sql.DB) {
	// Assignment: numbers round ties away from zero, text goes through the
	// integer input function, and every value must fit the column.
	mustExec(t, db, `INSERT INTO w (id, a, b, c) VALUES (2, '12', 1.5, 2.5)`)
	mustExec(t, db, `INSERT INTO w (id, a, b, c) VALUES (3, 1e2, ' 7 ', -2.5)`)
	mustExec(t, db, `INSERT INTO w (id, a) VALUES (4, '0x10')`)
	for _, tc := range []struct{ q, want string }{
		{`SELECT id, a, b, c FROM w ORDER BY id`,
			"1|32767|2147483647|9223372036854775807 ; 2|12|2|3 ; 3|100|7|-3 ; 4|16|NULL|NULL"},
		{`SELECT sum(a), sum(b), sum(c), avg(a) FROM w`,
			"32895|2147483656|9223372036854775807|8223.7500000000000000"},
		{`SELECT a / 2, a % 3, -a, abs(-a) FROM w WHERE id = 3`, "50|1|-100|100"},
		{`SELECT sum(c) OVER () FROM w WHERE id = 1`, "9223372036854775807"},
	} {
		got, err := queryRowsText(t, db, tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		if got != tc.want {
			t.Errorf("%s\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
	mustExec(t, db, `INSERT INTO w (id, c) VALUES (5, 9223372036854775807)`)
	if got, err := queryRowsText(t, db, `SELECT sum(c) FROM w`); err != nil || got != "18446744073709551614" {
		t.Errorf("sum(int8) past int8 = %q, %v; want numeric 18446744073709551614", got, err)
	}
	for _, q := range []string{
		`INSERT INTO w (id, a) VALUES (10, 32768)`,
		`INSERT INTO w (id, b) VALUES (10, 2147483648)`,
		`INSERT INTO w (id, c) VALUES (10, 9223372036854775808)`,
		`INSERT INTO w (id, a) VALUES (10, -32768.5)`,
		`INSERT INTO w (id, a) VALUES (10, '40000')`,
		`INSERT INTO w (id, c) VALUES (10, 1e30)`,
		`UPDATE w SET a = a + 1 WHERE id = 1`,
		`UPDATE w SET a = 40000 WHERE id = 2`,
		`SELECT a + a FROM w WHERE id = 1`,
		`SELECT b * 2 FROM w WHERE id = 1`,
		`SELECT c + 1 FROM w WHERE id = 1`,
		`SELECT abs(CAST(-32768 AS smallint))`,
	} {
		var err error
		if strings.HasPrefix(q, "SELECT") {
			_, err = queryRowsText(t, db, q)
		} else {
			_, err = db.Exec(q)
		}
		if !isNumericRange(err) {
			t.Errorf("%s: err = %v, want 22003", q, err)
		}
	}
	for _, q := range []string{
		`INSERT INTO w (id, a) VALUES (10, '1.5')`,
		`INSERT INTO w (id, a) VALUES (10, 'abc')`,
	} {
		var coded interface{ SQLState() string }
		if _, err := db.Exec(q); !errors.As(err, &coded) || coded.SQLState() != "22P02" {
			t.Errorf("%s: err = %v, want 22P02", q, err)
		}
	}
}

func TestUndefinedTypeNameIs42704(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE t (x widget)`)
	var undefined *sqlast.UndefinedTypeError
	if !errors.As(err, &undefined) || undefined.Msg != `type "widget" does not exist` {
		t.Fatalf("err = %v, want type \"widget\" does not exist", err)
	}
	// NUMBER, STRING and TINYINT are documented vibedb aliases.
	mustExec(t, db, `CREATE TABLE a (n NUMBER, s STRING, t TINYINT)`)
	if _, err := db.Exec(`INSERT INTO a (t) VALUES (32768)`); !isNumericRange(err) {
		t.Errorf("TINYINT is smallint: err = %v, want 22003", err)
	}
	if _, err := db.Exec(`CREATE TABLE p (x point)`); err == nil || !strings.Contains(err.Error(), "point") {
		t.Errorf("point: err = %v", err)
	}
}
