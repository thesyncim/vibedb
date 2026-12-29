package pgwire

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func TestPG18Wave4ErrorsAndOutputNames(t *testing.T) {
	// Leading literal int8 casts report PG's value-bearing message + caret position.
	for _, tc := range []struct {
		sql  string
		want string
		pos  int
	}{
		{`select '-9223372036854775809'::int8;`, `value "-9223372036854775809" is out of range for type bigint`, 8},
		{`select '9223372036854775808'::int8;`, `value "9223372036854775808" is out of range for type bigint`, 8},
	} {
		err := &query.ScalarIntegerRangeError{Pos: 7, Type: sqlast.SQLTypeInt8}
		pg := asPGErrorIn(err, tc.sql)
		if pg.code != sqlstateNumericValueOutOfRange || pg.message != tc.want || pg.position != tc.pos {
			t.Fatalf("%s: got (%s, %q, pos=%d), want (22003, %q, pos=%d)",
				tc.sql, pg.code, pg.message, pg.position, tc.want, tc.pos)
		}
	}

	// step size cannot equal zero omits LINE position caret.
	pg := asPGErrorIn(&sqlast.ParseError{Msg: "step size cannot equal zero", Pos: 40}, `SELECT * FROM generate_series(1, 10, 0)`)
	if pg.message != "step size cannot equal zero" || pg.position != 0 {
		t.Fatalf("generate_series zero step: got (%q, pos=%d), want (\"step size cannot equal zero\", pos=0)", pg.message, pg.position)
	}

	// Functional float8(q1) output column name is "float8" (unlike q1::float8).
	sel, err := sqlast.Parse(`SELECT float8(q1), q1::float8 FROM int8_tbl`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got := outputName(&sel.Columns[0]); got != "float8" {
		t.Fatalf("float8(q1) output name = %q, want float8", got)
	}
	if got := outputName(&sel.Columns[1]); got != "q1" {
		t.Fatalf("q1::float8 output name = %q, want q1", got)
	}
}
