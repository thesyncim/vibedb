package pgwire

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func TestPG18Wave5FloatErrorFormatting(t *testing.T) {
	for _, tc := range []struct {
		sql    string
		target string
		want   string
		pos    int
	}{
		{`SELECT 'N A N'::float4;`, "REAL", `invalid input syntax for type real: "N A N"`, 8},
		{`SELECT 'N A N'::float8;`, "DOUBLE PRECISION", `invalid input syntax for type double precision: "N A N"`, 8},
		{`SELECT 'bad'::double precision;`, "DOUBLE PRECISION", `invalid input syntax for type double precision: "bad"`, 8},
	} {
		pg := asPGErrorIn(&query.ScalarInvalidTextError{Pos: 7, Target: tc.target}, tc.sql)
		if pg.code != sqlstateInvalidTextRepresentation || pg.message != tc.want || pg.position != tc.pos {
			t.Fatalf("%s: got (%s, %q, pos=%d), want (22P02, %q, pos=%d)",
				tc.sql, pg.code, pg.message, pg.position, tc.want, tc.pos)
		}
	}

	for _, tc := range []struct {
		sql  string
		typ  sqlast.SQLType
		want string
		pos  int
	}{
		{`SELECT '1e400'::float4;`, sqlast.SQLTypeFloat4, `"1e400" is out of range for type real`, 8},
		{`SELECT '1e400'::float8;`, sqlast.SQLTypeFloat8, `"1e400" is out of range for type double precision`, 8},
		{`SELECT '1e400'::double precision;`, sqlast.SQLTypeFloat8, `"1e400" is out of range for type double precision`, 8},
	} {
		pg := asPGErrorIn(&query.ScalarFloatRangeError{Pos: 7, Type: tc.typ}, tc.sql)
		if pg.code != sqlstateNumericValueOutOfRange || pg.message != tc.want || pg.position != tc.pos {
			t.Fatalf("%s: got (%s, %q, pos=%d), want (22003, %q, pos=%d)",
				tc.sql, pg.code, pg.message, pg.position, tc.want, tc.pos)
		}
	}

	// Single-row INSERT double precision syntax and range errors include literal and caret.
	pg := asPGErrorIn(errStub{code: "22P02", msg: `invalid input syntax for type double precision on column "f1"`}, `INSERT INTO FLOAT8_TBL(f1) VALUES ('')`)
	if pg.message != `invalid input syntax for type double precision: ""` || pg.position != 36 {
		t.Fatalf("insert float syntax mapped to (%q, pos=%d)", pg.message, pg.position)
	}
	pg = asPGErrorIn(errStub{code: "22003", msg: `double precision out of range`}, `INSERT INTO FLOAT8_TBL(f1) VALUES ('10e400')`)
	if pg.message != `"10e400" is out of range for type double precision` || pg.position != 36 {
		t.Fatalf("insert float range mapped to (%q, pos=%d)", pg.message, pg.position)
	}
}
