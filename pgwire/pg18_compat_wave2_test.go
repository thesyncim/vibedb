package pgwire

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func TestPG18Wave2PGInputErrorInfo(t *testing.T) {
	cases := []struct {
		val, typ string
		wantMsg  string
		wantCode string
		wantErr  bool
	}{
		{"50000", "int2", `value "50000" is out of range for type smallint`, "22003", true},
		{"1000000000000", "int4", `value "1000000000000" is out of range for type integer`, "22003", true},
		{"1 asdf", "int2vector", `invalid input syntax for type smallint: "asdf"`, "22P02", true},
		{"50000", "int2vector", `value "50000" is out of range for type smallint`, "22003", true},
		{"1 2 -3", "int2vector", "", "", false},
	}
	for _, tc := range cases {
		msg, code, hasErr, supported := pgInputErrorInfo(tc.val, tc.typ)
		if !supported || hasErr != tc.wantErr || msg != tc.wantMsg || code != tc.wantCode {
			t.Fatalf("pgInputErrorInfo(%q, %q) = (%q, %q, err=%v, sup=%v), want (%q, %q, err=%v, sup=true)",
				tc.val, tc.typ, msg, code, hasErr, supported, tc.wantMsg, tc.wantCode, tc.wantErr)
		}
	}
}

func TestPG18Wave2ChainedCastOutputNames(t *testing.T) {
	var stmt sqlast.Statement
	var p sqlast.Parser
	if err := p.ParseStatement(&stmt, `SELECT 'a'::"char", '\000'::"char"::text, 'a'::text::"char", c::"char"::text FROM t`); err != nil {
		t.Fatal(err)
	}
	want := []string{"char", "text", "char", "c"}
	for i, w := range want {
		if got := outputName(&stmt.Select.Columns[i]); got != w {
			t.Fatalf("outputName[%d] = %q, want %q", i, got, w)
		}
	}
}

func TestPG18Wave2ErrorFormatting(t *testing.T) {
	// Compile-time IntegerRangeError drops the "sql: 1:13 (offset 12): " prefix.
	_, err := sqlast.Parse(`SELECT int2 '0b1000000000000000'`)
	pg := asPGErrorIn(err, `SELECT int2 '0b1000000000000000'`)
	if pg.code != sqlstateNumericValueOutOfRange || pg.message != `value "0b1000000000000000" is out of range for type smallint` {
		t.Fatalf("IntegerRangeError mapped to (%s, %q)", pg.code, pg.message)
	}

	// Runtime ScalarIntegerRangeError omits LINE position caret.
	pg = asPGErrorIn(&query.ScalarIntegerRangeError{Pos: 12, Type: sqlast.SQLTypeInt2}, `SELECT i.f1 * int2 '2' FROM t`)
	if pg.code != sqlstateNumericValueOutOfRange || pg.message != "smallint out of range" || pg.position != 0 {
		t.Fatalf("ScalarIntegerRangeError mapped to (%s, %q, pos=%d)", pg.code, pg.message, pg.position)
	}

	// Single-row INSERT integer literal formatting keeps sql/driver value-redacting.
	pg = asPGErrorIn(errStub{code: "22P02", msg: `invalid input syntax for type smallint on column "f1"`}, `INSERT INTO INT2_TBL(f1) VALUES ('34.5')`)
	if pg.message != `invalid input syntax for type smallint: "34.5"` || pg.position != 34 {
		t.Fatalf("insert syntax mapped to (%q, pos=%d)", pg.message, pg.position)
	}
	pg = asPGErrorIn(errStub{code: "22003", msg: `smallint out of range`}, `INSERT INTO INT2_TBL(f1) VALUES ('100000')`)
	if pg.message != `value "100000" is out of range for type smallint` || pg.position != 34 {
		t.Fatalf("insert range mapped to (%q, pos=%d)", pg.message, pg.position)
	}
}

type errStub struct{ code, msg string }

func (e errStub) Error() string    { return e.msg }
func (e errStub) SQLState() string { return e.code }
