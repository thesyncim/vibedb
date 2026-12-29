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

func TestPG18Wave5ShapedLiteralCastErrors(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	run := func(sql string) map[byte]string {
		t.Helper()
		raw := runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, append([]byte(sql), 0)))
		for i := 0; i+5 <= len(raw); {
			typ := raw[i]
			length := int(uint32(raw[i+1])<<24 | uint32(raw[i+2])<<16 | uint32(raw[i+3])<<8 | uint32(raw[i+4]))
			body := raw[i+5 : i+1+length]
			i += 1 + length
			if typ == 'E' {
				fields := make(map[byte]string)
				for len(body) > 0 && body[0] != 0 {
					k := body[0]
					body = body[1:]
					end := 0
					for end < len(body) && body[end] != 0 {
						end++
					}
					fields[k] = string(body[:end])
					body = body[end+1:]
				}
				return fields
			}
		}
		return nil
	}

	// Sequential int8 casts trigger shape caching on the 2nd query and must
	// still report the literal value and caret position on the 3rd query.
	if fields := run(`select '-9223372036854775808'::int8;`); fields != nil {
		t.Fatalf("unexpected error on min int8: %v", fields)
	}
	if fields := run(`select '9223372036854775807'::int8;`); fields != nil {
		t.Fatalf("unexpected error on max int8: %v", fields)
	}
	fields := run(`select '9223372036854775808'::int8;`)
	if fields == nil || fields['C'] != sqlstateNumericValueOutOfRange ||
		fields['M'] != `value "9223372036854775808" is out of range for type bigint` ||
		fields['P'] != "8" {
		t.Fatalf("shaped int8 overflow got %v", fields)
	}

	// Sequential float4 casts: invalid text and float range via shaped plan.
	if fields := run(`select '1'::float4;`); fields != nil {
		t.Fatalf("unexpected error on float4 prime 1: %v", fields)
	}
	if fields := run(`select '2'::float4;`); fields != nil {
		t.Fatalf("unexpected error on float4 prime 2: %v", fields)
	}
	fields = run(`select 'N A N'::float4;`)
	if fields == nil || fields['C'] != sqlstateInvalidTextRepresentation ||
		fields['M'] != `invalid input syntax for type real: "N A N"` ||
		fields['P'] != "8" {
		t.Fatalf("shaped float4 invalid text got %v", fields)
	}
	fields = run(`select '1e400'::float4;`)
	if fields == nil || fields['C'] != sqlstateNumericValueOutOfRange ||
		fields['M'] != `"1e400" is out of range for type real` ||
		fields['P'] != "8" {
		t.Fatalf("shaped float4 range got %v", fields)
	}
}
