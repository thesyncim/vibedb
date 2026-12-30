package pgwire

import (
	"testing"
)

func TestPG18Wave2Fixes(t *testing.T) {
	// Single-literal INSERT error formatting for uuid, time, timetz, and date.
	for _, tc := range []struct {
		sql, code, msg string
		pos            int
	}{
		{
			`INSERT INTO TIME_TBL VALUES ('15:36:39 America/New_York');`,
			"22007",
			`invalid input syntax for type time: "15:36:39 America/New_York"`,
			30,
		},
		{
			`INSERT INTO TIMETZ_TBL VALUES ('15:36:39 America/New_York');`,
			"22007",
			`invalid input syntax for type time with time zone: "15:36:39 America/New_York"`,
			32,
		},
		{
			`INSERT INTO DATE_TBL VALUES ('not-a-date');`,
			"22007",
			`invalid input syntax for type date: "not-a-date"`,
			30,
		},
		{
			`INSERT INTO guid1(guid_field) VALUES('11111111-1111-1111-1111-111111111111F');`,
			"22P02",
			`invalid input syntax for type uuid: "11111111-1111-1111-1111-111111111111F"`,
			38,
		},
	} {
		col := "f1"
		if tc.code == "22P02" {
			col = "guid_field"
		}
		typ := map[string]string{
			"22007": "time",
			"22P02": "uuid",
		}[tc.code]
		switch {
		case tc.pos == 32:
			typ = "time with time zone"
		case tc.msg == `invalid input syntax for type date: "not-a-date"`:
			typ = "date"
		}
		pg := asPGErrorIn(errStub{code: tc.code, msg: `invalid input syntax for type ` + typ + ` on column "` + col + `"`}, tc.sql)
		if pg.message != tc.msg || pg.position != tc.pos {
			t.Errorf("%s: got (%q, pos=%d), want (%q, pos=%d)", tc.sql, pg.message, pg.position, tc.msg, tc.pos)
		}
	}

	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	// Single-literal INSERT on declared TEXT/TIME/TIMETZ tables (via vibedb-ext v0.12.3 + vibeexpr v0.5.1).
	requireWireOK(t, c.query(`CREATE TABLE w2_text (f1 text)`))
	requireWireOK(t, c.query(`INSERT INTO w2_text VALUES ('doh!')`))
	if rows := rowsOf(t, c.query(`SELECT f1 FROM w2_text`)); len(rows) != 1 || string(rows[0][0]) != "doh!" {
		t.Fatalf("w2_text rows = %q", rows)
	}

	requireWireOK(t, c.query(`CREATE TABLE w2_timetz (f1 time(2) with time zone)`))
	requireWireOK(t, c.query(`INSERT INTO w2_timetz VALUES ('04:05:06 PST')`))
	requireWireOK(t, c.query(`INSERT INTO w2_timetz VALUES ('00:01 PDT')`))
	requireWireOK(t, c.query(`INSERT INTO w2_timetz VALUES ('08:08 EDT')`))
	if rows := rowsOf(t, c.query(`SELECT f1 FROM w2_timetz`)); len(rows) != 3 ||
		string(rows[0][0]) != "04:05:06-08" || string(rows[1][0]) != "00:01:00-07" || string(rows[2][0]) != "08:08:00-04" {
		t.Fatalf("w2_timetz rows = %q", rows)
	}

	// Whole-document INSERT continues to work on schemaless tables.
	requireWireOK(t, c.query(`CREATE TABLE w2_docs`))
	requireWireOK(t, c.query(`INSERT INTO w2_docs VALUES ('{"id":"a","v":1}')`))
	if rows := rowsOf(t, c.query(`SELECT id, v FROM w2_docs`)); len(rows) != 1 || string(rows[0][0]) != `"a"` || string(rows[0][1]) != "1" {
		t.Fatalf("w2_docs rows = %q", rows)
	}

	// EXECUTE wrong parameter type matches PG 18.6 wording.
	requireWireOK(t, c.query(`PREPARE w2_q(double precision) AS SELECT $1`))
	msgs := c.query(`EXECUTE w2_q(false)`)
	var got string
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			got = errorFields(m.body)['M']
		}
	}
	want := "parameter $1 of type boolean cannot be coerced to the expected type double precision"
	if got != want {
		t.Fatalf("EXECUTE mismatch msg = %q, want %q", got, want)
	}
}
