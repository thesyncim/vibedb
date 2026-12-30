//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"testing"
)

func TestFloatSendAndUnderflowParity(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT float4send('5e-20'::float4);`, `\x1f6c1e4a`},
		{`SELECT float4send('67e14'::float4);`, `\x59be6cea`},
		{`SELECT pg_catalog.float4send('1.17549435e-38'::pg_catalog.real) AS bits;`, `\x00800000`},
		{`SELECT float4send('1.1754944e-38'::float4);`, `\x00800000`},
		{`SELECT float4send('NaN'::float4);`, `\x7fc00000`},
		{`SELECT float8send('2.2250738585072014E-308'::float8);`, `\x0010000000000000`},
		{`SELECT float8send('-0'::double precision);`, `\x8000000000000000`},
		{`SELECT float8send('NaN'::float8);`, `\x7ff8000000000000`},
	} {
		res, ok, err := parseFloatSendCancelable(tc.sql, nil)
		if err != nil || !ok {
			t.Fatalf("%s: ok=%v err=%v", tc.sql, ok, err)
		}
		if res.cols[0].typ != typeBytea {
			t.Fatalf("%s: got oid=%d, want bytea(%d)", tc.sql, res.cols[0].typ.oid, oidBytea)
		}
		if got := res.rows.vals[0]; got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}

	for _, tc := range []struct {
		sql  string
		code string
		msg  string
		pos  int
	}{
		{`SELECT float4send('10e70'::float4);`, sqlstateNumericValueOutOfRange, `"10e70" is out of range for type real`, 19},
		{`SELECT float8send('10e-400'::float8);`, sqlstateNumericValueOutOfRange, `"10e-400" is out of range for type double precision`, 19},
		{`SELECT float4send('xyz'::float4);`, sqlstateInvalidTextRepresentation, `invalid input syntax for type real: "xyz"`, 19},
	} {
		_, ok, err := parseFloatSendCancelable(tc.sql, nil)
		if ok || err == nil {
			t.Fatalf("%s: expected error, got ok=%v err=%v", tc.sql, ok, err)
		}
		pg, isPG := err.(*pgError)
		if !isPG || pg.code != tc.code || pg.message != tc.msg || pg.position != tc.pos {
			t.Fatalf("%s: got %+v, want (%s, %q, pos=%d)", tc.sql, err, tc.code, tc.msg, tc.pos)
		}
	}

	if _, ok, err := parseFloatSendCancelable(`SELECT float4send(col);`, nil); ok || err != nil {
		t.Fatalf("non-literal float4send should fall through: ok=%v err=%v", ok, err)
	}
}

func TestPG18ShapedFloat4InsertAndUnderflow(t *testing.T) {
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

	if f := run(`CREATE TABLE FLOAT4_TBL (f1 float4);`); f != nil {
		t.Fatalf("CREATE failed: %v", f)
	}
	if f := run(`INSERT INTO FLOAT4_TBL(f1) VALUES ('    0.0');`); f != nil {
		t.Fatalf("prime 1 failed: %v", f)
	}
	if f := run(`INSERT INTO FLOAT4_TBL(f1) VALUES ('1004.30   ');`); f != nil {
		t.Fatalf("prime 2 failed: %v", f)
	}
	if f := run(`INSERT INTO FLOAT4_TBL(f1) VALUES ('10e70');`); f == nil ||
		f['C'] != sqlstateNumericValueOutOfRange ||
		f['M'] != `"10e70" is out of range for type real` ||
		f['P'] != "36" {
		t.Fatalf("shaped float4 range got %v", f)
	}
	if f := run(`INSERT INTO FLOAT4_TBL(f1) VALUES ('');`); f == nil ||
		f['C'] != sqlstateInvalidTextRepresentation ||
		f['M'] != `invalid input syntax for type real: ""` ||
		f['P'] != "36" {
		t.Fatalf("shaped float4 syntax got %v", f)
	}
	if f := run(`SELECT '10e-400'::float8;`); f == nil ||
		f['C'] != sqlstateNumericValueOutOfRange ||
		f['M'] != `"10e-400" is out of range for type double precision` ||
		f['P'] != "8" {
		t.Fatalf("float8 underflow got %v", f)
	}
	if f := run(`INSERT INTO FLOAT4_TBL(f1) VALUES ('10e70'::float8);`); f == nil ||
		f['C'] != sqlstateNumericValueOutOfRange ||
		f['M'] != `value out of range: overflow` {
		t.Fatalf("float8->float4 overflow got %v", f)
	}
	if f := run(`INSERT INTO FLOAT4_TBL(f1) VALUES ('10e-70'::float8);`); f == nil ||
		f['C'] != sqlstateNumericValueOutOfRange ||
		f['M'] != `value out of range: underflow` {
		t.Fatalf("float8->float4 underflow got %v", f)
	}
	if f := run(`SELECT float4send(f1) FROM FLOAT4_TBL;`); f != nil {
		t.Fatalf("native float4send(col) failed: %v", f)
	}
	if f := run(`CREATE TABLE FLOAT8_TBL (f1 float8);`); f != nil {
		t.Fatalf("CREATE FLOAT8_TBL failed: %v", f)
	}
	if f := run(`INSERT INTO FLOAT8_TBL(f1) VALUES (0), (-34.84);`); f != nil {
		t.Fatalf("INSERT FLOAT8_TBL failed: %v", f)
	}
	if f := run(`SELECT float8send(f1) FROM FLOAT8_TBL;`); f != nil {
		t.Fatalf("native float8send(col) failed: %v", f)
	}
	if f := run(`SELECT getdatabaseencoding() FROM FLOAT8_TBL LIMIT 1;`); f != nil {
		t.Fatalf("native getdatabaseencoding() in query failed: %v", f)
	}
}
