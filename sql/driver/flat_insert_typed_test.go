package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/scanner"
)

func TestFlatInsertDirectPlanEligibilityAndParity(t *testing.T) {
	cases := []struct {
		name    string
		ddl     string
		sql     string
		wantOK  bool
		wantErr bool
	}{
		{"plain", `CREATE TABLE plain (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`, `INSERT INTO plain (id, grp, qty) VALUES ('k1', 'g1', 1)`, true, false},
		{"checked", `CREATE TABLE checked (id TEXT PRIMARY KEY, grp TEXT NOT NULL DEFAULT 'none', qty INTEGER CHECK (qty > 0))`, `INSERT INTO checked (id, qty) VALUES ('k1', 1)`, true, false},
		{"timestamp", `CREATE TABLE ts (id TEXT PRIMARY KEY, t TIMESTAMP)`, `INSERT INTO ts (id, t) VALUES ('k1', '2020-01-01')`, true, false},
		{"generated", `CREATE TABLE g (id TEXT PRIMARY KEY, qty INTEGER, d INTEGER GENERATED ALWAYS AS (qty * 2) STORED)`, `INSERT INTO g (id, qty) VALUES ('k1', 2)`, false, false},
		{"json", `CREATE TABLE j (id TEXT PRIMARY KEY, data JSONB)`, `INSERT INTO j (id, data) VALUES ('k1', '{}')`, true, false},
		{"identity", `CREATE TABLE idt (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v TEXT)`, `INSERT INTO idt (id, v) VALUES (1, 'a')`, false, true},
		{"html_special", `CREATE TABLE h (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`, `INSERT INTO h (id, grp, qty) VALUES ('k1', 'a<b>c&d"e', 1)`, true, false},
		{"null_string_lit", `CREATE TABLE n (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`, `INSERT INTO n (id, grp, qty) VALUES ('k1', 'null', 1)`, true, false},
		{"negative_zero", `CREATE TABLE z (id TEXT PRIMARY KEY, qty INTEGER)`, `INSERT INTO z (id, qty) VALUES ('k1', -0)`, true, false},
		{"float_into_int", `CREATE TABLE fi (id TEXT PRIMARY KEY, qty INTEGER)`, `INSERT INTO fi (id, qty) VALUES ('k1', 1.6)`, true, false},
		{"int4_overflow", `CREATE TABLE ov (id TEXT PRIMARY KEY, qty INTEGER)`, `INSERT INTO ov (id, qty) VALUES ('k1', 2147483648)`, true, true},
		{"check_violation", `CREATE TABLE ck (id TEXT PRIMARY KEY, grp TEXT DEFAULT 'none', qty INTEGER CHECK (qty > 0))`, `INSERT INTO ck (id, qty) VALUES ('k1', -5)`, true, true},
		{"bool_and_null", `CREATE TABLE bn (id TEXT PRIMARY KEY, ok BOOLEAN, note TEXT)`, `INSERT INTO bn (id, ok, note) VALUES ('k1', true, NULL)`, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := insertRowsConstraints(t, tc.ddl)
			var parser sqlast.Parser
			var stmt sqlast.Statement
			if err := parser.ParseStatement(&stmt, tc.sql); err != nil {
				t.Fatal(err)
			}
			var layout query.InsertFlatLayout
			enc := NewFlatInsertEncoder(&layout, stmt.Insert, c)
			rows := c.InsertRows(len(stmt.Insert.Rows), stmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
			var plan FlatInsertPlan
			enc.compileDirectPlan(&plan, rows.meta, rows.schema)
			if plan.ok != tc.wantOK {
				t.Fatalf("direct.ok = %v, want %v", plan.ok, tc.wantOK)
			}
			plan.Reset()
			var buf1, buf2 []byte
			_, got, err1 := rows.PrepareFlatInto(buf1, &enc, &plan, &stmt.Insert.Rows[0], nil, true)
			refused1 := rows.Refused()
			buf2, err2 := enc.EncodeInto(buf2, &stmt.Insert.Rows[0], nil, 1<<16)
			var want []byte
			if err2 == nil {
				want, err2 = rows.Prepare(buf2, true)
			}
			refused2 := rows.Refused()
			if tc.wantErr {
				if err1 == nil || err2 == nil {
					t.Fatalf("expected error: got err1=%v err2=%v", err1, err2)
				}
				if refused1 != refused2 || err1.Error() != err2.Error() {
					t.Fatalf("error mismatch: got (%v, refused=%v), want (%v, refused=%v)", err1, refused1, err2, refused2)
				}
				return
			}
			if err1 != nil || err2 != nil {
				t.Fatalf("unexpected error: err1=%v err2=%v", err1, err2)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got %s, want %s", got, want)
			}
		})
	}
}

func TestFlatInsertDirectPlanWithStoreSchema(t *testing.T) {
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root: store.SchemaObject,
		Fields: []store.SchemaField{
			{Path: "/id", Types: store.SchemaString, Required: true},
			{Path: "/grp", Types: store.SchemaString, Required: true},
			{Path: "/qty", Types: store.SchemaInteger | store.SchemaNull},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	c := insertRowsConstraints(t, `CREATE TABLE checked (id TEXT PRIMARY KEY, grp TEXT NOT NULL DEFAULT 'none', qty INTEGER CHECK (qty > 0))`)
	c.schema = schema
	var parser sqlast.Parser
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, `INSERT INTO checked (id, qty) VALUES ('k1', 7)`); err != nil {
		t.Fatal(err)
	}
	var layout query.InsertFlatLayout
	enc := NewFlatInsertEncoder(&layout, stmt.Insert, c)
	rows := c.InsertRows(1, stmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
	var plan FlatInsertPlan
	var buf []byte
	buf, got, err := rows.PrepareFlatInto(buf, &enc, &plan, &stmt.Insert.Rows[0], nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.ok {
		t.Fatal("expected direct plan to be eligible")
	}
	if string(got) != `{"grp":"none","id":"k1","qty":7}` {
		t.Fatalf("got %s", got)
	}
	// A null key falls back cleanly and reports SchemaViolationError.
	var badParser sqlast.Parser
	var badStmt sqlast.Statement
	if err := badParser.ParseStatement(&badStmt, `INSERT INTO checked (id, qty) VALUES (NULL, 7)`); err != nil {
		t.Fatal(err)
	}
	enc = NewFlatInsertEncoder(&layout, badStmt.Insert, c)
	plan.Reset()
	var schemaErr *store.SchemaViolationError
	if _, _, err := rows.PrepareFlatInto(buf[:0], &enc, &plan, &badStmt.Insert.Rows[0], nil, true); !errors.As(err, &schemaErr) {
		t.Fatalf("expected SchemaViolationError, got %v", err)
	}
	// Warmed allocation check on valid row.
	enc = NewFlatInsertEncoder(&layout, stmt.Insert, c)
	plan.Reset()
	buf = make([]byte, 0, 128)
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(200, func() {
			plan.Reset()
			var err error
			if buf, _, err = rows.PrepareFlatInto(buf[:0], &enc, &plan, &stmt.Insert.Rows[0], nil, true); err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	}
}

func TestParseFastCanonicalTimestampParityAndZeroAllocs(t *testing.T) {
	cases := []struct {
		in         string
		wantOKTZ   bool
		wantOKNoTZ bool
	}{
		{"2026-01-15", true, true},
		{"1999-12-31", true, true},
		{"2000-02-29", true, true},
		{"2024-02-29", true, true},
		{"1900-02-29", false, false},
		{"2023-02-29", false, false},
		{"0000-01-01T00:00:00Z", false, false},
		{"0001-01-01T00:00:00Z", true, true},
		{"9999-12-31T23:59:59.999999Z", true, true},
		{"0000-01-01T00:00:00+01:00", false, false},
		{"0001-01-01T00:00:00+01:00", false, true},
		{"9999-12-31T23:59:59-01:00", false, true},
		{"2026-01-15T12:34:56Z", true, true},
		{"2026-01-15T12:34:56.1Z", true, true},
		{"2026-01-15T12:34:56.123456Z", true, true},
		{"2026-01-15T12:34:56.1234567Z", false, false},
		{"2026-01-15T12:34:56.123456789Z", false, false},
		{"2026-01-15 12:34:56+00", true, true},
		{"2026-01-15 12:34:56.5-05", true, true},
		{"2000-01-01T00:30:00+02:00", true, true},
		{"1999-12-31 23:30:00.987654-02:30", true, true},
		{"2026-01-15 12:34:56", true, true},
		{"2026-01-15T12:34:56", true, true},
		{"2026-01-15T12:34:56.1234567890Z", false, false},
		{"2026-01-15T12:34:56.", false, false},
		{"2026-01-15T12:34:56+24:00", false, false},
		{"2026-01-15T12:34:56+05:60", false, false},
		{"2026-01-15T12:34:56+0530", false, false},
		{"2026-01-15 12:34:56 UTC", false, false},
		{" 2026-01-15T12:34:56Z", false, false},
		{"2026-01-15T12:34:56Z ", false, false},
		{"2026-13-01T00:00:00Z", false, false},
		{"2026-04-31T00:00:00Z", false, false},
		{"2026-01-01T24:00:00Z", false, false},
		{"infinity", false, false},
		{"-infinity", false, false},
		{"not-a-timestamp", false, false},
	}
	var dst [64]byte
	for _, tc := range cases {
		for _, withTZ := range []bool{true, false} {
			kind := sqlast.TimestampTypeNoTZ
			wantOKCase := tc.wantOKNoTZ
			if withTZ {
				kind = sqlast.TimestampTypeWithTZ
				wantOKCase = tc.wantOKTZ
			}
			got, ok := parseFastCanonicalTimestamp(dst[:0], []byte(tc.in), withTZ)
			if ok != wantOKCase {
				t.Fatalf("parseFastCanonicalTimestamp(%q, withTZ=%v) ok=%v, want %v (got=%q)", tc.in, withTZ, ok, wantOKCase, got)
			}
			if !ok {
				continue
			}
			want, wantOK := sqlast.CanonicalizeTimestampForKind(tc.in, kind)
			if !wantOK || string(got) != want {
				t.Fatalf("parseFastCanonicalTimestamp(%q, withTZ=%v) = %q, want %q (ok=%v)", tc.in, withTZ, got, want, wantOK)
			}
		}
	}

	raw := []byte("2026-01-15 12:34:56.123456+02:00")
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(200, func() {
			out, ok := parseFastCanonicalTimestamp(dst[:0], raw, true)
			if !ok || len(out) != 27 {
				t.Fatalf("unexpected result: ok=%v out=%q", ok, out)
			}
		}); allocs != 0 {
			t.Fatalf("parseFastCanonicalTimestamp allocs=%v, want 0", allocs)
		}
	}
}

func TestCoerceTypedColumnsAtIntoZeroAllocs(t *testing.T) {
	c := insertRowsConstraints(t, `CREATE TABLE events (id BIGINT PRIMARY KEY, val DOUBLE PRECISION, label TEXT, flag BOOLEAN, ts TIMESTAMPTZ)`)
	doc := []byte(`{"flag":true,"id":42,"label":"ok","ts":"2026-01-15 12:34:56+00","val":3.5}`)
	want := `{"flag":true,"id":42,"label":"ok","ts":"2026-01-15T12:34:56.000000Z","val":3.5}`
	dst := make([]byte, 0, 128)
	out, err := coerceTypedColumnsAtInto(dst, doc, c.meta, 1<<16, time.Time{})
	if err != nil || string(out) != want {
		t.Fatalf("coerceTypedColumnsAtInto = %q, %v; want %q", out, err, want)
	}
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(200, func() {
			var err error
			out, err = coerceTypedColumnsAtInto(dst[:0], doc, c.meta, 1<<16, time.Time{})
			if err != nil || len(out) != len(want) {
				t.Fatalf("err=%v out=%q", err, out)
			}
		}); allocs != 0 {
			t.Fatalf("coerceTypedColumnsAtInto warm allocs=%v, want 0", allocs)
		}
	}
}

func TestFlatInsertDirectPlanTimestampAndPointers(t *testing.T) {
	c := insertRowsConstraints(t, `CREATE TABLE events (id BIGINT PRIMARY KEY, val DOUBLE PRECISION, label TEXT, flag BOOLEAN, ts TIMESTAMPTZ)`)
	var parser sqlast.Parser
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, `INSERT INTO events (id, val, label, flag, ts) VALUES (?, ?, ?, ?, ?)`); err != nil {
		t.Fatal(err)
	}
	var layout query.InsertFlatLayout
	enc := NewFlatInsertEncoder(&layout, stmt.Insert, c)
	rows := c.InsertRows(1, stmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
	var plan FlatInsertPlan

	id := int64(99)
	val := 12.25
	label := "alpha_0123456789"
	flag := true
	ts := "2026-01-15 12:34:56.123456+02:00"
	args := []any{&id, &val, &label, &flag, &ts}
	buf1 := make([]byte, 0, 128)
	buf2 := make([]byte, 0, 128)

	buf1, got, err := rows.PrepareFlatInto(buf1[:0], &enc, &plan, &stmt.Insert.Rows[0], args, true)
	if err != nil || !plan.ok {
		t.Fatalf("PrepareFlatInto ok=%v err=%v", plan.ok, err)
	}
	buf2, err = enc.EncodeInto(buf2[:0], &stmt.Insert.Rows[0], args, 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	want, err := rows.Prepare(buf2, true)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %s, want %s", got, want)
	}

	// Verify NULLs and invalid timestamp fallback parity.
	nullArgs := []any{&id, nil, nil, nil, nil}
	buf1, gotNull, err := rows.PrepareFlatInto(buf1[:0], &enc, &plan, &stmt.Insert.Rows[0], nullArgs, true)
	if err != nil {
		t.Fatalf("null PrepareFlatInto: %v", err)
	}
	if string(gotNull) != `{"flag":null,"id":99,"label":null,"ts":null,"val":null}` {
		t.Fatalf("null got=%s", gotNull)
	}
	badTS := "not-a-ts"
	badArgs := []any{&id, &val, &label, &flag, &badTS}
	if _, _, err := rows.PrepareFlatInto(buf1[:0], &enc, &plan, &stmt.Insert.Rows[0], badArgs, true); err == nil {
		t.Fatal("expected error for invalid timestamp")
	}

	// Verify warm zero-alloc direct path.
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(200, func() {
			var err error
			if buf1, _, err = rows.PrepareFlatInto(buf1[:0], &enc, &plan, &stmt.Insert.Rows[0], args, true); err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("PrepareFlatInto timestamp+ptr warm allocs=%v, want 0", allocs)
		}
	}
}

func TestFlatInsertDirectPlanUUIDAndJSONB(t *testing.T) {
	c := insertRowsConstraints(t, `CREATE TABLE sfu (id UUID PRIMARY KEY, doc JSONB NOT NULL, opt JSON)`)
	var parser sqlast.Parser
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, `INSERT INTO sfu (id, doc, opt) VALUES (?, ?, ?)`); err != nil {
		t.Fatal(err)
	}
	var layout query.InsertFlatLayout
	enc := NewFlatInsertEncoder(&layout, stmt.Insert, c)
	rows := c.InsertRows(1, stmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
	var plan FlatInsertPlan

	cases := []struct {
		name    string
		args    []any
		wantErr bool
		wantDoc string
	}{
		{
			name:    "canonical_string_and_bytes",
			args:    []any{"286e7e01-f960-413c-a170-4bd635df00f2", []byte(`{"a":1,"b":"ok"}`), `["x","y"]`},
			wantDoc: `{"doc":{"a":1,"b":"ok"},"id":"286e7e01-f960-413c-a170-4bd635df00f2","opt":["x","y"]}`,
		},
		{
			name:    "canonical_null_json",
			args:    []any{[]byte("286e7e01-f960-413c-a170-4bd635df00f2"), `{"k":[true,false,null,0]}`, nil},
			wantDoc: `{"doc":{"k":[true,false,null,0]},"id":"286e7e01-f960-413c-a170-4bd635df00f2","opt":null}`,
		},
		{
			name:    "uppercase_uuid_fallback",
			args:    []any{"286E7E01-F960-413C-A170-4BD635DF00F2", `{"a":1}`, nil},
			wantDoc: `{"doc":{"a":1},"id":"286e7e01-f960-413c-a170-4bd635df00f2","opt":null}`,
		},
		{
			name:    "noncanonical_jsonb_whitespace_unsorted_dup",
			args:    []any{"286e7e01-f960-413c-a170-4bd635df00f2", `{ "b": 2, "a": 1, "b": 3 }`, `{ "z": 1, "a": 2 }`},
			wantDoc: `{"doc":{"a":1,"b":3},"id":"286e7e01-f960-413c-a170-4bd635df00f2","opt":{"a":2,"z":1}}`,
		},
		{
			name:    "invalid_uuid",
			args:    []any{"not-a-uuid", `{"a":1}`, nil},
			wantErr: true,
		},
		{
			name:    "invalid_jsonb",
			args:    []any{"286e7e01-f960-413c-a170-4bd635df00f2", `{"a":}`, nil},
			wantErr: true,
		},
		{
			name:    "null_not_null_jsonb",
			args:    []any{"286e7e01-f960-413c-a170-4bd635df00f2", nil, nil},
			wantErr: true,
		},
		{
			name:    "string_scalar_jsonb_fallback",
			args:    []any{"286e7e01-f960-413c-a170-4bd635df00f2", "hello", nil},
			wantDoc: `{"doc":"hello","id":"286e7e01-f960-413c-a170-4bd635df00f2","opt":null}`,
		},
	}

	buf1 := make([]byte, 0, 256)
	buf2 := make([]byte, 0, 256)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []byte
			var err1 error
			buf1, got, err1 = rows.PrepareFlatInto(buf1[:0], &enc, &plan, &stmt.Insert.Rows[0], tc.args, true)
			if !plan.ok {
				t.Fatal("expected UUID+JSONB direct plan to be eligible")
			}
			buf2, err2 := enc.EncodeInto(buf2[:0], &stmt.Insert.Rows[0], tc.args, 1<<16)
			var want []byte
			if err2 == nil {
				want, err2 = rows.Prepare(buf2, true)
			}
			if tc.wantErr {
				if err1 == nil || err2 == nil {
					t.Fatalf("expected error: err1=%v err2=%v", err1, err2)
				}
				if err1.Error() != err2.Error() {
					t.Fatalf("error mismatch: got %v, want %v", err1, err2)
				}
				return
			}
			if err1 != nil || err2 != nil {
				t.Fatalf("unexpected error: err1=%v err2=%v", err1, err2)
			}
			if !bytes.Equal(got, want) || string(got) != tc.wantDoc {
				t.Fatalf("got=%s want=%s expected=%s", got, want, tc.wantDoc)
			}
		})
	}

	// Verify warm zero-alloc direct path for canonical UUID + JSONB string/[]byte.
	canonArgs := []any{"286e7e01-f960-413c-a170-4bd635df00f2", []byte(`{"a":1,"b":"ok"}`), `["x","y"]`}
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(200, func() {
			var err error
			if buf1, _, err = rows.PrepareFlatInto(buf1[:0], &enc, &plan, &stmt.Insert.Rows[0], canonArgs, true); err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("PrepareFlatInto UUID+JSONB warm allocs=%v, want 0", allocs)
		}
	}

	// Verify "null" string literal on JSON column falls back and matches full path.
	var litStmt sqlast.Statement
	if err := parser.ParseStatement(&litStmt, `INSERT INTO sfu (id, doc, opt) VALUES ('286e7e01-f960-413c-a170-4bd635df00f2', '{}', 'null')`); err != nil {
		t.Fatal(err)
	}
	litEnc := NewFlatInsertEncoder(&layout, litStmt.Insert, c)
	var litPlan FlatInsertPlan
	_, gotLit, err1 := rows.PrepareFlatInto(buf1[:0], &litEnc, &litPlan, &litStmt.Insert.Rows[0], nil, true)
	buf2, err2 := litEnc.EncodeInto(buf2[:0], &litStmt.Insert.Rows[0], nil, 1<<16)
	var wantLit []byte
	if err2 == nil {
		wantLit, err2 = rows.Prepare(buf2, true)
	}
	if err1 != nil || err2 != nil || !bytes.Equal(gotLit, wantLit) {
		t.Fatalf("null string lit mismatch: got=%s (%v) want=%s (%v)", gotLit, err1, wantLit, err2)
	}
}

func BenchmarkParseFastCanonicalTimestamp(b *testing.B) {
	in := "2026-01-15 12:34:56.123456+02:00"
	raw := []byte(in)
	var dst [64]byte
	b.Run("LegacyTimeParse", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := sqlast.CanonicalizeTimestampForKind(in, sqlast.TimestampTypeWithTZ); !ok {
				b.Fatal("bad")
			}
		}
	})
	b.Run("FastASCII", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := parseFastCanonicalTimestamp(dst[:0], raw, true); !ok {
				b.Fatal("bad")
			}
		}
	})
}

func BenchmarkCoerceTypedColumnsTimestamp(b *testing.B) {
	c := insertRowsConstraints(b, `CREATE TABLE events (id BIGINT PRIMARY KEY, val DOUBLE PRECISION, label TEXT, flag BOOLEAN, ts TIMESTAMPTZ)`)
	doc := []byte(`{"flag":true,"id":42,"label":"ok","ts":"2026-01-15 12:34:56+00","val":3.5}`)
	dst := make([]byte, 0, 128)
	b.Run("OwnedOut", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := coerceTypedColumnsAt(doc, c.meta, 1<<16, time.Time{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("IntoScratch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := coerceTypedColumnsAtInto(dst[:0], doc, c.meta, 1<<16, time.Time{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkFlatInsertDirectTypedRow(b *testing.B) {
	c := insertRowsConstraints(b, `CREATE TABLE events (id BIGINT PRIMARY KEY, val DOUBLE PRECISION, label TEXT, flag BOOLEAN, ts TIMESTAMPTZ)`)
	var parser sqlast.Parser
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, `INSERT INTO events (id, val, label, flag, ts) VALUES (?, ?, ?, ?, ?)`); err != nil {
		b.Fatal(err)
	}
	var layout query.InsertFlatLayout
	enc := NewFlatInsertEncoder(&layout, stmt.Insert, c)
	rows := c.InsertRows(1, stmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
	var plan FlatInsertPlan
	id := int64(99)
	val := 12.25
	label := "alpha_0123456789"
	flag := true
	ts := "2026-01-15 12:34:56.123456+02:00"
	args := []any{&id, &val, &label, &flag, &ts}
	buf := make([]byte, 0, 256)

	b.Run("EncodeIntoAndPrepare", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			buf, err = enc.EncodeInto(buf[:0], &stmt.Insert.Rows[0], args, 1<<16)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = rows.Prepare(buf, true); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("PrepareFlatIntoDirect", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			buf, _, err = rows.PrepareFlatInto(buf[:0], &enc, &plan, &stmt.Insert.Rows[0], args, true)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestFlatInsertDirectPlanFloat4RoundingAndSimpleInsertValidation(t *testing.T) {
	c := insertRowsConstraints(t, `CREATE TABLE flt4 (id BIGINT PRIMARY KEY, r REAL, f4 FLOAT4)`)
	vals := []struct {
		v    int64
		want string
	}{
		{0, "0"},
		{42, "42"},
		{999999, "999999"},
		{-999999, "-999999"},
		{1000000, "1e+06"},
		{-1000000, "-1e+06"},
		{16777216, "1.6777216e+07"},
		{16777217, "1.6777216e+07"},
		{-16777217, "-1.6777216e+07"},
		{9223372036854775807, "9.223372e+18"},
	}

	var parser sqlast.Parser
	var paramStmt sqlast.Statement
	if err := parser.ParseStatement(&paramStmt, `INSERT INTO flt4 (id, r, f4) VALUES (?, ?, ?)`); err != nil {
		t.Fatal(err)
	}
	var layout query.InsertFlatLayout
	paramEnc := NewFlatInsertEncoder(&layout, paramStmt.Insert, c)
	rows := c.InsertRows(1, paramStmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
	var paramPlan FlatInsertPlan
	buf1 := make([]byte, 0, 128)
	buf2 := make([]byte, 0, 128)

	for _, tc := range vals {
		wantNum := string(pginput.AppendFloat4(nil, float32(tc.v)))
		if wantNum != tc.want {
			t.Fatalf("pginput.AppendFloat4(float32(%d)) = %q, want %q", tc.v, wantNum, tc.want)
		}
		wantDoc := fmt.Sprintf(`{"f4":%s,"id":1,"r":%s}`, tc.want, tc.want)

		// Parameterized int64 path
		args := []any{int64(1), tc.v, tc.v}
		var got []byte
		var err error
		buf1, got, err = rows.PrepareFlatInto(buf1[:0], &paramEnc, &paramPlan, &paramStmt.Insert.Rows[0], args, true)
		if err != nil {
			t.Fatalf("param v=%d: %v", tc.v, err)
		}
		buf2, err = paramEnc.EncodeInto(buf2[:0], &paramStmt.Insert.Rows[0], args, 1<<16)
		if err != nil {
			t.Fatalf("param EncodeInto v=%d: %v", tc.v, err)
		}
		want, err := rows.Prepare(buf2, true)
		if err != nil {
			t.Fatalf("param Prepare v=%d: %v", tc.v, err)
		}
		if !bytes.Equal(got, want) || string(got) != wantDoc {
			t.Fatalf("param v=%d: got=%s want=%s expected=%s", tc.v, got, want, wantDoc)
		}

		// Literal SQL path (use a fresh parser so paramStmt's arena-backed Values slice is not overwritten)
		var litParser sqlast.Parser
		litSQL := fmt.Sprintf(`INSERT INTO flt4 (id, r, f4) VALUES (1, %d, %d)`, tc.v, tc.v)
		var litStmt sqlast.Statement
		if err := litParser.ParseStatement(&litStmt, litSQL); err != nil {
			t.Fatal(err)
		}
		litEnc := NewFlatInsertEncoder(&layout, litStmt.Insert, c)
		var litPlan FlatInsertPlan
		buf1, got, err = rows.PrepareFlatInto(buf1[:0], &litEnc, &litPlan, &litStmt.Insert.Rows[0], nil, true)
		if err != nil {
			t.Fatalf("lit v=%d: %v", tc.v, err)
		}
		buf2, err = litEnc.EncodeInto(buf2[:0], &litStmt.Insert.Rows[0], nil, 1<<16)
		if err != nil {
			t.Fatalf("lit EncodeInto v=%d: %v", tc.v, err)
		}
		want, err = rows.Prepare(buf2, true)
		if err != nil {
			t.Fatalf("lit Prepare v=%d: %v", tc.v, err)
		}
		if !bytes.Equal(got, want) || string(got) != wantDoc {
			t.Fatalf("lit v=%d: got=%s want=%s expected=%s", tc.v, got, want, wantDoc)
		}
	}

	// Verify matchSimpleInsertFields enforces integer ranges, float4 plain range, varchar limits, and clean JSON text.
	simpleCases := []struct {
		sqlType string
		lit     simpleInsertLiteral
		want    bool
	}{
		{"SMALLINT", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 32767}, true},
		{"SMALLINT", simpleInsertLiteral{kind: simpleInsertLitInt, i64: -32768}, true},
		{"SMALLINT", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 32768}, false},
		{"SMALLINT", simpleInsertLiteral{kind: simpleInsertLitInt, i64: -32769}, false},
		{"INTEGER", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 2147483647}, true},
		{"INTEGER", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 2147483648}, false},
		{"INT", simpleInsertLiteral{kind: simpleInsertLitInt, i64: -2147483648}, true},
		{"INT", simpleInsertLiteral{kind: simpleInsertLitInt, i64: -2147483649}, false},
		{"BIGINT", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 9223372036854775807}, true},
		{"REAL", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 999999}, true},
		{"REAL", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 1000000}, false},
		{"FLOAT4", simpleInsertLiteral{kind: simpleInsertLitInt, i64: 16777217}, false},
		{"VARCHAR(5)", simpleInsertLiteral{kind: simpleInsertLitText, text: "abcde"}, true},
		{"VARCHAR(5)", simpleInsertLiteral{kind: simpleInsertLitText, text: "abcdef"}, false},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "plain_ok_123"}, true},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "a<b"}, false},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "a>b"}, false},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "a&b"}, false},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "a\"b"}, false},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "a\\b"}, false},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "a\nb"}, false},
		{"TEXT", simpleInsertLiteral{kind: simpleInsertLitText, text: "café"}, false},
	}
	for _, tc := range simpleCases {
		fields := []schemaFieldMeta{{Path: "/c", SQLType: tc.sqlType}}
		spec := simpleInsertSpec{nCols: 1}
		spec.cols[0] = "c"
		spec.values[0] = tc.lit
		if got := matchSimpleInsertFields(fields, &spec); got != tc.want {
			t.Fatalf("matchSimpleInsertFields(%s, %+v) = %v, want %v", tc.sqlType, tc.lit, got, tc.want)
		}
	}

	// Verify isCleanJSONText matches scanner.IndexHTMLStringSpecial across all 256 byte values.
	for b := range 256 {
		raw := []byte{'a', 'b', 'c', byte(b), 'x', 'y', 'z'}
		want := scanner.IndexHTMLStringSpecial(raw, 0) == len(raw)
		if got := isCleanJSONText(raw); got != want {
			t.Fatalf("isCleanJSONText(byte 0x%02x) = %v, want %v", b, got, want)
		}
		if got := isCleanJSONText(string(raw)); got != want {
			t.Fatalf("isCleanJSONText(string byte 0x%02x) = %v, want %v", b, got, want)
		}
	}
}

func BenchmarkIsCleanJSONText(b *testing.B) {
	for _, n := range []int{8, 16, 32, 64, 256} {
		s := strings.Repeat("a", n)
		raw := []byte(s)
		b.Run(fmt.Sprintf("len=%d/isCleanJSONText", n), func(b *testing.B) {
			for b.Loop() {
				if !isCleanJSONText(s) {
					b.Fatal("bad")
				}
			}
		})
		b.Run(fmt.Sprintf("len=%d/ScannerSIMD", n), func(b *testing.B) {
			for b.Loop() {
				if scanner.IndexHTMLStringSpecial(raw, 0) != len(raw) {
					b.Fatal("bad")
				}
			}
		})
	}
}
