package driver_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func TestIntervalArithSQL(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "interval_arith.vdb"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// 1. Literal expressions: add, subtract, unary minus, unary plus, chained, mixed units, negative.
	for _, tc := range []struct {
		query string
		want  string
	}{
		{`SELECT INTERVAL '1 hour' + INTERVAL '30 minutes'`, "01:30:00"},
		{`SELECT INTERVAL '2 hours' - INTERVAL '30 minutes'`, "01:30:00"},
		{`SELECT INTERVAL '1 day' - INTERVAL '2 days'`, "-1 days"},
		{`SELECT INTERVAL '1 year 2 mons 3 days 04:05:06' + INTERVAL '10 mons 29 days 20:00:00'`, "2 years 32 days 24:05:06"},
		{`SELECT -INTERVAL '1 day 02:30:00'`, "-1 days -02:30:00"},
		{`SELECT -INTERVAL '-2 days 03:00:00'`, "2 days -03:00:00"},
		{`SELECT +INTERVAL '3 hours 15 minutes'`, "03:15:00"},
		{`SELECT -(INTERVAL '1 year' + INTERVAL '2 days') - INTERVAL '3 hours'`, "-1 years -2 days -03:00:00"},
		{`SELECT '1 day'::interval + '2 hours'::interval`, "1 day 02:00:00"},
		{`SELECT INTERVAL '0.5 seconds' + INTERVAL '0.75 seconds'`, "00:00:01.25"},
		{`SELECT INTERVAL '1 day' - INTERVAL '1 day'`, "00:00:00"},
		{`SELECT TIMESTAMP '2026-01-01T00:00:00Z' + INTERVAL '1 hour'`, "2026-01-01T01:00:00Z"},
		{`SELECT INTERVAL '1 hour' + TIMESTAMP '2026-01-01T00:00:00Z'`, "2026-01-01T01:00:00Z"},
		{`SELECT TIMESTAMP '2026-01-02T00:00:00Z' - INTERVAL '1 day'`, "2026-01-01T00:00:00Z"},
		{`SELECT INTERVAL '2 hours' * 3`, "06:00:00"},
		{`SELECT INTERVAL '6 hours' / 3`, "02:00:00"},
	} {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}

	// 2. NULL propagation.
	for _, q := range []string{
		`SELECT INTERVAL '1 day' + NULL::interval`,
		`SELECT NULL::interval + INTERVAL '1 day'`,
		`SELECT INTERVAL '1 day' - NULL::interval`,
		`SELECT NULL::interval - INTERVAL '1 day'`,
		`SELECT -NULL::interval`,
	} {
		var got sql.NullString
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got.Valid {
			t.Fatalf("%s = %q, want NULL", q, got.String)
		}
	}

	// 3. Column arithmetic in SELECT, WHERE, and UPDATE.
	if _, err := db.Exec(`
		CREATE TABLE schedules (
			id BIGINT PRIMARY KEY,
			dur INTERVAL,
			delta INTERVAL
		)
	`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO schedules (id, dur, delta) VALUES
			(1, '1 day 02:00:00', '3 hours'),
			(2, '2 hours', '30 minutes'),
			(3, '-1 day', '2 hours'),
			(4, NULL, '1 hour')
	`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// SELECT on columns.
	var addStr, subStr, negStr sql.NullString
	if err := db.QueryRow(`SELECT dur + delta, dur - delta, -dur FROM schedules WHERE id = 1`).Scan(&addStr, &subStr, &negStr); err != nil {
		t.Fatalf("select col arith id=1: %v", err)
	}
	if addStr.String != "1 day 05:00:00" || subStr.String != "1 day -01:00:00" || negStr.String != "-1 days -02:00:00" {
		t.Fatalf("id=1 got (%q, %q, %q)", addStr.String, subStr.String, negStr.String)
	}

	if err := db.QueryRow(`SELECT dur + delta, COALESCE(dur, INTERVAL '0') + delta FROM schedules WHERE id = 4`).Scan(&addStr, &subStr); err != nil {
		t.Fatalf("select col arith id=4: %v", err)
	}
	if addStr.Valid {
		t.Fatalf("id=4 dur + delta = %q, want NULL", addStr.String)
	}
	if subStr.String != "01:00:00" {
		t.Fatalf("id=4 COALESCE(dur, 0) + delta = %q, want 01:00:00", subStr.String)
	}

	// WHERE on interval expressions (compare formatted canonical text since
	// interval = / > operators are rejected by the engine).
	var hitID int64
	if err := db.QueryRow(`SELECT id FROM schedules WHERE (dur + delta)::text = '02:30:00'`).Scan(&hitID); err != nil {
		t.Fatalf("where add: %v", err)
	}
	if hitID != 2 {
		t.Fatalf("where add id = %d, want 2", hitID)
	}
	if err := db.QueryRow(`SELECT id FROM schedules WHERE (-dur)::text = '1 day'`).Scan(&hitID); err != nil {
		t.Fatalf("where neg: %v", err)
	}
	if hitID != 3 {
		t.Fatalf("where neg id = %d, want 3", hitID)
	}
	if err := db.QueryRow(`SELECT id FROM schedules WHERE (dur - delta)::text = '1 day -01:00:00'`).Scan(&hitID); err != nil {
		t.Fatalf("where sub: %v", err)
	}
	if hitID != 1 {
		t.Fatalf("where sub id = %d, want 1", hitID)
	}

	// UPDATE using interval arithmetic.
	if _, err := db.Exec(`UPDATE schedules SET dur = dur + INTERVAL '1 day 02:30:00' WHERE id = 1`); err != nil {
		t.Fatalf("update add: %v", err)
	}
	if _, err := db.Exec(`UPDATE schedules SET dur = -dur WHERE id = 2`); err != nil {
		t.Fatalf("update neg: %v", err)
	}
	if _, err := db.Exec(`UPDATE schedules SET dur = dur - delta WHERE id = 3`); err != nil {
		t.Fatalf("update sub: %v", err)
	}
	var gotDur string
	for _, tc := range []struct {
		id   int64
		want string
	}{
		{1, "2 days 04:30:00"},
		{2, "-02:00:00"},
		{3, "-1 days -02:00:00"},
	} {
		if err := db.QueryRow(`SELECT dur FROM schedules WHERE id = $1`, tc.id).Scan(&gotDur); err != nil {
			t.Fatalf("select after update id=%d: %v", tc.id, err)
		}
		if gotDur != tc.want {
			t.Fatalf("after update id=%d got %q, want %q", tc.id, gotDur, tc.want)
		}
	}

	// 4. Overflow returns SQLSTATE 22008.
	for _, q := range []string{
		`SELECT INTERVAL '2147483647 mons' + INTERVAL '1 mon'`,
		`SELECT INTERVAL '-2147483648 mons' - INTERVAL '1 mon'`,
		`SELECT INTERVAL '2147483647 days' + INTERVAL '1 day'`,
		`SELECT INTERVAL '1600000000 hours' + INTERVAL '1600000000 hours'`,
		`SELECT -INTERVAL '-2147483648 days'`,
	} {
		var s string
		err := db.QueryRow(q).Scan(&s)
		var coded interface{ SQLState() string }
		if err == nil || !errors.As(err, &coded) || coded.SQLState() != "22008" {
			t.Fatalf("%s: err = %v (%T), want SQLSTATE 22008", q, err, err)
		}
	}
}
