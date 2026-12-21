package driver_test

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
)

// minMaxTypedDB is the fixture the typed MIN/MAX tests share. Every
// expectation is PostgreSQL 16's output for the same rows, with s declared
// COLLATE "C" (vibedb orders text bytewise) and TimeZone UTC:
//
//	CREATE TABLE e (id int PRIMARY KEY, g int, s text COLLATE "C",
//	  ts timestamp, tz timestamptz, d date, tm time, ttz timetz,
//	  iv interval, n numeric, f float8, bo boolean, u uuid, b bytea);
//
// Timestamps scan as time.Time through database/sql, so they print in
// RFC 3339 rather than PostgreSQL's text form.
func minMaxTypedDB(t *testing.T) *sql.DB { return minMaxTypedDBUsing(t, "") }

func minMaxTypedDBUsing(t *testing.T, using string) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	mustExec(t, db, `CREATE TABLE e (id INTEGER PRIMARY KEY, g INTEGER, s TEXT,
		ts TIMESTAMP, tz TIMESTAMPTZ, d DATE, tm TIME, ttz TIMETZ, iv INTERVAL,
		n NUMERIC, f DOUBLE PRECISION, bo BOOLEAN, u UUID, b BYTEA)`+using)
	mustExec(t, db, `INSERT INTO e VALUES
		(1,1,'B','2024-01-02 03:04:05.5','2024-01-02 03:04:05+00','2024-01-02','03:04:05','10:00:00+02','1 day',1.5,0.5,true,'00000000-0000-0000-0000-000000000002','\x0102'),
		(2,1,'a','2023-12-31 23:59:59','2024-01-02 05:04:05+03','2023-12-31','23:59:59.25','09:00:00+01','25 hours',20,1.5,false,'00000000-0000-0000-0000-000000000001','\x01'),
		(3,2,'é','1999-01-01 00:00:00','1999-01-01 00:00:00+00','infinity','00:00:00','08:00:00+00','10 days',1.50,2,NULL,'ffffffff-0000-0000-0000-000000000001','\xff'),
		(4,2,'Z','1900-06-01 12:00:00',NULL,'1999-01-01',NULL,'09:00:00+00','24:00:00',3,NULL,NULL,NULL,NULL),
		(5,2,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)`)
	return db
}

// TestMinMaxTypedMatchesPostgreSQL pins MIN and MAX over every ordered
// declared type on the row, grouped, FILTER, DISTINCT, window (sliding and
// EXCLUDE frames), LATERAL, computed-argument and set-operation paths.
// timetz orders by UTC instant then zone; interval by its 30-day-month
// span. Of equal values PostgreSQL keeps the later input: 1 day and
// 24:00:00 tie, and 1.5 and 1.50 tie.
func TestMinMaxTypedMatchesPostgreSQL(t *testing.T) {
	for _, using := range []string{"", " USING columnar"} {
		t.Run("engine"+using, func(t *testing.T) { testMinMaxTyped(t, minMaxTypedDBUsing(t, using)) })
	}
}

func testMinMaxTyped(t *testing.T, db *sql.DB) {
	for _, tc := range []struct{ q, want string }{
		{`SELECT min(s), max(s), min(ts), max(ts), min(tz), max(tz), min(d), max(d) FROM e`,
			"B|é|1900-06-01T12:00:00Z|2024-01-02T03:04:05.5Z|1999-01-01T00:00:00Z|2024-01-02T03:04:05Z|1999-01-01|infinity"},
		{`SELECT min(tm), max(tm), min(ttz), max(ttz), min(iv), max(iv), min(n), max(n), max(f), min(f) FROM e`,
			"00:00:00|23:59:59.25|10:00:00+02|09:00:00+00|24:00:00|10 days|1.50|20|2|0.5"},
		{`SELECT g, min(s), max(s), min(ts), max(iv), min(n), max(d) FROM e GROUP BY g ORDER BY g`,
			"1|B|a|2023-12-31T23:59:59Z|25:00:00|1.5|2024-01-02 ; 2|Z|é|1900-06-01T12:00:00Z|10 days|1.50|infinity"},
		{`SELECT min(s) FILTER (WHERE id>1), max(iv) FILTER (WHERE id<4), min(DISTINCT n), max(DISTINCT s), min(ttz) FILTER (WHERE id>1) FROM e`,
			"Z|10 days|1.5|é|09:00:00+01"},
		{`SELECT id, min(s) OVER w, max(iv) OVER w, min(ts) OVER w, max(ttz) OVER w FROM e
			WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id`,
			"1|B|1 day|2024-01-02T03:04:05.5Z|10:00:00+02 ; 2|B|25:00:00|2023-12-31T23:59:59Z|09:00:00+01 ; " +
				"3|a|10 days|1999-01-01T00:00:00Z|08:00:00+00 ; 4|Z|10 days|1900-06-01T12:00:00Z|09:00:00+00 ; " +
				"5|Z|24:00:00|1900-06-01T12:00:00Z|09:00:00+00"},
		{`SELECT id, max(s) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM e ORDER BY id`,
			"1|a ; 2|é ; 3|a ; 4|é ; 5|Z"},
		{`SELECT o.id, l.mx, l.mi FROM e o, LATERAL (SELECT max(i.s) AS mx, min(i.iv) AS mi FROM e i WHERE i.g = o.g) l ORDER BY o.id`,
			"1|a|1 day ; 2|a|1 day ; 3|é|24:00:00 ; 4|é|24:00:00 ; 5|é|24:00:00"},
		{`SELECT min(s || 'x'), max(CAST(s AS text)) FROM e`, "Bx|é"},
		{`SELECT min(iv) FROM e UNION ALL SELECT max(iv) FROM e`, "24:00:00 ; 10 days"},
		{`WITH c AS (SELECT s, ts, iv FROM e) SELECT min(s), max(ts), max(iv) FROM c`,
			"B|2024-01-02T03:04:05.5Z|10 days"},
	} {
		got, err := queryRowsText(t, db, tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		if got != tc.want {
			t.Errorf("%s\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}

// TestMinMaxUndefinedForTypeMatchesPostgreSQL pins PostgreSQL 16's
// catalog: it defines no min or max over boolean, uuid or bytea, so each is
// an undefined function (42883) whatever path would evaluate it.
func TestMinMaxUndefinedForTypeMatchesPostgreSQL(t *testing.T) {
	db := minMaxTypedDB(t)
	for _, tc := range []struct{ q, want string }{
		{`SELECT min(bo) FROM e`, "function min(boolean) does not exist"},
		{`SELECT max(u) FROM e`, "function max(uuid) does not exist"},
		{`SELECT max(b) FROM e`, "function max(bytea) does not exist"},
		{`SELECT g, min(u) FROM e GROUP BY g`, "function min(uuid) does not exist"},
		{`SELECT max(b) FILTER (WHERE id > 1) FROM e`, "function max(bytea) does not exist"},
		{`SELECT min(bo) OVER (ORDER BY id) FROM e`, "function min(boolean) does not exist"},
		{`SELECT id FROM e GROUP BY id HAVING max(u) IS NOT NULL`, "function max(uuid) does not exist"},
	} {
		_, err := queryRowsText(t, db, tc.q)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.q, err, tc.want)
			continue
		}
		var coded interface{ SQLState() string }
		if !errors.As(err, &coded) || coded.SQLState() != "42883" {
			t.Errorf("%s: SQLSTATE of %v is not 42883", tc.q, err)
		}
	}
}
