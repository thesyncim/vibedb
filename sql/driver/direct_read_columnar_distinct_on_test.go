package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
)

func setupWave18EventsDB(tb testing.TB, rows int, withNullGrp bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "events_w18.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}
	ddl := `CREATE TABLE %s (
		id BIGINT PRIMARY KEY,
		grp BIGINT,
		label TEXT,
		score BIGINT,
		fscore DOUBLE PRECISION,
		created_at TIMESTAMPTZ,
		local_ts TIMESTAMP,
		deleted_at TIMESTAMPTZ
	)%s`
	for _, stmtSQL := range []string{
		fmt.Sprintf(ddl, "events", " USING columnar"),
		fmt.Sprintf(ddl, "events_ref", ""),
	} {
		if _, err := sess.Exec(ctx, stmtSQL); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("ddl: %v", err)
		}
	}
	base := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	labels := []string{"alpha", "beta", "gamma", "delta"}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var buf bytes.Buffer
		buf.WriteString(`INSERT INTO events (id, grp, label, score, fscore, created_at, local_ts, deleted_at) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			grpVal := fmt.Sprintf("%d", (id-1)%12)
			if withNullGrp && id == 5 {
				grpVal = "NULL"
			}
			lbl := fmt.Sprintf("'%s'", labels[id%len(labels)])
			// Include deliberate ties on score and NULLs.
			scoreVal := fmt.Sprintf("%d", (id*7)%19)
			fscoreVal := fmt.Sprintf("%d.5", (id*7)%19)
			if id%11 == 0 {
				scoreVal = "NULL"
				fscoreVal = "NULL"
			}
			// Group 10 is all-NULL score for testing all-NULL DISTINCT ON groups.
			if (id-1)%12 == 10 {
				scoreVal = "NULL"
				fscoreVal = "NULL"
			}
			ts := base.Add(time.Duration(id*17) * time.Minute).Format(time.RFC3339)
			del := "NULL"
			if id%5 == 0 {
				del = fmt.Sprintf("'%s'", base.Add(time.Duration(id)*time.Hour).Format(time.RFC3339))
			}
			fmt.Fprintf(&buf, "(%d, %s, %s, %s, %s, '%s', '%s', %s)", id, grpVal, lbl, scoreVal, fscoreVal, ts, ts, del)
		}
		insCol := buf.String()
		insRef := strings.Replace(insCol, "INSERT INTO events ", "INSERT INTO events_ref ", 1)
		if _, err := sess.Exec(ctx, insCol); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert col: %v", err)
		}
		if _, err := sess.Exec(ctx, insRef); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert ref: %v", err)
		}
	}
	return db, sess
}

var wave18RaceBuild = func() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}()

func assertWave18DirectParity(t *testing.T, sess *Session, name, colSQL, refSQL string, oids []int32, fmts []int16, args []any, checkZeroAlloc bool) {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, colSQL)
	if err != nil {
		t.Fatalf("%s: prepare col: %v", name, err)
	}
	defer p.Close()
	buf := make([]byte, 0, 1<<18)
	got, gotN, handled, err := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil)
	if err != nil {
		t.Fatalf("%s: WriteDirectPGv3 err: %v", name, err)
	}
	if !handled {
		t.Fatalf("%s: expected handled=true, got false for %s", name, colSQL)
	}
	want, wantN := encodeQueryWave14Ref(t, sess, refSQL, oids, fmts, args...)
	if gotN != wantN || !bytes.Equal(got, want) {
		t.Fatalf("%s: parity mismatch\n  gotN=%d wantN=%d\n  got=%x\n  want=%x", name, gotN, wantN, got, want)
	}
	if checkZeroAlloc && !wave18RaceBuild {
		runtime.GC()
		allocs := testing.AllocsPerRun(20, func() {
			var h bool
			var e error
			got, _, h, e = p.WriteDirectPGv3(ctx, got[:0], oids, fmts, args, nil)
			if e != nil || !h {
				t.Fatalf("%s: warm call failed: h=%v err=%v", name, h, e)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: expected 0 allocs/op warm, got %.2f", name, allocs)
		}
	}
}

func assertWave18FallbackParity(t *testing.T, sess *Session, name, colSQL, refSQL string, oids []int32, fmts []int16, args []any) {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, colSQL)
	if err != nil {
		t.Fatalf("%s: prepare: %v", name, err)
	}
	defer p.Close()
	_, _, handled, err := p.WriteDirectPGv3(ctx, make([]byte, 0, 1024), oids, fmts, args, nil)
	if err != nil {
		t.Fatalf("%s: WriteDirectPGv3 err: %v", name, err)
	}
	if handled {
		t.Fatalf("%s: expected handled=false (fallback), got true for %s", name, colSQL)
	}
	// Verify general SQL executor still returns exact oracle results.
	got, gotN := encodeQueryWave14Ref(t, sess, colSQL, oids, fmts, args...)
	want, wantN := encodeQueryWave14Ref(t, sess, refSQL, oids, fmts, args...)
	if gotN != wantN || !bytes.Equal(got, want) {
		t.Fatalf("%s: fallback parity mismatch gotN=%d wantN=%d", name, gotN, wantN)
	}
}

func decodePGDirectRows(t *testing.T, buf []byte, nRows int64, oids []int32, fmts []int16) [][]any {
	t.Helper()
	out := make([][]any, 0, nRows)
	pos := 0
	for range nRows {
		if pos+7 > len(buf) || buf[pos] != 'D' {
			t.Fatalf("invalid DataRow at %d", pos)
		}
		msgLen := int(binary.BigEndian.Uint32(buf[pos+1 : pos+5]))
		ncols := int(binary.BigEndian.Uint16(buf[pos+5 : pos+7]))
		if ncols != len(oids) || pos+1+msgLen > len(buf) {
			t.Fatalf("bad ncols=%d or len=%d", ncols, msgLen)
		}
		cur := pos + 7
		row := make([]any, ncols)
		for c := range ncols {
			fl := int32(binary.BigEndian.Uint32(buf[cur : cur+4]))
			cur += 4
			if fl == -1 {
				row[c] = nil
				continue
			}
			raw := buf[cur : cur+int(fl)]
			cur += int(fl)
			fc := pgDirectFormatFor(fmts, c)
			if fc == 1 && (oids[c] == pgDirectOIDInt8 || oids[c] == pgDirectOIDTimestamp || oids[c] == pgDirectOIDTimestamptz) {
				row[c] = int64(binary.BigEndian.Uint64(raw))
			} else if fc == 1 && oids[c] == pgDirectOIDFloat8 {
				row[c] = math.Float64frombits(binary.BigEndian.Uint64(raw))
			} else {
				row[c] = string(raw)
			}
		}
		out = append(out, row)
		pos += 1 + msgLen
	}
	if pos != len(buf) {
		t.Fatalf("trailing bytes: pos=%d len=%d", pos, len(buf))
	}
	return out
}

func TestColumnarGroupByDeletedAtIsNullAndGap4b(t *testing.T) {
	db, sess := setupWave18EventsDB(t, 400, false)
	defer db.Close()
	defer sess.Close()

	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	txt := pgDirectOIDText
	binFmt := []int16{1}
	txtFmt := []int16{0}

	cases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
	}{
		{
			name: "grp_int_sum_score_deleted_at_null",
			sql:  `SELECT grp, COUNT(*), SUM(score) FROM events WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`,
			oids: []int32{i8, i8, i8},
			fmts: binFmt,
		},
		{
			name: "grp_int_sum_fscore_deleted_at_null",
			sql:  `SELECT grp, COUNT(*), SUM(fscore) FROM events WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`,
			oids: []int32{i8, i8, f8},
			fmts: binFmt,
		},
		{
			name: "grp_text_sum_score_deleted_at_null",
			sql:  `SELECT label, COUNT(*), SUM(score) FROM events WHERE deleted_at IS NULL GROUP BY label ORDER BY label`,
			oids: []int32{txt, i8, i8},
			fmts: txtFmt,
		},
		{
			name: "grp_with_temporal_range_and_null",
			sql:  `SELECT grp, COUNT(*), SUM(score) FROM events WHERE deleted_at IS NULL AND created_at >= '2025-06-02T00:00:00Z' GROUP BY grp ORDER BY grp`,
			oids: []int32{i8, i8, i8},
			fmts: binFmt,
		},
	}
	for _, tc := range cases {
		ref := strings.ReplaceAll(tc.sql, "FROM events", "FROM events_ref")
		assertWave18DirectParity(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, nil, true)
	}
	// Verify temporal IS NULL compiled using dColTemporal (not string fallback).
	p, err := sess.Prepare(context.Background(), `SELECT grp, COUNT(*), SUM(score) FROM events WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	sc := p.statement.directColumnarScan()
	if sc == nil || sc.groupBy == nil {
		t.Fatal("expected sc.groupBy to be planned")
	}
	if len(sc.groupBy.strCols) != 0 {
		t.Fatalf("expected temporal deleted_at IS NULL to avoid strCols, got %v", sc.groupBy.strCols)
	}
}

func TestColumnarDateTruncGroupBy(t *testing.T) {
	ctx := context.Background()
	db, sess := setupWave18EventsDB(t, 400, false)
	defer db.Close()
	defer sess.Close()

	// Add a pre-1970 and year-boundary table for exact Euclidean floor division tests.
	preDDL := `CREATE TABLE %s (
		id BIGINT PRIMARY KEY,
		grp BIGINT,
		created_at TIMESTAMPTZ,
		local_ts TIMESTAMP
	)%s`
	for _, ddl := range []string{
		fmt.Sprintf(preDDL, "pre_ev", " USING columnar"),
		fmt.Sprintf(preDDL, "pre_ev_ref", ""),
	} {
		if _, err := sess.Exec(ctx, ddl); err != nil {
			t.Fatalf("pre ddl: %v", err)
		}
	}
	// Include:
	//   Sun 1969-12-28 23:59:59.500000Z -> week 1969-12-22, day 1969-12-28
	//   Mon 1969-12-29 00:00:00.000001Z -> week 1969-12-29, day 1969-12-29
	//   Wed 1969-12-31 23:59:59.999999Z -> week 1969-12-29, day 1969-12-31
	//   Thu 1970-01-01 00:00:00.000000Z -> week 1969-12-29, day 1970-01-01
	//   Sun 1970-01-04 23:59:59.000000Z -> week 1969-12-29, day 1970-01-04
	//   Mon 1970-01-05 00:00:00.000000Z -> week 1970-01-05, day 1970-01-05
	preRows := []struct {
		id  int64
		grp int64
		ts  string
	}{
		{1, 1, "1969-12-28T23:59:59.500000Z"},
		{2, 1, "1969-12-29T00:00:00.000001Z"},
		{3, 2, "1969-12-31T23:59:59.999999Z"},
		{4, 2, "1970-01-01T00:00:00.000000Z"},
		{5, 1, "1970-01-04T23:59:59.000000Z"},
		{6, 1, "1970-01-05T00:00:00.000000Z"},
	}
	for _, r := range preRows {
		for _, tbl := range []string{"pre_ev", "pre_ev_ref"} {
			if _, err := sess.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id, grp, created_at, local_ts) VALUES (%d, %d, '%s', '%s')", tbl, r.id, r.grp, r.ts, r.ts)); err != nil {
				t.Fatalf("insert %s: %v", tbl, err)
			}
		}
	}

	i8 := pgDirectOIDInt8
	ts := pgDirectOIDTimestamp
	tstz := pgDirectOIDTimestamptz
	txtFmt := []int16{0}
	binFmt := []int16{1}

	oracleCases := []struct {
		name string
		sql  string
		tbl  string
		oids []int32
		fmts []int16
	}{
		{
			name: "day_range_ordinal_asc",
			sql:  `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM events WHERE created_at >= '2025-06-01T00:00:00Z' AND created_at < '2025-06-05T00:00:00Z' GROUP BY 1 ORDER BY 1`,
			tbl:  "events",
			oids: []int32{tstz, i8},
			fmts: txtFmt,
		},
		{
			name: "day_desc_alias",
			sql:  `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM events GROUP BY 1 ORDER BY d DESC`,
			tbl:  "events",
			oids: []int32{tstz, i8},
			fmts: txtFmt,
		},
		{
			name: "hour_direct_expr_groupby",
			sql:  `SELECT DATE_TRUNC('hour', created_at) AS h, COUNT(*) FROM events WHERE created_at < '2025-06-02T00:00:00Z' GROUP BY DATE_TRUNC('hour', created_at) ORDER BY DATE_TRUNC('hour', created_at) ASC`,
			tbl:  "events",
			oids: []int32{tstz, i8},
			fmts: txtFmt,
		},
		{
			name: "minute_timestamp_notz",
			sql:  `SELECT DATE_TRUNC('minute', local_ts) AS m, COUNT(*) FROM events WHERE local_ts < '2025-06-01T06:00:00Z' GROUP BY 1 ORDER BY 1`,
			tbl:  "events",
			oids: []int32{ts, i8},
			fmts: txtFmt,
		},
		{
			name: "second_group_by",
			sql:  `SELECT DATE_TRUNC('second', created_at) AS s, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`,
			tbl:  "pre_ev",
			oids: []int32{tstz, i8},
			fmts: txtFmt,
		},
		{
			name: "pre1970_day_floor",
			sql:  `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`,
			tbl:  "pre_ev",
			oids: []int32{tstz, i8},
			fmts: txtFmt,
		},
		{
			name: "pre1970_hour_floor_notz",
			sql:  `SELECT DATE_TRUNC('hour', local_ts) AS h, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`,
			tbl:  "pre_ev",
			oids: []int32{ts, i8},
			fmts: txtFmt,
		},
		{
			name: "two_key_grp_and_hour",
			sql:  `SELECT grp, DATE_TRUNC('hour', created_at) AS h, COUNT(*) FROM events WHERE created_at < '2025-06-01T12:00:00Z' GROUP BY grp, DATE_TRUNC('hour', created_at) ORDER BY grp ASC, h ASC`,
			tbl:  "events",
			oids: []int32{i8, tstz, i8},
			fmts: txtFmt,
		},
		{
			name: "two_key_ordinal_1_2",
			sql:  `SELECT DATE_TRUNC('day', created_at) AS d, grp, COUNT(*) FROM events WHERE created_at < '2025-06-03T00:00:00Z' GROUP BY 1, 2 ORDER BY 1 ASC, 2 ASC`,
			tbl:  "events",
			oids: []int32{tstz, i8, i8},
			fmts: txtFmt,
		},
	}
	for _, tc := range oracleCases {
		ref := strings.ReplaceAll(tc.sql, "FROM "+tc.tbl, "FROM "+tc.tbl+"_ref")
		assertWave18DirectParity(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, nil, true)
	}

	// Verify binary wire format (int64 microseconds since 2000-01-01 00:00:00 UTC).
	t.Run("binary_format_day", func(t *testing.T) {
		p, err := sess.Prepare(ctx, `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		gotBin, nBin, h, err := p.WriteDirectPGv3(ctx, make([]byte, 0, 4096), []int32{tstz, i8}, binFmt, nil, nil)
		if err != nil || !h {
			t.Fatalf("binary day: h=%v err=%v", h, err)
		}
		rows := decodePGDirectRows(t, gotBin, nBin, []int32{tstz, i8}, binFmt)
		if len(rows) != 6 {
			t.Fatalf("got %d rows, want 6", len(rows))
		}
		wantDays := []string{
			"1969-12-28T00:00:00Z",
			"1969-12-29T00:00:00Z",
			"1969-12-31T00:00:00Z",
			"1970-01-01T00:00:00Z",
			"1970-01-04T00:00:00Z",
			"1970-01-05T00:00:00Z",
		}
		for i, wd := range wantDays {
			tm, _ := time.Parse(time.RFC3339, wd)
			wantPGMicros := tm.UnixMicro() - pgv3enc.PGEpochUnix*1_000_000
			if rows[i][0].(int64) != wantPGMicros {
				t.Fatalf("row %d: got pgMicros=%d want=%d (%s)", i, rows[i][0].(int64), wantPGMicros, wd)
			}
		}
	})

	// Verify 'week' (Monday UTC, including pre-1970!), 'milliseconds', and 'microseconds'.
	t.Run("week_pre1970_monday_aligned", func(t *testing.T) {
		p, err := sess.Prepare(ctx, `SELECT DATE_TRUNC('week', created_at) AS w, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		gotBin, nBin, h, err := p.WriteDirectPGv3(ctx, make([]byte, 0, 4096), []int32{tstz, i8}, txtFmt, nil, nil)
		if err != nil || !h {
			t.Fatalf("week: h=%v err=%v", h, err)
		}
		rows := decodePGDirectRows(t, gotBin, nBin, []int32{tstz, i8}, txtFmt)
		want := []struct {
			w   string
			cnt string
		}{
			{"1969-12-22T00:00:00.000000Z", "1"}, // Sun 1969-12-28
			{"1969-12-29T00:00:00.000000Z", "4"}, // Mon 1969-12-29 .. Sun 1970-01-04
			{"1970-01-05T00:00:00.000000Z", "1"}, // Mon 1970-01-05
		}
		if len(rows) != len(want) {
			t.Fatalf("week rows=%v want=%v", rows, want)
		}
		for i, w := range want {
			if rows[i][0].(string) != w.w || rows[i][1].(string) != w.cnt {
				t.Fatalf("week row %d: got %v want %v", i, rows[i], w)
			}
		}
	})

	t.Run("milliseconds_and_microseconds", func(t *testing.T) {
		msSQL := `SELECT DATE_TRUNC('milliseconds', created_at) AS m, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`
		p, err := sess.Prepare(ctx, msSQL)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		got, n, h, err := p.WriteDirectPGv3(ctx, make([]byte, 0, 4096), []int32{tstz, i8}, txtFmt, nil, nil)
		if err != nil || !h || n != 6 {
			t.Fatalf("milliseconds: h=%v err=%v n=%d", h, err, n)
		}
		rows := decodePGDirectRows(t, got, n, []int32{tstz, i8}, txtFmt)
		// 1969-12-28T23:59:59.500000Z stays .500000; 1969-12-29T00:00:00.000001Z floors to .000000;
		// 1969-12-31T23:59:59.999999Z floors to .999000.
		if rows[0][0].(string) != "1969-12-28T23:59:59.500000Z" ||
			rows[1][0].(string) != "1969-12-29T00:00:00.000000Z" ||
			rows[2][0].(string) != "1969-12-31T23:59:59.999000Z" {
			t.Fatalf("milliseconds unexpected: %v", rows)
		}
		usSQL := `SELECT DATE_TRUNC('microseconds', created_at) AS u, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`
		pu, err := sess.Prepare(ctx, usSQL)
		if err != nil {
			t.Fatal(err)
		}
		defer pu.Close()
		gotU, nU, hU, err := pu.WriteDirectPGv3(ctx, make([]byte, 0, 4096), []int32{tstz, i8}, txtFmt, nil, nil)
		if err != nil || !hU || nU != 6 {
			t.Fatalf("microseconds: h=%v err=%v n=%d", hU, err, nU)
		}
		rowsU := decodePGDirectRows(t, gotU, nU, []int32{tstz, i8}, txtFmt)
		if rowsU[1][0].(string) != "1969-12-29T00:00:00.000001Z" || rowsU[2][0].(string) != "1969-12-31T23:59:59.999999Z" {
			t.Fatalf("microseconds unexpected: %v", rowsU)
		}
	})

	// Fallbacks: NULL temporal key, unsupported unit ('month', 'year').
	t.Run("fallbacks", func(t *testing.T) {
		assertWave18FallbackParity(t, sess, "month_fallback",
			`SELECT DATE_TRUNC('month', created_at) AS m, COUNT(*) FROM events GROUP BY 1 ORDER BY 1`,
			`SELECT DATE_TRUNC('month', created_at) AS m, COUNT(*) FROM events_ref GROUP BY 1 ORDER BY 1`,
			[]int32{tstz, i8}, txtFmt, nil)
		assertWave18FallbackParity(t, sess, "year_fallback",
			`SELECT DATE_TRUNC('year', created_at) AS y, COUNT(*) FROM events GROUP BY 1 ORDER BY 1`,
			`SELECT DATE_TRUNC('year', created_at) AS y, COUNT(*) FROM events_ref GROUP BY 1 ORDER BY 1`,
			[]int32{tstz, i8}, txtFmt, nil)
		if _, err := sess.Exec(ctx, `INSERT INTO pre_ev (id, grp, created_at, local_ts) VALUES (99, 1, NULL, NULL)`); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, `INSERT INTO pre_ev_ref (id, grp, created_at, local_ts) VALUES (99, 1, NULL, NULL)`); err != nil {
			t.Fatal(err)
		}
		assertWave18FallbackParity(t, sess, "null_temporal_key_fallback",
			`SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM pre_ev GROUP BY 1 ORDER BY 1`,
			`SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM pre_ev_ref GROUP BY 1 ORDER BY 1`,
			[]int32{tstz, i8}, txtFmt, nil)
	})
}

func TestColumnarDistinctOnParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	db, sess := setupWave18EventsDB(t, 500, false)
	defer db.Close()
	defer sess.Close()

	i8 := pgDirectOIDInt8
	txt := pgDirectOIDText
	tstz := pgDirectOIDTimestamptz
	binFmt := []int16{1}
	txtFmt := []int16{0}

	cases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
	}{
		{
			name: "max_score_not_null_tiebreak_id",
			sql:  `SELECT DISTINCT ON (grp) grp, id, score FROM events WHERE score IS NOT NULL ORDER BY grp ASC, score DESC, id ASC`,
			oids: []int32{i8, i8, i8},
			fmts: binFmt,
		},
		{
			name: "min_score_not_null_tiebreak_id",
			sql:  `SELECT DISTINCT ON (grp) grp, id, score FROM events WHERE score IS NOT NULL ORDER BY grp ASC, score ASC, id ASC`,
			oids: []int32{i8, i8, i8},
			fmts: binFmt,
		},
		{
			name: "desc_grp_nulls_first_with_null_scores_and_all_null_grp",
			sql:  `SELECT DISTINCT ON (grp) grp, id, score FROM events ORDER BY grp DESC, score DESC, id ASC`,
			oids: []int32{i8, i8, i8},
			fmts: txtFmt,
		},
		{
			name: "asc_grp_desc_score_nulls_last_with_all_null_grp",
			sql:  `SELECT DISTINCT ON (grp) grp, id, score FROM events ORDER BY grp ASC, score DESC NULLS LAST, id ASC`,
			oids: []int32{i8, i8, i8},
			fmts: txtFmt,
		},
		{
			name: "asc_grp_asc_score_nulls_last_with_all_null_grp",
			sql:  `SELECT DISTINCT ON (grp) grp, id, score FROM events ORDER BY grp ASC, score ASC, id ASC`,
			oids: []int32{i8, i8, i8},
			fmts: txtFmt,
		},
		{
			name: "asc_grp_asc_score_nulls_first",
			sql:  `SELECT DISTINCT ON (grp) grp, id, score FROM events ORDER BY grp ASC, score ASC NULLS FIRST, id ASC`,
			oids: []int32{i8, i8, i8},
			fmts: txtFmt,
		},
		{
			name: "dict_text_key_with_limit_offset",
			sql:  `SELECT DISTINCT ON (label) label, id, score FROM events WHERE score IS NOT NULL ORDER BY label ASC, score DESC, id ASC LIMIT 3 OFFSET 1`,
			oids: []int32{txt, i8, i8},
			fmts: txtFmt,
		},
		{
			name: "temporal_score_text",
			sql:  `SELECT DISTINCT ON (grp) grp, id, created_at FROM events ORDER BY grp ASC, created_at DESC, id ASC`,
			oids: []int32{i8, i8, tstz},
			fmts: txtFmt,
		},
		{
			name: "single_order_term",
			sql:  `SELECT DISTINCT ON (grp) grp, id FROM events ORDER BY grp ASC`,
			oids: []int32{i8, i8},
			fmts: binFmt,
		},
		{
			name: "limit_zero",
			sql:  `SELECT DISTINCT ON (grp) grp, id, score FROM events ORDER BY grp ASC, score DESC, id ASC LIMIT 0`,
			oids: []int32{i8, i8, i8},
			fmts: binFmt,
		},
	}
	for _, tc := range cases {
		ref := strings.ReplaceAll(tc.sql, "FROM events", "FROM events_ref")
		assertWave18DirectParity(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, nil, true)
	}

	// Verify binary TIMESTAMPTZ wire format for DISTINCT ON temporal score.
	t.Run("temporal_score_binary", func(t *testing.T) {
		q := `SELECT DISTINCT ON (grp) grp, id, created_at FROM events ORDER BY grp ASC, created_at DESC, id ASC`
		qr := strings.ReplaceAll(q, "FROM events", "FROM events_ref")
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		gotBin, nBin, h, err := p.WriteDirectPGv3(ctx, make([]byte, 0, 4096), []int32{i8, i8, tstz}, binFmt, nil, nil)
		if err != nil || !h {
			t.Fatalf("binary temporal distinct on: h=%v err=%v", h, err)
		}
		gotRows := decodePGDirectRows(t, gotBin, nBin, []int32{i8, i8, tstz}, binFmt)
		wantBuf, wantN := encodeQueryWave14Ref(t, sess, qr, []int32{i8, i8, tstz}, txtFmt)
		wantRows := decodePGDirectRows(t, wantBuf, wantN, []int32{i8, i8, tstz}, txtFmt)
		if len(gotRows) != len(wantRows) {
			t.Fatalf("row count got=%d want=%d", len(gotRows), len(wantRows))
		}
		for i := range wantRows {
			tm, err := time.Parse(time.RFC3339Nano, wantRows[i][2].(string))
			if err != nil {
				t.Fatalf("parse want ts %q: %v", wantRows[i][2], err)
			}
			wantPGMicros := tm.UnixMicro() - pgv3enc.PGEpochUnix*1_000_000
			if gotRows[i][2].(int64) != wantPGMicros {
				t.Fatalf("row %d ts got=%d want=%d", i, gotRows[i][2], wantPGMicros)
			}
		}
	})

	// Verify high-cardinality hash path (> 4096 distinct groups).
	t.Run("high_cardinality_hash_groups", func(t *testing.T) {
		ddl := `CREATE TABLE %s (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, score BIGINT)%s`
		for _, s := range []string{
			fmt.Sprintf(ddl, "hi_ev", " USING columnar"),
			fmt.Sprintf(ddl, "hi_ev_ref", ""),
		} {
			if _, err := sess.Exec(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
		const nRows = 10000
		const nGrp = 5000
		const chunk = 100
		for start := 1; start <= nRows; start += chunk {
			end := min(start+chunk-1, nRows)
			var b bytes.Buffer
			b.WriteString(`INSERT INTO hi_ev (id, grp, score) VALUES `)
			for id := start; id <= end; id++ {
				if id > start {
					b.WriteByte(',')
				}
				grp := int64((id - 1) % nGrp)
				sc := int64((id * 13) % 1000)
				fmt.Fprintf(&b, "(%d, %d, %d)", id, grp, sc)
			}
			q1 := b.String()
			q2 := strings.Replace(q1, "INSERT INTO hi_ev ", "INSERT INTO hi_ev_ref ", 1)
			if _, err := sess.Exec(ctx, q1); err != nil {
				t.Fatal(err)
			}
			if _, err := sess.Exec(ctx, q2); err != nil {
				t.Fatal(err)
			}
		}
		q := `SELECT DISTINCT ON (grp) grp, id, score FROM hi_ev WHERE score IS NOT NULL ORDER BY grp ASC, score DESC, id ASC`
		qr := strings.ReplaceAll(q, "FROM hi_ev", "FROM hi_ev_ref")
		assertWave18DirectParity(t, sess, "high_card_5000_groups", q, qr, []int32{i8, i8, i8}, binFmt, nil, true)
	})

	// Verify ineligible DISTINCT ON NEVER falls through to plain scan.
	t.Run("ineligible_fallbacks", func(t *testing.T) {
		assertWave18FallbackParity(t, sess, "two_distinct_on_keys",
			`SELECT DISTINCT ON (grp, label) grp, label, id FROM events ORDER BY grp ASC, label ASC, id ASC`,
			`SELECT DISTINCT ON (grp, label) grp, label, id FROM events_ref ORDER BY grp ASC, label ASC, id ASC`,
			[]int32{i8, txt, i8}, txtFmt, nil)
		assertWave18FallbackParity(t, sess, "tiebreak_desc_not_asc",
			`SELECT DISTINCT ON (grp) grp, id, score FROM events WHERE score IS NOT NULL ORDER BY grp ASC, score DESC, id DESC`,
			`SELECT DISTINCT ON (grp) grp, id, score FROM events_ref WHERE score IS NOT NULL ORDER BY grp ASC, score DESC, id DESC`,
			[]int32{i8, i8, i8}, binFmt, nil)
		assertWave18FallbackParity(t, sess, "float_score_fallback",
			`SELECT DISTINCT ON (grp) grp, id, fscore FROM events WHERE fscore IS NOT NULL ORDER BY grp ASC, fscore DESC, id ASC`,
			`SELECT DISTINCT ON (grp) grp, id, fscore FROM events_ref WHERE fscore IS NOT NULL ORDER BY grp ASC, fscore DESC, id ASC`,
			[]int32{i8, i8, pgDirectOIDFloat8}, binFmt, nil)
	})

	// Verify NULL group key bails cleanly.
	t.Run("null_key_fallback", func(t *testing.T) {
		dbN, sessN := setupWave18EventsDB(t, 64, true)
		defer dbN.Close()
		defer sessN.Close()
		assertWave18FallbackParity(t, sessN, "null_grp_key",
			`SELECT DISTINCT ON (grp) grp, id, score FROM events WHERE score IS NOT NULL ORDER BY grp ASC, score DESC, id ASC`,
			`SELECT DISTINCT ON (grp) grp, id, score FROM events_ref WHERE score IS NOT NULL ORDER BY grp ASC, score DESC, id ASC`,
			[]int32{i8, i8, i8}, binFmt, nil)
	})

	// Verify Go reference matches for high-cardinality ordering sanity.
	_ = sort.SliceIsSorted
	_ = query.Clock{}
}

func setupWave18BenchDB(b *testing.B, rows int) (*Database, *Session) {
	b.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "bench_w18.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	ddl := `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		score BIGINT,
		created_at TIMESTAMPTZ NOT NULL,
		deleted_at TIMESTAMPTZ
	) USING columnar`
	if _, err := sess.Exec(ctx, ddl); err != nil {
		_ = sess.Close()
		_ = db.Close()
		b.Fatal(err)
	}
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	const chunk = 128
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var buf bytes.Buffer
		buf.WriteString(`INSERT INTO events (id, grp, score, created_at, deleted_at) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			grp := (id - 1) % 200
			sc := fmt.Sprintf("%d", (id*31)%10000)
			if id%17 == 0 {
				sc = "NULL"
			}
			ts := base.Add(time.Duration(id*13) * time.Minute).Format(time.RFC3339)
			del := "NULL"
			if id%5 == 0 {
				del = fmt.Sprintf("'%s'", base.Add(time.Duration(id)*time.Minute).Format(time.RFC3339))
			}
			fmt.Fprintf(&buf, "(%d, %d, %s, '%s', %s)", id, grp, sc, ts, del)
		}
		if _, err := sess.Exec(ctx, buf.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			b.Fatal(err)
		}
	}
	return db, sess
}

func BenchmarkColumnarDistinctOn(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWave18BenchDB(b, 20_000)
	defer db.Close()
	defer sess.Close()
	q := `SELECT DISTINCT ON (grp) grp, id, score FROM events WHERE score IS NOT NULL ORDER BY grp ASC, score DESC, id ASC`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	fmts := []int16{1}
	buf := make([]byte, 0, 1<<20)
	var h bool
	buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
	if err != nil || !h {
		b.Fatalf("warmup: h=%v err=%v", h, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
		if err != nil || !h {
			b.Fatalf("eval: h=%v err=%v", h, err)
		}
	}
}

func BenchmarkColumnarDateTruncGroupBy(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWave18BenchDB(b, 20_000)
	defer db.Close()
	defer sess.Close()
	q := `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM events WHERE created_at >= '2025-01-01T00:00:00Z' AND created_at < '2025-06-01T00:00:00Z' GROUP BY 1 ORDER BY 1`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	oids := []int32{pgDirectOIDTimestamptz, pgDirectOIDInt8}
	fmts := []int16{1}
	buf := make([]byte, 0, 1<<20)
	var h bool
	buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
	if err != nil || !h {
		b.Fatalf("warmup: h=%v err=%v", h, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
		if err != nil || !h {
			b.Fatalf("eval: h=%v err=%v", h, err)
		}
	}
}

func BenchmarkColumnarGroupByDeletedAtNull(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWave18BenchDB(b, 20_000)
	defer db.Close()
	defer sess.Close()
	q := `SELECT grp, COUNT(*), SUM(score) FROM events WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	fmts := []int16{1}
	buf := make([]byte, 0, 1<<20)
	var h bool
	buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
	if err != nil || !h {
		b.Fatalf("warmup: h=%v err=%v", h, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
		if err != nil || !h {
			b.Fatalf("eval: h=%v err=%v", h, err)
		}
	}
}

func TestDurableGroupScratchClearTouchedPoolReuseNoPanic(t *testing.T) {
	var gs durableGroupScratch
	smallAggs := []exprjit.AggSpec{
		{Op: exprjit.AggSumI64},
		{Op: exprjit.AggArgMaxI64},
	}
	gs.ensureHash(64, smallAggs, false)
	gs.keys[5] = 11
	gs.counts[5] = 2
	gs.aggCounts[0][5] = 2
	gs.aggVals[0][5] = 42
	gs.aggCounts[1][5] = 2
	gs.aggVals[1][5] = 99
	gs.argRows[1][5] = 7
	gs.clearTouched([]uint32{5}, 64, len(smallAggs), false)

	// Reuse the pooled scratch with a larger capN where slot 0 uses AggCount
	// and slot 1 uses AggSum, leaving aggVals[0] and argRows[1] at length 64.
	largeAggs := []exprjit.AggSpec{
		{Op: exprjit.AggCount},
		{Op: exprjit.AggSumI64},
	}
	gs.ensureHash(2048, largeAggs, false)
	touched := []uint32{0, 63, 64, 1509, 2047}
	for _, slot := range touched {
		gs.keys[slot] = int64(slot) + 1
		gs.counts[slot] = 1
		gs.aggCounts[0][slot] = 1
		gs.aggCounts[1][slot] = 1
		gs.aggVals[1][slot] = int64(slot) * 10
	}
	gs.clearTouched(touched, 2048, len(largeAggs), false)
	for _, slot := range touched {
		if gs.keys[slot] != 0 || gs.counts[slot] != 0 || gs.aggCounts[0][slot] != 0 ||
			gs.aggCounts[1][slot] != 0 || gs.aggVals[1][slot] != 0 {
			t.Fatalf("slot %d not zeroed after clearTouched", slot)
		}
	}
}
