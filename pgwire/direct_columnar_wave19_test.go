package pgwire

import (
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func execExtendedTextQuery(t *testing.T, c *testClient, sql string) ([]describedColumn, [][]string) {
	t.Helper()
	var parseBody []byte
	parseBody = append(parseBody, 0) // unnamed stmt
	parseBody = append(parseBody, sql...)
	parseBody = append(parseBody, 0, 0, 0)
	c.send(msgParse, parseBody)
	c.send(msgDescribe, []byte{'S', 0})
	var bindBody []byte
	bindBody = append(bindBody, 0, 0) // unnamed portal, unnamed stmt
	bindBody = append(bindBody, 0, 0) // 0 param formats
	bindBody = append(bindBody, 0, 0) // 0 params
	bindBody = append(bindBody, 0, 0) // all text results
	c.send(msgBind, bindBody)
	var execBody [5]byte
	execBody[0] = 0 // unnamed portal
	c.send(msgExecute, execBody[:])
	c.send(msgSync, nil)

	msgs := c.until(msgReadyForQuery)
	var fields []describedColumn
	var rows [][]string
	for _, m := range msgs {
		switch m.tag {
		case msgErrorResponse:
			t.Fatalf("extended query %q error: %s", sql, string(m.body))
		case msgRowDescription:
			fields = decodeRowDescription(t, m.body)
		case msgDataRow:
			rows = append(rows, decodeDataRowText(m.body))
		}
	}
	return fields, rows
}

func execSimpleTextQuery(t *testing.T, c *testClient, sql string) ([]describedColumn, [][]string) {
	t.Helper()
	c.send(msgQuery, append([]byte(sql), 0))
	msgs := c.until(msgReadyForQuery)
	var fields []describedColumn
	var rows [][]string
	for _, m := range msgs {
		switch m.tag {
		case msgErrorResponse:
			t.Fatalf("simple query %q error: %s", sql, string(m.body))
		case msgRowDescription:
			fields = decodeRowDescription(t, m.body)
		case msgDataRow:
			rows = append(rows, decodeDataRowText(m.body))
		}
	}
	return fields, rows
}

func decodeDataRowText(body []byte) []string {
	n := int(binary.BigEndian.Uint16(body[0:2]))
	off := 2
	row := make([]string, n)
	for i := range n {
		ln := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
		off += 4
		if ln < 0 {
			row[i] = "<NULL>"
			continue
		}
		row[i] = string(body[off : off+ln])
		off += ln
	}
	return row
}

func TestDirectColumnarWave19PGWireParity(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "pg_wave19.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})

	ddlFmt := `CREATE TABLE %s (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		score BIGINT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		local_ts TIMESTAMP NOT NULL,
		deleted_at TIMESTAMPTZ
	)%s`
	execWireMust(t, c, fmt.Sprintf(ddlFmt, "events", " USING columnar"))
	execWireMust(t, c, fmt.Sprintf(ddlFmt, "events_ref", ""))

	const totalDays = 12
	const perDay = 5
	base := time.Date(2025, 6, 5, 0, 0, 3, 0, time.UTC)

	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	// Insert RowStore oracle rows via prepared Exec so typed timestamps are
	// canonicalized identically to standard SQL inserts (avoiding the separate
	// simple_multi_insert_fast untyped-literal path).
	insRef, err := sess.Prepare(ctx, `INSERT INTO events_ref (id, grp, score, created_at, local_ts, deleted_at) VALUES ($1, $2, $3, $4, $5, $6)`)
	if err != nil {
		t.Fatal(err)
	}
	defer insRef.Close()

	var copyBuf strings.Builder
	id := 1
	for d := range totalDays {
		for j := range perDay {
			tm := base.AddDate(0, 0, d).Add(time.Duration(j*2) * time.Hour)
			ts := tm.Format("2006-01-02 15:04:05.000000+00")
			lts := tm.Format("2006-01-02 15:04:05.000000")
			grp := int64(id % 4)
			score := int64(id * 10)
			delCopy := `\N`
			var delArg any
			if id%5 == 0 {
				dts := tm.Add(time.Hour).Format("2006-01-02 15:04:05.000000+00")
				delCopy = dts
				delArg = dts
			}
			fmt.Fprintf(&copyBuf, "%d\t%d\t%d\t%s\t%s\t%s\n", id, grp, score, ts, lts, delCopy)
			if _, err := insRef.Exec(ctx, []any{int64(id), grp, score, ts, lts, delArg}); err != nil {
				t.Fatalf("insert ref id=%d: %v", id, err)
			}
			id++
		}
	}
	copyBuf.WriteString("\\.\n")
	wantRows := totalDays * perDay

	done := copyWireData(t, c, `COPY events (id, grp, score, created_at, local_ts, deleted_at) FROM STDIN`, copyBuf.String())
	if tag := copyCommandTag(t, done); tag != fmt.Sprintf("COPY %d", wantRows) {
		t.Fatalf("COPY tag = %q, want COPY %d", tag, wantRows)
	}

	queries := []struct {
		name     string
		sql      string
		refSQL   string
		wantOIDs []int32
		wantLen  int
	}{
		{
			name:     "Q2_sum_bigint_oid1700",
			sql:      `SELECT grp, COUNT(*), SUM(score) FROM events WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`,
			refSQL:   `SELECT grp, COUNT(*), SUM(score) FROM events_ref WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`,
			wantOIDs: []int32{oidJSON, oidInt8, oidNumeric},
			wantLen:  4,
		},
		{
			name:     "Q7_date_trunc_day_timestamptz",
			sql:      `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM events WHERE created_at >= '2025-06-05 00:00:00+00' AND created_at < '2025-06-20 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM events_ref WHERE created_at >= '2025-06-05 00:00:00+00' AND created_at < '2025-06-20 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			wantOIDs: []int32{oidText, oidInt8},
			wantLen:  totalDays,
		},
		{
			name:     "Q7_date_trunc_day_timestamp_notz",
			sql:      `SELECT DATE_TRUNC('day', local_ts) AS d, COUNT(*) FROM events WHERE local_ts >= '2025-06-05 00:00:00' AND local_ts < '2025-06-20 00:00:00' GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('day', local_ts) AS d, COUNT(*) FROM events_ref WHERE local_ts >= '2025-06-05 00:00:00' AND local_ts < '2025-06-20 00:00:00' GROUP BY 1 ORDER BY 1`,
			wantOIDs: []int32{oidText, oidInt8},
			wantLen:  totalDays,
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			sFields, sRows := execSimpleTextQuery(t, c, tc.sql)
			eFields, eRows := execExtendedTextQuery(t, c, tc.sql)
			_, rRows := execSimpleTextQuery(t, c, tc.refSQL)

			gotOIDs := make([]int32, len(eFields))
			for i, f := range eFields {
				gotOIDs[i] = f.oid
			}
			if !reflect.DeepEqual(gotOIDs, tc.wantOIDs) {
				t.Fatalf("extended OIDs = %v, want %v (simple=%v)", gotOIDs, tc.wantOIDs, sFields)
			}
			if len(sRows) != tc.wantLen || len(eRows) != tc.wantLen || len(rRows) != tc.wantLen {
				t.Fatalf("row count simple=%d ext=%d ref=%d, want %d", len(sRows), len(eRows), len(rRows), tc.wantLen)
			}
			if !reflect.DeepEqual(sRows, rRows) {
				t.Fatalf("simple mismatch:\ngot:  %v\nwant: %v", sRows, rRows)
			}
			if !reflect.DeepEqual(eRows, rRows) {
				t.Fatalf("extended mismatch:\ngot:  %v\nwant: %v", eRows, rRows)
			}

			// Verify WriteDirectPGv3 handles the exact wire OIDs emitted by pgwire.
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			_, n, handled, err := p.WriteDirectPGv3(ctx, make([]byte, 0, 4096), gotOIDs, []int16{0}, nil, nil)
			if err != nil || !handled || n != int64(tc.wantLen) {
				t.Fatalf("WriteDirectPGv3(%v): handled=%v n=%d err=%v", gotOIDs, handled, n, err)
			}
		})
	}
}
