package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
)

func execSQLMust(t *testing.T, ctx context.Context, sess *Session, q string, args ...any) {
	t.Helper()
	st, err := sess.Prepare(ctx, q)
	if err != nil {
		t.Fatalf("prepare %q: %v", q, err)
	}
	defer st.Close()
	if _, err := st.Exec(ctx, args); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func queryWideAllRows(t *testing.T, ctx context.Context, sess *Session, q string, args ...any) [][]any {
	t.Helper()
	st, err := sess.Prepare(ctx, q)
	if err != nil {
		t.Fatalf("prepare %q: %v", q, err)
	}
	defer st.Close()
	rs, err := st.Query(ctx, args)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer rs.Close()
	cols := rs.Columns()
	var out [][]any
	for rs.Next() {
		row := make([]any, len(cols))
		for i := range cols {
			cell := rs.Cell(i)
			switch cell.Kind() {
			case query.TypeNull:
				row[i] = nil
			case query.TypeBool:
				b, _ := cell.Bool()
				row[i] = b
			case query.TypeNumber:
				if iv, ok := cell.Int64(); ok {
					row[i] = iv
				} else if fv, ok := cell.Float64(); ok {
					row[i] = fv
				} else {
					row[i] = cell.String()
				}
			case query.TypeString:
				s, _ := cell.Text()
				row[i] = strings.Clone(s)
			default:
				row[i] = cell.String()
			}
		}
		out = append(out, row)
	}
	return out
}

func normalizeValue(v any) any {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case uint64:
		return int64(x)
	case []byte:
		return string(x)
	case float32:
		return float64(x)
	default:
		return v
	}
}

func assertWideRowsEqual(t *testing.T, label string, got, want [][]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d\ngot:  %v\nwant: %v", label, len(got), len(want), got, want)
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s row %d: col count got=%d want=%d", label, i, len(got[i]), len(want[i]))
		}
		for j := range want[i] {
			gv := normalizeValue(got[i][j])
			wv := normalizeValue(want[i][j])
			if gf, gok := gv.(float64); gok {
				if wf, wok := wv.(float64); wok {
					if math.Abs(gf-wf) > 1e-6 {
						t.Fatalf("%s row %d col %d: got=%v want=%v", label, i, j, gv, wv)
					}
					continue
				}
			}
			// Compare int64 vs float64 when AVG returns float vs numeric.
			if gi, gok := gv.(int64); gok {
				if wf, wok := wv.(float64); wok {
					if math.Abs(float64(gi)-wf) > 1e-6 {
						t.Fatalf("%s row %d col %d: got=%v want=%v", label, i, j, gv, wv)
					}
					continue
				}
			}
			if gf, gok := gv.(float64); gok {
				if wi, wok := wv.(int64); wok {
					if math.Abs(gf-float64(wi)) > 1e-6 {
						t.Fatalf("%s row %d col %d: got=%v want=%v", label, i, j, gv, wv)
					}
					continue
				}
			}
			if !reflect.DeepEqual(gv, wv) {
				t.Fatalf("%s row %d col %d: got=%T(%v) want=%T(%v)", label, i, j, gv, gv, wv, wv)
			}
		}
	}
}

func makeLogCopyBatch(ids, tss, statuses []int64, svcs, hosts, bodies []string, lats []float64, svcNull []bool, bodyNull []bool) []CopyColumnBatch {
	n := len(ids)
	noNulls := make([]uint64, (n+63)/64)
	mkBytes := func(vals []string, isNull []bool) CopyColumnBatch {
		nulls := make([]uint64, (n+63)/64)
		nc := 0
		data := make([]byte, 0, n*16)
		offs := make([]uint32, 1, n+1)
		for i, s := range vals {
			if isNull != nil && isNull[i] {
				nulls[i>>6] |= uint64(1) << uint(i&63)
				nc++
			} else {
				data = append(data, s...)
			}
			offs = append(offs, uint32(len(data)))
		}
		return CopyColumnBatch{Kind: CopyColumnBytes, Data: data, Offsets: offs, Nulls: nulls, NullCount: nc}
	}
	return []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: tss, Nulls: noNulls},
		mkBytes(svcs, svcNull),
		mkBytes(hosts, nil),
		{Kind: CopyColumnInt64, Ints: statuses, Nulls: noNulls},
		{Kind: CopyColumnFloat64, Floats: lats, Nulls: noNulls},
		mkBytes(bodies, bodyNull),
	}
}

func TestWideColumnarPartitionedEndToEndParity(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "e2e_parity.vdb")
	db, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Create partitioned USING columnar logs table + USING columnar services dim table.
	execSQLMust(t, ctx, sess, `
		CREATE TABLE logs (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			service TEXT,
			host TEXT,
			status BIGINT NOT NULL,
			latency_ms DOUBLE PRECISION NOT NULL,
			body TEXT
		) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,host,ts', partition_interval = '3600000', retention = '7d')
	`)
	execSQLMust(t, ctx, sess, `
		CREATE TABLE services (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL,
			tier BIGINT NOT NULL
		) USING columnar
	`)

	// Create regular row-store parity tables.
	execSQLMust(t, ctx, sess, `
		CREATE TABLE logs_row (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			service TEXT,
			host TEXT,
			status BIGINT NOT NULL,
			latency_ms DOUBLE PRECISION NOT NULL,
			body TEXT
		)
	`)
	execSQLMust(t, ctx, sess, `
		CREATE TABLE services_row (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL,
			tier BIGINT NOT NULL
		)
	`)

	// Populate services & services_row via streaming COPY FROM.
	dimCols := []string{"id", "name", "tier"}
	dimIDs := []int64{1, 2, 3, 4}
	dimNames := []string{"auth", "billing", "catalog", "gateway"}
	dimTiers := []int64{1, 1, 2, 3}
	dimNoNull := []uint64{0}
	mkDimStr := func(vals []string) CopyColumnBatch {
		var data []byte
		offs := []uint32{0}
		for _, v := range vals {
			data = append(data, v...)
			offs = append(offs, uint32(len(data)))
		}
		return CopyColumnBatch{Kind: CopyColumnBytes, Data: data, Offsets: offs, Nulls: dimNoNull}
	}
	dimBatch := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: dimIDs, Nulls: dimNoNull},
		mkDimStr(dimNames),
		{Kind: CopyColumnInt64, Ints: dimTiers, Nulls: dimNoNull},
	}
	for _, tbl := range []string{"services", "services_row"} {
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		bw, ok, err := sess.BeginCopyBulk(ctx, tbl, dimCols)
		if err != nil || !ok || bw == nil {
			t.Fatalf("BeginCopyBulk(%s): ok=%v err=%v", tbl, ok, err)
		}
		if err := bw.WriteBatch(dimBatch, len(dimIDs)); err != nil {
			t.Fatalf("WriteBatch(%s): %v", tbl, err)
		}
		bw.Close()
		if err := sess.Commit(ctx); err != nil {
			t.Fatalf("Commit(%s): %v", tbl, err)
		}
	}

	// Build 6 hourly partitions of synthetic logs (mixed out-of-order across batches!).
	const numParts = 6
	const rowsPerPart = 1000
	const totalRows = numParts * rowsPerPart
	ids := make([]int64, totalRows)
	tss := make([]int64, totalRows)
	statuses := make([]int64, totalRows)
	svcs := make([]string, totalRows)
	hosts := make([]string, totalRows)
	bodies := make([]string, totalRows)
	lats := make([]float64, totalRows)
	svcNull := make([]bool, totalRows)
	bodyNull := make([]bool, totalRows)

	svcList := []string{"auth", "billing", "catalog", "gateway", "unknown"}
	hostList := []string{"node-a", "node-b", "node-c"}
	statusList := []int64{200, 200, 201, 400, 404, 500, 503}

	for i := 0; i < totalRows; i++ {
		// Deliberately interleave partitions out-of-order.
		part := (i * 5) % numParts
		local := i % rowsPerPart
		ids[i] = int64(i + 1)
		tss[i] = int64(part)*3_600_000 + int64(local)*1000
		if i%37 == 0 {
			svcNull[i] = true
		} else {
			svcs[i] = svcList[(i+part)%len(svcList)]
		}
		hosts[i] = hostList[i%len(hostList)]
		statuses[i] = statusList[(i+part)%len(statusList)]
		lats[i] = 2.0 + float64((i*13)%200)*0.25
		if i%53 == 0 {
			bodyNull[i] = true
		} else if part == 3 && (local == 42 || local == 777) {
			bodies[i] = `upstream_timeout while calling "payments" pool`
		} else if part == 4 && local == 100 {
			bodies[i] = "CLIENT_TIMEOUT waiting for header"
		} else {
			bodies[i] = fmt.Sprintf("request completed code=%d path=/v1/orders/%d", statuses[i], i%64)
		}
	}

	logCols := []string{"id", "ts", "service", "host", "status", "latency_ms", "body"}
	for _, tbl := range []string{"logs", "logs_row"} {
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		bw, ok, err := sess.BeginCopyBulk(ctx, tbl, logCols)
		if err != nil || !ok || bw == nil {
			t.Fatalf("BeginCopyBulk(%s): ok=%v err=%v", tbl, ok, err)
		}
		// Stream in 2000-row chunks.
		for start := 0; start < totalRows; start += 2000 {
			end := min(start+2000, totalRows)
			chunk := makeLogCopyBatch(
				ids[start:end], tss[start:end], statuses[start:end],
				svcs[start:end], hosts[start:end], bodies[start:end],
				lats[start:end], svcNull[start:end], bodyNull[start:end],
			)
			if err := bw.WriteBatch(chunk, end-start); err != nil {
				t.Fatalf("WriteBatch(%s, %d:%d): %v", tbl, start, end, err)
			}
		}
		bw.Close()
		if err := sess.Commit(ctx); err != nil {
			t.Fatalf("Commit(%s): %v", tbl, err)
		}
	}

	// Verify auto-created partitions exist.
	sess.conn.db.mu.RLock()
	partCount := len(sess.conn.db.tables.get("logs").meta.Partitioning.Children)
	sess.conn.db.mu.RUnlock()
	if partCount != numParts {
		t.Fatalf("auto-created partitions = %d, want %d", partCount, numParts)
	}

	// Differential SQL parity suite!
	type parityCase struct {
		name      string
		colSQL    string
		rowSQL    string
		checkStat func(t *testing.T, sess *Session)
	}
	cases := []parityCase{
		{
			name:   "between_eq_like",
			colSQL: `SELECT id, ts, service, body FROM logs WHERE ts BETWEEN 3600000 AND 19000000 AND service = 'billing' AND body LIKE '%timeout%' ORDER BY id`,
			rowSQL: `SELECT id, ts, service, body FROM logs_row WHERE ts BETWEEN 3600000 AND 19000000 AND service = 'billing' AND body LIKE '%timeout%' ORDER BY id`,
			checkStat: func(t *testing.T, s *Session) {
				if !s.conn.exec.Stats.ColumnarScan {
					t.Fatalf("expected ColumnarScan=true, got %+v", s.conn.exec.Stats)
				}
				if s.conn.exec.ColumnarCompressedStats().BlocksSkippedVTT1 == 0 {
					t.Fatalf("expected VTT1 skips > 0, got %+v", s.conn.exec.ColumnarCompressedStats())
				}
			},
		},
		{
			name:   "between_like_no_svc",
			colSQL: `SELECT id, body FROM logs WHERE ts BETWEEN 3600000 AND 19000000 AND body LIKE '%timeout%' ORDER BY id`,
			rowSQL: `SELECT id, body FROM logs_row WHERE ts BETWEEN 3600000 AND 19000000 AND body LIKE '%timeout%' ORDER BY id`,
			checkStat: func(t *testing.T, s *Session) {
				if s.conn.exec.ColumnarCompressedStats().BlocksSkippedVTT1 == 0 {
					t.Fatalf("expected VTT1 skips > 0, got %+v", s.conn.exec.ColumnarCompressedStats())
				}
			},
		},
		{
			name:   "ilike",
			colSQL: `SELECT id, body FROM logs WHERE body ILIKE '%TIMEOUT%' ORDER BY id`,
			rowSQL: `SELECT id, body FROM logs_row WHERE body ILIKE '%TIMEOUT%' ORDER BY id`,
			checkStat: func(t *testing.T, s *Session) {
				if s.conn.exec.ColumnarCompressedStats().BlocksSkippedVTT1 == 0 {
					t.Fatalf("expected VTT1 skips > 0 for ILIKE, got %+v", s.conn.exec.ColumnarCompressedStats())
				}
			},
		},
		{
			name:   "in_and_or_nulls",
			colSQL: `SELECT id, service, status FROM logs WHERE service IN ('auth', 'billing') AND (status = 500 OR status = 503) ORDER BY id LIMIT 25 OFFSET 5`,
			rowSQL: `SELECT id, service, status FROM logs_row WHERE service IN ('auth', 'billing') AND (status = 500 OR status = 503) ORDER BY id LIMIT 25 OFFSET 5`,
		},
		{
			name:   "null_check",
			colSQL: `SELECT COUNT(*) FROM logs WHERE service IS NULL OR body IS NULL`,
			rowSQL: `SELECT COUNT(*) FROM logs_row WHERE service IS NULL OR body IS NULL`,
		},
		{
			name:   "equi_join_group_by_avg",
			colSQL: `SELECT s.tier, COUNT(*), AVG(l.latency_ms) FROM logs l JOIN services s ON l.service = s.name WHERE l.ts >= 3600000 AND l.status >= 500 GROUP BY s.tier ORDER BY s.tier`,
			rowSQL: `SELECT s.tier, COUNT(*), AVG(l.latency_ms) FROM logs_row l JOIN services_row s ON l.service = s.name WHERE l.ts >= 3600000 AND l.status >= 500 GROUP BY s.tier ORDER BY s.tier`,
			checkStat: func(t *testing.T, s *Session) {
				if !s.conn.exec.Stats.ColumnarScan {
					t.Fatalf("expected compressed equi-JOIN ColumnarScan=true, got %+v", s.conn.exec.Stats)
				}
				if s.conn.exec.Stats.JoinPairs == 0 {
					t.Fatalf("expected JoinPairs > 0 from CompressedDictEquiJoinInto, got %+v", s.conn.exec.Stats)
				}
			},
		},
		{
			name:   "left_join_fallback_parity",
			colSQL: `SELECT s.name, COUNT(l.id) FROM services s LEFT JOIN logs l ON s.name = l.service AND l.status = 503 GROUP BY s.name ORDER BY s.name`,
			rowSQL: `SELECT s.name, COUNT(l.id) FROM services_row s LEFT JOIN logs_row l ON s.name = l.service AND l.status = 503 GROUP BY s.name ORDER BY s.name`,
		},
		{
			name:   "time_bucket_group_by",
			colSQL: `SELECT (ts / 60000) * 60000, service, COUNT(*), MAX(latency_ms) FROM logs WHERE ts >= 3600000 AND ts < 10800000 GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 30 OFFSET 5`,
			rowSQL: `SELECT (ts / 60000) * 60000, service, COUNT(*), MAX(latency_ms) FROM logs_row WHERE ts >= 3600000 AND ts < 10800000 GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 30 OFFSET 5`,
			checkStat: func(t *testing.T, s *Session) {
				if !s.conn.exec.Stats.ColumnarScan {
					t.Fatalf("expected ColumnarScan=true on time-bucket GROUP BY, got %+v", s.conn.exec.Stats)
				}
			},
		},
		{
			name:   "order_limit_offset",
			colSQL: `SELECT id, latency_ms, service FROM logs WHERE ts >= 7200000 ORDER BY latency_ms DESC, id ASC LIMIT 20 OFFSET 10`,
			rowSQL: `SELECT id, latency_ms, service FROM logs_row WHERE ts >= 7200000 ORDER BY latency_ms DESC, id ASC LIMIT 20 OFFSET 10`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := queryWideAllRows(t, ctx, sess, tc.colSQL)
			if tc.checkStat != nil {
				tc.checkStat(t, sess)
			}
			want := queryWideAllRows(t, ctx, sess, tc.rowSQL)
			assertWideRowsEqual(t, tc.name, got, want)
		})
	}

	// Verify close & reopen persistence.
	sess.Close()
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db, err = Open(dsn)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	sess, err = db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	afterReopen := queryWideAllRows(t, ctx, sess, `SELECT COUNT(*) FROM logs`)
	if normalizeValue(afterReopen[0][0]) != int64(totalRows) {
		t.Fatalf("COUNT(*) after reopen = %v, want %d", afterReopen[0][0], totalRows)
	}

	// Verify EXPIRE PARTITIONS drops old partitions and keeps remaining exact.
	execSQLMust(t, ctx, sess, `ALTER TABLE logs EXPIRE PARTITIONS BEFORE 7200000`)
	afterExpCol := queryWideAllRows(t, ctx, sess, `SELECT COUNT(*) FROM logs`)
	afterExpRow := queryWideAllRows(t, ctx, sess, `SELECT COUNT(*) FROM logs_row WHERE ts >= 7200000`)
	assertWideRowsEqual(t, "after_expire", afterExpCol, afterExpRow)
}

func TestWideColumnarTimeBucketEdgeCasesParity(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "tb_edge.vdb")
	db, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQLMust(t, ctx, sess, `
		CREATE TABLE tb_col (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			service TEXT,
			status BIGINT NOT NULL,
			latency_ms DOUBLE PRECISION
		) USING columnar
	`)
	execSQLMust(t, ctx, sess, `
		CREATE TABLE tb_row (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			service TEXT,
			status BIGINT NOT NULL,
			latency_ms DOUBLE PRECISION
		)
	`)

	const rows = 400
	svcs := []string{"auth", "billing", "catalog", "gateway"}
	noNulls := make([]uint64, (rows+63)/64)
	svcNulls := make([]uint64, (rows+63)/64)
	latNulls := make([]uint64, (rows+63)/64)
	ids := make([]int64, rows)
	tss := make([]int64, rows)
	statuses := make([]int64, rows)
	lats := make([]float64, rows)
	var sData []byte
	sOffs := make([]uint32, 1, rows+1)
	svcNC, latNC := 0, 0
	for i := 0; i < rows; i++ {
		ids[i] = int64(i + 1)
		// Spans -200,000 ms to +199,000 ms -> tests exact SQL truncation toward zero!
		tss[i] = int64(i-200) * 1000
		statuses[i] = int64(200 + (i%5)*50)
		if i%19 == 0 {
			latNulls[i>>6] |= uint64(1) << uint(i&63)
			latNC++
		} else {
			lats[i] = 1.0 + float64(i%40)*0.5
		}
		if i%23 == 0 {
			svcNulls[i>>6] |= uint64(1) << uint(i&63)
			svcNC++
		} else {
			sData = append(sData, svcs[i%len(svcs)]...)
		}
		sOffs = append(sOffs, uint32(len(sData)))
	}
	batch := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: tss, Nulls: noNulls},
		{Kind: CopyColumnBytes, Data: sData, Offsets: sOffs, Nulls: svcNulls, NullCount: svcNC},
		{Kind: CopyColumnInt64, Ints: statuses, Nulls: noNulls},
		{Kind: CopyColumnFloat64, Floats: lats, Nulls: latNulls, NullCount: latNC},
	}
	cols := []string{"id", "ts", "service", "status", "latency_ms"}
	for _, tbl := range []string{"tb_col", "tb_row"} {
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		bw, ok, err := sess.BeginCopyBulk(ctx, tbl, cols)
		if err != nil || !ok {
			t.Fatalf("BeginCopyBulk(%s): ok=%v err=%v", tbl, ok, err)
		}
		if err := bw.WriteBatch(batch, rows); err != nil {
			t.Fatal(err)
		}
		bw.Close()
		if err := sess.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name string
		q    string
	}{
		{
			name: "neg_mul_having_order_limit",
			q:    `SELECT (ts / 60000) * 60000, service, COUNT(*), COUNT(latency_ms), SUM(status), MIN(latency_ms), MAX(latency_ms), AVG(latency_ms) FROM %s WHERE ts >= -180000 AND ts < 180000 GROUP BY 1, 2 HAVING COUNT(*) >= 3 ORDER BY 1 DESC, 2 ASC LIMIT 15 OFFSET 1`,
		},
		{
			name: "neg_div_only",
			q:    `SELECT ts / 60000, COUNT(*), MAX(latency_ms) FROM %s GROUP BY 1 ORDER BY 1 ASC`,
		},
		{
			name: "bucket_with_null_svc_filter",
			q:    `SELECT (ts / 60000) * 60000, service, COUNT(*) FROM %s WHERE service = 'auth' GROUP BY 1, 2 ORDER BY 1 ASC`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := queryWideAllRows(t, ctx, sess, fmt.Sprintf(tc.q, "tb_col"))
			if !sess.conn.exec.Stats.ColumnarScan {
				t.Fatalf("expected ColumnarScan=true for %s, got %+v", tc.name, sess.conn.exec.Stats)
			}
			want := queryWideAllRows(t, ctx, sess, fmt.Sprintf(tc.q, "tb_row"))
			assertWideRowsEqual(t, tc.name, got, want)
		})
	}
}

func TestWideColumnarCopyEdgeCasesAndDupFailClosed(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "wide_copy_edge.vdb")
	db, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Non-partitioned USING columnar table with nullable omitted column.
	execSQLMust(t, ctx, sess, `
		CREATE TABLE events (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			service TEXT,
			note TEXT
		) USING columnar
	`)

	// Explicit column list omitting `note`.
	cols := []string{"id", "ts", "service"}
	noNulls := []uint64{0}
	mkStr := func(vals []string) CopyColumnBatch {
		var data []byte
		offs := []uint32{0}
		for _, v := range vals {
			data = append(data, v...)
			offs = append(offs, uint32(len(data)))
		}
		return CopyColumnBatch{Kind: CopyColumnBytes, Data: data, Offsets: offs, Nulls: noNulls}
	}

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginCopyBulk(events): ok=%v err=%v", ok, err)
	}
	b1 := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: []int64{1, 2, 3}, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: []int64{100, 200, 300}, Nulls: noNulls},
		mkStr([]string{"a", "b", "c"}),
	}
	if err := bw.WriteBatch(b1, 3); err != nil {
		t.Fatalf("WriteBatch 1: %v", err)
	}
	// Commit WITHOUT calling bw.Close() (matching pgwire/copy.go!).
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit 1: %v", err)
	}

	got := queryWideAllRows(t, ctx, sess, `SELECT id, service, note FROM events ORDER BY id`)
	if len(got) != 3 || got[0][2] != nil || normalizeValue(got[1][1]) != "b" {
		t.Fatalf("unexpected rows after omitted-col copy: %v", got)
	}

	// Rollback discards buffered rows cleanly.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk rollback: ok=%v err=%v", ok, err)
	}
	bRB := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: []int64{10, 11}, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: []int64{100, 200}, Nulls: noNulls},
		mkStr([]string{"x", "y"}),
	}
	if err := bw.WriteBatch(bRB, 2); err != nil {
		t.Fatalf("WriteBatch rollback: %v", err)
	}
	if err := sess.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	afterRB := queryWideAllRows(t, ctx, sess, `SELECT COUNT(*) FROM events`)
	if normalizeValue(afterRB[0][0]) != int64(3) {
		t.Fatalf("COUNT(*) after rollback = %v, want 3", afterRB[0][0])
	}

	// Duplicate PK against existing committed row fails closed!
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk dup: ok=%v err=%v", ok, err)
	}
	bDup := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: []int64{99, 2}, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: []int64{100, 200}, Nulls: noNulls},
		mkStr([]string{"ok", "dup"}),
	}
	if err := bw.WriteBatch(bDup, 2); err != nil {
		t.Fatalf("WriteBatch dup: %v", err)
	}
	err = sess.Commit(ctx)
	if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey on commit, got %v", err)
	}
	_ = sess.Rollback(ctx)
	afterDup := queryWideAllRows(t, ctx, sess, `SELECT COUNT(*) FROM events`)
	if normalizeValue(afterDup[0][0]) != int64(3) {
		t.Fatalf("COUNT(*) after dup fail = %v, want 3", afterDup[0][0])
	}
}

func TestWideColumnarCopyMultiBlockOverflow65536(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "wide_copy_70k.vdb")
	db, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQLMust(t, ctx, sess, `
		CREATE TABLE big_logs (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			service TEXT,
			body TEXT
		) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,ts', partition_interval = '86400000')
	`)

	const total = 70000
	cols := []string{"id", "ts", "service", "body"}
	svcs := []string{"auth", "billing", "catalog", "gateway"}

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "big_logs", cols)
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk(big_logs): ok=%v err=%v", ok, err)
	}
	const chunk = 5000
	for start := 0; start < total; start += chunk {
		n := min(chunk, total-start)
		ids := make([]int64, n)
		tss := make([]int64, n)
		nulls := make([]uint64, (n+63)/64)
		var sData, bData []byte
		sOffs := make([]uint32, 1, n+1)
		bOffs := make([]uint32, 1, n+1)
		for i := 0; i < n; i++ {
			id := int64(start + i + 1)
			ids[i] = id
			tss[i] = int64(start+i) * 100 // all in 1 daily partition -> triggers >65536 flush + seal!
			sData = append(sData, svcs[id%4]...)
			sOffs = append(sOffs, uint32(len(sData)))
			if id == 69123 {
				bData = append(bData, "critical_needle_overflow_block"...)
			} else {
				bData = append(bData, "normal log message ok"...)
			}
			bOffs = append(bOffs, uint32(len(bData)))
		}
		batch := []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: ids, Nulls: nulls},
			{Kind: CopyColumnInt64, Ints: tss, Nulls: nulls},
			{Kind: CopyColumnBytes, Data: sData, Offsets: sOffs, Nulls: nulls},
			{Kind: CopyColumnBytes, Data: bData, Offsets: bOffs, Nulls: nulls},
		}
		if err := bw.WriteBatch(batch, n); err != nil {
			t.Fatalf("WriteBatch %d: %v", start, err)
		}
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	cntRows := queryWideAllRows(t, ctx, sess, `SELECT COUNT(*) FROM big_logs`)
	if normalizeValue(cntRows[0][0]) != int64(total) {
		t.Fatalf("big_logs COUNT(*) = %v, want %d", cntRows[0][0], total)
	}
	hitRows := queryWideAllRows(t, ctx, sess, `SELECT id FROM big_logs WHERE body LIKE '%critical_needle_overflow_block%'`)
	if len(hitRows) != 1 || normalizeValue(hitRows[0][0]) != int64(69123) {
		t.Fatalf("expected [69123], got %v", hitRows)
	}
}

func BenchmarkWideColumnarVsRowSQL(b *testing.B) {
	ctx := context.Background()
	dsn := filepath.Join(b.TempDir(), "bench_e2e.vdb")
	db, err := Open(dsn)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()

	run := func(q string) {
		st, err := sess.Prepare(ctx, q)
		if err != nil {
			b.Fatalf("prepare %q: %v", q, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			b.Fatalf("exec %q: %v", q, err)
		}
	}

	run(`CREATE TABLE logs_col (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, service TEXT, host TEXT, status BIGINT NOT NULL, latency_ms DOUBLE PRECISION NOT NULL, body TEXT) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,host,ts', partition_interval = '3600000')`)
	run(`CREATE TABLE logs_row (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, service TEXT, host TEXT, status BIGINT NOT NULL, latency_ms DOUBLE PRECISION NOT NULL, body TEXT)`)
	run(`CREATE TABLE svcs_col (id BIGINT PRIMARY KEY, name TEXT NOT NULL, tier BIGINT NOT NULL) USING columnar`)
	run(`CREATE TABLE svcs_row (id BIGINT PRIMARY KEY, name TEXT NOT NULL, tier BIGINT NOT NULL)`)

	dimCols := []string{"id", "name", "tier"}
	dimNoNull := []uint64{0}
	var dn []byte
	do := []uint32{0}
	for _, s := range []string{"auth", "billing", "catalog", "gateway", "orders", "search"} {
		dn = append(dn, s...)
		do = append(do, uint32(len(dn)))
	}
	dimBatch := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: []int64{1, 2, 3, 4, 5, 6}, Nulls: dimNoNull},
		{Kind: CopyColumnBytes, Data: dn, Offsets: do, Nulls: dimNoNull},
		{Kind: CopyColumnInt64, Ints: []int64{1, 1, 2, 2, 3, 3}, Nulls: dimNoNull},
	}
	for _, tbl := range []string{"svcs_col", "svcs_row"} {
		_ = sess.Begin(ctx, TxOptions{})
		bw, _, _ := sess.BeginCopyBulk(ctx, tbl, dimCols)
		_ = bw.WriteBatch(dimBatch, 6)
		bw.Close()
		if err := sess.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}

	// 12 hourly partitions x 8000 rows = 96,000 rows.
	const numParts = 12
	const rowsPerPart = 8000
	const totalRows = numParts * rowsPerPart
	svcList := []string{"auth", "billing", "catalog", "gateway", "orders", "search"}
	hostList := []string{"n1", "n2", "n3", "n4"}
	statusList := []int64{200, 200, 200, 201, 404, 500, 503}
	logCols := []string{"id", "ts", "service", "host", "status", "latency_ms", "body"}

	loadTable := func(tbl string) time.Duration {
		start := time.Now()
		_ = sess.Begin(ctx, TxOptions{})
		bw, ok, err := sess.BeginCopyBulk(ctx, tbl, logCols)
		if err != nil || !ok {
			b.Fatalf("BeginCopyBulk(%s): ok=%v err=%v", tbl, ok, err)
		}
		for p := 0; p < numParts; p++ {
			ids := make([]int64, rowsPerPart)
			tss := make([]int64, rowsPerPart)
			statuses := make([]int64, rowsPerPart)
			lats := make([]float64, rowsPerPart)
			svcs := make([]string, rowsPerPart)
			hosts := make([]string, rowsPerPart)
			bodies := make([]string, rowsPerPart)
			for r := 0; r < rowsPerPart; r++ {
				id := int64(p*rowsPerPart + r + 1)
				ids[r] = id
				tss[r] = int64(p)*3_600_000 + int64(r)*100
				svcs[r] = svcList[(r+p)%len(svcList)]
				hosts[r] = hostList[r%len(hostList)]
				statuses[r] = statusList[(r+p)%len(statusList)]
				lats[r] = 1.0 + float64((r*7+p)%100)*0.5
				if p == 7 && r == 42 {
					bodies[r] = "upstream_timeout calling payments backend"
				} else {
					bodies[r] = fmt.Sprintf("GET /api/v1/items/%d status=%d ok", r%32, statuses[r])
				}
			}
			batch := makeLogCopyBatch(ids, tss, statuses, svcs, hosts, bodies, lats, nil, nil)
			if err := bw.WriteBatch(batch, rowsPerPart); err != nil {
				b.Fatal(err)
			}
		}
		bw.Close()
		if err := sess.Commit(ctx); err != nil {
			b.Fatal(err)
		}
		return time.Since(start)
	}

	colIngest := loadTable("logs_col")
	rowIngest := loadTable("logs_row")
	b.Logf("COPY %d rows: wide_columnar=%v row_store=%v", totalRows, colIngest, rowIngest)

	benchQuery := func(name, q string) {
		b.Run(name, func(b *testing.B) {
			st, err := sess.Prepare(ctx, q)
			if err != nil {
				b.Fatal(err)
			}
			defer st.Close()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rs, err := st.Query(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				for rs.Next() {
				}
				_ = rs.Close()
			}
		})
	}

	benchQuery("FilterLike/WideColumnar", `SELECT COUNT(*) FROM logs_col WHERE ts >= 10800000 AND body LIKE '%upstream_timeout%'`)
	benchQuery("FilterLike/RowStore", `SELECT COUNT(*) FROM logs_row WHERE ts >= 10800000 AND body LIKE '%upstream_timeout%'`)
	benchQuery("EquiJoinGroupBy/WideColumnar", `SELECT s.tier, COUNT(*), AVG(l.latency_ms) FROM logs_col l JOIN svcs_col s ON l.service = s.name WHERE l.ts >= 10800000 AND l.status >= 500 GROUP BY s.tier`)
	benchQuery("EquiJoinGroupBy/RowStore", `SELECT s.tier, COUNT(*), AVG(l.latency_ms) FROM logs_row l JOIN svcs_row s ON l.service = s.name WHERE l.ts >= 10800000 AND l.status >= 500 GROUP BY s.tier`)
	benchQuery("TimeBucketGroupBy/WideColumnar", `SELECT (ts / 60000) * 60000, service, COUNT(*), MAX(latency_ms) FROM logs_col WHERE ts >= 18000000 AND ts < 25200000 GROUP BY 1, 2`)
	benchQuery("TimeBucketGroupBy/RowStore", `SELECT (ts / 60000) * 60000, service, COUNT(*), MAX(latency_ms) FROM logs_row WHERE ts >= 18000000 AND ts < 25200000 GROUP BY 1, 2`)
}
