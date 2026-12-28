package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestPartitionParamPtrHelpersAndNilSafety(t *testing.T) {
	op := sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}

	num := query.Number("42")
	fltNum := query.Number("3.5")
	i64 := int64(42)
	iv := 42
	i32 := int32(42)
	u32 := uint32(42)
	u64 := uint64(42)
	hugeU64 := uint64(math.MaxUint64)
	f64 := float64(42)
	f32 := float32(42)
	nanF64 := math.NaN()
	nanF32 := float32(math.NaN())
	fracF64 := 3.5
	fracF32 := float32(3.5)
	str := "42"
	txt := "hello"
	bs := []byte("42")
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	var (
		nilNum *query.Number
		nilI64 *int64
		nilInt *int
		nilI32 *int32
		nilU32 *uint32
		nilU64 *uint64
		nilF64 *float64
		nilF32 *float32
		nilStr *string
		nilBS  *[]byte
		nilTS  *time.Time
	)

	// parseOperandInt64: valid pointers and values.
	for _, arg := range []any{num, &num, i64, &i64, iv, &iv, i32, &i32, u32, &u32} {
		got, ok := parseOperandInt64(op, []any{arg})
		if !ok || got != 42 {
			t.Fatalf("parseOperandInt64(%T) = (%d, %v), want (42, true)", arg, got, ok)
		}
	}
	// parseOperandInt64: typed nils and invalid values must return ok=false without panicking.
	for _, arg := range []any{nil, nilNum, nilI64, nilInt, nilI32, nilU32, &fltNum} {
		if got, ok := parseOperandInt64(op, []any{arg}); ok {
			t.Fatalf("parseOperandInt64(%T) = (%d, true), want ok=false", arg, got)
		}
	}

	// parseOperandFloat64: valid pointers and values.
	for _, arg := range []any{num, &num, i64, &i64, iv, &iv, i32, &i32, u32, &u32, f64, &f64, f32, &f32} {
		got, ok := parseOperandFloat64(op, []any{arg})
		if !ok || got != 42 {
			t.Fatalf("parseOperandFloat64(%T) = (%g, %v), want (42, true)", arg, got, ok)
		}
	}
	if got, ok := parseOperandFloat64(op, []any{&fltNum}); !ok || got != 3.5 {
		t.Fatalf("parseOperandFloat64(*query.Number(3.5)) = (%g, %v), want (3.5, true)", got, ok)
	}
	for _, arg := range []any{nil, nilNum, nilI64, nilInt, nilI32, nilU32, nilF64, nilF32, &nanF64, &nanF32} {
		if got, ok := parseOperandFloat64(op, []any{arg}); ok {
			t.Fatalf("parseOperandFloat64(%T) = (%g, true), want ok=false", arg, got)
		}
	}

	// parseOperandString: valid pointers and values.
	for _, arg := range []any{txt, &txt, []byte(txt), func() any { b := []byte(txt); return &b }()} {
		got, ok := parseOperandString(op, []any{arg})
		if !ok || got != txt {
			t.Fatalf("parseOperandString(%T) = (%q, %v), want (%q, true)", arg, got, ok, txt)
		}
	}
	for _, arg := range []any{nil, nilStr, nilBS} {
		if got, ok := parseOperandString(op, []any{arg}); ok {
			t.Fatalf("parseOperandString(%T) = (%q, true), want ok=false", arg, got)
		}
	}

	// anyToPartitionPoint: valid pointers and values.
	for _, arg := range []any{i64, &i64, iv, &iv, i32, &i32, u32, &u32, u64, &u64, f64, &f64, f32, &f32, num, &num, str, &str, bs, &bs} {
		pt, ok := anyToPartitionPoint(arg, "bigint")
		if !ok || !pt.isNum || pt.num != 42 {
			t.Fatalf("anyToPartitionPoint(%T) = (%+v, %v), want num=42", arg, pt, ok)
		}
	}
	for _, arg := range []any{ts, &ts} {
		pt, ok := anyToPartitionPoint(arg, "timestamptz")
		if !ok || !pt.isNum || pt.num != ts.UnixNano() {
			t.Fatalf("anyToPartitionPoint(%T) = (%+v, %v), want num=%d", arg, pt, ok, ts.UnixNano())
		}
	}
	for _, arg := range []any{nil, nilI64, nilInt, nilI32, nilU32, nilU64, &hugeU64, nilF64, nilF32, &nanF64, &nanF32, &fracF64, &fracF32, nilTS, nilNum, nilStr, nilBS} {
		if pt, ok := anyToPartitionPoint(arg, "bigint"); ok {
			t.Fatalf("anyToPartitionPoint(%T) = (%+v, true), want ok=false", arg, pt)
		}
	}
}

func TestPartitionParamPtrFastPathRepeated(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "ptr_fast.vdb")
	db, err := Open(dsn)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	execSQLMust(t, ctx, sess, `CREATE TABLE logs (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		host TEXT NOT NULL,
		status BIGINT NOT NULL,
		latency_ms DOUBLE PRECISION NOT NULL,
		body TEXT NOT NULL
	) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,host,ts', partition_interval = '3600000', retention = '7d', skip_columns = 'body')`)
	execSQLMust(t, ctx, sess, `CREATE TABLE services (
		name TEXT PRIMARY KEY,
		tier TEXT NOT NULL
	) USING columnar`)
	for p := 0; p < 6; p++ {
		lo := p * 3_600_000
		hi := (p + 1) * 3_600_000
		execSQLMust(t, ctx, sess, fmt.Sprintf(`CREATE TABLE logs_p%d PARTITION OF logs FOR VALUES FROM (%d) TO (%d)`, p, lo, hi))
	}
	execSQLMust(t, ctx, sess, `INSERT INTO services (name, tier) VALUES ('svc-a', 'tier-1'), ('svc-b', 'tier-2')`)

	// Insert rows using bound *query.Number partition keys across all 6 partitions.
	for p := 0; p < 6; p++ {
		for r := 0; r < 10; r++ {
			id := query.Number(fmt.Sprintf("%d", p*10+r+1))
			ts := query.Number(fmt.Sprintf("%d", p*3_600_000+r*60_000))
			svc := "svc-a"
			status := query.Number("200")
			lat := float64(10 + r)
			body := fmt.Sprintf("ok request %d", r)
			if r%2 == 1 {
				svc = "svc-b"
			}
			if r >= 8 {
				status = query.Number("500")
			}
			if p == 4 && r == 9 {
				body = "upstream_timeout in payments"
			}
			execSQLMust(t, ctx, sess,
				`INSERT INTO logs (id, ts, service, host, status, latency_ms, body) VALUES (?, ?, ?, ?, ?, ?, ?)`,
				&id, &ts, &svc, "h1", &status, &lat, &body)
		}
	}
	execSQLMust(t, ctx, sess, `ALTER TABLE logs SEAL`)
	execSQLMust(t, ctx, sess, `ALTER TABLE services SEAL`)

	// 1. Equi-JOIN + GROUP BY executed 5x repeatedly with bound *query.Number args:
	// every single execution must hit tryExecColumnarEquiJoinLocked (handled == true).
	tsLo := query.Number(fmt.Sprintf("%d", 3*3_600_000))
	tsHi := query.Number(fmt.Sprintf("%d", 5*3_600_000))
	statusLo := query.Number("500")
	joinSQL := `SELECT s.tier, COUNT(*), AVG(l.latency_ms)
		FROM logs l
		JOIN services s ON l.service = s.name
		WHERE l.ts >= $1 AND l.ts < $2 AND l.status >= $3
		GROUP BY s.tier
		ORDER BY s.tier`
	joinArgs := []any{&tsLo, &tsHi, &statusLo}
	joinStmt, err := sess.Prepare(ctx, joinSQL)
	if err != nil {
		t.Fatalf("prepare join: %v", err)
	}
	defer joinStmt.Close()
	wantJoin := [][]any{
		{"tier-1", int64(2), float64(18)},
		{"tier-2", int64(2), float64(19)},
	}
	for iter := 1; iter <= 5; iter++ {
		stImpl := joinStmt.statement
		stImpl.conn.db.mu.RLock()
		rs, handled, jerr := stImpl.tryExecColumnarEquiJoinLocked(ctx, joinArgs)
		if !handled {
			stImpl.conn.db.mu.RUnlock()
			t.Fatalf("Equi-JOIN iter %d: expected tryExecColumnarEquiJoinLocked handled=true with *query.Number params", iter)
		}
		if jerr != nil {
			t.Fatalf("Equi-JOIN iter %d: %v", iter, jerr)
		}
		var got [][]any
		cols := rs.Columns()
		dest := make([]sqldriver.Value, len(cols))
		for {
			if nerr := rs.Next(dest); nerr != nil {
				if errors.Is(nerr, io.EOF) {
					break
				}
				_ = rs.Close()
				t.Fatalf("Equi-JOIN iter %d Next: %v", iter, nerr)
			}
			row := make([]any, len(cols))
			for i, v := range dest {
				switch x := v.(type) {
				case query.Number:
					if iv, err := strconv.ParseInt(string(x), 10, 64); err == nil {
						row[i] = iv
					} else if fv, err := strconv.ParseFloat(string(x), 64); err == nil {
						row[i] = fv
					} else {
						row[i] = string(x)
					}
				case []byte:
					s := string(x)
					if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
						row[i] = iv
					} else if fv, err := strconv.ParseFloat(s, 64); err == nil {
						row[i] = fv
					} else {
						row[i] = s
					}
				case string:
					row[i] = strings.Clone(x)
				default:
					row[i] = v
				}
			}
			got = append(got, row)
		}
		_ = rs.Close()
		assertWideRowsEqual(t, fmt.Sprintf("Equi-JOIN iter %d", iter), got, wantJoin)
	}

	// 2. Filtered SELECT with *query.Number + *string LIKE pattern repeated 5x:
	// verify partition pruning fires and results match every iteration.
	pat := "%upstream_timeout%"
	filterSQL := `SELECT COUNT(*) FROM logs WHERE ts >= $1 AND ts < $2 AND body LIKE $3`
	filterArgs := []any{&tsLo, &tsHi, &pat}
	filterStmt, err := sess.Prepare(ctx, filterSQL)
	if err != nil {
		t.Fatalf("prepare filter: %v", err)
	}
	defer filterStmt.Close()
	plan, err := filterStmt.statement.explainPartitionPruning(ctx, filterArgs)
	if err != nil {
		t.Fatalf("explainPartitionPruning: %v", err)
	}
	if !strings.Contains(plan, "4/6 (scanned: 2)") {
		t.Fatalf("expected 4/6 partitions pruned with *query.Number bounds, got: %q", plan)
	}
	for iter := 1; iter <= 5; iter++ {
		got := queryWideAllRows(t, ctx, sess, filterSQL, filterArgs...)
		assertWideRowsEqual(t, fmt.Sprintf("FilterLike iter %d", iter), got, [][]any{{int64(1)}})
	}

	// 3. TimeBucketGroupBy executed 5x repeatedly with *query.Number bounds.
	bucketSQL := `SELECT (ts / 60000) * 60000, service, COUNT(*), MAX(latency_ms)
		FROM logs
		WHERE ts >= $1 AND ts < $2
		GROUP BY 1, 2
		ORDER BY 1, 2`
	tbLo := query.Number(fmt.Sprintf("%d", 4*3_600_000))
	tbHi := query.Number(fmt.Sprintf("%d", 4*3_600_000+120_000))
	tbArgs := []any{&tbLo, &tbHi}
	wantTB := [][]any{
		{int64(4 * 3_600_000), "svc-a", int64(1), float64(10)},
		{int64(4*3_600_000 + 60_000), "svc-b", int64(1), float64(11)},
	}
	for iter := 1; iter <= 5; iter++ {
		got := queryWideAllRows(t, ctx, sess, bucketSQL, tbArgs...)
		assertWideRowsEqual(t, fmt.Sprintf("TimeBucketGroupBy iter %d", iter), got, wantTB)
	}
}

func TestPartitionSealInheritsParentMetadata(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "seal_meta.vdb")
	db, err := Open(dsn)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	execSQLMust(t, ctx, sess, `CREATE TABLE logs (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		body TEXT NOT NULL
	) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,ts', partition_interval = '1000', retention = '7d', skip_columns = 'body')`)
	execSQLMust(t, ctx, sess, `CREATE TABLE logs_p0 PARTITION OF logs FOR VALUES FROM (0) TO (1000)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE logs_p1 PARTITION OF logs FOR VALUES FROM (1000) TO (2000)`)

	// Sanity-check that cluster_by/skip_columns live on parent, not children.
	sess.conn.db.mu.RLock()
	p0Meta := sess.conn.db.tables.get("logs_p0").meta.Partitioning
	p1Meta := sess.conn.db.tables.get("logs_p1").meta.Partitioning
	if len(p0Meta.ClusterBy) != 0 || len(p0Meta.SkipColumns) != 0 || len(p1Meta.ClusterBy) != 0 || len(p1Meta.SkipColumns) != 0 {
		sess.conn.db.mu.RUnlock()
		t.Fatalf("expected empty child meta, got p0=%+v p1=%+v", p0Meta, p1Meta)
	}
	sess.conn.db.mu.RUnlock()

	// Insert intentionally interleaved (service, ts) rows into both partitions.
	execSQLMust(t, ctx, sess, `INSERT INTO logs (id, ts, service, body) VALUES
		(1, 200, 'svc-b', 'msg one'),
		(2, 300, 'svc-a', 'msg two'),
		(3, 100, 'svc-b', 'msg three'),
		(4, 150, 'svc-a', 'needle_alpha'),
		(5, 1200, 'svc-b', 'msg five'),
		(6, 1300, 'svc-a', 'msg six'),
		(7, 1100, 'svc-b', 'msg seven'),
		(8, 1150, 'svc-a', 'needle_beta')`)

	// Seal via parent table.
	execSQLMust(t, ctx, sess, `ALTER TABLE logs SEAL`)

	// Create a second partitioned table and seal a child directly to confirm
	// direct child SEAL also inherits parent metadata (separate table avoids the
	// pre-existing store/durable SealWideColumnar-before-refreshReusable bug).
	execSQLMust(t, ctx, sess, `CREATE TABLE logs2 (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		body TEXT NOT NULL
	) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,ts', partition_interval = '1000', retention = '7d', skip_columns = 'body')`)
	execSQLMust(t, ctx, sess, `CREATE TABLE logs2_p0 PARTITION OF logs2 FOR VALUES FROM (0) TO (1000)`)
	execSQLMust(t, ctx, sess, `INSERT INTO logs2 (id, ts, service, body) VALUES
		(1, 200, 'svc-b', 'msg one'),
		(2, 300, 'svc-a', 'msg two'),
		(3, 100, 'svc-b', 'msg three'),
		(4, 150, 'svc-a', 'needle_gamma')`)
	execSQLMust(t, ctx, sess, `ALTER TABLE logs2_p0 SEAL`)

	checkChild := func(childName string, wantPairs []struct {
		svc string
		ts  int64
	}, needle string) {
		t.Helper()
		sess.conn.db.mu.RLock()
		tbl := sess.conn.db.tables.get(childName)
		svcCol := findColumnarColIndex(tbl.columnarCols, "service")
		tsCol := findColumnarColIndex(tbl.columnarCols, "ts")
		bodyCol := findColumnarColIndex(tbl.columnarCols, "body")
		var snap durable.Snapshot
		if err := tbl.collection.SnapshotInto(&snap); err != nil {
			sess.conn.db.mu.RUnlock()
			t.Fatalf("SnapshotInto(%s): %v", childName, err)
		}
		sess.conn.db.mu.RUnlock()
		defer snap.Close()

		var (
			rawSc     durable.ColumnarRawScanScratch
			stripeBuf []byte
			blocks    int
		)
		if err := snap.ScanColumnarRawStripesInto(&rawSc, func(v *durable.ColumnarRawBlockView) error {
			blocks++
			if !v.IsWide() {
				return fmt.Errorf("%s: expected wide block", childName)
			}
			sm := v.SkipMeta()
			if !sm.HasVTT1(bodyCol) {
				return fmt.Errorf("%s: expected VTT1 on skip_columns col body (%d)", childName, bodyCol)
			}
			if sm.HasVTT1(svcCol) {
				return fmt.Errorf("%s: did not expect VTT1 on non-skip col service (%d)", childName, svcCol)
			}
			if sm.CanSkipLike(bodyCol, []byte("%"+needle+"%"), false) {
				return fmt.Errorf("%s: must not skip present needle %q", childName, needle)
			}
			if !sm.CanSkipLike(bodyCol, []byte("%absent_zzz_marker%"), false) {
				return fmt.Errorf("%s: expected skip on absent marker", childName)
			}
			var err error
			stripeBuf, err = v.MaterializeStripeInto(stripeBuf)
			if err != nil {
				return err
			}
			var decoded columnbatch.Batch
			if err := columnbatch.DecodeWideStripeChunkInto(&decoded, stripeBuf, 0, v.Rows(), []int{svcCol, tsCol}); err != nil {
				return err
			}
			if decoded.Rows != len(wantPairs) {
				return fmt.Errorf("%s: decoded rows=%d want %d", childName, decoded.Rows, len(wantPairs))
			}
			for i, want := range wantPairs {
				gotSvc := string(decoded.Cols[0].Bytes(i))
				gotTS := decoded.Cols[1].Int64(i)
				if gotSvc != want.svc || gotTS != want.ts {
					return fmt.Errorf("%s row %d: got (%s, %d), want (%s, %d)", childName, i, gotSvc, gotTS, want.svc, want.ts)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("ScanColumnarRawStripesInto(%s): %v", childName, err)
		}
		if blocks != 1 {
			t.Fatalf("%s: blocks=%d want 1", childName, blocks)
		}
	}

	checkChild("logs_p0", []struct {
		svc string
		ts  int64
	}{
		{"svc-a", 150},
		{"svc-a", 300},
		{"svc-b", 100},
		{"svc-b", 200},
	}, "needle_alpha")

	checkChild("logs_p1", []struct {
		svc string
		ts  int64
	}{
		{"svc-a", 1150},
		{"svc-a", 1300},
		{"svc-b", 1100},
		{"svc-b", 1200},
	}, "needle_beta")

	checkChild("logs2_p0", []struct {
		svc string
		ts  int64
	}{
		{"svc-a", 150},
		{"svc-a", 300},
		{"svc-b", 100},
		{"svc-b", 200},
	}, "needle_gamma")
}
