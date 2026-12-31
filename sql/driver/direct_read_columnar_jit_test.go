package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

func TestDurableExprProgColdDistinctNoTier2CompileAndHotPromotes(t *testing.T) {
	ctx := context.Background()
	db, sess := setupWireBinOrdersDB(t, 1000, false)
	defer func() {
		_ = sess.Close()
		_ = db.Close()
	}()

	oids := []int32{pgDirectOIDInt8}
	formats := []int16{1}
	dst := make([]byte, 0, 64<<10)

	// Warm any unrelated one-time init, then snapshot SharedExprJIT stats.
	before := query.SharedExprJIT().Stats()

	// 120 distinct cold non-stencil WHERE predicates on 1,000 rows must stay
	// interpreted on call #1 (0 Tier-2 compiles) and produce exact counts.
	for i := range 120 {
		q := fmt.Sprintf("SELECT id FROM orders WHERE ((status * %d) + (amount * %d) - %d) = %d", (i%7)+2, (i%11)+3, (i%13)+1, i%5)
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %d (%s): %v", i, q, err)
		}
		out, _, handled, err := p.WriteDirectPGv3(ctx, dst[:0], oids, formats, nil, nil)
		if err != nil || !handled {
			_ = p.Close()
			t.Fatalf("direct %d: handled=%v err=%v", i, handled, err)
		}
		_ = out
		_ = p.Close()
	}

	afterCold := query.SharedExprJIT().Stats()
	if got := afterCold.Tier2Compiles - before.Tier2Compiles; got != 0 {
		t.Fatalf("cold 1-shot distinct queries triggered %d Tier-2 compiles, want 0", got)
	}

	// Repeated query promotes on call #2 and stays exact with 0 warm allocs.
	const hotQ = "SELECT id FROM orders WHERE ((status * 3) + (amount * 5) - 7) = 1"
	p, err := sess.Prepare(ctx, hotQ)
	if err != nil {
		t.Fatalf("prepare hot: %v", err)
	}
	defer func() { _ = p.Close() }()

	out1, rows1, handled1, err1 := p.WriteDirectPGv3(ctx, dst[:0], oids, formats, nil, nil)
	if err1 != nil || !handled1 {
		t.Fatalf("hot call 1: handled=%v err=%v", handled1, err1)
	}
	out2, rows2, handled2, err2 := p.WriteDirectPGv3(ctx, make([]byte, 0, len(out1)+64), oids, formats, nil, nil)
	if err2 != nil || !handled2 || rows1 != rows2 || string(out1) != string(out2) {
		t.Fatalf("hot call 2 mismatch: rows=(%d,%d) handled=%v err=%v", rows1, rows2, handled2, err2)
	}
	if !p.statement.directColScan.whereProg.promoted {
		t.Fatal("expected hot query to promote on call #2")
	}
	// Warm call must allocate 0 bytes/op.
	if !raceDetectorEnabled() {
		buf := make([]byte, 0, len(out1)+64)
		allocs := testing.AllocsPerRun(50, func() {
			var err error
			buf, _, _, err = p.WriteDirectPGv3(ctx, buf[:0], oids, formats, nil, nil)
			if err != nil {
				t.Fatalf("warm alloc run: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("promoted durableExprProg warm allocs = %.2f, want 0", allocs)
		}
	}

	// Large table (>= 4096 rows) promotes immediately on call #1.
	var bigProg durableExprProg
	if !bigProg.init(exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(3),
			exprjit.Binary(exprjit.OpMul, 0, 1),
			exprjit.ConstI64(7),
			exprjit.Binary(exprjit.OpAdd, 2, 3),
			exprjit.ConstI64(100),
			exprjit.Binary(exprjit.OpGt, 4, 5),
		},
		FilterNode: 6,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkFilterIndices,
		FloatMode:  exprjit.FloatStrict,
	}) {
		t.Fatal("bigProg.init failed")
	}
	col := make([]int64, exprjit.MorselRows)
	for i := range col {
		col[i] = int64(i)
	}
	in := exprjit.EvalInput{
		RowCount:   len(col),
		OutIndices: make([]uint32, len(col)),
	}
	in.Cols[0] = col
	var res exprjit.EvalResult
	if err := bigProg.eval(&in, &res); err != nil {
		t.Fatalf("bigProg.eval: %v", err)
	}
	if !bigProg.promoted {
		t.Fatal("expected >= 4096 row scan to promote on call #1")
	}
}

func TestDurableExprProgColRangesNarrowingAndMutation(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "colrange.vdb"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE cr_test (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT) USING columnar`); err != nil {
		t.Fatalf("create: %v", err)
	}
	const rows = 512
	var sqlBuf bytes.Buffer
	for start := 1; start <= rows; start += 64 {
		end := min(start+63, rows)
		sqlBuf.Reset()
		sqlBuf.WriteString(`INSERT INTO cr_test (id, a, b) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sqlBuf.WriteByte(',')
			}
			fmt.Fprintf(&sqlBuf, "(%d, %d, %d)", id, id%1000, (id*7)%1000)
		}
		if _, err := sess.Exec(ctx, sqlBuf.String()); err != nil {
			t.Fatalf("insert %d..%d: %v", start, end, err)
		}
	}

	// 1. Multi-agg with OpMul and OpDivConst on bounded non-null columns.
	qAgg := `SELECT SUM(a * b), SUM(a / 7) FROM cr_test`
	pAgg, err := sess.Prepare(ctx, qAgg)
	if err != nil {
		t.Fatalf("prepare agg: %v", err)
	}
	defer func() { _ = pAgg.Close() }()
	aggOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	fmts := []int16{1}
	wantAgg, wantAggRows := encodeQueryAnyRef(t, sess, qAgg, aggOIDs, fmts)
	dst := make([]byte, 0, 1024)
	gotAgg, gotAggRows, handled, err := pAgg.WriteDirectPGv3(ctx, dst[:0], aggOIDs, fmts, nil, nil)
	if err != nil || !handled || gotAggRows != wantAggRows || !bytes.Equal(gotAgg, wantAgg) {
		t.Fatalf("agg mismatch: handled=%v rows=(%d,%d) err=%v", handled, gotAggRows, wantAggRows, err)
	}
	if pAgg.statement.directColScan.multiAgg.prog.prog.ColRangeMask == 0 {
		t.Fatal("expected non-zero ColRangeMask for bounded non-null SUM(a * b), SUM(a / 7)")
	}

	// 2. WHERE predicate with OpMul on bounded non-null columns + warm 0 allocs/op.
	qWhere := `SELECT id FROM cr_test WHERE (a * b) > $1`
	pWhere, err := sess.Prepare(ctx, qWhere)
	if err != nil {
		t.Fatalf("prepare where: %v", err)
	}
	defer func() { _ = pWhere.Close() }()
	idOIDs := []int32{pgDirectOIDInt8}
	args := []any{int64(100_000)}
	wantW, wantWRows := encodeQueryAnyRef(t, sess, qWhere, idOIDs, fmts, args...)
	wBuf := make([]byte, 0, 8192)
	gotW, gotWRows, handled, err := pWhere.WriteDirectPGv3(ctx, wBuf[:0], idOIDs, fmts, args, nil)
	if err != nil || !handled || gotWRows != wantWRows || !bytes.Equal(gotW, wantW) {
		t.Fatalf("where mismatch: handled=%v rows=(%d,%d) err=%v", handled, gotWRows, wantWRows, err)
	}
	if pWhere.statement.directColScan.whereProg.prog.ColRangeMask == 0 {
		t.Fatal("expected non-zero ColRangeMask for bounded non-null WHERE (a * b) > $1")
	}
	// Promote on call #2 and assert 0 allocs/op warm.
	gotW, _, handled, err = pWhere.WriteDirectPGv3(ctx, wBuf[:0], idOIDs, fmts, args, nil)
	if err != nil || !handled {
		t.Fatalf("where call 2: handled=%v err=%v", handled, err)
	}
	if !raceDetectorEnabled() {
		allocs := testing.AllocsPerRun(50, func() {
			var h bool
			var werr error
			wBuf, _, h, werr = pWhere.WriteDirectPGv3(ctx, wBuf[:0], idOIDs, fmts, args, nil)
			if werr != nil || !h {
				t.Fatalf("where alloc run: h=%v err=%v", h, werr)
			}
		})
		if allocs != 0 {
			t.Fatalf("warm ColRanges WHERE allocs = %.2f, want 0", allocs)
		}
	}

	// 3. Query without OpMul/OpDivConst keeps ColRangeMask == 0 (fingerprint invariant).
	qPlain := `SELECT id FROM cr_test WHERE a > $1`
	pPlain, err := sess.Prepare(ctx, qPlain)
	if err != nil {
		t.Fatalf("prepare plain: %v", err)
	}
	defer func() { _ = pPlain.Close() }()
	if _, _, handled, err := pPlain.WriteDirectPGv3(ctx, wBuf[:0], idOIDs, fmts, []any{int64(500)}, nil); err != nil || !handled {
		t.Fatalf("plain where: handled=%v err=%v", handled, err)
	}
	if pPlain.statement.directColScan.whereProg.prog.ColRangeMask != 0 {
		t.Fatalf("expected ColRangeMask == 0 for plain query, got %#x", pPlain.statement.directColScan.whereProg.prog.ColRangeMask)
	}

	// 4. Widening mutation: insert a = 1<<40 (outside 32-bit range). Verify bucket bit drops
	//    and results stay bit-exact.
	if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO cr_test (id, a, b) VALUES (%d, %d, %d)`, rows+1, int64(1)<<40, int64(3))); err != nil {
		t.Fatalf("insert wide row: %v", err)
	}
	wantAgg2, wantAggRows2 := encodeQueryAnyRef(t, sess, qAgg, aggOIDs, fmts)
	gotAgg2, gotAggRows2, handled, err := pAgg.WriteDirectPGv3(ctx, dst[:0], aggOIDs, fmts, nil, nil)
	if err != nil || !handled || gotAggRows2 != wantAggRows2 || !bytes.Equal(gotAgg2, wantAgg2) {
		t.Fatalf("post-widen agg mismatch: handled=%v rows=(%d,%d) err=%v", handled, gotAggRows2, wantAggRows2, err)
	}
	// Column a (index 0) widened past 32-bit, so bit 0 must be cleared.
	if mask := pAgg.statement.directColScan.multiAgg.prog.prog.ColRangeMask; (mask & 1) != 0 {
		t.Fatalf("expected bit 0 cleared after widening a to 1<<40, got mask=%#x", mask)
	}
	wantW2, wantWRows2 := encodeQueryAnyRef(t, sess, qWhere, idOIDs, fmts, args...)
	gotW2, gotWRows2, handled, err := pWhere.WriteDirectPGv3(ctx, wBuf[:0], idOIDs, fmts, args, nil)
	if err != nil || !handled || gotWRows2 != wantWRows2 || !bytes.Equal(gotW2, wantW2) {
		t.Fatalf("post-widen where mismatch: handled=%v rows=(%d,%d) err=%v", handled, gotWRows2, wantWRows2, err)
	}
	if mask := pWhere.statement.directColScan.whereProg.prog.ColRangeMask; (mask & 1) != 0 {
		t.Fatalf("expected bit 0 cleared in whereProg after widening a to 1<<40, got mask=%#x", mask)
	}
}

func TestDurableAndMemoryNewExprJITOopsParityAndErrors(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	i8 := []int32{pgDirectOIDInt8}
	f8 := []int32{pgDirectOIDFloat8}

	assertPGv3BinRowsEqualOrULP := func(t *testing.T, name string, got, want []byte, oids []int32, maxULP uint64) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s len mismatch: got=%d want=%d", name, len(got), len(want))
		}
		if maxULP == 0 {
			if !bytes.Equal(got, want) {
				t.Fatalf("%s parity mismatch: got=%x want=%x", name, got, want)
			}
			return
		}
		off := 0
		for off < len(got) {
			if got[off] != 'D' || want[off] != 'D' {
				t.Fatalf("%s bad DataRow tag at %d: got=%q want=%q", name, off, got[off], want[off])
			}
			gLen := int(binary.BigEndian.Uint32(got[off+1 : off+5]))
			wLen := int(binary.BigEndian.Uint32(want[off+1 : off+5]))
			if gLen != wLen {
				t.Fatalf("%s row len mismatch at %d: got=%d want=%d", name, off, gLen, wLen)
			}
			gCols := int(binary.BigEndian.Uint16(got[off+5 : off+7]))
			wCols := int(binary.BigEndian.Uint16(want[off+5 : off+7]))
			if gCols != wCols || gCols != len(oids) {
				t.Fatalf("%s col count mismatch: got=%d want=%d oids=%d", name, gCols, wCols, len(oids))
			}
			cOff := off + 7
			for c := range gCols {
				gl := int(int32(binary.BigEndian.Uint32(got[cOff : cOff+4])))
				wl := int(int32(binary.BigEndian.Uint32(want[cOff : cOff+4])))
				if gl != wl {
					t.Fatalf("%s col %d len mismatch: got=%d want=%d", name, c, gl, wl)
				}
				cOff += 4
				if gl <= 0 {
					continue
				}
				gb, wb := got[cOff:cOff+gl], want[cOff:cOff+wl]
				if oids[c] == pgDirectOIDFloat8 && gl == 8 {
					gu := binary.BigEndian.Uint64(gb)
					wu := binary.BigEndian.Uint64(wb)
					var ulp uint64
					if gu > wu {
						ulp = gu - wu
					} else {
						ulp = wu - gu
					}
					if ulp > maxULP {
						t.Fatalf("%s col %d float8 diff %d ULPs > %d (got=%g want=%g)",
							name, c, ulp, maxULP, math.Float64frombits(gu), math.Float64frombits(wu))
					}
				} else if !bytes.Equal(gb, wb) {
					t.Fatalf("%s col %d byte mismatch: got=%x want=%x", name, c, gb, wb)
				}
				cOff += gl
			}
			off += 1 + gLen
		}
	}

	checkDurable := func(t *testing.T, sess *Session, name, sql string, oids []int32, fmts []int16, wantHandled bool, checkZeroAlloc bool, maxULP uint64) *Prepared {
		t.Helper()
		p, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("%s prepare (%s): %v", name, sql, err)
		}
		buf := make([]byte, 0, 16384)
		got, gotRows, handled, err := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
		if err != nil {
			_ = p.Close()
			t.Fatalf("%s direct (%s): %v", name, sql, err)
		}
		if handled != wantHandled {
			_ = p.Close()
			t.Fatalf("%s handled=%v, want %v (sql=%s)", name, handled, wantHandled, sql)
		}
		if !wantHandled {
			return p
		}
		want, wantRows := encodeQueryAnyRef(t, sess, sql, oids, fmts)
		if gotRows != wantRows {
			_ = p.Close()
			t.Fatalf("%s row count mismatch (sql=%s): gotRows=%d wantRows=%d", name, sql, gotRows, wantRows)
		}
		assertPGv3BinRowsEqualOrULP(t, name, got, want, oids, maxULP)
		// Promote on call #2 and verify warm 0 allocs/op.
		buf = make([]byte, 0, max(16384, len(got)+64))
		if _, _, h2, err2 := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err2 != nil || !h2 {
			_ = p.Close()
			t.Fatalf("%s call 2: h=%v err=%v", name, h2, err2)
		}
		if checkZeroAlloc && !raceDetectorEnabled() {
			allocs := testing.AllocsPerRun(50, func() {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
				if werr != nil || !h {
					t.Fatalf("%s alloc run: h=%v err=%v", name, h, werr)
				}
			})
			if allocs != 0 {
				_ = p.Close()
				t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
			}
		}
		return p
	}

	t.Run("durable_columnar", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "wave_d_durable.vdb"))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = db.Close() }()
		sess, err := db.NewSession(ctx)
		if err != nil {
			t.Fatalf("session: %v", err)
		}
		defer func() { _ = sess.Close() }()

		if _, err := sess.Exec(ctx, `CREATE TABLE wd_dur (
			id BIGINT PRIMARY KEY,
			grp BIGINT,
			x BIGINT,
			f DOUBLE PRECISION,
			pos_x BIGINT,
			pos_f DOUBLE PRECISION,
			a BIGINT,
			b BIGINT
		) USING columnar`); err != nil {
			t.Fatalf("create: %v", err)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO wd_dur (id, grp, x, f, pos_x, pos_f, a, b) VALUES `)
		const nRows = 128
		for i := range nRows {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := i + 1
			grp := i % 5
			x := i - 64
			f := float64(i-64) * 0.5
			posX := i
			posF := float64(i) * 0.25
			a := i % 40
			b := (i * 3) % 30
			if i%17 == 0 {
				fmt.Fprintf(&sb, "(%d, %d, NULL, NULL, NULL, NULL, %d, %d)", id, grp, a, b)
			} else {
				fmt.Fprintf(&sb, "(%d, %d, %d, %.1f, %d, %.2f, %d, %d)", id, grp, x, f, posX, posF, a, b)
			}
		}
		if _, err := sess.Exec(ctx, sb.String()); err != nil {
			t.Fatalf("insert: %v", err)
		}

		cases := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"where_abs_i64", `SELECT id FROM wd_dur WHERE ABS(x) > 10`, i8},
			{"where_abs_f64", `SELECT id FROM wd_dur WHERE ABS(f) >= 2.5`, i8},
			{"where_sqrt_f64", `SELECT id FROM wd_dur WHERE SQRT(pos_f) > 2.0`, i8},
			{"where_sqrt_i64", `SELECT id FROM wd_dur WHERE SQRT(pos_x) >= 3.0`, i8},
			{"where_mod_op_pos", `SELECT id FROM wd_dur WHERE (x % 7) = 0`, i8},
			{"where_mod_op_neg", `SELECT id FROM wd_dur WHERE (x % -3) = -1`, i8},
			{"where_mod_fn", `SELECT id FROM wd_dur WHERE MOD(x, 7) = 2`, i8},
			{"where_bitand", `SELECT id FROM wd_dur WHERE (x & 15) = 5`, i8},
			{"where_bitor", `SELECT id FROM wd_dur WHERE (x | 8) > 12`, i8},
			{"where_bitxor", `SELECT id FROM wd_dur WHERE (x # 3) = 7`, i8},
			{"where_mixed_bitand_f64", `SELECT id FROM wd_dur WHERE (x & 15) > 3.5`, i8},
			{"where_mixed_abs_f64", `SELECT id FROM wd_dur WHERE ABS(x) > 3.5`, i8},
			{"proj_all", `SELECT id, ABS(x), ABS(f), SQRT(pos_f), SQRT(pos_x), x % 7, MOD(x, 5), x & 15, x | 8, x # 3 FROM wd_dur`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
			{"multi_agg", `SELECT SUM(ABS(x)), SUM(x & 255), SUM(x % 7), SUM(SQRT(pos_f)), MAX(ABS(f)) FROM wd_dur`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}},
		}
		for _, tc := range cases {
			var maxULP uint64
			if tc.name == "multi_agg" {
				// IEEE-754 SUM(SQRT(pos_f)) reassociation between SIMD and scalar reference sums.
				maxULP = 4
			}
			p := checkDurable(t, sess, tc.name, tc.sql, tc.oids, binFmt, true, true, maxULP)
			_ = p.Close()
		}

		// GroupBy with OpMul + OpModConst verifies ColRanges propagation.
		pGrp := checkDurable(t, sess, "groupby_colranges", `SELECT grp, SUM(a * b), SUM(a % 7) FROM wd_dur GROUP BY grp`,
			[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, binFmt, true, true, 0)
		gp := pGrp.statement.directColScan.groupBy
		if gp == nil || (gp.denseProg.prog.ColRangeMask == 0 && gp.hashProg.prog.ColRangeMask == 0) {
			_ = pGrp.Close()
			t.Fatal("expected non-zero ColRangeMask on durable GroupBy SUM(a * b), SUM(a % 7)")
		}
		_ = pGrp.Close()

		// TopK with OpMul filter verifies ColRanges propagation.
		pTopK := checkDurable(t, sess, "topk_colranges", `SELECT id, a FROM wd_dur WHERE (a * b) > 50 ORDER BY id DESC LIMIT 10`,
			[]int32{pgDirectOIDInt8, pgDirectOIDInt8}, binFmt, true, true, 0)
		tp := pTopK.statement.directColScan.topK
		if tp == nil || tp.prog.ColRangeMask == 0 {
			_ = pTopK.Close()
			t.Fatal("expected non-zero ColRangeMask on durable TopK WHERE (a * b) > 50")
		}
		_ = pTopK.Close()

		// Div/mod by zero must fall back cleanly to reference SQL error 22012.
		for _, errSQL := range []string{`SELECT x % 0 FROM wd_dur`, `SELECT MOD(x, 0) FROM wd_dur`} {
			pErr := checkDurable(t, sess, "mod_zero", errSQL, i8, binFmt, false, false, 0)
			_ = pErr.Close()
			_, qErr := sess.Query(ctx, errSQL)
			if qErr == nil || !strings.Contains(strings.ToLower(qErr.Error()), "division by zero") {
				t.Fatalf("expected division by zero for %s, got %v", errSQL, qErr)
			}
		}

		// Negative SQRT must fall back cleanly and return SQL error 2201E.
		if _, err := sess.Exec(ctx, `INSERT INTO wd_dur (id, grp, x, f, pos_x, pos_f, a, b) VALUES (200, 0, 1, 1.0, 1, -1.0, 1, 1)`); err != nil {
			t.Fatalf("insert neg sqrt: %v", err)
		}
		for _, errSQL := range []string{`SELECT SQRT(pos_f) FROM wd_dur`, `SELECT id FROM wd_dur WHERE SQRT(pos_f) > 0`} {
			oids := f8
			if strings.HasPrefix(errSQL, "SELECT id") {
				oids = i8
			}
			pErr := checkDurable(t, sess, "neg_sqrt", errSQL, oids, binFmt, false, false, 0)
			_ = pErr.Close()
			_, qErr := sess.Query(ctx, errSQL)
			if qErr == nil {
				t.Fatalf("expected error for %s, got nil", errSQL)
			}
		}

		// ABS(MinInt64) must fall back cleanly (never silently wrap to MinInt64).
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO wd_dur (id, grp, x, f, pos_x, pos_f, a, b) VALUES (201, 0, %d, 1.0, 1, 1.0, 1, 1)`, int64(math.MinInt64))); err != nil {
			t.Fatalf("insert minint64: %v", err)
		}
		for _, errSQL := range []string{`SELECT ABS(x) FROM wd_dur`, `SELECT id FROM wd_dur WHERE ABS(x) > 0`} {
			pErr := checkDurable(t, sess, "abs_minint64", errSQL, i8, binFmt, false, false, 0)
			_ = pErr.Close()
		}
	})

	t.Run("memory_direct", func(t *testing.T) {
		s := NewMemorySession()
		defer func() { _ = s.Close() }()
		columnExec(t, s, `CREATE TABLE wd_mem (
			id BIGINT PRIMARY KEY,
			x BIGINT NOT NULL,
			pos_x BIGINT NOT NULL,
			a BIGINT NOT NULL,
			b BIGINT NOT NULL
		)`)
		const nRows = 128
		ids := make([]int64, nRows)
		xs := make([]int64, nRows)
		posXs := make([]int64, nRows)
		as := make([]int64, nRows)
		bs := make([]int64, nRows)
		for i := range nRows {
			ids[i] = int64(i + 1)
			xs[i] = int64(i - 64)
			posXs[i] = int64(i)
			as[i] = int64(i % 40)
			bs[i] = int64((i * 3) % 30)
		}
		bw, ok, err := s.BeginMemoryCopyBulk(ctx, "wd_mem", []string{"id", "x", "pos_x", "a", "b"})
		if err != nil || !ok {
			t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
		}
		if err := bw.WriteBatch([]CopyColumnBatch{
			makeCopyIntBatch(ids), makeCopyIntBatch(xs), makeCopyIntBatch(posXs), makeCopyIntBatch(as), makeCopyIntBatch(bs),
		}, nRows); err != nil {
			bw.Close()
			t.Fatalf("WriteBatch: %v", err)
		}
		bw.Close()

		memCases := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"mem_where_abs", `SELECT id FROM wd_mem WHERE ABS(x) > 10`, i8},
			{"mem_where_sqrt_id", `SELECT id FROM wd_mem WHERE SQRT(id) >= 3.0`, i8},
			{"mem_where_sqrt_abs", `SELECT id FROM wd_mem WHERE SQRT(ABS(x)) >= 3.0`, i8},
			{"mem_where_mod_pos", `SELECT id FROM wd_mem WHERE (x % 7) = 0`, i8},
			{"mem_where_mod_neg", `SELECT id FROM wd_mem WHERE (x % -3) = -1`, i8},
			{"mem_where_mod_fn", `SELECT id FROM wd_mem WHERE MOD(x, 7) = 2`, i8},
			{"mem_where_bitand", `SELECT id FROM wd_mem WHERE (x & 15) = 5`, i8},
			{"mem_where_bitor", `SELECT id FROM wd_mem WHERE (x | 8) > 12`, i8},
			{"mem_where_bitxor", `SELECT id FROM wd_mem WHERE (x # 3) = 7`, i8},
			{"mem_where_colranges_mul", `SELECT id FROM wd_mem WHERE (a * b) > 100`, i8},
			{"mem_where_colranges_mod", `SELECT id FROM wd_mem WHERE (a % 7) = 0`, i8},
			{"mem_proj_all", `SELECT id, ABS(x), SQRT(id), SQRT(ABS(x)), x % 7, MOD(x, 5), x & 15, x | 8, x # 3 FROM wd_mem`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
			{"mem_multi_agg", `SELECT SUM(x & 255), SUM(ABS(x)), SUM(SQRT(id)), SUM(a * b) FROM wd_mem`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDInt8}},
		}
		for _, tc := range memCases {
			t.Run(tc.name, func(t *testing.T) {
				p, err := s.Prepare(ctx, tc.sql)
				if err != nil {
					t.Fatalf("prepare (%s): %v", tc.sql, err)
				}
				defer func() { _ = p.Close() }()
				buf := make([]byte, 0, 16384)
				got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
				if err != nil || !handled {
					t.Fatalf("WriteMemoryDirectPGv3 (%s): handled=%v err=%v", tc.sql, handled, err)
				}
				want, wantRows := encodeQueryAnyRef(t, s, tc.sql, tc.oids, binFmt)
				if gotRows != wantRows {
					t.Fatalf("row count mismatch (%s): gotRows=%d wantRows=%d", tc.sql, gotRows, wantRows)
				}
				var maxULP uint64
				if tc.name == "mem_multi_agg" {
					// IEEE-754 SUM(SQRT(id)) reassociation between SIMD and scalar reference sums.
					maxULP = 4
				}
				assertPGv3BinRowsEqualOrULP(t, tc.name, got, want, tc.oids, maxULP)
				if tc.name == "mem_where_colranges_mul" || tc.name == "mem_multi_agg" || tc.name == "mem_where_colranges_mod" {
					exec := s.conn.memory.fastExec()
					if exec == nil || exec.wireProg.ColRangeMask == 0 {
						t.Fatalf("%s expected non-zero wireProg.ColRangeMask", tc.name)
					}
				}
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
					if werr != nil || !h {
						t.Fatalf("warm alloc: h=%v err=%v", h, werr)
					}
				})
			})
		}

		// Memory error-fallback cases (negative/unproven SQRT, div/mod by zero).
		memErrCases := []struct {
			sql     string
			oids    []int32
			wantErr bool
		}{
			{`SELECT SQRT(x) FROM wd_mem`, f8, true},
			{`SELECT SQRT(pos_x) FROM wd_mem`, f8, false}, // memoryColumns lacks data min/max -> safe fallback
			{`SELECT x % 0 FROM wd_mem`, i8, true},
			{`SELECT MOD(x, 0) FROM wd_mem`, i8, true},
		}
		for _, tc := range memErrCases {
			p, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("prepare err case (%s): %v", tc.sql, err)
			}
			_, _, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, tc.oids, binFmt, nil, nil)
			_ = p.Close()
			if err != nil || handled {
				t.Fatalf("expected clean fallback for %s, got handled=%v err=%v", tc.sql, handled, err)
			}
			if tc.wantErr {
				if _, qErr := s.Query(ctx, tc.sql); qErr == nil {
					t.Fatalf("expected reference SQL error for %s, got nil", tc.sql)
				}
			}
		}
	})
}

func TestDurableAndMemoryStrViewHashProbeParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	i8 := []int32{pgDirectOIDInt8}
	i8x2 := []int32{pgDirectOIDInt8, pgDirectOIDInt8}

	makeUUID := func(i int) string {
		return fmt.Sprintf("550e8400-e29b-41d4-a716-%012x", i)
	}
	makeCode := func(i int) string {
		return fmt.Sprintf("c%04d", i)
	}
	buildSQLIn := func(items []string) string {
		var b strings.Builder
		for i, s := range items {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteByte('\'')
			b.WriteString(s)
			b.WriteByte('\'')
		}
		return b.String()
	}

	t.Run("durable_columnar", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "wave_e_strprobe.vdb"))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = db.Close() }()
		sess, err := db.NewSession(ctx)
		if err != nil {
			t.Fatalf("session: %v", err)
		}
		defer func() { _ = sess.Close() }()

		if _, err := sess.Exec(ctx, `CREATE TABLE we_dur (
			id BIGINT PRIMARY KEY,
			uuid_col TEXT,
			code TEXT,
			val BIGINT
		) USING columnar`); err != nil {
			t.Fatalf("create: %v", err)
		}
		const nRows = 500
		var sb strings.Builder
		for start := 0; start < nRows; start += 100 {
			end := min(start+100, nRows)
			sb.Reset()
			sb.WriteString(`INSERT INTO we_dur (id, uuid_col, code, val) VALUES `)
			for i := start; i < end; i++ {
				if i > start {
					sb.WriteByte(',')
				}
				if i%19 == 0 {
					fmt.Fprintf(&sb, "(%d, NULL, NULL, %d)", i+1, i*3)
				} else {
					fmt.Fprintf(&sb, "(%d, '%s', '%s', %d)", i+1, makeUUID(i), makeCode(i), i*3)
				}
			}
			if _, err := sess.Exec(ctx, sb.String()); err != nil {
				t.Fatalf("insert %d..%d: %v", start, end, err)
			}
		}

		uuids := make([]string, 24)
		for i := range uuids {
			uuids[i] = makeUUID(i*17 + 1)
		}
		uuids[23] = makeUUID(99999) // non-existent entry
		codes := make([]string, 16)
		for i := range codes {
			codes[i] = makeCode(i*23 + 2)
		}
		pgArr := "{" + strings.Join(uuids, ",") + "}"
		jsonArr := `["` + strings.Join(uuids, `","`) + `"]`

		cases := []struct {
			name    string
			sql     string
			oids    []int32
			args    []any
			refArgs []any
		}{
			{"uuid_in_24", fmt.Sprintf(`SELECT id FROM we_dur WHERE uuid_col IN (%s)`, buildSQLIn(uuids)), i8, nil, nil},
			{"uuid_not_in_24", fmt.Sprintf(`SELECT id FROM we_dur WHERE uuid_col NOT IN (%s)`, buildSQLIn(uuids)), i8, nil, nil},
			{"code_in_16", fmt.Sprintf(`SELECT id FROM we_dur WHERE code IN (%s)`, buildSQLIn(codes)), i8, nil, nil},
			{"uuid_eq_any_slice", `SELECT id FROM we_dur WHERE uuid_col = ANY($1)`, i8, []any{uuids}, []any{pgArr}},
			{"uuid_eq_any_pgarr", `SELECT id FROM we_dur WHERE uuid_col = ANY($1)`, i8, []any{pgArr}, []any{pgArr}},
			{"uuid_eq_any_json", `SELECT id FROM we_dur WHERE uuid_col = ANY($1)`, i8, []any{jsonArr}, []any{jsonArr}},
			{"uuid_ne_all_slice", `SELECT id FROM we_dur WHERE uuid_col != ALL($1)`, i8, []any{uuids}, []any{pgArr}},
			{"agg_uuid_in_24", fmt.Sprintf(`SELECT COUNT(*), SUM(val) FROM we_dur WHERE uuid_col IN (%s)`, buildSQLIn(uuids)), i8x2, nil, nil},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				p, err := sess.Prepare(ctx, tc.sql)
				if err != nil {
					t.Fatalf("prepare (%s): %v", tc.sql, err)
				}
				defer func() { _ = p.Close() }()
				buf := make([]byte, 0, 16384)
				got, gotRows, handled, err := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, binFmt, tc.args, nil)
				if err != nil || !handled {
					t.Fatalf("WriteDirectPGv3: handled=%v err=%v", handled, err)
				}
				want, wantRows := encodeQueryAnyRef(t, sess, tc.sql, tc.oids, binFmt, tc.refArgs...)
				if gotRows != wantRows || !bytes.Equal(got, want) {
					t.Fatalf("parity mismatch: gotRows=%d wantRows=%d got=%x want=%x", gotRows, wantRows, got, want)
				}
				// Promote on call #2 and verify warm 0 allocs/op.
				if _, _, h2, err2 := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, binFmt, tc.args, nil); err2 != nil || !h2 {
					t.Fatalf("call 2: h=%v err=%v", h2, err2)
				}
				if !raceDetectorEnabled() {
					allocs := testing.AllocsPerRun(50, func() {
						var h bool
						var werr error
						buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, binFmt, tc.args, nil)
						if werr != nil || !h {
							t.Fatalf("alloc run: h=%v err=%v", h, werr)
						}
					})
					if allocs != 0 {
						t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
					}
				}
			})
		}
	})

	t.Run("memory_text_pk", func(t *testing.T) {
		s := NewMemorySession()
		defer func() { _ = s.Close() }()
		columnExec(t, s, `CREATE TABLE we_mem (
			label TEXT PRIMARY KEY,
			val BIGINT NOT NULL
		)`)
		const nRows = 500
		labels := make([]string, nRows)
		vals := make([]int64, nRows)
		for i := range nRows {
			labels[i] = makeUUID(i)
			vals[i] = int64(i * 5)
		}
		bw, ok, err := s.BeginMemoryCopyBulk(ctx, "we_mem", []string{"label", "val"})
		if err != nil || !ok {
			t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
		}
		if err := bw.WriteBatch([]CopyColumnBatch{makeCopyBytesBatch(labels), makeCopyIntBatch(vals)}, nRows); err != nil {
			bw.Close()
			t.Fatalf("WriteBatch: %v", err)
		}
		bw.Close()

		want24 := make([]string, 24)
		for i := range want24 {
			want24[i] = makeUUID(i*19 + 3)
		}
		want24[23] = makeUUID(88888)
		want16 := want24[:16]

		memCases := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"mem_in_24", fmt.Sprintf(`SELECT val FROM we_mem WHERE label IN (%s)`, buildSQLIn(want24)), i8},
			{"mem_not_in_24", fmt.Sprintf(`SELECT val FROM we_mem WHERE label NOT IN (%s)`, buildSQLIn(want24)), i8},
			{"mem_in_16_with_null", fmt.Sprintf(`SELECT val FROM we_mem WHERE label IN (%s, NULL)`, buildSQLIn(want16)), i8},
		}
		for _, tc := range memCases {
			t.Run(tc.name, func(t *testing.T) {
				p, err := s.Prepare(ctx, tc.sql)
				if err != nil {
					t.Fatalf("prepare: %v", err)
				}
				defer func() { _ = p.Close() }()
				buf := make([]byte, 0, 16384)
				got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
				if err != nil || !handled {
					t.Fatalf("WriteMemoryDirectPGv3: handled=%v err=%v", handled, err)
				}
				want, wantRows := encodeQueryAnyRef(t, s, tc.sql, tc.oids, binFmt)
				if gotRows != wantRows || !bytes.Equal(got, want) {
					t.Fatalf("parity mismatch: gotRows=%d wantRows=%d", gotRows, wantRows)
				}
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
					if werr != nil || !h {
						t.Fatalf("warm alloc: h=%v err=%v", h, werr)
					}
				})
			})
		}
	})
}

func BenchmarkDurableHighCardStrInHashProbe(b *testing.B) {
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "bench_strprobe.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	if _, err := sess.Exec(ctx, `CREATE TABLE we_bench (id BIGINT PRIMARY KEY, uuid_col TEXT NOT NULL, val BIGINT NOT NULL) USING columnar`); err != nil {
		b.Fatal(err)
	}
	const nRows = 10_000
	var sb strings.Builder
	for start := 0; start < nRows; start += 250 {
		end := min(start+250, nRows)
		sb.Reset()
		sb.WriteString(`INSERT INTO we_bench (id, uuid_col, val) VALUES `)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, '550e8400-e29b-41d4-a716-%012x', %d)", i+1, i, i*7)
		}
		if _, err := sess.Exec(ctx, sb.String()); err != nil {
			b.Fatal(err)
		}
	}
	var inList strings.Builder
	for i := range 32 {
		if i > 0 {
			inList.WriteString(", ")
		}
		fmt.Fprintf(&inList, "'550e8400-e29b-41d4-a716-%012x'", i*271+5)
	}
	q := fmt.Sprintf(`SELECT id, val FROM we_bench WHERE uuid_col IN (%s)`, inList.String())
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	fmts := []int16{1}
	buf := make([]byte, 0, 8192)
	for range 3 {
		if buf, _, _, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("WriteDirectPGv3_StrViewHashProbe", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var h bool
			buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
			if err != nil || !h {
				b.Fatalf("h=%v err=%v", h, err)
			}
		}
	})
	b.Run("ReferenceQuery", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cur, qErr := sess.Query(ctx, q)
			if qErr != nil {
				b.Fatal(qErr)
			}
			for cur.Next() {
			}
			if cErr := cur.Close(); cErr != nil {
				b.Fatal(cErr)
			}
		}
	})
}

func TestDurableAndMemoryBitNotAndShiftParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	i8 := []int32{pgDirectOIDInt8}
	i4 := []int32{pgDirectOIDInt4}
	i2 := []int32{pgDirectOIDInt2}
	binFmt := []int16{1}

	checkDurable := func(t *testing.T, sess *Session, name, sql string, oids []int32, fmts []int16, wantHandled bool, checkZeroAlloc bool) *Prepared {
		t.Helper()
		p, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("%s prepare (%s): %v", name, sql, err)
		}
		buf := make([]byte, 0, 16384)
		got, gotRows, handled, err := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
		if err != nil {
			_ = p.Close()
			t.Fatalf("%s direct (%s): %v", name, sql, err)
		}
		if handled != wantHandled {
			_ = p.Close()
			t.Fatalf("%s handled=%v, want %v (sql=%s)", name, handled, wantHandled, sql)
		}
		if !wantHandled {
			return p
		}
		want, wantRows := encodeQueryAnyRef(t, sess, sql, oids, fmts)
		if gotRows != wantRows {
			_ = p.Close()
			t.Fatalf("%s row count mismatch (sql=%s): gotRows=%d wantRows=%d", name, sql, gotRows, wantRows)
		}
		if !bytes.Equal(got, want) {
			_ = p.Close()
			t.Fatalf("%s byte mismatch (sql=%s): got=%x want=%x", name, sql, got, want)
		}
		buf = make([]byte, 0, max(16384, len(got)+64))
		if _, _, h2, err2 := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err2 != nil || !h2 {
			_ = p.Close()
			t.Fatalf("%s call 2: h=%v err=%v", name, h2, err2)
		}
		if checkZeroAlloc && !raceDetectorEnabled() {
			allocs := testing.AllocsPerRun(50, func() {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
				if werr != nil || !h {
					t.Fatalf("%s alloc run: h=%v err=%v", name, h, werr)
				}
			})
			if allocs != 0 {
				_ = p.Close()
				t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
			}
		}
		return p
	}

	t.Run("durable_columnar", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "wave_g.vdb"))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = db.Close() }()
		sess, err := db.NewSession(ctx)
		if err != nil {
			t.Fatalf("session: %v", err)
		}
		defer func() { _ = sess.Close() }()

		if _, err := sess.Exec(ctx, `CREATE TABLE wg_dur (
			id BIGINT PRIMARY KEY,
			grp BIGINT,
			x BIGINT,
			i4 INTEGER,
			i4s INTEGER,
			i2 SMALLINT,
			i2s SMALLINT
		) USING columnar`); err != nil {
			t.Fatalf("create: %v", err)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO wg_dur (id, grp, x, i4, i4s, i2, i2s) VALUES `)
		const nRows = 128
		for i := range nRows {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := i + 1
			grp := i % 5
			x := int64(i - 64)
			v4 := int64((i - 64) * 100000)
			if i == 1 {
				v4 = math.MinInt32
			}
			v4s := int64(i - 64) // non-wrapping for << 2
			v2 := int64((i - 64) * 300)
			if i == 2 {
				v2 = math.MinInt16
			}
			v2s := int64(i - 64) // non-wrapping for << 2
			if i%17 == 0 {
				fmt.Fprintf(&sb, "(%d, %d, NULL, NULL, NULL, NULL, NULL)", id, grp)
			} else {
				fmt.Fprintf(&sb, "(%d, %d, %d, %d, %d, %d, %d)", id, grp, x, v4, v4s, v2, v2s)
			}
		}
		if _, err := sess.Exec(ctx, sb.String()); err != nil {
			t.Fatalf("insert: %v", err)
		}

		cases := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"where_bitnot", `SELECT id FROM wg_dur WHERE (0 | ~x) > 0`, i8},
			{"where_shl0", `SELECT id FROM wg_dur WHERE (x << 0) > 0`, i8},
			{"where_shl3", `SELECT id FROM wg_dur WHERE (x << 3) > 80`, i8},
			{"where_shl63_wrap", `SELECT id FROM wg_dur WHERE (x << 63) < 0`, i8},
			{"where_shr0", `SELECT id FROM wg_dur WHERE (x >> 0) < 0`, i8},
			{"where_shr3", `SELECT id FROM wg_dur WHERE (x >> 3) < -2`, i8},
			{"where_shr63", `SELECT id FROM wg_dur WHERE (x >> 63) = -1`, i8},
			{"where_shr100_clamp", `SELECT id FROM wg_dur WHERE (x >> 100) = -1`, i8},
			{"where_int4_bitnot", `SELECT id FROM wg_dur WHERE (0 | ~i4) > 0`, i8},
			{"where_int4_shr2", `SELECT id FROM wg_dur WHERE (i4 >> 2) < 0`, i8},
			{"where_int4_shr40_clamp", `SELECT id FROM wg_dur WHERE (i4 >> 40) = -1`, i8},
			{"where_int4_shl2_safe", `SELECT id FROM wg_dur WHERE (i4s << 2) > 40`, i8},
			{"where_int2_bitnot", `SELECT id FROM wg_dur WHERE (0 | ~i2) > 0`, i8},
			{"where_int2_shr2", `SELECT id FROM wg_dur WHERE (i2 >> 2) < 0`, i8},
			{"where_int2_shr20_clamp", `SELECT id FROM wg_dur WHERE (i2 >> 20) = -1`, i8},
			{"where_int2_shl2_safe", `SELECT id FROM wg_dur WHERE (i2s << 2) > 40`, i8},
			{"where_combo", `SELECT id FROM wg_dur WHERE ((255 & ~x) >> 1) > 80`, i8},
			{"proj_all", `SELECT id, ~x, x << 3, x >> 3, x >> 100, ~i4, i4 >> 2, i4 >> 40, i4s << 2, ~i2, i2 >> 2, i2 >> 20, i2s << 2, (~x & 255) >> 1 FROM wg_dur`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt4, pgDirectOIDInt4, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDInt2, pgDirectOIDInt2, pgDirectOIDInt2, pgDirectOIDInt8}},
			{"multi_agg", `SELECT COUNT(~x), SUM(~x), MIN(x >> 3), MAX(x << 3), SUM((~x & 255) >> 1) FROM wg_dur`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
			{"groupby_shift", `SELECT grp, SUM(x >> 2), SUM(i4s << 2) FROM wg_dur GROUP BY grp`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
			{"topk_bitnot_shift", `SELECT id, x FROM wg_dur WHERE ((255 & ~x) >> 1) > 50 ORDER BY id DESC LIMIT 10`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8}},
		}
		for _, tc := range cases {
			p := checkDurable(t, sess, tc.name, tc.sql, tc.oids, binFmt, true, true)
			_ = p.Close()
		}

		// Clean fallbacks (negative shift, shift >= 64, wrapping INT4/INT2 left-shift).
		fallbacks := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"fb_shl_neg", `SELECT x << -1 FROM wg_dur`, i8},
			{"fb_shr_neg", `SELECT x >> -1 FROM wg_dur`, i8},
			{"fb_shl_64", `SELECT x << 64 FROM wg_dur`, i8},
			{"fb_int4_shl_wrap", `SELECT i4 << 20 FROM wg_dur`, i4},
			{"fb_int2_shl_wrap", `SELECT i2 << 10 FROM wg_dur`, i2},
		}
		for _, tc := range fallbacks {
			p := checkDurable(t, sess, tc.name, tc.sql, tc.oids, binFmt, false, false)
			_ = p.Close()
		}
	})

	t.Run("memory_direct", func(t *testing.T) {
		s := NewMemorySession()
		defer func() { _ = s.Close() }()
		columnExec(t, s, `CREATE TABLE wg_mem (
			id BIGINT PRIMARY KEY,
			x BIGINT NOT NULL,
			i4 INTEGER NOT NULL,
			i4s INTEGER NOT NULL,
			i2 SMALLINT NOT NULL,
			i2s SMALLINT NOT NULL
		)`)
		const nRows = 128
		ids := make([]int64, nRows)
		xs := make([]int64, nRows)
		i4s := make([]int64, nRows)
		i4ss := make([]int64, nRows)
		i2s := make([]int64, nRows)
		i2ss := make([]int64, nRows)
		for i := range nRows {
			ids[i] = int64(i + 1)
			xs[i] = int64(i - 64)
			v4 := int64((i - 64) * 100000)
			if i == 1 {
				v4 = math.MinInt32
			}
			i4s[i] = v4
			i4ss[i] = int64(i - 64)
			v2 := int64((i - 64) * 300)
			if i == 2 {
				v2 = math.MinInt16
			}
			i2s[i] = v2
			i2ss[i] = int64(i - 64)
		}
		bw, ok, err := s.BeginMemoryCopyBulk(ctx, "wg_mem", []string{"id", "x", "i4", "i4s", "i2", "i2s"})
		if err != nil || !ok {
			t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
		}
		if err := bw.WriteBatch([]CopyColumnBatch{
			makeCopyIntBatch(ids), makeCopyIntBatch(xs),
			makeCopyIntBatch(i4s), makeCopyIntBatch(i4ss),
			makeCopyIntBatch(i2s), makeCopyIntBatch(i2ss),
		}, nRows); err != nil {
			bw.Close()
			t.Fatalf("WriteBatch: %v", err)
		}
		bw.Close()

		memCases := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"mem_where_bitnot", `SELECT id FROM wg_mem WHERE (0 | ~x) > 0`, i8},
			{"mem_where_shl3", `SELECT id FROM wg_mem WHERE (x << 3) > 80`, i8},
			{"mem_where_shl63_wrap", `SELECT id FROM wg_mem WHERE (x << 63) < 0`, i8},
			{"mem_where_shr3", `SELECT id FROM wg_mem WHERE (x >> 3) < -2`, i8},
			{"mem_where_shr100_clamp", `SELECT id FROM wg_mem WHERE (x >> 100) = -1`, i8},
			{"mem_where_int4_shr40_clamp", `SELECT id FROM wg_mem WHERE (i4 >> 40) = -1`, i8},
			{"mem_where_int4_shl2_safe", `SELECT id FROM wg_mem WHERE (i4s << 2) > 40`, i8},
			{"mem_where_int2_shr20_clamp", `SELECT id FROM wg_mem WHERE (i2 >> 20) = -1`, i8},
			{"mem_where_int2_shl2_safe", `SELECT id FROM wg_mem WHERE (i2s << 2) > 40`, i8},
			{"mem_where_combo", `SELECT id FROM wg_mem WHERE ((255 & ~x) >> 1) > 80`, i8},
			{"mem_proj_all", `SELECT id, ~x, x << 3, x >> 3, x >> 100, ~i4, i4 >> 2, i4 >> 40, i4s << 2, ~i2, i2 >> 2, i2 >> 20, i2s << 2, (~x & 255) >> 1 FROM wg_mem`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt4, pgDirectOIDInt4, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDInt2, pgDirectOIDInt2, pgDirectOIDInt2, pgDirectOIDInt8}},
			{"mem_multi_agg", `SELECT SUM(~x), MIN(x >> 3), MAX(x << 3), SUM((~x & 255) >> 1) FROM wg_mem`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
		}
		for _, tc := range memCases {
			t.Run(tc.name, func(t *testing.T) {
				p, err := s.Prepare(ctx, tc.sql)
				if err != nil {
					t.Fatalf("prepare (%s): %v", tc.sql, err)
				}
				defer func() { _ = p.Close() }()
				buf := make([]byte, 0, 16384)
				got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
				if err != nil || !handled {
					t.Fatalf("WriteMemoryDirectPGv3 (%s): handled=%v err=%v", tc.sql, handled, err)
				}
				want, wantRows := encodeQueryAnyRef(t, s, tc.sql, tc.oids, binFmt)
				if gotRows != wantRows {
					t.Fatalf("row count mismatch (%s): gotRows=%d wantRows=%d", tc.sql, gotRows, wantRows)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("%s byte mismatch (sql=%s): got=%x want=%x", tc.name, tc.sql, got, want)
				}
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
					if werr != nil || !h {
						t.Fatalf("warm alloc: h=%v err=%v", h, werr)
					}
				})
			})
		}

		// Memory clean fallbacks (negative shift, shift >= 64, wrapping INT4/INT2 left-shift).
		memFallbacks := []struct {
			sql  string
			oids []int32
		}{
			{`SELECT x << -1 FROM wg_mem`, i8},
			{`SELECT x >> -1 FROM wg_mem`, i8},
			{`SELECT x << 64 FROM wg_mem`, i8},
			{`SELECT i4 << 20 FROM wg_mem`, i4},
			{`SELECT i2 << 10 FROM wg_mem`, i2},
		}
		for _, tc := range memFallbacks {
			p, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("prepare fallback (%s): %v", tc.sql, err)
			}
			_, _, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, tc.oids, binFmt, nil, nil)
			_ = p.Close()
			if err != nil || handled {
				t.Fatalf("expected clean fallback for %s, got handled=%v err=%v", tc.sql, handled, err)
			}
		}
	})
}

func TestDurableAndMemoryWireBinaryInt4Int2ParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}

	t.Run("durable_columnar", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "wave_h.vdb"))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = db.Close() }()
		sess, err := db.NewSession(ctx)
		if err != nil {
			t.Fatalf("session: %v", err)
		}
		defer func() { _ = sess.Close() }()

		if _, err := sess.Exec(ctx, `CREATE TABLE wh_dur (
			id BIGINT PRIMARY KEY,
			i4 INTEGER NOT NULL,
			i4s INTEGER NOT NULL,
			i2 SMALLINT NOT NULL,
			i2s SMALLINT NOT NULL,
			i4_n INTEGER,
			i2_n SMALLINT,
			flag BOOLEAN NOT NULL,
			f DOUBLE PRECISION NOT NULL
		) USING columnar`); err != nil {
			t.Fatalf("create: %v", err)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO wh_dur (id, i4, i4s, i2, i2s, i4_n, i2_n, flag, f) VALUES `)
		const nRows = 128
		for i := range nRows {
			if i > 0 {
				sb.WriteByte(',')
			}
			v4 := int64((i - 64) * 100000)
			if i == 1 {
				v4 = math.MinInt32
			}
			v2 := int64((i - 64) * 300)
			if i == 2 {
				v2 = math.MinInt16
			}
			if i%17 == 0 {
				fmt.Fprintf(&sb, "(%d, %d, %d, %d, %d, NULL, NULL, %v, %.2f)", i+1, v4, i-64, v2, i-64, i&1 == 0, float64(i)*0.5)
			} else {
				fmt.Fprintf(&sb, "(%d, %d, %d, %d, %d, %d, %d, %v, %.2f)", i+1, v4, i-64, v2, i-64, v4, v2, i&1 == 0, float64(i)*0.5)
			}
		}
		if _, err := sess.Exec(ctx, sb.String()); err != nil {
			t.Fatalf("insert: %v", err)
		}

		cases := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"nonull_mixed", `SELECT id, i4, i2, flag, f FROM wh_dur`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDBool, pgDirectOIDFloat8}},
			{"nullable_mixed", `SELECT id, i4_n, i2_n, flag, f FROM wh_dur`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDBool, pgDirectOIDFloat8}},
			{"filtered_mixed", `SELECT id, i4_n, i2_n, flag FROM wh_dur WHERE flag = true`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDBool}},
			{"computed_narrow", `SELECT id, ~i4, i4s << 2, ~i2, i2s << 2 FROM wh_dur`,
				[]int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDInt2}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				p, err := sess.Prepare(ctx, tc.sql)
				if err != nil {
					t.Fatalf("prepare: %v", err)
				}
				defer func() { _ = p.Close() }()
				buf := make([]byte, 0, 16384)
				got, gotRows, handled, err := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
				if err != nil || !handled {
					t.Fatalf("WriteDirectPGv3: handled=%v err=%v", handled, err)
				}
				want, wantRows := encodeQueryAnyRef(t, sess, tc.sql, tc.oids, binFmt)
				if gotRows != wantRows || !bytes.Equal(got, want) {
					t.Fatalf("mismatch: gotRows=%d wantRows=%d gotLen=%d wantLen=%d", gotRows, wantRows, len(got), len(want))
				}
				// Verify native wire JIT compiles & caches cleanly for these OIDs.
				if wb, _, _, ok := p.statement.directColScan.cache.wireBinaryMeta(tc.oids, binFmt); !ok || wb == nil {
					t.Fatalf("expected wireBinaryMeta ok for %s", tc.name)
				} else if exprjit.NativeJITSupported() && !wb.IsNative() {
					t.Fatalf("expected native WireBinary for %s", tc.name)
				}
				if _, _, h2, e2 := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil); e2 != nil || !h2 {
					t.Fatalf("call 2: h=%v err=%v", h2, e2)
				}
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, binFmt, nil, nil)
					if werr != nil || !h {
						t.Fatalf("warm alloc: h=%v err=%v", h, werr)
					}
				})
			})
		}

		// Bigint exceeding INT4/INT2 range must safely decline wireBinaryMeta.
		pBig, err := sess.Prepare(ctx, `SELECT id FROM wh_dur`)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = pBig.Close() }()
		if _, err := sess.Exec(ctx, `INSERT INTO wh_dur (id, i4, i4s, i2, i2s, flag, f) VALUES (5000000000, 1, 1, 1, 1, true, 1.0)`); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := pBig.WriteDirectPGv3(ctx, nil, []int32{pgDirectOIDInt8}, binFmt, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, _, ok := pBig.statement.directColScan.cache.wireBinaryMeta([]int32{pgDirectOIDInt4}, binFmt); ok {
			t.Fatalf("expected wireBinaryMeta to decline out-of-range BIGINT as INT4")
		}
		if _, _, _, ok := pBig.statement.directColScan.cache.wireBinaryMeta([]int32{pgDirectOIDInt2}, binFmt); ok {
			t.Fatalf("expected wireBinaryMeta to decline out-of-range BIGINT as INT2")
		}
	})

	t.Run("memory_direct", func(t *testing.T) {
		s := NewMemorySession()
		defer func() { _ = s.Close() }()
		columnExec(t, s, `CREATE TABLE wh_mem (
			id BIGINT PRIMARY KEY,
			i4 INTEGER NOT NULL,
			i2 SMALLINT NOT NULL
		)`)
		const nRows = 128
		ids := make([]int64, nRows)
		i4s := make([]int64, nRows)
		i2s := make([]int64, nRows)
		for i := range nRows {
			ids[i] = int64(i + 1)
			v4 := int64((i - 64) * 100000)
			if i == 1 {
				v4 = math.MinInt32
			}
			i4s[i] = v4
			v2 := int64((i - 64) * 300)
			if i == 2 {
				v2 = math.MinInt16
			}
			i2s[i] = v2
		}
		bw, ok, err := s.BeginMemoryCopyBulk(ctx, "wh_mem", []string{"id", "i4", "i2"})
		if err != nil || !ok {
			t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
		}
		if err := bw.WriteBatch([]CopyColumnBatch{
			makeCopyIntBatch(ids), makeCopyIntBatch(i4s), makeCopyIntBatch(i2s),
		}, nRows); err != nil {
			bw.Close()
			t.Fatalf("WriteBatch: %v", err)
		}
		bw.Close()

		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2}
		for _, tc := range []struct {
			name string
			sql  string
		}{
			{"mem_unfiltered", `SELECT id, i4, i2 FROM wh_mem`},
			{"mem_filtered", `SELECT id, i4, i2 FROM wh_mem WHERE id > 10 AND id <= 110`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := s.Prepare(ctx, tc.sql)
				if err != nil {
					t.Fatalf("prepare: %v", err)
				}
				defer func() { _ = p.Close() }()
				buf := make([]byte, 0, 16384)
				got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], oids, binFmt, nil, nil)
				if err != nil || !handled {
					t.Fatalf("WriteMemoryDirectPGv3: handled=%v err=%v", handled, err)
				}
				want, wantRows := encodeQueryAnyRef(t, s, tc.sql, oids, binFmt)
				if gotRows != wantRows || !bytes.Equal(got, want) {
					t.Fatalf("mismatch: gotRows=%d wantRows=%d gotLen=%d wantLen=%d", gotRows, wantRows, len(got), len(want))
				}
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], oids, binFmt, nil, nil)
					if werr != nil || !h {
						t.Fatalf("warm alloc: h=%v err=%v", h, werr)
					}
				})
			})
		}
	})
}

func BenchmarkDurableWireBinaryInt4Int2(b *testing.B) {
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "bench_wh.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	if _, err := sess.Exec(ctx, `CREATE TABLE wb (
		id BIGINT PRIMARY KEY, i4 INTEGER NOT NULL, i2 SMALLINT NOT NULL, flag BOOLEAN NOT NULL, f DOUBLE PRECISION NOT NULL
	) USING columnar`); err != nil {
		b.Fatal(err)
	}
	const nRows = 4096
	for start := 0; start < nRows; start += 256 {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO wb (id, i4, i2, flag, f) VALUES `)
		for i := start; i < start+256; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, %v, %.2f)", i+1, i-2048, i%1000, i&1 == 0, float64(i)*0.25)
		}
		if _, err := sess.Exec(ctx, sb.String()); err != nil {
			b.Fatal(err)
		}
	}
	const sqlText = `SELECT id, i4, i2, flag, f FROM wb`
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDBool, pgDirectOIDFloat8}
	binFmt := []int16{1}
	p, err := sess.Prepare(ctx, sqlText)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	buf := make([]byte, 0, nRows*64)
	if _, _, h, e := p.WriteDirectPGv3(ctx, buf[:0], oids, binFmt, nil, nil); e != nil || !h {
		b.Fatalf("warmup: h=%v err=%v", h, e)
	}
	b.Run("WriteDirectPGv3_NativeJIT", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, binFmt, nil, nil)
			if werr != nil || !h {
				b.Fatalf("run: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("ReferenceQuery", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cur, qErr := sess.Query(ctx, sqlText)
			if qErr != nil {
				b.Fatal(qErr)
			}
			for cur.Next() {
			}
			if cErr := cur.Close(); cErr != nil {
				b.Fatal(cErr)
			}
		}
	})
}
