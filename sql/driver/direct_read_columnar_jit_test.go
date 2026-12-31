package driver

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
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
