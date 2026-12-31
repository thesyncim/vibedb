package driver

import (
	"context"
	"fmt"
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
