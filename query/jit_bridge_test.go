package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/exprjit"
)

func TestTieredExprExecutorPromotionParityAndZeroAllocs(t *testing.T) {
	exec := NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()

	p := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(10),
			exprjit.Binary(exprjit.OpGt, 0, 1),
			exprjit.ColRef(1),
		},
		FilterNode: 2,
		ValueNode:  3,
		Sink:       exprjit.SinkMinMaxSumCount,
	}

	// Small repeated calls promote at JITPromoteHits (4).
	var cols [exprjit.MaxCols][]int64
	cols[0] = make([]int64, 64)
	cols[1] = make([]int64, 64)
	for i := range 64 {
		cols[0][i] = int64(i)
		cols[1][i] = int64(i * 3)
	}
	inSmall := exprjit.EvalInput{RowCount: 64, Cols: cols}
	var want, got exprjit.EvalResult
	if err := exprjit.EvalInterpreted(p, &inSmall, &want); err != nil {
		t.Fatal(err)
	}
	for hit := 1; hit <= JITPromoteHits; hit++ {
		got = exprjit.EvalResult{}
		if err := exec.Eval(p, &inSmall, &got); err != nil {
			t.Fatalf("hit %d: %v", hit, err)
		}
		if got != want {
			t.Fatalf("hit %d mismatch: got %+v, want %+v", hit, got, want)
		}
		if hit < JITPromoteHits && exec.IsCompiled(p) {
			t.Fatalf("hit %d promoted too early", hit)
		}
	}
	if !exec.IsCompiled(p) {
		t.Fatalf("expected program to promote after %d hits", JITPromoteHits)
	}

	// Warm zero-alloc gate.
	if a := alloctest.PerRun(50, func() {
		var r exprjit.EvalResult
		_ = exec.Eval(p, &inSmall, &r)
	}); a != 0 {
		t.Fatalf("TieredExprExecutor warm allocs = %v, want 0", a)
	}

	// Large call (>= 4096 rows) promotes immediately on first call.
	pBig := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ColRef(1),
			exprjit.Binary(exprjit.OpAdd, 0, 1),
		},
		FilterNode: -1,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
	}
	var bigCols [exprjit.MaxCols][]int64
	bigCols[0] = make([]int64, JITPromoteRows)
	bigCols[1] = make([]int64, JITPromoteRows)
	for i := range JITPromoteRows {
		bigCols[0][i] = int64(i)
		bigCols[1][i] = 1
	}
	inBig := exprjit.EvalInput{RowCount: JITPromoteRows, Cols: bigCols}
	want, got = exprjit.EvalResult{}, exprjit.EvalResult{}
	_ = exprjit.EvalInterpreted(pBig, &inBig, &want)
	if err := exec.Eval(pBig, &inBig, &got); err != nil {
		t.Fatal(err)
	}
	if got != want || !exec.IsCompiled(pBig) {
		t.Fatalf("large call mismatch/not-compiled: got=%+v want=%+v compiled=%v", got, want, exec.IsCompiled(pBig))
	}
}
