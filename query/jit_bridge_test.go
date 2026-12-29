package query

import (
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	exprjit "github.com/thesyncim/vibeexpr"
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

func TestTieredExprExecutorLifecycleConcurrencyAndZeroValue(t *testing.T) {
	var zero *TieredExprExecutor
	if err := zero.Close(); err != nil {
		t.Fatalf("nil Close: %v", err)
	}
	var empty TieredExprExecutor
	if err := empty.Close(); err != nil {
		t.Fatalf("zero Close: %v", err)
	}
	p := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(5),
			exprjit.Binary(exprjit.OpGe, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  -1,
		Sink:       exprjit.SinkCount,
	}
	var cols [exprjit.MaxCols][]int64
	cols[0] = []int64{1, 5, 6, 2, 9, 5}
	in := exprjit.EvalInput{RowCount: len(cols[0]), Cols: cols}
	var res exprjit.EvalResult
	if zero.IsCompiled(p) || empty.IsCompiled(p) {
		t.Fatal("nil/zero executor reported compiled")
	}
	if err := zero.Eval(p, &in, &res); !errors.Is(err, exprjit.ErrBounds) {
		t.Fatalf("nil Eval err = %v, want ErrBounds", err)
	}
	if err := empty.Eval(p, &in, &res); !errors.Is(err, exprjit.ErrBounds) {
		t.Fatalf("zero Eval err = %v, want ErrBounds", err)
	}

	exec := NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 64 {
				var r exprjit.EvalResult
				if err := exec.Eval(p, &in, &r); err != nil {
					t.Errorf("concurrent Eval: %v", err)
					return
				}
				if r.Count != 4 {
					t.Errorf("concurrent count = %d, want 4", r.Count)
					return
				}
				_ = exec.IsCompiled(p)
			}
		}()
	}
	wg.Wait()
	if !exec.IsCompiled(p) {
		t.Fatal("expected compiled after concurrent evals")
	}
	// Structural equality: mutating caller's Program must not match promoted entry.
	pMut := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(6),
			exprjit.Binary(exprjit.OpGe, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  -1,
		Sink:       exprjit.SinkCount,
	}
	if exec.IsCompiled(pMut) {
		t.Fatal("distinct program matched promoted entry")
	}
	var resMut exprjit.EvalResult
	if err := exec.Eval(pMut, &in, &resMut); err != nil || resMut.Count != 2 {
		t.Fatalf("distinct program got count=%d err=%v, want count=2 err=nil", resMut.Count, err)
	}

	if err := exec.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := exec.Close(); err != nil {
		t.Fatalf("idempotent Close: %v", err)
	}
	if exec.IsCompiled(p) {
		t.Fatal("closed executor reported compiled")
	}
	if err := exec.Eval(p, &in, &res); !errors.Is(err, exprjit.ErrCacheClosed) {
		t.Fatalf("closed Eval err = %v, want ErrCacheClosed", err)
	}
}
