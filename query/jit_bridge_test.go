package query

import (
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	exprjit "github.com/thesyncim/vibeexpr"
)

func TestTieredExprExecutorCallOneParityAndZeroAllocs(t *testing.T) {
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
	tier, err := exec.EvalWithTier(p, &inSmall, &got)
	if err != nil {
		t.Fatalf("call 1: %v", err)
	}
	if got != want {
		t.Fatalf("call 1 mismatch: got %+v, want %+v", got, want)
	}
	if !exec.IsCompiled(p) {
		t.Fatalf("expected call-1 InstantJIT compile (tier=%d)", tier)
	}

	if a := alloctest.PerRun(50, func() {
		var r exprjit.EvalResult
		_ = exec.Eval(p, &inSmall, &r)
	}); a != 0 {
		t.Fatalf("TieredExprExecutor warm allocs = %v, want 0", a)
	}

	// Literal-changed query reuses lifted template at Tier 0 / Tier 1.
	pLit := *p
	pLit.Nodes = append([]exprjit.Node(nil), p.Nodes...)
	pLit.Nodes[1] = exprjit.ConstI64(25)
	want, got = exprjit.EvalResult{}, exprjit.EvalResult{}
	if err := exprjit.EvalInterpreted(&pLit, &inSmall, &want); err != nil {
		t.Fatal(err)
	}
	tierLit, err := exec.EvalWithTier(&pLit, &inSmall, &got)
	if err != nil || got != want {
		t.Fatalf("literal-change: tier=%d err=%v got=%+v want=%+v", tierLit, err, got, want)
	}

	// Large call (>= 4096 rows) executes and verifies on call #1.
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
	if exec.Stats().TotalEvals == 0 {
		t.Fatalf("expected non-zero InstantJIT stats")
	}

	// Concurrent evaluation + clean close drain check.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				var r exprjit.EvalResult
				_ = exec.Eval(p, &inSmall, &r)
			}
		}()
	}
	wg.Wait()
}

func TestTieredExprExecutorBoundedSeenRing(t *testing.T) {
	exec := NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()

	for i := uint64(0); i < tieredSeenCap*2+123; i++ {
		exec.recordSeen(i*0x9e3779b97f4a7c15 + 1)
	}
	exec.seenMu.RLock()
	got := len(exec.seen)
	exec.seenMu.RUnlock()
	if got > tieredSeenCap {
		t.Fatalf("seen len = %d > cap %d", got, tieredSeenCap)
	}
	if got != tieredSeenCap {
		t.Fatalf("seen len = %d, want %d after wrap", got, tieredSeenCap)
	}
}
