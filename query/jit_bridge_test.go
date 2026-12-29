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

	// Tier 0: matches pre-verified stencil immediately before and on call #1
	// (col0 > 10, SUM(col1)).
	pStencil := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(10),
			exprjit.Binary(exprjit.OpGt, 0, 1),
			exprjit.ColRef(1),
		},
		FilterNode: 2,
		ValueNode:  3,
		Sink:       exprjit.SinkSumI64,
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
	if err := exprjit.EvalInterpreted(pStencil, &inSmall, &want); err != nil {
		t.Fatal(err)
	}
	if !exec.IsCompiled(pStencil) {
		t.Fatal("expected Tier-0 stencil to report compiled before call #1")
	}
	tier, err := exec.EvalWithTier(pStencil, &inSmall, &got)
	if err != nil {
		t.Fatalf("Tier-0 EvalWithTier: %v", err)
	}
	if tier != exprjit.InstantTierStencil || got != want {
		t.Fatalf("Tier-0 call #1: tier=%d got=%+v want=%+v", tier, got, want)
	}
	if a := alloctest.PerRun(50, func() {
		var r exprjit.EvalResult
		_ = exec.Eval(pStencil, &inSmall, &r)
	}); a != 0 {
		t.Fatalf("Tier-0 warm allocs = %v, want 0", a)
	}

	// Non-stencil compound program: compiles on call #1 (Tier 2), literal variant hits Tier 1 immediately.
	makeCompound := func(thresh int64) *exprjit.Program {
		return &exprjit.Program{
			NumCols: 2,
			Nodes: []exprjit.Node{
				exprjit.ColRef(0),
				exprjit.ColRef(1),
				exprjit.Binary(exprjit.OpAdd, 0, 1),
				exprjit.ConstI64(thresh),
				exprjit.Binary(exprjit.OpGt, 2, 3),
				exprjit.Binary(exprjit.OpMul, 0, 1),
			},
			FilterNode: 4,
			ValueNode:  5,
			Sink:       exprjit.SinkMinMaxSumCount,
		}
	}
	p := makeCompound(50)
	pVar := makeCompound(120)
	if exec.IsCompiled(p) {
		t.Fatal("unseen non-stencil program reported compiled before call #1")
	}
	want, got = exprjit.EvalResult{}, exprjit.EvalResult{}
	if err := exprjit.EvalInterpreted(p, &inSmall, &want); err != nil {
		t.Fatal(err)
	}
	tier, err = exec.EvalWithTier(p, &inSmall, &got)
	if err != nil {
		t.Fatalf("call #1 EvalWithTier: %v", err)
	}
	if tier != exprjit.InstantTierCompile || got != want {
		t.Fatalf("call #1 mismatch: tier=%d got=%+v want=%+v", tier, got, want)
	}
	if !exec.IsCompiled(p) {
		t.Fatal("expected non-stencil program to report compiled on call #1")
	}
	wantVar, gotVar := exprjit.EvalResult{}, exprjit.EvalResult{}
	if err := exprjit.EvalInterpreted(pVar, &inSmall, &wantVar); err != nil {
		t.Fatal(err)
	}
	tier, err = exec.EvalWithTier(pVar, &inSmall, &gotVar)
	if err != nil {
		t.Fatalf("literal-variant EvalWithTier: %v", err)
	}
	if tier != exprjit.InstantTierL1 || gotVar != wantVar {
		t.Fatalf("literal-variant mismatch: tier=%d got=%+v want=%+v", tier, gotVar, wantVar)
	}

	// Warm Tier-1 zero-alloc gate.
	if a := alloctest.PerRun(50, func() {
		var r exprjit.EvalResult
		_ = exec.Eval(pVar, &inSmall, &r)
	}); a != 0 {
		t.Fatalf("TieredExprExecutor Tier-1 warm allocs = %v, want 0", a)
	}

	st := exec.Stats()
	if st.Tier0Hits == 0 || st.Tier1Hits == 0 || st.Tier2Compiles == 0 {
		t.Fatalf("expected all 3 tiers exercised, got stats=%+v", st)
	}

	// Large call (>= 4096 rows) compiles immediately on first call.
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
	// Structural equality: a distinct non-stencil operator shape must not match.
	pDistinct := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(6),
			exprjit.Binary(exprjit.OpBitAnd, 0, 1),
			exprjit.ConstI64(0),
			exprjit.Binary(exprjit.OpNe, 2, 3),
		},
		FilterNode: 4,
		ValueNode:  -1,
		Sink:       exprjit.SinkCount,
	}
	if exec.IsCompiled(pDistinct) {
		t.Fatal("distinct unseen program matched compiled entry")
	}
	var resDistinct exprjit.EvalResult
	if err := exec.Eval(pDistinct, &in, &resDistinct); err != nil || resDistinct.Count != 4 {
		t.Fatalf("distinct program got count=%d err=%v, want count=4 err=nil", resDistinct.Count, err)
	}

	// Literal-variant stencil program evaluates accurately without recompilation.
	pLit := &exprjit.Program{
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
	var resLit exprjit.EvalResult
	if err := exec.Eval(pLit, &in, &resLit); err != nil || resLit.Count != 2 {
		t.Fatalf("literal-variant stencil got count=%d err=%v, want count=2 err=nil", resLit.Count, err)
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
