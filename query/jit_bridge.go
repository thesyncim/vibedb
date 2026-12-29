package query

import (
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	// JITPromoteRows promotes a program to Tier-2 verified native code immediately
	// on chunks with at least 4,096 rows.
	JITPromoteRows = exprjit.MorselRows
	// JITPromoteHits promotes smaller repeated queries after 4 evaluations.
	JITPromoteHits = 4
)

// TieredExprExecutor combines Tier-1 safe-Go interpretation (for cold/tiny
// inputs) with automatic promotion to Tier-2 verified native JIT machine code
// (for inputs >= 4,096 rows or repeated >= 4 times). Delegates directly to
// exprjit.TieredExecutor for lock-free promoted lookups, exact structural
// Program.Equal confirmation, and drained Close lifecycle.
// Safe for concurrent use across goroutines.
type TieredExprExecutor struct {
	inner *exprjit.TieredExecutor
}

// NewTieredExprExecutor creates a tiered executor backed by a bounded W^X cache.
func NewTieredExprExecutor(maxCodeBytes int) *TieredExprExecutor {
	return &TieredExprExecutor{
		inner: exprjit.NewTieredExecutor(maxCodeBytes, JITPromoteRows, JITPromoteHits),
	}
}

// Close releases all cached executable mappings.
func (e *TieredExprExecutor) Close() error {
	if e == nil || e.inner == nil {
		return nil
	}
	return e.inner.Close()
}

// IsCompiled reports whether p currently has a cached Tier-2 handle.
func (e *TieredExprExecutor) IsCompiled(p *exprjit.Program) bool {
	if e == nil || e.inner == nil {
		return false
	}
	return e.inner.IsCompiled(p)
}

// Eval runs p over in, accumulating into res. Cold/tiny calls run through
// safe-Go evaluation; hot or large calls promote to verified native code and
// stay 0 B/op, 0 allocs/op warm.
func (e *TieredExprExecutor) Eval(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	if e == nil || e.inner == nil {
		return exprjit.ErrBounds
	}
	return e.inner.Eval(p, in, res)
}
