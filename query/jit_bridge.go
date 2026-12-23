package query

import (
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/exprjit"
)

const (
	// JITPromoteRows promotes a program to Tier-2 verified native code immediately
	// on chunks with at least 4,096 rows.
	JITPromoteRows = exprjit.MorselRows
	// JITPromoteHits promotes smaller repeated queries after 4 evaluations.
	JITPromoteHits = 4
)

type tieredEntry struct {
	hits     atomic.Uint64
	compiled atomic.Pointer[exprjit.CompiledProgram]
}

// TieredExprExecutor combines Tier-1 safe-Go interpretation (for cold/tiny
// inputs) with automatic promotion to Tier-2 verified native JIT machine code
// (for inputs >= 4,096 rows or repeated >= 4 times). Falls back cleanly to
// Tier-1 under -tags nojit, unsupported platforms, or denied executable mmap.
// Safe for concurrent use across goroutines.
type TieredExprExecutor struct {
	cache   *exprjit.CodeCache
	mu      sync.RWMutex
	entries map[uint64]*tieredEntry
}

// NewTieredExprExecutor creates a tiered executor backed by a bounded W^X cache.
func NewTieredExprExecutor(maxCodeBytes int) *TieredExprExecutor {
	return &TieredExprExecutor{
		cache:   exprjit.NewCodeCache(maxCodeBytes),
		entries: make(map[uint64]*tieredEntry),
	}
}

// Close releases all cached executable mappings.
func (e *TieredExprExecutor) Close() error {
	if e == nil || e.cache == nil {
		return nil
	}
	return e.cache.Close()
}

// IsCompiled reports whether p's fingerprint currently has a cached Tier-2 handle.
func (e *TieredExprExecutor) IsCompiled(p *exprjit.Program) bool {
	if e == nil || p == nil {
		return false
	}
	fp := p.Fingerprint()
	e.mu.RLock()
	ent := e.entries[fp]
	e.mu.RUnlock()
	return ent != nil && ent.compiled.Load() != nil
}

// Eval runs p over in, accumulating into res. Cold/tiny calls run through
// EvalInterpreted; hot or large calls promote to verified native code and
// stay 0 B/op, 0 allocs/op warm.
func (e *TieredExprExecutor) Eval(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	if e == nil || p == nil || in == nil || res == nil {
		return exprjit.ErrBounds
	}
	fp := p.Fingerprint()
	e.mu.RLock()
	ent := e.entries[fp]
	e.mu.RUnlock()

	if ent != nil {
		if cp := ent.compiled.Load(); cp != nil {
			return cp.Eval(in, res)
		}
	}

	if ent == nil {
		e.mu.Lock()
		ent = e.entries[fp]
		if ent == nil {
			ent = &tieredEntry{}
			e.entries[fp] = ent
		}
		e.mu.Unlock()
	}

	hits := ent.hits.Add(1)
	if in.RowCount >= JITPromoteRows || hits >= JITPromoteHits {
		if cp, err := e.cache.Compile(p); err == nil {
			ent.compiled.Store(cp)
			return cp.Eval(in, res)
		}
	}
	return exprjit.EvalInterpreted(p, in, res)
}
