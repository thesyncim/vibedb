package query

import (
	"runtime"
	"sync"
	"sync/atomic"

	exprjit "github.com/thesyncim/vibeexpr"
)

// JITPromoteRows and JITPromoteHits are kept for callers referencing prior
// warmup thresholds; InstantJITExecutor compiles eligible programs on call #1.
const (
	JITPromoteRows = exprjit.MorselRows
	JITPromoteHits = 4
)

// TieredExprExecutor executes exprjit programs via InstantJITExecutor (Tier-0
// StencilBank, Tier-1 lock-free L1 FastCompiler, Tier-2 W^X CodeCache) at
// 0 B/op, 0 allocs/op on warm calls.
type TieredExprExecutor struct {
	cache   *exprjit.CodeCache
	instant *exprjit.InstantJITExecutor
	active  atomic.Int64
	closed  atomic.Bool
	closeMu sync.Mutex
	seenMu  sync.RWMutex
	seen    map[uint64]struct{}
}

func NewTieredExprExecutor(maxCodeBytes int) *TieredExprExecutor {
	cache := exprjit.NewCodeCache(maxCodeBytes)
	instant, err := exprjit.NewInstantJITExecutor(cache)
	if err != nil {
		_ = cache.Close()
		return &TieredExprExecutor{}
	}
	return &TieredExprExecutor{cache: cache, instant: instant}
}

func (e *TieredExprExecutor) Close() error {
	if e == nil || e.instant == nil {
		return nil
	}
	e.closeMu.Lock()
	defer e.closeMu.Unlock()
	if e.closed.Swap(true) {
		return nil
	}
	for e.active.Load() != 0 {
		runtime.Gosched()
	}
	err := e.instant.Close()
	if cErr := e.cache.Close(); cErr != nil && err == nil {
		err = cErr
	}
	return err
}

func (e *TieredExprExecutor) Stats() exprjit.InstantJITStats {
	if e == nil || e.instant == nil {
		return exprjit.InstantJITStats{}
	}
	return e.instant.Stats()
}

// Cache returns the shared W^X CodeCache owned by the executor, or nil.
func (e *TieredExprExecutor) Cache() *exprjit.CodeCache {
	if e == nil {
		return nil
	}
	return e.cache
}

func (e *TieredExprExecutor) IsCompiled(p *exprjit.Program) bool {
	if e == nil || p == nil || e.instant == nil || e.closed.Load() {
		return false
	}
	if _, _, _, ok := e.instant.StencilBank().Match(p); ok {
		return true
	}
	var buf [exprjit.MaxOps]exprjit.Node
	tmpl, _, _ := exprjit.LiftLiteralsToParams(p, buf[:0])
	e.seenMu.RLock()
	_, ok := e.seen[tmpl.Fingerprint()]
	e.seenMu.RUnlock()
	return ok
}

func (e *TieredExprExecutor) EvalWithTier(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) (uint8, error) {
	if e == nil || p == nil || in == nil || res == nil || e.instant == nil {
		return exprjit.InstantTierCompile, exprjit.ErrBounds
	}
	e.active.Add(1)
	if e.closed.Load() {
		e.active.Add(-1)
		return exprjit.InstantTierCompile, exprjit.ErrCacheClosed
	}
	tier, err := e.instant.EvalWithTier(p, in, res)
	e.active.Add(-1)
	if err == nil && tier == exprjit.InstantTierCompile {
		var buf [exprjit.MaxOps]exprjit.Node
		tmpl, _, _ := exprjit.LiftLiteralsToParams(p, buf[:0])
		e.seenMu.Lock()
		if e.seen == nil {
			e.seen = make(map[uint64]struct{}, 16)
		}
		e.seen[tmpl.Fingerprint()] = struct{}{}
		e.seenMu.Unlock()
	}
	return tier, err
}

func (e *TieredExprExecutor) Eval(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	_, err := e.EvalWithTier(p, in, res)
	return err
}
