package query

import (
	"runtime"
	"sync"
	"sync/atomic"

	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	// JITPromoteRows is retained for compatibility with callers referencing the
	// former warmup threshold. With always-on call-#1 InstantJITExecutor,
	// eligible queries execute verified native W^X JIT from the first call.
	JITPromoteRows = exprjit.MorselRows
	// JITPromoteHits is retained for compatibility with callers referencing the
	// former warmup threshold.
	JITPromoteHits = 4
)

// TieredExprExecutor executes exprjit programs with always-on call-#1 native
// W^X JIT via exprjit.InstantJITExecutor:
//   - Tier 0: pre-verified single-slab StencilBank (0 syscalls, 0 allocs warm)
//   - Tier 1: lock-free literal-lifted 1,024-slot L1 FastCompiler (0 allocs warm)
//   - Tier 2: bounded CodeCache compile with VerifyAgainstOracleFast
//
// Safe for concurrent use across goroutines. Close drains in-flight Eval calls
// before releasing Tier-0 stencils, Tier-1 handles, and the backing CodeCache.
type TieredExprExecutor struct {
	cache   *exprjit.CodeCache
	instant *exprjit.InstantJITExecutor
	inner   *exprjit.TieredExecutor // fallback only if InstantJITExecutor init fails

	active  atomic.Int64
	closed  atomic.Bool
	closeMu sync.Mutex

	seenMu sync.RWMutex
	seen   map[uint64][]exprjit.Program
}

// NewTieredExprExecutor creates an always-on call-#1 JIT executor backed by a
// bounded W^X CodeCache and 3-tier InstantJITExecutor.
func NewTieredExprExecutor(maxCodeBytes int) *TieredExprExecutor {
	cache := exprjit.NewCodeCache(maxCodeBytes)
	instant, err := exprjit.NewInstantJITExecutor(cache)
	if err != nil {
		_ = cache.Close()
		return &TieredExprExecutor{
			inner: exprjit.NewTieredExecutor(maxCodeBytes, JITPromoteRows, JITPromoteHits),
		}
	}
	return &TieredExprExecutor{
		cache:   cache,
		instant: instant,
		seen:    make(map[uint64][]exprjit.Program, 16),
	}
}

// Close drains in-flight evaluations and releases all cached executable
// mappings, Tier-0 stencils, and Tier-1 handles. Safe on nil/zero or repeat calls.
func (e *TieredExprExecutor) Close() error {
	if e == nil || (e.instant == nil && e.inner == nil) {
		return nil
	}
	if e.instant == nil {
		return e.inner.Close()
	}
	e.closeMu.Lock()
	defer e.closeMu.Unlock()
	if e.closed.Swap(true) {
		return nil
	}
	for e.active.Load() != 0 {
		runtime.Gosched()
	}
	e.seenMu.Lock()
	clear(e.seen)
	e.seenMu.Unlock()

	var firstErr error
	if err := e.instant.Close(); err != nil {
		firstErr = err
	}
	if e.cache != nil {
		if err := e.cache.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Stats returns lock-free Tier 0 / Tier 1 / Tier 2 counters for the underlying
// InstantJITExecutor.
func (e *TieredExprExecutor) Stats() exprjit.InstantJITStats {
	if e == nil || e.instant == nil {
		return exprjit.InstantJITStats{}
	}
	return e.instant.Stats()
}

func cloneExprTemplate(p *exprjit.Program) exprjit.Program {
	cp := *p
	if len(p.Nodes) > 0 {
		nodes := make([]exprjit.Node, len(p.Nodes))
		copy(nodes, p.Nodes)
		cp.Nodes = nodes
	}
	if len(p.Aggs) > 0 {
		aggs := make([]exprjit.AggSpec, len(p.Aggs))
		copy(aggs, p.Aggs)
		cp.Aggs = aggs
	}
	return cp
}

func (e *TieredExprExecutor) recordCompiled(p *exprjit.Program) {
	if p == nil || e.closed.Load() {
		return
	}
	var buf [exprjit.MaxOps]exprjit.Node
	tmpl, _, _ := exprjit.LiftLiteralsToParams(p, buf[:0])
	fp := tmpl.Fingerprint()
	e.seenMu.Lock()
	defer e.seenMu.Unlock()
	if e.closed.Load() {
		return
	}
	if e.seen == nil {
		e.seen = make(map[uint64][]exprjit.Program, 16)
	}
	bucket := e.seen[fp]
	for i := range bucket {
		if bucket[i].Equal(&tmpl) {
			return
		}
	}
	e.seen[fp] = append(bucket, cloneExprTemplate(&tmpl))
}

// IsCompiled reports whether p matches a pre-verified Tier-0 stencil or has
// already been compiled into the Tier-1/Tier-2 cache.
func (e *TieredExprExecutor) IsCompiled(p *exprjit.Program) bool {
	if e == nil || p == nil || e.closed.Load() {
		return false
	}
	if e.instant == nil {
		if e.inner == nil {
			return false
		}
		return e.inner.IsCompiled(p)
	}
	if sb := e.instant.StencilBank(); sb != nil {
		if _, _, _, ok := sb.Match(p); ok {
			return true
		}
	}
	var buf [exprjit.MaxOps]exprjit.Node
	tmpl, _, _ := exprjit.LiftLiteralsToParams(p, buf[:0])
	fp := tmpl.Fingerprint()
	e.seenMu.RLock()
	bucket := e.seen[fp]
	found := false
	for i := range bucket {
		if bucket[i].Equal(&tmpl) {
			found = true
			break
		}
	}
	e.seenMu.RUnlock()
	return found
}

// EvalWithTier runs p over in from call #1 through InstantJITExecutor and
// returns the tier that served the evaluation (InstantTierStencil,
// InstantTierL1, or InstantTierCompile). Warm Tier 0 and Tier 1 calls allocate
// 0 B/op and 0 allocs/op.
func (e *TieredExprExecutor) EvalWithTier(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) (uint8, error) {
	if e == nil || (e.instant == nil && e.inner == nil) {
		return exprjit.InstantTierCompile, exprjit.ErrBounds
	}
	if e.instant == nil {
		return exprjit.InstantTierCompile, e.inner.Eval(p, in, res)
	}
	e.active.Add(1)
	if e.closed.Load() {
		e.active.Add(-1)
		return exprjit.InstantTierCompile, exprjit.ErrCacheClosed
	}
	tier, err := e.instant.EvalWithTier(p, in, res)
	e.active.Add(-1)
	if err == nil && tier == exprjit.InstantTierCompile {
		e.recordCompiled(p)
	}
	return tier, err
}

// Eval runs p over in, accumulating into res. Eligible queries execute verified
// native W^X JIT from call #1 and remain 0 B/op, 0 allocs/op warm.
func (e *TieredExprExecutor) Eval(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	_, err := e.EvalWithTier(p, in, res)
	return err
}
