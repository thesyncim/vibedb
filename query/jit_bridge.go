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
	tieredSeenCap  = 4096
)

var (
	sharedExprJITOnce sync.Once
	sharedExprJIT     *TieredExprExecutor
)

// SharedExprJIT returns the process-wide unified TieredExprExecutor sharing
// one bounded W^X CodeCache across query and driver columnar/join paths.
func SharedExprJIT() *TieredExprExecutor {
	sharedExprJITOnce.Do(func() {
		sharedExprJIT = NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	})
	return sharedExprJIT
}

// TieredExprExecutor executes exprjit programs and wire encoders through one
// unified exprjit.Engine (Tier-0 StencilBank, Tier-1 lock-free L1 FastCompiler,
// Tier-2 W^X CodeCache, and fingerprint-cached PGv3 wire encoders) at
// 0 B/op, 0 allocs/op on warm calls.
type TieredExprExecutor struct {
	engine   *exprjit.Engine
	active   atomic.Int64
	closed   atomic.Bool
	closeMu  sync.Mutex
	seenMu   sync.RWMutex
	seen     map[uint64]struct{}
	seenRing [tieredSeenCap]uint64
	seenIdx  int
	seenFull bool
}

func NewTieredExprExecutor(maxCodeBytes int) *TieredExprExecutor {
	engine, err := exprjit.NewEngine(exprjit.EngineOptions{MaxCodeBytes: maxCodeBytes})
	if err != nil {
		return &TieredExprExecutor{}
	}
	return &TieredExprExecutor{engine: engine}
}

func (e *TieredExprExecutor) Close() error {
	if e == nil || e.engine == nil {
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
	return e.engine.Close()
}

func (e *TieredExprExecutor) Stats() exprjit.InstantJITStats {
	if e == nil || e.engine == nil {
		return exprjit.InstantJITStats{}
	}
	return e.engine.Stats().Expr
}

// Cache returns the shared W^X CodeCache owned by the executor, or nil.
func (e *TieredExprExecutor) Cache() *exprjit.CodeCache {
	if e == nil || e.engine == nil {
		return nil
	}
	return e.engine.Cache()
}

// CompileWire returns a cached, verified PGv3 binary DataRow encoder for specs.
// Warm hits execute with zero syscalls and 0 allocs/op.
func (e *TieredExprExecutor) CompileWire(specs []exprjit.WireColSpec) (*exprjit.CompiledWireBinary, error) {
	if e == nil || e.engine == nil || e.closed.Load() {
		return nil, exprjit.ErrCacheClosed
	}
	return e.engine.CompileWire(specs)
}

func (e *TieredExprExecutor) IsCompiled(p *exprjit.Program) bool {
	if e == nil || p == nil || e.engine == nil || e.closed.Load() {
		return false
	}
	if e.engine.MatchesStencil(p) {
		return true
	}
	var buf [exprjit.MaxOps]exprjit.Node
	tmpl, _, _ := exprjit.LiftLiteralsToParams(p, buf[:0])
	e.seenMu.RLock()
	_, ok := e.seen[tmpl.Fingerprint()]
	e.seenMu.RUnlock()
	return ok
}

// MatchesStencil reports whether p matches a pre-verified Tier-0 stencil in
// the executor's StencilBank without compiling or mutating cache state.
func (e *TieredExprExecutor) MatchesStencil(p *exprjit.Program) bool {
	if e == nil || p == nil || e.engine == nil || e.closed.Load() {
		return false
	}
	return e.engine.MatchesStencil(p)
}

func (e *TieredExprExecutor) recordSeen(fp uint64) {
	e.seenMu.Lock()
	if e.seen == nil {
		e.seen = make(map[uint64]struct{}, 64)
	}
	if _, exists := e.seen[fp]; exists {
		e.seenMu.Unlock()
		return
	}
	if e.seenFull {
		delete(e.seen, e.seenRing[e.seenIdx])
	}
	e.seenRing[e.seenIdx] = fp
	e.seen[fp] = struct{}{}
	e.seenIdx++
	if e.seenIdx == tieredSeenCap {
		e.seenIdx = 0
		e.seenFull = true
	}
	e.seenMu.Unlock()
}

func (e *TieredExprExecutor) EvalWithTier(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) (uint8, error) {
	if e == nil || p == nil || in == nil || res == nil || e.engine == nil {
		return exprjit.InstantTierCompile, exprjit.ErrBounds
	}
	e.active.Add(1)
	if e.closed.Load() {
		e.active.Add(-1)
		return exprjit.InstantTierCompile, exprjit.ErrCacheClosed
	}
	tier, err := e.engine.EvalWithTier(p, in, res)
	e.active.Add(-1)
	if err == nil && tier == exprjit.InstantTierCompile {
		var buf [exprjit.MaxOps]exprjit.Node
		tmpl, _, _ := exprjit.LiftLiteralsToParams(p, buf[:0])
		e.recordSeen(tmpl.Fingerprint())
	}
	return tier, err
}

func (e *TieredExprExecutor) Eval(p *exprjit.Program, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	_, err := e.EvalWithTier(p, in, res)
	return err
}
