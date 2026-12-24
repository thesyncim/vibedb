//go:build (!((arm64 || amd64 || riscv64) && unix) && !((arm64 || amd64) && windows)) || nojit

package exprjit

// NativeJITSupported reports whether native execution is compiled in on this platform.
func NativeJITSupported() bool { return false }

// CompiledProgram is an executable handle (runs 4x-unrolled pure-Go fallback or EvalInterpreted).
type CompiledProgram struct {
	vp *VerifiedProgram
}

// CodeCache retains compiled expression programs (no executable pages here).
type CodeCache struct{}

// NewCodeCache creates a fallback code cache that runs pure-Go evaluation.
func NewCodeCache(_ int) *CodeCache { return &CodeCache{} }

// Close releases cached executable memory (no-op on fallback builds).
func (c *CodeCache) Close() error { return nil }

// EntryCount returns the number of cached native entries (0 on fallback builds).
func (c *CodeCache) EntryCount() int { return 0 }

// UsedBytes returns the executable bytes retained (0 on fallback builds).
func (c *CodeCache) UsedBytes() int { return 0 }

// Compile verifies p and returns a pure-Go fallback handle.
func (c *CodeCache) Compile(p *Program) (*CompiledProgram, error) {
	vp, err := VerifyIR(p)
	if err != nil {
		return nil, err
	}
	return &CompiledProgram{vp: vp}, nil
}

// Eval runs the verified program through the 4x-unrolled NOT-NULL fast path
// when eligible, falling back seamlessly to the full 3VL interpreter.
func (cp *CompiledProgram) Eval(in *EvalInput, res *EvalResult) error {
	if cp == nil || cp.vp == nil || res == nil {
		return ErrBounds
	}
	p := &cp.vp.Program
	if err := CheckBounds(p, in); err != nil {
		return err
	}
	if p.Sink == SinkTopKF64 {
		return evalTopKF64Fast(p, in, res)
	}
	if evalFallbackFastNoNull(p, in, res) {
		return nil
	}
	return EvalInterpreted(p, in, res)
}

// IsNative reports whether cp executes verified native machine code.
func (cp *CompiledProgram) IsNative() bool { return false }

// Release is a no-op on fallback builds.
func (cp *CompiledProgram) Release() {}

// CompiledPacked wraps EvalPackedFallback on non-JIT targets.
type CompiledPacked struct{ q PackedQuery }

// CompilePacked validates q and returns a zero-alloc pure-Go packed handle.
func CompilePacked(q PackedQuery) (*CompiledPacked, error) {
	if _, err := buildPackedPlan(q); err != nil {
		return nil, err
	}
	return &CompiledPacked{q: q}, nil
}

// IsNative reports false on fallback builds.
func (cp *CompiledPacked) IsNative() bool { return false }

// Release is a no-op on fallback builds.
func (cp *CompiledPacked) Release() {}

// Eval evaluates q directly over compressed uint8/uint16 bytes.
func (cp *CompiledPacked) Eval(col PackedCol, rowCount, rowBase int, outIndices []uint32, res *EvalResult) error {
	if cp == nil {
		return ErrBounds
	}
	return EvalPackedFallback(cp.q, col, rowCount, rowBase, outIndices, res)
}
