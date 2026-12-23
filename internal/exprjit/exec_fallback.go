//go:build !((arm64 || amd64 || riscv64) && unix) || nojit

package exprjit

// NativeJITSupported reports whether native execution is compiled in on this platform.
func NativeJITSupported() bool { return false }

// CompiledProgram is an executable handle (falls back to EvalInterpreted here).
type CompiledProgram struct {
	vp *VerifiedProgram
}

// CodeCache retains compiled expression programs (no executable pages here).
type CodeCache struct{}

// NewCodeCache creates a fallback code cache that runs EvalInterpreted.
func NewCodeCache(_ int) *CodeCache { return &CodeCache{} }

// Close releases cached executable memory (no-op on fallback builds).
func (c *CodeCache) Close() error { return nil }

// EntryCount returns the number of cached native entries (0 on fallback builds).
func (c *CodeCache) EntryCount() int { return 0 }

// UsedBytes returns the executable bytes retained (0 on fallback builds).
func (c *CodeCache) UsedBytes() int { return 0 }

// Compile verifies p and returns an interpreted fallback handle.
func (c *CodeCache) Compile(p *Program) (*CompiledProgram, error) {
	vp, err := VerifyIR(p)
	if err != nil {
		return nil, err
	}
	return &CompiledProgram{vp: vp}, nil
}

// Eval runs the verified program through the safe-Go interpreter fallback.
func (cp *CompiledProgram) Eval(in *EvalInput, res *EvalResult) error {
	return EvalInterpreted(&cp.vp.Program, in, res)
}

// IsNative reports whether cp executes verified native machine code.
func (cp *CompiledProgram) IsNative() bool { return false }

// Release is a no-op on fallback builds.
func (cp *CompiledProgram) Release() {}
