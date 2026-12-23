//go:build amd64 && windows && !nojit

#include "textflag.h"

// func callJITCode(codePtr, argsPtr uintptr)
// Preserves Windows x64 callee-saved DI/SI around System V register-convention JIT entry.
TEXT ·callJITCode(SB), NOSPLIT, $16-16
	MOVQ DI, 0(SP)
	MOVQ SI, 8(SP)
	MOVQ codePtr+0(FP), R11
	MOVQ argsPtr+8(FP), DI
	CALL R11
	MOVQ 0(SP), DI
	MOVQ 8(SP), SI
	RET
