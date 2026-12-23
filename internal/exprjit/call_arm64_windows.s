//go:build arm64 && windows && !nojit

#include "textflag.h"

// func callJITCode(codePtr, argsPtr uintptr)
TEXT ·callJITCode(SB), NOSPLIT|NOFRAME, $0-16
	MOVD codePtr+0(FP), R16
	MOVD argsPtr+8(FP), R0
	JMP (R16)
