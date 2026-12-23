//go:build amd64 && unix && !nojit

#include "textflag.h"

// func callJITCode(codePtr, argsPtr uintptr)
TEXT ·callJITCode(SB), NOSPLIT|NOFRAME, $0-16
	MOVQ codePtr+0(FP), R11
	MOVQ argsPtr+8(FP), DI
	JMP R11
