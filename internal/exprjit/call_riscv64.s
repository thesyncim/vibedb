//go:build riscv64 && unix && !nojit

#include "textflag.h"

// func callJITCode(codePtr, argsPtr uintptr)
TEXT ·callJITCode(SB), NOSPLIT|NOFRAME, $0-16
	MOV codePtr+0(FP), T0
	MOV argsPtr+8(FP), A0
	JMP (T0)

// func flushICacheHost(ptr, size uintptr)
TEXT ·flushICacheHost(SB), NOSPLIT|NOFRAME, $0-16
	WORD $0x0000100F // FENCE.I
	RET
