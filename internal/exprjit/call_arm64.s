//go:build arm64 && unix && !nojit

#include "textflag.h"

// func callJITCode(codePtr, argsPtr uintptr)
TEXT ·callJITCode(SB), NOSPLIT|NOFRAME, $0-16
	MOVD codePtr+0(FP), R16
	MOVD argsPtr+8(FP), R0
	JMP (R16)

// func flushICacheHost(ptr, size uintptr)
TEXT ·flushICacheHost(SB), NOSPLIT|NOFRAME, $0-16
	MOVD ptr+0(FP), R0
	MOVD size+8(FP), R1
	ADD R0, R1, R2
	AND $~63, R0, R0
loop_dc:
	CMP R2, R0
	BGE done_dc
	WORD $0xD50B7B20 // DC CVAU, X0
	ADD $64, R0, R0
	B loop_dc
done_dc:
	WORD $0xD5033B9F // DSB ISH
	MOVD ptr+0(FP), R0
	AND $~63, R0, R0
loop_ic:
	CMP R2, R0
	BGE done_ic
	WORD $0xD50B7520 // IC IVAU, X0
	ADD $64, R0, R0
	B loop_ic
done_ic:
	WORD $0xD5033B9F // DSB ISH
	WORD $0xD5033FDF // ISB
	RET
