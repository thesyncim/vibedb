//go:build riscv64 && unix && !nojit

package exprjit

func flushICacheHost(ptr, size uintptr)
