//go:build arm64 && unix && !nojit

package exprjit

func flushICacheHost(ptr, size uintptr)
