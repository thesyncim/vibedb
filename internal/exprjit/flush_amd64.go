//go:build amd64 && unix && !nojit

package exprjit

// x86-64 maintains hardware instruction-cache coherency.
func flushICacheHost(_, _ uintptr) {}
