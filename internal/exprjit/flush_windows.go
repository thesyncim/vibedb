//go:build (amd64 || arm64) && windows && !nojit

package exprjit

import (
	"runtime"

	"golang.org/x/sys/windows"
)

var procFlushInstructionCache = windows.NewLazySystemDLL("kernel32.dll").NewProc("FlushInstructionCache")

func flushICacheHost(ptr, size uintptr) {
	if runtime.GOARCH == "arm64" && size > 0 {
		_, _, _ = procFlushInstructionCache.Call(uintptr(windows.CurrentProcess()), ptr, size)
	}
}
