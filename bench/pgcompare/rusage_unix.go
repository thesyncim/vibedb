//go:build unix

package pgcompare

import (
	"os"
	"runtime"
	"syscall"
)

func rusageMaxRSSKB(ps *os.ProcessState) int64 {
	if ps == nil {
		return 0
	}
	ru, ok := ps.SysUsage().(*syscall.Rusage)
	if !ok || ru == nil {
		return 0
	}
	maxrss := int64(ru.Maxrss)
	if runtime.GOOS == "darwin" {
		return maxrss / 1024 // Darwin reports bytes.
	}
	return maxrss // Other Unix kernels report KiB.
}
