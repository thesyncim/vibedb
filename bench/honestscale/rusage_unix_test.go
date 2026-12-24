//go:build unix

package honestscale

import (
	"runtime"
	"syscall"
)

func maxRSSBytes() uint64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	// On Darwin ru.Maxrss is in bytes; on Linux it is in KiB.
	if runtime.GOOS == "darwin" {
		return uint64(ru.Maxrss)
	}
	return uint64(ru.Maxrss) * 1024
}
