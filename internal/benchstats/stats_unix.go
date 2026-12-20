//go:build linux || darwin

// Package benchstats supplies platform-specific benchmark measurements.
package benchstats

import (
	"io/fs"
	"syscall"
	"time"
)

// DiskBytes counts allocated sectors when available, including sparse files.
func DiskBytes(info fs.FileInfo) int64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return st.Blocks * 512
	}
	return info.Size()
}

// ProcessCPU reports process user and system time, or zero when unavailable.
func ProcessCPU() time.Duration {
	var u syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &u) != nil {
		return 0
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}
