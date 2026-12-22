//go:build unix

package colwire

import (
	"syscall"
	"time"
)

// cpuNow is the process's user+system CPU time. On a loaded machine wall
// time measures the scheduler; CPU time measures the work.
func cpuNow() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
