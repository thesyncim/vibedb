//go:build linux

package runtimeopt

import (
	"runtime"
	"sync"

	"golang.org/x/sys/unix"
)

// PinCore locks the calling goroutine to its OS thread and attempts to pin that
// thread to core (modulo runtime.NumCPU()). If SchedSetaffinity fails (for
// example under restrictive cgroup/container policies), the goroutine remains
// locked to its OS thread and PinCore returns (unlock, false, err).
// The returned unlock function is idempotent and restores the prior affinity
// mask when it was successfully captured.
func PinCore(core int) (unlock func(), pinned bool, err error) {
	runtime.LockOSThread()
	cpus := max(runtime.NumCPU(), 1)
	cpu := ((core % cpus) + cpus) % cpus

	var prev unix.CPUSet
	havePrev := unix.SchedGetaffinity(0, &prev) == nil

	var set unix.CPUSet
	set.Zero()
	set.Set(cpu)
	if err := unix.SchedSetaffinity(0, &set); err != nil {
		return sync.OnceFunc(runtime.UnlockOSThread), false, err
	}
	if havePrev {
		return sync.OnceFunc(func() {
			_ = unix.SchedSetaffinity(0, &prev)
			runtime.UnlockOSThread()
		}), true, nil
	}
	return sync.OnceFunc(runtime.UnlockOSThread), true, nil
}
