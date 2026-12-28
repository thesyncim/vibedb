//go:build !linux

package runtimeopt

import (
	"runtime"
	"sync"
)

// PinCore locks the calling goroutine to its OS thread. CPU affinity pinning
// is only supported on Linux; other platforms return (unlock, false, nil).
func PinCore(_ int) (unlock func(), pinned bool, err error) {
	runtime.LockOSThread()
	return sync.OnceFunc(runtime.UnlockOSThread), false, nil
}
