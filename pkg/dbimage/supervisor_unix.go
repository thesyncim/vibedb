//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package dbimage

import (
	"context"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// Only used with a fresh, private open file description. When the lock
// becomes available, retain it through identity verification and normal
// storeio registration on this same descriptor. Close releases it on error.
func waitSupervisor(ctx context.Context, file *os.File) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		err := trySupervisor(file)
		if err != unix.EWOULDBLOCK && err != unix.EAGAIN && err != unix.EINTR {
			return err
		}
		const interval = 25 * time.Millisecond
		if timer == nil {
			timer = time.NewTimer(interval)
		} else {
			timer.Reset(interval)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func trySupervisor(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}
