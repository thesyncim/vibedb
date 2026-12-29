//go:build !norepl && (linux || darwin)

package main

import (
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// Inherited stdin need not support SetReadDeadline. Poll before each read
// so even a partial checkpoint or job cannot suppress ledger recovery.
func voterReadable(input *os.File, interval time.Duration) (bool, error) {
	fd := []unix.PollFd{{Fd: int32(input.Fd()), Events: unix.POLLIN}}
	deadline := time.Now().Add(interval)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false, nil
		}
		n, err := unix.Poll(fd, int((remaining+time.Millisecond-1)/time.Millisecond))
		if err != unix.EINTR {
			return n != 0, err
		}
	}
}
