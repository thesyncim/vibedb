//go:build linux || darwin

package suspendclock

import (
	"time"

	"golang.org/x/sys/unix"
)

func now() (time.Duration, error) {
	var ts unix.Timespec
	if err := unix.ClockGettime(source, &ts); err != nil {
		return 0, ErrUnavailable
	}
	return time.Duration(ts.Nano()), nil
}
