// Package suspendclock reads elapsed time that keeps running while the
// machine sleeps. Go's monotonic clock can stop then, so a permission timed
// with it would look valid after a laptop or a virtual machine resumes.
package suspendclock

import (
	"errors"
	"time"
)

// ErrUnavailable means that the time cannot be read. Callers that hold a
// timed permission must treat it as ended.
var ErrUnavailable = errors.New("suspendclock: elapsed time is unavailable")

// Now is the time since a fixed point in the past, such as boot. Readings of
// one process compare with each other and with nothing else.
func Now() (time.Duration, error) { return now() }
