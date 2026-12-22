//go:build !linux && !darwin

package suspendclock

import "time"

var start = time.Now()

// Without a clock that is known to count sleep, the larger of the monotonic
// and the wall clock is used. A wall clock set back during a sleep can still
// hide it.
func now() (time.Duration, error) {
	t := time.Now()
	return max(t.Sub(start), t.Round(0).Sub(start.Round(0))), nil
}
