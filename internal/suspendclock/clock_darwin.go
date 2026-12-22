package suspendclock

import "golang.org/x/sys/unix"

// CLOCK_MONOTONIC_RAW is mach_continuous_time on macOS. Unlike Go's own
// monotonic clock it counts the time the machine is asleep.
const source = unix.CLOCK_MONOTONIC_RAW
