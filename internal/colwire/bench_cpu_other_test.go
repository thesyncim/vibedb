//go:build !unix

package colwire

import "time"

var benchStart = time.Now()

// cpuNow is wall time where the process's CPU time is not available.
func cpuNow() time.Duration { return time.Since(benchStart) }
