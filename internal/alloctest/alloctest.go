// Package alloctest counts what a function allocates once it is warm.
package alloctest

import (
	"testing"
	"time"
)

// PerRun is testing.AllocsPerRun for the steady state of f.
//
// AllocsPerRun counts the allocations of the whole process, so work that ends
// on its own, such as building the sidecar indexes a first scan asks for,
// lands in whichever test runs next. f's own allocations are in every
// measurement; PerRun repeats one that found any until the smallest count comes
// back, and returns that.
//
// The race detector makes sync.Pool forget values at random, so there PerRun
// only runs f.
func PerRun(runs int, f func()) float64 {
	if race {
		for range runs {
			f()
		}
		return 0
	}
	least := testing.AllocsPerRun(runs, f)
	same := 0
	for wait := 5 * time.Millisecond; least != 0 && same < 2 && wait < 500*time.Millisecond; wait *= 2 {
		time.Sleep(wait)
		if n := testing.AllocsPerRun(runs, f); n < least {
			least, same = n, 0
		} else if n == least {
			same++
		}
	}
	return least
}
