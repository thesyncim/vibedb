// Package cpuwait provides bounded CPU spin-wait backoff before falling back
// to runtime.Gosched.
package cpuwait

import "runtime"

const maxPauseStages = 6

// Backoff executes short CPU PAUSE/YIELD loops to stay on the local core
// before yielding to Go's global run queue with runtime.Gosched().
//
// Calling runtime.Gosched() unconditionally places the goroutine on Go's
// global run queue via globrunqput, causing sched.lock contention and
// cross-core migration on short atomic, mutex-trylock, or seqlock waits.
// Escalating through six Pause stages (1, 2, 4, 8, 16, 32 hints) keeps brief
// waits on the local P and falls back to runtime.Gosched() once spins >= 6 so
// GOMAXPROCS=1 and GC safepoints never livelock.
type Backoff struct {
	spins uint32
}

// Spin executes one backoff step. For stages 0..5 it issues 1<<spins calls to
// Pause (1, 2, 4, 8, 16, 32) and increments the stage counter. Once spins >= 6,
// it invokes runtime.Gosched() on every subsequent call until Reset.
func (b *Backoff) Spin() {
	if b.spins < maxPauseStages {
		n := uint32(1) << b.spins
		b.spins++
		for range n {
			Pause()
		}
		return
	}
	runtime.Gosched()
}

// Reset zeroes the backoff stage counter so a restarted wait loop begins with
// short local Pause hints again.
func (b *Backoff) Reset() {
	b.spins = 0
}
