// Package cores tells how many processors there are for work that is split up,
// and sets some aside for event loops.
package cores

import (
	"runtime"
	"sync"
	"sync/atomic"
)

var (
	mu     sync.Mutex
	users  int // calls of Reserve that have not been undone
	before int // GOMAXPROCS without what is set aside
	aside  atomic.Int32
)

// Count is how many goroutines can run at the same time, besides event loops.
func Count() int { return max(1, runtime.GOMAXPROCS(0)-int(aside.Load())) }

// Reserve raises GOMAXPROCS by loops, so that event loops do not take the
// processors of the runtime from other goroutines. The runtime never interrupts
// a goroutine because another one became ready: when the loops are busy, a
// goroutine that a disk or a lock woke waits for them, for longer than the disk
// takes. With a processor for each loop it gets a thread at once, and then the
// operating system shares the cores, which favors those who waited.
//
// It leaves GOMAXPROCS alone if that is not the number of cores, because then
// someone limited what the process may use. Further calls share what the first
// one set aside. release undoes the call.
func Reserve(loops int) (release func()) {
	if loops <= 0 {
		return func() {}
	}
	mu.Lock()
	defer mu.Unlock()
	if users++; users == 1 {
		if n := runtime.GOMAXPROCS(0); n == runtime.NumCPU() && n > 1 {
			before = n
			aside.Store(int32(loops))
			runtime.GOMAXPROCS(n + loops)
		}
	}
	return sync.OnceFunc(func() {
		mu.Lock()
		defer mu.Unlock()
		if users--; users == 0 && aside.Load() != 0 {
			if runtime.GOMAXPROCS(0) == before+int(aside.Load()) {
				runtime.GOMAXPROCS(before)
			}
			aside.Store(0)
		}
	})
}
