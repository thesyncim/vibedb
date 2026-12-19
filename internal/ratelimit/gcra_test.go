package ratelimit

import (
	"sync"
	"testing"
	"time"
)

func TestTakeAdmitsOneSecondBurstThenSpaces(t *testing.T) {
	var l Limiter
	now := int64(10 * time.Second)
	admitted := 0
	for i := 0; i < 100; i++ {
		if l.Take(now, 1, 10) {
			admitted++
		}
	}
	// One second of tolerance at 10/s admits a burst of exactly 10.
	if admitted != 10 {
		t.Fatalf("burst admitted %d, want 10", admitted)
	}
	if l.Take(now+int64(50*time.Millisecond), 1, 10) {
		t.Fatal("admitted before one emission interval passed")
	}
	if !l.Take(now+int64(100*time.Millisecond), 1, 10) {
		t.Fatal("refused after one emission interval")
	}
}

func TestChargeCreatesDebt(t *testing.T) {
	var l Limiter
	now := int64(time.Second)
	l.Charge(now, 3000, 1000) // three seconds of bytes at 1000 B/s
	if l.Ready(now) {
		t.Fatal("ready while two seconds in debt")
	}
	if l.Ready(now + int64(1900*time.Millisecond)) {
		t.Fatal("ready before the debt beyond the burst was worked off")
	}
	if !l.Ready(now + int64(2*time.Second)) {
		t.Fatal("not ready once within the burst")
	}
}

func TestCostSaturates(t *testing.T) {
	if got := cost(1<<62, 1); got <= 0 {
		t.Fatalf("cost overflowed to %d", got)
	}
	if got := cost(5, 0); got != 0 {
		t.Fatalf("zero rate cost = %d, want 0", got)
	}
	if got := cost(1, 2_000_000_000); got != 0 {
		t.Fatalf("sub-nanosecond cost = %d", got)
	}
}

func TestTakeConcurrentNeverOverAdmits(t *testing.T) {
	var l Limiter
	now := Now()
	var wg sync.WaitGroup
	var mu sync.Mutex
	admitted := 0
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				if l.Take(now, 1, 100) {
					mu.Lock()
					admitted++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if admitted != 100 {
		t.Fatalf("admitted %d, want 100", admitted)
	}
}

func TestTakeDoesNotAllocate(t *testing.T) {
	var l Limiter
	if n := testing.AllocsPerRun(1000, func() { l.Take(Now(), 1, 1<<40) }); n != 0 {
		t.Fatalf("Take allocates %v", n)
	}
}
