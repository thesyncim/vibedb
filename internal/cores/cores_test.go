package cores

import (
	"runtime"
	"testing"
)

func TestReserve(t *testing.T) {
	cores := runtime.NumCPU()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(cores))
	check := func(when string, procs int) {
		t.Helper()
		if got := runtime.GOMAXPROCS(0); got != procs {
			t.Errorf("%s: GOMAXPROCS is %d, want %d", when, got, procs)
		}
		if got := Count(); got != cores {
			t.Errorf("%s: %d cores, want %d", when, got, cores)
		}
	}
	raised := cores + 3
	if cores == 1 {
		raised = 1
	}
	first := Reserve(3)
	check("one user", raised)
	second := Reserve(3)
	first()
	first()
	check("the other user", raised)
	second()
	check("no user", cores)
}

func TestReserveKeepsALimit(t *testing.T) {
	if runtime.NumCPU() == 1 {
		t.Skip("one core")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer Reserve(3)()
	if got := runtime.GOMAXPROCS(0); got != 1 || Count() != 1 {
		t.Errorf("GOMAXPROCS is %d and Count %d, want 1", got, Count())
	}
}
