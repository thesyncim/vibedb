package alloctest

import "testing"

var sink []byte

func TestPerRun(t *testing.T) {
	if race {
		t.Skip("PerRun does not count under the race detector")
	}
	if n := PerRun(10, func() { sink = make([]byte, 64) }); n != 1 {
		t.Fatalf("%v allocations, want 1", n)
	}
	calls := 0
	if n := PerRun(10, func() {
		if calls++; calls <= 11 {
			sink = make([]byte, 64)
		}
	}); n != 0 {
		t.Fatalf("%v allocations after the first ones, want 0", n)
	}
}
