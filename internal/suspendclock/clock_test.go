package suspendclock

import (
	"testing"
	"time"
)

func TestNowAdvancesWithTheClock(t *testing.T) {
	before, err := Now()
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	after, err := Now()
	if err != nil || after-before < 20*time.Millisecond {
		t.Fatalf("20 ms of sleep advanced the clock by %v, %v", after-before, err)
	}
}

func BenchmarkNow(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Now(); err != nil {
			b.Fatal(err)
		}
	}
}
