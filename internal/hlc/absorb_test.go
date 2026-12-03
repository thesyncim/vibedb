package hlc

import (
	"math"
	"testing"
	"time"
)

func TestClockAbsorbExceedsFloorWithoutOffsetRefusal(t *testing.T) {
	physical := int64(1_000)
	clock := NewClock(func() int64 { return physical }, 500*time.Millisecond)

	// A floor an hour ahead of physical time is absorbed, not refused.
	ahead := Timestamp{WallTime: physical + int64(time.Hour), Logical: 7}
	if _, err := clock.Update(ahead); err != ErrClockOffsetExceeded {
		t.Fatalf("Update error = %v, want offset refusal", err)
	}
	got := clock.Absorb(ahead)
	if got != (Timestamp{WallTime: ahead.WallTime, Logical: 8}) || clock.Peek() != got {
		t.Fatalf("Absorb(ahead) = %s, peek %s", got, clock.Peek())
	}
	// A stale floor still yields a stamp above everything issued before.
	if next := clock.Absorb(Timestamp{}); !got.Less(next) {
		t.Fatalf("Absorb(stale) = %s, not above %s", next, got)
	}
	// Physical time ahead of both wins with a zero logical.
	physical = ahead.WallTime + 10
	if next := clock.Absorb(ahead); next != (Timestamp{WallTime: physical}) {
		t.Fatalf("Absorb with physical ahead = %s", next)
	}
	// Logical overflow carries into the wall.
	overflow := Timestamp{WallTime: physical + 5, Logical: math.MaxInt32}
	if next := clock.Absorb(overflow); next != (Timestamp{WallTime: physical + 6}) {
		t.Fatalf("Absorb(logical overflow) = %s", next)
	}
	// The absolute maximum saturates rather than wrapping.
	maximum := Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}
	if next := clock.Absorb(maximum); next != maximum {
		t.Fatalf("Absorb(maximum) = %s", next)
	}
}

func TestClockAbsorbAllocatesNothing(t *testing.T) {
	clock := NewClock(nil, DefaultMaxOffset)
	floor := Timestamp{WallTime: 1, Logical: 1}
	if allocs := testing.AllocsPerRun(1000, func() { floor = clock.Absorb(floor) }); allocs != 0 {
		t.Fatalf("Absorb allocated %.1f times", allocs)
	}
}

func TestClockPeekNowIsALowerBoundThatDoesNotAdvance(t *testing.T) {
	physical := int64(1_000)
	clock := NewClock(func() int64 { return physical }, 0)
	if got := clock.PeekNow(); got != (Timestamp{WallTime: physical}) || !clock.Peek().IsEmpty() {
		t.Fatalf("PeekNow = %s, Peek %s", got, clock.Peek())
	}
	issued := clock.Absorb(Timestamp{WallTime: 5_000, Logical: 3})
	if got := clock.PeekNow(); got != issued {
		t.Fatalf("PeekNow behind an issued %s = %s", issued, got)
	}
	if next := clock.Now(); !issued.Less(next) {
		t.Fatalf("Now %s not above the estimate %s", next, issued)
	}
	physical = 9_000
	estimate := clock.PeekNow()
	if estimate != (Timestamp{WallTime: physical}) || clock.Absorb(Timestamp{}).Less(estimate) {
		t.Fatalf("PeekNow with physical ahead = %s", estimate)
	}
}
