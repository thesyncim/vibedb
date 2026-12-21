package gateway

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestRequestBeginStrictlyIncreasesAndClearsObservedFloor(t *testing.T) {
	first := NextRequestBegin()
	second := NextRequestBegin()
	if first <= 0 || second <= first {
		t.Fatalf("begins %d then %d, want positive and strictly increasing", first, second)
	}
	floor := time.Now().Add(time.Millisecond).UnixNano()
	observeRequestReclaimFloor(floor)
	var id requestledger.RequestID
	id[15] = 0x5a
	StampNewRequestID(&id)
	if got := id.BeginWall(); got < floor {
		t.Fatalf("begin after observing floor %d = %d", floor, got)
	}
	if id[15] != 0x5a {
		t.Fatal("stamping the begin overwrote the request ID's entropy")
	}
	observeRequestReclaimFloor(floor - 1) // A lower floor never moves it back.
	if next := NextRequestBegin(); next <= id.BeginWall() {
		t.Fatalf("begin %d after %d", next, id.BeginWall())
	}
}

func TestValidIssuedRequestBeginBoundsClientClock(t *testing.T) {
	now := time.Unix(0, 1_900_000_000_000_000_000)
	for _, tc := range []struct {
		begin int64
		want  bool
	}{
		{0, false},
		{-1, false},
		{1, true}, // Old begins are admitted; the floor decides.
		{now.UnixNano(), true},
		{now.UnixNano() + int64(hlc.DefaultMaxOffset), true},
		{now.UnixNano() + int64(hlc.DefaultMaxOffset) + 1, false},
	} {
		if got := ValidIssuedRequestBegin(tc.begin, now); got != tc.want {
			t.Errorf("ValidIssuedRequestBegin(%d) = %t, want %t", tc.begin, got, tc.want)
		}
	}
}
