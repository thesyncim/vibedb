package shardservice

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// The pin read value carries the read cut's commit clock, the clock a lease
// expiry is measured on; a value without one is malformed.
func TestReplicatedExecutionPinReadValueCarriesCommitClock(t *testing.T) {
	clock := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 3}
	raw, err := AppendReplicatedExecutionPinReadValue(nil, ReplicatedExecutionPinReadValue{CommitClock: clock})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenReplicatedExecutionPinReadValue(raw)
	if err != nil || opened.Found || opened.CommitClock != clock {
		t.Fatalf("round trip = %+v, %v", opened, err)
	}
	if _, err = AppendReplicatedExecutionPinReadValue(nil, ReplicatedExecutionPinReadValue{}); err == nil {
		t.Fatal("value without a commit clock encoded")
	}
	padded := append([]byte(nil), raw...)
	padded[len(padded)-1] = 1
	if _, err = OpenReplicatedExecutionPinReadValue(padded); err == nil {
		t.Fatal("non-zero clock padding accepted")
	}
	empty := append([]byte(nil), raw...)
	clear(empty[replicatedExecutionPinReadClockAt:])
	if _, err = OpenReplicatedExecutionPinReadValue(empty); err == nil {
		t.Fatal("empty commit clock accepted")
	}
}
