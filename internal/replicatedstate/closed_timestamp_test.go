package replicatedstate

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

func requireClosedTimestamp(t *testing.T, machine *Machine, want hlc.Timestamp, previous *hlc.Timestamp) {
	t.Helper()
	got := machine.ClosedTimestamp()
	if got != want || machine.Published().ClosedTimestamp != want {
		t.Fatalf("closed timestamp %s (published %s), want %s",
			got, machine.Published().ClosedTimestamp, want)
	}
	if machine.CommitClock().Less(got) {
		t.Fatalf("closed timestamp %s above commit clock %s", got, machine.CommitClock())
	}
	if got.Less(*previous) {
		t.Fatalf("closed timestamp regressed from %s to %s", *previous, got)
	}
	*previous = got
}

// TestClosedTimestampIsHeldBelowEveryPreparedTarget follows two transactions
// whose participant is this group:
//   - with nothing prepared the closure is the commit clock, a tick included;
//   - a yes vote holds the closure just below its prepare timestamp, however
//     far later entries move the clock, and a coordinator decision does not
//     release it;
//   - a reopen rebuilds the holds from the replicated controls;
//   - an apply-release lifts the hold to the next prepared target, and an
//     abort-release of the last one lifts the closure to the commit clock.
func TestClosedTimestampIsHeldBelowEveryPreparedTarget(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	const base = int64(1_900_000_000_000_000_000)
	var closed hlc.Timestamp
	requireClosedTimestamp(t, fixture.machine, fixture.machine.CommitClock(), &closed)

	first := transactionCodecID(160)
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(3, base),
		fusedBeginCommand(t, fixture, first, []byte("closure-first")))
	firstPrepare := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, first).PrepareTimestamp
	requireClosedTimestamp(t, fixture.machine, firstPrepare.Prev(), &closed)

	// A clock tick moves the commit clock an hour on, not the closure.
	if _, err := fixture.machine.ApplyNormal(wallStampedMeta(4, base+commitTimestampHour), nil); err != nil {
		t.Fatal(err)
	}
	if fixture.machine.CommitClock() != (hlc.Timestamp{WallTime: base + commitTimestampHour}) {
		t.Fatalf("tick left the clock at %s", fixture.machine.CommitClock())
	}
	requireClosedTimestamp(t, fixture.machine, firstPrepare.Prev(), &closed)

	second := transactionCodecID(161)
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(5, base+2*commitTimestampHour),
		fusedBeginCommand(t, fixture, second, []byte("closure-second")))
	secondPrepare := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, second).PrepareTimestamp
	requireClosedTimestamp(t, fixture.machine, firstPrepare.Prev(), &closed)

	commit := hlc.Timestamp{WallTime: base + 3*commitTimestampHour}
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(6, base+2*commitTimestampHour+1),
		commitDecisionCommand(t, fixture, first, commit))
	requireClosedTimestamp(t, fixture.machine, firstPrepare.Prev(), &closed)

	fixture.machine = reopenRelationBundleFixture(t, fixture)
	requireClosedTimestamp(t, fixture.machine, firstPrepare.Prev(), &closed)

	applyStampedTransaction(t, fixture.machine, wallStampedMeta(7, base+2*commitTimestampHour+2),
		applyReleaseCommand(t, fixture, first, commit))
	if fixture.machine.CommitClock() != commit {
		t.Fatalf("apply-release left the clock at %s, want %s", fixture.machine.CommitClock(), commit)
	}
	requireClosedTimestamp(t, fixture.machine, secondPrepare.Prev(), &closed)

	abort := transactionCompletionCommand(t, fixture.binding,
		fusedTargetControl(t, fixture, second, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil), nil)
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(8, base+3*commitTimestampHour+1), abort)
	if state := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, second).State; state !=
		uint8(distributedtxn.TargetReleased) {
		t.Fatalf("abort-release left the target in state %d", state)
	}
	requireClosedTimestamp(t, fixture.machine, fixture.machine.CommitClock(), &closed)

	fixture.machine = reopenRelationBundleFixture(t, fixture)
	requireClosedTimestamp(t, fixture.machine, fixture.machine.CommitClock(), &closed)
}

func TestClosedTimestampAt(t *testing.T) {
	clock := hlc.Timestamp{WallTime: 100, Logical: 2}
	for name, tc := range map[string]struct {
		prepared, want hlc.Timestamp
	}{
		"nothing prepared":   {hlc.Timestamp{}, clock},
		"prepared below":     {hlc.Timestamp{WallTime: 90, Logical: 1}, hlc.Timestamp{WallTime: 90}},
		"prepared at clock":  {clock, hlc.Timestamp{WallTime: 100, Logical: 1}},
		"prepared above":     {hlc.Timestamp{WallTime: 200}, clock},
		"prepared logical 0": {hlc.Timestamp{WallTime: 90}, hlc.Timestamp{WallTime: 89, Logical: math.MaxInt32}},
	} {
		if got := ClosedTimestampAt(clock, tc.prepared); got != tc.want {
			t.Errorf("%s: ClosedTimestampAt(%s, %s) = %s, want %s", name, clock, tc.prepared, got, tc.want)
		}
	}
}

func TestPreparedHoldsKeepTheMinimumWithoutAllocating(t *testing.T) {
	var holds preparedHolds
	holds.reset(make([]hlc.Timestamp, 0, 8))
	ts := func(wall int64) hlc.Timestamp { return hlc.Timestamp{WallTime: wall} }
	for _, wall := range []int64{10, 20, 30} {
		if err := holds.apply(hlc.Timestamp{}, ts(wall)); err != nil {
			t.Fatal(err)
		}
	}
	if err := holds.apply(ts(20), hlc.Timestamp{}); err != nil || holds.min() != ts(10) {
		t.Fatalf("release middle: min %s err %v", holds.min(), err)
	}
	if err := holds.apply(ts(10), ts(40)); err != nil || holds.min() != ts(30) {
		t.Fatalf("release minimum and add: min %s err %v", holds.min(), err)
	}
	if err := holds.apply(ts(15), hlc.Timestamp{}); err == nil {
		t.Fatal("released a prepare timestamp that is not held")
	}
	if err := holds.apply(hlc.Timestamp{}, ts(35)); err == nil {
		t.Fatal("added a prepare timestamp below a held one")
	}
	wall := int64(100)
	if allocs := testing.AllocsPerRun(1000, func() {
		wall++
		if err := holds.apply(hlc.Timestamp{}, ts(wall)); err != nil {
			t.Fatal(err)
		}
		if err := holds.apply(ts(wall), hlc.Timestamp{}); err != nil {
			t.Fatal(err)
		}
		_ = ClosedTimestampAt(ts(wall), holds.min())
	}); allocs != 0 {
		t.Fatalf("warm hold add and release allocated %.1f times", allocs)
	}

	var rebuilt preparedHolds
	rebuilt.reset([]hlc.Timestamp{ts(7), ts(3), ts(5)})
	if rebuilt.min() != ts(3) {
		t.Fatalf("rebuilt minimum %s, want %s", rebuilt.min(), ts(3))
	}
}
