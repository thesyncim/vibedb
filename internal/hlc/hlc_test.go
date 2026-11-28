package hlc

import (
	"bytes"
	"errors"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTimestampComparisonAndHelpers(t *testing.T) {
	zero := Timestamp{}
	if !zero.IsEmpty() {
		t.Fatalf("zero timestamp must report IsEmpty() == true")
	}

	a := Timestamp{WallTime: 100, Logical: 0}
	b := Timestamp{WallTime: 100, Logical: 1}
	c := Timestamp{WallTime: 101, Logical: 0}

	if a.IsEmpty() {
		t.Fatalf("non-zero timestamp must report IsEmpty() == false")
	}
	if a.Compare(a) != 0 || !a.Equal(a) || !a.LessEq(a) || a.Less(a) {
		t.Fatalf("reflexive comparison failed for %s", a)
	}
	if a.Compare(b) != -1 || b.Compare(a) != 1 || !a.Less(b) || !a.LessEq(b) || b.Less(a) {
		t.Fatalf("logical ordering failed: %s vs %s", a, b)
	}
	if b.Compare(c) != -1 || c.Compare(b) != 1 || !b.Less(c) || !b.LessEq(c) || c.Less(b) {
		t.Fatalf("wall ordering failed: %s vs %s", b, c)
	}
	if a.String() != "100,0" || b.String() != "100,1" {
		t.Fatalf("unexpected String(): %q %q", a.String(), b.String())
	}
}

func TestTimestampNextPrevAndAdd(t *testing.T) {
	cases := []struct {
		ts   Timestamp
		next Timestamp
		prev Timestamp
	}{
		{
			ts:   Timestamp{0, 0},
			next: Timestamp{0, 1},
			prev: Timestamp{0, 0}, // saturates at empty
		},
		{
			ts:   Timestamp{0, 1},
			next: Timestamp{0, 2},
			prev: Timestamp{0, 0},
		},
		{
			ts:   Timestamp{10, 0},
			next: Timestamp{10, 1},
			prev: Timestamp{9, math.MaxInt32},
		},
		{
			ts:   Timestamp{10, math.MaxInt32},
			next: Timestamp{11, 0},
			prev: Timestamp{10, math.MaxInt32 - 1},
		},
		{
			ts:   Timestamp{math.MaxInt64, math.MaxInt32},
			next: Timestamp{math.MaxInt64, math.MaxInt32}, // saturates
			prev: Timestamp{math.MaxInt64, math.MaxInt32 - 1},
		},
		{
			ts:   Timestamp{math.MinInt64, math.MinInt32},
			next: Timestamp{math.MinInt64, math.MinInt32 + 1},
			prev: Timestamp{math.MinInt64, math.MinInt32}, // saturates
		},
	}

	for _, tc := range cases {
		if got := tc.ts.Next(); !got.Equal(tc.next) {
			t.Errorf("%s.Next() = %s, want %s", tc.ts, got, tc.next)
		}
		if got := tc.ts.Prev(); !got.Equal(tc.prev) {
			t.Errorf("%s.Prev() = %s, want %s", tc.ts, got, tc.prev)
		}
	}

	// Verify Prev().Next() == ts for positive timestamps.
	for _, ts := range []Timestamp{{0, 1}, {1, 0}, {500, 0}, {500, 42}, {500, math.MaxInt32}} {
		if got := ts.Prev().Next(); !got.Equal(ts) {
			t.Errorf("%s.Prev().Next() = %s, want %s", ts, got, ts)
		}
	}

	// Saturating Add checks.
	if got := (Timestamp{WallTime: math.MaxInt64 - 5, Logical: math.MaxInt32 - 2}).Add(10, 10); got != (Timestamp{math.MaxInt64, math.MaxInt32}) {
		t.Errorf("Add positive saturation = %s", got)
	}
	if got := (Timestamp{WallTime: math.MinInt64 + 5, Logical: math.MinInt32 + 2}).Add(-10, -10); got != (Timestamp{math.MinInt64, math.MinInt32}) {
		t.Errorf("Add negative saturation = %s", got)
	}
	if got := (Timestamp{WallTime: 1000, Logical: 5}).Add(500, -2); got != (Timestamp{1500, 3}) {
		t.Errorf("Add normal = %s, want 1500,3", got)
	}
}

func TestTimestampBinaryCodecAndLexOrder(t *testing.T) {
	samples := []Timestamp{
		{math.MinInt64, math.MinInt32},
		{math.MinInt64, -1},
		{math.MinInt64, 0},
		{math.MinInt64, math.MaxInt32},
		{-1, math.MinInt32},
		{-1, -1},
		{-1, 0},
		{-1, math.MaxInt32},
		{0, math.MinInt32},
		{0, -1},
		{0, 0},
		{0, 1},
		{0, math.MaxInt32},
		{1, 0},
		{1_700_000_000_000_000_000, 0},
		{1_700_000_000_000_000_000, 1},
		{1_700_000_000_000_000_000, math.MaxInt32},
		{math.MaxInt64, math.MinInt32},
		{math.MaxInt64, 0},
		{math.MaxInt64, math.MaxInt32},
	}

	// Verify round-trip and strict lexicographical ordering across all pairs.
	encoded := make([][]byte, len(samples))
	for i, ts := range samples {
		buf := ts.AppendBinary(make([]byte, 0, BinarySize))
		if len(buf) != BinarySize {
			t.Fatalf("encoded length = %d, want %d", len(buf), BinarySize)
		}
		decoded, err := DecodeBinary(buf)
		if err != nil {
			t.Fatalf("DecodeBinary(%s) error: %v", ts, err)
		}
		if !decoded.Equal(ts) {
			t.Fatalf("round-trip mismatch: got %s, want %s", decoded, ts)
		}
		encoded[i] = buf
	}

	for i := range samples {
		for j := range samples {
			cmpTS := samples[i].Compare(samples[j])
			cmpBytes := bytes.Compare(encoded[i], encoded[j])
			if cmpTS != cmpBytes {
				t.Fatalf("order mismatch for %s vs %s: Compare=%d, bytes.Compare=%d",
					samples[i], samples[j], cmpTS, cmpBytes)
			}
		}
	}

	// Verify sort.Slice by bytes matches sort.Slice by Compare.
	shuffled := make([]Timestamp, len(samples))
	for i := range samples {
		shuffled[i] = samples[len(samples)-1-i]
	}
	sort.Slice(shuffled, func(i, j int) bool {
		return bytes.Compare(shuffled[i].AppendBinary(nil), shuffled[j].AppendBinary(nil)) < 0
	})
	for i := range samples {
		if !shuffled[i].Equal(samples[i]) {
			t.Fatalf("byte-sorted index %d: got %s, want %s", i, shuffled[i], samples[i])
		}
	}

	// Invalid lengths must fail closed.
	for _, bad := range [][]byte{nil, {}, make([]byte, BinarySize-1), make([]byte, BinarySize+1)} {
		if _, err := DecodeBinary(bad); !errors.Is(err, ErrInvalidBinaryLength) {
			t.Fatalf("DecodeBinary(len=%d) err = %v, want ErrInvalidBinaryLength", len(bad), err)
		}
	}

	// Zero-allocation check for AppendBinary + DecodeBinary.
	var scratch [BinarySize]byte
	ts := Timestamp{WallTime: 1_750_000_000_123_456_789, Logical: 42}
	allocs := testing.AllocsPerRun(1000, func() {
		b := ts.AppendBinary(scratch[:0])
		out, err := DecodeBinary(b)
		if err != nil || !out.Equal(ts) {
			t.Fatalf("unexpected codec failure: %v %s", err, out)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for codec, got %v", allocs)
	}
}

func TestClockMonotonicityUnderBackwardsWallJumps(t *testing.T) {
	var wall atomic.Int64
	wall.Store(1000)

	clk := NewClock(wall.Load, DefaultMaxOffset)

	t1 := clk.Now()
	if t1 != (Timestamp{1000, 0}) {
		t.Fatalf("t1 = %s, want 1000,0", t1)
	}

	// Physical clock stalls at 1000.
	t2 := clk.Now()
	if t2 != (Timestamp{1000, 1}) {
		t.Fatalf("t2 = %s, want 1000,1", t2)
	}

	// Physical clock jumps backwards by 500ns.
	wall.Store(500)
	t3 := clk.Now()
	if t3 != (Timestamp{1000, 2}) {
		t.Fatalf("t3 = %s, want 1000,2", t3)
	}

	// Physical clock jumps backwards to negative.
	wall.Store(-9999)
	t4 := clk.Now()
	if t4 != (Timestamp{1000, 3}) {
		t.Fatalf("t4 = %s, want 1000,3", t4)
	}

	// Physical clock catches up and surpasses 1000.
	wall.Store(2000)
	t5 := clk.Now()
	if t5 != (Timestamp{2000, 0}) {
		t.Fatalf("t5 = %s, want 2000,0", t5)
	}

	if !clk.Peek().Equal(t5) {
		t.Fatalf("Peek() = %s, want %s", clk.Peek(), t5)
	}
}

func TestClockCausalMultiNodeExchange(t *testing.T) {
	const numNodes = 5
	// Each node has a different physical clock skew within DefaultMaxOffset (500ms).
	skews := [numNodes]int64{0, 50_000_000, -100_000_000, 200_000_000, -150_000_000}
	var baseTime atomic.Int64
	baseTime.Store(10_000_000_000)

	clocks := make([]*Clock, numNodes)
	lastSeen := make([]Timestamp, numNodes)
	for i := 0; i < numNodes; i++ {
		skew := skews[i]
		clocks[i] = NewClock(func() int64 {
			return baseTime.Load() + skew
		}, DefaultMaxOffset)
	}

	// Simulate 500 causal message exchanges across skewed nodes.
	for step := 0; step < 500; step++ {
		sender := step % numNodes
		receiver := (step*3 + 1) % numNodes
		if sender == receiver {
			receiver = (receiver + 1) % numNodes
		}

		// Occasionally advance or jitter base physical time.
		if step%7 == 0 {
			baseTime.Add(1_000_000)
		} else if step%13 == 0 {
			baseTime.Add(-500_000)
		}

		sendTS := clocks[sender].Now()
		if !lastSeen[sender].Less(sendTS) {
			t.Fatalf("step %d: sender %d non-monotonic: prev=%s, now=%s", step, sender, lastSeen[sender], sendTS)
		}
		lastSeen[sender] = sendTS

		recvTS, err := clocks[receiver].Update(sendTS)
		if err != nil {
			t.Fatalf("step %d: receiver %d Update(%s) unexpected error: %v", step, receiver, sendTS, err)
		}
		if !sendTS.Less(recvTS) {
			t.Fatalf("step %d: causality violated: sendTS=%s not < recvTS=%s", step, sendTS, recvTS)
		}
		if !lastSeen[receiver].Less(recvTS) {
			t.Fatalf("step %d: receiver %d monotonicity violated: prev=%s not < recvTS=%s", step, receiver, lastSeen[receiver], recvTS)
		}
		lastSeen[receiver] = recvTS
	}
}

func TestClockMaxOffsetFailClosed(t *testing.T) {
	var wall atomic.Int64
	wall.Store(1_000_000)

	const maxOff = 500 * time.Nanosecond
	clk := NewClock(wall.Load, maxOff)

	initial := clk.Now()
	if initial != (Timestamp{1_000_000, 0}) {
		t.Fatalf("initial = %s, want 1000000,0", initial)
	}

	// Exactly at maxOffset boundary: must succeed.
	atBoundary := Timestamp{WallTime: 1_000_500, Logical: 0}
	got, err := clk.Update(atBoundary)
	if err != nil {
		t.Fatalf("Update at exact boundary failed: %v", err)
	}
	if got != (Timestamp{1_000_500, 1}) {
		t.Fatalf("got = %s, want 1000500,1", got)
	}

	// 1ns past maxOffset boundary: must fail closed and leave clock untouched.
	before := clk.Peek()
	pastBoundary := Timestamp{WallTime: 1_000_501, Logical: 0}
	if _, err := clk.Update(pastBoundary); !errors.Is(err, ErrClockOffsetExceeded) {
		t.Fatalf("Update past boundary err = %v, want ErrClockOffsetExceeded", err)
	}
	if after := clk.Peek(); !after.Equal(before) {
		t.Fatalf("clock mutated on rejected Update: before=%s, after=%s", before, after)
	}

	// Extreme signed-overflow test: pt negative, remote near MaxInt64.
	wall.Store(-100)
	if _, err := clk.Update(Timestamp{WallTime: math.MaxInt64, Logical: 0}); !errors.Is(err, ErrClockOffsetExceeded) {
		t.Fatalf("Update extreme overflow err = %v, want ErrClockOffsetExceeded", err)
	}
	if after := clk.Peek(); !after.Equal(before) {
		t.Fatalf("clock mutated on extreme rejected Update: before=%s, after=%s", before, after)
	}
}

func TestClockLogicalOverflowProtection(t *testing.T) {
	var wall atomic.Int64
	wall.Store(1000)

	clk := NewClock(wall.Load, 500*time.Nanosecond)

	// 1. Remote at Logical == MaxInt32 within maxOffset -> carries into WallTime + 1, Logical = 0.
	got, err := clk.Update(Timestamp{WallTime: 1200, Logical: math.MaxInt32})
	if err != nil {
		t.Fatalf("Update logical carry failed: %v", err)
	}
	if got != (Timestamp{1201, 0}) {
		t.Fatalf("got = %s, want 1201,0", got)
	}

	// 2. Remote at WallTime == pt + maxOffset AND Logical == MaxInt32:
	// carrying +1ns into WallTime would exceed maxOffset -> must fail closed!
	before := clk.Peek()
	if _, err := clk.Update(Timestamp{WallTime: 1500, Logical: math.MaxInt32}); !errors.Is(err, ErrClockOffsetExceeded) {
		t.Fatalf("Update logical carry past maxOffset err = %v, want ErrClockOffsetExceeded", err)
	}
	if !clk.Peek().Equal(before) {
		t.Fatalf("clock mutated after rejected logical carry")
	}

	// 3. Now() carry when local clock is at Logical == MaxInt32 (with maxOffset disabled).
	clkNoLimit := NewClock(wall.Load, 0)
	// Seed clock to {5000, MaxInt32-1} via Update({5000, MaxInt32-2}).
	ts1, err := clkNoLimit.Update(Timestamp{WallTime: 5000, Logical: math.MaxInt32 - 2})
	if err != nil || ts1 != (Timestamp{5000, math.MaxInt32 - 1}) {
		t.Fatalf("seed failed: %s %v", ts1, err)
	}
	ts2 := clkNoLimit.Now()
	if ts2 != (Timestamp{5000, math.MaxInt32}) {
		t.Fatalf("ts2 = %s, want 5000,MaxInt32", ts2)
	}
	ts3 := clkNoLimit.Now()
	if ts3 != (Timestamp{5001, 0}) {
		t.Fatalf("ts3 = %s, want 5001,0", ts3)
	}

	// 4. Update at {MaxInt64, MaxInt32} must fail closed with ErrLogicalOverflow.
	before = clkNoLimit.Peek()
	if _, err := clkNoLimit.Update(Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}); !errors.Is(err, ErrLogicalOverflow) {
		t.Fatalf("Update at absolute max err = %v, want ErrLogicalOverflow", err)
	}
	if !clkNoLimit.Peek().Equal(before) {
		t.Fatalf("clock mutated after ErrLogicalOverflow")
	}
}

func TestClockZeroValueAndConcurrentRace(t *testing.T) {
	// Zero-value Clock must not panic.
	var zeroClk Clock
	ts := zeroClk.Now()
	if ts.IsEmpty() {
		t.Fatalf("zero-value Clock.Now() returned empty timestamp")
	}

	// Concurrent stress test under -race.
	clk := NewClock(nil, DefaultMaxOffset)
	const workers = 8
	const iters = 2000

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			var prev Timestamp
			for i := 0; i < iters; i++ {
				cur := clk.Now()
				if !prev.Less(cur) {
					t.Errorf("worker %d non-monotonic: prev=%s, cur=%s", id, prev, cur)
					return
				}
				prev = cur

				if i%4 == 0 {
					peek := clk.Peek()
					if peek.Less(cur) {
						t.Errorf("worker %d Peek() regressed: cur=%s, peek=%s", id, cur, peek)
						return
					}
				}
				if i%5 == 0 {
					upd, err := clk.Update(cur)
					if err != nil {
						t.Errorf("worker %d Update(%s) failed: %v", id, cur, err)
						return
					}
					if !cur.Less(upd) {
						t.Errorf("worker %d Update did not advance: cur=%s, upd=%s", id, cur, upd)
						return
					}
					prev = upd
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestReadCutUncertaintyAndRestart(t *testing.T) {
	readTS := Timestamp{WallTime: 1000, Logical: 0}
	cut := NewReadCut(readTS, 500*time.Nanosecond)
	if cut.MaxTS != (Timestamp{1500, 0}) {
		t.Fatalf("MaxTS = %s, want 1500,0", cut.MaxTS)
	}
	if cut.IsClosed() {
		t.Fatalf("expected non-closed ReadCut")
	}

	cases := []struct {
		ts   Timestamp
		want ReadDecision
	}{
		{Timestamp{999, 0}, ReadVisible},
		{Timestamp{1000, 0}, ReadVisible},
		{Timestamp{1000, 1}, ReadUncertainRestart},
		{Timestamp{1250, 0}, ReadUncertainRestart},
		{Timestamp{1500, 0}, ReadUncertainRestart},
		{Timestamp{1500, 1}, ReadInvisible},
		{Timestamp{2000, 0}, ReadInvisible},
	}
	for _, tc := range cases {
		if got := cut.Classify(tc.ts); got != tc.want {
			t.Errorf("Classify(%s) = %s, want %s", tc.ts, got, tc.want)
		}
	}

	// Restart shrinks [ReadTS, MaxTS] while holding MaxTS constant.
	restarted := cut.Restart(Timestamp{1250, 0})
	if restarted.ReadTS != (Timestamp{1250, 0}) || restarted.MaxTS != (Timestamp{1500, 0}) {
		t.Fatalf("restarted = %+v", restarted)
	}
	if restarted.Classify(Timestamp{1250, 0}) != ReadVisible {
		t.Fatalf("observed timestamp must be visible after Restart")
	}

	// Restart to MaxTS closes the uncertainty window completely.
	closed := restarted.Restart(Timestamp{1500, 0})
	if !closed.IsClosed() {
		t.Fatalf("expected closed ReadCut after Restart to MaxTS")
	}
	if closed.Classify(Timestamp{1500, 1}) != ReadInvisible {
		t.Fatalf("timestamp past MaxTS must be invisible")
	}

	// Closed ReadCut has zero uncertainty window.
	followerCut := NewClosedReadCut(Timestamp{800, 0})
	if !followerCut.IsClosed() {
		t.Fatalf("NewClosedReadCut must be closed")
	}
	if followerCut.Classify(Timestamp{800, 0}) != ReadVisible {
		t.Fatalf("exact closed timestamp must be visible")
	}
	if followerCut.Classify(Timestamp{800, 1}) != ReadInvisible {
		t.Fatalf("timestamp past closed cut must be invisible, not uncertain")
	}
}

func TestClosedTimestampTrackerMultiGroupAndRace(t *testing.T) {
	tracker := NewClosedTimestampTracker()

	if !tracker.GlobalSafeReadTS(nil).IsEmpty() {
		t.Fatalf("empty group list must return empty GlobalSafeReadTS")
	}
	if !tracker.SafeFollowerReadTS(1).IsEmpty() {
		t.Fatalf("unknown group must return empty SafeFollowerReadTS")
	}
	if tracker.Advance(1, Timestamp{}) {
		t.Fatalf("advancing with empty timestamp must return false")
	}

	if !tracker.Advance(1, Timestamp{100, 0}) {
		t.Fatalf("initial Advance(1, 100) must return true")
	}
	if tracker.Advance(1, Timestamp{100, 0}) {
		t.Fatalf("duplicate Advance(1, 100) must return false")
	}
	if tracker.Advance(1, Timestamp{90, 5}) {
		t.Fatalf("regressive Advance(1, 90) must return false")
	}
	if got := tracker.SafeFollowerReadTS(1); got != (Timestamp{100, 0}) {
		t.Fatalf("SafeFollowerReadTS(1) = %s, want 100,0", got)
	}

	// Group 2 not yet closed -> GlobalSafeReadTS({1, 2}) must be empty.
	if got := tracker.GlobalSafeReadTS([]uint64{1, 2}); !got.IsEmpty() {
		t.Fatalf("GlobalSafeReadTS with unclosed group = %s, want empty", got)
	}

	tracker.Advance(2, Timestamp{80, 0})
	tracker.Advance(3, Timestamp{150, 0})

	// Global safe read TS is min(100, 80, 150) == 80.
	if got := tracker.GlobalSafeReadTS([]uint64{1, 2, 3}); got != (Timestamp{80, 0}) {
		t.Fatalf("GlobalSafeReadTS = %s, want 80,0", got)
	}
	cut := tracker.GlobalSafeReadCut([]uint64{1, 2, 3})
	if !cut.IsClosed() || cut.ReadTS != (Timestamp{80, 0}) {
		t.Fatalf("GlobalSafeReadCut = %+v, want closed at 80,0", cut)
	}

	// Advance lagging group 2 past group 1 -> global min moves to 100.
	tracker.Advance(2, Timestamp{120, 0})
	if got := tracker.GlobalSafeReadTS([]uint64{1, 2, 3}); got != (Timestamp{100, 0}) {
		t.Fatalf("GlobalSafeReadTS after catchup = %s, want 100,0", got)
	}

	// Remove group 1 -> unknown again.
	tracker.Remove(1)
	if !tracker.SafeFollowerReadTS(1).IsEmpty() {
		t.Fatalf("removed group must return empty TS")
	}

	// Concurrent -race stress test across 128 groups.
	const numGroups = 128
	groups := make([]uint64, numGroups)
	for i := range groups {
		groups[i] = uint64(i + 1)
		tracker.Advance(groups[i], Timestamp{1, 0})
	}

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for step := int64(2); step <= 200; step++ {
				for g := id; g < numGroups; g += 8 {
					tracker.Advance(groups[g], Timestamp{WallTime: step * 10, Logical: int32(id)})
				}
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var prevGlobal Timestamp
			for i := 0; i < 500; i++ {
				cur := tracker.GlobalSafeReadTS(groups)
				if cur.Less(prevGlobal) {
					t.Errorf("GlobalSafeReadTS regressed: prev=%s, cur=%s", prevGlobal, cur)
					return
				}
				prevGlobal = cur
			}
		}()
	}
	wg.Wait()
}

func TestVersionChainMVCCVisibilityIntentsAndGC(t *testing.T) {
	var chain VersionChain[string]

	chain.Put(Timestamp{100, 0}, "v1")
	chain.Put(Timestamp{200, 0}, "v2")
	chain.Put(Timestamp{300, 0}, "v3")

	// Historical closed read at 150 sees v1.
	res := chain.Read(NewClosedReadCut(Timestamp{150, 0}), 0)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "v1" {
		t.Fatalf("read@150 = %+v, want v1", res)
	}

	// Uncertain read at [150, 250] encounters v2 at 200 -> ReadUncertainRestart!
	cut := NewReadCut(Timestamp{150, 0}, 100*time.Nanosecond)
	res = chain.Read(cut, 0)
	if res.Decision != ReadUncertainRestart || res.Entry.TS != (Timestamp{200, 0}) {
		t.Fatalf("read@[150,250] = %+v, want ReadUncertainRestart at 200,0", res)
	}

	// Restart at observed TS 200 -> now v2 is definitively visible!
	cut = cut.Restart(res.Entry.TS)
	res = chain.Read(cut, 0)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "v2" {
		t.Fatalf("restarted read@[200,250] = %+v, want v2", res)
	}

	// Uncommitted write intent at 350 by txn 42.
	chain.PutIntent(Timestamp{350, 0}, 42, "v4-intent")

	// Other reader at closed 400 hits IntentConflict.
	res = chain.Read(NewClosedReadCut(Timestamp{400, 0}), 99)
	if res.Decision != ReadVisible || !res.IntentConflict || res.Found {
		t.Fatalf("other txn read@400 = %+v, want IntentConflict", res)
	}

	// Own txn 42 sees its own uncommitted write.
	res = chain.Read(NewClosedReadCut(Timestamp{400, 0}), 42)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "v4-intent" {
		t.Fatalf("own txn read@400 = %+v, want v4-intent", res)
	}

	// Commit intent -> now visible to everyone.
	if !chain.ResolveIntent(Timestamp{350, 0}, 42, true) {
		t.Fatalf("ResolveIntent commit returned false")
	}
	res = chain.Read(NewClosedReadCut(Timestamp{400, 0}), 99)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "v4-intent" {
		t.Fatalf("post-commit read@400 = %+v, want v4-intent", res)
	}

	// Abort intent removes it cleanly.
	chain.PutIntent(Timestamp{450, 0}, 77, "aborted")
	if !chain.ResolveIntent(Timestamp{450, 0}, 77, false) {
		t.Fatalf("ResolveIntent abort returned false")
	}

	// Tombstone hides older versions.
	chain.Delete(Timestamp{500, 0})
	res = chain.Read(NewClosedReadCut(Timestamp{500, 0}), 0)
	if res.Decision != ReadVisible || res.Found {
		t.Fatalf("read after tombstone = %+v, want Found=false", res)
	}

	// GC at safeTS=250 prunes v1 (at 100), keeps v2 (live at 250), v3 (300), v4 (350), tombstone (500).
	if pruned := chain.GC(Timestamp{250, 0}); pruned != 1 {
		t.Fatalf("GC(250) pruned %d, want 1", pruned)
	}
	if chain.Len() != 4 {
		t.Fatalf("chain.Len() after GC(250) = %d, want 4", chain.Len())
	}

	// GC at safeTS=500 prunes tombstone and all shadowed older versions.
	if pruned := chain.GC(Timestamp{500, 0}); pruned != 4 {
		t.Fatalf("GC(500) pruned %d, want 4", pruned)
	}
	if chain.Len() != 0 {
		t.Fatalf("chain.Len() after GC(500) = %d, want 0", chain.Len())
	}
}

func TestClockUpdateNegativeRemoteLogical(t *testing.T) {
	var wall atomic.Int64
	wall.Store(1000)
	clk := NewClock(wall.Load, 500*time.Nanosecond)

	remote := Timestamp{WallTime: 1200, Logical: -10}
	got, err := clk.Update(remote)
	if err != nil {
		t.Fatalf("Update(%s) unexpected error: %v", remote, err)
	}
	if !remote.Less(got) {
		t.Fatalf("causality violated: remote=%s not < got=%s", remote, got)
	}
	if got != (Timestamp{WallTime: 1200, Logical: 0}) {
		t.Fatalf("Update(%s) = %s, want 1200,0", remote, got)
	}
	next := clk.Now()
	if next != (Timestamp{WallTime: 1200, Logical: 1}) {
		t.Fatalf("subsequent Now() = %s, want 1200,1", next)
	}
}

func TestReadCutIsClosedWhenMaxTSLessThanReadTS(t *testing.T) {
	cut := ReadCut{ReadTS: Timestamp{WallTime: 100, Logical: 0}}
	if !cut.IsClosed() {
		t.Fatalf("ReadCut with MaxTS < ReadTS must report IsClosed() == true")
	}
	if got := cut.Classify(Timestamp{WallTime: 100, Logical: 0}); got != ReadVisible {
		t.Fatalf("Classify(100,0) = %s, want ReadVisible", got)
	}
	if got := cut.Classify(Timestamp{WallTime: 100, Logical: 1}); got != ReadInvisible {
		t.Fatalf("Classify(100,1) = %s, want ReadInvisible", got)
	}
}

func TestClosedTimestampTrackerEdgeCasesAndConcurrentRemove(t *testing.T) {
	tracker := NewClosedTimestampTracker()

	// Negative closed timestamps must be rejected so the zero sentinel invariant holds.
	if tracker.Advance(1, Timestamp{WallTime: -10, Logical: 0}) {
		t.Fatalf("Advance with negative WallTime must return false")
	}
	if tracker.Advance(1, Timestamp{WallTime: 0, Logical: -1}) {
		t.Fatalf("Advance with negative Logical must return false")
	}
	if !tracker.SafeFollowerReadTS(1).IsEmpty() {
		t.Fatalf("group 1 must remain empty after rejected negative Advance")
	}

	// Duplicate groupIDs in GlobalSafeReadTS.
	tracker.Advance(1, Timestamp{WallTime: 100, Logical: 0})
	tracker.Advance(2, Timestamp{WallTime: 80, Logical: 0})
	if got := tracker.GlobalSafeReadTS([]uint64{1, 2, 1, 2}); got != (Timestamp{WallTime: 80, Logical: 0}) {
		t.Fatalf("GlobalSafeReadTS with duplicates = %s, want 80,0", got)
	}

	// Concurrent Advance, Remove, and GlobalSafeReadTS under -race.
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := int64(1); i <= 500; i++ {
			tracker.Advance(10, Timestamp{WallTime: i, Logical: 0})
			tracker.Advance(20, Timestamp{WallTime: i, Logical: 0})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			tracker.Remove(10)
		}
	}()
	go func() {
		defer wg.Done()
		groups := []uint64{10, 20, 10}
		for i := 0; i < 500; i++ {
			ts := tracker.GlobalSafeReadTS(groups)
			if ts.Less(Timestamp{}) {
				t.Errorf("GlobalSafeReadTS returned negative timestamp: %s", ts)
				return
			}
		}
	}()
	wg.Wait()
}

func TestVersionChainSameTimestampIntentPreservesCommittedAndGCWithIntents(t *testing.T) {
	var chain VersionChain[string]

	// Committed version at 100,0.
	chain.Put(Timestamp{100, 0}, "committed-v1")
	// Two concurrent intents at the exact same TS 100,0.
	chain.PutIntent(Timestamp{100, 0}, 42, "intent-42")
	chain.PutIntent(Timestamp{100, 0}, 99, "intent-99")

	if chain.Len() != 3 {
		t.Fatalf("chain.Len() = %d, want 3", chain.Len())
	}

	// Txn 42 sees its own intent; outsider hits IntentConflict.
	res := chain.Read(NewClosedReadCut(Timestamp{100, 0}), 42)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "intent-42" {
		t.Fatalf("txn 42 read = %+v, want intent-42", res)
	}
	res = chain.Read(NewClosedReadCut(Timestamp{100, 0}), 7)
	if res.Decision != ReadVisible || !res.IntentConflict || res.Found {
		t.Fatalf("outsider read = %+v, want IntentConflict", res)
	}

	// Abort txn 42: txn 99's intent and committed-v1 must remain intact.
	if !chain.ResolveIntent(Timestamp{100, 0}, 42, false) {
		t.Fatalf("ResolveIntent abort 42 returned false")
	}
	res = chain.Read(NewClosedReadCut(Timestamp{100, 0}), 99)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "intent-99" {
		t.Fatalf("txn 99 read after 42 abort = %+v, want intent-99", res)
	}

	// Abort txn 99: committed-v1 MUST still be visible (no data loss!).
	if !chain.ResolveIntent(Timestamp{100, 0}, 99, false) {
		t.Fatalf("ResolveIntent abort 99 returned false")
	}
	res = chain.Read(NewClosedReadCut(Timestamp{100, 0}), 0)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "committed-v1" {
		t.Fatalf("read after all aborts = %+v, want committed-v1", res)
	}

	// Commit an intent at the same TS 100,0: supersedes committed-v1 cleanly without duplicates.
	chain.PutIntent(Timestamp{100, 0}, 55, "committed-v2")
	if !chain.ResolveIntent(Timestamp{100, 0}, 55, true) {
		t.Fatalf("ResolveIntent commit 55 returned false")
	}
	if chain.Len() != 1 {
		t.Fatalf("chain.Len() after same-TS commit = %d, want 1", chain.Len())
	}
	res = chain.Read(NewClosedReadCut(Timestamp{100, 0}), 0)
	if res.Decision != ReadVisible || !res.Found || res.Entry.Value != "committed-v2" {
		t.Fatalf("read after same-TS commit = %+v, want committed-v2", res)
	}

	// GC with uncommitted intents both newer and older than a committed tombstone at safeTS=300.
	var gcChain VersionChain[string]
	gcChain.Put(Timestamp{100, 0}, "old-committed")
	gcChain.PutIntent(Timestamp{200, 0}, 11, "older-intent")
	gcChain.Delete(Timestamp{300, 0})
	gcChain.PutIntent(Timestamp{400, 0}, 22, "newer-intent")

	// GC(300) must prune old-committed (100), retain tombstone (300) because older-intent (200)
	// exists, and retain both intents (200 and 400).
	if pruned := gcChain.GC(Timestamp{300, 0}); pruned != 1 {
		t.Fatalf("GC(300) pruned %d, want 1", pruned)
	}
	if gcChain.Len() != 3 {
		t.Fatalf("gcChain.Len() = %d, want 3", gcChain.Len())
	}
	// If older-intent commits, reads at 300 must STILL see the tombstone (not resurrect older-intent).
	if !gcChain.ResolveIntent(Timestamp{200, 0}, 11, true) {
		t.Fatalf("ResolveIntent commit 11 returned false")
	}
	res = gcChain.Read(NewClosedReadCut(Timestamp{300, 0}), 0)
	if res.Decision != ReadVisible || res.Found {
		t.Fatalf("read@300 after older-intent commit = %+v, want tombstone (Found=false)", res)
	}
	// Now that no older intent remains, GC(300) prunes both tombstone(300) and committed(200),
	// leaving only newer-intent(400).
	if pruned := gcChain.GC(Timestamp{300, 0}); pruned != 2 {
		t.Fatalf("second GC(300) pruned %d, want 2", pruned)
	}
	if gcChain.Len() != 1 {
		t.Fatalf("gcChain.Len() after second GC(300) = %d, want 1", gcChain.Len())
	}
}

func FuzzHLCTimestampCodec(f *testing.F) {
	f.Add(int64(0), int32(0), int64(1), int32(0))
	f.Add(int64(math.MinInt64), int32(math.MinInt32), int64(math.MaxInt64), int32(math.MaxInt32))
	f.Add(int64(-1), int32(-1), int64(0), int32(0))
	f.Add(int64(1_700_000_000_000_000_000), int32(42), int64(1_700_000_000_000_000_000), int32(43))

	f.Fuzz(func(t *testing.T, w1 int64, l1 int32, w2 int64, l2 int32) {
		a := Timestamp{WallTime: w1, Logical: l1}
		b := Timestamp{WallTime: w2, Logical: l2}

		var bufA, bufB [BinarySize]byte
		encA := a.AppendBinary(bufA[:0])
		encB := b.AppendBinary(bufB[:0])

		decA, err := DecodeBinary(encA)
		if err != nil {
			t.Fatalf("DecodeBinary(a) failed: %v", err)
		}
		if !decA.Equal(a) {
			t.Fatalf("round-trip A mismatch: got %s, want %s", decA, a)
		}

		decB, err := DecodeBinary(encB)
		if err != nil {
			t.Fatalf("DecodeBinary(b) failed: %v", err)
		}
		if !decB.Equal(b) {
			t.Fatalf("round-trip B mismatch: got %s, want %s", decB, b)
		}

		if cmpTS, cmpBytes := a.Compare(b), bytes.Compare(encA, encB); cmpTS != cmpBytes {
			t.Fatalf("order mismatch for %s vs %s: Compare=%d, bytes.Compare=%d", a, b, cmpTS, cmpBytes)
		}
	})
}

func BenchmarkClockNowParallel(b *testing.B) {
	clk := NewClock(nil, DefaultMaxOffset)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink Timestamp
		for pb.Next() {
			sink = clk.Now()
		}
		_ = sink
	})
}

func BenchmarkClockUpdateParallel(b *testing.B) {
	var wall atomic.Int64
	wall.Store(1_750_000_000_000_000_000)
	clk := NewClock(wall.Load, DefaultMaxOffset)
	remote := Timestamp{WallTime: 1_750_000_000_000_000_000, Logical: 0}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink Timestamp
		for pb.Next() {
			ts, err := clk.Update(remote)
			if err != nil {
				b.Fatal(err)
			}
			sink = ts
		}
		_ = sink
	})
}

func BenchmarkTimestampEncodeDecode(b *testing.B) {
	ts := Timestamp{WallTime: 1_750_000_000_123_456_789, Logical: 17}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var buf [BinarySize]byte
		var sink Timestamp
		for pb.Next() {
			enc := ts.AppendBinary(buf[:0])
			dec, err := DecodeBinary(enc)
			if err != nil {
				b.Fatal(err)
			}
			sink = dec
		}
		_ = sink
	})
}

func BenchmarkClosedTimestampTrackerParallel(b *testing.B) {
	tracker := NewClosedTimestampTracker()
	groups := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	for _, g := range groups {
		tracker.Advance(g, Timestamp{WallTime: 1000, Logical: 0})
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink Timestamp
		for pb.Next() {
			sink = tracker.GlobalSafeReadTS(groups)
		}
		_ = sink
	})
}
