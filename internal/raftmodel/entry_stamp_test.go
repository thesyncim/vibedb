package raftmodel

import (
	"bytes"
	"errors"
	"math"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/hlc"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestEntryStampRoundTripAndSize(t *testing.T) {
	const now = int64(1_798_000_000_000_000_000) // a 2026 Unix-nanosecond wall
	base := hlc.Timestamp{WallTime: now, Logical: 3}
	cases := []struct {
		name       string
		base       hlc.Timestamp
		stamp      hlc.Timestamp
		deltaValid bool
		form       EntryStampForm
		size       int
	}{
		{"next logical", base, hlc.Timestamp{WallTime: now, Logical: 4}, true, EntryStampDelta, 1},
		{"logical jump", base, hlc.Timestamp{WallTime: now, Logical: 9}, true, EntryStampDelta, 2},
		{"31ns later", base, hlc.Timestamp{WallTime: now + 31}, true, EntryStampDelta, 1},
		{"4us later", base, hlc.Timestamp{WallTime: now + 4_000}, true, EntryStampDelta, 2},
		{"10us later", base, hlc.Timestamp{WallTime: now + 10_000}, true, EntryStampDelta, 3},
		{"1ms later", base, hlc.Timestamp{WallTime: now + 1_000_000}, true, EntryStampDelta, 4},
		{"1s later", base, hlc.Timestamp{WallTime: now + 1_000_000_000}, true, EntryStampDelta, 5},
		{"later with logical", base, hlc.Timestamp{WallTime: now + 1_000, Logical: 2}, true, EntryStampDelta, 3},
		{"logical overflow hands off to wall", hlc.Timestamp{WallTime: now, Logical: math.MaxInt32},
			hlc.Timestamp{WallTime: now + 1}, true, EntryStampDelta, 1},
		{"largest delta wall", hlc.Timestamp{}, hlc.Timestamp{WallTime: 1<<62 - 1}, true, EntryStampDelta, 10},
		{"wall jump beyond delta range", hlc.Timestamp{WallTime: -1 << 62},
			hlc.Timestamp{WallTime: 1 << 61}, true, EntryStampAbsolute, 10},
		{"absolute when projection invalid", base, hlc.Timestamp{WallTime: now + 5}, false, EntryStampAbsolute, 10},
		{"absolute with logical", base, hlc.Timestamp{WallTime: now, Logical: 7}, false, EntryStampAbsolute, 11},
		{"stamp not above base", base, hlc.Timestamp{WallTime: now - 1, Logical: 9}, true, EntryStampAbsolute, 11},
		{"negative wall", base, hlc.Timestamp{WallTime: -5, Logical: 1}, false, EntryStampAbsolute, 12},
		{"maximum timestamp", base, hlc.Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32},
			false, EntryStampAbsolute, MaxEntryStampBytes - 1},
	}
	command := []byte("sealed-command")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded := EncodeEntryStamp(tc.stamp, tc.base, tc.deltaValid)
			if encoded.Form != tc.form {
				t.Fatalf("form = %d, want %d", encoded.Form, tc.form)
			}
			framed := append(AppendEntryStamp(nil, encoded), command...)
			if size := EntryStampSize(encoded); size != tc.size || len(framed) != size+len(command) {
				t.Fatalf("stamp size = %d (framed %d), want %d", size, len(framed), tc.size)
			}
			decoded, rest, err := SplitEntryData(framed)
			if err != nil || decoded != encoded || !bytes.Equal(rest, command) {
				t.Fatalf("split = %+v %q %v, want %+v", decoded, rest, err, encoded)
			}
			resolved, err := decoded.Resolve(tc.base)
			if err != nil || resolved != tc.stamp {
				t.Fatalf("resolve = %s %v, want %s", resolved, err, tc.stamp)
			}
		})
	}
}

func TestSplitEntryDataRejectsNonCanonicalAndMalformedStamps(t *testing.T) {
	command := []byte("c")
	for name, data := range map[string][]byte{
		"truncated header":          {0x80},
		"overlong header":           {0x80, 0x00, 'c'},
		"absolute unknown header":   {5, 1, 'c'},
		"absolute truncated wall":   {1},
		"absolute zero logical":     {3, 1, 0, 'c'},
		"absolute logical overflow": {3, 1, 0x80, 0x80, 0x80, 0x80, 0x08, 'c'},
		"delta explicit next":       {2, 1, 'c'},
		"delta zero logical":        {2 | 4, 0, 'c'},
		"delta missing logical":     {2 | 4},
		"ten-byte varint overflow":  {0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02, 'c'},
	} {
		if _, _, err := SplitEntryData(data); !errors.Is(err, ErrEntryStamp) {
			t.Errorf("%s: SplitEntryData(%x) error = %v", name, data, err)
		}
	}
	if stamp, rest, err := SplitEntryData(nil); err != nil || stamp.Form != EntryStampNone || len(rest) != 0 {
		t.Fatalf("empty entry = %+v %q %v", stamp, rest, err)
	}
	// A stamp with no command is a clock tick.
	if stamp, rest, err := SplitEntryData([]byte{0}); err != nil || stamp.Form != EntryStampDelta ||
		stamp.Logical != 1 || len(rest) != 0 {
		t.Fatalf("clock tick = %+v %q %v", stamp, rest, err)
	}
	if rest, err := SplitEntryCommand(pb.EntryConfChange, command); err != nil || !bytes.Equal(rest, command) {
		t.Fatalf("configuration entry = %q %v", rest, err)
	}
}

func TestEntryStampResolveRejectsOverflow(t *testing.T) {
	for name, tc := range map[string]struct {
		stamp EntryStamp
		base  hlc.Timestamp
	}{
		"wall overflow":    {EntryStamp{Form: EntryStampDelta, Wall: 2}, hlc.Timestamp{WallTime: math.MaxInt64 - 1}},
		"logical overflow": {EntryStamp{Form: EntryStampDelta, Logical: 1}, hlc.Timestamp{Logical: math.MaxInt32}},
		"no stamp":         {EntryStamp{}, hlc.Timestamp{}},
	} {
		if _, err := tc.stamp.Resolve(tc.base); !errors.Is(err, ErrEntryStamp) {
			t.Errorf("%s: Resolve error = %v", name, err)
		}
	}
}

func TestNextCommitClockRule(t *testing.T) {
	prev := hlc.Timestamp{WallTime: 100, Logical: 2}
	for name, tc := range map[string]struct {
		stamp   hlc.Timestamp
		stamped bool
		want    hlc.Timestamp
	}{
		"unstamped entry ticks logical": {hlc.Timestamp{}, false, hlc.Timestamp{WallTime: 100, Logical: 3}},
		"stamp above clock wins":        {hlc.Timestamp{WallTime: 200}, true, hlc.Timestamp{WallTime: 200}},
		"stale stamp cannot regress":    {hlc.Timestamp{WallTime: 50, Logical: 9}, true, hlc.Timestamp{WallTime: 100, Logical: 3}},
		"equal stamp still advances":    {prev, true, hlc.Timestamp{WallTime: 100, Logical: 3}},
	} {
		got, ok := NextCommitClock(prev, tc.stamp, tc.stamped)
		if !ok || got != tc.want || !prev.Less(got) {
			t.Errorf("%s: NextCommitClock = %s %t, want %s", name, got, ok, tc.want)
		}
	}
	overflow := hlc.Timestamp{WallTime: 7, Logical: math.MaxInt32}
	if got, ok := NextCommitClock(overflow, hlc.Timestamp{}, false); !ok || got != (hlc.Timestamp{WallTime: 8}) {
		t.Fatalf("logical overflow = %s %t, want wall+1", got, ok)
	}
	saturated := hlc.Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}
	if _, ok := NextCommitClock(saturated, saturated, true); ok {
		t.Fatal("saturated commit clock advanced")
	}
}

func FuzzSplitEntryData(f *testing.F) {
	for _, seed := range [][]byte{{0, 'c'}, {1, 0x80, 0x01, 'c'}, {3, 5, 7, 'c'}, {6, 9, 'c'}, {0x80, 0x01, 'c'}} {
		f.Add(seed, int64(1_000), int32(2))
	}
	f.Fuzz(func(t *testing.T, data []byte, baseWall int64, baseLogical int32) {
		stamp, command, err := SplitEntryData(data)
		if err != nil {
			return
		}
		if len(data) == 0 {
			if stamp.Form != EntryStampNone {
				t.Fatalf("empty entry carried stamp %+v", stamp)
			}
			return
		}
		// Every accepted entry has exactly one encoding: re-encoding the
		// decoded stamp reproduces the input byte for byte.
		reencoded := append(AppendEntryStamp(nil, stamp), command...)
		if !bytes.Equal(reencoded, data) || EntryStampSize(stamp) != len(data)-len(command) ||
			EntryStampSize(stamp) > MaxEntryStampBytes {
			t.Fatalf("re-encode %x != %x", reencoded, data)
		}
		base := hlc.Timestamp{WallTime: baseWall, Logical: baseLogical}
		if resolved, err := stamp.Resolve(base); err == nil && stamp.Form == EntryStampDelta &&
			base.Logical >= 0 && !base.Less(resolved) {
			t.Fatalf("delta %+v over %s resolved to %s, not above its base", stamp, base, resolved)
		}
	})
}

func FuzzEntryStampEncodeResolve(f *testing.F) {
	f.Add(int64(1_798_000_000_000_000_000), int32(3), int64(1_798_000_000_000_010_000), int32(0), true)
	f.Add(int64(5), int32(math.MaxInt32), int64(6), int32(0), true)
	f.Add(int64(math.MinInt64), int32(0), int64(math.MaxInt64), int32(math.MaxInt32), true)
	f.Fuzz(func(t *testing.T, baseWall int64, baseLogical int32, wall int64, logical int32, deltaValid bool) {
		if baseLogical < 0 || logical < 0 {
			return
		}
		base := hlc.Timestamp{WallTime: baseWall, Logical: baseLogical}
		stamp := hlc.Timestamp{WallTime: wall, Logical: logical}
		encoded := EncodeEntryStamp(stamp, base, deltaValid)
		framed := append(AppendEntryStamp(nil, encoded), 'c')
		decoded, command, err := SplitEntryData(framed)
		if err != nil || decoded != encoded || !bytes.Equal(command, []byte{'c'}) {
			t.Fatalf("split %x = %+v %q %v, want %+v", framed, decoded, command, err, encoded)
		}
		resolved, err := decoded.Resolve(base)
		if err != nil || resolved != stamp {
			t.Fatalf("resolve %+v over %s = %s %v, want %s", decoded, base, resolved, err, stamp)
		}
	})
}

// steppedPhysical returns a physical clock that advances by step per reading
// and records each reading, so a test knows every stamp the leader assigned.
func steppedPhysical(start, step int64, readings *[]int64) hlc.PhysicalClock {
	now := start
	return func() int64 {
		now += step
		*readings = append(*readings, now)
		return now
	}
}

func TestLeaderStampsDecodeExactlyToAssignedStamps(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1})
	var readings []int64
	node.BindEntryClock(hlc.NewClock(steppedPhysical(1_798_000_000_000_000_000, 7_500, &readings), 0))
	driveCampaign(t, node)
	readings = readings[:0]
	for round := range 4 {
		if err := node.Propose([]byte{'s', byte(round)}); err != nil {
			t.Fatal(err)
		}
		if err := node.ProposeBatch([][]byte{{'b', byte(round)}, nil, {'c', byte(round)}}); err != nil {
			t.Fatal(err)
		}
		if err := node.Propose(nil); err != nil {
			t.Fatal(err)
		}
		if round%2 == 1 {
			driveAllReady(t, node)
		}
	}
	driveAllReady(t, node)
	if len(machine.stamps) != len(readings) || len(readings) != 12 {
		t.Fatalf("applied %d stamps for %d leader readings", len(machine.stamps), len(readings))
	}
	for index, applied := range machine.stamps {
		want := hlc.Timestamp{WallTime: readings[index]}
		if applied.stamp != want || applied.form != EntryStampDelta {
			t.Fatalf("entry %d resolved %s form %d, want delta %s", applied.index, applied.stamp, applied.form, want)
		}
	}
	for index := 1; index < len(machine.clocks); index++ {
		if !machine.clocks[index-1].Less(machine.clocks[index]) {
			t.Fatalf("commit clock %s did not advance past %s", machine.clocks[index], machine.clocks[index-1])
		}
	}
	if node.CommitClock() != machine.pub.CommitClock {
		t.Fatalf("node commit clock %s, machine %s", node.CommitClock(), machine.pub.CommitClock)
	}
}

func TestLeaderEmptyFirstAppendKeepsStampsExact(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1})
	// A stalled physical clock makes every stamp a logical tick, so a wrong
	// delta base shows up as a wrong logical component.
	clock := hlc.NewClock(func() int64 { return 1_000_000_000 }, 0)
	node.BindEntryClock(clock)
	start := hlc.Timestamp{WallTime: 1_000_000_000, Logical: 5}
	machine.pub.CommitClock, node.published.CommitClock = start, start
	driveCampaign(t, node)
	// The term's first append is unstamped and still unapplied when the
	// commands are stamped, so they cannot encode against the published clock.
	if err := node.Propose(nil); err != nil {
		t.Fatal(err)
	}
	var assigned []hlc.Timestamp
	for _, command := range []string{"after-empty-1", "after-empty-2"} {
		if err := node.Propose([]byte(command)); err != nil {
			t.Fatal(err)
		}
		assigned = append(assigned, clock.Peek())
	}
	driveAllReady(t, node)
	if len(machine.stamps) != len(assigned) {
		t.Fatalf("applied %d stamps for %d proposals", len(machine.stamps), len(assigned))
	}
	for index, applied := range machine.stamps {
		if applied.stamp != assigned[index] {
			t.Fatalf("entry %d resolved %s, want %s", applied.index, applied.stamp, assigned[index])
		}
	}
}

// TestWrongProjectionStillYieldsOneDeterministicClock pins the safety argument:
// the projection only chooses an encoding. If it is wrong, the stamp decodes
// to a different value than the leader assigned, but every replica decodes
// the same bytes against the same replicated clock, so all replicas publish
// the identical, strictly increasing commit clock at every index.
func TestWrongProjectionStillYieldsOneDeterministicClock(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1})
	clock := hlc.NewClock(func() int64 { return 5_000_000 }, 0)
	node.BindEntryClock(clock)
	driveCampaign(t, node)
	// Corrupt the projection as an uncounted append would: it now believes
	// the log ends at a clock far from the replicated one.
	node.stampPrepare()
	node.stamps.valid = true
	node.stamps.clock = hlc.Timestamp{WallTime: 4_000_000, Logical: 9}
	var assigned []hlc.Timestamp
	for _, command := range []string{"one", "two", "three"} {
		if err := node.Propose([]byte(command)); err != nil {
			t.Fatal(err)
		}
		assigned = append(assigned, clock.Peek())
	}
	if captured, err := node.CaptureReady(); err != nil || !captured {
		t.Fatalf("CaptureReady = %t %v", captured, err)
	}
	entries := make([]*pb.Entry, 0, len(node.ready.Entries))
	for _, entry := range node.ready.Entries {
		if entry.GetType() == pb.EntryNormal && len(entry.GetData()) != 0 {
			entries = append(entries, entry)
		}
	}
	if len(entries) != len(assigned) {
		t.Fatalf("appended %d stamped entries, want %d", len(entries), len(assigned))
	}
	replicate := func(base hlc.Timestamp) []hlc.Timestamp {
		replica := &fakeStateMachine{pub: Publication{CommitClock: base}}
		for _, entry := range entries {
			stamp, _, err := SplitEntryData(entry.GetData())
			if err != nil {
				t.Fatal(err)
			}
			if err := replica.advanceClock(ApplyMeta{Index: entry.GetIndex(), Term: entry.GetTerm(), Stamp: stamp}); err != nil {
				t.Fatal(err)
			}
		}
		return replica.clocks
	}
	base := machine.pub.CommitClock
	first, second := replicate(base), replicate(base)
	diverged := false
	for index := range first {
		if first[index] != second[index] {
			t.Fatalf("replicas disagree at entry %d: %s vs %s", index, first[index], second[index])
		}
		previous := base
		if index > 0 {
			previous = first[index-1]
		}
		if !previous.Less(first[index]) {
			t.Fatalf("clock %s did not advance past %s", first[index], previous)
		}
		if first[index] != assigned[index] {
			diverged = true
		}
	}
	if !diverged {
		t.Fatal("the corrupted projection did not change any decoded stamp")
	}
}

func TestLeaderStampsAreAbsoluteUntilItsTermIsApplied(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1, 2})
	var readings []int64
	node.BindEntryClock(hlc.NewClock(steppedPhysical(1_000_000, 10, &readings), 0))
	driveCampaignWithPeer(t, node, 2)
	// The peer has not acknowledged the term's empty entry, so the leader
	// cannot know the commit clock its next append decodes against.
	if err := node.Propose([]byte("early")); err != nil {
		t.Fatal(err)
	}
	if captured, err := node.CaptureReady(); err != nil || !captured {
		t.Fatalf("CaptureReady = %t %v", captured, err)
	}
	stamp, _, err := SplitEntryData(node.ready.Entries[len(node.ready.Entries)-1].GetData())
	if err != nil || stamp.Form != EntryStampAbsolute {
		t.Fatalf("early stamp = %+v %v, want absolute", stamp, err)
	}
	if len(machine.stamps) != 0 {
		t.Fatalf("uncommitted entry applied: %+v", machine.stamps)
	}
}

func TestLeaderStampExceedsAheadCommitClock(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1})
	// The physical clock sits far behind a commit clock from an earlier term.
	var readings []int64
	node.BindEntryClock(hlc.NewClock(steppedPhysical(10, 1, &readings), 0))
	ahead := hlc.Timestamp{WallTime: 9_000_000_000, Logical: 4}
	machine.pub.CommitClock = ahead
	node.published.CommitClock = ahead
	driveCampaign(t, node)
	if err := node.Propose([]byte("behind")); err != nil {
		t.Fatal(err)
	}
	driveAllReady(t, node)
	last := machine.stamps[len(machine.stamps)-1].stamp
	if !ahead.Less(last) || machine.pub.CommitClock != last {
		t.Fatalf("stamp %s / clock %s not above earlier clock %s", last, machine.pub.CommitClock, ahead)
	}
}

func TestEntryStampingAndDecodingAllocateNothing(t *testing.T) {
	if size := unsafe.Sizeof(EntryStamp{}); size != 16 {
		t.Fatalf("EntryStamp is %d bytes, want 16 so ApplyMeta copies stay small", size)
	}
	node, _, _ := newTestNode(t, 1, []uint64{1})
	driveCampaign(t, node)
	buffer := make([]byte, 0, MaxEntryStampBytes+8)
	command := []byte("command")
	var framed []byte
	if allocs := testing.AllocsPerRun(1000, func() {
		_, encoded := node.stampNext()
		framed = append(AppendEntryStamp(buffer[:0], encoded), command...)
	}); allocs != 0 {
		t.Fatalf("stamping allocated %.1f times", allocs)
	}
	base := node.published.CommitClock
	if allocs := testing.AllocsPerRun(1000, func() {
		stamp, _, err := SplitEntryData(framed)
		if err != nil {
			t.Fatal(err)
		}
		resolved, err := stamp.Resolve(base)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = NextCommitClock(base, resolved, true)
	}); allocs != 0 {
		t.Fatalf("decoding allocated %.1f times", allocs)
	}
}

// TestAbsorbedCommitFloorKeepsLaterStampsExact covers a transaction commit
// whose commit timestamp is an hour ahead of the leader's clock. The leader
// absorbs it before stamping the commit entry, so the entry's stamp is at
// least the timestamp, apply's raise to it changes nothing, and a write
// appended right behind the still-unapplied commit decodes to its assigned
// stamp.
func TestAbsorbedCommitFloorKeepsLaterStampsExact(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1})
	clock := hlc.NewClock(func() int64 { return 1_000_000_000 }, 0)
	node.BindEntryClock(clock)
	driveCampaign(t, node)
	driveAllReady(t, node)
	floor := hlc.Timestamp{WallTime: 1_000_000_000 + 3_600_000_000_000, Logical: 4}
	machine.commitFloors = map[string]hlc.Timestamp{"commit": floor}
	node.AbsorbStampFloor(floor)
	var assigned []hlc.Timestamp
	for _, command := range []string{"commit", "after-commit-1", "after-commit-2"} {
		if err := node.Propose([]byte(command)); err != nil {
			t.Fatal(err)
		}
		assigned = append(assigned, clock.Peek())
	}
	driveAllReady(t, node)
	if len(machine.stamps) != len(assigned) {
		t.Fatalf("applied %d stamps for %d proposals", len(machine.stamps), len(assigned))
	}
	if !floor.Less(assigned[0]) {
		t.Fatalf("commit stamp %s not above its commit timestamp %s", assigned[0], floor)
	}
	for index, applied := range machine.stamps {
		if applied.stamp != assigned[index] || applied.form != EntryStampDelta && index > 0 {
			t.Fatalf("entry %d resolved %s form %d, want %s", applied.index, applied.stamp, applied.form, assigned[index])
		}
	}
	if node.CommitClock() != machine.pub.CommitClock || machine.pub.CommitClock != assigned[2] {
		t.Fatalf("node clock %s, machine %s, last stamp %s", node.CommitClock(), machine.pub.CommitClock, assigned[2])
	}
}

// TestClockTickAdvancesTheCommitClockToItsStamp proposes clock ticks between
// commands on a leader whose physical clock jumps ahead. Each tick applies as
// a command-free entry that carries the leader's stamp, so the commit clock
// lands exactly on it and later stamps stay exact.
func TestClockTickAdvancesTheCommitClockToItsStamp(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1})
	var readings []int64
	node.BindEntryClock(hlc.NewClock(steppedPhysical(1_798_000_000_000_000_000, 1_000_000_000, &readings), 0))
	driveCampaign(t, node)
	driveAllReady(t, node)
	readings = readings[:0]
	firstTick, err := node.ProposeClockTick()
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Propose([]byte("between")); err != nil {
		t.Fatal(err)
	}
	secondTick, err := node.ProposeClockTick()
	if err != nil {
		t.Fatal(err)
	}
	driveAllReady(t, node)
	if len(machine.stamps) != 3 || len(readings) != 3 {
		t.Fatalf("applied %d stamps for %d leader readings", len(machine.stamps), len(readings))
	}
	if machine.stamps[0].stamp != firstTick || machine.stamps[2].stamp != secondTick ||
		firstTick != (hlc.Timestamp{WallTime: readings[0]}) || secondTick != (hlc.Timestamp{WallTime: readings[2]}) {
		t.Fatalf("ticks %s %s applied as %+v", firstTick, secondTick, machine.stamps)
	}
	last := machine.calls[len(machine.calls)-1]
	if len(last.data) != 0 || last.meta.Stamp.Form == EntryStampNone {
		t.Fatalf("tick applied with command %q stamp %+v", last.data, last.meta.Stamp)
	}
	if node.CommitClock() != secondTick || machine.pub.CommitClock != secondTick {
		t.Fatalf("commit clock node=%s machine=%s, want the second tick %s",
			node.CommitClock(), machine.pub.CommitClock, secondTick)
	}
}

// TestStampEstimateBoundsTheNextStampWithoutIssuingOne reads the estimate a
// leader's admission uses: it issues no stamp, it is above the commit clock,
// and the stamp the next append receives is never below it, with the
// physical clock behind or ahead of the commit clock.
func TestStampEstimateBoundsTheNextStampWithoutIssuingOne(t *testing.T) {
	node, _, machine := newTestNode(t, 1, []uint64{1})
	var readings []int64
	node.BindEntryClock(hlc.NewClock(steppedPhysical(10, 1, &readings), 0))
	ahead := hlc.Timestamp{WallTime: 9_000_000_000, Logical: 4}
	machine.pub.CommitClock = ahead
	node.published.CommitClock = ahead
	driveCampaign(t, node)
	driveAllReady(t, node)
	for _, data := range []string{"behind", "again"} {
		estimate := node.StampEstimate()
		if again := node.StampEstimate(); again != estimate || !node.CommitClock().Less(estimate) {
			t.Fatalf("estimate %s then %s over commit clock %s", estimate, again, node.CommitClock())
		}
		if err := node.Propose([]byte(data)); err != nil {
			t.Fatal(err)
		}
		driveAllReady(t, node)
		if stamp := machine.stamps[len(machine.stamps)-1].stamp; stamp.Less(estimate) {
			t.Fatalf("stamp %s below the estimate %s", stamp, estimate)
		}
	}
	node.BindEntryClock(hlc.NewClock(steppedPhysical(20_000_000_000, 1, &readings), 0))
	estimate := node.StampEstimate()
	if err := node.Propose([]byte("physical ahead")); err != nil {
		t.Fatal(err)
	}
	driveAllReady(t, node)
	if stamp := machine.stamps[len(machine.stamps)-1].stamp; estimate.WallTime <= 20_000_000_000 || stamp.Less(estimate) {
		t.Fatalf("estimate %s, stamp %s with the physical clock ahead", estimate, stamp)
	}
}
