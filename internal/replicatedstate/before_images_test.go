package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func beforeImageTS(wall int64) hlc.Timestamp { return hlc.Timestamp{WallTime: wall} }

// appendForTest appends one record as one armed apply.
func (w *beforeImageWindow) appendForTest(
	ts hlc.Timestamp, applied uint64, relation replication.RelationID, key, before []byte, found bool,
) bool {
	stamp := w.pool.stamp.Add(1)
	w.segments.mu.Lock()
	defer w.segments.mu.Unlock()
	defer w.segments.noteHeadLocked()
	return w.appendLocked(stamp, ts, applied, relation, key, before, found)
}

func (w *beforeImageWindow) segmentCount() int {
	w.segments.mu.Lock()
	defer w.segments.mu.Unlock()
	return len(w.segments.list)
}

// TestBeforeImagePoolReclaimsTheOldestSegmentAnywhere has a hot window and
// another window share a full pool:
//   - while the other window's segment is younger than the hot window's
//     oldest, the hot window evicts its own segments (fairness);
//   - once the other window has gone idle long enough that its segment is
//     the least recently written in the pool, the hot window reclaims it,
//     and the other window's floor rises to that segment's largest version;
//   - a reader pinning the reclaimed segment keeps reading it until unpin,
//     and the segment then returns to the pool.
func TestBeforeImagePoolReclaimsTheOldestSegmentAnywhere(t *testing.T) {
	// A 42-byte record: three fill a 128-byte segment; the pool has four.
	pool := newBeforeImagePool(4*(128+4*beforeImageIndexCapacity(128)), 128)
	hot := newBeforeImageWindow(pool, beforeImageTS(1))
	other := newBeforeImageWindow(pool, beforeImageTS(1))
	wall := int64(10)
	appendTo := func(window *beforeImageWindow, key byte) {
		t.Helper()
		wall++
		if !window.appendForTest(beforeImageTS(wall), uint64(wall), 1, []byte{key}, []byte("0123456789"), true) {
			t.Fatal("append refused")
		}
	}
	for range 9 {
		appendTo(hot, 'h')
	}
	for range 3 {
		appendTo(other, 'o')
	}
	otherMax := wall
	if hot.segmentCount() != 3 || other.segmentCount() != 1 || pool.created != 4 {
		t.Fatalf("hot %d, other %d segments, pool created %d", hot.segmentCount(), other.segmentCount(), pool.created)
	}
	pinned := other.segments.list[0]
	pinned.state.Add(1)
	view := beforeImageView{segment: pinned, data: pinned.data[:len(pinned.data):len(pinned.data)]}
	// Fairness: the hot window's own three segments are all older than the
	// other window's, so it recycles them first.
	for range 9 {
		appendTo(hot, 'h')
		if other.segmentCount() != 1 || other.floor() != beforeImageTS(1) {
			t.Fatalf("a hot window evicted a younger segment of another window: floor %s", other.floor())
		}
	}
	// Every hot segment is now younger than the idle window's.
	appendTo(hot, 'h')
	appendTo(hot, 'h')
	appendTo(hot, 'h')
	if other.segmentCount() != 0 || other.floor() != beforeImageTS(otherMax) {
		t.Fatalf("idle window kept %d segments, floor %s; want 0 and %d",
			other.segmentCount(), other.floor(), otherMax)
	}
	if record, found := view.firstAbove(1, []byte{'o'}, beforeImageTS(5)); !found || string(record.before) != "0123456789" {
		t.Fatalf("pinned reader lost the reclaimed segment: %v %q", found, record.before)
	}
	free := len(pool.free)
	pinned.unpin()
	if len(pool.free) != free+1 {
		t.Fatalf("unpinned reclaimed segment did not return: free %d -> %d", free, len(pool.free))
	}
	other.segments.close()
	hot.segments.close()
	if len(pool.holders) != 0 || len(pool.free) != pool.created {
		t.Fatalf("closed windows left %d holders, %d of %d segments free", len(pool.holders), len(pool.free), pool.created)
	}
}

func windowLookup(t *testing.T, window *beforeImageWindow, relation replication.RelationID, key string, at hlc.Timestamp) (string, bool, bool) {
	t.Helper()
	for _, segment := range window.segments.list {
		view := beforeImageView{segment: segment, data: segment.data, sealed: segment.sealed}
		if record, found := view.firstAbove(relation, []byte(key), at); found {
			return string(record.before), record.found, true
		}
	}
	return "", false, false
}

// TestBeforeImageWindowUndoesInApplyOrderAcrossSegments checks the lookup
// rule on a window of several sealed segments and a tail: the first record
// of a key in apply order whose version timestamp is above T, even when a
// later record carries a lower timestamp, and per relation.
func TestBeforeImageWindowUndoesInApplyOrderAcrossSegments(t *testing.T) {
	pool := newBeforeImagePool(8*(256+4*beforeImageIndexCapacity(256)), 256)
	window := newBeforeImageWindow(pool, beforeImageTS(1))
	appendOK := func(ts int64, relation replication.RelationID, key, before string, found bool) {
		t.Helper()
		if !window.appendForTest(beforeImageTS(ts), uint64(ts), relation, []byte(key), []byte(before), found) {
			t.Fatalf("append %s@%d refused", key, ts)
		}
	}
	appendOK(10, 1, "k", "", false)
	for i := int64(0); i < 20; i++ {
		appendOK(20+i, 1, fmt.Sprintf("filler-%02d", i), "x", true)
	}
	appendOK(50, 1, "k", "v10", true)
	appendOK(50, 2, "k", "index-before", true)
	// A release published at 45 after the write at 50: it is a later record
	// with a lower timestamp, on another key.
	appendOK(45, 1, "late", "", false)
	appendOK(60, 1, "k", "v50", true)
	if len(window.segments.list) < 3 {
		t.Fatalf("segments = %d, want sealed segments and a tail", len(window.segments.list))
	}
	for _, test := range []struct {
		at       int64
		relation replication.RelationID
		key      string
		before   string
		found    bool
		hit      bool
	}{
		{9, 1, "k", "", false, true},
		{10, 1, "k", "v10", true, true},
		{49, 1, "k", "v10", true, true},
		{50, 1, "k", "v50", true, true},
		{60, 1, "k", "", false, false},
		{49, 2, "k", "index-before", true, true},
		{50, 2, "k", "", false, false},
		{44, 1, "late", "", false, true},
		{45, 1, "late", "", false, false},
	} {
		before, found, hit := windowLookup(t, window, test.relation, test.key, beforeImageTS(test.at))
		if hit != test.hit || found != test.found || before != test.before {
			t.Fatalf("relation %d %s at %d = %q found=%v hit=%v", test.relation, test.key, test.at, before, found, hit)
		}
	}
}

// TestBeforeImageWindowFloorIsTheLargestEvictedTimestamp fills a pool of
// two segments: the group gives up its own oldest segment instead of
// growing, and the floor becomes the largest version timestamp it held, not
// its last record's.
func TestBeforeImageWindowFloorIsTheLargestEvictedTimestamp(t *testing.T) {
	// A 42-byte record: three fill a 128-byte segment.
	pool := newBeforeImagePool(2*(128+4*beforeImageIndexCapacity(128)), 128)
	window := newBeforeImageWindow(pool, beforeImageTS(1))
	for i, ts := range []int64{90, 40, 50, 100, 101, 102} {
		if !window.appendForTest(beforeImageTS(ts), uint64(i+1), 1, []byte{'a' + byte(i)}, []byte("0123456789"), true) {
			t.Fatal("append refused")
		}
	}
	if len(window.segments.list) != 2 || window.floor() != beforeImageTS(1) {
		t.Fatalf("segments = %d floor = %s before eviction", len(window.segments.list), window.floor())
	}
	if !window.appendForTest(beforeImageTS(103), 7, 1, []byte("g"), []byte("0123456789"), true) {
		t.Fatal("append refused")
	}
	if len(window.segments.list) != 2 || window.floor() != beforeImageTS(90) {
		t.Fatalf("floor = %s, want 90, the evicted segment's largest timestamp", window.floor())
	}
	if pool.created != 2 {
		t.Fatalf("pool created %d segments, budget is 2", pool.created)
	}
}

// TestBeforeImageWindowPinnedSegmentReturnsOnUnpin checks that eviction
// never waits for a reader: an evicted pinned segment leaves the window at
// once and reaches the pool only when its last reader unpins it.
func TestBeforeImageWindowPinnedSegmentReturnsOnUnpin(t *testing.T) {
	pool := newBeforeImagePool(1*(128+4*beforeImageIndexCapacity(128)), 128)
	window := newBeforeImageWindow(pool, beforeImageTS(1))
	if !window.appendForTest(beforeImageTS(10), 1, 1, []byte("a"), []byte("0123456789"), true) {
		t.Fatal("append refused")
	}
	pinned := window.segments.list[0]
	pinned.state.Add(1)
	view := beforeImageView{segment: pinned, data: pinned.data[:len(pinned.data):len(pinned.data)]}
	for i := 0; ; i++ {
		ok := window.appendForTest(beforeImageTS(20+int64(i)), uint64(2+i), 1, []byte("b"), []byte("0123456789"), true)
		if !ok {
			break
		}
		if i > 100 {
			t.Fatal("a pinned single-segment pool kept accepting")
		}
	}
	// The pool is empty because the only segment is pinned: recording
	// failed, which the apply path turns into a reset at its commit clock.
	window.reset(beforeImageTS(1000))
	if len(window.segments.list) != 0 || window.floor() != beforeImageTS(1000) || len(pool.free) != 0 {
		t.Fatalf("reset with a pinned segment: segments=%d floor=%s free=%d",
			len(window.segments.list), window.floor(), len(pool.free))
	}
	if before, found, hit := (func() (string, bool, bool) {
		record, hit := view.firstAbove(1, []byte("a"), beforeImageTS(5))
		return string(record.before), record.found, hit
	})(); !hit || !found || before != "0123456789" {
		t.Fatalf("pinned reader lost its records: %q %v %v", before, found, hit)
	}
	pinned.unpin()
	if len(pool.free) != 1 {
		t.Fatalf("unpinned segment did not return to the pool: free=%d", len(pool.free))
	}
}

func TestBeforeImageWindowOversizedRecordResetsTheFloor(t *testing.T) {
	pool := newBeforeImagePool(2*(128+4*beforeImageIndexCapacity(128)), 128)
	window := newBeforeImageWindow(pool, beforeImageTS(1))
	changes := []finalMutation{
		{key: []byte("small"), before: []byte("x"), flags: finalMutationBeforeFound},
		{key: []byte("large"), before: bytes.Repeat([]byte("y"), 200), flags: finalMutationBeforeFound},
	}
	relations := []relationTable{{id: 1}}
	window.recordChanges(relations, changes, []plannedRelationChanges{{ordinal: 0, start: 0, end: 2}},
		beforeImageTS(30), beforeImageTS(31), 7)
	if window.floor() != beforeImageTS(31) || window.recordCount() != 0 {
		t.Fatalf("oversized row: floor=%s records=%d", window.floor(), window.recordCount())
	}
}

// TestBeforeImageWindowWarmAppendDoesNotAllocate is the zero-allocation
// gate of the armed apply path's recording step.
func TestBeforeImageWindowWarmAppendDoesNotAllocate(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector instruments allocations")
	}
	pool := newBeforeImagePool(4*(4096+4*beforeImageIndexCapacity(4096)), 4096)
	window := newBeforeImageWindow(pool, beforeImageTS(1))
	before := bytes.Repeat([]byte("v"), 256)
	key := []byte("warm-key")
	wall := int64(10)
	appendOne := func() {
		wall++
		if !window.appendForTest(beforeImageTS(wall), uint64(wall), 1, key, before, true) {
			t.Fatal("append refused")
		}
	}
	for range 200 {
		appendOne()
	}
	if allocs := testing.AllocsPerRun(1000, appendOne); allocs != 0 {
		t.Fatalf("warm append allocates %.1f times", allocs)
	}
	staging := &window.staging
	plan := commandPlan{
		changes:   []finalMutation{{key: key, flags: finalMutationDescribed | finalMutationBeforeFound}},
		relations: []plannedRelationChanges{{ordinal: 0, start: 0, end: 1}},
	}
	relations := []relationTable{{id: 1}}
	stageOne := func() {
		wall++
		staging.stage(0, before)
		if err := staging.accept(relations, &plan, beforeImageTS(wall), uint64(wall)); err != nil {
			t.Fatal(err)
		}
		window.commitStaged(beforeImageTS(wall))
	}
	for range 200 {
		stageOne()
	}
	if allocs := testing.AllocsPerRun(1000, stageOne); allocs != 0 {
		t.Fatalf("warm staged commit allocates %.1f times", allocs)
	}
}

// asOfReadValue reads key of the base relation at T.
func asOfReadValue(t *testing.T, machine *Machine, T hlc.Timestamp, key string) (string, bool, error) {
	t.Helper()
	var cut AsOfReadCut
	if err := machine.DataReadCutAsOfInto(nil, T, machine.Applied(), &cut); err != nil {
		return "", false, err
	}
	defer func() {
		if err := cut.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	value, found, err := cut.AppendRaw(1, []byte(key), nil)
	return string(value), found, err
}

func wantAsOfRefusal(t *testing.T, err error, floor hlc.Timestamp) {
	t.Helper()
	var refusal *AsOfHistoryUnavailableError
	if !errors.As(err, &refusal) || !errors.Is(err, ErrAsOfHistoryUnavailable) || refusal.Floor != floor {
		t.Fatalf("read below the floor = %v, want history-unavailable with floor %s", err, floor)
	}
}

// TestAsOfWindowArmsServesDisarmsAndRearms follows one group's window
// through its life, with the clock injected through entry stamps:
//   - the first as-of read arms it at the commit clock and is refused below;
//   - armed, it answers below the newest write;
//   - an as-of-free MaxAsOfAge of applies disarms it and returns its
//     segments, after which applies record nothing;
//   - the next read re-arms it at the new commit clock.
func TestAsOfWindowArmsServesDisarmsAndRearms(t *testing.T) {
	d := newAsOfDriver(t, 2)
	pool := testBeforeImagePool()
	d.fixture.machine.options.beforeImagePool = pool
	machine := d.fixture.machine
	d.put("asof-0")
	beforeArm := machine.CommitClock()
	if _, armed := machine.AsOfFloor(); armed {
		t.Fatal("a fresh machine is armed")
	}
	_, _, err := asOfReadValue(t, machine, beforeArm.Prev(), "asof-0")
	wantAsOfRefusal(t, err, beforeArm)
	floor, armed := machine.AsOfFloor()
	if !armed || floor != beforeArm {
		t.Fatalf("first read armed = %v at %s, want %s", armed, floor, beforeArm)
	}
	d.put("asof-0")
	if value, found, err := asOfReadValue(t, machine, beforeArm, "asof-0"); err != nil || !found ||
		value != `{"email":"asof-0","v":1}` {
		t.Fatalf("armed read = %q %v %v", value, found, err)
	}
	if machine.beforeImages.recordCount() == 0 {
		t.Fatal("armed apply recorded nothing")
	}
	// Idleness counts on the commit clock from the first apply after the
	// last read. Applies continue; nobody reads as of for MaxAsOfAge.
	d.put("asof-1")
	d.tick(int64(MaxAsOfAge) / 2)
	d.put("asof-1")
	if _, armed := machine.AsOfFloor(); !armed {
		t.Fatal("disarmed before MaxAsOfAge")
	}
	d.tick(int64(MaxAsOfAge)/2 + 1)
	d.put("asof-1")
	if _, armed := machine.AsOfFloor(); armed {
		t.Fatal("still armed after an as-of-free MaxAsOfAge")
	}
	if pool.created != len(pool.free) {
		t.Fatalf("disarm kept %d of %d segments", pool.created-len(pool.free), pool.created)
	}
	d.put("asof-0")
	rearm := machine.CommitClock()
	_, _, err = asOfReadValue(t, machine, beforeArm, "asof-0")
	wantAsOfRefusal(t, err, rearm)
	d.put("asof-0")
	if value, found, err := asOfReadValue(t, machine, rearm, "asof-0"); err != nil || !found ||
		value != `{"email":"asof-0","v":3}` {
		t.Fatalf("re-armed read = %q %v %v", value, found, err)
	}
}

// TestAsOfFloorResetsAtRestartSnapshotInstallAndTransitions checks every
// place the window loses its history: a reopen starts a new machine with no
// window, a snapshot install and an ownership or schema transition reset the
// floor to the commit clock. Each yields the typed refusal below the new
// floor and never a row of the wrong time.
func TestAsOfFloorResetsAtRestartSnapshotInstallAndTransitions(t *testing.T) {
	setup := func(t *testing.T) (*asOfDriver, hlc.Timestamp) {
		d := newAsOfDriver(t, 1)
		if _, err := d.fixture.machine.ArmAsOf(); err != nil {
			t.Fatal(err)
		}
		d.put("asof-0")
		early := d.fixture.machine.CommitClock()
		d.put("asof-0")
		if value, _, err := asOfReadValue(t, d.fixture.machine, early, "asof-0"); err != nil ||
			value != `{"email":"asof-0","v":1}` {
			t.Fatalf("armed read = %q %v", value, err)
		}
		return d, early
	}
	t.Run("restart", func(t *testing.T) {
		d, early := setup(t)
		reopened := reopenRelationBundleFixture(t, d.fixture)
		_, _, err := asOfReadValue(t, reopened, early, "asof-0")
		wantAsOfRefusal(t, err, reopened.CommitClock())
	})
	t.Run("snapshot install", func(t *testing.T) {
		d, early := setup(t)
		base, _, err := d.fixture.machine.BuildBundleSnapshotBase()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.fixture.machine.InstallSnapshot(base); err != nil {
			t.Fatal(err)
		}
		_, _, err = asOfReadValue(t, d.fixture.machine, early, "asof-0")
		wantAsOfRefusal(t, err, d.fixture.machine.CommitClock())
		if value, _, err := asOfReadValue(t, d.fixture.machine, d.fixture.machine.CommitClock(), "asof-0"); err != nil ||
			value != `{"email":"asof-0","v":2}` {
			t.Fatalf("read at the new floor = %q %v", value, err)
		}
	})
	t.Run("ownership transition", func(t *testing.T) {
		d, early := setup(t)
		machine := d.fixture.machine
		meta := d.meta()
		meta.Type = pb.EntryConfChange
		if _, err := machine.ApplyConfiguration(meta, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
			t.Fatal(err)
		}
		encoded, err := AppendOwnershipTransition(nil, testOwnershipTransition(d.fixture.binding, meta.Index))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := machine.ApplyNormal(d.meta(), encoded); err != nil || machine.state.LastKind != RecordOwnership {
			t.Fatalf("ownership transition = %v, last kind %d", err, machine.state.LastKind)
		}
		_, _, err = asOfReadValue(t, machine, early, "asof-0")
		wantAsOfRefusal(t, err, machine.CommitClock())
	})
	t.Run("schema transition", func(t *testing.T) {
		d, early := setup(t)
		machine := d.fixture.machine
		transition := testSchemaTransition(d.fixture.binding, machine.manifestDigest, machine.applyContract,
			sha256.Sum256([]byte("target-manifest")), sha256.Sum256([]byte("target-contract")),
			machine.state.ReplicaSetVersion)
		transition.FromPlacementDigest = machine.state.RelationPlacementDigest
		transition.SourceApplied = machine.state.Applied
		encoded, err := AppendSchemaTransition(nil, transition)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := machine.ApplyNormal(d.meta(), encoded); err != nil || machine.state.LastKind != RecordSchema {
			t.Fatalf("schema transition = %v, last kind %d", err, machine.state.LastKind)
		}
		if floor, armed := machine.AsOfFloor(); !armed || floor != machine.CommitClock() {
			t.Fatalf("schema transition left floor %s armed=%v", floor, armed)
		}
		// The machine is fenced until it reopens under the new schema; the
		// read is refused, not answered.
		if _, _, err := asOfReadValue(t, machine, early, "asof-0"); !errors.Is(err, ErrSchemaTransitionPending) {
			t.Fatalf("read after the schema transition = %v", err)
		}
	})
}

// TestAsOfReadUndoBoundIsATypedRefusal checks the per-read undo cap.
func TestAsOfReadUndoBoundIsATypedRefusal(t *testing.T) {
	d := newAsOfDriver(t, 2)
	machine := d.fixture.machine
	armed, err := machine.ArmAsOf()
	if err != nil {
		t.Fatal(err)
	}
	d.put("asof-0")
	d.put("asof-1")
	cut := AsOfReadCut{undoLimit: beforeImageRecordHeader + 8}
	if err := machine.DataReadCutAsOfInto(nil, armed, machine.Applied(), &cut); err != nil {
		t.Fatal(err)
	}
	if _, found, err := cut.AppendRaw(1, []byte("asof-0"), nil); err != nil || found {
		t.Fatalf("first undo = %v %v", found, err)
	}
	var bound *AsOfUndoBoundError
	if _, _, err := cut.AppendRaw(1, []byte("asof-1"), nil); !errors.As(err, &bound) ||
		!errors.Is(err, ErrAsOfUndoBound) || bound.Limit != beforeImageRecordHeader+8 {
		t.Fatalf("read over the undo bound = %v", err)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAsOfReadAboveTheClosureIsRefused keeps a prepared transaction's hold:
// T above the published closure is refused, not answered.
func TestAsOfReadAboveTheClosureIsRefused(t *testing.T) {
	d := newAsOfDriver(t, 1)
	if _, err := d.fixture.machine.ArmAsOf(); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.prepare("asof-0"); !ok {
		t.Fatal("prepare voted no")
	}
	d.tick(1000)
	machine := d.fixture.machine
	if closure := machine.ClosedTimestamp(); !closure.Less(machine.CommitClock()) {
		t.Fatalf("closure %s not held below the clock %s", closure, machine.CommitClock())
	}
	if _, _, err := asOfReadValue(t, machine, machine.CommitClock(), "asof-0"); !errors.Is(err, ErrAsOfNotClosed) {
		t.Fatalf("read above the closure = %v", err)
	}
	if _, found, err := asOfReadValue(t, machine, machine.ClosedTimestamp(), "asof-0"); err != nil || found {
		t.Fatalf("read at the closure with an intent = %v %v", found, err)
	}
}

// TestAsOfRecordsOnlyAfterPersist injects a failed persist on an armed
// group: the entry's before-images must not reach the window, on the
// single-entry and the batch path. The failure poisons the machine, so no
// read can see such records; this checks the window itself.
func TestAsOfRecordsOnlyAfterPersist(t *testing.T) {
	for _, batch := range []bool{false, true} {
		d := newAsOfDriver(t, 1)
		d.batch = batch
		machine := d.fixture.machine
		if _, err := machine.ArmAsOf(); err != nil {
			t.Fatal(err)
		}
		d.put("asof-0")
		records := machine.beforeImages.recordCount()
		meta, encoded := d.encodedPut("asof-0")
		restore := durable.InstallCheckpointGroupDecisionAppendFaultForFacadeTest()
		var err error
		if batch {
			_, _, err = machine.ApplyNormalBatch([]raftmodel.NormalApply{{Meta: meta, Data: encoded}}, make([][32]byte, 1))
		} else {
			_, err = machine.ApplyNormal(meta, encoded)
		}
		restore()
		if err == nil {
			t.Fatalf("batch=%v: persist did not fail", batch)
		}
		if got := machine.beforeImages.recordCount(); got != records {
			t.Fatalf("batch=%v: a failed persist recorded %d before-images", batch, got-records)
		}
	}
}

// TestAsOfArmedApplyAddsNoAllocation compares the allocations of the same
// single-entry and batch applies disarmed and armed.
func TestAsOfArmedApplyAddsNoAllocation(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector randomizes sync.Pool reuse, so allocation counts vary")
	}
	for _, batch := range []bool{false, true} {
		d := newAsOfDriver(t, 4)
		machine := d.fixture.machine
		const runs = 200
		measure := func() float64 {
			for range 50 {
				d.put("asof-0")
			}
			metas := make([]raftmodel.ApplyMeta, runs+1)
			commands := make([][]byte, runs+1)
			for i := range commands {
				metas[i], commands[i] = d.encodedPut(d.keys[i%4])
			}
			entries := make([]raftmodel.NormalApply, 1)
			witnesses := make([][32]byte, 1)
			i := 0
			return testing.AllocsPerRun(runs, func() {
				if batch {
					entries[0] = raftmodel.NormalApply{Meta: metas[i], Data: commands[i]}
					if applied, _, err := machine.ApplyNormalBatch(entries, witnesses); err != nil || applied != 1 {
						t.Fatalf("batch apply = %d, %v", applied, err)
					}
				} else if _, err := machine.ApplyNormal(metas[i], commands[i]); err != nil {
					t.Fatal(err)
				}
				i++
			})
		}
		// Warm once so one-time overlay/leaf initialization does not inflate disarmed.
		_ = measure()
		disarmed := measure()
		if _, err := d.fixture.machine.ArmAsOf(); err != nil {
			t.Fatal(err)
		}
		armed := measure()
		if armed != disarmed {
			t.Fatalf("batch=%v: armed apply allocates %.2f, disarmed %.2f", batch, armed, disarmed)
		}
	}
}

// warmBeforeImagePool creates every segment of pool up front, so a
// benchmark's allocations are those of its steady state.
func warmBeforeImagePool(pool *beforeImagePool) *beforeImagePool {
	segments := make([]*beforeImageSegment, 0, pool.maxSegments)
	for segment := pool.get(); segment != nil; segment = pool.get() {
		segments = append(segments, segment)
	}
	for _, segment := range segments {
		pool.put(segment)
	}
	return pool
}

// armBenchmarkWindow arms machine on a warm pool of four 256 KiB segments.
func armBenchmarkWindow(b *testing.B, machine *Machine) {
	b.Helper()
	machine.options.beforeImagePool = warmBeforeImagePool(newBeforeImagePool(
		4*(beforeImageSegmentBytes+4*beforeImageIndexCapacity(beforeImageSegmentBytes)),
		beforeImageSegmentBytes,
	))
	if _, err := machine.ArmAsOf(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkBeforeImageWindowAppend is the armed apply's cost per changed
// row: one record appended to a warm window that evicts its own oldest
// segment in steady state.
func BenchmarkBeforeImageWindowAppend(b *testing.B) {
	for _, size := range []int{256, 4096} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			pool := warmBeforeImagePool(newBeforeImagePool(
				4*(beforeImageSegmentBytes+4*beforeImageIndexCapacity(beforeImageSegmentBytes)),
				beforeImageSegmentBytes,
			))
			window := newBeforeImageWindow(pool, beforeImageTS(1))
			before := bytes.Repeat([]byte("v"), size)
			key := []byte("benchmark-key-0001")
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !window.appendForTest(beforeImageTS(int64(i)+2), uint64(i), 1, key, before, true) {
					b.Fatal("append refused")
				}
			}
		})
	}
}

// BenchmarkAsOfPointRead is one as-of cut, one point lookup that is undone
// from the window, and the close, over a window of several thousand records.
func BenchmarkAsOfPointRead(b *testing.B) {
	d := newAsOfDriver(b, 16)
	machine := d.fixture.machine
	armed, err := machine.ArmAsOf()
	if err != nil {
		b.Fatal(err)
	}
	for i := range 2000 {
		d.put(d.keys[i%16])
	}
	var cut AsOfReadCut
	key := []byte(d.keys[7])
	read := func() {
		if err := machine.DataReadCutAsOfInto(nil, armed, machine.Applied(), &cut); err != nil {
			b.Fatal(err)
		}
		if _, found, err := cut.AppendRaw(1, key, nil); err != nil || found {
			b.Fatalf("as-of lookup = %v %v", found, err)
		}
		if err := cut.Close(); err != nil {
			b.Fatal(err)
		}
	}
	read()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		read()
	}
}

// TestAsOfIdleGroupCannotStarveAnotherGroup has two groups share a small
// pool. Group A arms, fills the pool and goes idle; group B arms and keeps
// applying. B reclaims A's segments, so B's as-of reads at recent T are
// served; A's floor rises, and A refuses below it; a reader that pinned A's
// history before the reclaim still reads it correctly until it closes.
func TestAsOfIdleGroupCannotStarveAnotherGroup(t *testing.T) {
	pool := newBeforeImagePool(4*(512+4*beforeImageIndexCapacity(512)), 512)
	a, b := newAsOfDriver(t, 2), newAsOfDriver(t, 2)
	a.fixture.machine.options.beforeImagePool = pool
	b.fixture.machine.options.beforeImagePool = pool
	if _, err := a.fixture.machine.ArmAsOf(); err != nil {
		t.Fatal(err)
	}
	a.put("asof-0")
	floorA := a.fixture.machine.CommitClock()
	a.put("asof-0")
	want, found, err := asOfReadValue(t, a.fixture.machine, floorA, "asof-0")
	if err != nil || !found || a.fixture.machine.beforeImages.segmentCount() != 1 {
		t.Fatalf("A at %s = %q %v %v", floorA, want, found, err)
	}
	// The reader pins A's first segment, which a reclaim takes later.
	var pinned AsOfReadCut
	if err := a.fixture.machine.DataReadCutAsOfInto(nil, floorA, a.fixture.machine.Applied(), &pinned); err != nil {
		t.Fatal(err)
	}
	for i := 0; pool.created != pool.maxSegments || len(pool.free) != 0; i++ {
		a.put(a.keys[i%2])
	}
	if got := a.fixture.machine.beforeImages.segmentCount(); got != pool.maxSegments {
		t.Fatalf("group A holds %d of %d segments", got, pool.maxSegments)
	}
	// Group A is idle from here on.
	if _, err := b.fixture.machine.ArmAsOf(); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		b.put(b.keys[i%2])
	}
	recent := b.fixture.machine.CommitClock()
	before, _, err := asOfReadValue(t, b.fixture.machine, recent, "asof-0")
	if err != nil {
		t.Fatalf("B's read at a recent T = %v", err)
	}
	b.put("asof-0")
	b.put("asof-0")
	if value, _, err := asOfReadValue(t, b.fixture.machine, recent, "asof-0"); err != nil || value != before {
		t.Fatalf("B at %s after two more writes = %q %v, want %q", recent, value, err, before)
	}
	if b.fixture.machine.beforeImages.recordCount() == 0 {
		t.Fatal("B recorded nothing: the pool stayed starved")
	}
	newFloorA, armed := a.fixture.machine.AsOfFloor()
	if !armed || !floorA.Less(newFloorA) {
		t.Fatalf("A's floor %s did not rise above %s", newFloorA, floorA)
	}
	_, _, err = asOfReadValue(t, a.fixture.machine, floorA, "asof-0")
	wantAsOfRefusal(t, err, newFloorA)
	if value, found, err := pinned.AppendRaw(1, []byte("asof-0"), nil); err != nil || !found || string(value) != want {
		t.Fatalf("pinned reader of A after the reclaim = %q %v %v, want %q", value, found, err, want)
	}
	free := len(pool.free)
	if err := pinned.Close(); err != nil {
		t.Fatal(err)
	}
	if len(pool.free) <= free {
		t.Fatalf("closing the pinned reader returned nothing to the pool: free %d -> %d", free, len(pool.free))
	}
}

// TestAsOfReadsRaceWithApply runs as-of readers against two groups applying
// concurrently on one small pool, so each group's apply reclaims the other's
// segments while readers pin them. Under the race detector it proves
// readers, apply and cross-group reclaim share no unguarded memory, and
// that a reader's pinned segments survive eviction.
func TestAsOfReadsRaceWithApply(t *testing.T) {
	pool := testBeforeImagePool()
	drivers := []*asOfDriver{newAsOfDriver(t, 4), newAsOfDriver(t, 4)}
	for _, d := range drivers {
		d.fixture.machine.options.beforeImagePool = pool
		if _, err := d.fixture.machine.ArmAsOf(); err != nil {
			t.Fatal(err)
		}
		d.put("asof-0")
	}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for i := range 4 {
		machine := drivers[i%2].fixture.machine
		readers.Add(1)
		go func() {
			defer readers.Done()
			var cut AsOfReadCut
			for {
				select {
				case <-stop:
					return
				default:
				}
				closure := machine.ClosedTimestamp()
				floor, _ := machine.AsOfFloor()
				T := closure
				if floor.Less(closure) {
					T = hlc.Timestamp{WallTime: (floor.WallTime + closure.WallTime) / 2}
					if T.Less(floor) {
						T = floor
					}
				}
				if err := machine.DataReadCutAsOfInto(nil, T, 1, &cut); err != nil {
					if errors.Is(err, ErrAsOfHistoryUnavailable) || errors.Is(err, ErrAsOfNotClosed) {
						continue
					}
					t.Error(err)
					return
				}
				for _, key := range []string{"asof-0", "asof-1", "asof-2", "asof-3"} {
					if _, _, err := cut.AppendRaw(1, []byte(key), nil); err != nil {
						t.Error(err)
					}
				}
				time.Sleep(time.Microsecond)
				if err := cut.Close(); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	var appliers sync.WaitGroup
	for _, d := range drivers {
		appliers.Add(1)
		go func() {
			defer appliers.Done()
			for i := range 200 {
				d.put(d.keys[i%4])
			}
		}()
	}
	appliers.Wait()
	close(stop)
	readers.Wait()
}

const beforeImageFaultNone beforeImageFault = 0

// recordCount is the number of records the window holds.
func (w *beforeImageWindow) recordCount() int {
	w.segments.mu.Lock()
	defer w.segments.mu.Unlock()
	count := 0
	for _, segment := range w.segments.list {
		count += segment.records
	}
	return count
}
