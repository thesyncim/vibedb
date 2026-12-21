package durable

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// The window workload keeps a sliding window of live rows: each replicated
// index appends windowRowsPerUpdate rows, rewrites a few live rows with a
// size drawn from three classes (growing and shrinking leaves), and deletes
// the rows that fell out of the window, emptying whole leaves at its head. It
// is a pure function of the index, so replaying a WAL suffix reproduces the
// exact state.
const (
	windowRowsPerUpdate = 96
	windowRows          = 2400
)

func applyWindowWorkload(t *testing.T, g *CheckpointGroup, sys, user *Table, idx uint64) error {
	t.Helper()
	members := []NamedTable{{Name: "system", Table: sys}, {Name: "user", Table: user}}
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	return g.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
		sb, err := db.TableHandle(sys)
		if err != nil {
			return err
		}
		ub, err := db.TableHandle(user)
		if err != nil {
			return err
		}
		var state [8]byte
		binary.LittleEndian.PutUint64(state[:], idx)
		if err := sb.Put([]byte("state"), state[:]); err != nil {
			return err
		}
		next := int(idx) * windowRowsPerUpdate
		first := max(0, next-windowRows)
		for row := next - windowRowsPerUpdate; row < next; row++ {
			if err := ub.Put(splitWorkloadKey(row), splitWorkloadValue(row, idx)); err != nil {
				return err
			}
		}
		for j := range 6 {
			row := first + int((idx*7919+uint64(j)*104729)%uint64(next-first))
			n := []int{splitRowPad / 2, splitRowPad, 3 * splitRowPad}[(idx+uint64(j))%3]
			value := []byte(fmt.Sprintf(`{"i":%d,"r":%d,"p":"%s"}`, idx, row, splitWorkloadPad(row, idx, n)))
			if err := ub.Put(splitWorkloadKey(row), value); err != nil {
				return err
			}
		}
		for row := max(0, first-windowRowsPerUpdate); row < first; row++ {
			if err := ub.Delete(splitWorkloadKey(row)); err != nil {
				return err
			}
		}
		return nil
	})
}

// TestCheckpointGroupWALBackedWindowCheckpoint is the regression for a group
// checkpoint after many device-silent structural generations with deletes.
// Leaf removals and merges used to run inside the checkpoint, after the
// member flush, so the exact-root image paired the durable root with a newer
// free lineage and the group poisoned itself publishing a corrupt vector. Now
// they run inline after each transition: the checkpoint must succeed, the
// leaf count must track the live window rather than every row ever written,
// and the reopened files must verify.
func TestCheckpointGroupWALBackedWindowCheckpoint(t *testing.T) {
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	defer cleanup()
	const updates = 120
	for idx := uint64(1); idx <= updates; idx++ {
		if err := applyWindowWorkload(t, group, sys, user, idx); err != nil {
			t.Fatalf("update %d: %v (group %+v)", idx, err, group.Stats())
		}
	}
	if stats := group.Stats(); stats.PressureCheckpoints != 0 {
		t.Fatalf("window workload forced pressure checkpoints: %+v", stats)
	}
	want := snapshotTableContent(t, user)
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v (group %+v)", err, group.Stats())
	}
	cleanup()
	_, ru, _, rg, rclean := reopenWALBackedTestGroup(t, dir, 1<<20)
	if rg.AppliedIndex() != updates {
		t.Fatalf("reopened at %d, want %d", rg.AppliedIndex(), updates)
	}
	assertTableContent(t, "reopen", snapshotTableContent(t, ru), want)
	rclean()
	leaves := verifyWALBackedFiles(t, dir)
	// The window holds windowRows rows (~6 per 4 KiB leaf at most); every
	// row ever written would need updates*windowRowsPerUpdate/6 leaves.
	if limit := 2 * windowRows / 4; leaves > limit {
		t.Fatalf("%d primary leaves for a %d-row window, want <= %d: emptied leaves were not removed", leaves, windowRows, limit)
	}
}

// TestCheckpointGroupWALBackedByteBudget proves the byte budget, not the
// transaction count, drives checkpoints: with a small CheckpointBytes the
// group checkpoints before every update that would exceed it, never needs a
// pressure checkpoint, and never lets a member supersede much more than the
// budget between durable roots.
func TestCheckpointGroupWALBackedByteBudget(t *testing.T) {
	const budget = 256 << 10
	testWALBackedCheckpointBytes = budget
	defer func() { testWALBackedCheckpointBytes = 0 }()
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	defer cleanup()
	for idx := uint64(1); idx <= 200; idx++ {
		if err := applyWindowWorkload(t, group, sys, user, idx); err != nil {
			t.Fatalf("update %d: %v (group %+v)", idx, err, group.Stats())
		}
	}
	stats := group.Stats()
	t.Logf("group %+v", stats)
	if stats.BudgetCheckpoints < 3 {
		t.Fatalf("%d budget checkpoints, want several", stats.BudgetCheckpoints)
	}
	if stats.PressureCheckpoints != 0 || stats.PeriodicCheckpoints != 0 {
		t.Fatalf("checkpoints not driven by the byte budget: %+v", stats)
	}
	if stats.PeakSupersededBytes > 2*budget {
		t.Fatalf("peak superseded %d B, budget %d B", stats.PeakSupersededBytes, budget)
	}
}

const windowCrashUpdates = 40

// runWindowCrashWorkload applies the window workload under a small byte
// budget, so the group checkpoints on its own, stopping at the first fault.
func runWindowCrashWorkload(t *testing.T, fc *userFaultController, plan storeio.FaultPlan, contents map[uint64]map[string]string) splitCrashRun {
	t.Helper()
	prev := storeCommitterFactory
	storeCommitterFactory = fc.factory()
	defer func() { storeCommitterFactory = prev }()
	fc.plan = plan
	fc.device = nil
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	dev := fc.device
	created := dev.Commits()
	stop := func(idx uint64) splitCrashRun {
		image := t.TempDir()
		copyDirFiles(t, dir, image)
		run := splitCrashRun{faulted: dev.Faulted(), crashIndex: idx, records: dev.Records(), image: image, created: created}
		_ = sys.file.Close()
		_ = user.file.Close()
		return run
	}
	for idx := uint64(1); idx <= windowCrashUpdates; idx++ {
		err := applyWindowWorkload(t, group, sys, user, idx)
		if dev.Faulted() {
			if err == nil {
				return stop(idx)
			}
			return stop(idx - 1)
		}
		if err != nil {
			t.Fatalf("update %d before any fault: %v", idx, err)
		}
		if contents != nil {
			contents[idx] = snapshotTableContent(t, user)
		}
	}
	run := splitCrashRun{faulted: dev.Faulted(), crashIndex: windowCrashUpdates, records: dev.Records(), created: created}
	if contents != nil {
		stats := group.Stats()
		if stats.BudgetCheckpoints < 3 || stats.PressureCheckpoints != 0 {
			t.Fatalf("crash workload must checkpoint on its byte budget: %+v", stats)
		}
		// Superseded extents whose writes never reached the device return to
		// the allocator before the next checkpoint; every crash point below
		// therefore also covers their reuse.
		if user.neverDurableReclaimedBytes.Load() == 0 {
			t.Fatal("crash workload reclaimed no never-written extents")
		}
	}
	cleanup()
	return run
}

// TestCheckpointGroupWALBackedBudgetCrashSweep crashes every device commit of
// the user member (each a budget checkpoint carrying device-silent splits,
// inline leaf removals and merges) after each sampled data write, after the
// barrier, after the root write and after the final sync, and with a torn or
// ENOSPC root. Every image must reopen at a checkpointed index no later than
// the crash with exactly that index's content, replay the WAL suffix to the
// pre-crash content, checkpoint, and verify clean.
func TestCheckpointGroupWALBackedBudgetCrashSweep(t *testing.T) {
	testWALBackedCheckpointBytes = 24 << 10
	defer func() { testWALBackedCheckpointBytes = 0 }()
	fc := &userFaultController{}
	contents := map[uint64]map[string]string{0: {}}
	runWindowCrashWorkload(t, fc, storeio.FaultPlan{Phase: storeio.FaultNone}, contents)
	probe := runWindowCrashWorkload(t, fc, storeio.FaultPlan{Phase: storeio.FaultNone}, nil)
	if probe.faulted || len(probe.records) == 0 {
		t.Fatalf("probe faulted=%v with %d user device commits", probe.faulted, len(probe.records))
	}
	outcomes := map[uint64]int{}
	points := 0
	for k, rec := range probe.records {
		if k < probe.created {
			continue
		}
		type point struct {
			phase storeio.FaultPhase
			index int
		}
		phases := []point{
			{storeio.FaultAfterRootWrite, 0}, {storeio.FaultAfterFinalSync, 0},
			{storeio.FaultTornRoot, 0}, {storeio.FaultENOSPCRoot, 0},
		}
		for i := range rec.DataPages {
			if i == 0 || i == len(rec.DataPages)-1 || i%7 == 0 {
				phases = append(phases, point{storeio.FaultAfterDataWrite, i})
			}
		}
		if len(rec.DataPages) != 0 {
			phases = append(phases, point{storeio.FaultAfterBarrier, 0})
		}
		if len(rec.DataPages) >= 2 {
			phases = append(phases, point{storeio.FaultDropDataThenApply, 0})
		}
		for _, ph := range phases {
			name := fmt.Sprintf("commit%d/phase%d/%d", k, ph.phase, ph.index)
			run := runWindowCrashWorkload(t, fc, storeio.FaultPlan{Commit: k, Phase: ph.phase, DataIndex: ph.index}, nil)
			if !run.faulted {
				t.Fatalf("%s: programmed crash never fired", name)
			}
			points++
			outcomes[recoverWindowCrashImage(t, name, run, contents)]++
		}
	}
	t.Logf("%d user device commits, %d crash points, recovered at index: %v", len(probe.records), points, outcomes)
}

func recoverWindowCrashImage(t *testing.T, name string, run splitCrashRun, contents map[uint64]map[string]string) uint64 {
	t.Helper()
	sys, user, _, group, cleanup := reopenWALBackedTestGroup(t, run.image, 1<<20)
	defer cleanup()
	at := group.AppliedIndex()
	if at > run.crashIndex || group.CheckpointAppliedIndex() != at {
		t.Fatalf("%s: reopened at %d (checkpoint %d), crash after %d", name, at, group.CheckpointAppliedIndex(), run.crashIndex)
	}
	assertTableContent(t, name+"/reopen", snapshotTableContent(t, user), contents[at])
	for idx := at + 1; idx <= run.crashIndex; idx++ {
		if err := applyWindowWorkload(t, group, sys, user, idx); err != nil {
			t.Fatalf("%s: replay %d: %v", name, idx, err)
		}
	}
	assertTableContent(t, name+"/replayed", snapshotTableContent(t, user), contents[run.crashIndex])
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("%s: checkpoint after replay: %v", name, err)
	}
	cleanup()
	verifyWALBackedFiles(t, run.image)
	return at
}
