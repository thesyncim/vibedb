package durable

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchstats"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// The split workload appends splitRowsPerUpdate sequential rows per replicated
// index (tail splits), rewrites and deletes rows behind the tail (structural
// splits and shrinking leaves inside the published range), and stamps the
// applied index in the system member. It is a pure function of the index, so
// replaying a WAL suffix reproduces the exact state.
const (
	splitRowsPerUpdate = 48
	splitRowPad        = 100
)

func splitWorkloadKey(row int) []byte {
	return []byte(fmt.Sprintf("row-%08d", row))
}

// splitWorkloadPad returns n incompressible hex bytes derived from row and
// idx, so leaf compression cannot hide the workload's space use.
func splitWorkloadPad(row int, idx uint64, n int) string {
	var seed [16]byte
	binary.LittleEndian.PutUint64(seed[:8], uint64(row))
	binary.LittleEndian.PutUint64(seed[8:], idx)
	out := make([]byte, 0, n+64)
	for block := uint64(0); len(out) < n; block++ {
		binary.LittleEndian.PutUint64(seed[8:], idx^(block<<40))
		sum := sha256.Sum256(seed[:])
		out = hex.AppendEncode(out, sum[:])
	}
	return string(out[:n])
}

// splitWorkloadValue is short, except that every eighth row's is somewhere
// between ordinaryValueBytes and past the default inline limit.
func splitWorkloadValue(row int, idx uint64) []byte {
	pad := splitRowPad
	if row%8 == 5 {
		pad = ordinaryValueBytes + row*977%4096
	}
	return []byte(fmt.Sprintf(`{"i":%d,"r":%d,"p":"%s"}`, idx, row, splitWorkloadPad(row, idx, pad)))
}

func applySplitWorkload(t *testing.T, g *CheckpointGroup, sys, user *Table, idx uint64) error {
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
		base := int(idx-1) * splitRowsPerUpdate
		for j := range splitRowsPerUpdate {
			if err := ub.Put(splitWorkloadKey(base+j), splitWorkloadValue(base+j, idx)); err != nil {
				return err
			}
		}
		if idx > 2 {
			// Grow rows inside already split leaves (forcing splits away from
			// the tail) and delete others (leaving leaves underfilled).
			for j := 0; j < 8; j++ {
				row := int(idx*7919+uint64(j)*104729) % (base)
				grown := []byte(fmt.Sprintf(`{"i":%d,"r":%d,"p":"%s"}`, idx, row, splitWorkloadPad(row, idx, 3*splitRowPad)))
				if err := ub.Put(splitWorkloadKey(row), grown); err != nil {
					return err
				}
			}
			for j := 0; j < 4; j++ {
				row := int(idx*15485863+uint64(j)*32452843) % (base)
				if err := ub.Delete(splitWorkloadKey(row)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func allocatedBytes(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return benchstats.DiskBytes(info)
}

func logicalTableBytes(content map[string]string) int64 {
	var n int64
	for k, v := range content {
		n += int64(len(k) + len(v))
	}
	return n
}

// TestCheckpointGroupWALBackedSplitWithoutFold proves that leaf splits in a
// WAL-backed group member neither fold nor certify the group: a long append
// run with interior growth and deletes performs no pressure or physical
// checkpoint until the caller's explicit checkpoint, and the explicit
// checkpoint persists every split.
func TestCheckpointGroupWALBackedSplitWithoutFold(t *testing.T) {
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	defer cleanup()
	const updates = 60
	for idx := uint64(1); idx <= updates; idx++ {
		if err := applySplitWorkload(t, group, sys, user, idx); err != nil {
			t.Fatalf("update %d: %v", idx, err)
		}
	}
	stats := group.Stats()
	if stats.PressureCheckpoints != 0 || stats.PhysicalCheckpoints != 0 || stats.Checkpoints != 0 {
		t.Fatalf("splits folded the group: %+v", stats)
	}
	want := snapshotTableContent(t, user)
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if after := group.Stats(); after.PressureCheckpoints != 0 {
		t.Fatalf("explicit checkpoint reported pressure: %+v", after)
	}
	if out, err := exec.Command("ls", "-ls", dir).CombinedOutput(); err == nil {
		t.Logf("%s", out)
	}
	logical := logicalTableBytes(want)
	t.Logf("%d updates, %d rows, logical %d B, user file %d B allocated (%.2fx)",
		updates, len(want), logical, allocatedBytes(t, filepath.Join(dir, "user.vjc")),
		float64(allocatedBytes(t, filepath.Join(dir, "user.vjc")))/float64(logical))
	cleanup()

	rs, ru, _, rg, rclean := reopenWALBackedTestGroup(t, dir, 1<<20)
	defer rclean()
	if rg.AppliedIndex() != updates {
		t.Fatalf("reopened at %d, want %d", rg.AppliedIndex(), updates)
	}
	_ = rs
	assertTableContent(t, "reopen", snapshotTableContent(t, ru), want)
	rclean()
	if leaves := verifyWALBackedFiles(t, dir); leaves < 3 {
		t.Fatalf("workload left %d primary leaves; it must split", leaves)
	}
}

func assertTableContent(t *testing.T, name string, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d rows, want %d", name, len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s: row %q = %.40q, want %.40q", name, k, got[k], v)
		}
	}
}

// verifyWALBackedFiles verifies both member files and returns the user
// member's primary leaf count.
func verifyWALBackedFiles(t *testing.T, dir string) int {
	t.Helper()
	leaves := 0
	for _, name := range []string{"system.vjc", "user.vjc"} {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		report, err := Verify(f)
		_ = f.Close()
		if err != nil {
			t.Fatalf("Verify(%s): %v", name, err)
		}
		if len(report.Findings) != 0 {
			t.Fatalf("Verify(%s): %+v", name, report.Findings)
		}
		if name == "user.vjc" {
			leaves = report.PageCounts["primary-leaf"]
			t.Logf("user pages %v", report.PageCounts)
		}
	}
	return leaves
}

// userFaultController injects a programmed device fault into the user
// member's committer only; the system member and the exact-root vector keep
// working, so every fault lands inside a structural or checkpoint write.
type userFaultController struct {
	plan   storeio.FaultPlan
	device *storeio.FaultDevice
}

func (fc *userFaultController) factory() func(*os.File, storeio.DeviceOptions, storeio.CommitterOptions) (*storeio.Committer, error) {
	return func(file *os.File, dopts storeio.DeviceOptions, copts storeio.CommitterOptions) (*storeio.Committer, error) {
		if filepath.Base(file.Name()) != "user.vjc" {
			return storeio.NewCommitter(file, dopts, copts)
		}
		// One generation per device commit and no timed coalescing, so the
		// probe's commit ordinals name the same writes in every faulted run.
		copts.GroupLimit = 1
		copts.CoalesceDelay = 0
		return storeio.NewCommitterWithDevice(file, dopts, copts,
			func(f *os.File, o storeio.DeviceOptions) (storeio.Device, error) {
				dev, err := storeio.OpenFaultDevice(f, o)
				if err != nil {
					return nil, err
				}
				dev.Program(fc.plan)
				fc.device = dev
				return dev, nil
			})
	}
}

type splitCrashRun struct {
	faulted bool
	// crashIndex is the last index whose update returned before the fault
	// (or before the run ended).
	crashIndex uint64
	records    []storeio.FaultCommitRecord
	image      string
	// created is the user device commit count once the group exists.
	created int
}

const (
	splitCrashUpdates    = 36
	splitCrashCheckpoint = 6
)

// runSplitCrashWorkload applies the split workload with an explicit
// checkpoint every splitCrashCheckpoint indices, stopping at the first fault.
// The directory is copied as the crash image while the group is abandoned
// (never closed), so nothing after the fault reaches it.
func runSplitCrashWorkload(t *testing.T, fc *userFaultController, plan storeio.FaultPlan, contents map[uint64]map[string]string, images map[uint64]string) splitCrashRun {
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
		// Abandon: release descriptors without closing the tables.
		_ = sys.file.Close()
		_ = user.file.Close()
		return run
	}
	for idx := uint64(1); idx <= splitCrashUpdates; idx++ {
		err := applySplitWorkload(t, group, sys, user, idx)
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
			if s := group.Stats(); s.PressureCheckpoints != 0 {
				t.Fatalf("update %d forced %d pressure checkpoints", idx, s.PressureCheckpoints)
			}
		}
		if images != nil {
			image := t.TempDir()
			copyDirFiles(t, dir, image)
			images[idx] = image
		}
		if idx%splitCrashCheckpoint == 0 {
			if err := group.Checkpoint(); dev.Faulted() {
				return stop(idx)
			} else if err != nil {
				t.Fatalf("checkpoint at %d: %v", idx, err)
			}
		}
	}
	run := splitCrashRun{faulted: dev.Faulted(), crashIndex: splitCrashUpdates, records: dev.Records(), created: created}
	cleanup()
	return run
}

// TestCheckpointGroupWALBackedSplitCrashSweep crashes every device commit of
// the user member (each is a checkpoint flush carrying device-silent
// structural generations) after each data write, after the barrier, after the
// root write and after the final sync, and with a torn or ENOSPC root. Every
// image must reopen at a checkpoint boundary no later than the crash, replay
// the WAL suffix to the exact pre-crash content, and verify clean.
func TestCheckpointGroupWALBackedSplitCrashSweep(t *testing.T) {
	fc := &userFaultController{}
	contents := map[uint64]map[string]string{0: {}}
	// Snapshots publish extra device-silent cuts, so the content oracle runs
	// separately from the probe whose commit ordinals the sweep targets.
	runSplitCrashWorkload(t, fc, storeio.FaultPlan{Phase: storeio.FaultNone}, contents, nil)
	silentImages := map[uint64]string{}
	probe := runSplitCrashWorkload(t, fc, storeio.FaultPlan{Phase: storeio.FaultNone}, nil, silentImages)
	if probe.faulted {
		t.Fatal("probe faulted")
	}
	if len(probe.records) == 0 {
		t.Fatal("probe recorded no user device commits")
	}
	outcomes := map[uint64]int{}
	points, unfired := 0, 0
	// A crash anywhere between device commits leaves the files exactly as
	// the last commit wrote them: recover every such image too.
	for idx := uint64(1); idx <= splitCrashUpdates; idx++ {
		image, ok := silentImages[idx]
		if !ok {
			continue
		}
		points++
		outcomes[recoverSplitCrashImage(t, fmt.Sprintf("silent%d", idx),
			splitCrashRun{faulted: true, crashIndex: idx, image: image}, contents)]++
	}
	for k, rec := range probe.records {
		if k < probe.created {
			continue
		}
		phases := []struct {
			phase storeio.FaultPhase
			index int
		}{
			{storeio.FaultAfterRootWrite, 0},
			{storeio.FaultAfterFinalSync, 0}, {storeio.FaultTornRoot, 0},
			{storeio.FaultENOSPCRoot, 0},
		}
		// Sample data writes: first, last and every 7th; each is a distinct
		// partially written checkpoint.
		for i := range rec.DataPages {
			if i == 0 || i == len(rec.DataPages)-1 || i%7 == 0 {
				phases = append(phases, struct {
					phase storeio.FaultPhase
					index int
				}{storeio.FaultAfterDataWrite, i})
			}
		}
		if len(rec.DataPages) != 0 {
			phases = append(phases, struct {
				phase storeio.FaultPhase
				index int
			}{storeio.FaultAfterBarrier, 0})
		}
		if len(rec.DataPages) >= 2 {
			phases = append(phases, struct {
				phase storeio.FaultPhase
				index int
			}{storeio.FaultDropDataThenApply, 0})
		}
		for _, ph := range phases {
			name := fmt.Sprintf("commit%d/phase%d/%d", k, ph.phase, ph.index)
			run := runSplitCrashWorkload(t, fc, storeio.FaultPlan{Commit: k, Phase: ph.phase, DataIndex: ph.index}, nil, nil)
			if !run.faulted {
				// Checkpoint page counts vary with fold timing, so a sampled
				// data index can be past this run's last page.
				unfired++
				continue
			}
			points++
			outcomes[recoverSplitCrashImage(t, name, run, contents)]++
		}
	}
	t.Logf("%d user device commits, %d crash points (%d sampled points past a run's last page), recovered at checkpoint index: %v",
		len(probe.records), points, unfired, outcomes)
	if unfired != 0 {
		t.Fatalf("%d of %d programmed crashes never fired", unfired, points)
	}
}

func recoverSplitCrashImage(t *testing.T, name string, run splitCrashRun, contents map[uint64]map[string]string) uint64 {
	t.Helper()
	sys, user, _, group, cleanup := reopenWALBackedTestGroup(t, run.image, 1<<20)
	defer cleanup()
	at := group.AppliedIndex()
	if at%splitCrashCheckpoint != 0 || at > run.crashIndex {
		t.Fatalf("%s: reopened at %d, crash after %d", name, at, run.crashIndex)
	}
	assertTableContent(t, name+"/reopen", snapshotTableContent(t, user), contents[at])
	for idx := at + 1; idx <= run.crashIndex; idx++ {
		if err := applySplitWorkload(t, group, sys, user, idx); err != nil {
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

// Two committer slots force a structural split to compete with the previous
// buffered cut. The group must unwind staged members, checkpoint the earlier
// cut and retry the same transition without calling the user callback again.
func TestCheckpointGroupWALBackedSplitQueuePressure(t *testing.T) {
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroupQueue(t, dir, 1<<20, 2)
	defer cleanup()
	const updates = 60
	for idx := uint64(1); idx <= updates; idx++ {
		if err := applySplitWorkload(t, group, sys, user, idx); err != nil {
			t.Fatalf("update %d: %v", idx, err)
		}
		if group.AppliedIndex() != idx {
			t.Fatalf("update %d: applied %d", idx, group.AppliedIndex())
		}
	}
	// The byte budget checkpoints at half the two-slot queue, so most
	// checkpoints are budget checkpoints; a split that still exhausts the
	// queue mid-update takes the pressure path.
	if stats := group.Stats(); stats.PressureCheckpoints+stats.BudgetCheckpoints == 0 || stats.Updates != updates || stats.TransactionHighWater != updates {
		t.Fatalf("unexpected checkpoint stats: %+v", stats)
	}
	wantSys, wantUser := snapshotTableContent(t, sys), snapshotTableContent(t, user)
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	cleanup()

	rs, ru, _, rg, closeReopened := reopenWALBackedTestGroup(t, dir, 1<<20)
	defer closeReopened()
	if rg.AppliedIndex() != updates {
		t.Fatalf("reopened at %d, want %d", rg.AppliedIndex(), updates)
	}
	assertTableContent(t, "system", snapshotTableContent(t, rs), wantSys)
	assertTableContent(t, "user", snapshotTableContent(t, ru), wantUser)
}
