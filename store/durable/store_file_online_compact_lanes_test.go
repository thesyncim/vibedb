package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// storeImage is a store file and, on the journaled lanes, its journal.
type storeImage struct {
	store, journal []byte
}

func captureStoreImage(t *testing.T, path string) storeImage {
	t.Helper()
	store, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read store: %v", err)
	}
	journal, err := os.ReadFile(path + ".rjournal")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read journal: %v", err)
	}
	return storeImage{store: store, journal: journal}
}

func writeStoreImage(t *testing.T, image storeImage) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "store.vibe")
	if err := os.WriteFile(path, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if image.journal != nil {
		if err := os.WriteFile(path+".rjournal", image.journal, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

// laneFixtures are the lanes whose committer publishes a root before it is
// durable, so the in-memory root can lead the durable one.
func laneFixtures(rows int) []retireFixture {
	return []retireFixture{
		{rows: rows, durability: DurabilityAsyncVisible},
		{rows: rows, durability: DurabilitySync, created: DurabilityAsyncVisible},
	}
}

// laneKey names a row the lane workloads add; its value is fixed so a row
// that survives a crash can be checked.
func laneKey(i int) (string, string) {
	return fmt.Sprintf("lane%05d", i), retireFixtureDoc(500, i)
}

// putLaneRows writes rows [from, from+n) without waiting for them to be
// durable on the async lane.
func (c *Table) putLaneRows(from, n int) error {
	for i := from; i < from+n; i++ {
		key, value := laneKey(i)
		if _, err := c.Put([]byte(key), []byte(value)); err != nil {
			return err
		}
	}
	return nil
}

// checkLaneRecovery opens a crash image, which must open, and checks that
// every fixture row survived, every lane row that survived is intact, the
// migration finishes, and the closed store verifies clean.
func checkLaneRecovery(t *testing.T, label string, image storeImage, fixture retireFixture, want map[string]string) {
	t.Helper()
	path := writeStoreImage(t, image)
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Open(file, fixture.options())
	if err != nil {
		t.Fatalf("%s: open: %v", label, err)
	}
	got := snapshotTableContent(t, collection)
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("%s: fixture row %s lost or changed", label, key)
		}
	}
	for key, value := range got {
		if strings.HasPrefix(key, "lane") {
			var i int
			if _, err := fmt.Sscanf(key, "lane%05d", &i); err != nil {
				t.Fatalf("%s: key %q", label, key)
			}
			if _, expected := laneKey(i); value != expected {
				t.Fatalf("%s: lane row %s changed", label, key)
			}
		} else if _, ok := want[key]; !ok {
			t.Fatalf("%s: unexpected row %s", label, key)
		}
	}
	if err := collection.rewriteRetireFixtureRows(cloneRows(want), rowRange(fixture.rows)[:50], 900); err != nil {
		t.Fatalf("%s: writes after reopen: %v", label, err)
	}
	if _, err := collection.CompactOnline(); err != nil {
		t.Fatalf("%s: compaction after reopen: %v", label, err)
	}
	if state := collection.state.Load(); state.root.MigrationManifestOffset != 0 {
		t.Fatalf("%s: migration still installed after compaction", label)
	}
	if err := collection.Close(); err != nil {
		t.Fatalf("%s: close: %v", label, err)
	}
	report, err := Verify(file)
	if err != nil || !report.OK() {
		t.Fatalf("%s: verify: err=%v findings=%+v", label, err, report.Findings)
	}
}

// TestCompactOnlineGrowthAfterUnflushedWritesReopens is the async-lane
// reproducer: rows written before a staging growth whose roots never become
// durable. The growth used to record an intent naming the in-memory high
// waters, and the store then refused to open forever. Now the growth waits
// for those roots, fails with them, records nothing, and the store opens.
func TestCompactOnlineGrowthAfterUnflushedWritesReopens(t *testing.T) {
	for _, fixture := range laneFixtures(200) {
		for _, phase := range []storeio.FaultPhase{storeio.FaultAfterBarrier, storeio.FaultTornRoot, storeio.FaultAfterRootWrite} {
			label := fmt.Sprintf("%v/phase%d", fixture, phase)
			t.Run(label, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "growth.vibe")
				want := fixture.write(t, path)
				fc := &faultController{}
				prev := storeCommitterFactory
				storeCommitterFactory = fc.factory()
				defer func() { storeCommitterFactory = prev }()
				file, collection := openRetireFixture(t, path, fixture.options())
				collection.writer.Lock()
				manifestStore, _, err := collection.beginOnlineGenerationMigrationLocked()
				collection.writer.Unlock()
				if err != nil {
					t.Fatal(err)
				}
				// The writes' root stays queued until well after the growth
				// starts, so a growth that does not wait for it records its
				// intent first. Few enough writes that none blocks on the
				// held committer.
				hold := make(chan struct{})
				time.AfterFunc(time.Second, func() { close(hold) })
				fc.device.Program(storeio.FaultPlan{Commit: fc.device.Commits(), Phase: phase, Hold: hold})
				if fixture.durability == DurabilitySync {
					// The chain-fence lane waits for each write's root.
					go func() { _ = collection.putLaneRows(0, 2) }()
					time.Sleep(50 * time.Millisecond)
				} else {
					_ = collection.putLaneRows(0, 2)
				}
				_, _, growErr := collection.growOnlineMigrationStaging(manifestStore, 64<<10, 4)
				if !fc.device.Faulted() {
					t.Fatal("the fault never fired")
				}
				if growErr == nil {
					t.Fatal("a growth over roots that never became durable succeeded")
				}
				if collection.PersistenceError() == nil {
					t.Fatal("the failed growth left no sticky failure")
				}
				image := captureStoreImage(t, path)
				_ = collection.Close()
				_ = file.Close()
				checkLaneRecovery(t, label, image, fixture, want)
			})
		}
	}
}

// laneWorkload drives every migration step with unwaited writes between
// them: growths and an abandonment through an abandon list, then an install
// and its retirement batches. It stops at the first error, as a process
// whose persistence failed would.
func (c *Table) laneWorkload() error {
	next := 0
	put := func(n int) error {
		err := c.putLaneRows(next, n)
		next += n
		return err
	}
	if err := put(16); err != nil {
		return err
	}
	c.writer.Lock()
	manifestStore, _, err := c.beginOnlineGenerationMigrationLocked()
	c.writer.Unlock()
	if err != nil {
		return err
	}
	for range 3 {
		if err := put(8); err != nil {
			return err
		}
		if _, _, err := c.growOnlineMigrationStaging(manifestStore, 64<<10, 4); err != nil {
			return err
		}
	}
	if err := put(8); err != nil {
		return err
	}
	if err := c.abandonOnlineMigration(); err != nil {
		return err
	}
	if err := put(16); err != nil {
		return err
	}
	if _, err := c.compactOnlineAttempt(); err != nil {
		return err
	}
	for steps := 0; ; steps++ {
		if err := put(4); err != nil {
			return err
		}
		kind, _, err := c.stepOnlineMigrationRetirement()
		if err != nil {
			return err
		}
		if kind == onlineRetirementCleared {
			return nil
		}
		if steps > 10000 {
			return errors.New("retirement does not terminate")
		}
	}
}

// laneCrashPass runs laneWorkload on a copy of image with plan on the
// committer device and manifest on the manifest writes, and returns the
// image at the end of the workload, before Close can drain anything, with
// the device commit and manifest write counts and whether a fault fired.
func laneCrashPass(
	t *testing.T, image storeImage, fixture retireFixture,
	plan storeio.FaultPlan, manifest storeio.GenerationMigrationManifestFaultPlan,
) (storeImage, int, int, bool) {
	t.Helper()
	fc := &faultController{plan: plan}
	prev := storeCommitterFactory
	storeCommitterFactory = fc.factory()
	defer func() { storeCommitterFactory = prev }()
	path := writeStoreImage(t, image)
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Open(file, fixture.options())
	if err != nil {
		t.Fatal(err)
	}
	manifest.File = file
	storeio.ProgramGenerationMigrationManifestFault(manifest)
	defer storeio.ProgramGenerationMigrationManifestFault(storeio.GenerationMigrationManifestFaultPlan{})
	workErr := collection.laneWorkload()
	writes, manifestFired := storeio.GenerationMigrationManifestFaultState()
	crashed := captureStoreImage(t, path)
	_ = collection.Close()
	fired := fc.device.Faulted() || manifestFired
	if !fired && workErr != nil {
		t.Fatalf("workload failed with no fault: %v", workErr)
	}
	return crashed, fc.device.Commits(), writes, fired
}

// TestCompactOnlineLaneCrashMatrix crashes laneWorkload on the async-visible
// and chain-fence sync lanes at every device commit, and on those and the
// journaled sync and buffered lanes fails every manifest write in each of
// the three ways a manifest write can fail. Every image must open, keep its
// rows, finish the migration, and verify clean.
func TestCompactOnlineLaneCrashMatrix(t *testing.T) {
	useAbandonList(t)
	onlineRetirementBatchCap = 8
	fixtures := append(laneFixtures(200),
		retireFixture{rows: 200, durability: DurabilitySync},
		retireFixture{rows: 200, durability: DurabilityBufferedVisible})
	for _, fixture := range fixtures {
		// The journaled sync and buffered lanes have device-fault matrices of
		// their own; here they take the manifest faults.
		deviceFaults := fixture.durability == DurabilityAsyncVisible || fixture.created == DurabilityAsyncVisible
		t.Run(fixture.String(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "lane.vibe")
			want := fixture.write(t, path)
			image := captureStoreImage(t, path)
			_, commits, writes, fired := laneCrashPass(t, image, fixture,
				storeio.FaultPlan{}, storeio.GenerationMigrationManifestFaultPlan{})
			if fired || commits == 0 || writes == 0 {
				t.Fatalf("probe: commits=%d manifest writes=%d fired=%v", commits, writes, fired)
			}
			t.Logf("probe: %d device commits, %d manifest writes", commits, writes)
			// A crash image and its recovered copy are private to one fault.
			// Keep only the seed across iterations. Count selected cases so
			// focused subtest runs check the same coverage threshold.
			check := func(label string, plan storeio.FaultPlan, manifest storeio.GenerationMigrationManifestFaultPlan, attempted, fired *int) {
				t.Run(label, func(t *testing.T) {
					*attempted++
					crashed, _, _, ok := laneCrashPass(t, image, fixture, plan, manifest)
					// Async commits may coalesce before a late fault ordinal.
					// Validate the recovered contents even on a clean pass.
					if ok {
						*fired++
					}
					checkLaneRecovery(t, label, crashed, fixture, want)
				})
			}
			var phases []storeio.FaultPhase
			if deviceFaults {
				phases = []storeio.FaultPhase{storeio.FaultAfterBarrier, storeio.FaultAfterRootWrite}
			}
			if deviceFaults && !testing.Short() {
				phases = append(phases, storeio.FaultTornRoot, storeio.FaultENOSPCRoot)
			}
			for _, phase := range phases {
				attempted, fired := 0, 0
				for commit := range commits {
					label := fmt.Sprintf("commit%d/phase%d", commit, phase)
					check(label, storeio.FaultPlan{Commit: commit, Phase: phase}, storeio.GenerationMigrationManifestFaultPlan{}, &attempted, &fired)
				}
				if fired < attempted*9/10 {
					t.Fatalf("phase %d fired at %d of %d commits", phase, fired, attempted)
				}
			}
			modes := []storeio.GenerationMigrationManifestFaultMode{
				storeio.GenerationMigrationManifestFaultLost,
				storeio.GenerationMigrationManifestFaultTorn,
				storeio.GenerationMigrationManifestFaultLanded,
			}
			for _, mode := range modes {
				attempted, fired := 0, 0
				for write := range writes {
					label := fmt.Sprintf("manifest%d/mode%d", write, mode)
					check(label, storeio.FaultPlan{}, storeio.GenerationMigrationManifestFaultPlan{Write: write, Mode: mode}, &attempted, &fired)
				}
				if fired < attempted*9/10 {
					t.Fatalf("mode %d fired at %d of %d manifest writes", mode, fired, attempted)
				}
			}
		})
	}
}
