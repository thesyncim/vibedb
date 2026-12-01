package durable

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// writeAbandonFixture leaves a store holding an online migration whose
// target was never installed: its staging extents were grown one at a time
// with ordinary writes between them, so they are scattered across the file.
func writeAbandonFixture(t *testing.T, path string, fixture retireFixture) map[string]string {
	t.Helper()
	want := fixture.write(t, path)
	_, collection := openRetireFixture(t, path, fixture.options())
	collection.writer.Lock()
	manifestStore, _, err := collection.beginOnlineGenerationMigrationLocked()
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for grow := range 8 {
		if _, _, err := collection.growOnlineMigrationStaging(manifestStore, 64<<10, 4); err != nil {
			t.Fatalf("grow %d: %v", grow, err)
		}
		keys := make([]int, 24)
		for i := range keys {
			keys[i] = fixture.rows + grow*len(keys) + i
		}
		if err := rewriteRetireFixtureRows(collection, want, keys, 1); err != nil {
			t.Fatal(err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := manifestStore.Load()
	if err != nil {
		t.Fatal(err)
	}
	if manifest.StagingExtentCount != 8 || manifest.Phase != storeio.GenerationMigrationCopying {
		t.Fatalf("fixture manifest %+v", manifest)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	return want
}

// useAbandonList forces abandonment through the abandon list with batches
// of one entry for the rest of the test.
func useAbandonList(t *testing.T) {
	t.Helper()
	onlineAbandonForceList = true
	onlineRetirementBatchCap = 1
	t.Cleanup(func() { onlineAbandonForceList, onlineRetirementBatchCap = false, 0 })
}

// TestCompactOnlineAbandonsThroughAnAbandonList abandons a migration whose
// staging extents do not go in one root: the manifest becomes Abandoned, the
// extents are listed, freed in batches, and a fresh compaction follows.
func TestCompactOnlineAbandonsThroughAnAbandonList(t *testing.T) {
	useAbandonList(t)
	fixture := retireFixture{rows: 300, durability: DurabilitySync}
	path := filepath.Join(t.TempDir(), "abandon.vibe")
	want := writeAbandonFixture(t, path, fixture)
	file, collection := openRetireFixture(t, path, fixture.options())
	listWritten, owned, done, err := collection.abandonOnlineMigrationDirectly()
	if err != nil || done || listWritten {
		t.Fatalf("direct abandon: listWritten=%v done=%v err=%v", listWritten, done, err)
	}
	if len(owned) < 3 {
		t.Fatalf("staging extents merge into %d entries; the fixture must scatter at least three", len(owned))
	}
	if manifest := onlineMigrationManifestForTest(t, collection); manifest.Phase != storeio.GenerationMigrationAbandoned {
		t.Fatalf("phase %d after the direct attempt", manifest.Phase)
	}
	if err := collection.writeOnlineAbandonList(owned); err != nil {
		t.Fatal(err)
	}
	batches := 0
	for {
		kind, _, err := collection.stepOnlineMigrationRetirement()
		if err != nil {
			t.Fatalf("abandon step: %v", err)
		}
		if kind == onlineRetirementCleared {
			break
		}
		if kind == onlineRetirementBatch {
			batches++
		}
	}
	if batches != len(owned) {
		t.Fatalf("abandon took %d batches for %d entries", batches, len(owned))
	}
	if _, err := collection.CompactOnline(); err != nil {
		t.Fatalf("compaction after abandon: %v", err)
	}
	checkCompactedCollection(t, "abandon", collection, file, want)
}

// TestCompactOnlineAbandonCrashAtEveryCommit crashes a CompactOnline that
// abandons through an abandon list at device commits, sampled as the loop
// below says, then reopens and resumes.
func TestCompactOnlineAbandonCrashAtEveryCommit(t *testing.T) {
	useAbandonList(t)
	fixture := retireFixture{rows: 300, durability: DurabilitySync}
	path := filepath.Join(t.TempDir(), "abandon-crash.vibe")
	want := writeAbandonFixture(t, path, fixture)
	image := captureJournalImage(t, path)
	_, commits, faulted := onlineRetireCrashPass(t, image, fixture.options(), storeio.FaultPlan{Phase: storeio.FaultNone})
	if faulted || commits == 0 {
		t.Fatalf("probe: commits=%d faulted=%v", commits, faulted)
	}
	phases := []storeio.FaultPhase{storeio.FaultAfterRootWrite}
	if !testing.Short() {
		phases = append(phases, storeio.FaultAfterBarrier, storeio.FaultTornRoot, storeio.FaultENOSPCRoot)
	}
	for _, phase := range phases {
		for commit := range commits {
			// Root-write and torn-root faults run at every commit, barrier
			// and ENOSPC faults at every third; short mode runs root-write
			// faults at every fourth.
			if testing.Short() && commit%4 != 0 ||
				(phase == storeio.FaultAfterBarrier || phase == storeio.FaultENOSPCRoot) && commit%3 != 0 {
				continue
			}
			label := fmt.Sprintf("commit%d/phase%d", commit, phase)
			crashed, _, fired := onlineRetireCrashPass(t, image, fixture.options(), storeio.FaultPlan{Commit: commit, Phase: phase})
			if !fired {
				t.Fatalf("%s: fault never fired", label)
			}
			resumeAfterRetirementCrash(t, label, crashed, fixture, want, rowRange(fixture.rows)[:100])
		}
	}
}
