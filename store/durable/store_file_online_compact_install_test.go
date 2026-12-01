package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// installAttemptManifestWrites counts the manifest writes one install
// attempt makes on a copy of image. The Published advance is the last.
func installAttemptManifestWrites(t *testing.T, image storeImage, fixture retireFixture) int {
	t.Helper()
	path := writeStoreImage(t, image)
	file, collection := openRetireFixture(t, path, fixture.options())
	storeio.ProgramGenerationMigrationManifestFault(storeio.GenerationMigrationManifestFaultPlan{File: file})
	defer storeio.ProgramGenerationMigrationManifestFault(storeio.GenerationMigrationManifestFaultPlan{})
	if _, err := collection.compactOnlineAttempt(); err != nil {
		t.Fatalf("probe install: %v", err)
	}
	writes, _ := storeio.GenerationMigrationManifestFaultState()
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if manifest := onlineMigrationManifestForTest(t, reopenForTest(t, path, fixture)); manifest.Phase != storeio.GenerationMigrationPublished {
		t.Fatalf("probe phase %d", manifest.Phase)
	}
	return writes
}

func reopenForTest(t *testing.T, path string, fixture retireFixture) *Collection {
	t.Helper()
	_, collection := openRetireFixture(t, path, fixture.options())
	t.Cleanup(func() { _ = collection.Close() })
	return collection
}

// TestCompactOnlineInstallSurvivesAFailedPublishedAdvance fails the
// Published advance after the install root is durable, in each of the three
// ways a manifest write fails. The failure is sticky, so nothing writes over
// the installed target before a reopen; the reopen reads the install marker
// and settles the manifest to Published; abandonment refuses the installed
// target after one or many rounds of writes; and the compaction finishes
// with a clean Verify. The lost mode is the crash cell "install root
// durable, Published slot lost".
func TestCompactOnlineInstallSurvivesAFailedPublishedAdvance(t *testing.T) {
	fixture := retireFixture{rows: 300, churnRounds: 1, durability: DurabilitySync}
	path := filepath.Join(t.TempDir(), "install.vibe")
	base := fixture.write(t, path)
	image := captureStoreImage(t, path)
	writes := installAttemptManifestWrites(t, image, fixture)
	for _, mode := range []storeio.GenerationMigrationManifestFaultMode{
		storeio.GenerationMigrationManifestFaultLost,
		storeio.GenerationMigrationManifestFaultTorn,
		storeio.GenerationMigrationManifestFaultLanded,
	} {
		for _, rounds := range []int{1, 6} {
			t.Run(fmt.Sprintf("mode%d/rounds%d", mode, rounds), func(t *testing.T) {
				want := cloneRows(base)
				path := writeStoreImage(t, image)
				file, collection := openRetireFixture(t, path, fixture.options())
				storeio.ProgramGenerationMigrationManifestFault(storeio.GenerationMigrationManifestFaultPlan{
					File: file, Write: writes - 1, Mode: mode,
				})
				_, err := collection.compactOnlineAttempt()
				_, fired := storeio.GenerationMigrationManifestFaultState()
				storeio.ProgramGenerationMigrationManifestFault(storeio.GenerationMigrationManifestFaultPlan{})
				if !fired || !errors.Is(err, storeio.ErrFaultInjected) {
					t.Fatalf("install: fired=%v err=%v", fired, err)
				}
				if collection.state.Load().root.MigrationInstalledGeneration == 0 {
					t.Fatal("the install root carries no install marker")
				}
				if collection.PersistenceError() == nil {
					t.Fatal("a failed Published advance after the install is not sticky")
				}
				if _, err := collection.Put([]byte("k00001"), []byte(retireFixtureDoc(9, 1))); err == nil {
					t.Fatal("a write published after the sticky failure")
				}
				crashed := captureStoreImage(t, path)
				_ = collection.Close()
				_ = file.Close()

				path = writeStoreImage(t, crashed)
				file, reopened := openRetireFixture(t, path, fixture.options())
				if manifest := onlineMigrationManifestForTest(t, reopened); manifest.Phase != storeio.GenerationMigrationPublished {
					t.Fatalf("open left phase %d", manifest.Phase)
				}
				for round := range rounds {
					if err := rewriteRetireFixtureRows(reopened, want, rowRange(fixture.rows), 40+round); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, _, err := reopened.abandonOnlineMigrationDirectly(); !errors.Is(err, storeio.ErrPublicationConflict) {
					t.Fatalf("abandon of an installed target: %v", err)
				}
				if _, err := reopened.CompactOnline(); err != nil {
					t.Fatalf("resumed compaction: %v", err)
				}
				checkCompactedCollection(t, "install", reopened, file, want)
			})
		}
	}
}

// verifyFindingKinds counts Verify's findings by kind.
func verifyFindingKinds(t *testing.T, file *os.File) map[string]int {
	t.Helper()
	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]int{}
	for _, finding := range report.Findings {
		kinds[finding.Kind]++
	}
	return kinds
}

// openMigrationWithStaging opens a fixture and begins a migration with two
// staging growths.
func openMigrationWithStaging(t *testing.T) (*os.File, *Collection) {
	t.Helper()
	fixture := retireFixture{rows: 200, durability: DurabilitySync}
	path := filepath.Join(t.TempDir(), "space.vibe")
	fixture.write(t, path)
	file, collection := openRetireFixture(t, path, fixture.options())
	collection.writer.Lock()
	manifestStore, _, err := collection.beginOnlineGenerationMigrationLocked()
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, _, err := collection.growOnlineMigrationStaging(manifestStore, 64<<10, 4); err != nil {
			t.Fatal(err)
		}
	}
	return file, collection
}

// TestVerifyReportsLeakedMigrationSpace clears the manifest locator with a
// root that retires nothing, so the manifest and staging extents belong to
// nobody. Verify must report them as leaked.
func TestVerifyReportsLeakedMigrationSpace(t *testing.T) {
	file, collection := openMigrationWithStaging(t)
	collection.writer.Lock()
	err := collection.publishOnlineMigrationRetirementLocked(collection.state.Load(), nil, true, nil)
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if kinds := verifyFindingKinds(t, file); kinds["leak"] == 0 {
		t.Fatalf("no leak finding: %v", kinds)
	}
}

// TestVerifyReportsMigrationOwnershipOverlaps writes an abandon list that
// also names a live page, and one that also names a free extent. Each list
// entry is owned by the migration until it is retired, so Verify must report
// the double ownership before retirement could free it.
func TestVerifyReportsMigrationOwnershipOverlaps(t *testing.T) {
	useAbandonList(t)
	for _, victim := range []string{"live", "free"} {
		t.Run(victim, func(t *testing.T) {
			file, collection := openMigrationWithStaging(t)
			_, owned, done, err := collection.abandonOnlineMigrationDirectly()
			if err != nil || done {
				t.Fatalf("abandon: done=%v err=%v", done, err)
			}
			state := collection.state.Load()
			switch victim {
			case "live":
				root := state.root.PrimaryRoot
				owned = append(owned, storeio.FreeExtent{Offset: root.Offset, Length: uint64(root.Length)})
			case "free":
				free, err := collection.replayDurableFreeSet(state)
				if err != nil {
					t.Fatal(err)
				}
				if len(free) == 0 {
					t.Skip("fixture has no free extent")
				}
				owned = append(owned, storeio.FreeExtent{Offset: free[0].Offset, Length: uint64(collection.options.PageSize)})
			}
			if owned, err = storeio.NormalizeGenerationMigrationRetirements(owned, uint32(collection.options.PageSize)); err != nil {
				t.Fatal(err)
			}
			if err := collection.writeOnlineAbandonList(owned); err != nil {
				t.Fatal(err)
			}
			if err := collection.Close(); err != nil {
				t.Fatal(err)
			}
			if kinds := verifyFindingKinds(t, file); kinds["overlap"] == 0 {
				t.Fatalf("no overlap finding: %v", kinds)
			}
		})
	}
}
