package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// retireFixtureDoc is the reproducer row: its JSON keys are in sorted order so
// the stored value equals the written one.
func retireFixtureDoc(round, i int) string {
	return fmt.Sprintf(`{"n":%d,"pad":%q,"round":%d}`, i, strings.Repeat("r", 3000+i%7), round)
}

// retireFixture describes one store the retirement tests compact.
type retireFixture struct {
	rows        int
	churnRounds int
	indexed     bool
	durability  DurabilityMode
	maxRetired  int
	opaque      bool
	// created, when set, is the durability the store is created with;
	// async-visible created and reopened DurabilitySync is the chain-fence
	// sync lane.
	created DurabilityMode
}

func (f retireFixture) options() Options {
	options := testBatchOptions(16)
	options.GroupLimit = 1
	options.CommitCoalesce = 0
	options.Durability = f.durability
	if f.maxRetired != 0 {
		options.MaxRetiredExtents = f.maxRetired
	}
	options.OpaqueValues = f.opaque
	if f.rows > 3000 {
		// Churn over this many rows dirties more leaves per checkpoint than
		// the default test cache holds.
		options.ResidentBytes = int64(f.rows) * (16 << 10)
	}
	if f.indexed {
		options.Indexes = []store.IndexDefinition{{Name: "n", Paths: []string{"/n"}}}
	}
	return options
}

func (f retireFixture) String() string {
	lane := map[DurabilityMode]string{
		DurabilitySync: "sync", DurabilityAsyncVisible: "async", DurabilityBufferedVisible: "buffered",
	}[f.durability]
	if f.created == DurabilityAsyncVisible && f.durability == DurabilitySync {
		lane = "chainfence"
	}
	return fmt.Sprintf("rows%d-churn%d-indexed%v-%s-retired%d", f.rows, f.churnRounds, f.indexed, lane, f.maxRetired)
}

// write creates the store at path: rows written by Update in batches of 16,
// then churnRounds passes that rewrite a random half of them in random order,
// which scatters live pages across the file. It returns the rows.
func (f retireFixture) write(t testing.TB, path string) map[string]string {
	t.Helper()
	// The fixture is written with the default retired-extent table; maxRetired
	// applies to the compaction that opens it.
	options := f.options()
	options.MaxRetiredExtents = testBatchOptions(16).MaxRetiredExtents
	if f.created != 0 {
		options.Durability = f.created
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string]string, f.rows)
	if err := rewriteRetireFixtureRows(collection, want, rowRange(f.rows), 0); err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(uint64(f.rows), uint64(f.churnRounds)))
	for round := 1; round <= f.churnRounds; round++ {
		order := random.Perm(f.rows)
		if err := rewriteRetireFixtureRows(collection, want, order[:f.rows/2], round); err != nil {
			t.Fatal(err)
		}
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	return want
}

func rowRange(rows int) []int {
	out := make([]int, rows)
	for i := range out {
		out[i] = i
	}
	return out
}

// rewriteRetireFixtureRows writes rows in Update batches of 16.
func rewriteRetireFixtureRows(collection *Table, want map[string]string, rows []int, round int) error {
	step := 16
	if collection.options.MaxRetiredExtents < 1024 {
		// A smaller table bounds the pages one batch may retire.
		step = 4
	}
	if collection.options.OpaqueValues {
		// An opaque value is one page image, so a batch of them is a batch of
		// that many maximum-size pages.
		step = 1
	}
	if !collection.deferredCanonicalLane() {
		// Async-visible and the chain-fence sync lane have no ordered Update.
		for _, i := range rows {
			key, value := fmt.Sprintf("k%05d", i), retireFixtureDoc(round, i)
			if _, err := collection.Put([]byte(key), []byte(value)); err != nil {
				return fmt.Errorf("put row %d: %w", i, err)
			}
			want[key] = value
		}
		return nil
	}
	for start := 0; start < len(rows); start += step {
		if err := collection.Update(func(batch *WriteBatch) error {
			for _, i := range rows[start:min(start+step, len(rows))] {
				key, value := fmt.Sprintf("k%05d", i), retireFixtureDoc(round, i)
				if err := batch.Put([]byte(key), []byte(value)); err != nil {
					return err
				}
				want[key] = value
			}
			return nil
		}); err != nil {
			return fmt.Errorf("update rows from %d: %w", start, err)
		}
	}
	return nil
}

func openRetireFixture(t testing.TB, path string, options Options) (*os.File, *Table) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	collection, err := Open(file, options)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return file, collection
}

func cloneRows(rows map[string]string) map[string]string {
	out := make(map[string]string, len(rows))
	for key, value := range rows {
		out[key] = value
	}
	return out
}

// checkCompactedTable checks that the migration is gone, rows equal
// want, a second compaction succeeds, and the closed file verifies clean: no
// reachable overlap, no free extent over a live page, every byte accounted
// for, and on an indexed store the exact-index cross-check ran.
func checkCompactedTable(
	t *testing.T, label string, collection *Table, file *os.File, want map[string]string,
) {
	t.Helper()
	if state := collection.state.Load(); state.root.MigrationManifestOffset != 0 {
		t.Fatalf("%s: migration manifest still installed", label)
	}
	if got := snapshotTableContent(t, collection); !mapsEqual(got, want) {
		t.Fatalf("%s: rows differ (got %d want %d)", label, len(got), len(want))
	}
	if _, err := collection.CompactOnline(); err != nil {
		t.Fatalf("%s: second compaction: %v", label, err)
	}
	if got := snapshotTableContent(t, collection); !mapsEqual(got, want) {
		t.Fatalf("%s: rows differ after second compaction", label)
	}
	indexed := len(collection.options.indexes) != 0
	if err := collection.Close(); err != nil {
		t.Fatalf("%s: close: %v", label, err)
	}
	report, err := Verify(file)
	if err != nil || !report.OK() {
		t.Fatalf("%s: verify: err=%v findings=%+v", label, err, report.Findings)
	}
	if indexed && report.IndexCheck != "checked" {
		t.Fatalf("%s: exact-index cross-check %q", label, report.IndexCheck)
	}
}

// installThenRetire installs a compaction and drives its retirement one
// publication at a time, calling between after each batch. It returns the
// number of batches.
func installThenRetire(t *testing.T, collection *Table, between func(step int) error) int {
	t.Helper()
	useSmallRetirementBatches(t)
	if _, err := collection.compactOnlineAttempt(); err != nil {
		t.Fatalf("install: %v", err)
	}
	batches := 0
	for step := 1; ; step++ {
		kind, _, err := collection.stepOnlineMigrationRetirement()
		if err != nil {
			t.Fatalf("retirement step %d: %v", step, err)
		}
		if kind == onlineRetirementCleared {
			return batches
		}
		if kind == onlineRetirementBatch {
			batches++
		}
		if between != nil {
			if err := between(step); err != nil {
				t.Fatalf("between steps: %v", err)
			}
		}
		if step > 10000 {
			t.Fatalf("retirement does not terminate: step %v, pending %+v, reusable %d of %d",
				kind, collection.reclaimer.Stats(), len(collection.reusable), collection.freeSetLimit)
		}
	}
}

// TestCompactOnlineRetiresLargeSource is reproducer R1 on a 9000-row
// source. Retirement used to re-walk the source graph from its root after the
// first batch had freed and hole-punched the root and interior pages. The
// unchurned list coalesces into few entries, so with the default table this
// takes one batch; TestCompactOnlineRetirementTakesManyProductionBatches and
// the capped-batch tests cover the multi-batch walk.
func TestCompactOnlineRetiresLargeSource(t *testing.T) {
	if testing.Short() {
		t.Skip("9000-row fixture")
	}
	fixture := retireFixture{rows: 9000, durability: DurabilitySync}
	path := filepath.Join(t.TempDir(), "r1.vibe")
	want := fixture.write(t, path)
	file, collection := openRetireFixture(t, path, fixture.options())
	if _, err := collection.CompactOnline(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	checkCompactedTable(t, "r1", collection, file, want)
}

// TestCompactOnlineRetirementSurvivesWritesBetweenSteps is reproducer R2:
// ordinary writes between retirement steps reuse extents the retirement has
// already freed; a later step must not read them as source pages.
func TestCompactOnlineRetirementSurvivesWritesBetweenSteps(t *testing.T) {
	fixture := retireFixture{rows: 1200, churnRounds: 2, durability: DurabilitySync, maxRetired: 1024}
	path := filepath.Join(t.TempDir(), "r2.vibe")
	want := fixture.write(t, path)
	file, collection := openRetireFixture(t, path, fixture.options())
	random := rand.New(rand.NewPCG(2, 2))
	batches := installThenRetire(t, collection, func(step int) error {
		return rewriteRetireFixtureRows(collection, want, random.Perm(fixture.rows)[:400], 10+step)
	})
	if batches < 3 {
		t.Fatalf("retirement took %d batches; the fixture must need at least three", batches)
	}
	checkCompactedTable(t, "r2", collection, file, want)
}

// TestCompactOnlineRetirementCrashThenRewriteResumes is reproducer R3: a
// crash right after a retirement root, before the manifest records that
// batch, then ordinary writes that reuse free space, then a resumed
// compaction.
func TestCompactOnlineRetirementCrashThenRewriteResumes(t *testing.T) {
	useSmallRetirementBatches(t)
	fixture := retireFixture{rows: 1200, churnRounds: 2, durability: DurabilitySync}
	path := filepath.Join(t.TempDir(), "r3.vibe")
	want := fixture.write(t, path)
	image := captureJournalImage(t, path)
	_, commits, faulted := onlineRetireCrashPass(t, image, fixture.options(), storeio.FaultPlan{Phase: storeio.FaultNone})
	if faulted || commits == 0 {
		t.Fatalf("probe: commits=%d faulted=%v", commits, faulted)
	}
	// The last commits of the probe are retirement roots.
	for commit := max(0, commits-6); commit < commits; commit++ {
		label := fmt.Sprintf("commit%d/after-root", commit)
		crashed, _, fired := onlineRetireCrashPass(t, image, fixture.options(), storeio.FaultPlan{
			Commit: commit, Phase: storeio.FaultAfterRootWrite,
		})
		if !fired {
			t.Fatalf("%s: crash never fired", label)
		}
		resumeAfterRetirementCrash(t, label, crashed, fixture, want, rowRange(fixture.rows))
	}
}

// onlineRetireCrashPass compacts a copy of image with plan installed on its
// committer device and returns the store and journal the crash left.
func onlineRetireCrashPass(
	t *testing.T, image journalCrashImage, options Options, plan storeio.FaultPlan,
) (journalCrashImage, int, bool) {
	t.Helper()
	fc := &faultController{plan: plan}
	prev := storeCommitterFactory
	storeCommitterFactory = fc.factory()
	defer func() { storeCommitterFactory = prev }()
	path := writeStoreJournal(t, t.TempDir(), image.store, image.journal)
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = collection.CompactOnline()
	_ = collection.Close()
	if fc.device == nil {
		t.Fatal("fault device was not installed by the committer factory")
	}
	return captureJournalImage(t, path), fc.device.Commits(), fc.device.Faulted()
}

// Each crash and recovery creates two store images. Run serially and
// release their files before injecting the next fault.
func checkRetirementCrash(t *testing.T, image journalCrashImage, fixture retireFixture, plan storeio.FaultPlan, want map[string]string, rewrite []int) {
	t.Helper()
	label := fmt.Sprintf("commit%d/phase%d", plan.Commit, plan.Phase)
	t.Run(label, func(t *testing.T) {
		crashed, _, fired := onlineRetireCrashPass(t, image, fixture.options(), plan)
		if !fired {
			t.Fatal("fault never fired")
		}
		resumeAfterRetirementCrash(t, label, crashed, fixture, want, rewrite)
	})
}

// resumeAfterRetirementCrash reopens one crash image, rewrites rows so
// checkpoints draw on the free list the crash left, resumes the compaction,
// and checks the result.
func resumeAfterRetirementCrash(
	t *testing.T, label string, crashed journalCrashImage, fixture retireFixture,
	want map[string]string, rewrite []int,
) {
	t.Helper()
	path := writeStoreJournal(t, t.TempDir(), crashed.store, crashed.journal)
	file, reopened := openRetireFixture(t, path, fixture.options())
	expected := cloneRows(want)
	if err := rewriteRetireFixtureRows(reopened, expected, rewrite, 1000); err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	if _, err := reopened.CompactOnline(); err != nil {
		t.Fatalf("%s: resumed compaction: %v", label, err)
	}
	checkCompactedTable(t, label, reopened, file, expected)
}

// TestCompactOnlineRetiresPrimaryAcrossBatches retires a churned store in at
// least three batches under a 64-entry test cap on the batch size, on both
// journaled durability lanes, with and without exact indexes and hole
// punching, and with ordinary writes between the steps.
func TestCompactOnlineRetiresPrimaryAcrossBatches(t *testing.T) {
	for _, fixture := range []retireFixture{
		{rows: 1200, churnRounds: 2, durability: DurabilitySync, maxRetired: 1024},
		{rows: 1200, churnRounds: 2, durability: DurabilityBufferedVisible, maxRetired: 1024, indexed: true},
	} {
		for _, punch := range []bool{true, false} {
			for _, interleave := range []bool{false, true} {
				label := fmt.Sprintf("%v/punch%v/interleave%v", fixture, punch, interleave)
				t.Run(label, func(t *testing.T) {
					if testing.Short() && (punch == interleave) {
						t.Skip("short: the mixed cases cover the matrix")
					}
					path := filepath.Join(t.TempDir(), "batches.vibe")
					want := fixture.write(t, path)
					file, collection := openRetireFixture(t, path, fixture.options())
					collection.holePunchDisabled = !punch
					random := rand.New(rand.NewPCG(3, uint64(fixture.rows)))
					var between func(int) error
					if interleave {
						between = func(step int) error {
							return rewriteRetireFixtureRows(collection, want, random.Perm(fixture.rows)[:200], 100+step)
						}
					}
					if batches := installThenRetire(t, collection, between); batches < 3 {
						t.Fatalf("retirement took %d batches; want at least three", batches)
					}
					checkCompactedTable(t, label, collection, file, want)
				})
			}
		}
	}
}

// TestCompactOnlineRetirementCrashAtEveryCommit crashes a multi-batch
// compaction at every device commit of the build, install, and retirement,
// reopens, writes, and resumes.
func TestCompactOnlineRetirementCrashAtEveryCommit(t *testing.T) {
	useSmallRetirementBatches(t)
	type lane struct {
		fixture retireFixture
		phases  []storeio.FaultPhase
	}
	lanes := []lane{{
		fixture: retireFixture{rows: 1200, churnRounds: 2, durability: DurabilitySync},
		phases:  []storeio.FaultPhase{storeio.FaultAfterRootWrite},
	}}
	if !testing.Short() {
		lanes[0].phases = []storeio.FaultPhase{
			storeio.FaultAfterBarrier, storeio.FaultTornRoot,
			storeio.FaultAfterRootWrite, storeio.FaultENOSPCRoot,
		}
		lanes = append(lanes, lane{
			fixture: retireFixture{rows: 1200, churnRounds: 2, durability: DurabilityBufferedVisible, indexed: true},
			phases:  []storeio.FaultPhase{storeio.FaultAfterRootWrite, storeio.FaultTornRoot},
		})
	}
	for _, lane := range lanes {
		t.Run(lane.fixture.String(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "crash.vibe")
			want := lane.fixture.write(t, path)
			image := captureJournalImage(t, path)
			_, commits, faulted := onlineRetireCrashPass(t, image, lane.fixture.options(), storeio.FaultPlan{Phase: storeio.FaultNone})
			if faulted || commits == 0 {
				t.Fatalf("probe: commits=%d faulted=%v", commits, faulted)
			}
			rewrite := rowRange(lane.fixture.rows)[:300]
			for _, phase := range lane.phases {
				for commit := range commits {
					checkRetirementCrash(t, image, lane.fixture, storeio.FaultPlan{Commit: commit, Phase: phase}, want, rewrite)
				}
			}
		})
	}
}

// TestCompactOnlineRetirementFitsSmallRetiredExtentTables completes on
// stores with many times more pages than the pending retired-extent table
// has slots. Their lists coalesce, so most take one or two batches; the
// batch count itself is TestCompactOnlineRetirementTakesManyProductionBatches'.
func TestCompactOnlineRetirementFitsSmallRetiredExtentTables(t *testing.T) {
	for _, rows := range []int{2600, 6000, 9000} {
		for _, maxRetired := range []int{1024, 2048} {
			fixture := retireFixture{rows: rows, durability: DurabilitySync, maxRetired: maxRetired}
			t.Run(fixture.String(), func(t *testing.T) {
				if testing.Short() && rows > 2600 {
					t.Skip("large fixture")
				}
				path := filepath.Join(t.TempDir(), "capacity.vibe")
				want := fixture.write(t, path)
				file, collection := openRetireFixture(t, path, fixture.options())
				if _, err := collection.CompactOnline(); err != nil {
					t.Fatalf("compact: %v", err)
				}
				checkCompactedTable(t, fixture.String(), collection, file, want)
			})
		}
	}
}

// useSmallRetirementBatches caps retirement batches at 64 list entries for
// the rest of the test, so the churned fixtures need several batches.
func useSmallRetirementBatches(t *testing.T) {
	t.Helper()
	onlineRetirementBatchCap = 64
	t.Cleanup(func() { onlineRetirementBatchCap = 0 })
}

// retireIntentFixture installs a multi-batch compaction and returns the open
// table, its file path, and the rows.
func retireIntentFixture(t *testing.T) (retireFixture, string, *os.File, *Table, map[string]string) {
	t.Helper()
	useSmallRetirementBatches(t)
	fixture := retireFixture{rows: 1200, churnRounds: 2, durability: DurabilitySync, maxRetired: 1024}
	path := filepath.Join(t.TempDir(), "intent.vibe")
	want := fixture.write(t, path)
	file, collection := openRetireFixture(t, path, fixture.options())
	if _, err := collection.compactOnlineAttempt(); err != nil {
		t.Fatalf("install: %v", err)
	}
	if _, _, err := collection.stepOnlineMigrationRetirement(); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	return fixture, path, file, collection, want
}

// reopenAndFinish reopens path, which must resolve any retirement intent at
// open, finishes the compaction, and checks the store.
func reopenAndFinish(t *testing.T, label, path string, fixture retireFixture, want map[string]string) {
	t.Helper()
	file, reopened := openRetireFixture(t, path, fixture.options())
	if state := reopened.state.Load(); state.root.MigrationManifestOffset != 0 {
		if m := onlineMigrationManifestForTest(t, reopened); m.RetirementIntentGeneration != 0 {
			t.Fatalf("%s: open left the retirement intent unresolved", label)
		}
	}
	if _, err := reopened.CompactOnline(); err != nil {
		t.Fatalf("%s: resumed compaction: %v", label, err)
	}
	checkCompactedTable(t, label, reopened, file, want)
}

// TestCompactOnlineRetirementIntentFailures fails a retirement publication
// after its intent is durable, instead of its root, and after its root before
// the manifest adopts it. Each leaves the table refusing every further
// publication until a reopen resolves the intent against the root it selects.
func TestCompactOnlineRetirementIntentFailures(t *testing.T) {
	for _, point := range []string{"record", "publish", "adopt"} {
		t.Run(point, func(t *testing.T) {
			fixture, path, _, collection, want := retireIntentFixture(t)
			injected := errors.New("injected retirement fault")
			onlineRetirementFaultHook = func(at string) error {
				if at == point {
					return injected
				}
				return nil
			}
			_, _, err := collection.stepOnlineMigrationRetirement()
			onlineRetirementFaultHook = nil
			if !errors.Is(err, injected) {
				t.Fatalf("step error = %v", err)
			}
			if strings.Contains(err.Error(), "not owned") {
				t.Fatalf("a failure after the root published also aborted its transaction: %v", err)
			}
			if collection.PersistenceError() == nil {
				t.Fatal("a failed retirement publication must leave a sticky failure")
			}
			generation := collection.state.Load().root.Generation
			if _, err := collection.CompactOnline(); err == nil {
				t.Fatal("CompactOnline published after a sticky failure")
			}
			if _, err := collection.Put([]byte("k00001"), []byte(retireFixtureDoc(9, 1))); err == nil {
				t.Fatal("a write published after a sticky failure")
			}
			_ = collection.Close()
			if after := collection.state.Load().root.Generation; after != generation {
				t.Fatalf("root advanced from %d to %d after the failure", generation, after)
			}
			reopenAndFinish(t, point, path, fixture, want)
		})
	}
}

// TestCompactOnlineRetirementTornManifestSlot tears the newest manifest slot:
// once while it holds a just-recorded intent whose root never published, and
// once while it holds the advance that adopted a durable batch. Reopen falls
// back to the older slot and resolves it either way.
func TestCompactOnlineRetirementTornManifestSlot(t *testing.T) {
	for _, point := range []string{"publish", "adopted"} {
		t.Run(point, func(t *testing.T) {
			fixture, path, _, collection, want := retireIntentFixture(t)
			if point == "publish" {
				onlineRetirementFaultHook = func(at string) error {
					if at == "publish" {
						return errors.New("crash before the root")
					}
					return nil
				}
			}
			_, _, _ = collection.stepOnlineMigrationRetirement()
			onlineRetirementFaultHook = nil
			// Crash here: capture the image before anything else can publish,
			// then tear the newest manifest slot in it.
			offset := collection.state.Load().root.MigrationManifestOffset
			manifest := onlineMigrationManifestForTest(t, collection)
			image := captureJournalImage(t, path)
			_ = collection.Close()
			slot := int(offset) + int(manifest.ManifestSequence&1)*storeio.GenerationMigrationManifestBytes
			clear(image.store[slot+1024 : slot+1536])
			crashed := writeStoreJournal(t, t.TempDir(), image.store, image.journal)
			reopenAndFinish(t, point, crashed, fixture, want)
		})
	}
}

// TestCompactOnlineRetirementNeverFreesAFabricatedPageInsideALivePage
// stores an opaque value whose bytes put a sealed PageMigrationPadding page
// for the migration's own target generation exactly on a quantum boundary
// inside a live overflow page, which is what the old staging scan would have
// freed. The list names the source overflow page whole and nothing inside
// the target's copy, and the store verifies clean after retirement.
func TestCompactOnlineRetirementNeverFreesAFabricatedPageInsideALivePage(t *testing.T) {
	fixture := retireFixture{rows: 120, durability: DurabilitySync, opaque: true}
	path := filepath.Join(t.TempDir(), "fabricated.vibe")
	want := fixture.write(t, path)
	file, collection := openRetireFixture(t, path, fixture.options())
	const valueBytes = 12 << 10
	key := []byte("fabricated")
	put := func(value []byte) {
		t.Helper()
		if _, err := collection.Put(key, value); err != nil {
			t.Fatal(err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
		want[string(key)] = string(value)
	}
	// Use deterministic incompressible bytes for both the surrounding value and
	// the sealed PageMigrationPadding payload so LZ4 stores the multi-quantum
	// overflow page raw and the fabricated page header lands verbatim on the
	// second quantum boundary.
	plain := deterministicIncompressibleBytes(0xabcdef01, valueBytes)
	before := collection.state.Load().root.Generation
	put(plain)
	step := collection.state.Load().root.Generation - before
	page, _ := fabricatedOverflowPage(t, collection, plain)
	// The value byte that lands on the page's second quantum.
	at := 4096 - page.dataOffset
	if at < 0 || at+4096 > valueBytes {
		t.Fatalf("overflow data starts at %d; no quantum boundary inside the value", page.dataOffset)
	}
	var target uint64
	for range 8 {
		// Begin publishes one generation and targets the next, so the
		// migration's target is the root generation after this write plus two.
		target = collection.state.Load().root.Generation + step + 2
		header := make([]byte, 4096)
		payload, err := storeio.InitPage(header, storeio.PageHeader{
			StoreID: collection.storeID, Generation: target, LogicalID: 1,
			PageSize:      4096,
			PayloadLength: 4096 - storeio.PageHeaderSize - storeio.PageTrailerSize,
			Kind:          storeio.PageMigrationPadding,
		})
		if err != nil {
			t.Fatal(err)
		}
		copy(payload, deterministicIncompressibleBytes(target^0x9e3779b97f4a7c15, len(payload)))
		if _, err := storeio.SealPage(header); err != nil {
			t.Fatal(err)
		}
		value := bytes.Clone(plain)
		copy(value[at:], header)
		put(value)
		if collection.state.Load().root.Generation+2 == target {
			break
		}
	}
	if collection.state.Load().root.Generation+2 != target {
		t.Fatalf("could not predict the target generation (root %d, header %d)",
			collection.state.Load().root.Generation, target)
	}
	value := []byte(want[string(key)])
	source, image := fabricatedOverflowPage(t, collection, value)
	requireFabricatedHeader(t, collection, image, target)
	if _, err := collection.compactOnlineAttempt(); err != nil {
		t.Fatalf("install: %v", err)
	}
	manifest := onlineMigrationManifestForTest(t, collection)
	if manifest.TargetGeneration != target {
		t.Fatalf("target generation %d, fabricated header claims %d", manifest.TargetGeneration, target)
	}
	installed, installedImage := fabricatedOverflowPage(t, collection, value)
	requireFabricatedHeader(t, collection, installedImage, target)
	var listed []storeio.FreeExtent
	if err := storeio.VisitGenerationMigrationRetirementList(
		file, manifest, manifest.RetirementCursor, make([]byte, collection.options.PageSize),
		func(extent storeio.FreeExtent) error { listed = append(listed, extent); return nil },
	); err != nil {
		t.Fatal(err)
	}
	sourceCovered := false
	for _, extent := range listed {
		end := extent.Offset + extent.Length
		if extent.Offset <= source.ref.Offset && source.ref.Offset+uint64(source.ref.Length) <= end {
			sourceCovered = true
		}
		if extent.Offset < installed.ref.Offset+uint64(installed.ref.Length) && installed.ref.Offset < end {
			t.Fatalf("list entry [%d,%d) overlaps the installed overflow page at %d", extent.Offset, end, installed.ref.Offset)
		}
	}
	if !sourceCovered {
		t.Fatalf("no list entry names the source overflow page [%d,+%d) whole", source.ref.Offset, source.ref.Length)
	}
	if err := collection.retirePublishedOnlineMigration(); err != nil {
		t.Fatal(err)
	}
	if got := snapshotTableContent(t, collection); got[string(key)] != string(value) {
		t.Fatal("the value holding the fabricated header changed")
	}
	checkCompactedTable(t, "fabricated", collection, file, want)
}

type fabricatedOverflow struct {
	ref        storeio.PageRef
	dataOffset int
}

// fabricatedOverflowPage finds the one overflow page holding value in the
// current graph and returns it with where its data starts, and its image.
func fabricatedOverflowPage(t *testing.T, collection *Table, value []byte) (fabricatedOverflow, []byte) {
	t.Helper()
	state := collection.state.Load()
	var found fabricatedOverflow
	var image []byte
	visit := func(ref storeio.PageRef) error {
		if ref.Kind != storeio.PageOverflow {
			return nil
		}
		page := make([]byte, ref.Length)
		if _, err := collection.file.ReadAt(page, int64(ref.Offset)); err != nil {
			return err
		}
		view, err := storeio.OpenOverflowPage(page, state.fileEnd, state.root.NextLogicalID, uint32(collection.options.PageSize))
		if err != nil {
			return err
		}
		if !bytes.Equal(view.Data(), value) {
			return nil
		}
		found = fabricatedOverflow{ref: ref, dataOffset: bytes.Index(page, view.Data()[:256])}
		image = page
		return nil
	}
	if err := storeio.VisitPrimaryGraphRefs(collection.cache, state.root.PrimaryRoot, storeio.GlobalTabletCatalogBounds{
		StoreID: collection.storeID, SelectedRootGeneration: state.root.Generation,
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
	}, visit); err != nil {
		t.Fatal(err)
	}
	if image == nil {
		t.Fatal("the value is not held in one overflow page")
	}
	return found, image
}

// requireFabricatedHeader asserts that the page's second quantum opens as a
// valid padding page of this store at generation.
func requireFabricatedHeader(t *testing.T, collection *Table, image []byte, generation uint64) {
	t.Helper()
	if len(image) < 8192 {
		t.Fatalf("overflow page of %d bytes has no second quantum", len(image))
	}
	header, _, err := storeio.OpenPage(image[4096:8192])
	if err != nil || header.Kind != storeio.PageMigrationPadding ||
		header.StoreID != collection.storeID || header.Generation != generation {
		t.Fatalf("fabricated header did not land on the quantum boundary: %+v err=%v", header, err)
	}
}

func onlineMigrationManifestForTest(t testing.TB, c *Table) storeio.GenerationMigrationManifest {
	t.Helper()
	state := c.state.Load()
	if state.root.MigrationManifestOffset == 0 {
		t.Fatal("no migration manifest installed")
	}
	manifestStore, err := storeio.OpenGenerationMigrationManifestStore(c.file, int64(state.root.MigrationManifestOffset))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := manifestStore.Load()
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

// TestCompactOnlineRetirementWaitsForPinnedReaders holds a snapshot that pins
// enough retired extents to leave retirement no room. CompactOnline returns
// ErrRetiredExtentCapacity with the migration intact, and a later call
// finishes once the snapshot is closed.
func TestCompactOnlineRetirementWaitsForPinnedReaders(t *testing.T) {
	fixture := retireFixture{rows: 1200, churnRounds: 1, durability: DurabilitySync, maxRetired: 1024}
	path := filepath.Join(t.TempDir(), "pinned.vibe")
	want := fixture.write(t, path)
	file, collection := openRetireFixture(t, path, fixture.options())
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rowRange(fixture.rows) {
		if stats := collection.reclaimer.Stats(); stats.Pending >= 300 && stats.OldestRetired >= snapshot.Generation() {
			break
		}
		if err := rewriteRetireFixtureRows(collection, want, []int{row}, 7); err != nil {
			t.Fatalf("write while pinned: %v", err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if pending := collection.reclaimer.Stats().Pending; pending < 256 {
		t.Fatalf("the snapshot pins only %d retired extents", pending)
	}
	if _, err := collection.CompactOnline(); !errors.Is(err, storeio.ErrRetiredExtentCapacity) {
		t.Fatalf("compaction with a pinned table = %v", err)
	}
	if collection.state.Load().root.MigrationManifestOffset == 0 {
		t.Fatal("the migration was dropped")
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.CompactOnline(); err != nil {
		t.Fatalf("resumed compaction: %v", err)
	}
	checkCompactedTable(t, "pinned", collection, file, want)
}
