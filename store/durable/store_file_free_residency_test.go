package durable

import (
	"cmp"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// nonResidentFreeExtents reads every extent the segments the store does not
// hold in memory describe: each page combined with the last fold's edits.
func nonResidentFreeExtents(t *testing.T, fs *Table) []storeio.FreeExtent {
	t.Helper()
	state := fs.state.Load()
	var out []storeio.FreeExtent
	for i, segment := range fs.freeSegments {
		if i < len(fs.freeResident) && fs.freeResident[i] {
			continue
		}
		page := make([]byte, segment.Ref.Length)
		if _, err := fs.file.ReadAt(page, int64(segment.Ref.Offset)); err != nil {
			t.Fatal(err)
		}
		view, err := storeio.OpenFreeImagePage(page, state.fileEnd, state.root.NextLogicalID)
		if err != nil {
			t.Fatalf("nonresident segment %d: %v", i, err)
		}
		extents := make([]storeio.FreeExtent, 0, view.Len()+len(fs.freeFoldEdits))
		for rank := range view.Len() {
			extent, _ := view.ExtentAt(rank)
			extents = append(extents, extent)
		}
		if extents, err = fs.overlayFreeFoldEdits(extents, i); err != nil {
			t.Fatalf("nonresident segment %d: %v", i, err)
		}
		out = append(out, extents...)
	}
	return out
}

// assertFreeOwnershipExclusive checks the residency invariant: every free
// extent has exactly one holder. An extent held in memory (allocatable,
// fenced, or absorbed) must not also be described by a nonresident segment,
// because that segment's page is reread as the whole truth about its range.
// It also checks that the durable free set equals the union of the holders,
// which is the mirror invariant with nonresident segments included.
func assertFreeOwnershipExclusive(t *testing.T, fs *Table, context string) {
	t.Helper()
	if !fs.freeLoaded {
		return
	}
	if err := fs.flushPhysicalForTest(); err != nil {
		t.Fatalf("%s: physical flush: %v", context, err)
	}
	type held struct {
		extent storeio.FreeExtent
		holder string
	}
	var all []held
	for _, extent := range fs.reusable {
		if extent.Length != 0 {
			all = append(all, held{extent, "allocatable"})
		}
	}
	for _, extent := range fs.reclaimer.AppendPending(nil) {
		all = append(all, held{extent, "fenced"})
	}
	for _, extent := range fs.retirementAbsorbed {
		all = append(all, held{extent, "absorbed"})
	}
	for _, extent := range nonResidentFreeExtents(t, fs) {
		all = append(all, held{extent, "nonresident segment"})
	}
	slices.SortFunc(all, func(a, b held) int { return cmp.Compare(a.extent.Offset, b.extent.Offset) })
	for i := 1; i < len(all); i++ {
		previous := all[i-1]
		if previous.extent.Offset+previous.extent.Length > all[i].extent.Offset {
			t.Fatalf("%s: %s %+v and %s %+v overlap", context,
				previous.holder, previous.extent, all[i].holder, all[i].extent)
		}
	}
	durable := freeSetFromFile(t, fs.file.Name(), fs.options.PageSize)
	if len(durable) != len(all) {
		t.Fatalf("%s: durable free set has %d extents, holders have %d", context, len(durable), len(all))
	}
	for i := range all {
		if durable[i] != all[i].extent {
			t.Fatalf("%s: free extent %d durable %+v, %s %+v", context, i, durable[i], all[i].holder, all[i].extent)
		}
	}
}

// residencyFixtures are churned stores, one per creation configuration, whose free
// sets span more free-log segments than the replay keeps resident: two churn
// rounds over 6000 rows leave about a thousand scattered free extents, more
// than the segment budget of a 1024-entry retired-extent table. Each is built
// once per test binary.
var residencyFixtures sync.Map // creation fixture -> *residencyFixtureEntry

type residencyFixtureEntry struct {
	once  sync.Once
	image storeImage
	err   error
}

// residencyLanes are the lanes the residency tests run on: the journaled
// sync lane, buffered-visible, async-visible, and the chain-fence sync lane
// (a store created async-visible and reopened DurabilitySync). The buffered
// lane retires a whole deferred batch at Flush, which overflows a 1024-extent
// table on a 6000-row store, so it gets a larger one.
var residencyLanes = []retireFixture{
	{rows: 6000, churnRounds: 2, durability: DurabilitySync, maxRetired: 1024},
	{rows: 6000, churnRounds: 2, durability: DurabilityBufferedVisible, maxRetired: 4096},
	{rows: 6000, churnRounds: 2, durability: DurabilityAsyncVisible, maxRetired: 1024},
	{rows: 6000, churnRounds: 2, durability: DurabilitySync, created: DurabilityAsyncVisible, maxRetired: 1024},
}

func residencyFixtureImage(t *testing.T) (storeImage, retireFixture) {
	t.Helper()
	return residencyLaneImage(t, residencyLanes[0])
}

func residencyLaneImage(t *testing.T, fixture retireFixture) (storeImage, retireFixture) {
	t.Helper()
	// The chain-fence and async lanes create the same immutable image.
	// Keep their reopen options separate while sharing fixture construction.
	creation := fixture
	if creation.created != 0 {
		creation.durability, creation.created = creation.created, 0
	}
	value, _ := residencyFixtures.LoadOrStore(creation, &residencyFixtureEntry{})
	entry := value.(*residencyFixtureEntry)
	entry.once.Do(func() {
		dir, err := os.MkdirTemp("", "free-residency-*")
		if err != nil {
			entry.err = err
			return
		}
		defer os.RemoveAll(dir)
		path := filepath.Join(dir, "store.vibe")
		creation.write(t, path)
		if creation.durability == DurabilitySync {
			// A journaled sync fixture closes after writing one physical root,
			// leaving the alternate superblock hundreds of generations behind
			// (fb=256 vs dur=754) and >1000 fenced extents in the free log.
			// Settle the alternate root once using the writer's default table
			// so reopening at maxRetired=1024 tests residency, not a stale slot.
			opts := creation.options()
			opts.MaxRetiredExtents = testBatchOptions(16).MaxRetiredExtents
			f, err := os.OpenFile(path, os.O_RDWR, 0o600)
			if err != nil {
				entry.err = err
				return
			}
			c, err := Open(f, opts)
			if err != nil {
				_ = f.Close()
				entry.err = err
				return
			}
			if _, err = c.Put([]byte("k00000"), []byte(retireFixtureDoc(0, 0))); err == nil {
				err = c.Close()
			} else {
				_ = c.Close()
			}
			_ = f.Close()
			if err != nil {
				entry.err = err
				return
			}
		}
		entry.image = captureStoreImage(t, path)
	})
	if entry.err != nil || entry.image.store == nil {
		t.Fatalf("residency fixture %v was not built: %v", fixture, entry.err)
	}
	return entry.image, fixture
}

// openWithResidency opens path with the replay keeping at most budget
// segments resident, set before anything replays the free log. Open itself
// replays the free log when it has a recovery journal to apply; the budget
// then no longer matters, and the store keeps what that replay chose.
func openWithResidency(t *testing.T, path string, fixture retireFixture, budget int) (*os.File, *Table) {
	t.Helper()
	file, fs := openRetireFixture(t, path, fixture.options())
	if !fs.freeLoaded {
		fs.freeResidentBudget = budget
	}
	return file, fs
}

// evictFreeSegments makes clean resident segments nonresident, the way a
// full allocator arena evicts them, on a store whose free set fits in memory
// whole (a lane with a recovery journal, whose open replays every segment, or
// a larger retired-extent table), so the residency paths run there too.
func evictFreeSegments(t *testing.T, fs *Table) {
	t.Helper()
	if !fs.freeLoaded || fs.freeNonResident > 0 {
		return
	}
	fs.writer.Lock()
	defer fs.writer.Unlock()
	fs.freeResidentBudget = 1
	err := fs.makeReusableRoom(cap(fs.reusable)-len(fs.reusable)+1, nil)
	if err != nil && !errors.Is(err, storeio.ErrRetiredExtentCapacity) {
		t.Fatalf("evict free segments: %v", err)
	}
}

// TestFreeLogNonResidentSegmentHoldsNothingInMemory reopens a fragmented
// store and writes. A fold that read nonresident segments back used to
// publish every segment it rebuilt as nonresident while the allocator still
// held their extents; the next read of such a page counted an extent twice
// ("promoted reusable overlap", "overlapping free and retired extents"), or
// counted as free a page the allocator had since handed out.
func TestFreeLogNonResidentSegmentHoldsNothingInMemory(t *testing.T) {
	image, fixture := residencyFixtureImage(t)
	path := writeStoreImage(t, image)
	file, fs := openWithResidency(t, path, fixture, 1)
	want := map[string]string{}
	nonResident := 0
	for round := 0; round < 4; round++ {
		rows := rowRange(fixture.rows)[round*100 : round*100+300]
		for at := 0; at < len(rows); at += 20 {
			if err := fs.rewriteRetireFixtureRows(want, rows[at:at+20], 60+round); err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			if err := fs.flushPhysicalForTest(); err != nil {
				t.Fatalf("round %d: physical flush: %v", round, err)
			}
			assertFreeOwnershipExclusive(t, fs, "after write")
			nonResident = max(nonResident, fs.freeNonResident)
		}
	}
	if nonResident == 0 {
		t.Fatal("no segment was ever nonresident; the test exercises nothing")
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if report, err := Verify(file); err != nil || !report.OK() {
		t.Fatalf("verify: %v %+v", err, report.Findings)
	}
}

// TestFreeLogNonResidentSegmentHoldsNothingAbsorbed publishes checkpoints that a
// later one replaces before it is written, so that their pages are free at once.
// A fold in between writes them to a segment, which must be their only holder.
func TestFreeLogNonResidentSegmentHoldsNothingAbsorbed(t *testing.T) {
	image, fixture := residencyLaneImage(t, residencyLanes[1])
	fixture.maxRetired = 1 << 14
	file, fs := openWithResidency(t, writeStoreImage(t, image), fixture, 1)
	want := map[string]string{}
	absorbed, nonResident := 0, 0
	for step := range 150 {
		// The pages of a row live through a few folds before a new version
		// replaces them, and segments leave memory in between.
		at := step % 6 * 900
		if err := fs.rewriteRetireFixtureRows(want, rowRange(fixture.rows)[at:at+20], 60+step); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		fs.writer.Lock()
		fs.freeFoldRequired, fs.freeDirtyAll = true, true
		err := fs.materializePrimaryParentsLocked(primaryMaterializationSnapshot)
		fs.writer.Unlock()
		if err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		absorbed += len(fs.retirementAbsorbed)
		nonResident = max(nonResident, fs.freeNonResident)
		if step%30 == 29 {
			assertFreeOwnershipExclusive(t, fs, fmt.Sprint("step ", step))
		}
		evictFreeSegments(t, fs)
	}
	if absorbed == 0 || nonResident == 0 {
		t.Fatalf("%d extents absorbed, %d segments nonresident", absorbed, nonResident)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if report, err := Verify(file); err != nil || !report.OK() {
		t.Fatalf("verify: %v %+v", err, report.Findings)
	}
}

// TestFreeLogResidencyDifferential drives random rewrites, deletes, segment
// reloads, evictions, and reopens with one- to three-segment residency budgets.
// After every step each free extent must have exactly one holder and the
// holders must equal the free set replayed from disk. After every reopen
// cycle the closed file must verify clean, which checks the free set against
// an independent model of the file: every byte below the file end is
// reachable, free, free-log, or the layout prefix, and nothing is two of
// them. Set VIBEDB_FREE_RESIDENCY_LONG=1 to run 20 seeds of 200 steps.
func TestFreeLogResidencyDifferential(t *testing.T) {
	image, fixture := residencyFixtureImage(t)
	type run struct {
		seed  uint64
		steps int
	}
	// Seed 9 at 200 steps drives a delta chain across enough segments that
	// replaying it would overflow the free set unless the writer folds first;
	// before that bound a store reached a state it could not reopen.
	runs := []run{{1, 24}, {2, 24}, {3, 24}, {9, 200}}
	switch {
	case os.Getenv("VIBEDB_FREE_RESIDENCY_LONG") != "":
		// Nightly-style: 20 seeds of 200 steps each.
		runs = runs[:0]
		for seed := uint64(1); seed <= 20; seed++ {
			runs = append(runs, run{seed, 200})
		}
	case testing.Short():
		runs = []run{{1, 10}}
	}
	for _, r := range runs {
		seed, steps := r.seed, r.steps
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 99))
			path := writeStoreImage(t, image)
			file, fs := openWithResidency(t, path, fixture, 1)
			want := map[string]string{}
			nonResident, promotions, evictions, reopens := 0, 0, 0, 0
			replayFolds := uint64(0)
			for step := range steps {
				label := fmt.Sprintf("seed %d step %d", seed, step)
				// Every kind of step comes up in each cycle of six; what it
				// touches is random.
				switch op := (step + int(seed)) % 6; {
				case op <= 2:
					rows := random.Perm(fixture.rows)[:16+random.IntN(48)]
					if err := fs.rewriteRetireFixtureRows(want, rows, 100+step); err != nil {
						t.Fatalf("%s: rewrite: %v", label, err)
					}
					if err := fs.flushPhysicalForTest(); err != nil {
						t.Fatalf("%s: physical flush: %v", label, err)
					}
				case op == 3:
					for _, i := range random.Perm(fixture.rows)[:8] {
						key := fmt.Sprintf("k%05d", i)
						if _, err := fs.Delete([]byte(key)); err != nil {
							t.Fatalf("%s: delete: %v", label, err)
						}
						delete(want, key)
					}
					if err := fs.flushPhysicalForTest(); err != nil {
						t.Fatalf("%s: physical flush: %v", label, err)
					}
				case op == 4:
					if !fs.freeLoaded {
						break
					}
					// Reload a nonresident segment, or evict a clean resident one
					// to make room, the two ways residency changes between folds.
					fs.writer.Lock()
					var err error
					if target := slices.Index(fs.freeResident, false); target >= 0 && step%12 < 6 {
						if err = fs.promoteFreeSegment(target, nil); err == nil {
							promotions++
						}
					} else {
						before := fs.freeNonResident
						err = fs.makeReusableRoom(cap(fs.reusable)-len(fs.reusable)+1, nil)
						if errors.Is(err, storeio.ErrRetiredExtentCapacity) {
							err = nil
						}
						if fs.freeNonResident > before {
							evictions++
						}
					}
					fs.writer.Unlock()
					if err != nil {
						t.Fatalf("%s: residency change: %v", label, err)
					}
				default:
					replayFolds += fs.freeReplayFolds
					if err := fs.Close(); err != nil {
						t.Fatalf("%s: close: %v", label, err)
					}
					if report, err := Verify(file); err != nil || !report.OK() {
						t.Fatalf("%s: verify: %v %+v", label, err, report.Findings)
					}
					file, fs = openWithResidency(t, path, fixture, 1+random.IntN(3))
					reopens++
				}
				assertFreeOwnershipExclusive(t, fs, label)
				nonResident = max(nonResident, fs.freeNonResident)
			}
			if nonResident == 0 {
				t.Fatal("no segment was ever nonresident; the test exercises nothing")
			}
			replayFolds += fs.freeReplayFolds
			if seed == 9 && steps == 200 && replayFolds == 0 {
				t.Fatal("the chain never reached the replay bound; this case no longer exercises it")
			}
			t.Logf("max nonresident segments %d, promotions %d, evictions %d, reopens %d, replay-bound folds %d",
				nonResident, promotions, evictions, reopens, replayFolds)
			if err := fs.Close(); err != nil {
				t.Fatal(err)
			}
			if report, err := Verify(file); err != nil || !report.OK() {
				t.Fatalf("final verify: %v %+v", err, report.Findings)
			}
		})
	}
}

// TestFreeLogResidencyCrashAtEveryCommit crashes a reopen-and-write workload,
// whose folds read nonresident segments back and publish pages that become
// their extents' only holder, at every device commit on the journaled sync,
// buffered-visible, async-visible, and chain-fence sync lanes. Every image
// must open, keep the single-holder and mirror invariants through further
// writes, and verify clean.
func TestFreeLogResidencyCrashAtEveryCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("crash matrix over 6000-row stores")
	}
	for _, lane := range residencyLanes {
		t.Run(lane.String(), func(t *testing.T) {
			image, fixture := residencyLaneImage(t, lane)
			residencyCrashMatrix(t, image, fixture)
		})
	}
}

func residencyCrashMatrix(t *testing.T, image storeImage, fixture retireFixture) {
	t.Helper()
	// Every Put on the async-visible lanes is its own device commit, so they
	// rewrite fewer rows to keep the matrix at a few dozen commits.
	perRound := 200
	if fixture.durability == DurabilityAsyncVisible || fixture.created == DurabilityAsyncVisible {
		perRound = 20
	}
	workload := func(t *testing.T, fs *Table, nonResident *int) error {
		want := map[string]string{}
		for round := 0; round < 2; round++ {
			rows := rowRange(fixture.rows)[round*100 : round*100+perRound]
			for at := 0; at < len(rows); at += 20 {
				if err := fs.rewriteRetireFixtureRows(want, rows[at:at+20], 70+round); err != nil {
					return err
				}
				if err := fs.Flush(); err != nil {
					return err
				}
				evictFreeSegments(t, fs)
				*nonResident = max(*nonResident, fs.freeNonResident)
			}
		}
		return nil
	}
	pass := func(t *testing.T, plan storeio.FaultPlan) (storeImage, int, bool, int) {
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()
		path := writeStoreImage(t, image)
		_, fs := openWithResidency(t, path, fixture, 1)
		evictFreeSegments(t, fs)
		nonResident := 0
		err := workload(t, fs, &nonResident)
		crashed := captureStoreImage(t, path)
		_ = fs.Close()
		if err != nil && !fc.device.Faulted() {
			t.Fatalf("workload failed with no fault: %v", err)
		}
		return crashed, fc.device.Commits(), fc.device.Faulted(), nonResident
	}
	_, commits, faulted, nonResident := pass(t, storeio.FaultPlan{})
	if faulted || commits == 0 {
		t.Fatalf("probe: commits=%d faulted=%v", commits, faulted)
	}
	if nonResident == 0 {
		// The async-visible lanes reclaim and coalesce eagerly: this fixture's
		// whole free set is one 16-extent segment, which a budget of one keeps
		// resident, so the lane has no nonresident state to crash in.
		t.Skipf("probe: no segment was ever nonresident over %d commits; the lane's free set fits one segment", commits)
	}
	t.Logf("probe: %d device commits, at most %d nonresident segments", commits, nonResident)
	for _, phase := range []storeio.FaultPhase{storeio.FaultAfterRootWrite, storeio.FaultTornRoot, storeio.FaultAfterBarrier} {
		fired, attempted := 0, 0
		for commit := range commits {
			label := fmt.Sprintf("commit%d/phase%d", commit, phase)
			// Give each fault its own cleanup scope. Both image copies and
			// their file descriptors are released before the next fault.
			t.Run(label, func(t *testing.T) {
				attempted++
				crashed, _, ok, _ := pass(t, storeio.FaultPlan{Commit: commit, Phase: phase})
				// The async lanes coalesce unwaited roots into a varying number
				// of commits, so a late ordinal may not be reached; that pass is
				// a clean run and is still checked.
				if ok {
					fired++
				}
				path := writeStoreImage(t, crashed)
				file, fs := openWithResidency(t, path, fixture, 1)
				if err := fs.rewriteRetireFixtureRows(map[string]string{}, rowRange(fixture.rows)[1000:1040], 90); err != nil {
					t.Fatalf("%s: write after reopen: %v", label, err)
				}
				assertFreeOwnershipExclusive(t, fs, label)
				if err := fs.Close(); err != nil {
					t.Fatalf("%s: close: %v", label, err)
				}
				if report, err := Verify(file); err != nil || !report.OK() {
					t.Fatalf("%s: verify: %v %+v", label, err, report.Findings)
				}
			})
		}
		if attempted == commits && fired < commits*9/10 {
			t.Fatalf("phase %d fired at %d of %d commits", phase, fired, commits)
		}
	}
}

// TestFreeLogResidencyBookkeepingAllocatesNothing pins the new fold-publish
// and reload paths to zero heap allocations: releasing a nonresident
// segment's extents from memory, and combining a page with the last fold's
// edits.
func TestFreeLogResidencyBookkeepingAllocatesNothing(t *testing.T) {
	const page = 4 << 10
	segments := []storeio.FreeSegment{{FirstOffset: 16 * page}, {FirstOffset: 64 * page}}
	reusable := make([]storeio.FreeExtent, 0, 8)
	c := &Table{
		tableFreeSegments: tableFreeSegments{
			freeSegments:          segments,
			freeResident:          []bool{true, false},
			freeNonResidentRanges: make([][2]uint64, 0, len(segments)),
			freeFoldEdits: []storeio.FreeDelta{
				{Op: storeio.FreeOpDelete, Extent: storeio.FreeExtent{Offset: 64 * page}},
				{Op: storeio.FreeOpSet, Extent: storeio.FreeExtent{Offset: 65 * page, Length: page, RetiredGeneration: 1}},
			},
		},
		tableRetirement: tableRetirement{
			freeExtentMaxima: make([]uint64, storeio.FreeExtentIndexCapacity(cap(reusable))),
		},
	}
	loaded := make([]storeio.FreeExtent, 0, 4)
	allocations := alloctest.PerRun(1_000, func() {
		c.reusable = append(reusable[:0],
			storeio.FreeExtent{Offset: 16 * page, Length: page, RetiredGeneration: 1},
			storeio.FreeExtent{Offset: 64 * page, Length: 2 * page, RetiredGeneration: 1},
		)
		c.releaseNonResidentHolders()
		if len(c.reusable) != 1 {
			panic("a nonresident segment's extent stayed in memory")
		}
		extents := append(loaded[:0], storeio.FreeExtent{Offset: 64 * page, Length: 2 * page, RetiredGeneration: 1})
		extents, err := c.overlayFreeFoldEdits(extents, 1)
		if err != nil || len(extents) != 1 || extents[0].Offset != 65*page {
			panic("the fold's edits were not applied")
		}
	})
	if allocations != 0 {
		t.Fatalf("residency bookkeeping allocations = %g, want 0", allocations)
	}
}

// restorePreFixHolders puts back into memory every allocatable extent the
// nonresident segment pages list, recreating the state the store reached
// before nonresident pages became their extents' only holder.
func restorePreFixHolders(t *testing.T, fs *Table) int {
	t.Helper()
	floor := fs.effectiveRecoveryFloor(fs.state.Load().root.Generation)
	restored := 0
	for _, extent := range nonResidentFreeExtents(t, fs) {
		if extent.RetiredGeneration >= floor {
			continue
		}
		at := freeLowerBound(fs.reusable, extent.Offset)
		if at < len(fs.reusable) && fs.reusable[at].Offset == extent.Offset {
			continue
		}
		if len(fs.reusable) == min(cap(fs.reusable), fs.freeSetLimit) {
			break
		}
		fs.reusable = fs.reusable[:len(fs.reusable)+1]
		copy(fs.reusable[at+1:], fs.reusable[at:])
		fs.reusable[at] = extent
		restored++
	}
	if err := fs.rebuildReusableIndex(); err != nil {
		t.Fatal(err)
	}
	return restored
}

// verifyLiveCopy verifies a copy of the store file as it stands, so the
// open table can go on writing.
func verifyLiveCopy(t *testing.T, fs *Table) VerifyReport {
	t.Helper()
	if err := fs.flushPhysicalForTest(); err != nil {
		t.Fatal(err)
	}
	path := writeStoreImage(t, captureStoreImage(t, fs.file.Name()))
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

// TestFreeLogStaleNonResidentPageNeverAdvertisesALivePage is the worse case
// of the residency defect. When memory also holds the extents a nonresident
// page lists, an allocation takes one from memory while the page still lists
// it as free; the next fold that reads the page back writes that extent into
// the free set although a live page now occupies it. The test recreates that
// state after every write (pre-fix) and checks that it triggers either a
// fail-closed ErrFreeLogCorrupt overlap refusal or a live-page free-overlap
// finding in Verify, and shows the store as it is never reaches either.
func TestFreeLogStaleNonResidentPageNeverAdvertisesALivePage(t *testing.T) {
	image, fixture := residencyFixtureImage(t)
	for _, preFix := range []bool{true, false} {
		t.Run(fmt.Sprintf("prefix%v", preFix), func(t *testing.T) {
			path := writeStoreImage(t, image)
			_, fs := openWithResidency(t, path, fixture, 1)
			want := map[string]string{}
			restored := 0
			for round := 0; round < 6; round++ {
				rows := rowRange(fixture.rows)[round*100 : round*100+200]
				for at := 0; at < len(rows); at += 20 {
					err := fs.rewriteRetireFixtureRows(want, rows[at:at+20], 80+round)
					if err == nil {
						err = fs.flushPhysicalForTest()
					}
					if err != nil {
						if preFix && restored > 0 && (errors.Is(err, storeio.ErrFreeLogCorrupt) || errors.Is(err, storeio.ErrInvalidWrite)) {
							t.Logf("pre-fix state failed closed on injected double ownership after %d restored holders: %v", restored, err)
							return
						}
						t.Fatalf("round %d: %v", round, err)
					}
					report := verifyLiveCopy(t, fs)
					for _, finding := range report.Findings {
						if finding.Kind == "free-overlap" || finding.Kind == "overlap" {
							if preFix {
								t.Logf("pre-fix state published a live page as free after %d restored holders: %+v", restored, finding)
								return
							}
							t.Fatalf("a live page is in the free set: %+v", finding)
						}
					}
					if !report.OK() {
						t.Fatalf("verify: %+v", report.Findings)
					}
					if preFix && fs.freeLoaded {
						restored += restorePreFixHolders(t, fs)
					}
				}
			}
			if preFix {
				t.Fatalf("the pre-fix state never published a live page (%d holders restored)", restored)
			}
			assertFreeOwnershipExclusive(t, fs, "end")
		})
	}
}
