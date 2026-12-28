package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Given a store reopened many times with one small write per session, when the
// file is measured after each cycle, then it stops growing.
//
// This is the restart leak stated as what it looked like: thirty open-write-close
// cycles over constant content grew the file by exactly three pages every time,
// forever, and the store reported the same 12,288 bytes of pending retirements at
// every Close. Those pages were the ones the session's last commits had retired.
// They were free, but they were free only in the reclaimer's memory — an extent
// stayed there until no reader and no recovery root could reach the generation
// that retired it, which for the final commits of a session is never, because
// there is no further commit — so Close threw them away and the next open could
// not find them.
//
// The fix is that a retirement is written down by the commit that makes it, and
// the replay puts it back into the reclaimer rather than into the allocator's
// array when its generation is still fenced. The assertion is deliberately on
// file size rather than on any counter the fix itself maintains, and the growth
// during the first cycles is measured rather than assumed so that a store which
// simply stopped reclaiming would fail this too.
func TestFileStoreSurvivesManyRestartsWithoutGrowingTheFile(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-restart-loop-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.ResidentBytes = 8 << 20
	options.BufferCount = 1024
	options.MaxRetiredExtents = 4096
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	const keys = 24
	for round := range 4 {
		freeChurnRound(t, fs, keys, round)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	const cycles = 30
	// The first few cycles may still settle: a reopened store cannot reclaim what
	// its own predecessor retired until the alternate superblock has moved past
	// it, which takes two generations. Growth is measured from the point that
	// settling is over, so the assertion is about the steady state and not about
	// how fast it is reached.
	const settle = 6
	var settled int64
	for cycle := range cycles {
		session, openErr := Open(file, options)
		if openErr != nil {
			t.Fatalf("cycle %d open: %v", cycle, openErr)
		}
		if _, err := session.Put([]byte("key-00"), []byte(`{"cycle":1}`)); err != nil {
			t.Fatalf("cycle %d put: %v", cycle, err)
		}
		assertFreeSetMirror(t, session, fmt.Sprintf("cycle %d", cycle))
		if err := session.Close(); err != nil {
			t.Fatalf("cycle %d close: %v", cycle, err)
		}
		size := fileSizeOf(t, file.Name())
		if cycle == settle {
			settled = size
		}
		if cycle > settle && size != settled {
			t.Fatalf("cycle %d left the file at %d bytes against %d after cycle %d, "+
				"a growth of %d bytes over constant content: every restart is abandoning "+
				"the extents its last commits retired",
				cycle, size, settled, settle, size-settled)
		}
	}
	if settled == 0 {
		t.Fatal("no cycle established a baseline, so the assertion never ran")
	}
	t.Logf("%d open-write-close cycles held the file at %d bytes", cycles-settle, settled)
}

// Given a snapshot held open while the store churns, when reclamation metadata
// fills, then the write that fills it is refused with an error naming the
// snapshot, releasing the snapshot restores writes, and nothing is lost.
func TestFileStoreLongHeldSnapshotCostsBoundedBackpressure(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-long-snapshot-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := retirementPressureTestOptions(t)
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()

	const keys = 16
	body := strings.Repeat("x", 300)
	put := func(round, i int) error {
		_, err := fs.Put([]byte(fmt.Sprintf("k%02d", i)), fmt.Appendf(nil,
			`{"round":%d,"v":%q}`, round, body))
		return err
	}
	for round := range 40 {
		for i := range keys {
			if err := put(round, i); err != nil {
				t.Fatalf("warm-up Put failed at round %d: %v", round, err)
			}
		}
	}

	pinned, err := fs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	pinnedGeneration := fs.Generation()
	writes, failure := 0, error(nil)
	for round := 40; round < 4000 && failure == nil; round++ {
		for i := range keys {
			if err := put(round, i); err != nil {
				failure = err
				break
			}
			writes++
		}
		// Rows waiting in memory cost no retired page, so fold every round.
		if failure == nil {
			failure = fs.Flush()
		}
	}
	if failure == nil {
		pinned.Close()
		t.Fatal("a snapshot pinned for 3,960 rounds never produced backpressure, so this " +
			"measures nothing")
	}
	if !errors.Is(failure, storeio.ErrRetiredExtentCapacity) {
		cache := fs.cache.Stats()
		retired := fs.reclaimer.Stats()
		dirtyAvailable := fs.cache.DirtyCapacityAvailable()
		buffered, syncJournal := fs.buffered(), fs.syncJournalLane()
		closeErr := pinned.Close()
		t.Fatalf("long-held snapshot failed with %v, want bounded retirement backpressure; "+
			"writes=%d primary-retired=%d/%d max=%d pending-parents=%d "+
			"retired=%d/%d dirty-available=%d dirty=%d/%d "+
			"cache-reserved=%d cache-resident=%d buffered=%t sync-journal=%t "+
			"snapshot-close=%v", failure, writes,
			len(fs.primaryVolatileRetired), cap(fs.primaryVolatileRetired),
			fs.options.MaxRetiredExtents, len(fs.primaryPendingParents),
			retired.Pending, retired.Capacity, dirtyAvailable, cache.DirtyBytes,
			cache.CapacityBytes, cache.ReservedBytes, cache.ResidentBytes,
			buffered, syncJournal, closeErr)
	}
	// The error has to say which snapshot is responsible. "Retired extent
	// capacity exhausted" on its own reads like corruption, and an operator
	// cannot act on it.
	if message := failure.Error(); !strings.Contains(message, "snapshot") ||
		!strings.Contains(message, fmt.Sprintf("generation is %d", pinnedGeneration)) {
		pinned.Close()
		t.Fatalf("backpressure did not name the pinning snapshot at generation %d: %v",
			pinnedGeneration, failure)
	}
	stats := fs.Stats()
	t.Logf("a snapshot pinned at generation %d absorbed %d writes before backpressure; "+
		"%d bytes of retired extents were fenced, arena capacity %d extents, "+
		"file %d bytes",
		pinnedGeneration, writes, stats.PendingRetiredBytes, options.MaxRetiredExtents,
		stats.FileEnd)

	// Releasing the reader must clear it, and every document must survive: the
	// resumed reclamation must not have handed out space the snapshot reached.
	if err := pinned.Close(); err != nil {
		t.Fatal(err)
	}
	for round := 5000; round < 5016; round++ {
		for i := range keys {
			if err := put(round, i); err != nil {
				t.Fatalf("Put still failing at round %d after the snapshot was released: %v",
					round, err)
			}
		}
	}
	for i := range keys {
		key := fmt.Sprintf("k%02d", i)
		got, ok, getErr := fs.AppendRaw(nil, []byte(key))
		if getErr != nil || !ok || !bytes.Contains(got, []byte(`"round":5015`)) {
			t.Fatalf("AppendRaw(%s) after recovery = (%s,%v,%v)", key, got, ok, getErr)
		}
	}
	assertFreeSetMirror(t, fs, "after the pinned snapshot was released")
}

// retirementPressureTestOptions keeps enough resident cache for the metadata
// retirement bound to be the first pressure source. The explicit bound is
// above this fixture's validated one-transaction minimum; Options.normalized
// remains the source of truth for rejecting an unsafe test configuration.
func retirementPressureTestOptions(t *testing.T) Options {
	t.Helper()
	options := testFileStoreOptions()
	options.ResidentBytes = 32 << 20
	options.MaxRetiredExtents = 256
	if _, err := options.normalized(); err != nil {
		t.Fatalf("retirement-pressure options: %v", err)
	}
	return options
}

// This is the companion to TestFileStoreLongHeldSnapshotCostsBoundedBackpressure:
// keep the retirement bound above the observed cache working set so the held
// snapshot reaches the independent page-cache limit first. The rejected Put
// must not publish or acknowledge its candidate, and releasing the snapshot
// must make that exact candidate retryable without reopening or reseeding.
func TestFileStoreLongHeldSnapshotCachePressureIsFailureAtomic(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-cache-pressure-snapshot-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.MaxRetiredExtents = 1024
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()

	const keys = 16
	body := strings.Repeat("x", 300)
	value := func(round int) []byte {
		if round == 40 {
			// Behind the snapshot the values are stored out of line. An inline
			// row waits in memory and holds no page.
			body = strings.Repeat("x", 9000)
		}
		return fmt.Appendf(nil, `{"round":%d,"v":%q}`, round, body)
	}
	current := make([][]byte, keys)
	for round := range 40 {
		for index := range keys {
			candidate := value(round)
			created, putErr := fs.Put([]byte(fmt.Sprintf("k%02d", index)), candidate)
			if putErr != nil || created != (round == 0) {
				t.Fatalf("warm-up Put round=%d index=%d created=%v err=%v", round, index, created, putErr)
			}
			current[index] = candidate
		}
	}

	pinned, err := fs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()
	var heldPaths [keys]filePrimaryMutationPath
	releasePaths := func() {
		for index := range heldPaths {
			heldPaths[index].Release()
		}
	}
	defer releasePaths()
	closePinned := func() error {
		releasePaths()
		return pinned.Close()
	}
	if pinned.state == nil || pinned.primaryRouter == nil {
		t.Fatal("snapshot did not retain its primary state and router")
	}
	for index := range keys {
		key := []byte(fmt.Sprintf("k%02d", index))
		resident, ok := pinned.primaryRouter.Route(key)
		if !ok {
			t.Fatalf("snapshot route missing row=%d", index)
		}
		if err := fs.acquirePrimaryRoutingPath(
			&heldPaths[index], pinned.state, key, resident,
		); err != nil {
			t.Fatalf("hold snapshot routing path row=%d: %v", index, err)
		}
	}
	// Capture the exact bytes before deliberately exhausting the cache. The
	// resolved paths above keep every root/branch/catalog/tablet/anchor/leaf
	// frame needed by these inline rows resident, so the post-failure snapshot
	// reads below must succeed without allocating a new cache frame.
	snapshotValues := make([][]byte, keys)
	for index := range keys {
		key := []byte(fmt.Sprintf("k%02d", index))
		got, found, readErr := pinned.AppendRaw(nil, key)
		if readErr != nil || !found {
			t.Fatalf("snapshot seed row=%d got=%q found=%v err=%v", index, got, found, readErr)
		}
		snapshotValues[index] = slices.Clone(got)
	}
	for index, want := range snapshotValues {
		if !bytes.Equal(want, current[index]) {
			t.Fatalf("snapshot seed row=%d = %q, want current %q", index, want, current[index])
		}
	}
	verify := func(label string, reader interface {
		AppendRaw([]byte, []byte) ([]byte, bool, error)
	}, expected [][]byte) {
		t.Helper()
		for index, want := range expected {
			got, found, readErr := reader.AppendRaw(nil, []byte(fmt.Sprintf("k%02d", index)))
			if readErr != nil || !found || !bytes.Equal(got, want) {
				t.Fatalf("%s row=%d got=%q found=%v err=%v want=%q", label, index, got, found, readErr, want)
			}
		}
	}
	var failure error
	failedRound, failedIndex := -1, -1
	var failedCandidate []byte
	var beforeFailure, afterFailure Stats
	var beforeFailureState, afterFailureState StateMetrics
	writes := 0
	for round := 40; round < 4000 && failure == nil; round++ {
		for index := range keys {
			candidate := value(round)
			before := fs.Stats()
			beforeState := fs.StateMetrics()
			created, putErr := fs.Put([]byte(fmt.Sprintf("k%02d", index)), candidate)
			if putErr != nil {
				if created {
					t.Fatalf("cache-pressure failure reported created row at round=%d index=%d", round, index)
				}
				failure = putErr
				failedRound, failedIndex = round, index
				failedCandidate = candidate
				beforeFailure = before
				afterFailure = fs.Stats()
				beforeFailureState = beforeState
				afterFailureState = fs.StateMetrics()
				break
			}
			if created {
				t.Fatalf("replacement unexpectedly created row at round=%d index=%d", round, index)
			}
			current[index] = candidate
			writes++
		}
	}
	if failure == nil {
		if closeErr := closePinned(); closeErr != nil {
			t.Fatalf("close snapshot after missing cache pressure: %v", closeErr)
		}
		t.Fatalf("a snapshot pinned for %d writes never reached page-cache pressure", writes)
	}
	if !errors.Is(failure, storeio.ErrPageCachePinned) {
		cache := fs.cache.Stats()
		closeErr := closePinned()
		t.Fatalf("cache-pressure fixture failed after %d writes with %v; state retired=%d/%d max=%d dirty=%d/%d resident=%d/%d snapshot-close=%v", writes, failure, len(fs.primaryVolatileRetired), cap(fs.primaryVolatileRetired), options.MaxRetiredExtents, cache.DirtyBytes, cache.CapacityBytes, cache.ResidentBytes, cache.CapacityBytes, closeErr)
	}
	if len(fs.primaryVolatileRetired) >= options.MaxRetiredExtents {
		closeErr := closePinned()
		t.Fatalf("cache-pressure fixture reached retirement policy first: retained=%d max=%d snapshot-close=%v", len(fs.primaryVolatileRetired), options.MaxRetiredExtents, closeErr)
	}
	if afterFailureState.PublishedGeneration != beforeFailureState.PublishedGeneration ||
		afterFailure.JournalAcks != beforeFailure.JournalAcks ||
		afterFailure.ChainAcks != beforeFailure.ChainAcks ||
		afterFailure.JournalStrictSyncs != beforeFailure.JournalStrictSyncs ||
		afterFailure.JournalStrictRecords != beforeFailure.JournalStrictRecords {
		closeErr := closePinned()
		t.Fatalf("cache-pressure failure published or acknowledged a candidate: before=%+v after=%+v snapshot-close=%v", beforeFailure, afterFailure, closeErr)
	}
	verify("live at cache pressure", fs, current)
	// The paths above keep the snapshot's actual root/leaf frames pinned. Every
	// post-failure read must therefore succeed and match the exact pre-pressure
	// bytes; a cache-capacity error means this resident-path fixture failed to
	// establish its contract.
	for index, want := range snapshotValues {
		key := []byte(fmt.Sprintf("k%02d", index))
		got, found, readErr := pinned.AppendRaw(nil, key)
		if readErr != nil || !found || !bytes.Equal(got, want) {
			closeErr := closePinned()
			t.Fatalf("snapshot at cache pressure row=%d got=%q found=%v err=%v want=%q snapshot-close=%v", index, got, found, readErr, want, closeErr)
		}
	}
	if err := closePinned(); err != nil {
		t.Fatal(err)
	}
	failedKey := []byte(fmt.Sprintf("k%02d", failedIndex))
	created, err := fs.Put(failedKey, failedCandidate)
	if err != nil || created {
		t.Fatalf("identical retry after snapshot release round=%d index=%d created=%v err=%v", failedRound, failedIndex, created, err)
	}
	current[failedIndex] = failedCandidate
	verify("live after release", fs, current)
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	path := file.Name()
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	reopenFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenFile.Close()
	reopened, err := Open(reopenFile, options)
	if err != nil {
		reopenFile.Close()
		t.Fatal(err)
	}
	defer reopened.Close()
	verify("reopen after cache-pressure retry", reopened, current)
}

func TestFileStoreRetirementOverflowNeverAbandonsSpace(t *testing.T) {
	leases, err := storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{MaxLeases: 1})
	if err != nil {
		t.Fatal(err)
	}
	reclaimer, err := storeio.NewExtentReclaimer(
		leases,
		storeio.ExtentReclaimerOptions{MaxRetiredExtents: 1},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := reclaimer.Retire(storeio.FreeExtent{
		Offset: 4096, Length: 4096, RetiredGeneration: 1,
	}); err != nil {
		t.Fatal(err)
	}
	collection := &Table{
		tableResources: tableResources{
			leases:    leases,
			reclaimer: reclaimer,
		},
		tableRetirement: tableRetirement{
			retireScratch: []storeio.FreeExtent{{
				Offset: 8192, Length: 4096, RetiredGeneration: 2,
			}},
		},
	}
	err = collection.absorbRetirementPressure(storeio.ErrRetiredExtentCapacity)
	if !errors.Is(err, storeio.ErrRetiredExtentCapacity) {
		t.Fatalf("overflow = %v, want ErrRetiredExtentCapacity", err)
	}
	for _, want := range []string{"nothing was published", "nothing", "abandoned", "MaxRetiredExtents"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("overflow error %q does not contain %q", err, want)
		}
	}
	if got := reclaimer.Stats().Pending; got != 1 {
		t.Fatalf("pending retirements = %d, want original extent only", got)
	}
}

func TestNeverDurableRetirementOutputRespectsFreeSetRoom(t *testing.T) {
	c := &Table{
		tableFreeLimits: tableFreeLimits{
			freeSetLimit: 3,
		},
		tableRetirement: tableRetirement{
			reusable: []storeio.FreeExtent{
				{Offset: 4096, Length: 4096, RetiredGeneration: 1},
				{Offset: 8192, Length: 4096, RetiredGeneration: 1},
				// A whole-consumed transaction entry disappears in
				// finalizeReusable. Until then the hot-path bound deliberately
				// counts it, avoiding an O(n) live-entry scan per mutation.
				{Offset: 12288, RetiredGeneration: 1},
			},
			freeExtentMaxima:   make([]uint64, storeio.FreeExtentIndexCapacity(3)),
			retirementAbsorbed: make([]storeio.FreeExtent, 1, 4),
		},
	}
	if got := cap(c.neverDurableRetirementOutput()) -
		len(c.neverDurableRetirementOutput()); got != 0 {
		t.Fatalf("output room with two live + one absorbed = %d, want 0", got)
	}
	c.reusable[1].Length = 0
	output := c.neverDurableRetirementOutput()
	if got := cap(output) - len(output); got != 0 {
		t.Fatalf("conservative output room before finalize = %d, want 0", got)
	}
	c.finalizeReusable()
	output = c.neverDurableRetirementOutput()
	if got := cap(output) - len(output); got != 1 {
		t.Fatalf("output room after finalize = %d, want 1", got)
	}
}

// Given any commit that retires pages, when the file is read back, then every
// extent that commit retired is already described there.
//
// This is a belt-and-suspenders ordering guarantee. A retirement is recorded by
// syncFreeLogFor before reserveFileRetirements hands the same list to the
// reclaimer. A full retirement table now refuses the unpublished commit instead
// of forgetting the extents, but recovery must still never observe a committed
// root without the matching retirement metadata.
//
// Provoking overflow directly is not practical in this geometry and that is worth
// knowing: with no reader pinning the floor, reclamation drains the table every
// commit, so it only fills when a single commit retires more pages than the
// whole table holds.
func TestFileStoreRetirementsAreDurableBeforeTheyAreReserved(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-retire-order-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.ResidentBytes = 8 << 20
	options.BufferCount = 1024
	options.MaxRetiredExtents = 1024
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()

	const keys = 20
	checked, retired := 0, 0
	for round := range 6 {
		freeChurnRound(t, fs, keys, round)
		if err := fs.Flush(); err != nil {
			t.Fatal(err)
		}
		// c.retireScratch still holds the last commit's list: it is reset at the
		// start of the next one, which is what makes this observable at all.
		if len(fs.retireScratch) == 0 {
			continue
		}
		durable := freeSetFromFile(t, file.Name(), options.PageSize)
		for _, extent := range fs.retireScratch {
			found := false
			for _, free := range durable {
				if free.Offset <= extent.Offset &&
					extent.Offset+extent.Length <= free.Offset+free.Length {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("round %d retired %+v and the file does not describe it as free; "+
					"the reclaimer is the only record of it, so losing it there loses it",
					round, extent)
			}
			retired++
		}
		checked++
	}
	if checked == 0 || retired == 0 {
		t.Fatalf("%d rounds compared %d retirements, so this proves nothing", checked, retired)
	}
	t.Logf("%d commits, %d retired extents, every one already described by the file "+
		"before the reclaimer was asked to hold it", checked, retired)
}

// Given a segment the store has never read, when a fold is planned, then that
// segment is carried forward untouched rather than rebuilt.
//
// This is the failure lazy residency introduces, and it destroys data rather
// than leaking it. A fold rebuilds a segment from the in-memory set. Memory
// holds nothing for a segment that was never read, so the span the plan computes
// for it is empty, and rebuilding from an empty span publishes an index that no
// longer mentions any of the extents that segment held — a hundred and
// sixty-five of them, silently, at the first fold after an open.
//
// The count check that guards a stale resident segment is what makes this
// sharp: it exists to force a rebuild whenever the published count disagrees
// with what memory holds, and for a non-resident segment it always disagrees.
// So residency has to be consulted before the count, not after.
func TestFreeFoldPlanCarriesUnreadSegmentsForward(t *testing.T) {
	const pageSize = 4096
	perSegment := storeio.FreeImageRecordCapacity(pageSize)
	c := &Table{
		tableFreeLimits: tableFreeLimits{
			freeImagePerPage: perSegment,
			freeIndexPerPage: storeio.FreeIndexRecordCapacity(pageSize),
		},
	}
	// Three segments, each owning a megabyte of offset space so their ranges
	// cannot overlap whatever extents the test puts in them.
	const span = 1 << 20
	const held = 3
	for i := range 3 {
		c.freeSegments = append(c.freeSegments, storeio.FreeSegment{
			Ref: storeio.PageRef{
				Offset: uint64((i + 1) * span), LogicalID: uint64(100 + i), Generation: 3,
				Length: pageSize, Kind: storeio.PageFreeImage,
			},
			FirstOffset: uint64((i+1)*span + pageSize), LargestFree: pageSize, Count: held,
		})
	}
	c.resetFreeDirty()
	// The middle segment was never read, so memory holds none of its extents.
	c.freeResident = []bool{true, false, true}
	c.freeReadBack = []bool{false, false, false}
	// Memory holds the first and last segments only, and the first is dirty.
	live := make([]storeio.FreeExtent, 0, 2*held)
	for _, segment := range []int{0, 2} {
		for i := range held {
			live = append(live, storeio.FreeExtent{
				Offset:            c.freeSegments[segment].FirstOffset + uint64(2*i)*pageSize,
				Length:            pageSize,
				RetiredGeneration: 1,
			})
		}
	}
	c.markFreeDirty(live[0].Offset)
	_ = perSegment

	plan, err := c.planFreeFold(live)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.order) != 3 {
		t.Fatalf("plan publishes %d segments, want 3", len(plan.order))
	}
	if plan.order[1].fresh {
		t.Fatal("the unread segment was rebuilt; memory holds none of its extents, so the " +
			"published index would stop naming all of them")
	}
	if plan.order[1].carried != c.freeSegments[1] {
		t.Fatalf("the unread segment was carried as %+v, want %+v",
			plan.order[1].carried, c.freeSegments[1])
	}
	if plan.order[1].resident {
		t.Fatal("a carried unread segment must stay unread, or the next fold will trust a " +
			"span that does not describe it")
	}
	// The resident dirty segment must still be rebuilt, so the guard has not
	// simply disabled folding.
	if !plan.order[0].fresh {
		t.Fatal("the resident dirty segment was carried forward instead of rebuilt")
	}
	// And the resident clean one whose span matches its count is carried, which
	// is the ordinary case the whole design exists for.
	if plan.order[2].fresh {
		t.Fatal("a resident segment matching its published count was rebuilt anyway")
	}
}
