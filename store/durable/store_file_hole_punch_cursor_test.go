package durable

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestFileStoreHolePunchFragmentedSourceConvergesAndReretires(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "hole-punch-converges-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Durability = DurabilitySync
	options.ResidentBytes = 16 << 20
	options.BufferCount = 2048
	options.MaxRetiredExtents = 4096
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}

	originalState := collection.durableState.Load()
	originalReusable := append([]storeio.FreeExtent(nil), collection.reusable...)
	if cap(collection.reusable) < 300 {
		_ = collection.Close()
		t.Fatalf("reusable capacity = %d, want at least 300", cap(collection.reusable))
	}
	layout, err := storeio.MutableStoreLayout(originalState.root.PageSize)
	if err != nil {
		_ = collection.Close()
		t.Fatal(err)
	}
	pageSize := uint64(originalState.root.PageSize)
	collection.reusable = collection.reusable[:300]
	for index := range collection.reusable {
		collection.reusable[index] = storeio.FreeExtent{
			Offset: layout.DataStart + uint64(2*index)*pageSize,
			Length: pageSize, RetiredGeneration: 1,
		}
	}
	syntheticState := *originalState
	syntheticState.fileEnd = collection.reusable[len(collection.reusable)-1].Offset + pageSize
	collection.durableState.Store(&syntheticState)
	clear(collection.holePunchCompletions[:])
	collection.holePunchCompletionVictim = 0
	collection.holePunchReusableCursor = 0
	collection.holePunchPendingCursor = storeio.PunchableExtentCursor{}
	collection.holePunchAbsorbedCursor = 0
	collection.holePunchCandidateSource = 0

	var calls []storeio.FreeExtent
	fencedSelections := 0
	collection.holePunchCandidateFenced = func() {
		fencedSelections++
	}
	collection.holePunch = func(_ *os.File, offset, length uint64) (bool, error) {
		for _, extent := range collection.reusable {
			if extent.Offset == offset && extent.Length == length {
				calls = append(calls, extent)
				return true, nil
			}
		}
		t.Fatalf("unexpected punch [%d,%d)", offset, offset+length)
		return true, nil
	}
	punchBoundary := func() {
		t.Helper()
		before := len(calls)
		collection.writer.Lock()
		punchErr := collection.punchDurableFreeExtentsLocked()
		collection.writer.Unlock()
		if punchErr != nil {
			t.Fatal(punchErr)
		}
		if delta := len(calls) - before; delta > fileStoreHolePunchSelectedCalls {
			t.Fatalf("foreground boundary issued %d calls, cap %d",
				delta, fileStoreHolePunchSelectedCalls)
		}
	}

	for range len(collection.reusable) + 8 {
		punchBoundary()
	}
	if len(calls) != len(collection.reusable) {
		t.Fatalf("stable fragmented sweep calls = %d, want %d",
			len(calls), len(collection.reusable))
	}
	converged := len(calls)
	for range 12 {
		punchBoundary()
	}
	if len(calls) != converged {
		t.Fatalf("stable fragmented source repeated %d calls after convergence",
			len(calls)-converged)
	}

	// Simulate reuse followed by a later retirement of the exact same physical
	// geometry. mergeReusable calls this rewind at the first affected offset;
	// the newer generation must not be suppressed by the old exact completion.
	reretired := collection.reusable[17]
	reretired.RetiredGeneration++
	collection.reusable[17] = reretired
	collection.rewindHolePunchReusable(reretired.Offset)
	for range len(collection.reusable) + 8 {
		punchBoundary()
	}
	foundReretired := false
	for _, extent := range calls[converged:] {
		if extent == reretired {
			foundReretired = true
			break
		}
	}
	if !foundReretired {
		t.Fatalf("higher-generation re-retirement was suppressed: %+v", reretired)
	}
	secondConvergence := len(calls)
	for range 12 {
		punchBoundary()
	}
	if len(calls) != secondConvergence {
		t.Fatalf("mutated fragmented source repeated %d calls after convergence",
			len(calls)-secondConvergence)
	}

	collection.writer.Lock()
	clear(collection.reusable)
	collection.reusable = collection.reusable[:len(originalReusable)]
	copy(collection.reusable, originalReusable)
	collection.durableState.Store(originalState)
	collection.holePunch = nil
	collection.holePunchCandidateFenced = nil
	collection.writer.Unlock()
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreHolePunchCoalescedBudgetCursorAndReretirement(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "hole-punch-coalesced-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Durability = DurabilitySync
	options.ResidentBytes = 16 << 20
	options.BufferCount = 2048
	options.MaxRetiredExtents = 4096
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}

	originalState := collection.durableState.Load()
	originalReusable := append([]storeio.FreeExtent(nil), collection.reusable...)
	const (
		runCount    = fileStoreHolePunchCandidateRuns + 2
		pagesPerRun = 3
	)
	identityCount := runCount * pagesPerRun
	if cap(collection.reusable) < identityCount {
		_ = collection.Close()
		t.Fatalf("reusable capacity = %d, want at least %d",
			cap(collection.reusable), identityCount)
	}
	layout, err := storeio.MutableStoreLayout(originalState.root.PageSize)
	if err != nil {
		_ = collection.Close()
		t.Fatal(err)
	}
	pageSize := uint64(originalState.root.PageSize)
	collection.reusable = collection.reusable[:identityCount]
	for run := range runCount {
		runStart := layout.DataStart + uint64(run*(pagesPerRun+1))*pageSize
		for page := range pagesPerRun {
			collection.reusable[run*pagesPerRun+page] = storeio.FreeExtent{
				Offset: runStart + uint64(page)*pageSize,
				Length: pageSize, RetiredGeneration: 1,
			}
		}
	}
	syntheticState := *originalState
	last := collection.reusable[len(collection.reusable)-1]
	syntheticState.fileEnd = last.Offset + last.Length
	collection.durableState.Store(&syntheticState)
	clear(collection.holePunchCompletions[:])
	collection.holePunchCompletionVictim = 0
	collection.holePunchReusableCursor = 0
	collection.holePunchPendingCursor = storeio.PunchableExtentCursor{}
	collection.holePunchAbsorbedCursor = 0
	collection.holePunchCandidateSource = 0

	var calls []storeio.FreeExtent
	fencedSelections := 0
	collection.holePunchCandidateFenced = func() {
		fencedSelections++
	}
	collection.holePunch = func(_ *os.File, offset, length uint64) (bool, error) {
		calls = append(calls, storeio.FreeExtent{Offset: offset, Length: length})
		return true, nil
	}
	punchBoundary := func() {
		t.Helper()
		before := len(calls)
		collection.writer.Lock()
		punchErr := collection.punchDurableFreeExtentsLocked()
		collection.writer.Unlock()
		if punchErr != nil {
			t.Fatal(punchErr)
		}
		if delta := len(calls) - before; delta > fileStoreHolePunchSelectedCalls {
			t.Fatalf("foreground boundary issued %d calls, cap %d",
				delta, fileStoreHolePunchSelectedCalls)
		}
	}

	punchBoundary()
	if len(calls) != fileStoreHolePunchSelectedCalls {
		t.Fatalf("first boundary calls = %d, want %d",
			len(calls), fileStoreHolePunchSelectedCalls)
	}
	if collection.holePunchReusableCursor != 0 {
		t.Fatalf("partial window advanced cursor to %d",
			collection.holePunchReusableCursor)
	}
	for index, call := range calls {
		wantOffset := collection.reusable[index*pagesPerRun].Offset
		if call.Offset != wantOffset || call.Length != pagesPerRun*pageSize {
			t.Fatalf("coalesced call %d = %+v, want offset=%d length=%d",
				index, call, wantOffset, pagesPerRun*pageSize)
		}
	}

	for len(calls) < runCount {
		punchBoundary()
	}
	if collection.holePunchReusableCursor != fileStoreHolePunchOffsetSweepDone {
		t.Fatalf("convergence calls=%d/%d cursor=%d",
			len(calls), runCount, collection.holePunchReusableCursor)
	}
	converged := len(calls)
	punchBoundary()
	if len(calls) != converged {
		t.Fatalf("settled source repeated %d calls", len(calls)-converged)
	}

	// Re-retire the middle identity of the final range. Its physical union has
	// already been punched, but the newer lifetime must rewind inside that union
	// and issue a fresh call rather than being hidden by synthetic completion.
	rerank := (runCount-1)*pagesPerRun + 1
	rereturned := collection.reusable[rerank]
	rereturned.RetiredGeneration++
	collection.reusable[rerank] = rereturned
	collection.rewindHolePunchReusable(rereturned.Offset)
	punchBoundary()
	if len(calls) != converged+1 {
		t.Fatalf("coalesced re-retirement calls = %d, want %d",
			len(calls), converged+1)
	}
	lastCall := calls[len(calls)-1]
	if lastCall.Offset != rereturned.Offset || lastCall.Length != 2*pageSize {
		t.Fatalf("coalesced re-retirement call = %+v, want offset=%d length=%d",
			lastCall, rereturned.Offset, 2*pageSize)
	}
	punchBoundary()
	if len(calls) != converged+1 {
		t.Fatalf("re-retired source repeated %d calls", len(calls)-(converged+1))
	}

	collection.writer.Lock()
	clear(collection.reusable)
	collection.reusable = collection.reusable[:len(originalReusable)]
	copy(collection.reusable, originalReusable)
	collection.durableState.Store(originalState)
	collection.holePunch = nil
	collection.holePunchCandidateFenced = nil
	collection.writer.Unlock()
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreHolePunchPendingPrefixRefetchResumesExactly(t *testing.T) {
	leases, err := storeio.NewGenerationLeases(
		storeio.GenerationLeaseOptions{MaxLeases: 1},
	)
	if err != nil {
		t.Fatal(err)
	}
	reclaimer, err := storeio.NewExtentReclaimer(
		leases, storeio.ExtentReclaimerOptions{MaxRetiredExtents: 512},
	)
	if err != nil {
		t.Fatal(err)
	}
	const (
		runs        = fileStoreHolePunchCandidateRuns + 2
		pagesPerRun = 3
		pageSize    = uint64(4 << 10)
	)
	extents := make([]storeio.FreeExtent, 0, runs*pagesPerRun)
	for run := range runs {
		start := uint64(2+run*(pagesPerRun+1)) * pageSize
		for page := range pagesPerRun {
			extents = append(extents, storeio.FreeExtent{
				Offset: start + uint64(page)*pageSize,
				Length: pageSize, RetiredGeneration: 1,
			})
		}
	}
	if err := reclaimer.RetireBatch(extents); err != nil {
		t.Fatal(err)
	}

	var cursor storeio.PunchableExtentCursor
	window := make([]storeio.FreeExtent, 0, fileStoreHolePunchCandidateWindow)
	fetched, _, _ := reclaimer.AppendPunchableAfter(
		window, 10, 10, cursor, cap(window),
	)
	kept, physicalRanges := fileStoreHolePunchCandidatePrefix(
		fetched, make([]bool, len(fetched)), fileStoreHolePunchCandidateRuns,
	)
	wantKept := fileStoreHolePunchCandidateRuns * pagesPerRun
	if kept != wantKept || physicalRanges != fileStoreHolePunchCandidateRuns {
		t.Fatalf("pending prefix kept=%d ranges=%d, want %d/%d",
			kept, physicalRanges, wantKept, fileStoreHolePunchCandidateRuns)
	}
	// Production discards the over-fetched suffix and refetches exactly the
	// assigned prefix from the old opaque cursor. The returned cursor must then
	// resume at run six, neither revisiting nor skipping an identity.
	assigned, cursor, done := reclaimer.AppendPunchableAfter(
		window[:0], 10, 10, cursor, kept,
	)
	if done || !slices.Equal(assigned, extents[:kept]) {
		t.Fatalf("assigned pending prefix done=%v len=%d want=%d",
			done, len(assigned), kept)
	}
	remainder, _, done := reclaimer.AppendPunchableAfter(
		window[:0], 10, 10, cursor, cap(window),
	)
	if !done || !slices.Equal(remainder, extents[kept:]) {
		t.Fatalf("pending remainder done=%v len=%d want=%d",
			done, len(remainder), len(extents)-kept)
	}
}

func TestFileStoreHolePunchSchedulerOptionalFailuresDoNotPoison(t *testing.T) {
	ranges := testHolePunchDisjointRanges(3)

	t.Run("unsupported disables once", func(t *testing.T) {
		collection := &Table{}
		calls := 0
		collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
			calls++
			return false, nil
		}
		collection.punchFileStoreExtent(ranges[0])
		collection.punchFileStoreExtent(ranges[0])
		if calls != 1 || !collection.holePunchDisabled ||
			collection.holePunchUnsupported.Load() != 1 ||
			collection.holePunchErrors.Load() != 0 {
			t.Fatalf(
				"unsupported state: calls=%d disabled=%v unsupported=%d errors=%d",
				calls, collection.holePunchDisabled,
				collection.holePunchUnsupported.Load(),
				collection.holePunchErrors.Load(),
			)
		}
	})

	t.Run("transient error backs off and recovers", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		collection := &Table{
			holePunchBaseBackoff: 100 * time.Millisecond,
			holePunchNowFn:       func() time.Time { return now },
		}
		injected := errors.New("injected hole-punch failure")
		calls := 0
		collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
			calls++
			return true, injected
		}
		collection.punchFileStoreExtent(ranges[0])
		if calls != 1 || collection.holePunchDisabled ||
			!collection.holePunchInBackoff() ||
			collection.holePunchErrors.Load() != 1 ||
			collection.holePunchRanges.Load() != 0 {
			t.Fatalf(
				"error state: calls=%d disabled=%v inBackoff=%v errors=%d successes=%d",
				calls, collection.holePunchDisabled, collection.holePunchInBackoff(),
				collection.holePunchErrors.Load(),
				collection.holePunchRanges.Load(),
			)
		}
		// While within backoff window, further attempts are skipped with no syscall.
		collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
			calls++
			return true, nil
		}
		collection.punchFileStoreExtent(ranges[0])
		if calls != 1 || collection.holePunchRanges.Load() != 0 {
			t.Fatalf("backoff skipped state: calls=%d successes=%d",
				calls, collection.holePunchRanges.Load())
		}
		// Once backoff elapses, the next write-path call retries and recovers.
		now = now.Add(150 * time.Millisecond)
		collection.punchFileStoreExtent(ranges[0])
		if calls != 2 || collection.holePunchRanges.Load() != 1 ||
			collection.holePunchConsecutiveErrors != 0 ||
			collection.holePunchInBackoff() {
			t.Fatalf("recovered state: calls=%d successes=%d errs=%d inBackoff=%v",
				calls, collection.holePunchRanges.Load(),
				collection.holePunchConsecutiveErrors, collection.holePunchInBackoff())
		}
	})
}

func TestFileStorePinnedSnapshotNarrowsForegroundHolePunch(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "hole-punch-reader-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Durability = DurabilitySync
	options.ResidentBytes = 16 << 20
	options.BufferCount = 2048
	options.MaxRetiredExtents = 4096
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := collection.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	}()

	type punchedRange struct{ offset, length uint64 }
	var punched []punchedRange
	collection.holePunch = func(
		_ *os.File, offset, length uint64,
	) (bool, error) {
		punched = append(punched, punchedRange{offset, length})
		return true, nil
	}
	for round := range 6 {
		freeChurnRound(t, collection, 32, round)
		if err := collection.Flush(); err != nil {
			t.Fatalf("warmup Flush %d: %v", round, err)
		}
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	pinnedGeneration := snapshot.Generation()
	defer snapshot.Close()

	freeChurnRound(t, collection, 32, 6)

	// Forget prior successful syscalls so this pass must revisit the already-safe
	// reusable set. The active snapshot must narrow only pending candidates; it
	// must not veto the pass as a whole.
	clear(collection.holePunchCompletions[:])
	collection.holePunchCompletionVictim = 0
	punched = punched[:0]
	if err := collection.Flush(); err != nil {
		t.Fatalf("Flush with pinned snapshot: %v", err)
	}
	if len(punched) == 0 {
		t.Fatal("pinned snapshot vetoed every older-safe hole-punch candidate")
	}
	readerReachable := collection.reclaimer.AppendPending(nil)
	readerReachable = slices.DeleteFunc(readerReachable, func(extent storeio.FreeExtent) bool {
		return extent.RetiredGeneration < pinnedGeneration
	})
	if len(readerReachable) == 0 {
		t.Fatal("Flush lost every reader-reachable retirement")
	}
	for _, call := range punched {
		callEnd := call.offset + call.length
		for _, pinned := range readerReachable {
			pinnedEnd := pinned.Offset + pinned.Length
			if call.offset < pinnedEnd && pinned.Offset < callEnd {
				t.Fatalf(
					"punched reader-reachable extent: call=[%d,%d) pinned=%+v snapshotGeneration=%d",
					call.offset, callEnd, pinned, pinnedGeneration,
				)
			}
		}
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreHolePunchFailureIsOptionalAtFlush(t *testing.T) {
	for _, test := range []struct {
		name        string
		unsupported bool
	}{
		{name: "filesystem error"},
		{name: "unsupported", unsupported: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "hole-punch-optional-*")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			options := testFileStoreOptions()
			options.Durability = DurabilitySync
			options.ResidentBytes = 16 << 20
			options.BufferCount = 2048
			options.MaxRetiredExtents = 4096
			collection, err := Create(file, options)
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			injected := errors.New("injected filesystem deallocation failure")
			collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
				calls++
				if test.unsupported {
					return false, nil
				}
				return true, injected
			}
			for round := 0; round < 10 && calls == 0; round++ {
				freeChurnRound(t, collection, 24, round)
				if err := collection.Flush(); err != nil {
					t.Fatalf("Flush surfaced optional failure: %v", err)
				}
			}
			if calls == 0 {
				t.Fatal("churn produced no hole-punch attempt")
			}
			if failure := collection.PersistenceError(); failure != nil {
				t.Fatalf("optional failure poisoned table: %v", failure)
			}
			callsAfterFailure := calls
			if _, err := collection.Put(
				[]byte("still-writable"), []byte(`{"ok":true}`),
			); err != nil {
				t.Fatalf("mutation after optional failure: %v", err)
			}
			if err := collection.Flush(); err != nil {
				t.Fatalf("Flush after optional failure: %v", err)
			}
			if test.unsupported {
				if calls != callsAfterFailure || !collection.holePunchDisabled {
					t.Fatalf(
						"unsupported disable state: calls=%d before=%d disabled=%v",
						calls, callsAfterFailure, collection.holePunchDisabled,
					)
				}
				if collection.holePunchUnsupported.Load() != 1 {
					t.Fatalf("unsupported count = %d, want 1",
						collection.holePunchUnsupported.Load())
				}
			} else {
				if calls != callsAfterFailure || collection.holePunchDisabled || !collection.holePunchInBackoff() {
					t.Fatalf(
						"transient backoff state: calls=%d before=%d disabled=%v inBackoff=%v",
						calls, callsAfterFailure, collection.holePunchDisabled, collection.holePunchInBackoff(),
					)
				}
				if collection.holePunchErrors.Load() != 1 {
					t.Fatalf("error count = %d, want 1",
						collection.holePunchErrors.Load())
				}
			}
			// Close takes the same bounded foreground path and must remain
			// best-effort under the injected failure too.
			if err := collection.Close(); err != nil {
				t.Fatalf("Close surfaced optional failure: %v", err)
			}
		})
	}
}

func TestFileStoreHolePunchCandidatePreparationIsFixedWindow(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "hole-punch-window-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Durability = DurabilityAsyncVisible
	options.ResidentBytes = 16 << 20
	options.BufferCount = 2048
	options.MaxRetiredExtents = 4096
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	selectionChecks := 0
	var fenceOrderingErr error
	collection.holePunchCandidateFenced = func() {
		selectionChecks++
		if !collection.readEpochs.Diverted() {
			fenceOrderingErr = errors.New(
				"candidate selection ran without direct-reader fence",
			)
			return
		}
		if collection.snapshotGate.TryRLock() {
			collection.snapshotGate.RUnlock()
			fenceOrderingErr = errors.New(
				"candidate selection ran without snapshot gate",
			)
		}
	}

	originalState := collection.durableState.Load()
	originalReusableLen := len(collection.reusable)
	if cap(collection.reusable) < fileStoreHolePunchCandidateWindow+1 {
		_ = collection.Close()
		t.Fatalf("reusable capacity = %d, want at least %d",
			cap(collection.reusable), fileStoreHolePunchCandidateWindow+1)
	}
	layout, err := storeio.MutableStoreLayout(originalState.root.PageSize)
	if err != nil {
		_ = collection.Close()
		t.Fatal(err)
	}
	pageSize := uint64(originalState.root.PageSize)
	collection.reusable = collection.reusable[:fileStoreHolePunchCandidateWindow+1]
	for index := range collection.reusable {
		collection.reusable[index] = storeio.FreeExtent{
			Offset: layout.DataStart + uint64(index)*pageSize,
			Length: pageSize, RetiredGeneration: 1,
		}
	}
	// The first fixed window is one physically adjacent range. A corrupt entry
	// immediately after it proves that candidate preparation coalesces the
	// bounded prefix without copying, sorting, or validating the unbounded tail.
	collection.reusable[fileStoreHolePunchCandidateWindow].Length = 0
	syntheticState := *originalState
	syntheticState.fileEnd = collection.reusable[len(collection.reusable)-1].Offset + pageSize
	collection.durableState.Store(&syntheticState)

	calls := 0
	var calledOffset, calledLength uint64
	collection.holePunch = func(
		_ *os.File, offset, length uint64,
	) (bool, error) {
		if collection.readEpochs.Diverted() {
			fenceOrderingErr = errors.New(
				"hole-punch syscall ran under direct-reader fence",
			)
			return true, fenceOrderingErr
		}
		if !collection.snapshotGate.TryRLock() {
			fenceOrderingErr = errors.New(
				"hole-punch syscall ran under snapshot gate",
			)
			return true, fenceOrderingErr
		}
		collection.snapshotGate.RUnlock()
		calls++
		calledOffset, calledLength = offset, length
		return true, nil
	}
	collection.writer.Lock()
	err = collection.punchDurableFreeExtentsLocked()
	collection.writer.Unlock()
	if err != nil {
		t.Fatalf("first bounded pass: %v", err)
	}
	if fenceOrderingErr != nil {
		t.Fatal(fenceOrderingErr)
	}
	if selectionChecks != 1 {
		t.Fatalf("fenced candidate selections = %d, want 1", selectionChecks)
	}
	if calls != 1 {
		t.Fatalf("first bounded adjacent pass calls = %d, want 1", calls)
	}
	if calledOffset != layout.DataStart ||
		calledLength != uint64(fileStoreHolePunchCandidateWindow)*pageSize {
		t.Fatalf("coalesced call = [%d,%d), want [%d,%d)",
			calledOffset, calledOffset+calledLength, layout.DataStart,
			layout.DataStart+uint64(fileStoreHolePunchCandidateWindow)*pageSize)
	}
	firstCalls := calls
	collection.writer.Lock()
	err = collection.punchDurableFreeExtentsLocked()
	collection.writer.Unlock()
	if !errors.Is(err, storeio.ErrFreeLogCorrupt) {
		t.Fatalf("second rotating window error = %v, want %v",
			err, storeio.ErrFreeLogCorrupt)
	}
	if calls != firstCalls {
		t.Fatalf("validation issued destructive calls: before=%d after=%d",
			firstCalls, calls)
	}
	if fenceOrderingErr != nil {
		t.Fatal(fenceOrderingErr)
	}
	if selectionChecks != 2 {
		t.Fatalf("fenced candidate selections = %d, want 2", selectionChecks)
	}

	collection.writer.Lock()
	clear(collection.reusable[originalReusableLen:])
	collection.reusable = collection.reusable[:originalReusableLen]
	collection.durableState.Store(originalState)
	collection.holePunchCandidateFenced = nil
	collection.writer.Unlock()
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreAsyncAndChainFenceForegroundHolePunchHooks(t *testing.T) {
	for _, test := range []struct {
		name       string
		chainFence bool
		close      bool
	}{
		{name: "async flush"},
		{name: "chain-fence flush", chainFence: true},
		{name: "async close", close: true},
		{name: "chain-fence close", chainFence: true, close: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "hole-punch-lane-*")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			options := testFileStoreOptions()
			options.Durability = DurabilityAsyncVisible
			options.ResidentBytes = 16 << 20
			options.BufferCount = 2048
			options.MaxRetiredExtents = 4096
			collection, err := Create(file, options)
			if err != nil {
				t.Fatal(err)
			}
			if test.chainFence {
				if err := collection.Close(); err != nil {
					t.Fatal(err)
				}
				options.Durability = DurabilitySync
				collection, err = Open(file, options)
				if err != nil {
					t.Fatal(err)
				}
				if !collection.chainFenceSync() {
					_ = collection.Close()
					t.Fatal("async-created store did not reopen on chain-fence sync lane")
				}
			}
			if collection.journalEnabled() {
				_ = collection.Close()
				t.Fatal("async/chain-fence lane unexpectedly opened a journal")
			}

			originalState := collection.durableState.Load()
			originalReusableLen := len(collection.reusable)
			if cap(collection.reusable) == 0 {
				_ = collection.Close()
				t.Fatal("no reusable candidate storage")
			}
			layout, err := storeio.MutableStoreLayout(originalState.root.PageSize)
			if err != nil {
				_ = collection.Close()
				t.Fatal(err)
			}
			pageSize := uint64(originalState.root.PageSize)
			collection.reusable = collection.reusable[:originalReusableLen+1]
			collection.reusable[originalReusableLen] = storeio.FreeExtent{
				Offset: layout.DataStart, Length: pageSize,
				RetiredGeneration: originalState.root.Generation,
			}
			syntheticState := *originalState
			syntheticState.fileEnd = max(
				syntheticState.fileEnd, layout.DataStart+pageSize,
			)
			collection.durableState.Store(&syntheticState)

			calls := 0
			var orderingErr error
			collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
				if collection.writer.TryLock() {
					collection.writer.Unlock()
					orderingErr = errors.New("hole punch ran without writer lock")
					return true, orderingErr
				}
				state := collection.durableState.Load()
				durable := collection.committer.DurableGeneration()
				if state == nil || state.root.Generation < durable ||
					collection.committer.FallbackGeneration() == 0 {
					orderingErr = fmt.Errorf(
						"unsettled hook state=%v durable=%d fallback=%d",
						state, durable, collection.committer.FallbackGeneration(),
					)
					return true, orderingErr
				}
				calls++
				return true, nil
			}

			if test.close {
				if err := collection.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := collection.Flush(); err != nil {
					_ = collection.Close()
					t.Fatal(err)
				}
				collection.writer.Lock()
				clear(collection.reusable[originalReusableLen:])
				collection.reusable = collection.reusable[:originalReusableLen]
				collection.durableState.Store(originalState)
				collection.writer.Unlock()
				if err := collection.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if orderingErr != nil {
				t.Fatal(orderingErr)
			}
			if calls != 1 {
				t.Fatalf("foreground hook calls = %d, want 1", calls)
			}
		})
	}
}
