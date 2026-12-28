package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// TestFileStoreForegroundHolePunchSurvivesCrashReopen destroys every range the
// production durability hook declares free, then opens a copied crash image and
// performs a complete scan. Writing zeros rather than calling the host punch
// primitive makes the proof deterministic on filesystems that do not support
// sparse deallocation: if the candidate union contains one live byte, reopen or
// the scan fails exactly as it would after a real punched hole.
func TestFileStoreForegroundHolePunchSurvivesCrashReopen(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "hole-punch-source.vibe")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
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

	zero := make([]byte, options.PageSize)
	type punchedRange struct{ offset, length uint64 }
	var punched []punchedRange
	var orderingErr error
	attempts := 0
	injectedSecondFailure := errors.New("injected second hole-punch failure")
	collection.holePunch = func(
		file *os.File, offset, length uint64,
	) (bool, error) {
		attempts++
		if collection.freeImageScratchInUse {
			orderingErr = errors.New("hole punch ran while fold scratch was live")
			return true, orderingErr
		}
		if collection.journal != nil &&
			collection.journal.BaseGeneration() <
				collection.committer.DurableGeneration() {
			orderingErr = fmt.Errorf(
				"punch before recycle: journal base=%d durable=%d",
				collection.journal.BaseGeneration(),
				collection.committer.DurableGeneration(),
			)
			return true, orderingErr
		}
		// The first range is really destroyed; the second call then fails. Flush
		// must keep that partial optional success non-poisoning, and the crash copy
		// below must still reopen and scan exactly.
		if attempts == 2 {
			return true, injectedSecondFailure
		}
		for written := uint64(0); written < length; {
			chunk := min(uint64(len(zero)), length-written)
			if _, err := file.WriteAt(
				zero[:chunk], int64(offset+written),
			); err != nil {
				return true, err
			}
			written += chunk
		}
		punched = append(punched, punchedRange{offset, length})
		return true, nil
	}

	const (
		keys   = 48
		rounds = 12
	)
	oracle := make(map[string][]byte, keys)
	for round := range rounds {
		// Force a real fold after punching has already borrowed and reset the
		// same fixed arena. The subsequent crash scan proves that the fold rebuilt
		// its image rather than observing stale live-length state from the hook.
		if round == rounds/2 {
			collection.freeFoldRequired = true
		}
		freeChurnRound(t, collection, keys, round)
		for key := range keys {
			name := fmt.Sprintf("key-%02d", key)
			padding := strings.Repeat("x", 120+(round*37+key*53)%300)
			document := []byte(fmt.Sprintf(
				`{"round":%d,"key":%d,"status":%q,"padding":%q}`,
				round, key,
				[3]string{"active", "idle", "paused"}[(round+key)%3],
				padding,
			))
			canonical, err := vibejson.AppendCanonicalize(nil, document)
			if err != nil {
				t.Fatal(err)
			}
			oracle[name] = canonical
		}
		for key := round % 3; key < keys; key += 3 {
			delete(oracle, fmt.Sprintf("key-%02d", key))
		}
		before := len(punched)
		if err := collection.Flush(); err != nil {
			t.Fatalf("round %d Flush: %v", round, err)
		}
		if delta := len(punched) - before; delta > fileStoreHolePunchSelectedCalls {
			t.Fatalf(
				"round %d punched %d ranges, cap %d",
				round, delta, fileStoreHolePunchSelectedCalls,
			)
		}
	}
	if orderingErr != nil {
		t.Fatal(orderingErr)
	}
	if len(punched) == 0 {
		t.Fatal("churn produced no foreground hole-punch candidates")
	}
	if attempts < 2 {
		t.Fatalf("hole-punch attempts = %d, want at least one success and one transient failure", attempts)
	}
	if collection.holePunchDisabled {
		t.Fatal("transient hole-punch failure permanently disabled reclamation")
	}
	stats := collection.Stats()
	var punchedBytes uint64
	for _, extent := range punched {
		punchedBytes += extent.length
	}
	if stats.HolePunchRanges != uint64(len(punched)) ||
		stats.HolePunchBytes != punchedBytes ||
		stats.HolePunchErrors != 1 || stats.HolePunchUnsupported != 0 {
		t.Fatalf("hole-punch stats = %+v, calls=%d bytes=%d",
			stats, len(punched), punchedBytes)
	}

	// Capture the durable files before clean Close: this is the image a process
	// crash immediately after the foreground deallocation would leave.
	crashPath := filepath.Join(directory, "hole-punch-crash.vibe")
	copyFileForCrash(t, path, crashPath)
	copyFileForCrash(t, path+".rjournal", crashPath+".rjournal")
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}

	crashFile, err := os.OpenFile(crashPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer crashFile.Close()
	reopened, err := Open(crashFile, options)
	if err != nil {
		t.Fatalf("reopen punched crash image: %v", err)
	}
	snapshot, err := reopened.Snapshot()
	if err != nil {
		_ = reopened.Close()
		t.Fatal(err)
	}
	seen := make(map[string][]byte, len(oracle))
	err = snapshot.RangeRaw(func(key, value []byte) error {
		seen[string(key)] = append([]byte(nil), value...)
		return nil
	})
	if closeErr := snapshot.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("scan punched crash image: %v", err)
	}
	if len(seen) != len(oracle) {
		_ = reopened.Close()
		t.Fatalf("scan rows = %d, want %d", len(seen), len(oracle))
	}
	for key, want := range oracle {
		if got, ok := seen[key]; !ok || !bytes.Equal(got, want) {
			_ = reopened.Close()
			t.Fatalf("scan %q = (%q,%v), want %q", key, got, ok, want)
		}
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func testHolePunchDisjointRanges(count int) []storeio.FreeExtent {
	const page = uint64(4 << 10)
	ranges := make([]storeio.FreeExtent, 0, count)
	for pageIndex := uint64(2); len(ranges) < count; pageIndex += 2 {
		ranges = append(ranges, storeio.FreeExtent{
			Offset:            pageIndex * page,
			Length:            page,
			RetiredGeneration: 7,
		})
	}
	return ranges
}

func testHolePunchSchedulerTable(t *testing.T) (*os.File, *Table) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "hole-punch-scheduler-*")
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityAsyncVisible
	options.ResidentBytes = 16 << 20
	options.BufferCount = 2048
	options.MaxRetiredExtents = 4096
	collection, err := Create(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
		return true, nil
	}
	for generation := range 2 {
		if _, err := collection.Put(
			[]byte(fmt.Sprintf("scheduler-seed-%d", generation)),
			[]byte(fmt.Sprintf(`{"generation":%d}`, generation)),
		); err != nil {
			_ = collection.Close()
			_ = file.Close()
			t.Fatal(err)
		}
		if err := collection.Flush(); err != nil {
			_ = collection.Close()
			_ = file.Close()
			t.Fatal(err)
		}
	}
	reclaimer, err := storeio.NewExtentReclaimer(
		collection.leases,
		storeio.ExtentReclaimerOptions{
			MaxRetiredExtents: 4096,
			Epochs:            collection.readEpochs,
		},
	)
	if err != nil {
		_ = collection.Close()
		_ = file.Close()
		t.Fatal(err)
	}
	collection.reclaimer = reclaimer
	clear(collection.retirementAbsorbed)
	collection.retirementAbsorbed = collection.retirementAbsorbed[:0]
	collection.holePunch = nil
	return file, collection
}

func closeSyntheticHolePunchTable(
	t *testing.T, file *os.File, collection *Table,
) {
	t.Helper()
	collection.writer.Lock()
	collection.holePunchDisabled = true
	collection.writer.Unlock()
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreHolePunchFairSourcesAdvanceIndependently(t *testing.T) {
	file, collection := testHolePunchSchedulerTable(t)
	defer closeSyntheticHolePunchTable(t, file, collection)

	state := collection.durableState.Load()
	layout, err := storeio.MutableStoreLayout(state.root.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := uint64(state.root.PageSize)
	const reusableCount = fileStoreHolePunchCandidateRuns + 8
	if cap(collection.reusable) < reusableCount || cap(collection.retirementAbsorbed) == 0 {
		t.Fatalf("scheduler scratch capacities reusable=%d absorbed=%d",
			cap(collection.reusable), cap(collection.retirementAbsorbed))
	}
	reclaimer, err := storeio.NewExtentReclaimer(
		collection.leases,
		storeio.ExtentReclaimerOptions{
			MaxRetiredExtents: 32,
			Epochs:            collection.readEpochs,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	collection.reclaimer = reclaimer
	collection.reusable = collection.reusable[:reusableCount]
	for rank := range collection.reusable {
		collection.reusable[rank] = storeio.FreeExtent{
			Offset: layout.DataStart + uint64(rank*2)*pageSize,
			Length: pageSize, RetiredGeneration: 1,
		}
	}
	pending := storeio.FreeExtent{
		Offset: layout.DataStart + uint64(reusableCount*2+4)*pageSize,
		Length: pageSize, RetiredGeneration: 1,
	}
	if err := reclaimer.RetireBatch([]storeio.FreeExtent{pending}); err != nil {
		t.Fatal(err)
	}
	absorbed := storeio.FreeExtent{
		Offset: pending.Offset + 4*pageSize,
		Length: pageSize, RetiredGeneration: 1,
	}
	collection.retirementAbsorbed = append(
		collection.retirementAbsorbed[:0], absorbed,
	)
	synthetic := *state
	synthetic.fileEnd = absorbed.Offset + absorbed.Length
	collection.durableState.Store(&synthetic)
	collection.holePunchReusableCursor = 0
	collection.holePunchPendingCursor = storeio.PunchableExtentCursor{}
	collection.holePunchAbsorbedCursor = 0
	collection.holePunchCandidateSource = 0
	clear(collection.holePunchCompletions[:])
	clear(collection.holePunchPartials[:])

	var calls []storeio.FreeExtent
	collection.holePunch = func(_ *os.File, offset, length uint64) (bool, error) {
		calls = append(calls, storeio.FreeExtent{Offset: offset, Length: length})
		return true, nil
	}
	collection.writer.Lock()
	err = collection.punchDurableFreeExtentsLocked()
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if len(calls) > fileStoreHolePunchSelectedCalls {
		t.Fatalf("fair pass calls=%d cap=%d", len(calls), fileStoreHolePunchSelectedCalls)
	}
	foundPending, foundAbsorbed := false, false
	for _, call := range calls {
		foundPending = foundPending || call.Offset == pending.Offset
		foundAbsorbed = foundAbsorbed || call.Offset == absorbed.Offset
	}
	if !foundPending || !foundAbsorbed {
		t.Fatalf("fragmented reusable source starved peers: pending=%v absorbed=%v calls=%+v",
			foundPending, foundAbsorbed, calls)
	}
	if collection.holePunchReusableCursor != 0 ||
		collection.holePunchAbsorbedCursor != 1 {
		t.Fatalf("independent cursors reusable=%d absorbed=%d",
			collection.holePunchReusableCursor, collection.holePunchAbsorbedCursor)
	}

	// Removing the completion optimization must not make either completed peer
	// reappear: their source cursors advanced even though reusable stayed pinned.
	clear(collection.holePunchCompletions[:])
	calls = calls[:0]
	collection.writer.Lock()
	err = collection.punchDurableFreeExtentsLocked()
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, call := range calls {
		if call.Offset == pending.Offset || call.Offset == absorbed.Offset {
			t.Fatalf("advanced peer cursor repeated %+v", call)
		}
	}
}

func TestFileStoreHolePunchSoleSourceUsesFullDiscoveryBudget(t *testing.T) {
	file, collection := testHolePunchSchedulerTable(t)
	defer closeSyntheticHolePunchTable(t, file, collection)

	state := collection.durableState.Load()
	layout, err := storeio.MutableStoreLayout(state.root.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := uint64(state.root.PageSize)
	if cap(collection.reusable) < fileStoreHolePunchCandidateWindow {
		t.Fatalf("reusable capacity=%d want=%d",
			cap(collection.reusable), fileStoreHolePunchCandidateWindow)
	}
	collection.reusable = collection.reusable[:fileStoreHolePunchCandidateWindow]
	const identitiesPerRun = fileStoreHolePunchCandidateWindow /
		fileStoreHolePunchCandidateRuns
	for rank := range collection.reusable {
		run := rank / identitiesPerRun
		page := rank % identitiesPerRun
		collection.reusable[rank] = storeio.FreeExtent{
			Offset: layout.DataStart +
				uint64(run*(identitiesPerRun+1)+page)*pageSize,
			Length: pageSize, RetiredGeneration: 1,
		}
	}
	// Corruption in the final identity of run 64 is a deterministic witness that
	// discovery reached both hard ceilings. The former fixed-third partition saw
	// only 342 identities/22 runs and therefore could not observe this entry.
	collection.reusable[len(collection.reusable)-1].Length = 0
	last := collection.reusable[len(collection.reusable)-1]
	synthetic := *state
	synthetic.fileEnd = last.Offset + pageSize
	collection.durableState.Store(&synthetic)
	collection.holePunchReusableCursor = 0
	collection.holePunchPendingCursor = storeio.PunchableExtentCursor{}
	collection.holePunchAbsorbedCursor = 0
	collection.holePunchCandidateSource = 0
	clear(collection.holePunchCompletions[:])
	clear(collection.holePunchPartials[:])

	calls := 0
	collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
		calls++
		return true, nil
	}
	collection.writer.Lock()
	err = collection.punchDurableFreeExtentsLocked()
	collection.writer.Unlock()
	if !errors.Is(err, storeio.ErrFreeLogCorrupt) {
		t.Fatalf("full-window tail validation error=%v", err)
	}
	if calls != 0 {
		t.Fatalf("tail validation issued %d destructive calls", calls)
	}
}

func TestFileStoreHolePunchRedistributesShortPeerQuota(t *testing.T) {
	file, collection := testHolePunchSchedulerTable(t)
	defer closeSyntheticHolePunchTable(t, file, collection)

	state := collection.durableState.Load()
	layout, err := storeio.MutableStoreLayout(state.root.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := uint64(state.root.PageSize)
	const reusableCount = fileStoreHolePunchCandidateWindow - 1
	if cap(collection.reusable) < reusableCount ||
		cap(collection.retirementAbsorbed) == 0 {
		t.Fatalf("scheduler capacities reusable=%d absorbed=%d",
			cap(collection.reusable), cap(collection.retirementAbsorbed))
	}
	collection.reusable = collection.reusable[:reusableCount]
	for rank := range collection.reusable {
		collection.reusable[rank] = storeio.FreeExtent{
			Offset: layout.DataStart + uint64(rank)*pageSize,
			Length: pageSize, RetiredGeneration: 1,
		}
	}
	peer := storeio.FreeExtent{
		Offset: layout.DataStart + uint64(reusableCount+2)*pageSize,
		Length: pageSize, RetiredGeneration: 1,
	}
	collection.retirementAbsorbed = append(
		collection.retirementAbsorbed[:0], peer,
	)
	synthetic := *state
	synthetic.fileEnd = peer.Offset + peer.Length
	collection.durableState.Store(&synthetic)
	collection.holePunchReusableCursor = 0
	collection.holePunchPendingCursor = storeio.PunchableExtentCursor{}
	collection.holePunchAbsorbedCursor = 0
	collection.holePunchCandidateSource = 0
	clear(collection.holePunchCompletions[:])
	clear(collection.holePunchPartials[:])

	peerCalled := false
	collection.holePunch = func(_ *os.File, offset, _ uint64) (bool, error) {
		peerCalled = peerCalled || offset == peer.Offset
		return true, nil
	}
	collection.writer.Lock()
	err = collection.punchDurableFreeExtentsLocked()
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if !peerCalled {
		t.Fatal("short peer was not punched")
	}
	if collection.holePunchReusableCursor != fileStoreHolePunchOffsetSweepDone ||
		collection.holePunchAbsorbedCursor != 1 {
		t.Fatalf("redistributed cursors reusable=%d absorbed=%d",
			collection.holePunchReusableCursor, collection.holePunchAbsorbedCursor)
	}
}

func TestFileStoreHolePunchOversizedIdentityChunksToCompletion(t *testing.T) {
	file, collection := testHolePunchSchedulerTable(t)
	defer closeSyntheticHolePunchTable(t, file, collection)

	state := collection.durableState.Load()
	layout, err := storeio.MutableStoreLayout(state.root.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := uint64(state.root.PageSize)
	parent := storeio.FreeExtent{
		Offset:            layout.DataStart,
		Length:            fileStoreHolePunchSelectedBytes + 3*pageSize,
		RetiredGeneration: 1,
	}
	collection.reusable = append(collection.reusable[:0], parent)
	synthetic := *state
	synthetic.fileEnd = parent.Offset + parent.Length
	collection.durableState.Store(&synthetic)
	collection.holePunchReusableCursor = 0
	collection.holePunchPendingCursor = storeio.PunchableExtentCursor{}
	collection.holePunchAbsorbedCursor = 0
	collection.holePunchCandidateSource = 0
	clear(collection.holePunchCompletions[:])
	clear(collection.holePunchPartials[:])

	var calls []storeio.FreeExtent
	collection.holePunch = func(_ *os.File, offset, length uint64) (bool, error) {
		calls = append(calls, storeio.FreeExtent{Offset: offset, Length: length})
		return true, nil
	}
	for boundary := 0; boundary < 8 &&
		collection.holePunchReusableCursor != fileStoreHolePunchOffsetSweepDone; boundary++ {
		before := len(calls)
		collection.writer.Lock()
		err = collection.punchDurableFreeExtentsLocked()
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		var boundaryBytes uint64
		for _, call := range calls[before:] {
			boundaryBytes += call.Length
		}
		if len(calls)-before > fileStoreHolePunchSelectedCalls ||
			boundaryBytes > fileStoreHolePunchSelectedBytes {
			t.Fatalf("boundary calls=%d bytes=%d", len(calls)-before, boundaryBytes)
		}
		if boundary == 0 && collection.holePunchReusableCursor != 0 {
			t.Fatalf("partial identity advanced cursor=%d",
				collection.holePunchReusableCursor)
		}
	}
	if collection.holePunchReusableCursor != fileStoreHolePunchOffsetSweepDone {
		t.Fatalf("oversized identity did not converge: cursor=%d partial=%+v",
			collection.holePunchReusableCursor, collection.holePunchPartials[0])
	}
	var punched uint64
	next := parent.Offset
	for _, call := range calls {
		if call.Offset != next || call.Length == 0 {
			t.Fatalf("non-contiguous oversized chunks: next=%d call=%+v", next, call)
		}
		next += call.Length
		punched += call.Length
	}
	if punched != parent.Length || collection.holePunchPartials[0] != (fileStoreHolePunchPartial{}) ||
		collection.holePunchSkippedRanges.Load() != 0 {
		t.Fatalf("oversized completion bytes=%d/%d partial=%+v skipped=%d",
			punched, parent.Length, collection.holePunchPartials[0],
			collection.holePunchSkippedRanges.Load())
	}
}

func TestFileStoreHolePunchRecordsPlannerAuthorityExactly(t *testing.T) {
	file, collection := testHolePunchSchedulerTable(t)
	defer closeSyntheticHolePunchTable(t, file, collection)

	current := collection.committer.DurableGeneration()
	if current < 2 {
		t.Fatalf("durable generation=%d, want >=2", current)
	}
	state := collection.durableState.Load()
	layout, err := storeio.MutableStoreLayout(state.root.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := uint64(state.root.PageSize)
	collection.reusable = append(collection.reusable[:0], storeio.FreeExtent{
		Offset: layout.DataStart, RetiredGeneration: 1,
	})
	synthetic := *state
	synthetic.fileEnd = layout.DataStart + pageSize
	collection.durableState.Store(&synthetic)
	collection.holePunchGeneration = 0
	collection.holePunchReusableCursor = 0
	clear(collection.holePunchCompletions[:])

	calls := 0
	collection.holePunch = func(*os.File, uint64, uint64) (bool, error) {
		calls++
		return true, nil
	}
	collection.writer.Lock()
	err = collection.punchNewPhysicalGenerationLocked(current - 1)
	collection.writer.Unlock()
	if !errors.Is(err, storeio.ErrFreeLogCorrupt) ||
		collection.holePunchGeneration != 0 || calls != 0 {
		t.Fatalf("hard planner error=%v authority=%d calls=%d",
			err, collection.holePunchGeneration, calls)
	}
	collection.reusable[0].Length = pageSize
	collection.writer.Lock()
	err = collection.punchNewPhysicalGenerationLocked(current - 1)
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if collection.holePunchGeneration != current || calls != 1 {
		t.Fatalf("recorded authority=%d current=%d calls=%d",
			collection.holePunchGeneration, current, calls)
	}
	collection.writer.Lock()
	err = collection.punchNewPhysicalGenerationLocked(current)
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("same planner authority repeated: calls=%d", calls)
	}
}

func TestFileStoreHolePunchExtentTracksCompletionAndReretirement(
	t *testing.T,
) {
	ranges := testHolePunchDisjointRanges(3)
	collection := &Table{}
	var called []storeio.FreeExtent
	collection.holePunch = func(
		_ *os.File, offset, length uint64,
	) (bool, error) {
		for _, extent := range ranges {
			if extent.Offset == offset && extent.Length == length {
				called = append(called, extent)
				return true, nil
			}
		}
		t.Fatalf("unexpected punch [%d,%d)", offset, offset+length)
		return true, nil
	}

	for _, extent := range ranges {
		if !collection.punchFileStoreExtent(extent) {
			t.Fatalf("initial punch failed for %+v", extent)
		}
	}
	if got := collection.holePunchRanges.Load(); got != uint64(len(ranges)) {
		t.Fatalf("successful ranges = %d, want %d", got, len(ranges))
	}
	for _, extent := range ranges {
		if !collection.punchFileStoreExtent(extent) {
			t.Fatalf("completion hit failed for %+v", extent)
		}
	}
	if got := len(called); got != len(ranges) {
		t.Fatalf("completion cache repeated %d calls", got-len(ranges))
	}

	// Reusing then re-retiring identical physical geometry changes only the
	// generation. Exact completion state must not suppress that new lifetime.
	rereturned := ranges[len(ranges)/2]
	rereturned.RetiredGeneration++
	if !collection.punchFileStoreExtent(rereturned) {
		t.Fatal("higher-generation re-retirement failed")
	}
	if got := len(called); got != len(ranges)+1 {
		t.Fatalf("higher-generation re-retirement calls = %d, want %d", got, len(ranges)+1)
	}
}

func TestFileStoreHolePunchCursorConvergesThroughCompletionCollisions(t *testing.T) {
	const collisionCount = 7
	var bySet [fileStoreHolePunchCompletionSlots][]storeio.FreeExtent
	var ranges []storeio.FreeExtent
	for page := uint64(2); len(ranges) == 0; page += 2 {
		extent := storeio.FreeExtent{
			Offset: page * 4096, Length: 4096, RetiredGeneration: 11,
		}
		set := fileStoreHolePunchCompletionSet(extent)
		bySet[set] = append(bySet[set], extent)
		if len(bySet[set]) == collisionCount {
			ranges = bySet[set]
		}
	}
	collection := &Table{}
	calls := 0
	collection.holePunch = func(_ *os.File, offset, length uint64) (bool, error) {
		calls++
		return true, nil
	}
	cursor := uint64(0)
	for range len(ranges) {
		var candidate [1]storeio.FreeExtent
		window, next := appendHolePunchOffsetWindow(
			candidate[:0], ranges, cursor, 1,
		)
		if len(window) != 1 || !collection.punchFileStoreExtent(window[0]) {
			t.Fatalf("cursor failed at %d with %d candidates", cursor, len(window))
		}
		cursor = next
	}
	if calls != len(ranges) || cursor != fileStoreHolePunchOffsetSweepDone {
		t.Fatalf("collision sweep calls=%d/%d cursor=%d", calls, len(ranges), cursor)
	}
	for range 10 {
		var candidate [1]storeio.FreeExtent
		window, next := appendHolePunchOffsetWindow(
			candidate[:0], ranges, cursor, 1,
		)
		if len(window) != 0 || next != fileStoreHolePunchOffsetSweepDone {
			t.Fatalf("completed collision sweep resumed: len=%d next=%d", len(window), next)
		}
	}
	if calls != len(ranges) {
		t.Fatalf("stable collision sweep repeated %d calls", calls-len(ranges))
	}
}
