package durable

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// freeSetFromFile replays the durable free set from the bytes on disk, by hand.
//
// It deliberately shares no code with ReplayFreeLog: the mirror invariant is
// that the set the store holds in memory and the set the file describes are the
// same set, and an assertion built on the same traversal the writer trusts
// would pass whenever both are wrong together, which is precisely the case that
// corrupts. A map keyed by offset with last-record-wins is the definition of
// what a chain means, stated independently of how the store applies it.
func freeSetFromFile(t *testing.T, path string, pageSize int) []storeio.FreeExtent {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(file)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	root, state, _, err := storeio.RecoverInlineStateRoot(
		file, bootstrap.PageSize, make([]byte, bootstrap.MaxPageSize),
	)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	external := root.FreeDelta.ExternalPrev()
	if external == (storeio.PageRef{}) && root.FreeDelta.IndexHead() == (storeio.PageRef{}) &&
		root.FreeDelta.Len() == 0 {
		return nil
	}
	readPage := func(offset uint64, length uint32) []byte {
		page := make([]byte, length)
		if _, err := file.ReadAt(page, int64(offset)); err != nil {
			t.Fatalf("read page at %d: %v", offset, err)
		}
		return page
	}
	var chain [][]storeio.FreeDelta
	indexHead := root.FreeDelta.IndexHead()
	for ref := external; ref != (storeio.PageRef{}); {
		view, openErr := storeio.OpenFreeDeltaPage(
			readPage(ref.Offset, ref.Length), root.FileEnd, state.NextLogicalID,
		)
		if openErr != nil {
			t.Fatalf("open delta at %d: %v", ref.Offset, openErr)
		}
		records := make([]storeio.FreeDelta, view.Len())
		for i := range records {
			records[i], _ = view.DeltaAt(i)
		}
		chain = append(chain, records)
		ref = view.Prev()
		if len(chain) > storeio.FreeLogMaxChainPages {
			t.Fatalf("delta chain exceeds %d pages", storeio.FreeLogMaxChainPages)
		}
	}
	// Walk the index chain from its newest page back, collecting segments, then
	// read every segment. This deliberately re-derives the traversal rather than
	// calling the store's: a mirror assertion built on the writer's own walk
	// passes whenever both are wrong together.
	var segments []storeio.FreeSegment
	for ref := indexHead; ref != (storeio.PageRef{}); {
		view, openErr := storeio.OpenFreeIndexPage(readPage(ref.Offset, ref.Length), root.FileEnd, state.NextLogicalID)
		if openErr != nil {
			t.Fatalf("open index at %d: %v", ref.Offset, openErr)
		}
		page := make([]storeio.FreeSegment, view.Len())
		for i := range page {
			page[i], _ = view.SegmentAt(i)
		}
		segments = append(page, segments...)
		ref = view.Prev()
		if len(segments) > storeio.FreeLogMaxIndexPages*storeio.FreeIndexRecordCapacity(uint32(pageSize)) {
			t.Fatalf("index names more than %d segments", len(segments))
		}
	}
	final := make(map[uint64]storeio.FreeExtent)
	for _, segment := range segments {
		view, openErr := storeio.OpenFreeImagePage(
			readPage(segment.Ref.Offset, segment.Ref.Length), root.FileEnd, state.NextLogicalID)
		if openErr != nil {
			t.Fatalf("open segment at %d: %v", segment.Ref.Offset, openErr)
		}
		for i := range view.Len() {
			extent, _ := view.ExtentAt(i)
			final[extent.Offset] = extent
		}
	}
	for i := len(chain) - 1; i >= 0; i-- {
		for _, delta := range chain[i] {
			if delta.Op == storeio.FreeOpDelete {
				delete(final, delta.Extent.Offset)
				continue
			}
			final[delta.Extent.Offset] = delta.Extent
		}
	}
	for i := 0; i < root.FreeDelta.Len(); i++ {
		delta, _ := root.FreeDelta.DeltaAt(i)
		if delta.Op == storeio.FreeOpDelete {
			delete(final, delta.Extent.Offset)
			continue
		}
		final[delta.Extent.Offset] = delta.Extent
	}
	out := make([]storeio.FreeExtent, 0, len(final))
	for _, extent := range final {
		out = append(out, extent)
	}
	slices.SortFunc(out, func(a, b storeio.FreeExtent) int {
		switch {
		case a.Offset < b.Offset:
			return -1
		case a.Offset > b.Offset:
			return 1
		default:
			return 0
		}
	})
	return out
}

// assertFreeSetMirror checks the invariant every commit must preserve: the free
// set replayed from disk equals the one the allocator is about to hand out from.
// A drift in either direction is a bug, but they are not equally bad — a
// durable set larger than the in-memory one advertises live space — so the
// comparison is exact rather than one-sided.
// It reports how many extents it compared, or -1 when there was nothing to
// compare, so a caller can prove the assertion was not vacuous.
func assertFreeSetMirror(t *testing.T, fs *Table, context string) int {
	t.Helper()
	if !fs.freeLoaded {
		// Nothing has been replayed yet, so the in-memory set is not a claim
		// about the file and there is nothing to compare it against.
		return -1
	}
	if err := fs.flushPhysicalForTest(); err != nil {
		t.Fatalf("%s: physical flush: %v", context, err)
	}
	durable := freeSetFromFile(t, fs.file.Name(), fs.options.PageSize)
	// The durable set is the whole free set, reusable and fenced alike: a
	// retirement is written down by the commit that makes it, and only the
	// generation stamp says who may take it. Comparing against c.reusable alone
	// would have to tolerate a durable set larger than memory, which is exactly
	// the direction that advertises live space, so the fenced half is added back
	// instead of the comparison being loosened.
	memory := append(append([]storeio.FreeExtent(nil), fs.reusable...),
		fs.reclaimer.AppendPending(nil)...)
	// Exact never-durable retirements have already been removed from the
	// reclaimer, but intentionally wait in this bounded handoff until the next
	// allocator refresh merges them into reusable. They remain part of the
	// authoritative in-memory free set throughout that interval.
	memory = append(memory, fs.retirementAbsorbed...)
	slices.SortFunc(memory, func(a, b storeio.FreeExtent) int {
		switch {
		case a.Offset < b.Offset:
			return -1
		case a.Offset > b.Offset:
			return 1
		default:
			return 0
		}
	})
	if len(durable) != len(memory) {
		t.Fatalf("%s: durable free set has %d extents %+v, memory has %d %+v",
			context, len(durable), durable, len(memory), memory)
	}
	for i := range memory {
		if durable[i] != memory[i] {
			t.Fatalf("%s: free extent %d = durable %+v, memory %+v",
				context, i, durable[i], memory[i])
		}
	}
	assertFreeSetDisjointFromRoots(t, fs, durable, context)
	return len(durable)
}

// assertFreeSetDisjointFromRoots is the cheap half of the disjointness
// invariant: the pages the store cannot function without must never be inside
// advertised free space. The exhaustive half is
// TestFileStoreFreeSpaceHoldsNothingReachable, which overwrites every free byte
// and demands the store still reads.
func assertFreeSetDisjointFromRoots(t *testing.T, fs *Table, free []storeio.FreeExtent, context string) {
	t.Helper()
	state := fs.state.Load()
	roots := []struct {
		name string
		ref  storeio.PageRef
	}{
		{"primary root", state.root.PrimaryRoot},
		{"exact index root", state.root.ExactIndexRoot},
		{"page catalog head", state.root.PageCatalogHead},
		{"free log head", state.freeHead},
	}
	for _, segment := range fs.freeSegments {
		roots = append(roots, struct {
			name string
			ref  storeio.PageRef
		}{"free image segment", segment.Ref})
	}
	for _, page := range fs.freeIndexPages {
		roots = append(roots, struct {
			name string
			ref  storeio.PageRef
		}{"free index page", page})
	}
	for _, page := range fs.freeDeltaPages {
		roots = append(roots, struct {
			name string
			ref  storeio.PageRef
		}{"free delta page", page})
	}
	for _, root := range roots {
		if root.ref == (storeio.PageRef{}) {
			continue
		}
		end := root.ref.Offset + uint64(root.ref.Length)
		for _, extent := range free {
			if root.ref.Offset < extent.Offset+extent.Length && extent.Offset < end {
				t.Fatalf("%s: %s at [%d,%d) overlaps free extent %+v",
					context, root.name, root.ref.Offset, end, extent)
			}
		}
	}
}

// freeChurnRound rewrites every key and then deletes a rotating third of them.
// The rotation matters: a workload that touches one key retires a near-constant
// handful of extents per commit, which the old one-edit-per-commit free tree
// could keep up with, so it never exhibited the loss this change exists to fix.
func freeChurnRound(t *testing.T, fs *Table, keys, round int) {
	t.Helper()
	for key := range keys {
		padding := strings.Repeat("x", 120+(round*37+key*53)%300)
		doc := fmt.Sprintf(`{"round":%d,"key":%d,"status":%q,"padding":%q}`,
			round, key, [3]string{"active", "idle", "paused"}[(round+key)%3], padding)
		if _, err := fs.Put([]byte(fmt.Sprintf("key-%02d", key)), []byte(doc)); err != nil {
			t.Fatalf("round %d put %d: %v", round, key, err)
		}
	}
	for key := round % 3; key < keys; key += 3 {
		if _, err := fs.Delete([]byte(fmt.Sprintf("key-%02d", key))); err != nil {
			t.Fatalf("round %d delete %d: %v", round, key, err)
		}
	}
}

func TestForegroundReclaimServicesOneCompleteWindow(t *testing.T) {
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	options.CheckpointStrength = CheckpointFilesystem
	options.MaxRetiredExtents = max(
		options.MaxRetiredExtents, 2*freeReclaimBatch,
	)
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), 128, options,
	)
	key := []byte(templateHeavyOverlayKey(20))

	// Two physical publications move both alternate roots beyond generation
	// one, making the synthetic generation-one retirements below eligible.
	for revision := range 2 {
		value := fmt.Appendf(nil, `{"revision":%d}`, revision)
		if created, err := coll.Put(key, value); err != nil || created {
			t.Fatalf("priming Put %d = %v,%v", revision, created, err)
		}
		if err := coll.flushPhysicalForTest(); err != nil {
			t.Fatalf("priming Flush %d: %v", revision, err)
		}
	}
	if floor := coll.committer.FallbackGeneration(); floor <= 1 {
		t.Fatalf("fallback generation = %d, want > 1", floor)
	}

	coll.writer.Lock()
	defer coll.writer.Unlock()

	// Model one wide checkpoint's retirement pressure without building a giant
	// corpus. The next transaction's foreground refresh must remove exactly its
	// fixed batch even though more work remains, proving both progress and
	// bounded cost. These extents sit beyond the selected FileEnd and are never
	// consumed or persisted; the table is closed immediately after the
	// assertion.
	const extra = 17
	extents := make([]storeio.FreeExtent, freeReclaimBatch+extra)
	offset := coll.state.Load().fileEnd + uint64(coll.options.PageSize)
	for index := range extents {
		extents[index] = storeio.FreeExtent{
			Offset:            offset + uint64(index*coll.options.PageSize),
			Length:            uint64(coll.options.PageSize),
			RetiredGeneration: 1,
		}
	}
	if err := coll.reclaimer.RetireBatch(extents); err != nil {
		t.Fatalf("seed retirements: %v", err)
	}
	before := coll.reclaimer.Stats().Pending
	if err := coll.refreshReusableFor(
		coll.state.Load(), coll.options.maxTransactionPages,
		coll.freeFoldLimit,
	); err != nil {
		t.Fatalf("foreground refresh: %v", err)
	}
	after := coll.reclaimer.Stats().Pending
	if got := before - after; got != freeReclaimBatch {
		t.Fatalf("foreground reclaimed extents = %d, want bounded window %d (pending %d -> %d)",
			got, freeReclaimBatch, before, after)
	}
	// Adjacent reclaimed extents are the maximum-delta coalescing shape: every
	// old offset is deleted and the combined low offset is reset. One ordinary
	// reclaim window must retain that complete diff without taking the
	// repeated-abort whole-image fallback.
	if coll.freeFoldRequired {
		t.Fatal("one bounded reclaim pulse overflowed pending-delta scratch")
	}
	if got := len(coll.freePending); got == 0 || got > freePendingCapacity {
		t.Fatalf("coalescing reclaim deltas = %d, want (0,%d]",
			got, freePendingCapacity)
	}
}

// Given the same logical content written in one session and across many
// close/reopen cycles, when the files are compared, then the multi-session file
// exceeds the single-session one by no more than the extents each Close was
// still holding back for the alternate recovery root.
//
// This is the headline defect. Extents reclaimed past the first lived only in
// memory, because a commit could persist exactly one free-tree edit, so every
// restart abandoned the rest: identical write volume cost 6.3 MiB in one
// session and 23.9 MiB across eight. The workload has to touch many keys — a
// single hot key retires few enough extents per commit that one edit keeps up,
// and the loss never appears.
//
// The bound is calibrated from physical recovery geometry rather than a ratio.
// The wider row overlay makes Close one complete primary cut: for this asserted
// one-leaf workload, one maximum leaf plus four bucket-local parent levels and
// the global catalog root. The alternate-root recovery window may retain two
// such cuts. It may not grow once those two generations settle, and already
// accepted free extents must still survive every restart.
func TestFileStoreFreeSetSurvivesRestartsWithoutGrowingTheFile(t *testing.T) {
	const (
		keys                       = 48
		rounds                     = 8
		sessions                   = 8
		recoveryGenerations        = 2
		primaryParentsAndRootPages = 5
	)
	options := testFileStoreOptions()
	options.ResidentBytes = 8 << 20
	options.BufferCount = 1024
	options.MaxRetiredExtents = 4096

	single, err := os.CreateTemp(t.TempDir(), "free-restart-single-*")
	if err != nil {
		t.Fatal(err)
	}
	defer single.Close()
	oneSession, err := Create(single, options)
	if err != nil {
		t.Fatal(err)
	}
	for round := range rounds {
		freeChurnRound(t, oneSession, keys, round)
	}
	router := oneSession.primaryRouter.Load()
	if router == nil {
		t.Fatal("restart-growth fixture has no primary router")
	}
	if router.Len() != 1 {
		t.Fatalf("restart-growth fixture routed across %d leaves, want exactly one",
			router.Len())
	}
	if err := oneSession.Close(); err != nil {
		t.Fatal(err)
	}
	singleSize := fileSizeOf(t, single.Name())

	split, err := os.CreateTemp(t.TempDir(), "free-restart-split-*")
	if err != nil {
		t.Fatal(err)
	}
	defer split.Close()
	created, err := Create(split, options)
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}
	abandoned := uint64(0)
	settledSplitSize := int64(0)
	for round := range sessions {
		session, openErr := Open(split, options)
		if openErr != nil {
			t.Fatalf("session %d open: %v", round, openErr)
		}
		freeChurnRound(t, session, keys, round)
		assertFreeSetMirror(t, session, fmt.Sprintf("session %d", round))
		abandoned += session.Stats().PendingRetiredBytes
		if err := session.Close(); err != nil {
			t.Fatalf("session %d close: %v", round, err)
		}
		size := fileSizeOf(t, split.Name())
		if round == recoveryGenerations {
			settledSplitSize = size
		} else if round > recoveryGenerations && size != settledSplitSize {
			t.Fatalf("session %d grew the settled split file from %d to %d bytes",
				round, settledSplitSize, size)
		}
	}
	splitSize := fileSizeOf(t, split.Name())

	// Each recovery generation can retain one maximum leaf plus the four
	// per-bucket parents and the global catalog root. The allowance is independent
	// of session count; the explicit plateau assertion above rejects a store that
	// merely remains below a generous final-size ceiling while leaking per open.
	recoveryBytes := uint64(recoveryGenerations) *
		(uint64(options.MaxPageSize) +
			primaryParentsAndRootPages*uint64(options.PageSize))
	allowance := abandoned + recoveryBytes
	t.Logf("one session = %d bytes, %d sessions = %d bytes, excess %d, allowance %d "+
		"(%d bytes of extents were still fenced across the eight Closes)",
		singleSize, sessions, splitSize, splitSize-singleSize, allowance, abandoned)
	if uint64(splitSize) > uint64(singleSize)+allowance {
		t.Fatalf("%d sessions produced %d bytes against %d for one session, an excess of %d "+
			"that the %d bytes fenced at Close cannot account for",
			sessions, splitSize, singleSize, splitSize-singleSize, abandoned)
	}
}

func fileSizeOf(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// Given a store whose advertised free space is overwritten byte for byte with
// garbage, when it is reopened, then every document and index answer
// is unchanged.
//
// This is the disjointness invariant stated as the failure it prevents rather
// than as a traversal: if any free extent overlapped a page reachable from the
// published root — a directory node, a document, an overflow piece, a posting
// list, a float64 stripe, the state root, or the free log's own pages — the
// overwrite destroys it and the reopen cannot answer. Asserting it this way
// covers every page kind, including the ones a hand-written walker would forget.
func TestFileStoreFreeSpaceHoldsNothingReachable(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-disjoint-*")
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
	const keys = 48
	for round := range 6 {
		freeChurnRound(t, fs, keys, round)
	}
	expected := make(map[string]string, keys)
	for key := range keys {
		name := fmt.Sprintf("key-%02d", key)
		value, ok, getErr := fs.AppendRaw(nil, []byte(name))
		if getErr != nil {
			t.Fatal(getErr)
		}
		if ok {
			expected[name] = string(value)
		}
	}
	// Capture the durable free set only after a checkpoint has folded every
	// journaled acknowledgement into the store root. On the synchronous lane a Put
	// acknowledges through a synced journal record whose store-root fold is
	// deferred, so a free set read while the journal still leads the checkpointed
	// root names extents a later commit has already reused; overwriting those would
	// destroy live pages and the reopen would fall back to an older root the
	// recycled journal now leads. assertFreeSetMirror flushes fs first, so the root
	// it leaves is the one freeSetFromFile reads here.
	assertFreeSetMirror(t, fs, "before overwrite")
	free := freeSetFromFile(t, file.Name(), options.PageSize)
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if len(free) == 0 {
		t.Fatal("workload advertised no free space, so the sweep proves nothing")
	}
	poisoned := uint64(0)
	for _, extent := range free {
		garbage := make([]byte, extent.Length)
		for i := range garbage {
			garbage[i] = 0xDD
		}
		if _, err := file.WriteAt(garbage, int64(extent.Offset)); err != nil {
			t.Fatal(err)
		}
		poisoned += extent.Length
	}
	t.Logf("overwrote %d free extents totalling %d bytes", len(free), poisoned)

	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("reopen after overwriting free space: %v", err)
	}
	defer reopened.Close()
	for name, want := range expected {
		got, ok, getErr := reopened.AppendRaw(nil, []byte(name))
		if getErr != nil || !ok || string(got) != want {
			t.Fatalf("%s after overwriting free space = (%q,%v,%v)", name, got, ok, getErr)
		}
	}
	if got := reopened.Len(); got != uint64(len(expected)) {
		t.Fatalf("document count after overwriting free space = %d, want %d", got, len(expected))
	}
	// The reopened store must also be able to keep writing: the free set it
	// replayed is the one that was just proven to hold nothing live.
	for round := 6; round < 8; round++ {
		freeChurnRound(t, reopened, keys, round)
		assertFreeSetMirror(t, reopened, fmt.Sprintf("round %d after overwrite", round))
	}
}

// Given a fragmented free set, when a commit needs more space than any single
// extent holds, then it draws from several and the file does not grow.
func TestFileStoreCommitSpansSeveralFreeExtents(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-multi-extent-*")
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
	defer fs.Close()
	const keys = 48
	// Seed inline incompressible documents exceeding DirectPrimaryLeafMaxBytes
	// (8 KiB) so the store promotes to a routed PagePrimaryCatalog graph rather
	// than staying in a single 4 KiB direct leaf where tail-trimming reclaims
	// the sole page.
	for i := range 25 {
		pad := appendWideJSONSafePattern(nil, 360, i*37+11)
		doc := fmt.Appendf(nil, `{"anchor":%d,"pad":"%s"}`, i, pad)
		if _, err := fs.Put(fmt.Appendf(nil, "anchor-%02d", i), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	// Churn to steady state before measuring, checkpointing every round so the
	// physical layout settles under the same per-round cadence the measurement loop
	// below uses. The first few rounds grow the file as the root leaf widens into a
	// MaxPageSize frame no fragmented free extent can serve and the retirement
	// reclaimer fills its in-flight fence; past that the physical FileEnd plateaus,
	// which is the reuse property this test asserts. On the journaled lane a Put
	// also stages frames in a volatile append region far past the durable FileEnd,
	// so each checkpoint materializes that region into reused space.
	for round := range 15 {
		freeChurnRound(t, fs, keys, round)
		if err := fs.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// Match the allocator's view at the start of a commit. Retirement
	// becomes eligible after the checkpoint, but promotion into reusable
	// happens lazily when the next transaction asks for free space.
	refresh := func() {
		t.Helper()
		fs.writer.Lock()
		defer fs.writer.Unlock()
		if err := fs.refreshReusable(fs.state.Load()); err != nil {
			t.Fatal(err)
		}
	}
	refresh()
	if len(fs.reusable) == 0 {
		t.Fatal("workload left no reusable compact extent")
	}
	var largest, total uint64
	for _, extent := range fs.reusable {
		largest = max(largest, extent.Length)
		total += extent.Length
	}
	before := fs.state.Load().fileEnd
	spread, grew := 0, false
	for round := 15; round < 25; round++ {
		refresh()
		reuseBefore := len(fs.reusable)
		freeChurnRound(t, fs, keys, round)
		// assertFreeSetMirror flushes, so the FileEnd sampled after it is the durable
		// physical high-water, comparable to the pre-loop checkpoint above.
		assertFreeSetMirror(t, fs, fmt.Sprintf("round %d", round))
		if reuseBefore >= 2 {
			spread++
		}
		if fs.state.Load().fileEnd > before {
			grew = true
		}
	}
	t.Logf("largest free extent %d, total free %d, FileEnd %d -> %d over %d fragmented rounds",
		largest, total, before, fs.state.Load().fileEnd, spread)
	if spread == 0 {
		t.Fatal("no round exercised a fragmented free set")
	}
	if grew {
		t.Fatalf("FileEnd advanced from %d to %d while %d bytes were free across %d extents",
			before, fs.state.Load().fileEnd, total, len(fs.reusable))
	}
}

func TestFileStoreLazyFreeSegmentPromotionCyclesBoundedArena(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-lazy-promotion-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	// FallbackGeneration is the committer's alternate-root floor: the generation of
	// the older durable superblock, below which a retired extent is reusable. It
	// advances only when a physical commit publishes a new durable root, and the
	// synchronous primary lane defers that publish from a Put to a checkpoint. Two
	// checkpoints leave both superblock slots at generation two or later, so the
	// generation-one extents this promotion test plants fall below the floor and
	// are reusable.
	if _, err := fs.Put([]byte("a"), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Put([]byte("b"), []byte(`{"v":2}`)); err != nil {
		t.Fatal(err)
	}
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	if floor := fs.committer.FallbackGeneration(); floor <= 1 {
		t.Fatalf("fallback generation = %d, need generation 1 reusable", floor)
	}

	pageSize := uint64(options.PageSize)
	low := []storeio.FreeExtent{
		{Offset: 16 * pageSize, Length: pageSize, RetiredGeneration: 1},
		{Offset: 18 * pageSize, Length: pageSize, RetiredGeneration: 1},
	}
	high := []storeio.FreeExtent{
		{Offset: 64 * pageSize, Length: pageSize, RetiredGeneration: 1},
		{Offset: 66 * pageSize, Length: pageSize, RetiredGeneration: 1},
	}
	current := *fs.state.Load()
	current.fileEnd = max(current.fileEnd, 128*pageSize)
	logical := current.root.NextLogicalID
	current.root.NextLogicalID += 2
	if err := file.Truncate(int64(current.fileEnd)); err != nil {
		t.Fatal(err)
	}
	writeSegment := func(
		offset uint64, logicalID uint64, extents []storeio.FreeExtent,
	) storeio.PageRef {
		t.Helper()
		page := make([]byte, options.PageSize)
		if _, encodeErr := storeio.EncodeFreeImagePage(
			page,
			storeio.FreeLogHeader{
				StoreID: fs.storeID, Generation: current.root.Generation,
				LogicalID: logicalID, PageSize: uint32(options.PageSize),
			},
			extents, current.fileEnd, current.root.NextLogicalID,
		); encodeErr != nil {
			t.Fatal(encodeErr)
		}
		if _, writeErr := file.WriteAt(page, int64(offset)); writeErr != nil {
			t.Fatal(writeErr)
		}
		return storeio.PageRef{
			Offset: offset, LogicalID: logicalID,
			Generation: current.root.Generation,
			Length:     uint32(options.PageSize), Kind: storeio.PageFreeImage,
		}
	}
	lowRef := writeSegment(120*pageSize, logical, low)
	highRef := writeSegment(121*pageSize, logical+1, high)
	fs.state.Store(&current)
	fs.pageValidator.update(&current)

	fs.freeSegments = append(fs.freeSegments[:0],
		storeio.FreeSegment{
			Ref: lowRef, FirstOffset: low[0].Offset,
			LargestFree: pageSize, Count: uint32(len(low)),
		},
		storeio.FreeSegment{
			Ref: highRef, FirstOffset: high[0].Offset,
			LargestFree: pageSize, Count: uint32(len(high)),
		},
	)
	fs.freeResident = append(fs.freeResident[:0], false, true)
	fs.freeDirty = append(fs.freeDirty[:0], false, false)
	fs.reusable = append(fs.reusable[:0], high...)
	// Two slots force promotion to evict one immutable clean segment before it
	// can load the other. The production arena is larger but follows the same
	// path whenever its configured bound is full.
	fs.reusable = fs.reusable[:len(fs.reusable):len(fs.reusable)]
	fs.resetFreeNonResident()
	if err := fs.rebuildReusableIndex(); err != nil {
		t.Fatal(err)
	}

	reusable, changed, err := fs.promoteReusable(pageSize, high[0].Offset, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("first promotion reported no resident-set change")
	}
	if !slices.Equal(reusable, low) {
		t.Fatalf("first promotion = %+v, want low segment %+v", reusable, low)
	}
	if got, want := fs.freeResident, []bool{true, false}; !slices.Equal(got, want) {
		t.Fatalf("residency after first promotion = %v, want %v", got, want)
	}
	if rank, ok := fs.freeExtentIndex.FirstFit(fs.reusable, pageSize); !ok ||
		rank != 0 || fs.reusable[rank].Offset != low[0].Offset {
		t.Fatalf("indexed first fit after promotion = %d, %v in %+v", rank, ok, fs.reusable)
	}

	// Model publication consuming the promoted segment. Its dirty resident
	// marker prevents eviction/reload from the stale page, while the freed
	// slots let the previously evicted high segment become resident in turn.
	for i := range fs.reusable {
		fs.reusable[i].Length = 0
	}
	fs.freeDirty[0] = true
	fs.finalizeReusable()
	reusable, changed, err = fs.promoteReusable(pageSize, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("second promotion reported no resident-set change")
	}
	if !slices.Equal(reusable, high) {
		t.Fatalf("second promotion = %+v, want high segment %+v", reusable, high)
	}
	if fs.freeNonResident != 0 {
		t.Fatalf("nonresident segments = %d, want 0 after cycling both", fs.freeNonResident)
	}
}

func TestFileStoreResidentIndexedFirstFitAllocatesNothing(t *testing.T) {
	reusable := []storeio.FreeExtent{
		{Offset: 16 << 10, Length: 4 << 10, RetiredGeneration: 1},
		{Offset: 32 << 10, Length: 64 << 10, RetiredGeneration: 1},
	}
	maxima := make([]uint64, storeio.FreeExtentIndexCapacity(len(reusable)))
	c := &Table{tableRetirement: tableRetirement{reusable: reusable, freeExtentMaxima: maxima}}
	if err := c.rebuildReusableIndex(); err != nil {
		t.Fatal(err)
	}
	allocations := alloctest.PerRun(1_000, func() {
		resident, changed, err := c.promoteReusable(4<<10, reusable[0].Offset, nil)
		if err != nil {
			panic(err)
		}
		if changed {
			panic("resident-only lookup changed the set")
		}
		rank, ok := c.freeExtentIndex.FirstFit(resident, 4<<10)
		if !ok || rank != 0 {
			panic("indexed first fit failed")
		}
	})
	if allocations != 0 {
		t.Fatalf("resident indexed first fit allocations = %g, want 0", allocations)
	}
}

func TestTrimBatchToFoldReserveSortsBeforeTrimmingAndKeepsRetiredBytes(t *testing.T) {
	leases, err := storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	reclaimer, err := storeio.NewExtentReclaimer(leases, storeio.ExtentReclaimerOptions{MaxRetiredExtents: 16})
	if err != nil {
		t.Fatal(err)
	}
	// Three extents in two segments (segment size = 1 << 20), deliberately out of offset order.
	const segBytes = uint64(1 << 20)
	orig := []storeio.FreeExtent{
		{Offset: 4096, Length: 4096, RetiredGeneration: 1},
		{Offset: segBytes * 2, Length: 4096, RetiredGeneration: 2},
		{Offset: 8192, Length: 4096, RetiredGeneration: 3},
	}
	if err := reclaimer.RetireBatch(orig); err != nil {
		t.Fatalf("RetireBatch: %v", err)
	}
	wantRetired := reclaimer.Stats().RetiredBytes

	c := &Table{}
	c.reclaimer = reclaimer
	c.freeSegments = []storeio.FreeSegment{
		{FirstOffset: 4096},
		{FirstOffset: segBytes},
		{FirstOffset: segBytes * 2},
	}
	c.freeDirty = make([]bool, 3)
	// Leave exactly 1 segment of fold budget after accounting for already-dirty segments.
	c.freeDirtyCount = c.freeFoldPageLimitFor(0)/2 - 1
	batch, err := reclaimer.AppendReusable(make([]storeio.FreeExtent, 0, 3), 10, 10, 3)
	if err != nil {
		t.Fatalf("AppendReusable: %v", err)
	}
	// Put batch out of offset order to simulate generation order, then sort as refreshReusable does.
	batch[0], batch[1], batch[2] = orig[0], orig[1], orig[2]
	slices.SortFunc(batch, compareFreeExtentOffset)

	trimmed, err := c.trimBatchToFoldReserve(batch, 0) // budget = 1 segment
	if err != nil {
		t.Fatalf("trimBatchToFoldReserve: %v", err)
	}
	// Sorted order keeps BOTH extents in segment 0 and returns segment 2's extent.
	if len(trimmed) != 2 || trimmed[0].Offset != 4096 || trimmed[1].Offset != 8192 {
		t.Fatalf("trimmed = %+v, want both segment-0 extents", trimmed)
	}
	if got := reclaimer.Stats().RetiredBytes; got != wantRetired {
		t.Fatalf("RetiredBytes = %d after trim, want %d (must not double-count)", got, wantRetired)
	}
	if got := reclaimer.Stats().PendingBytes; got != 4096 {
		t.Fatalf("PendingBytes = %d after trim, want 4096", got)
	}
}
