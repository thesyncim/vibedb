package durable

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Repeated churn over the same bounded set of offsets should remain entirely
// inside the cumulative fixed root. This is the common-case space result: the
// latest operation per offset replaces its predecessor without allocating
// routine delta pages or weakening the exact free-set mirror.
func TestFileStoreInlineFreeLogAbsorbsBoundedChurn(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-fold-*")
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
	const keys = 32
	longest := 0
	for round := range 12 {
		previous := len(fs.freeDeltaPages)
		freeChurnRound(t, fs, keys, round)
		longest = max(longest, previous)
		if len(fs.freeDeltaPages) > storeio.FreeLogMaxChainPages {
			t.Fatalf("round %d left a %d-page chain, bound is %d",
				round, len(fs.freeDeltaPages), storeio.FreeLogMaxChainPages)
		}
		if len(fs.freeIndexPages) > storeio.FreeLogMaxIndexPages {
			t.Fatalf("round %d left a %d-page index, bound is %d",
				round, len(fs.freeIndexPages), storeio.FreeLogMaxIndexPages)
		}
		assertFreeSetMirror(t, fs, fmt.Sprintf("round %d", round))
	}
	if longest != 0 || len(fs.freeDeltaPages) != 0 {
		t.Fatalf("bounded churn allocated an external delta chain: longest=%d final=%d",
			longest, len(fs.freeDeltaPages))
	}
	if fs.inlineFree.Len() == 0 {
		t.Fatal("bounded churn left no cumulative inline free records")
	}
	t.Logf("%d inline records, no external delta pages", fs.inlineFree.Len())
}

func TestFileStoreInlineFreeLogSpillsAndReopens(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "free-inline-spill-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.BufferCount = 4096
	options.MaxRetiredExtents = 4096
	// A batch cannot split a fresh leaf mid-fold, so the seed batch's documents
	// must fit one leaf. Sixteen incompressible ~1.8 KiB inline documents stay
	// within that budget; the table has split into many leaves by the time
	// the later batches land, and the spill this test asserts comes from the
	// retirement volume of deleting every key, not from any single batch's width.
	options.MaxBatchDocuments = 16
	options.InlineValueBytes = 2048
	options.ResidentBytes = 32 << 20
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}

	// Class 5's denser leaves and exact retirement coalescing keep the former
	// 512 small-row workload below the 106-record inline root. A wider corpus
	// with incompressible values creates enough independently retired extents to
	// prove the external spill/replay path remains live.
	const documents = 4096
	for base := 0; base < documents; base += options.MaxBatchDocuments {
		if err := fs.Update(func(batch *WriteBatch) error {
			for i := base; i < base+options.MaxBatchDocuments; i++ {
				value := []byte(fmt.Sprintf(
					`{"id":%d,"padding":%q}`, i, structuralCertificationPayload(i, 1800),
				))
				if err := batch.Put([]byte(fmt.Sprintf("spill-%03d", i)), value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for base := 0; base < documents; base += options.MaxBatchDocuments {
		if err := fs.Update(func(batch *WriteBatch) error {
			for i := base; i < base+options.MaxBatchDocuments; i++ {
				if err := batch.Delete([]byte(fmt.Sprintf("spill-%03d", i))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	if fs.inlineFree.ExternalPrev() == (storeio.PageRef{}) ||
		len(fs.freeDeltaPages) == 0 {
		t.Fatalf("large random diff did not spill: inline=%d external=%d",
			fs.inlineFree.Len(), len(fs.freeDeltaPages))
	}
	want := freeSetFromFile(t, file.Name(), options.PageSize)
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.refreshReusable(reopened.state.Load()); err != nil {
		t.Fatal(err)
	}
	got := append([]storeio.FreeExtent(nil), reopened.reusable...)
	got = append(got, reopened.reclaimer.AppendPending(nil)...)
	slices.SortFunc(got, compareFreeExtentOffset)
	if !slices.Equal(got, want) {
		t.Fatalf("replayed spill differs:\n got %+v\nwant %+v", got, want)
	}
}

// Given a free set spanning several segments of which one has changed, when the
// next fold is planned, then only that segment is rebuilt and every other keeps
// its exact durable page.
//
// This is the property that replaced the linked image, and it is asserted here
// rather than through a workload because a workload cannot reach it cheaply:
// coalescing keeps an ordinary churn's free set inside one segment, and a
// single-segment set has nothing to carry forward. The plan is the whole
// decision, so testing it directly tests the thing.
//
// Two ways to get it wrong are both fatal, in opposite directions. Rebuilding an
// unchanged segment is the old cost — a fold that rewrites everything is what
// forced the free set to fit sixteen pages, about 2,700 extents, roughly 11 MiB
// of trackable space, which a multi-terabyte store exhausts. Carrying a changed
// segment forward is worse: its page still describes extents the store has since
// handed out, so the next open reads a free set overlapping live pages.
func TestFreeFoldPlanRebuildsOnlyDirtySegments(t *testing.T) {
	const pageSize = 4096
	perSegment := storeio.FreeImageRecordCapacity(pageSize)
	c := &Table{
		tableFreeLimits: tableFreeLimits{
			freeImagePerPage: perSegment,
			freeIndexPerPage: storeio.FreeIndexRecordCapacity(pageSize),
		},
	}
	// Three segments' worth of extents, one page each, laid out so that every
	// segment owns a contiguous, non-overlapping run of offsets.
	total := 3 * perSegment
	live := make([]storeio.FreeExtent, total)
	for i := range live {
		live[i] = storeio.FreeExtent{
			Offset: uint64(2*i+4) * pageSize, Length: pageSize, RetiredGeneration: 1,
		}
	}
	for i := range 3 {
		first := live[i*perSegment]
		c.freeSegments = append(c.freeSegments, storeio.FreeSegment{
			Ref: storeio.PageRef{
				Offset: uint64(1<<20 + i*pageSize), LogicalID: uint64(100 + i), Generation: 3,
				Length: pageSize, Kind: storeio.PageFreeImage,
			},
			FirstOffset: first.Offset, LargestFree: pageSize, Count: uint32(perSegment),
		})
	}
	c.resetFreeDirty()

	// A change inside the middle segment's offset range dirties that segment and
	// no other.
	c.markFreeDirty(live[perSegment+3].Offset)
	if c.freeDirtyCount != 1 || !c.freeDirty[1] {
		t.Fatalf("marking one offset dirtied %d segments %v", c.freeDirtyCount, c.freeDirty)
	}
	plan, err := c.planFreeFold(live)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.rebuilt) != 1 {
		t.Fatalf("plan rebuilds %d segment pages, want 1: a fold that rewrites the whole "+
			"image is the cost the segment index removed", len(plan.rebuilt))
	}
	if got := plan.rebuilt[0]; got != [2]int{perSegment, 2 * perSegment} {
		t.Fatalf("rebuilt span = %v, want the middle segment's range [%d,%d)",
			got, perSegment, 2*perSegment)
	}
	if len(plan.order) != 3 {
		t.Fatalf("plan publishes %d segments, want 3", len(plan.order))
	}
	for rank, slot := range plan.order {
		wantFresh := rank == 1
		if slot.fresh != wantFresh {
			t.Fatalf("segment %d fresh = %v, want %v", rank, slot.fresh, wantFresh)
		}
		if !wantFresh && slot.carried != c.freeSegments[rank] {
			t.Fatalf("segment %d carried %+v, want %+v", rank, slot.carried, c.freeSegments[rank])
		}
	}

	// Splitting is the case a tree could not survive here. A segment that has
	// outgrown one page becomes two, which appends one entry to an array the fold
	// rewrites whole — so nothing propagates and no second allocation round is
	// needed to describe the first.
	grown := make([]storeio.FreeExtent, 0, total+perSegment)
	grown = append(grown, live[:perSegment]...)
	for i := range perSegment {
		grown = append(grown, storeio.FreeExtent{
			Offset:            live[perSegment].Offset + uint64(2*i+1)*pageSize,
			Length:            pageSize,
			RetiredGeneration: 1,
		})
		grown = append(grown, live[perSegment+i])
	}
	grown = append(grown, live[2*perSegment:]...)
	slices.SortFunc(grown, func(a, b storeio.FreeExtent) int {
		switch {
		case a.Offset < b.Offset:
			return -1
		case a.Offset > b.Offset:
			return 1
		default:
			return 0
		}
	})
	split, err := c.planFreeFold(grown)
	if err != nil {
		t.Fatal(err)
	}
	if len(split.rebuilt) != 2 {
		t.Fatalf("a segment holding %d extents split into %d pages, want 2",
			2*perSegment, len(split.rebuilt))
	}
	if len(split.order) != 4 {
		t.Fatalf("split published %d segments, want 4", len(split.order))
	}
}

// Given more dirty segments than one fold may rewrite, when the fold is planned,
// then it reports capacity rather than allocating past the transaction reserve.
//
// Failing closed here is deliberate and matches the rest of this subsystem:
// under-reporting free space leaks and is recoverable, while a transaction that
// discovers halfway through that it needs one more page has already staged pages
// it cannot describe.
func TestFreeFoldPlanRefusesToExceedTheFoldReserve(t *testing.T) {
	const pageSize = 4096
	perSegment := storeio.FreeImageRecordCapacity(pageSize)
	c := &Table{
		tableFreeLimits: tableFreeLimits{
			freeImagePerPage: perSegment,
			freeIndexPerPage: storeio.FreeIndexRecordCapacity(pageSize),
		},
	}
	segments := storeio.FreeLogMaxFoldSegments + 1
	live := make([]storeio.FreeExtent, segments*perSegment)
	for i := range live {
		live[i] = storeio.FreeExtent{
			Offset: uint64(2*i+4) * pageSize, Length: pageSize, RetiredGeneration: 1,
		}
	}
	for i := range segments {
		c.freeSegments = append(c.freeSegments, storeio.FreeSegment{
			Ref: storeio.PageRef{
				Offset: uint64(1<<24 + i*pageSize), LogicalID: uint64(100 + i), Generation: 3,
				Length: pageSize, Kind: storeio.PageFreeImage,
			},
			FirstOffset: live[i*perSegment].Offset, LargestFree: pageSize,
			Count: uint32(perSegment),
		})
	}
	c.resetFreeDirty()
	for i := range segments {
		c.markFreeDirty(live[i*perSegment].Offset)
	}
	if _, err := c.planFreeFold(live); !errors.Is(err, storeio.ErrRetiredExtentCapacity) {
		t.Fatalf("planning %d dirty segments against a reserve of %d = %v, want %v",
			segments, storeio.FreeLogMaxFoldSegments, err, storeio.ErrRetiredExtentCapacity)
	}
}

// Given a fold that rewrote one of three segments, when the superseded pages are
// handed to the reclaimer, then only the rewritten segment's page is retired,
// and a superseded page landing in a segment that had not changed pulls that
// segment into the fold as well.
//
// Both halves point the same dangerous way. A carried segment is still named by
// the published index, so retiring it advertises as free the very bytes the next
// open reads the free set out of. And a superseded page is free space the moment
// the fold publishes, so the segment that owns its offset has to describe it —
// if that segment is carried forward unchanged, the page is retired in memory
// and described nowhere, which is the restart leak one page at a time.
//
// When the image was a linked list every fold replaced every page and both
// hazards were impossible by construction; carrying segments forward is what
// created them.
func TestRetireFreeLogPagesSparesCarriedSegments(t *testing.T) {
	const pageSize = 4096
	newTable := func() *Table {
		c := &Table{
			tableFreeLimits: tableFreeLimits{
				freeImagePerPage: storeio.FreeImageRecordCapacity(pageSize),
				freeIndexPerPage: storeio.FreeIndexRecordCapacity(pageSize),
			},
			tableRetirement: tableRetirement{
				retireScratch: make([]storeio.FreeExtent, 0, 16),
			},
		}
		for i := range 3 {
			c.freeSegments = append(c.freeSegments, storeio.FreeSegment{
				// Each segment's own page sits inside the offset range that segment
				// owns, which is what an allocator taking from the lowest extent
				// that fits naturally produces. A segment page filed under some
				// other segment would drag that segment into every fold.
				Ref: storeio.PageRef{
					Offset: uint64(1<<(16+i)) + 3*pageSize, LogicalID: uint64(100 + i),
					Generation: 3, Length: pageSize, Kind: storeio.PageFreeImage,
				},
				FirstOffset: uint64(1 << (16 + i)), LargestFree: pageSize, Count: 1,
			})
		}
		c.resetFreeDirty()
		return c
	}
	state := &fileStoreState{root: storeio.StateRoot{Generation: 7}}

	// The superseded index and chain pages are placed inside the range of the
	// segment that is already dirty, so the only segment the fold must rewrite is
	// the one whose extents actually moved.
	c := newTable()
	inside := c.freeSegments[1].FirstOffset
	c.freeIndexPages = append(c.freeIndexPages, storeio.PageRef{
		Offset: inside + pageSize, LogicalID: 200, Generation: 3,
		Length: pageSize, Kind: storeio.PageFreeIndex,
	})
	c.freeDeltaPages = append(c.freeDeltaPages, storeio.PageRef{
		Offset: inside + 2*pageSize, LogicalID: 300, Generation: 3,
		Length: pageSize, Kind: storeio.PageFreeDelta,
	})
	c.freeDirty[1] = true
	c.freeDirtyCount = 1
	if err := c.retireFreeLogPages(state, true); err != nil {
		t.Fatal(err)
	}
	retired := make(map[uint64]bool, len(c.retireScratch))
	for _, extent := range c.retireScratch {
		if extent.RetiredGeneration != 7 {
			t.Fatalf("retired %+v at the wrong generation; the fence is what keeps the "+
				"alternate recovery root readable", extent)
		}
		retired[extent.Offset] = true
	}
	if !retired[c.freeSegments[1].Ref.Offset] {
		t.Fatal("the rewritten segment's page was not retired, so every fold leaks one page")
	}
	for _, rank := range []int{0, 2} {
		if retired[c.freeSegments[rank].Ref.Offset] {
			t.Fatalf("segment %d was carried forward by the new index and retired anyway: "+
				"the store would hand out the page its own free set is read from", rank)
		}
		if c.freeDirty[rank] {
			t.Fatalf("segment %d was dirtied by pages that do not fall in its range", rank)
		}
	}
	if !retired[c.freeIndexPages[0].Offset] || !retired[c.freeDeltaPages[0].Offset] {
		t.Fatalf("the superseded index and chain pages must be retired: %+v", c.retireScratch)
	}
	if len(c.retireScratch) != 3 {
		t.Fatalf("retired %d pages %+v, want the one rewritten segment plus the index and chain",
			len(c.retireScratch), c.retireScratch)
	}

	// Now the other half: the superseded chain page falls inside a segment that
	// had not changed, so that segment has to join the fold or the page it just
	// freed would be described by nothing.
	spread := newTable()
	spread.freeDeltaPages = append(spread.freeDeltaPages, storeio.PageRef{
		Offset: spread.freeSegments[2].FirstOffset + pageSize, LogicalID: 300, Generation: 3,
		Length: pageSize, Kind: storeio.PageFreeDelta,
	})
	spread.freeDirty[0] = true
	spread.freeDirtyCount = 1
	if err := spread.retireFreeLogPages(state, true); err != nil {
		t.Fatal(err)
	}
	if !spread.freeDirty[2] {
		t.Fatal("a chain page freed inside an unchanged segment left that segment carried " +
			"forward, so the page it freed is retired in memory and described on disk nowhere")
	}
	spreadRetired := make(map[uint64]bool, len(spread.retireScratch))
	for _, extent := range spread.retireScratch {
		spreadRetired[extent.Offset] = true
	}
	if !spreadRetired[spread.freeSegments[2].Ref.Offset] {
		t.Fatal("segment 2 joined the fold but its superseded page was not retired")
	}
	if spreadRetired[spread.freeSegments[1].Ref.Offset] {
		t.Fatal("segment 1 was untouched by both the change and the freed page, and was retired")
	}
}
