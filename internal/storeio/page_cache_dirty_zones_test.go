package storeio

import (
	"errors"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
)

const dirtyZonesTestMaxPage = 64 << 10

func newDirtyZonesTestCache(t *testing.T, residentBytes int64) (*PageCache, [16]byte) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "page-cache-zones-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	storeID := [16]byte{7, 1, 7, 2, 7, 3, 7, 4, 7, 5, 7, 6, 7, 7, 7, 8}
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:        pageCacheTestPageSize,
		MaxPageSize:     dirtyZonesTestMaxPage,
		ResidentBytes:   residentBytes,
		StoreID:         storeID,
		ReadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	return cache, storeID
}

// dirtyZonesTestRef names a distinct overflow extent per serial; serials are a
// MaxPageSize apart so no two extents overlap whatever their lengths.
func dirtyZonesTestRef(serial int, length uint32) PageRef {
	return PageRef{
		Offset:     uint64(1<<20) + uint64(serial)*dirtyZonesTestMaxPage,
		LogicalID:  uint64(1000 + serial),
		Generation: 2,
		Length:     length,
		Kind:       PageOverflow,
	}
}

// recountDirtyZones is the arena walk the maintained counts replace. A
// trailing partial zone never counts as free: no MaxPageSize extent fits it.
// It also checks the open-zone bits single-quantum placement relies on.
func recountDirtyZones(t *testing.T, c *PageCache) PageCacheDirtyPlacement {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	zoneSlots := int(c.blocks.zoneSlots)
	var walk PageCacheDirtyPlacement
	for pos, index := range c.dirtyFrames {
		frame := c.frameAt(int(index))
		if frame.dirty == 0 || frame.dirtyPosition != uint32(pos+1) {
			t.Fatalf("dirty position %d points to frame %d with generation %d and position %d", pos+1, index, frame.dirty, frame.dirtyPosition)
		}
	}
	for index := range c.frameCount {
		frame := c.frameAt(index)
		if (frame.dirty == 0) != (frame.dirtyPosition == 0) || frame.dirtyPosition != 0 && c.dirtyFrames[frame.dirtyPosition-1] != uint32(index) {
			t.Fatalf("frame %d generation %d has inconsistent dirty position %d", index, frame.dirty, frame.dirtyPosition)
		}
		if frame.dirty == UnfencedDirtyGeneration {
			walk.UnfencedExtents++
			if frame.reservationSpan == 1 && frame.kind() == PageOverflow {
				walk.UnfencedValuePages++
			}
		}
	}
	for zone := 0; zone*zoneSlots < c.frameCount; zone++ {
		end := min((zone+1)*zoneSlots, c.frameCount)
		dirty := 0
		for index := zone * zoneSlots; index < end; index++ {
			if c.frameAt(index).dirty != 0 {
				dirty += int(c.frameAt(index).reservationSpan)
			}
		}
		if dirty == 0 && end-zone*zoneSlots == zoneSlots {
			walk.FreeZones++
		}
		wantOpen := dirty < end-zone*zoneSlots && (dirty != 0 || end-zone*zoneSlots < zoneSlots)
		if open := c.dirtyOpenZones[zone/64]&(1<<(zone%64)) != 0; open != wantOpen {
			t.Fatalf("zone %d: open bit %v with %d dirty quanta", zone, open, dirty)
		}
	}
	return walk
}

// TestDirtyPlacementRefusesWhatFreeBytesWouldAdmit reproduces the stranded-tail
// arena from a bulk load at small scale: every zone holds one 48 KiB dirty
// extent, so a quarter of the arena is free by bytes while no further 48 KiB
// extent can be placed. The byte answer says yes; the zone answer and the
// allocator agree on no.
func TestDirtyPlacementRefusesWhatFreeBytesWouldAdmit(t *testing.T) {
	const zones = 8
	const wide = 48 << 10
	cache, storeID := newDirtyZonesTestCache(t, zones*dirtyZonesTestMaxPage)
	if got := cache.DirtyPlacement(); got.FreeZones != zones || got.UnfencedExtents != 0 {
		t.Fatalf("empty cache DirtyPlacement = %+v; want %d free zones, 0 unfenced", got, zones)
	}
	refs := make([]PageRef, 0, zones)
	for serial := range zones {
		ref := dirtyZonesTestRef(serial, wide)
		page := newPageCacheTestPage(t, storeID, ref, byte(serial))
		if err := cache.AdmitBufferedDirty(ref, page, UnfencedDirtyGeneration); err != nil {
			t.Fatalf("admit extent %d: %v", serial, err)
		}
		refs = append(refs, ref)
	}
	if free := cache.DirtyCapacityAvailable(); free != zones*(dirtyZonesTestMaxPage-wide) || free < wide {
		t.Fatalf("DirtyCapacityAvailable = %d, want %d stranded bytes (room for a %d-byte extent by bytes)",
			free, zones*(dirtyZonesTestMaxPage-wide), wide)
	}
	if got := cache.DirtyPlacement(); got.FreeZones != 0 || got.UnfencedExtents != zones {
		t.Fatalf("DirtyPlacement = %+v with a buffered extent in every zone", got)
	}
	extra := dirtyZonesTestRef(zones, wide)
	err := cache.AdmitBufferedDirty(extra, newPageCacheTestPage(t, storeID, extra, 0xee), UnfencedDirtyGeneration)
	if !errors.Is(err, ErrPageCachePinned) {
		t.Fatalf("admitting a %d-byte extent into stranded tails: err = %v, want ErrPageCachePinned", wide, err)
	}
	// The transaction refusal reports placement next to the byte shares, so
	// free bytes beside zero free zones read as what they are.
	refusal := cache.dirtyReservationRefusal(wide, 5)
	for _, want := range []string{
		"0 of 8 zones are free of dirty frames",
		"frames awaiting a checkpoint hold 393216 (393216 of them buffered",
		"and 131072 are free",
	} {
		if !errors.Is(refusal, ErrPageCachePinned) || !strings.Contains(refusal.Error(), want) {
			t.Fatalf("refusal %q does not report %q", refusal, want)
		}
	}

	cache.MarkUnreachable(refs[3:4])
	if free := cache.DirtyPlacement().FreeZones; free != 1 {
		t.Fatalf("DirtyPlacement after releasing one extent = %d free zones, want 1", free)
	}
	if err := cache.AdmitBufferedDirty(extra, newPageCacheTestPage(t, storeID, extra, 0xee), UnfencedDirtyGeneration); err != nil {
		t.Fatalf("admit into the released zone: %v", err)
	}
	if free := cache.DirtyPlacement().FreeZones; free != 0 {
		t.Fatalf("DirtyPlacement after refilling = %d free zones, want 0", free)
	}
	// Single-quantum extents still fit the stranded tails: the zone count is a
	// guarantee for any length, not a claim that nothing smaller fits.
	small := dirtyZonesTestRef(zones+1, pageCacheTestPageSize)
	if err := cache.AdmitBufferedDirty(small, newPageCacheTestPage(t, storeID, small, 0xef), UnfencedDirtyGeneration); err != nil {
		t.Fatalf("admit one quantum into a stranded tail: %v", err)
	}
	if got := recountDirtyZones(t, cache); got != cache.DirtyPlacement() || got.UnfencedValuePages != 1 {
		t.Fatalf("DirtyPlacement = %+v, arena walk = %+v, want one single-quantum value page",
			cache.DirtyPlacement(), got)
	}
}

// TestDirtyPlacementIsExactAndEveryYesPlaces drives random admissions, durable
// marks (which turn dirty frames into evictable clean ones), and unreachable
// releases. After every step the maintained counts equal an arena walk, and an
// admission is refused only when no zone free of dirty frames was counted: a
// positive answer always places, whatever the length. It also checks that the
// byte answer disagrees, so the test exercises the case the count exists for.
// The second arena ends in a partial zone, as a ResidentBytes that is not a
// MaxPageSize multiple does.
func TestDirtyPlacementIsExactAndEveryYesPlaces(t *testing.T) {
	for _, arena := range []struct {
		name     string
		resident int64
	}{
		{"whole zones", 16 * dirtyZonesTestMaxPage},
		{"partial last zone", 16*dirtyZonesTestMaxPage + 3*pageCacheTestPageSize},
	} {
		t.Run(arena.name, func(t *testing.T) {
			exerciseDirtyPlacement(t, arena.resident)
		})
	}
}

func exerciseDirtyPlacement(t *testing.T, resident int64) {
	cache, storeID := newDirtyZonesTestCache(t, resident)
	rng := rand.New(rand.NewPCG(11, 29))
	type admitted struct {
		ref        PageRef
		generation uint64
	}
	var live []admitted
	nextGeneration := uint64(3)
	bytesSaidYesPlacementNo := 0
	refusals := 0
	for step := range 4000 {
		switch op := rng.IntN(10); {
		case op < 6:
			length := uint32(1+rng.IntN(dirtyZonesTestMaxPage/pageCacheTestPageSize)) * pageCacheTestPageSize
			ref := dirtyZonesTestRef(step, length)
			generation := UnfencedDirtyGeneration
			if rng.IntN(2) == 0 {
				generation = nextGeneration
			}
			before := cache.DirtyPlacement().FreeZones
			open := cache.dirtyZonesHaveOpenSlot()
			byteRoom := cache.DirtyCapacityAvailable() >= uint64(length)
			err := cache.AdmitBufferedDirty(ref, newPageCacheTestPage(t, storeID, ref, byte(step)), generation)
			if err == nil && length == pageCacheTestPageSize && open &&
				cache.DirtyPlacement().FreeZones != before {
				t.Fatalf("step %d: a single-quantum extent took a zone free of dirty frames while a dirty zone had a slot",
					step)
			}
			if err != nil {
				if !errors.Is(err, ErrPageCachePinned) {
					t.Fatalf("step %d: admit %d bytes: %v", step, length, err)
				}
				if before != 0 || length == pageCacheTestPageSize && open {
					t.Fatalf("step %d: %d-byte admission refused while %d zones were counted free of dirty frames (open slot: %v)",
						step, length, before, open)
				}
				refusals++
				if byteRoom {
					bytesSaidYesPlacementNo++
				}
				continue
			}
			live = append(live, admitted{ref: ref, generation: generation})
		case op < 8 && len(live) != 0:
			victim := rng.IntN(len(live))
			cache.MarkUnreachable([]PageRef{live[victim].ref})
			live[victim] = live[len(live)-1]
			live = live[:len(live)-1]
		default:
			cache.MarkDurable(nextGeneration)
			nextGeneration++
			kept := live[:0]
			for _, entry := range live {
				if entry.generation == UnfencedDirtyGeneration {
					kept = append(kept, entry)
				}
			}
			live = kept
		}
		if got, walk := cache.DirtyPlacement(), recountDirtyZones(t, cache); got != walk {
			t.Fatalf("step %d: DirtyPlacement = %+v; arena walk = %+v", step, got, walk)
		}
	}
	if refusals == 0 || bytesSaidYesPlacementNo == 0 {
		t.Fatalf("workload never reached placement pressure: refusals=%d, byte-room refusals=%d",
			refusals, bytesSaidYesPlacementNo)
	}
}

// dirtyZonesHaveOpenSlot reports whether a zone that already holds dirty
// frames (or the uncounted trailing zone) has a non-dirty slot. The tests hold
// no leases, so every such slot is eligible.
func (c *PageCache) dirtyZonesHaveOpenSlot() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, word := range c.dirtyOpenZones {
		if word != 0 {
			return true
		}
	}
	return false
}

// TestDirtyPlacementBoundsMixedLengths checks DirtyPlacement's bound for mixed
// lengths. Each round builds a random warm arena of buffered dirty extents,
// clean extents and holes, then admits m extents longer than one quantum and s
// single-quantum ones in random order, with m + ceil(s/zoneSlots) equal to at
// most the zones counted free. Every one of them must place.
// TestDirtyPlacementIsExactAndEveryYesPlaces checks the placement rule itself
// step by step.
func TestDirtyPlacementBoundsMixedLengths(t *testing.T) {
	const zones = 24
	const zoneSlots = dirtyZonesTestMaxPage / pageCacheTestPageSize
	rng := rand.New(rand.NewPCG(5, 17))
	serial := 0
	randomLength := func() uint32 {
		if rng.IntN(2) == 0 {
			return pageCacheTestPageSize
		}
		return uint32(2+rng.IntN(zoneSlots-1)) * pageCacheTestPageSize
	}
	exhausted := 0
	for round := range 120 {
		cache, storeID := newDirtyZonesTestCache(t, zones*dirtyZonesTestMaxPage)
		// Odd rounds fill the arena with clean extents and leave no holes, so
		// every placement evicts; even rounds also punch holes.
		var placed []PageRef
		unfencedShare := 2 + rng.IntN(6)
		for range 60 + rng.IntN(240) {
			ref := dirtyZonesTestRef(serial, randomLength())
			serial++
			generation := uint64(3)
			if rng.IntN(unfencedShare) == 0 {
				generation = UnfencedDirtyGeneration
			}
			if cache.AdmitBufferedDirty(ref, newPageCacheTestPage(t, storeID, ref, byte(serial)), generation) == nil {
				placed = append(placed, ref)
			}
			if round%2 == 0 && len(placed) != 0 && rng.IntN(6) == 0 {
				victim := rng.IntN(len(placed))
				cache.MarkUnreachable(placed[victim : victim+1])
				placed = append(placed[:victim], placed[victim+1:]...)
			}
		}
		cache.MarkDurable(3)
		budget := cache.DirtyPlacement().FreeZones
		multi := rng.IntN(budget + 1)
		singles := rng.IntN((budget-multi)*zoneSlots + 1)
		lengths := make([]uint32, 0, multi+singles)
		for range singles {
			lengths = append(lengths, pageCacheTestPageSize)
		}
		for range multi {
			lengths = append(lengths, uint32(2+rng.IntN(zoneSlots-1))*pageCacheTestPageSize)
		}
		// Every third round places each single-quantum extent first, the order
		// that would spend the most zones if they scattered.
		if round%3 != 0 {
			rng.Shuffle(len(lengths), func(i, j int) { lengths[i], lengths[j] = lengths[j], lengths[i] })
		}
		for i, length := range lengths {
			ref := dirtyZonesTestRef(serial, length)
			serial++
			if err := cache.AdmitBufferedDirty(ref, newPageCacheTestPage(t, storeID, ref, byte(i)), UnfencedDirtyGeneration); err != nil {
				t.Fatalf("round %d: reservation %d of %d (%d bytes) with %d longer and %d single-quantum extents against %d free zones: %v",
					round, i, len(lengths), length, multi, singles, budget, err)
			}
		}
		if got, walk := cache.DirtyPlacement(), recountDirtyZones(t, cache); got != walk {
			t.Fatalf("round %d: DirtyPlacement = %+v; arena walk = %+v", round, got, walk)
		}
		if multi+(singles+zoneSlots-1)/zoneSlots == budget && budget != 0 {
			exhausted++
		}
	}
	if exhausted == 0 {
		t.Fatal("no round spent the whole bound")
	}
}

func TestDirtyPlacementFenceDiscardAndSlotReuse(t *testing.T) {
	cache, storeID := newDirtyZonesTestCache(t, dirtyZonesTestMaxPage+pageCacheTestPageSize)
	for round := range 5 {
		// Interleave generations so each fence has to move surviving entries,
		// then immediately fill and reuse the partial zone on the next pass.
		for i := range 17 {
			ref := dirtyZonesTestRef(17*round+i, pageCacheTestPageSize)
			gen := uint64(3*round + 2 + i%3)
			if err := cache.AdmitDirty(ref, newPageCacheTestPage(t, storeID, ref, byte(i)), gen); err != nil {
				t.Fatal(err)
			}
		}
		recountDirtyZones(t, cache)
		cache.MarkDurable(uint64(3*round + 2))
		recountDirtyZones(t, cache)
		if err := cache.DiscardDirty(uint64(3*round + 3)); err != nil {
			t.Fatal(err)
		}
		recountDirtyZones(t, cache)
		if len(cache.dirtyFrames) != 5 || cache.DirtyReservedBytes() != 5*pageCacheTestPageSize {
			t.Fatal("incorrect partial dirty fence")
		}
		cache.MarkDurable(uint64(3*round + 4))
		recountDirtyZones(t, cache)
		if len(cache.dirtyFrames) != 0 || cache.DirtyReservedBytes() != 0 {
			t.Fatal("outstanding dirty frame")
		}
	}
}
