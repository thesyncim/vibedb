package durable

import (
	"math"
	"os"
	"reflect"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestFileFreeScratchIsOneExactPointerFreeArena(t *testing.T) {
	const (
		fenced = 113
		image  = 257
		ranges = 19
		order  = 37
	)
	layout, ok := planFileFreeScratch(fenced, image, ranges, order)
	if !ok || layout.bytes == 0 {
		t.Fatalf("scratch layout = (%+v,%v)", layout, ok)
	}
	block, scratch, err := newFileFreeScratch(fenced, image, ranges, order)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Close()
	if got := uintptr(block.Len()); got != layout.bytes {
		t.Fatalf("scratch bytes = %d, want exact layout %d", got, layout.bytes)
	}
	if len(scratch.fenced) != fenced || len(scratch.image) != image ||
		len(scratch.ranges) != ranges || len(scratch.order) != order {
		t.Fatalf("scratch capacities = (%d,%d,%d,%d)",
			len(scratch.fenced), len(scratch.image),
			len(scratch.ranges), len(scratch.order))
	}
	if uintptr(unsafe.Pointer(unsafe.SliceData(scratch.fenced)))%
		unsafe.Alignof(storeio.FreeExtent{}) != 0 ||
		uintptr(unsafe.Pointer(unsafe.SliceData(scratch.ranges)))%
			unsafe.Alignof([2]int{}) != 0 ||
		uintptr(unsafe.Pointer(unsafe.SliceData(scratch.order)))%
			unsafe.Alignof(freeFoldSlot{}) != 0 {
		t.Fatal("scratch partition is not naturally aligned")
	}
	scratch.fenced[0].Offset = 11
	scratch.image[0].Offset = 22
	scratch.ranges[0] = [2]int{33, 44}
	scratch.order[0].rebuilt = 55
	if scratch.fenced[0].Offset != 11 || scratch.image[0].Offset != 22 ||
		scratch.ranges[0] != [2]int{33, 44} || scratch.order[0].rebuilt != 55 {
		t.Fatal("scratch partitions overlap")
	}
}

func TestFileFreeScratchCapacityArithmeticRejectsOverflow(t *testing.T) {
	if _, _, ok := checkedFileFreeScratchCounts(
		math.MaxInt, 2, 1, 1, 1,
	); ok {
		t.Fatal("free scratch accepted overflowing fold image")
	}
	if _, _, ok := checkedFileFreeScratchCounts(
		1, 1, math.MaxInt, math.MaxInt, 1,
	); ok {
		t.Fatal("free scratch accepted overflowing extent sum")
	}
	if _, ok := freeExtentEnd(storeio.FreeExtent{Offset: math.MaxUint64 - 4, Length: 5}); ok {
		t.Fatal("freeExtentEnd accepted uint64 overflow")
	}
	if end, ok := freeExtentEnd(storeio.FreeExtent{Offset: math.MaxUint64 - 4, Length: 4}); !ok || end != math.MaxUint64 {
		t.Fatalf("freeExtentEnd max boundary = (%d, %v), want (%d, true)", end, ok, uint64(math.MaxUint64))
	}
	if got := freeLogPageCount(math.MaxInt, 100); got != (math.MaxInt-1)/100+1 {
		t.Fatalf("freeLogPageCount(MaxInt, 100) = %d, want %d", got, (math.MaxInt-1)/100+1)
	}
}

func TestFileStoreReportsExternalFreeScratchCapacity(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-free-scratch-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.MaxBatchDocuments = 1
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	// Free scratch is lazy on an idle table: zero bytes until a free-log
	// fold, segment promotion, or hole-punch pass actually needs it.
	idleStats := collection.Stats()
	if collection.freeScratchBlock != nil ||
		idleStats.FreeScratchCapacityBytes != 0 ||
		idleStats.FreeScratchExternalBytes != 0 ||
		idleStats.FreeScratchLiveBytes != 0 {
		t.Fatalf("idle free scratch was not lazy: block=%v stats=%+v",
			collection.freeScratchBlock != nil, idleStats)
	}

	// Trigger a free-log fold and verify external off-heap accounting matches.
	for round := range 4 {
		if _, err := collection.Put(
			[]byte("k"), []byte(`{"round":`+string(rune('0'+round))+`}`),
		); err != nil {
			t.Fatal(err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	collection.writer.Lock()
	if err := collection.ensureFreeScratchCapacityLocked(1, 1); err != nil {
		collection.writer.Unlock()
		t.Fatal(err)
	}
	collection.writer.Unlock()

	stats := collection.Stats()
	if collection.freeScratchBlock == nil || stats.FreeScratchCapacityBytes == 0 ||
		stats.FreeScratchCapacityBytes != uint64(collection.freeScratchBlock.Len()) {
		t.Fatalf("free scratch capacity = %d, block=%v",
			stats.FreeScratchCapacityBytes, collection.freeScratchBlock)
	}
	if stats.FreeScratchLiveBytes != 0 {
		t.Fatalf("fresh free scratch live bytes = %d, want 0", stats.FreeScratchLiveBytes)
	}
	if collection.freeScratchBlock.OutsideHeap() &&
		stats.FreeScratchExternalBytes != stats.FreeScratchCapacityBytes {
		t.Fatalf("external free scratch = %d, want %d",
			stats.FreeScratchExternalBytes, stats.FreeScratchCapacityBytes)
	}
}

func TestFileWriterArena(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "writer")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, testFileStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	block := c.reusableBlock
	stats := c.Stats()
	if stats.WriterScratchCapacityBytes == 0 || stats.WriterScratchCapacityBytes+stats.ReusableCapacityBytes+stats.ReusableIndexBytes+stats.RetiredExtentArenaBytes+stats.RetiredIntervalIndexBytes != uint64(block.Len()) {
		t.Fatal("writer reservation missing from stats")
	}
	if block.OutsideHeap() && stats.WriterScratchCapacityBytes != stats.WriterScratchExternalBytes {
		t.Fatal("external writer bytes not reported")
	}
	fields := []string{"retireScratch", "retireRefScratch", "reuseJournal", "freeDeltas", "freeSegments", "freeNewSegments", "freeIndexPages", "freeNewIndex", "freeDeltaPages", "freeNewDelta", "freeDirty", "freeNamed", "freeResident", "freeReadBack", "freeNewResident", "freeRetired", "freePending", "freeSpill", "freeFoldEdits", "freeFoldEditsNext", "freeNonResidentRanges", "freeReclaimed", "retirementAbsorbed"}
	var scalar func(reflect.Type)
	scalar = func(typ reflect.Type) {
		switch typ.Kind() {
		case reflect.Array:
			scalar(typ.Elem())
		case reflect.Struct:
			for i := range typ.NumField() {
				scalar(typ.Field(i).Type)
			}
		case reflect.Bool, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		default:
			t.Fatalf("unexpected writer field type %s", typ)
		}
	}
	table := reflect.ValueOf(c).Elem()
	base := uintptr(unsafe.Pointer(unsafe.SliceData(block.Bytes())))
	end := base
	for _, name := range fields {
		view := table.FieldByName(name)
		typ := view.Type().Elem()
		scalar(typ)
		start := view.Pointer()
		if view.Cap() == 0 || start%uintptr(typ.Align()) != 0 || start < end {
			t.Fatalf("%s is empty, misaligned or overlapping", name)
		}
		end = start + uintptr(view.Cap())*typ.Size()
	}
	if end > uintptr(unsafe.Pointer(unsafe.SliceData(c.primaryLeafScratch))) || end > base+uintptr(block.Len()) {
		t.Fatal("writer regions extend beyond reserved bytes")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range fields {
		if !table.FieldByName(name).IsNil() {
			t.Fatalf("%s retained after close", name)
		}
	}
	if block.Len() != 0 {
		t.Fatal("writer block still mapped")
	}
	layout := fileFreeScratchLayout{bytes: math.MaxInt}
	reserveWriterRegion[storeio.FreeExtent](&layout, math.MaxInt)
	if layout.bytes <= math.MaxInt {
		t.Fatal("accepted oversized writer layout")
	}
}
