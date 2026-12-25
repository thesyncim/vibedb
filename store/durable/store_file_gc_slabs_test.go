package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func typeContainsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan,
		reflect.Func, reflect.Interface, reflect.Map, reflect.Slice,
		reflect.String:
		return true
	case reflect.Array:
		return typeContainsPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeContainsPointer(t.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// TestGCInvisibleSlabPointerAudit pins the zero-pointer invariant on the
// table's journal delta scratch, primaryLiveTable slots, and
// primaryExactEpoch overlay slabs so future edits cannot silently reintroduce
// tens of thousands of GC-scanned pointers.
func TestGCInvisibleSlabPointerAudit(t *testing.T) {
	zeroPointerTypes := []struct {
		name string
		typ  reflect.Type
	}{
		{"primaryUnifiedOverlayRecord", reflect.TypeFor[primaryUnifiedOverlayRecord]()},
		{"journalDeltaDesc", reflect.TypeFor[journalDeltaDesc]()},
		{"primaryLiveTableSlot", reflect.TypeFor[primaryLiveTableSlot]()},
		{"primaryExactSlabs", reflect.TypeFor[primaryExactSlabs]()},
		{"structuralExactSlabs", reflect.TypeFor[structuralExactSlabs]()},
		{"fileStoreState", reflect.TypeFor[fileStoreState]()},
		{"primaryExactTermRecord", reflect.TypeFor[primaryExactTermRecord]()},
		{"primaryExactTileRecord", reflect.TypeFor[primaryExactTileRecord]()},
		{"primaryExactTermEntry", reflect.TypeFor[primaryExactTermEntry]()},
		{"primaryExactTileEntry", reflect.TypeFor[primaryExactTileEntry]()},
		{"primaryExactLink", reflect.TypeFor[primaryExactLink]()},
	}
	for _, tc := range zeroPointerTypes {
		if typeContainsPointer(tc.typ) {
			t.Errorf("%s contains Go pointers; expected 0 pointers (noscan slab)", tc.name)
		}
	}

	epochType := reflect.TypeFor[primaryExactEpoch]()
	slabFields := []string{
		"termTable", "tileTable",
		"termEntries", "tileEntries",
		"termRecords.first", "termRecords.tail",
		"tileRecords.first", "tileRecords.tail",
	}
	for _, fieldName := range slabFields {
		typ := epochType
		var field reflect.StructField
		var ok bool
		for _, part := range strings.Split(fieldName, ".") {
			field, ok = typ.FieldByName(part)
			if !ok {
				break
			}
			typ = field.Type
		}
		if !ok {
			t.Fatalf("primaryExactEpoch missing field %q", fieldName)
		}
		if field.Type.Kind() != reflect.Slice {
			t.Fatalf("primaryExactEpoch.%s kind = %v, want slice", fieldName, field.Type.Kind())
		}
		if typeContainsPointer(field.Type.Elem()) {
			t.Errorf("primaryExactEpoch.%s element %v contains Go pointers; expected noscan slice",
				fieldName, field.Type.Elem())
		}
	}

	// The term arena publishes a pointer to one immutable []byte header.
	// Its payload must remain a byte slab, independent of the term count.
	var epoch primaryExactEpoch
	var _ *atomic.Pointer[[]byte] = &epoch.termBytes

	// Verify memory footprint savings of primaryLiveTableSlot vs legacy 512 B
	// *[64]uint64 per live tile.
	if got := unsafe.Sizeof(primaryLiveTableSlot{}); got > 16 {
		t.Errorf("sizeof(primaryLiveTableSlot) = %d, want <= 16", got)
	}
	if got := unsafe.Sizeof(journalDeltaDesc{}); got > 24 {
		t.Errorf("sizeof(journalDeltaDesc) = %d, want <= 24", got)
	}
}

// TestPrimaryLiveTableZeroAllocPatch verifies that primaryLiveTable stores
// chunk-0 masks inline with zero per-tile heap allocations on patch/word and
// preserves probe chains across dead tombstones.
func TestPrimaryLiveTableZeroAllocPatch(t *testing.T) {
	initial := make(map[uint32]uint64, 64)
	for i := range uint32(64) {
		initial[i*4] = uint64(1) << (i & 63)
	}
	table := newPrimaryLiveTableWords(initial)
	if got := table.word(0); got != 1 {
		t.Fatalf("initial table.word(0) = %#x, want 1", got)
	}

	// Grow room for patch stress.
	big := &primaryLiveTable{
		slots: make([]primaryLiveTableSlot, 512),
	}
	for tileID, word := range initial {
		big.insert(tileID, word)
	}

	// Verify dead tombstone preserves linear-probe chains and returns 0 word.
	big.patch(0, 0)
	if got := big.word(0); got != 0 {
		t.Fatalf("tombstoned tile word = %#x, want 0", got)
	}
	if tile := big.lookup(0); tile != &primaryExactZeroLiveTile {
		t.Fatalf("tombstoned tile lookup = %p, want &primaryExactZeroLiveTile", tile)
	}
	for i := uint32(1); i < 64; i++ {
		want := uint64(1) << (i & 63)
		if got := big.word(i * 4); got != want {
			t.Fatalf("tile %d word = %#x, want %#x", i*4, got, want)
		}
	}

	// Revive tombstoned tile and verify 0 allocations on patch and word.
	allocs := alloctest.PerRun(1000, func() {
		big.patch(0, 0xdeadbeef)
		if big.word(0) != 0xdeadbeef {
			t.Fatal("unexpected word after patch")
		}
		big.patch(0, 0)
	})
	if allocs != 0 {
		t.Fatalf("primaryLiveTable patch+word allocated %.2f times, want 0", allocs)
	}

	// Verify admitLookup performs 0 allocations for live & tombstoned tiles.
	var scratch [storeio.TermPostingTileChunks]uint64
	admit := big.admitLookup(&scratch)
	admitAllocs := alloctest.PerRun(1000, func() {
		m := admit(4)
		if m == nil || m[0] != (uint64(1)<<1) {
			t.Fatal("unexpected admitLookup result")
		}
		if admit(999999) != nil {
			t.Fatal("absent tile returned non-nil")
		}
	})
	if admitAllocs != 0 {
		t.Fatalf("primaryLiveTable.admitLookup allocated %.2f times, want 0", admitAllocs)
	}
}

// TestPrimaryExactEpochSlabLockFreeConcurrency exercises concurrent lock-free
// readers probing the flat uint32-indexed primaryExactEpoch slabs while a
// single writer publishes entries and chains records under -race.
func TestPrimaryExactEpochSlabLockFreeConcurrency(t *testing.T) {
	epoch := newPrimaryExactEpoch(1)
	epoch.ensureOverlayLocked()
	live := make(map[uint32]uint64, 64)
	for tile := range uint32(64) {
		live[tile] = ^uint64(0)
	}
	epoch.live = newPrimaryLiveTableWords(live)

	var publishedGen atomic.Uint64
	const totalWrites = 2 * primaryExactInitialRecords
	const numReaders = 4

	var wg sync.WaitGroup
	wg.Add(numReaders)
	for r := range numReaders {
		go func(readerID int) {
			defer wg.Done()
			for {
				gen := publishedGen.Load()
				for k := range 32 {
					term := []byte(fmt.Sprintf("term-%02d", k))
					hash := primaryExactTermChainHash(
						storeio.IndexTermRouteHash([16]byte{}, term), 0,
					)
					if entryIdx := epoch.lookupTermEntry(hash, 0, term); entryIdx != primaryExactNilIdx {
						entry := &epoch.termEntries[entryIdx-1]
						for recIdx := entry.head.Load(); recIdx != primaryExactNilIdx; recIdx = epoch.termRecords.at(recIdx).next {
							rec := epoch.termRecords.at(recIdx)
							if rec.gen <= gen && rec.bits == 0 {
								t.Errorf("reader %d saw zero bits at gen %d", readerID, rec.gen)
								return
							}
						}
					}
					tileID := uint32(k)
					_ = epoch.resolveLiveWord(tileID, gen, epoch.tileRecordCount.Load() != 0)
					_ = epoch.rebaseFloor(tileID, gen)
				}
				if gen >= totalWrites {
					return
				}
			}
		}(r)
	}

	// Single writer publishing term and tile records into the flat slabs.
	for g := uint64(1); g <= totalWrites; g++ {
		k := int(g % 32)
		term := []byte(fmt.Sprintf("term-%02d", k))
		hash := primaryExactTermChainHash(
			storeio.IndexTermRouteHash([16]byte{}, term), 0,
		)
		entryIdx, ok := epoch.reserveTermEntry(hash, 0, term)
		if !ok {
			t.Fatalf("reserveTermEntry failed at gen %d", g)
		}
		recIdx, ok := epoch.allocTermRecord()
		if !ok {
			t.Fatalf("allocTermRecord failed at gen %d", g)
		}
		prevHead := epoch.termEntries[entryIdx-1].head.Load()
		*epoch.termRecords.at(recIdx) = primaryExactTermRecord{
			gen:    g,
			bits:   uint64(1) << (g & 63),
			tileID: uint32(k),
			next:   prevHead,
		}
		epoch.termEntries[entryIdx-1].head.Store(recIdx)
		epoch.termRecordCount.Add(1)

		tileEntryIdx, ok := epoch.reserveTileEntry(uint32(k))
		if !ok {
			t.Fatalf("reserveTileEntry failed at gen %d", g)
		}
		tileRecIdx, ok := epoch.allocTileRecord()
		if !ok {
			t.Fatalf("allocTileRecord failed at gen %d", g)
		}
		prevTileHead := epoch.tileEntries[tileEntryIdx-1].head.Load()
		*epoch.tileRecords.at(tileRecIdx) = primaryExactTileRecord{
			gen:     g,
			live:    ^uint64(0),
			next:    prevTileHead,
			rebased: g%32 == 0,
		}
		epoch.tileEntries[tileEntryIdx-1].head.Store(tileRecIdx)
		epoch.tileRecordCount.Add(1)

		publishedGen.Store(g)
	}

	wg.Wait()

	// Verify reset clears all tables cleanly for epoch reuse across multiple
	// churn cycles with disjoint terms/tiles and no stale uint32 handles.
	for cycle := range 3 {
		epoch.reset()
		if epoch.termRecordCount.Load() != 0 || epoch.tileRecordCount.Load() != 0 || epoch.tileEntryCount.Load() != 0 {
			t.Fatalf("cycle %d: reset did not zero atomic counters", cycle)
		}
		if epoch.lookupTileEntry(0) != primaryExactNilIdx {
			t.Fatalf("cycle %d: reset did not clear tileTable", cycle)
		}
		staleTerm := []byte("term-00")
		staleHash := primaryExactTermChainHash(
			storeio.IndexTermRouteHash([16]byte{}, staleTerm), 0,
		)
		if epoch.lookupTermEntry(staleHash, 0, staleTerm) != primaryExactNilIdx {
			t.Fatalf("cycle %d: reset left stale termTable entry", cycle)
		}

		// Re-populate with cycle-distinct terms and tiles and verify isolation.
		baseGen := uint64((cycle + 1) * 1000)
		for i := range 16 {
			term := []byte(fmt.Sprintf("cycle-%d-term-%02d", cycle, i))
			hash := primaryExactTermChainHash(
				storeio.IndexTermRouteHash([16]byte{}, term), 0,
			)
			entryIdx, ok := epoch.reserveTermEntry(hash, 0, term)
			if !ok {
				t.Fatalf("cycle %d: reserveTermEntry failed", cycle)
			}
			recIdx, ok := epoch.allocTermRecord()
			if !ok {
				t.Fatalf("cycle %d: allocTermRecord failed", cycle)
			}
			prev := epoch.termEntries[entryIdx-1].head.Load()
			if prev != primaryExactNilIdx {
				t.Fatalf("cycle %d: fresh entry had stale head %d", cycle, prev)
			}
			*epoch.termRecords.at(recIdx) = primaryExactTermRecord{
				gen:    baseGen + uint64(i),
				bits:   uint64(1) << (i & 63),
				tileID: uint32(100*cycle + i),
				next:   prev,
			}
			epoch.termEntries[entryIdx-1].head.Store(recIdx)
			epoch.termRecordCount.Add(1)
		}
		if got := epoch.termRecordCount.Load(); got != 16 {
			t.Fatalf("cycle %d: termRecordCount = %d, want 16", cycle, got)
		}
	}
}

// TestJournalDeltaLargeBatchOverflowAndReplay exercises
// materializeJournalDeltaEntries above journalDeltaStackBatchCap (128 entries)
// through a real buffered-visible delta Flush + Reopen round-trip, and verifies
// checkpointDescs rejects uint32 offset wraparound fail-closed.
func TestJournalDeltaLargeBatchOverflowAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "large_delta_batch.vdb")
	opts := Options{
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
		MaxDocumentBytes:   4096,
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	coll, err := Create(file, opts)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	defer coll.Close()

	// Seed and flush once so the lazy recovery journal is rooted.
	if _, err := coll.Put([]byte("seed"), []byte(`{"n":0}`)); err != nil {
		t.Fatal(err)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}

	// Emit > journalDeltaStackBatchCap (128) mutations in one delta window,
	// mixing puts and deletes so both descriptor kinds exercise the transient
	// heap fallback path.
	const totalPuts = journalDeltaStackBatchCap + 80
	const totalDeletes = 20
	for i := range totalPuts {
		key := fmt.Appendf(nil, "big-batch-%04d", i)
		val := fmt.Appendf(nil, `{"i":%d}`, i)
		if _, err := coll.Put(key, val); err != nil {
			t.Fatal(err)
		}
	}
	for i := range totalDeletes {
		key := fmt.Appendf(nil, "big-batch-%04d", i)
		if _, err := coll.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if coll.journalDeltaDescs == nil {
		t.Fatal("expected journalDeltaDescs to be materialized after delta flush")
	}

	// Reopen and verify every surviving put and delete persisted cleanly.
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(reopenedFile, opts)
	if err != nil {
		_ = reopenedFile.Close()
		t.Fatal(err)
	}
	defer reopened.Close()

	for i := range totalDeletes {
		key := fmt.Appendf(nil, "big-batch-%04d", i)
		if _, ok, err := reopened.AppendRaw(nil, key); err != nil {
			t.Fatal(err)
		} else if ok {
			t.Fatalf("deleted key %q unexpectedly present after reopen", key)
		}
	}
	for i := totalDeletes; i < totalPuts; i++ {
		key := fmt.Appendf(nil, "big-batch-%04d", i)
		want := fmt.Sprintf(`{"i":%d}`, i)
		got, ok, err := reopened.AppendRaw(nil, key)
		if err != nil {
			t.Fatal(err)
		}
		if !ok || string(got) != want {
			t.Fatalf("AppendRaw(%q) = (%q, %v), want (%q, true)", key, got, ok, want)
		}
	}

	// Verify checkpointDescs rejects uint32 keyOffset+keyLen wraparound.
	overlay := &primaryUnifiedOverlay{
		arena:   make([]byte, 64),
		records: make([]primaryUnifiedOverlayRecord, 1),
	}
	overlay.records[0] = primaryUnifiedOverlayRecord{
		generation: 1,
		kind:       primaryUnifiedOverlayPut,
		keyOffset:  ^uint32(0) - 1,
		keyLen:     4,
		valueOff:   0,
		valueLen:   4,
	}
	overlay.count.Store(1)
	var scratch [4]journalDeltaDesc
	if _, _, err := overlay.checkpointDescs(scratch[:0], 0, 1); err != storeio.ErrCommonPrimaryLeafCorrupt {
		t.Fatalf("checkpointDescs uint32 overflow err = %v, want ErrCommonPrimaryLeafCorrupt", err)
	}
}

// TestInlineSpaceReclaimQuarterWasteThreshold verifies that lowering the inline
// tailReclaim threshold from 50% to 25% reclaims space at Flush() when ~35% of
// a >512 KiB table is deleted (below the legacy 50% trigger) without any
// background compactor.
func TestInlineSpaceReclaimQuarterWasteThreshold(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quarter_reclaim.vdb")
	opts := Options{
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
		InlineValueBytes:   512,
		MaxDocumentBytes:   4096,
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	coll, err := Create(file, opts)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	defer coll.Close()

	// Populate enough data to exceed tailReclaimMinFileBytes (512 KiB) cleanly.
	const totalDocs = 1500
	payload := make([]byte, 1024)
	for i := range payload {
		payload[i] = 'a' + byte(i%26)
	}
	doc := []byte(fmt.Sprintf(`{"pad":%q}`, string(payload)))
	for i := range totalDocs {
		key := fmt.Appendf(nil, "k-%06d", i)
		if _, err := coll.Put(key, doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	beforeInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	beforeSize := beforeInfo.Size()
	if beforeSize < tailReclaimMinFileBytes*2 {
		t.Fatalf("populated file size = %d, want >= %d", beforeSize, tailReclaimMinFileBytes*2)
	}

	// Delete ~38% of keys from the low half (above 25% new threshold, below 50%
	// old threshold) so high-offset leaves pin the tail until relocated.
	const deleteDocs = 570
	for i := range deleteDocs {
		key := fmt.Appendf(nil, "k-%06d", i)
		if _, err := coll.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	// Flush a couple of checkpoint boundaries to allow bounded O(1) tail
	// relocation (up to tailRelocateMaxLeaves per checkpoint) to pull tail
	// leaves down into the low holes and truncate the file.
	for round := range 4 {
		key := fmt.Appendf(nil, "k-%06d", deleteDocs+round)
		if _, err := coll.Put(key, doc); err != nil {
			t.Fatal(err)
		}
		if err := coll.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	afterInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if afterInfo.Size() >= beforeSize {
		t.Fatalf("file did not shrink under ~38%% delete waste: before=%d after=%d",
			beforeSize, afterInfo.Size())
	}
}

func BenchmarkPrimaryLiveTableWordAndPatch(b *testing.B) {
	live := make(map[uint32]uint64, 1024)
	for i := range uint32(1024) {
		live[i*4] = 0x5555555555555555
	}
	table := newPrimaryLiveTableWords(live)
	b.ReportAllocs()
	b.ResetTimer()
	var sink uint64
	for i := range b.N {
		tile := uint32(i&1023) * 4
		table.patch(tile, uint64(i)|1)
		sink ^= table.word(tile)
	}
	if sink == 0xdeadbeefdeadbeef {
		b.Fatal("unreachable")
	}
}

func TestExactTermArenaGrowth(t *testing.T) {
	epoch := newPrimaryExactEpoch(1)
	if epoch.overlayAllocated() || epoch.termBytes.Load() != nil || epoch.initialTerms != nil {
		t.Fatal("allocated overlay storage before the first write")
	}
	epoch.ensureOverlayLocked()
	if epoch.termBytes.Load() != &epoch.initialTerms || len(epoch.initialTerms) != primaryExactInitialTermBytes {
		t.Fatal("overlay did not publish its inline term arena")
	}
	const width = 1024
	var term [width]byte
	term[0] = 1
	id, ok := epoch.reserveTermEntry(1, 1, term[:])
	if !ok || epoch.termBytes.Load() != &epoch.initialTerms {
		t.Fatal("first term replaced the inline term arena")
	}
	pinned := epoch.termBytesFor(&epoch.termEntries[id-1])
	var stop atomic.Bool
	started := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(1)
	go func(first [width]byte) {
		defer readers.Done()
		close(started)
		for !stop.Load() {
			if epoch.lookupTermEntry(1, 1, first[:]) != id || pinned[0] != 1 {
				t.Error("growth changed a published key")
				return
			}
		}
	}(term)
	<-started
	for i := 2; i <= primaryExactOverlayTermBytesCap/width; i++ {
		term[0], term[1] = byte(i), byte(i>>8)
		if _, ok := epoch.reserveTermEntry(uint64(i), 1, term[:]); !ok {
			t.Errorf("premature pressure after %d terms", i)
			break
		}
	}
	stop.Store(true)
	readers.Wait()
	buf := epoch.termBytes.Load()
	if len(*buf) != primaryExactOverlayTermBytesCap || exactWindowRoom(epoch).termBytes != 0 {
		t.Fatal("changed the logical term budget")
	}
	if _, ok := epoch.reserveTermEntry(0, 1, []byte{7}); ok {
		t.Fatal("accepted a byte beyond the limit")
	}
	if pinned[0] != 1 || pinned[1] != 0 {
		t.Fatal("overwrote a borrowed key")
	}
	for i := 1; i <= primaryExactOverlayTermBytesCap/width; i++ {
		term[0], term[1] = byte(i), byte(i>>8)
		if epoch.lookupTermEntry(uint64(i), 1, term[:]) != uint32(i) {
			t.Fatalf("lost term %d during growth", i)
		}
	}
	epoch.reset()
	if _, ok := epoch.reserveTermEntry(2, 1, term[:]); !ok || epoch.termBytes.Load() != buf {
		t.Fatal("reset discarded warm storage")
	}
	epoch.dropOverlaySlabs()
	if epoch.termBytes.Load() != nil || epoch.initialTerms != nil {
		t.Fatal("retained dropped term storage")
	}
}

func TestPrimaryLiveTableAdaptiveGrowth(t *testing.T) {
	if unsafe.Sizeof(primaryExactTileRecord{}) > 24 {
		t.Fatal("tile record exceeds 24 bytes")
	}
	old := newPrimaryLiveTableWords(map[uint32]uint64{1: 1, 2: 2, 3: 3, 4: 4})
	var c Table
	var fresh primaryExactEpoch
	changes := []primaryExactProbeTile{{tileID: 1, bits: 12}, {tileID: 5, bits: 0}, {tileID: 3, bits: 0}}
	c.installPatchedLiveTable(old, &fresh, changes)
	if len(fresh.live.slots) != 8 || fresh.live.word(1) != 12 || fresh.live.word(3) != 0 || old.word(1) != 1 {
		t.Fatal("unnecessary growth or mutated base")
	}
	changes[1].bits = 99
	c.installPatchedLiveTable(old, &fresh, changes)
	if len(fresh.live.slots) != 16 || fresh.live.word(5) != 99 || fresh.live.count != 5 {
		t.Fatal("failed to grow for new tile")
	}
}

func BenchmarkPrimaryLiveFoldUpdates(b *testing.B) {
	old := newPrimaryLiveTableWords(nil)
	old.slots = make([]primaryLiveTableSlot, 8192)
	for i := range 4096 {
		old.insert(uint32(i), 1)
	}
	var c Table
	var fresh primaryExactEpoch
	change := []primaryExactProbeTile{{tileID: 3000, bits: 2}}
	c.installPatchedLiveTable(old, &fresh, change)
	b.ReportAllocs()
	for b.Loop() {
		c.installPatchedLiveTable(old, &fresh, change)
	}
	b.ReportMetric(float64(cap(fresh.live.slots))*float64(unsafe.Sizeof(primaryLiveTableSlot{})), "slot-B")
}

func TestStructuralEpochIsolation(t *testing.T) {
	base := newPrimaryExactEpoch(1)
	base.baseGen = 17
	base.live = &base.liveStorage
	base.exact[0].leaves = []primaryExactLeaf{{firstKey: []byte("original")}}
	cost := exactDiffCost{terms: 512, termRecords: 512, tiles: 16, tileRecords: 16, termBytes: primaryExactInitialTermBytes}
	large := cost
	large.termRecords++
	if structuralEpoch(base, large) != nil {
		t.Fatal("oversized diff accepted")
	}
	run := func() {
		e := structuralEpoch(base, cost)
		if e == nil || e == base || e.live != base.live || e.baseGen != 17 || e.termEntryN != 0 || e.tileEntryN != 0 {
			t.Fatal("invalid staging epoch")
		}
		if e.lookupTermEntry(1, 0, []byte("k")) != 0 || e.lookupTileEntry(7) != 0 {
			t.Fatal("stale entries")
		}
		if _, ok := e.reserveTermEntry(1, 0, []byte("k")); !ok {
			t.Fatal("term")
		}
		if _, ok := e.reserveTileEntry(7); !ok {
			t.Fatal("tile")
		}
		releaseStructuralEpoch(e)
		if base.overlayAllocated() || string(base.exact[0].leaves[0].firstKey) != "original" {
			t.Fatal("changed published epoch")
		}
	}
	if n := alloctest.PerRun(25, run); n != 0 {
		t.Fatal("warm structural workspace allocations", n)
	}
	base.ensureOverlayLocked()
	if structuralEpoch(base, cost) != nil {
		t.Fatal("borrowed over active workspace")
	}
}

func TestExactSlotsCapacityAndWrap(t *testing.T) {
	if size := unsafe.Sizeof(primaryExactSlabs{}); size > 168<<10 {
		t.Fatalf("overlay grew to %d bytes", size)
	}
	e := newPrimaryExactEpoch(1)
	// Force pairs of equal-length terms into adjacent slots, including
	// a collision at the final slot that must wrap back to slot zero.
	for i := range primaryExactOverlayTermEntryCap {
		hash := uint64((2*(i/2) + primaryExactOverlayTermTableSlots - 1) % primaryExactOverlayTermTableSlots)
		term := []byte{byte(i), byte(i >> 8)}
		if id, ok := e.reserveTermEntry(hash, 0, term); !ok || id != uint32(i+1) {
			t.Fatal(i, id, ok)
		}
	}
	for i := range primaryExactOverlayTileEntryCap {
		if id, ok := e.reserveTileEntry(uint32(i)); !ok || id != uint32(i+1) {
			t.Fatal(i, id, ok)
		}
	}
	for i := range primaryExactOverlayTermEntryCap {
		hash := uint64((2*(i/2) + primaryExactOverlayTermTableSlots - 1) % primaryExactOverlayTermTableSlots)
		term := []byte{byte(i), byte(i >> 8)}
		if id := e.lookupTermEntry(hash, 0, term); id != uint32(i+1) {
			t.Fatal(i, id)
		}
		if id := e.lookupTermEntry(hash, 1, term); id != 0 {
			t.Fatal("wrong index", i, id)
		}
	}
	for i := range primaryExactOverlayTileEntryCap {
		if id := e.lookupTileEntry(uint32(i)); id != uint32(i+1) {
			t.Fatal(i, id)
		}
	}
	e.reset()
	if e.lookupTileEntry(0) != 0 || e.lookupTermEntry(primaryExactOverlayTermTableSlots-1, 0, []byte{0, 0}) != 0 {
		t.Fatal("stale slots after reset")
	}
}

func TestExactSlotsConcurrentPublication(t *testing.T) {
	slots := make(exactSlots, 1024)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := uint32(0); i < uint32(slots.slots()); i += 2 {
			slots.fill(i+1, i+2)
			slots.fill(i, i+1)
		}
	}()
	for i := uint32(0); i < uint32(slots.slots()); i += 2 {
		if slots.load(i) != 0 && slots.load(i+1) != i+2 {
			t.Fatal("lost adjacent slot", i)
		}
	}
	<-done
	for i := range slots.slots() {
		if slots.load(uint32(i)) != uint32(i+1) {
			t.Fatal(i)
		}
	}
}

func TestExactRecordGrowthAndReuse(t *testing.T) {
	e := newPrimaryExactEpoch(1)
	e.ensureOverlayLocked()
	if e.termRecords.tail != nil || e.tileRecords.tail != nil {
		t.Fatal("eager tail")
	}
	fill := func() {
		e.reset()
		for i := range primaryExactOverlayTermRecordCap {
			id, ok := e.allocTermRecord()
			if !ok || id != uint32(i+1) {
				t.Fatal(i, id, ok)
			}
			*e.termRecords.at(id) = primaryExactTermRecord{gen: uint64(id)}
		}
		if _, ok := e.allocTermRecord(); ok {
			t.Fatal("term overflow")
		}
	}
	fill()
	if e.tileRecords.tail != nil {
		t.Fatal("terms grew tile storage")
	}
	for i := range primaryExactOverlayTermRecordCap {
		if e.termRecords.at(uint32(i+1)).gen != uint64(i+1) {
			t.Fatal(i)
		}
	}
	if n := alloctest.PerRun(10, fill); n != 0 {
		t.Fatal("warmed allocations", n)
	}
	for i := range primaryExactOverlayTileRecordCap {
		id, ok := e.allocTileRecord()
		if !ok || id != uint32(i+1) {
			t.Fatal(i, id, ok)
		}
		*e.tileRecords.at(id) = primaryExactTileRecord{gen: uint64(id)}
	}
	if _, ok := e.allocTileRecord(); ok {
		t.Fatal("tile overflow")
	}
	e.reset()
	e.dropOverlaySlabs()
	if e.termRecords.tail != nil || e.tileRecords.tail != nil {
		t.Fatal("retained tails")
	}
}

func TestPrimaryLeafWorkspaceClose(t *testing.T) {
	c, _ := openBatchTable(t, Options{Durability: DurabilitySync})
	if cap(c.primaryLeafScratch) != storeio.CommonPrimaryLeafMaxExtentBytes || c.primaryLeafMutationScratch == nil {
		t.Fatal("missing leaf storage")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c.primaryLeafScratch != nil || c.primaryLeafMutationScratch != nil || c.primaryNativeFoldContexts != nil || c.reusableBlock != nil {
		t.Fatal("retained leaf workspace after close")
	}
}
