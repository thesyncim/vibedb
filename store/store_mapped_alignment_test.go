package store

import (
	"runtime"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibejson"
)

func TestStoreMappedKeysLayoutAlignment(t *testing.T) {
	src := []byte("alpha-beta-gamma")
	for _, refWidth := range []int{0, storeCompactKeyRefBytes, storeDenseKeyRefBytes} {
		for _, wide := range []bool{false, true} {
			for _, count := range []int{0, 1, 3, 5, 8} {
				m, err := newStoreMappedKeysLayout(src, count, wide, refWidth)
				if err != nil {
					t.Fatalf("refWidth=%d wide=%v count=%d: %v", refWidth, wide, count, err)
				}
				if len(m.refs) > 0 && uintptr(unsafe.Pointer(&m.refs[0]))%unsafe.Alignof(storeMappedKeyRef{}) != 0 {
					t.Fatalf("refs misaligned for refWidth=%d wide=%v count=%d", refWidth, wide, count)
				}
				if len(m.compact) > 0 && uintptr(unsafe.Pointer(&m.compact[0]))%unsafe.Alignof(storeCompactKeyRef{}) != 0 {
					t.Fatalf("compact misaligned for refWidth=%d wide=%v count=%d", refWidth, wide, count)
				}
				if len(m.dense) > 0 && uintptr(unsafe.Pointer(&m.dense[0]))%unsafe.Alignof(storeDenseKeyRef{}) != 0 {
					t.Fatalf("dense misaligned for refWidth=%d wide=%v count=%d", refWidth, wide, count)
				}
				if len(m.wideLocs) > 0 && uintptr(unsafe.Pointer(&m.wideLocs[0]))%unsafe.Alignof(Location{}) != 0 {
					t.Fatalf("wideLocs misaligned for refWidth=%d wide=%v count=%d", refWidth, wide, count)
				}
				if len(m.slots32) > 0 && uintptr(unsafe.Pointer(&m.slots32[0]))%unsafe.Alignof(uint32(0)) != 0 {
					t.Fatalf("slots32 misaligned for refWidth=%d wide=%v count=%d", refWidth, wide, count)
				}
				if len(m.slots64) > 0 && uintptr(unsafe.Pointer(&m.slots64[0]))%unsafe.Alignof(uint64(0)) != 0 {
					t.Fatalf("slots64 misaligned for refWidth=%d wide=%v count=%d", refWidth, wide, count)
				}
				m.release()
			}
		}
	}
}

func TestOpenEntriesAlignmentFallback(t *testing.T) {
	buf := make([]byte, 32)
	// Write one IndexEntry at offset 1 (intentionally misaligned).
	buf[1] = 0x11
	entries := openEntries(buf, 1, 1)
	if len(entries) != 1 || entries[0].Start != 0x11 {
		t.Fatalf("unexpected unaligned entry: %+v", entries)
	}
	// Aligned offset 8.
	buf[8] = 0x22
	entries = openEntries(buf, 8, 1)
	if len(entries) != 1 || entries[0].Start != 0x22 {
		t.Fatalf("unexpected aligned entry: %+v", entries)
	}
	if uintptr(unsafe.Pointer(&entries[0]))%unsafe.Alignof(vibejson.IndexEntry{}) != 0 {
		t.Fatal("aligned openEntries result is misaligned")
	}
}

func TestStorePackedIndexIteratorKeepAlive(t *testing.T) {
	spans := []storePackedStreamSpan{{hash: 42, start: 0, count: 2}}
	arena := []storeIndexChunkMask{{chunk: 1, mask: 0x3}, {chunk: 5, mask: 0x7}}
	p, err := newStorePackedIndexFromSpans(spans, arena)
	if err != nil {
		t.Fatalf("newStorePackedIndexFromSpans: %v", err)
	}
	it, ok := p.iterator(42)
	if !ok {
		t.Fatal("missing iterator for hash 42")
	}
	// Drop direct reference to p so only it.index holds it while GC runs.
	p = nil
	runtime.GC()
	c1, m1, ok := it.next()
	if !ok || c1 != 1 || m1 != 0x3 {
		t.Fatalf("first entry = (%d, %#x, %v), want (1, 0x3, true)", c1, m1, ok)
	}
	runtime.GC()
	c2, m2, ok := it.next()
	if !ok || c2 != 5 || m2 != 0x7 {
		t.Fatalf("second entry = (%d, %#x, %v), want (5, 0x7, true)", c2, m2, ok)
	}
	if _, _, ok := it.next(); ok {
		t.Fatal("expected iterator exhaustion")
	}
}
