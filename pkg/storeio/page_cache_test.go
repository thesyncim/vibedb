package storeio

import (
	"bytes"
	"errors"
	"os"
	"reflect"
	"testing"
)

const pageCacheTestPageSize = 4096

func TestPageCacheAdapterRoundTripAndErrorMapping(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 4)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 4 * pageCacheTestPageSize,
		StoreID:       storeID,
		PrefetchQueue: 4,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cache.CloseDiscard() }()

	var hint pageCacheFrameHint
	lease, err := cache.acquireFrameHinted(refs[0], &hint)
	if err != nil {
		t.Fatalf("acquireFrameHinted: %v", err)
	}
	if got := lease.Header(); got.StoreID != storeID || got.LogicalID != refs[0].LogicalID || got.PayloadLength != 32 {
		t.Fatalf("Header mismatch: %+v", got)
	}
	if got := lease.Payload()[0]; got != 1 {
		t.Fatalf("Payload[0] = %d, want 1", got)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := lease.Close(); !errors.Is(err, ErrPageLeaseClosed) {
		t.Fatalf("second Close = %v, want %v", err, ErrPageLeaseClosed)
	}

	var buf [32]byte
	hdr, n, err := cache.ReadInto(refs[0], buf[:])
	if err != nil || n != 32 || hdr.LogicalID != refs[0].LogicalID || buf[0] != 1 {
		t.Fatalf("ReadInto = (%+v, %d, %v) buf[0]=%d", hdr, n, err, buf[0])
	}

	// Verify zero-alloc warm AcquireHinted + Release + ReadInto.
	if allocs := testing.AllocsPerRun(50, func() {
		l, aErr := cache.acquireFrameHinted(refs[0], &hint)
		if aErr != nil {
			t.Fatal(aErr)
		}
		l.Release()
	}); allocs != 0 {
		t.Fatalf("warm acquireFrameHinted allocs = %.2f, want 0", allocs)
	}

	// Verify buffered dirty admit + in-place edit + invalidate error mapping.
	ref := refs[1]
	pageCopy := newPageCacheTestPage(t, storeID, ref, 0x22)
	if err := cache.AdmitBufferedDirty(ref, pageCopy, ref.Generation); err != nil {
		t.Fatalf("AdmitBufferedDirty: %v", err)
	}
	dl, err := cache.Acquire(ref)
	if err != nil {
		t.Fatalf("Acquire dirty: %v", err)
	}
	before := []byte{0x22, 0x00, 0x00, 0x00}
	after := []byte{0x99, 0x88, 0x77, 0x66}
	if _, err := cache.ReplaceLeasedCanonicalDirty(&dl, ref, ref, PageHeaderSize, before, after, ref.Generation+1); err != nil {
		t.Fatalf("ReplaceLeasedCanonicalDirty: %v", err)
	}
	if !bytes.Equal(dl.Payload()[:4], after) {
		t.Fatalf("edited payload = %x, want %x", dl.Payload()[:4], after)
	}
	dl.Release()

	if cache.Invalidate(ref) {
		t.Fatal("Invalidate succeeded on dirty frame")
	}
	cache.MarkDurable(ref.Generation + 1)
	if !cache.Invalidate(ref) {
		t.Fatal("Invalidate failed on clean unpinned frame")
	}
	if stats := cache.Stats(); stats.CapacityBytes != 4*pageCacheTestPageSize {
		t.Fatalf("Stats().CapacityBytes = %d, want %d", stats.CapacityBytes, 4*pageCacheTestPageSize)
	}
}

func TestPageCacheReferencePointerFree(t *testing.T) {
	typ := reflect.TypeFor[PageRef]()
	var visit func(reflect.Type) bool
	visit = func(typ reflect.Type) bool {
		switch typ.Kind() {
		case reflect.Array:
			return visit(typ.Elem())
		case reflect.Struct:
			for field := range typ.NumField() {
				if !visit(typ.Field(field).Type) {
					return false
				}
			}
			return true
		case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map,
			reflect.Pointer, reflect.Slice, reflect.String, reflect.UnsafePointer:
			return false
		default:
			return true
		}
	}
	if !visit(typ) {
		t.Fatalf("%v contains GC-visible pointer-bearing state", typ)
	}
}

func newPageCacheFixture(t testing.TB, count int) (*os.File, [16]byte, []PageRef) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "store-page-cache-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { file.Close() })
	storeID := [16]byte{1, 3, 5, 7, 9, 11, 13, 15, 2, 4, 6, 8, 10, 12, 14, 16}
	refs := make([]PageRef, count)
	for i := range refs {
		offset := uint64(4+i) * pageCacheTestPageSize
		logicalID := uint64(i + 2)
		page := make([]byte, pageCacheTestPageSize)
		payload, initErr := InitPage(page, PageHeader{
			StoreID: storeID, Generation: 1, LogicalID: logicalID,
			PageSize: pageCacheTestPageSize, PayloadLength: 32, Kind: PageOverflow,
		})
		if initErr != nil {
			t.Fatal(initErr)
		}
		payload[0] = byte(i + 1)
		if _, sealErr := SealPage(page); sealErr != nil {
			t.Fatal(sealErr)
		}
		if _, writeErr := file.WriteAt(page, int64(offset)); writeErr != nil {
			t.Fatal(writeErr)
		}
		refs[i] = PageRef{
			Offset: offset, LogicalID: logicalID, Generation: 1,
			Length: pageCacheTestPageSize, Kind: PageOverflow,
		}
	}
	return file, storeID, refs
}

func newPageCacheTestPage(
	t testing.TB, storeID [16]byte, ref PageRef, marker byte,
) []byte {
	t.Helper()
	page := make([]byte, ref.Length)
	payload, err := InitPage(page, PageHeader{
		StoreID: storeID, Generation: ref.Generation, LogicalID: ref.LogicalID,
		PageSize: ref.Length, PayloadLength: 32, Kind: ref.Kind,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload[0] = marker
	if _, err := SealPage(page); err != nil {
		t.Fatal(err)
	}
	return page
}

func pageCacheBatchFixture(t testing.TB) (*PageCache, []PageRef) {
	t.Helper()
	file, storeID, refs := newPageCacheFixture(t, 64)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: int64(len(refs)) * pageCacheTestPageSize,
		StoreID:       storeID, PrefetchQueue: len(refs), ReadConcurrency: 1,
		Backend: BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.CloseDiscard(); err != nil {
			t.Error(err)
		}
	})
	return cache, refs
}

func BenchmarkPageCacheRefBatch(b *testing.B) {
	b.Run("Prefetch", func(b *testing.B) {
		c, refs := pageCacheBatchFixture(b)
		for _, ref := range refs {
			l, err := c.Acquire(ref)
			if err != nil {
				b.Fatal(err)
			}
			l.Release()
		}
		if _, err := c.Prefetch(refs); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := c.Prefetch(refs); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("MarkUnreachable", func(b *testing.B) {
		c, refs := pageCacheBatchFixture(b)
		b.ReportAllocs()
		for b.Loop() {
			c.MarkUnreachable(refs)
		}
	})
}

func TestPageCacheBatchZeroAlloc(t *testing.T) {
	c, refs := pageCacheBatchFixture(t)
	last := len(refs) - 1
	refs[last] = refs[last-1]
	if n := testing.AllocsPerRun(100, func() {
		if queued, err := c.Prefetch(refs); queued != 0 || !errors.Is(err, ErrPageCacheReference) {
			t.Fatalf("out-of-order batch queued=%d err=%v", queued, err)
		}
		c.MarkUnreachable(refs)
	}); n != 0 {
		t.Fatalf("invalid prefetch and unreachable batch: %.2f allocations", n)
	}
	if s := c.Stats(); s.PrefetchQueued != 0 || s.PrefetchDropped != 0 {
		t.Fatalf("prefetch changed queue before rejecting batch: %+v", s)
	}
	if n, err := c.Prefetch(refs[:last]); n != last || err != nil {
		t.Fatalf("ordered batch queued=%d err=%v", n, err)
	}
	// The asynchronous worker must have independent copies of every key.
	clear(refs)
}
