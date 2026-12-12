package storeio

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestPageCacheValidateLoadedFailClosed(t *testing.T) {
	const pageSize = 4096
	storeID := [16]byte{11, 22, 33, 44}
	filePath := filepath.Join(t.TempDir(), "validate-loaded.vdb")
	f, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	layout, err := MutableStoreLayout(pageSize)
	if err != nil {
		t.Fatal(err)
	}
	fileEnd := layout.DataStart + 4*pageSize
	if err := f.Truncate(int64(fileEnd)); err != nil {
		t.Fatal(err)
	}

	writePageAt := func(offset uint64, page []byte) {
		t.Helper()
		if _, err := f.WriteAt(page, int64(offset)); err != nil {
			t.Fatalf("WriteAt(%d): %v", offset, err)
		}
	}

	// Page 0: valid overflow page.
	validRef := PageRef{
		Offset:     layout.DataStart,
		LogicalID:  30,
		Generation: 2,
		Length:     pageSize,
		Kind:       PageOverflow,
	}
	validPage, err := EncodeOverflowPage(
		make([]byte, pageSize),
		OverflowPageHeader{
			StoreID: storeID, Generation: 2, LogicalID: 30, PageSize: pageSize, Total: 4,
		},
		[]byte("abcd"), fileEnd, 100, pageSize,
	)
	if err != nil {
		t.Fatal(err)
	}
	writePageAt(validRef.Offset, validPage)

	// Page 1: bit-flipped payload (CRC mismatch).
	badCRCRef := PageRef{
		Offset:     layout.DataStart + pageSize,
		LogicalID:  31,
		Generation: 2,
		Length:     pageSize,
		Kind:       PageOverflow,
	}
	badCRCPage, err := EncodeOverflowPage(
		make([]byte, pageSize),
		OverflowPageHeader{
			StoreID: storeID, Generation: 2, LogicalID: 31, PageSize: pageSize, Total: 4,
		},
		[]byte("wxyz"), fileEnd, 100, pageSize,
	)
	if err != nil {
		t.Fatal(err)
	}
	badCRCPage[PageHeaderSize+OverflowPagePayloadHeaderSize] ^= 0x80
	writePageAt(badCRCRef.Offset, badCRCPage)

	// Page 2: wrong StoreID (valid CRC).
	wrongStoreRef := PageRef{
		Offset:     layout.DataStart + 2*pageSize,
		LogicalID:  32,
		Generation: 2,
		Length:     pageSize,
		Kind:       PageOverflow,
	}
	wrongStoreID := [16]byte{99, 98, 97}
	wrongStorePage, err := EncodeOverflowPage(
		make([]byte, pageSize),
		OverflowPageHeader{
			StoreID: wrongStoreID, Generation: 2, LogicalID: 32, PageSize: pageSize, Total: 4,
		},
		[]byte("1234"), fileEnd, 100, pageSize,
	)
	if err != nil {
		t.Fatal(err)
	}
	writePageAt(wrongStoreRef.Offset, wrongStorePage)

	// Page 3: valid CRC & StoreID, but rejected by ValidateLoaded.
	badPayloadRef := PageRef{
		Offset:     layout.DataStart + 3*pageSize,
		LogicalID:  33,
		Generation: 2,
		Length:     pageSize,
		Kind:       PageOverflow,
	}
	badPayloadPage := make([]byte, pageSize)
	if _, err := InitPage(badPayloadPage, PageHeader{
		StoreID: storeID, Generation: 2, LogicalID: 33, PageSize: pageSize, Kind: PageOverflow,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := SealPage(badPayloadPage); err != nil {
		t.Fatal(err)
	}
	writePageAt(badPayloadRef.Offset, badPayloadPage)

	var calls atomic.Int32
	cache, err := NewPageCache(f, PageCacheOptions{
		PageSize:      pageSize,
		MaxPageSize:   pageSize,
		ResidentBytes: 8 * pageSize,
		StoreID:       storeID,
		ValidateLoaded: func(header PageHeader, payload []byte, ref PageRef) error {
			calls.Add(1)
			_, err := AdmittedCachedOverflowPage(header, payload, fileEnd, 100, pageSize)
			return err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// 1. Valid page succeeds and invokes ValidateLoaded exactly once (even on warm re-acquire).
	lease, err := cache.Acquire(validRef)
	if err != nil {
		t.Fatalf("Acquire(valid): %v", err)
	}
	view, err := AdmittedCachedOverflowPage(lease.Header(), lease.Payload(), fileEnd, 100, pageSize)
	if err != nil || !bytes.Equal(view.Data(), []byte("abcd")) {
		lease.Release()
		t.Fatalf("AdmittedCachedOverflowPage: view=%q err=%v", view.Data(), err)
	}
	lease.Release()
	if got := calls.Load(); got != 1 {
		t.Fatalf("ValidateLoaded calls after cold load = %d, want 1", got)
	}
	lease2, err := cache.Acquire(validRef)
	if err != nil {
		t.Fatalf("Acquire(warm): %v", err)
	}
	lease2.Release()
	if got := calls.Load(); got != 1 {
		t.Fatalf("ValidateLoaded calls after warm hit = %d, want 1", got)
	}

	// 2. Corrupted CRC fails closed BEFORE ValidateLoaded is even invoked.
	if _, err := cache.Acquire(badCRCRef); !errors.Is(err, ErrPageCorrupt) {
		t.Fatalf("Acquire(badCRC) err = %v, want ErrPageCorrupt", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("ValidateLoaded called on CRC-corrupt page: calls=%d want 1", got)
	}

	// 3. Wrong StoreID fails closed BEFORE ValidateLoaded is even invoked.
	if _, err := cache.Acquire(wrongStoreRef); !errors.Is(err, ErrPageCacheReference) {
		t.Fatalf("Acquire(wrongStoreID) err = %v, want ErrPageCacheReference", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("ValidateLoaded called on wrong-StoreID page: calls=%d want 1", got)
	}

	// 4. Semantically corrupt payload is rejected by ValidateLoaded and NOT admitted.
	if _, err := cache.Acquire(badPayloadRef); !errors.Is(err, ErrOverflowPageCorrupt) {
		t.Fatalf("Acquire(badPayload) err = %v, want ErrOverflowPageCorrupt", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("ValidateLoaded calls after semantic failure = %d, want 2", got)
	}
	// Retrying must fail again (page was not cached).
	if _, err := cache.Acquire(badPayloadRef); !errors.Is(err, ErrOverflowPageCorrupt) {
		t.Fatalf("second Acquire(badPayload) err = %v, want ErrOverflowPageCorrupt", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("ValidateLoaded calls after retry = %d, want 3", got)
	}

	// 5. ReplaceCanonicalDirty also enforces ValidateLoaded fail-closed.
	if err := cache.ReplaceCanonicalDirty(validRef, validPage, badPayloadPage, 3); err == nil {
		t.Fatal("ReplaceCanonicalDirty admitted invalid payload")
	}
}
